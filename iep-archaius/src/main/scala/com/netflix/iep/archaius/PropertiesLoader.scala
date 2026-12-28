/*
 * Copyright 2014-2026 Netflix, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.netflix.iep.archaius

import org.apache.pekko.actor.Actor
import com.netflix.atlas.json3.Json
import com.typesafe.config.Config
import com.typesafe.scalalogging.StrictLogging
import software.amazon.awssdk.services.dynamodb.model.ScanRequest

import scala.util.Failure
import scala.util.Success
import scala.util.Try

/**
  * Actor for loading properties from dynamodb. Properties will get updated in the provided
  * `PropertiesContext`.
  */
class PropertiesLoader(config: Config, propContext: PropertiesContext, dynamoService: DynamoService)
    extends Actor
    with StrictLogging {

  private val table = config.getString("netflix.iep.archaius.table")

  private val refreshInterval = config.getDuration("netflix.iep.archaius.refresh-interval")
  private val loadTimeoutNanos = config.getDuration("netflix.iep.archaius.load-timeout").toNanos

  import scala.jdk.StreamConverters.*

  import scala.concurrent.duration.*
  import scala.concurrent.ExecutionContext.Implicits.global

  private[archaius] val ticks = context.system.scheduler.scheduleAtFixedRate(
    refreshInterval.toNanos.nanos,
    refreshInterval.toNanos.nanos,
    self,
    PropertiesLoader.Tick
  )

  override def postStop(): Unit = {
    // Without this a restarted actor would leave the schedule of the old one running
    ticks.cancel()
    super.postStop()
  }

  // State is only touched from `receive`. A load that is still running when the next tick
  // arrives is skipped, unless it has run past the timeout: a scan that never returns (a
  // connection that hangs, a service that is down) must not stop the refreshes for good, so it
  // is abandoned and a new one is started. The generation numbers the loads: an abandoned load
  // that does finish is still used if it is newer than what was published last (a scan that is
  // slow but making progress should not be thrown away), and ignored otherwise.
  //
  // The time is counted from when the load is submitted. The calls of abandoned loads are not
  // cancelled and hold their threads of the pool of `DynamoService` until the client time
  // limits end them, so a new load can wait for a thread and be abandoned in turn.
  private var generation = 0L
  private var published = 0L
  private var loading = false
  private var loadStart = 0L

  def receive: Receive = {
    case PropertiesLoader.Tick =>
      if (loading && System.nanoTime() - loadStart < loadTimeoutNanos) {
        logger.debug("previous load has not finished, skipping tick")
      } else {
        if (loading) {
          logger.error(
            s"load of properties from dynamodb took more than ${loadTimeoutNanos / 1_000_000}ms, " +
              "abandoning it and starting a new one"
          )
          propContext.loadAbandoned()
        }
        generation += 1
        loading = true
        loadStart = System.nanoTime()
        val gen = generation
        val future = dynamoService.execute { client =>
          val request = ScanRequest.builder().tableName(table).build()
          client
            .scanPaginator(request)
            .items()
            .stream()
            .toScala(List)
        }
        future.onComplete(result => self ! PropertiesLoader.Loaded(gen, result))
      }
    case PropertiesLoader.Loaded(gen, result) =>
      val current = gen == generation
      if (current) loading = false
      result match {
        case Success(items) =>
          if (gen > published) {
            if (!current) logger.warn("using the result of a load that ran past the timeout")
            published = gen
            update(items)
          } else {
            logger.warn("ignoring the result of a load that is older than the one published")
            propContext.loadStale()
          }
        case Failure(t) if current =>
          // A failed load is tried again on the next tick
          propContext.loadFailed()
          logger.error("failed to refresh properties from dynamodb", t)
        case Failure(t) =>
          logger.warn("a load that was abandoned failed", t)
          propContext.loadStale()
      }
  }

  /**
    * Publish the decoded rows. If rows were read but none of them could be decoded, the table
    * is more likely in a format this code does not understand than empty, so keep the last
    * good list rather than publishing an empty one for every cluster.
    */
  private def update(items: List[AttrMap]): Unit = {
    val (props, skipped) = process(items)
    propContext.rowsSkipped(skipped)
    if (props.isEmpty && skipped > 0) {
      logger.error(s"none of the $skipped rows could be read, keeping the previous properties")
    } else {
      propContext.update(props)
    }
  }

  /**
    * Decode the rows. A row that is not a property is logged and counted, but does not stop
    * the other rows from loading: otherwise one bad row would keep every cluster on the last
    * good list. Returns the properties and the number of rows skipped.
    *
    * If several rows have the same cluster and key, the one with the newest timestamp is kept.
    * The scan has no order, so without this the row that wins would depend on what DynamoDB
    * returned last.
    */
  private def process(items: List[AttrMap]): (PropList, Int) = {
    var skipped = 0
    val decoded = items.flatMap { item =>
      try {
        Option(item.get("data")).map(v => Json.decode[PropertiesApi.Property](v.s()))
      } catch {
        case e: Exception =>
          skipped += 1
          // No stack trace: a row that stays bad is logged on every refresh
          logger.warn(s"skipping row that is not a property: id=${rowId(item)}, error=$e")
          None
      }
    }
    (PropertiesLoader.newest(decoded), skipped)
  }

  private def rowId(item: AttrMap): String = {
    // Atlas Deploy writes the key of the row as `name`
    Option(item.get("name")).orElse(Option(item.get("id"))).map(_.s()).getOrElse("unknown")
  }
}

object PropertiesLoader {

  case object Tick

  /**
    * Keep one property for each cluster and key: the newest timestamp. For the same timestamp
    * the larger value is kept, so the choice does not depend on the order of the rows. The
    * order of the first appearance of each key is kept.
    */
  private[archaius] def newest(props: PropList): PropList = {
    val best =
      scala.collection.mutable.LinkedHashMap.empty[(String, String), PropertiesApi.Property]
    // A row can decode with a null value, treat it as the smallest so it cannot throw here and
    // stop the update of every cluster
    def value(p: PropertiesApi.Property): String = if (p.value == null) "" else p.value
    props.foreach { p =>
      best.updateWith((p.cluster, p.key)) {
        case Some(o) if o.timestamp > p.timestamp                                       => Some(o)
        case Some(o) if o.timestamp == p.timestamp && value(o).compareTo(value(p)) >= 0 => Some(o)
        case _                                                                          => Some(p)
      }
    }
    best.values.toList
  }

  /** Result of the scan of a generation, sent back to the actor so its state is only used by `receive`. */
  case class Loaded(generation: Long, result: Try[List[AttrMap]])
}
