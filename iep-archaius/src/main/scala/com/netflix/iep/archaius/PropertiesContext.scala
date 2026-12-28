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

import java.io.StringWriter
import java.util.Properties
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

import com.netflix.atlas.json3.Json
import com.netflix.spectator.api.Functions
import com.netflix.spectator.api.Registry
import com.netflix.spectator.api.patterns.PolledMeter
import com.typesafe.scalalogging.StrictLogging

/**
  * Context for accessing property values from the storage system. This class can be
  * asynchronously updated so that local access to properties does not need to result
  * into a separate call to the storage layer.
  */
class PropertiesContext(registry: Registry) extends StrictLogging {

  private val clock = registry.clock()

  /**
    * Tracks the age for the properties cache. This can be used for a simple alert to
    * detect staleness.
    */
  private val lastUpdateTime = PolledMeter
    .using(registry)
    .withName("iep.props.cacheAge")
    .monitorValue(new AtomicLong(clock.wallTime()), Functions.AGE)

  private val skipped = registry.counter("iep.props.rowsSkipped")

  private val abandoned = registry.counter("iep.props.loadsAbandoned")
  private val failed = registry.counter("iep.props.loadsFailed")
  private val stale = registry.counter("iep.props.loadsStale")

  private val updateLatch = new AtomicReference[CountDownLatch](new CountDownLatch(1))
  private val ref = new AtomicReference[PropertiesContext.Snapshot]()

  /** Update the properties cache for this context. */
  def update(props: PropList): Unit = {
    // Build the index first so a failure leaves the cache age growing rather than hiding it
    val snapshot = PropertiesContext.Snapshot(props)
    lastUpdateTime.set(clock.wallTime())
    ref.set(snapshot)
    logger.debug(s"properties updated from dynamodb, size = ${props.size}")
    updateLatch.get().countDown()
  }

  /** Record rows of the table that were left out because they are not properties. */
  def rowsSkipped(n: Int): Unit = {
    if (n > 0) skipped.increment(n)
  }

  /** Record a load that ran past the timeout and was replaced by a new one. */
  def loadAbandoned(): Unit = abandoned.increment()

  /** Record a load that failed, it is tried again on the next tick. */
  def loadFailed(): Unit = failed.increment()

  /**
    * Record the result of an abandoned load that was not used: it arrived after a newer load was
    * published, or it failed.
    */
  def loadStale(): Unit = stale.increment()

  /**
    * Returns true if properties have been updated at least once. Users of this class should
    * check that it has been properly initialized before consuming properties.
    */
  def initialized: Boolean = ref.get != null

  /** Return all properties. */
  def getAll: PropList = ref.get.all

  /** Return all properties for the specified cluster, sorted by key. */
  def getClusterProps(cluster: String): PropList = getCluster(cluster).props

  /**
    * Return the properties for the specified cluster with the encoded bodies. The result is
    * looked up in an index that is built when the properties are updated.
    */
  def getCluster(cluster: String): PropertiesContext.ClusterProps = {
    ref.get.clusters.getOrElse(cluster, PropertiesContext.ClusterProps.empty)
  }

  /** Used for testing. This returns a latch that will get updated along with properties. */
  private[archaius] def latch: CountDownLatch = {
    val latch = new CountDownLatch(1)
    updateLatch.set(latch)
    latch
  }
}

object PropertiesContext {

  /** Properties of one cluster, and the bodies for them that are built when first needed. */
  final class ClusterProps(val props: PropList) {

    /** Body for `Accept: application/json`. */
    lazy val json: String = Json.encode(props)

    /**
      * Body in the properties file format. The keys are sorted and the line with the time is
      * left out, so the body is the same for the same properties, on every request and every
      * instance.
      */
    lazy val text: String = {
      val ps = new Properties
      props.foreach(p => ps.setProperty(p.key, p.value))
      val writer = new StringWriter()
      ps.store(writer, s"count: ${ps.size}")
      dropDateLine(writer.toString)
    }
  }

  object ClusterProps {
    val empty: ClusterProps = new ClusterProps(Nil)
  }

  /** All properties and the index by cluster. */
  private[archaius] case class Snapshot(all: PropList, clusters: Map[String, ClusterProps])

  private[archaius] object Snapshot {

    def apply(all: PropList): Snapshot = {
      // Sorted by key so the JSON body does not depend on the order of the scan, the sort is
      // stable so rows with the same key keep their order
      val clusters = all
        .groupBy(_.cluster)
        .map { case (cluster, props) => cluster -> new ClusterProps(props.sortBy(_.key)) }
      Snapshot(all, clusters)
    }
  }

  /**
    * `Properties.store` writes the comment and then a line with the current time. Remove the
    * second line.
    */
  private[archaius] def dropDateLine(str: String): String = {
    val e1 = str.indexOf('\n')
    val e2 = if (e1 < 0) -1 else str.indexOf('\n', e1 + 1)
    if (e2 >= 0 && str.startsWith("#", e1 + 1)) str.substring(0, e1 + 1) + str.substring(e2 + 1)
    else str
  }
}
