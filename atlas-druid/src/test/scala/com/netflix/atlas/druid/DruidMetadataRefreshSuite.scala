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
package com.netflix.atlas.druid

import com.netflix.atlas.core.index.TagQuery
import com.netflix.atlas.pekko.AccessLogger
import com.netflix.atlas.pekko.CallerContext
import com.netflix.atlas.webapi.TagsApi.KeyListResponse
import com.netflix.atlas.webapi.TagsApi.ListKeysRequest
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import org.apache.pekko.actor.ActorRef
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.actor.Props
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.ContentTypes
import org.apache.pekko.http.scaladsl.model.HttpEntity
import org.apache.pekko.http.scaladsl.model.HttpMethods
import org.apache.pekko.http.scaladsl.model.HttpRequest
import org.apache.pekko.http.scaladsl.model.HttpResponse
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.pattern.ask
import org.apache.pekko.util.Timeout

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Await
import scala.concurrent.Future
import scala.concurrent.duration.*

/**
  * Checks which data sources are loaded when the segment metadata of one of them cannot be
  * used. With `datasource-ignore-metadata-failures` the data source is skipped, and the others
  * are available. Without it the refresh fails and nothing is loaded.
  */
class DruidMetadataRefreshSuite extends FunSuite {

  private implicit val system: ActorSystem = ActorSystem(getClass.getSimpleName)

  private def json(body: String): Future[HttpResponse] = {
    val entity = HttpEntity(ContentTypes.`application/json`, body)
    Future.successful(HttpResponse(StatusCodes.OK, entity = entity))
  }

  private val goodMetadata =
    """[{"columns":{
      |  "__time":{"type":"LONG","hasMultipleValues":false,"size":1,"cardinality":null,"errorMessage":null},
      |  "dim_good":{"type":"STRING","hasMultipleValues":false,"size":1,"cardinality":1,"errorMessage":null}
      |},"aggregators":{"m":{"type":"doubleSum"}},"queryGranularity":"minute"}]""".stripMargin

  // Without a query granularity the conversion to a data source fails
  private val badMetadata = """[{"columns":{},"aggregators":{"m":{"type":"doubleSum"}}}]"""

  // The number of metadata requests that were answered for each data source
  private val goodRequests = new AtomicInteger()
  private val badRequests = new AtomicInteger()

  private val server = {
    implicit val ec: scala.concurrent.ExecutionContext = system.dispatcher
    val handler: HttpRequest => Future[HttpResponse] = { req =>
      if (req.method == HttpMethods.GET) {
        json("""["good","bad"]""")
      } else {
        req.entity.toStrict(5.seconds).flatMap { entity =>
          if (entity.data.utf8String.contains("\"dataSource\":\"bad\"")) {
            badRequests.incrementAndGet()
            json(badMetadata)
          } else {
            goodRequests.incrementAndGet()
            json(goodMetadata)
          }
        }
      }
    }
    Await.result(Http().newServerAt("localhost", 0).bind(handler), 10.seconds)
  }

  private def newActor(ignoreFailures: Boolean): ActorRef = {
    val config: Config = ConfigFactory
      .parseString(s"atlas.druid.datasource-ignore-metadata-failures = $ignoreFailures")
      .withFallback(ConfigFactory.load())
      .resolve()
    val port = server.localAddress.getPort
    val druidConfig = ConfigFactory
      .parseString(s"""uri = "http://localhost:$port/druid/v2"""")
      .withFallback(config.getConfig("atlas.druid"))
    val client = Http().superPool[AccessLogger]()
    val druidClient = new DruidClient(druidConfig, system, client)
    system.actorOf(Props(new DruidDatabaseActor(config, new DruidMetadataService, druidClient)))
  }

  override def afterAll(): Unit = {
    Await.result(server.unbind(), 10.seconds)
    Await.result(system.terminate(), Duration.Inf)
    super.afterAll()
  }

  private def listKeys(actor: ActorRef): List[String] = {
    val request = ListKeysRequest(TagQuery(None), CallerContext.Anonymous)
    Await.result(actor.ask(request)(Timeout(10.seconds)), Duration.Inf) match {
      case KeyListResponse(vs) => vs
      case r                   => fail(s"unexpected response: $r")
    }
  }

  /** Wait for the refresh on startup to finish, the actor loads the metadata when it starts. */
  private def awaitRefresh(actor: ActorRef, done: () => Boolean): List[String] = {
    val deadline = System.nanoTime() + 10.seconds.toNanos
    while (!done() && System.nanoTime() < deadline) {
      Thread.sleep(50)
    }
    // The metadata is set after the last answer, so allow it to be processed
    Thread.sleep(500)
    listKeys(actor)
  }

  test("ignore failures: a data source that cannot be converted is skipped") {
    badRequests.set(0)
    val actor = newActor(ignoreFailures = true)
    val keys = awaitRefresh(actor, () => badRequests.get() > 0)
    assert(badRequests.get() > 0)
    assert(keys.contains("dim_good"), keys.toString)
  }

  test("do not ignore failures: the refresh fails and keeps what it had") {
    badRequests.set(0)
    val actor = newActor(ignoreFailures = false)
    val keys = awaitRefresh(actor, () => badRequests.get() > 0)
    assert(badRequests.get() > 0)
    assert(!keys.contains("dim_good"), keys.toString)
  }
}
