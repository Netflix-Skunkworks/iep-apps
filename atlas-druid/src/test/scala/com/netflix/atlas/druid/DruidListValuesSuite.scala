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
import com.netflix.atlas.webapi.TagsApi.ListValuesRequest
import com.netflix.atlas.webapi.TagsApi.ValueListResponse
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import org.apache.pekko.actor.ActorRef
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.actor.Props
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.ContentTypes
import org.apache.pekko.http.scaladsl.model.HttpEntity
import org.apache.pekko.http.scaladsl.model.HttpRequest
import org.apache.pekko.http.scaladsl.model.HttpResponse
import org.apache.pekko.pattern.ask
import org.apache.pekko.util.Timeout

import scala.concurrent.Await
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.duration.*

/**
  * The values of a tag are merged from the answers of Druid as sorted lists, so each answer has
  * to be sorted, whatever the order and the number of the timestamps in it.
  */
class DruidListValuesSuite extends FunSuite {

  import DruidClient.*
  import DruidDatabaseActor.*

  private val config = ConfigFactory.load()

  private implicit val system: ActorSystem = ActorSystem(getClass.getSimpleName, config)

  private implicit val ec: ExecutionContext = system.dispatcher

  private val metadata = Metadata(
    List(
      DatasourceMetadata("ds_1", Datasource(List("dim_a"), List(Metric("m1", "LONG")))),
      DatasourceMetadata("ds_2", Datasource(List("dim_a"), List(Metric("m2", "LONG"))))
    )
  )

  private def entry(ts: String, values: String*): String = {
    val rs = values.map(v => s"""{"dimension":"dim_a","value":"$v","count":1}""")
    s"""{"timestamp":"$ts","result":[${rs.mkString(",")}]}"""
  }

  // Unsorted values, several timestamps and a value that is in both answers
  private def answer(query: String): String = {
    if (query.contains("ds_1"))
      s"[${entry("2026-12-22T00:00:00Z", "c", "a")},${entry("2026-12-22T00:01:00Z", "e", "b", "a")}]"
    else
      s"[${entry("2026-12-22T00:00:00Z", "f", "d")},${entry("2026-12-22T00:01:00Z", "c")}]"
  }

  private val server = {
    val handler: HttpRequest => Future[HttpResponse] = req => {
      req.entity.toStrict(10.seconds).map { e =>
        val body = answer(e.data.utf8String)
        HttpResponse(entity = HttpEntity(ContentTypes.`application/json`, body))
      }
    }
    Await.result(Http().newServerAt("localhost", 0).bind(handler), 10.seconds)
  }

  private val actor: ActorRef = {
    val port = server.localAddress.getPort
    val druidConfig = ConfigFactory
      .parseString(s"""uri = "http://localhost:$port/druid/v2"""")
      .withFallback(config.getConfig("atlas.druid"))
    val client = Http().superPool[AccessLogger]()
    val druidClient = new DruidClient(druidConfig, system, client)
    val ref =
      system.actorOf(Props(new DruidDatabaseActor(config, new DruidMetadataService, druidClient)))
    ref ! metadata
    ref
  }

  override def afterAll(): Unit = {
    Await.result(server.unbind(), 10.seconds)
    Await.result(system.terminate(), Duration.Inf)
    super.afterAll()
  }

  private def listValues(tq: TagQuery): List[String] = {
    val request = ListValuesRequest(tq, CallerContext.Anonymous)
    Await.result(actor.ask(request)(Timeout(10.seconds)), Duration.Inf) match {
      case ValueListResponse(vs) => vs
      case r                     => fail(s"unexpected response: $r")
    }
  }

  test("values of unsorted answers with several timestamps are sorted and distinct") {
    val vs = listValues(TagQuery(None, Some("dim_a")))
    assertEquals(vs, List("a", "b", "c", "d", "e", "f"))
  }

  test("limit keeps the first of the sorted values") {
    val vs = listValues(TagQuery(None, Some("dim_a"), limit = 4))
    assertEquals(vs, List("a", "b", "c", "d"))
  }
}
