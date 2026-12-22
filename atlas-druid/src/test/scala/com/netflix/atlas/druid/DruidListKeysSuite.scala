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
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import org.apache.pekko.actor.ActorRef
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.actor.Props
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.HttpRequest
import org.apache.pekko.http.scaladsl.model.HttpResponse
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.pattern.ask
import org.apache.pekko.util.Timeout

import scala.concurrent.Await
import scala.concurrent.Future
import scala.concurrent.duration.*

/**
  * The list of tag keys is answered from the metadata, with the same offset and limit as the
  * other lists, so a client can page through it.
  */
class DruidListKeysSuite extends FunSuite {

  import DruidClient.*
  import DruidDatabaseActor.*

  private val config = ConfigFactory.load()

  private implicit val system: ActorSystem = ActorSystem(getClass.getSimpleName, config)

  private val metadata = Metadata(
    List(
      DatasourceMetadata(
        "ds_1",
        Datasource(List("dim_a", "dim_b", "dim_c", "dim_d"), List(Metric("m1", "LONG")))
      ),
      // Shares keys with the first datasource, the limit must apply to the distinct keys
      DatasourceMetadata(
        "ds_2",
        Datasource(List("dim_a", "dim_b", "dim_e"), List(Metric("m2", "LONG")))
      )
    )
  )

  // The keys come from the metadata, so druid is not used. The refresh on startup fails and
  // keeps the metadata that was set.
  private val server = {
    val handler: HttpRequest => Future[HttpResponse] =
      _ => Future.successful(HttpResponse(StatusCodes.ServiceUnavailable))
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

  private def listKeys(tq: TagQuery): List[String] = {
    val request = ListKeysRequest(tq, CallerContext.Anonymous)
    Await.result(actor.ask(request)(Timeout(10.seconds)), Duration.Inf) match {
      case KeyListResponse(vs) => vs
      case r                   => fail(s"unexpected response: $r")
    }
  }

  test("all keys, sorted and distinct") {
    val vs = listKeys(TagQuery(None))
    assertEquals(vs, vs.distinct.sorted)
    val dims = Set("dim_a", "dim_b", "dim_c", "dim_d", "dim_e")
    assert(dims.subsetOf(vs.toSet), vs.toString)
  }

  test("limit is applied to the distinct keys") {
    val all = listKeys(TagQuery(None))
    assert(all.size > 2, all.toString)
    assertEquals(listKeys(TagQuery(None, limit = 2)), all.take(2))
    assertEquals(listKeys(TagQuery(None, limit = 1)), all.take(1))
    assertEquals(listKeys(TagQuery(None, limit = all.size + 1)), all)
    assertEquals(listKeys(TagQuery(None, limit = 0)), Nil)
  }

  test("offset and limit page through the list") {
    val all = listKeys(TagQuery(None))
    val pages = List.newBuilder[String]
    var offset = ""
    var done = false
    while (!done) {
      val page = listKeys(TagQuery(None, offset = offset, limit = 2))
      assert(page.size <= 2, page.toString)
      pages ++= page
      if (page.size < 2) done = true else offset = page.last
    }
    assertEquals(pages.result(), all)
  }
}
