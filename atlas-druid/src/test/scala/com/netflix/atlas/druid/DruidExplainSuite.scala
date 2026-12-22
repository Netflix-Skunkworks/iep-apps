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

import com.netflix.atlas.eval.graph.DefaultSettings
import com.netflix.atlas.eval.graph.Grapher
import com.netflix.atlas.pekko.AccessLogger
import com.netflix.atlas.pekko.CallerContext
import com.netflix.atlas.webapi.GraphApi.DataRequest
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import org.apache.pekko.actor.ActorRef
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.actor.Props
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.HttpRequest
import org.apache.pekko.http.scaladsl.model.HttpResponse
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.model.Uri
import org.apache.pekko.pattern.ask
import org.apache.pekko.util.Timeout

import scala.concurrent.Await
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.Failure

/**
  * The explain request is answered by the actor like the fetch. A query that cannot be planned
  * has to be answered with the failure, and not left to the ask timeout of the API.
  */
class DruidExplainSuite extends FunSuite {

  import DruidClient.*
  import DruidDatabaseActor.*
  import ExplainApi.*

  private val config = ConfigFactory.load()

  private implicit val system: ActorSystem = ActorSystem(getClass.getSimpleName, config)

  private val metadata = Metadata(
    List(
      DatasourceMetadata("ds_1", Datasource(List("a", "b"), List(Metric("m1", "LONG"))))
    )
  )

  // Planning uses the metadata that was set, druid is not called. The refresh on startup fails
  // and keeps that metadata.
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

  private def explain(uri: String): Any = {
    val grapher = Grapher(DefaultSettings(config))
    val graphCfg = grapher.toGraphConfig(HttpRequest(uri = Uri(uri)), CallerContext.Anonymous)
    val request = ExplainRequest(DataRequest(graphCfg))
    Await.result(actor.ask(request)(Timeout(10.seconds)), Duration.Inf)
  }

  test("explain a query") {
    explain("/api/v1/graph?q=name,m1,:eq,:sum") match {
      case vs: List[?] =>
        assertEquals(vs.size, 1)
        val m = vs.head.asInstanceOf[Map[String, Any]]
        assertEquals(m("data-expr"), "name,m1,:eq,:sum")
      case r => fail(s"unexpected response: $r")
    }
  }

  test("explain intervals start one step before the requested start, as fetch does") {
    val step = 60000L
    val start = 1700000000000L - 1700000000000L % step
    val uri = s"/api/v1/graph?q=name,m1,:eq,:sum&s=$start&e=${start + 10 * step}&step=PT1M"
    explain(uri) match {
      case vs: List[?] =>
        val q = vs.head.asInstanceOf[Map[String, Any]]("druid-query").toString
        val expected = java.time.Instant.ofEpochMilli(start - step).toString
        assert(q.contains(expected), s"$expected not in $q")
      case r => fail(s"unexpected response: $r")
    }
  }

  test("explain a query that cannot be planned replies with the failure") {
    // :all is not supported by druid
    val start = System.nanoTime()
    explain("/api/v1/graph?q=name,m1,:eq,:all") match {
      case Failure(e) => assert(e.isInstanceOf[UnsupportedOperationException], e.toString)
      case r          => fail(s"expected a failure, got: $r")
    }
    assert((System.nanoTime() - start).nanos < 5.seconds)
  }

  test("api rethrows the failure so the handler can choose the status") {
    val e = intercept[IllegalArgumentException](
      ExplainApi.toResponse(Failure(new IllegalArgumentException("bad")))
    )
    assertEquals(e.getMessage, "bad")
  }

  test("api encodes an explanation") {
    val response = ExplainApi.toResponse(List(Map("data-expr" -> "x")))
    assertEquals(response.status, StatusCodes.OK)
  }
}
