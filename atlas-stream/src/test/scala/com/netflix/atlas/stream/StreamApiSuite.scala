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
package com.netflix.atlas.stream

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.model.ContentTypes
import org.apache.pekko.http.scaladsl.model.HttpEntity
import org.apache.pekko.http.scaladsl.model.HttpRequest
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.util.ByteString
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.testkit.RouteTestTimeout
import com.netflix.atlas.eval.stream.Evaluator
import com.netflix.atlas.json3.Json
import com.netflix.atlas.pekko.testkit.MUnitRouteSuite
import com.netflix.spectator.api.NoopRegistry
import com.typesafe.config.ConfigFactory

import scala.concurrent.Await
import scala.concurrent.duration.*

class StreamApiSuite extends MUnitRouteSuite {

  private implicit val routeTestTimeout: RouteTestTimeout = RouteTestTimeout(5.second)

  private val config = ConfigFactory.load()
  private val system = ActorSystem(getClass.getSimpleName)
  private val evaluator = new Evaluator(config, new NoopRegistry, system)
  private val evalService = new EvalService(config, new NoopRegistry, evaluator, system)
  private val routes = new StreamApi(config, evalService, evaluator).routes

  override def afterAll(): Unit = {
    system.terminate()
    super.afterAll()
  }

  /** Types of the results of `/api/v1/validate`, in the order of the uris. */
  private def validate(uris: String*): List[String] = {
    val entity = HttpEntity(ContentTypes.`application/json`, Json.encode(uris.toList))
    var types = List.empty[String]
    Post("/api/v1/validate", entity) ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      types = Json
        .decode[List[Map[String, Any]]](responseAs[String])
        .map(_("result").asInstanceOf[Map[String, Any]]("type").toString)
    }
    types
  }

  /**
    * The first second of an event stream. The routes of a stream never end, so the response is
    * read as it comes and not with `check`, which waits for all of it.
    */
  private def events(request: HttpRequest): String = {
    val response = Await.result(Route.toFunction(routes)(system)(request), 5.seconds)
    val bytes =
      response.entity.dataBytes.takeWithin(1.second).runWith(Sink.fold(ByteString.empty)(_ ++ _))
    Await.result(bytes, 5.seconds).utf8String
  }

  private val q = "q=nf.app,www,:eq,name,cpu,:eq,:and,:sum"
  private val refused = "uri must be http or https with a host"

  test("stream path: a relative uri is refused") {
    val body = events(Get(s"/stream/api/v1/graph?$q"))
    assert(body.contains(refused), body)
    assert(!body.contains("Validation Passed"), body)
  }

  test("stream path: a local uri is refused") {
    val body = events(Get(s"/stream/file:///etc/passwd?$q"))
    assert(body.contains(refused), body)
  }

  test("stream path: an http uri is accepted") {
    val body = events(Get(s"/stream/http://localhost/api/v1/graph?$q"))
    assert(body.contains("Validation Passed"), body)
    assert(!body.contains(refused), body)
  }

  test("sse: only remote uris are accepted") {
    def sse(uri: String): String = {
      val json = Json.encode(List(Map("id" -> "1", "uri" -> uri)))
      events(Post("/sse", HttpEntity(ContentTypes.`application/json`, json)))
    }
    assert(sse(s"synthetic://test/?$q").contains(refused))
    assert(sse(s"http://localhost/api/v1/graph?$q").contains("Validation Passed"))
  }

  test("v2 validate: only remote uris are accepted") {
    val json = Json.encode(List(Map("id" -> "1", "uri" -> s"file:///etc/passwd?$q")))
    Post("/api/v2/validate", HttpEntity(ContentTypes.`application/json`, json)) ~> routes ~> check {
      assert(responseAs[String].contains(refused))
    }
  }

  test("v1 validate: step is taken from the uri") {
    // Hi-res streams (step < 60s) must restrict name and nf.app, the default step does not
    val base = "http://localhost/api/v1/graph?q=name,cpu,:eq,:sum"
    val hiRes = s"$base&step=10s"
    val restricted =
      "http://localhost/api/v1/graph?q=nf.app,www,:eq,name,cpu,:eq,:and,:sum&step=10s"
    assertEquals(validate(base, hiRes, restricted), List("info", "error", "info"))
  }

  test("v1 validate: only remote uris are allowed") {
    val q = "q=nf.app,www,:eq,name,cpu,:eq,:and,:sum"
    assertEquals(
      validate(s"file:///etc/passwd?$q", s"api/v1/graph?$q", s"synthetic://test/?$q"),
      List("error", "error", "error")
    )
  }

  test("v1 validate: bad uri is an error") {
    assertEquals(validate("http://unknown-host/api/v1/graph?q=name,cpu,:eq"), List("error"))
  }
}
