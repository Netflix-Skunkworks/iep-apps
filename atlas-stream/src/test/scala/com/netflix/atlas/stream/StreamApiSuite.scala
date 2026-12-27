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
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.testkit.RouteTestTimeout
import com.netflix.atlas.eval.stream.Evaluator
import com.netflix.atlas.json3.Json
import com.netflix.atlas.pekko.testkit.MUnitRouteSuite
import com.netflix.spectator.api.NoopRegistry
import com.typesafe.config.ConfigFactory

import scala.concurrent.duration.*

class StreamApiSuite extends MUnitRouteSuite {

  private implicit val routeTestTimeout: RouteTestTimeout = RouteTestTimeout(5.second)

  private val config = ConfigFactory.load()
  private val system = ActorSystem(getClass.getSimpleName)
  private val evaluator = new Evaluator(config, new NoopRegistry, system)
  private val routes = new StreamApi(config, null, evaluator).routes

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

  test("v1 validate: step is taken from the uri") {
    // Hi-res streams (step < 60s) must restrict name and nf.app, the default step does not
    val base = "http://localhost/api/v1/graph?q=name,cpu,:eq,:sum"
    val hiRes = s"$base&step=10s"
    val restricted =
      "http://localhost/api/v1/graph?q=nf.app,www,:eq,name,cpu,:eq,:and,:sum&step=10s"
    assertEquals(validate(base, hiRes, restricted), List("info", "error", "info"))
  }

  test("v1 validate: bad uri is an error") {
    assertEquals(validate("http://unknown-host/api/v1/graph?q=name,cpu,:eq"), List("error"))
  }
}
