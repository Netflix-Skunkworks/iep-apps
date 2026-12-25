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

import com.netflix.atlas.json3.Json
import com.netflix.atlas.pekko.RequestHandler
import com.netflix.atlas.webapi.TagsApi.ListValuesRequest
import com.netflix.atlas.webapi.TagsApi.ValueListResponse
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import org.apache.pekko.actor.Actor
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.actor.Props
import org.apache.pekko.actor.Status
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.HttpRequest
import org.apache.pekko.http.scaladsl.model.StatusCode
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.model.Uri
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.server.ExceptionHandler
import org.apache.pekko.http.scaladsl.unmarshalling.Unmarshal

import scala.concurrent.Await
import scala.concurrent.duration.*

/**
  * Checks the order of the output of the foreach endpoint. The values of a key are listed by
  * the `db` actor, which is replaced here with one that answers from a fixed set of values.
  */
class ForeachApiSuite extends FunSuite {

  private val config = ConfigFactory.load()

  private implicit val system: ActorSystem = ActorSystem(getClass.getSimpleName, config)

  private val values = Map(
    "a"         -> List("a1", "a2"),
    "b"         -> List("b1", "b2"),
    "c"         -> List("c1", "c2", "c3", "c4"),
    "nf.region" -> List("ap-northeast-1", "eu-west-1", "us-east-1", "us-west-2"),
    "big"       -> (1 to 11).map(i => f"v$i%02d").toList
  )

  system.actorOf(
    Props(new Actor {

      override def receive: Receive = {
        case ListValuesRequest(tq, _) if tq.key.contains("bad") =>
          sender() ! Status.Failure(new IllegalStateException("listing failed"))
        case ListValuesRequest(tq, _) => sender() ! ValueListResponse(values(tq.key.get))
      }
    }),
    "db"
  )

  // The handler that is used for the requests of the service, to see the status of a failure
  private val handler = ExceptionHandler {
    case t: Throwable => complete(RequestHandler.errorResponse(t))
  }

  private def bind(config: Config) = {
    val api = new ForeachApi(config, system)
    Await.result(
      Http().newServerAt("localhost", 0).bind(handleExceptions(handler)(api.routes)),
      10.seconds
    )
  }

  private val server = bind(config)

  // A server that expands to at most 4 items
  private val limited = bind(
    ConfigFactory.parseString("atlas.druid.foreach-max-items = 4").withFallback(config)
  )

  override def afterAll(): Unit = {
    Await.result(server.unbind(), 10.seconds)
    Await.result(limited.unbind(), 10.seconds)
    Await.result(system.terminate(), Duration.Inf)
    super.afterAll()
  }

  private def get(query: String, s: Http.ServerBinding = server): (StatusCode, String) = {
    val uri = Uri(s"http://localhost:${s.localAddress.getPort}/api/v1/foreach?$query")
    val future = Http().singleRequest(HttpRequest(uri = uri))
    val response = Await.result(future, 10.seconds)
    val body = Await.result(Unmarshal(response.entity).to[String], 10.seconds)
    response.status -> body
  }

  private def foreach(query: String): List[ForeachApi.Item] = {
    val (status, body) = get(query)
    assertEquals(status, StatusCodes.OK, body)
    Json.decode[List[ForeachApi.Item]](body)
  }

  test("keys are expanded in the order of the uri") {
    val items = foreach("q=name,m,:eq,:sum&in=name,m,:eq&k=a&k=b")
    assertEquals(
      items.map(_.tags),
      List(
        Map("a" -> "a1", "b" -> "b1"),
        Map("a" -> "a1", "b" -> "b2"),
        Map("a" -> "a2", "b" -> "b1"),
        Map("a" -> "a2", "b" -> "b2")
      )
    )
  }

  test("expressions are listed in the order they were written") {
    val items = foreach("q=name,m,:eq,:sum,name,m,:eq,:count&in=name,m,:eq")
    assertEquals(items.size, 1)
    assertEquals(items.head.q, "name,m,:eq,:sum,name,m,:eq,:count")
  }

  test("a graph expression that is empty is a bad request") {
    val (status, body) = get("q=&in=name,m,:eq")
    assertEquals(status, StatusCodes.BadRequest, body)
    assert(body.contains("invalid graph expression"), body)
  }

  test("a graph expression that is not an expression is a bad request") {
    val (status, body) = get("q=abc&in=name,m,:eq")
    assertEquals(status, StatusCodes.BadRequest, body)
    assert(body.contains("invalid graph expression"), body)
  }

  test("an in query that is not part of q is a bad request") {
    val (status, body) = get("q=name,m,:eq,:sum&in=name,other,:eq&k=a")
    assertEquals(status, StatusCodes.BadRequest, body)
    assert(body.contains("not part of q"), body)
  }

  test("an in query must be a whole query of q, not a part of one") {
    val (status, body) = get("q=name,m,:eq,c,d,:eq,:and,:sum&in=name,m,:eq&k=a")
    assertEquals(status, StatusCodes.BadRequest, body)
    assert(body.contains("not part of q"), body)
  }

  test("an in query that is a whole query of q is rewritten") {
    val items = foreach("q=name,m,:eq,c,d,:eq,:and,:sum&in=name,m,:eq,c,d,:eq,:and&k=a")
    assertEquals(items.map(_.tags), List(Map("a" -> "a1"), Map("a" -> "a2")))
  }

  test("an in query is not checked when there are no keys") {
    val items = foreach("q=name,m,:eq,:sum&in=name,other,:eq")
    assertEquals(items.size, 1)
  }

  test("a failure to list the values after the first item is an error response") {
    val (status, body) = get("q=name,m,:eq,:sum&in=name,m,:eq&k=a&k=bad")
    assertNotEquals(status, StatusCodes.OK, body)
    assert(body.contains("listing failed"), body)
    assert(!body.startsWith("["), body)
  }

  test("an expansion at the maximum is listed") {
    // 2 * 2 = 4 items
    val (status, body) = get("q=name,m,:eq,:sum&in=name,m,:eq&k=a&k=b", limited)
    assertEquals(status, StatusCodes.OK, body)
    assertEquals(Json.decode[List[ForeachApi.Item]](body).size, 4)
  }

  test("an expansion over the maximum is a bad request") {
    // 2 * 4 = 8 items
    val (status, body) = get("q=name,m,:eq,:sum&in=name,m,:eq&k=a&k=c", limited)
    assertEquals(status, StatusCodes.BadRequest, body)
    assert(body.contains("too many items"), body)
  }

  test("the default maximum lists a foreach by region, the use seen in production") {
    val items = foreach("q=name,m,:eq,:sum,(,nf.region,),:by&in=name,m,:eq&k=nf.region")
    assertEquals(items.size, 4)
  }

  test("the default maximum lists a foreach of 11 * 11 items") {
    val items = foreach("q=name,m,:eq,:sum&in=name,m,:eq&k=big&k=big")
    assertEquals(items.size, 121)
  }

  test("the default maximum rejects a foreach of 11 * 11 * 11 items") {
    val (status, body) = get("q=name,m,:eq,:sum&in=name,m,:eq&k=big&k=big&k=big")
    assertEquals(status, StatusCodes.BadRequest, body)
  }
}
