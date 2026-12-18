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

import java.net.ConnectException
import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentLinkedQueue
import com.netflix.atlas.core.index.TagQuery
import com.netflix.atlas.core.model.Query
import com.netflix.atlas.eval.graph.DefaultSettings
import com.netflix.atlas.eval.graph.Grapher
import com.netflix.atlas.pekko.AccessLogger
import com.netflix.atlas.pekko.CallerContext
import com.netflix.atlas.pekko.Principal
import com.netflix.atlas.webapi.GraphApi.DataRequest
import com.netflix.atlas.webapi.GraphApi.DataResponse
import com.netflix.atlas.webapi.TagsApi.ListValuesRequest
import com.netflix.atlas.webapi.TagsApi.ValueListResponse
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import org.apache.pekko.actor.ActorRef
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.actor.Props
import org.apache.pekko.http.scaladsl.model.HttpHeader
import org.apache.pekko.http.scaladsl.model.HttpMethods
import org.apache.pekko.http.scaladsl.model.HttpRequest
import org.apache.pekko.http.scaladsl.model.HttpResponse
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.model.Uri
import org.apache.pekko.http.scaladsl.model.headers.RawHeader
import org.apache.pekko.pattern.ask
import org.apache.pekko.stream.scaladsl.Flow
import org.apache.pekko.util.Timeout

import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*
import scala.util.Failure
import scala.util.Success

/**
  * Checks that the identity of the caller established for an incoming request makes it all the
  * way to the requests sent to druid. The unit tests for `DruidClient` only cover the header
  * being attached when a token is passed in explicitly, they would not notice if the actor
  * stopped extracting the token from the request.
  */
class DruidCallerPropagationSuite extends FunSuite {

  import DruidClient.*
  import DruidDatabaseActor.*

  private val config = ConfigFactory.load()

  private implicit val system: ActorSystem = ActorSystem(getClass.getSimpleName)

  private implicit val timeout: Timeout = Timeout(10.seconds)

  private val caller = CallerContext(
    Principal(Principal.Kind.App, "atlas-druid"),
    Principal(Principal.Kind.User, "someuser"),
    Some("e2e-token-value")
  )

  private val metadata = Metadata(
    List(
      DatasourceMetadata("ds_1", Datasource(List("a", "b"), List(Metric("m1", "LONG"))))
    )
  )

  /**
    * Actor wired to a client that records the requests sent to druid. The metadata refresh
    * triggered on startup uses a GET, it is failed so it cannot overwrite the metadata that
    * is pushed in by the test.
    */
  private def newActor(requests: ConcurrentLinkedQueue[HttpRequest]): ActorRef = {
    val client = Flow[(HttpRequest, AccessLogger)]
      .map {
        case (req, logger) =>
          requests.add(req)
          val result =
            if (req.method == HttpMethods.GET)
              Failure(new ConnectException("metadata refresh disabled for test"))
            else
              Success(emptyArrayResponse)
          result -> logger
      }
    val druidClient = new DruidClient(config.getConfig("atlas.druid"), system, client)
    val ref =
      system.actorOf(Props(new DruidDatabaseActor(config, new DruidMetadataService, druidClient)))
    ref ! metadata
    ref
  }

  private def emptyArrayResponse: HttpResponse = {
    HttpResponse(StatusCodes.OK, entity = "[]".getBytes(StandardCharsets.UTF_8))
  }

  /** Tokens seen on the query requests, the metadata GET requests are not caller specific. */
  private def queryTokens(requests: ConcurrentLinkedQueue[HttpRequest]): List[Option[String]] = {
    requests.asScala.toList
      .filter(_.method == HttpMethods.POST)
      .map(_.getHeader(e2eTokenHeaderName).toScala.map(_.value))
  }

  private def toDataRequest(uri: String, caller: CallerContext): DataRequest = {
    val grapher = Grapher(DefaultSettings(config))
    DataRequest(grapher.toGraphConfig(HttpRequest(uri = Uri(uri)), caller))
  }

  override def afterAll(): Unit = {
    Await.result(system.terminate(), Duration.Inf)
    super.afterAll()
  }

  test("data request relays the e2e token to druid") {
    val requests = new ConcurrentLinkedQueue[HttpRequest]
    val ref = newActor(requests)
    val request = toDataRequest("/api/v1/graph?q=name,m1,:eq,:sum", caller)
    Await.result((ref ? request).mapTo[DataResponse], Duration.Inf)
    assertEquals(queryTokens(requests), List(Some("e2e-token-value")))
  }

  test("data request without a token does not set the header") {
    val requests = new ConcurrentLinkedQueue[HttpRequest]
    val ref = newActor(requests)
    val request = toDataRequest("/api/v1/graph?q=name,m1,:eq,:sum", CallerContext.Anonymous)
    Await.result((ref ? request).mapTo[DataResponse], Duration.Inf)
    assertEquals(queryTokens(requests), List(None))
  }

  /**
    * Send a fetch that produces two Druid queries with the given headers on the incoming request
    * and return the queries that were sent to Druid.
    */
  private def fetchQueries(headers: List[RawHeader]): List[HttpRequest] = {
    val requests = new ConcurrentLinkedQueue[HttpRequest]
    val ref = newActor(requests)
    val inbound = HttpRequest(
      uri = Uri("/api/v2/fetch?q=name,m1,:eq,:sum,name,m1,:eq,:sum,(,a,),:by"),
      headers = headers :+ RawHeader("X-Request-Id", "atlas-ingress")
    )
    val grapher = Grapher(DefaultSettings(config))
    val request = DataRequest(grapher.toGraphConfig(inbound, caller))
    Await.result((ref ? request).mapTo[DataResponse], Duration.Inf)

    val queries = requests.asScala.toList.filter(_.method == HttpMethods.POST)
    assertEquals(queries.size, 2)
    queries
  }

  test("fetch relays the incoming B3 context to each Druid query") {
    val headers = List(
      RawHeader("X-B3-TraceId", "463ac35c9f6413ad48485a3953bb6124"),
      RawHeader("X-B3-SpanId", "a2fb4a1d1a96d312"),
      RawHeader("X-B3-Sampled", "0")
    )
    fetchQueries(headers).foreach { query =>
      assertEquals(query.headers.filter(_.lowercaseName().startsWith("x-b3-")).toList, headers)
      assert(!query.headers.exists(_.is("x-request-id")))
    }
  }

  /** Names of the headers that Atlas treats as trace context, baggage is intentionally absent. */
  private val traceHeaderNames = Set(
    "traceparent",
    "tracestate",
    "b3",
    "x-b3-traceid",
    "x-b3-spanid",
    "x-b3-parentspanid",
    "x-b3-sampled",
    "x-b3-flags"
  )

  private def relayedTraceHeaders(query: HttpRequest): List[HttpHeader] = {
    query.headers.filter(h => traceHeaderNames.contains(h.lowercaseName())).toList
  }

  test("fetch relays the incoming W3C trace context to each Druid query") {
    val headers = List(
      RawHeader("traceparent", "00-463ac35c9f6413ad48485a3953bb6124-a2fb4a1d1a96d312-00"),
      RawHeader("tracestate", "congo=t61rcWkgMzE")
    )
    fetchQueries(headers).foreach { query =>
      assertEquals(relayedTraceHeaders(query), headers)
      assert(!query.headers.exists(_.is("x-request-id")))
    }
  }

  test("fetch relays the single header B3 and the remaining B3 headers to each Druid query") {
    val headers = List(
      RawHeader("b3", "463ac35c9f6413ad48485a3953bb6124-a2fb4a1d1a96d312-1-b7ad6b7169203331"),
      RawHeader("X-B3-ParentSpanId", "b7ad6b7169203331"),
      RawHeader("X-B3-Flags", "1")
    )
    fetchQueries(headers).foreach { query =>
      assertEquals(relayedTraceHeaders(query), headers)
    }
  }

  test("fetch does not relay baggage to the Druid queries") {
    val trace = RawHeader("traceparent", "00-463ac35c9f6413ad48485a3953bb6124-a2fb4a1d1a96d312-01")
    val headers = List(trace, RawHeader("baggage", "userId=alice"))
    fetchQueries(headers).foreach { query =>
      assertEquals(relayedTraceHeaders(query), List(trace))
      assert(!query.headers.exists(_.is("baggage")))
    }
  }

  test("request without trace context does not set trace headers") {
    val requests = new ConcurrentLinkedQueue[HttpRequest]
    val ref = newActor(requests)
    val request = toDataRequest("/api/v1/graph?q=name,m1,:eq,:sum", caller)
    Await.result((ref ? request).mapTo[DataResponse], Duration.Inf)
    val queries = requests.asScala.toList.filter(_.method == HttpMethods.POST)
    assertEquals(queries.size, 1)
    assertEquals(relayedTraceHeaders(queries.head), Nil)
  }

  test("list values request relays the e2e token to druid") {
    val requests = new ConcurrentLinkedQueue[HttpRequest]
    val ref = newActor(requests)
    val tq = TagQuery(Some(Query.Equal("name", "m1")), Some("a"))
    Await.result((ref ? ListValuesRequest(tq, caller)).mapTo[ValueListResponse], Duration.Inf)
    assertEquals(queryTokens(requests), List(Some("e2e-token-value")))
  }

  test("list values request without a token does not set the header") {
    val requests = new ConcurrentLinkedQueue[HttpRequest]
    val ref = newActor(requests)
    val tq = TagQuery(Some(Query.Equal("name", "m1")), Some("a"))
    Await.result((ref ? ListValuesRequest(tq)).mapTo[ValueListResponse], Duration.Inf)
    assertEquals(queryTokens(requests), List(None))
  }
}
