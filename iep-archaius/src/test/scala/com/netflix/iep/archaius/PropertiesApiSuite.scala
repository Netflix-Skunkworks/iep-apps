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

import java.io.StringReader
import java.util.Properties
import org.apache.pekko.http.scaladsl.model.HttpHeader
import org.apache.pekko.http.scaladsl.model.HttpResponse
import org.apache.pekko.http.scaladsl.model.MediaTypes
import org.apache.pekko.http.scaladsl.model.StatusCode
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.model.headers.*
import org.apache.pekko.http.scaladsl.testkit.RouteTestTimeout
import com.netflix.atlas.pekko.RequestHandler
import com.netflix.atlas.pekko.testkit.MUnitRouteSuite
import com.netflix.atlas.json3.Json
import com.netflix.spectator.api.DefaultRegistry
import com.netflix.spectator.api.ManualClock

class PropertiesApiSuite extends MUnitRouteSuite {

  import scala.concurrent.duration.*
  private implicit val routeTestTimeout: RouteTestTimeout = RouteTestTimeout(5.second)

  private val clock = new ManualClock()
  private val registry = new DefaultRegistry(clock)
  private val propContext = new PropertiesContext(registry)
  private val endpoint = new PropertiesApi(propContext, system)
  private val routes = RequestHandler.standardOptions(endpoint.routes)

  private def assertJsonContentType(response: HttpResponse): Unit = {
    assertEquals(response.entity.contentType.mediaType, MediaTypes.`application/json`)
  }

  private def assertResponse(response: HttpResponse, expected: StatusCode): Unit = {
    assertEquals(response.status, expected)
    assertJsonContentType(response)
  }

  test("no asg") {
    Get("/api/v1/property") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("empty") {
    propContext.update(Nil)
    Get("/api/v1/property?asg=foo-main-v001") ~>
      addHeader(Accept(MediaTypes.`application/json`)) ~>
      routes ~>
      check {
        assertResponse(response, StatusCodes.OK)
        assertEquals(responseAs[String], "[]")
      }
  }

  test("properties response") {
    propContext.update(
      List(
        PropertiesApi.Property("foo-main::a", "foo-main", "a", "b", 12345L),
        PropertiesApi.Property("foo-main::1", "foo-main", "1", "2", 12345L),
        PropertiesApi.Property("bar-main::c", "bar-main", "c", "d", 12345L)
      )
    )
    Get("/api/v1/property?asg=foo-main-v001") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      val props = new Properties
      props.load(new StringReader(responseAs[String]))
      assertEquals(props.size, 2)
      assertEquals(props.getProperty("a"), "b")
      assertEquals(props.getProperty("1"), "2")
    }
  }

  private def plain(asg: String): String = {
    var body = ""
    Get(s"/api/v1/property?asg=$asg") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
      body = responseAs[String]
    }
    body
  }

  test("properties body is the same for the same properties") {
    val props = List(
      PropertiesApi.Property("foo-main::z", "foo-main", "z", "1", 1L),
      PropertiesApi.Property("bar-main::c", "bar-main", "c", "d", 1L),
      PropertiesApi.Property("foo-main::a", "foo-main", "a", "2", 1L),
      PropertiesApi.Property("foo-main::m.k", "foo-main", "m.k", "3", 1L)
    )
    propContext.update(props)
    val first = plain("foo-main-v001")
    // `Properties.store` uses the system clock, not `clock`, so wait for the date line to change
    Thread.sleep(1100L)
    propContext.update(props.reverse)
    val second = plain("foo-main-v002")
    assertEquals(second, first)
    assertEquals(first.linesIterator.toList, List("#count: 3", "a=2", "m.k=3", "z=1"))
  }

  test("json body is sorted by key") {
    propContext.update(
      List(
        PropertiesApi.Property("foo-main::z", "foo-main", "z", "1", 1L),
        PropertiesApi.Property("foo-main::a", "foo-main", "a", "2", 1L)
      )
    )
    Get("/api/v1/property?asg=foo-main-v001") ~>
      addHeader(Accept(MediaTypes.`application/json`)) ~>
      routes ~>
      check {
        val props = Json.decode[List[PropertiesApi.Property]](responseAs[String])
        assertEquals(props.map(_.key), List("a", "z"))
      }
  }

  test("a cluster with no properties has an empty body") {
    propContext.update(List(PropertiesApi.Property("foo-main::a", "foo-main", "a", "b", 1L)))
    assertEquals(plain("other-main-v001"), "#count: 0\n")
    assertEquals(propContext.getClusterProps("other-main"), Nil)
  }

  test("dropDateLine") {
    assertEquals(PropertiesContext.dropDateLine("#c\n#date\na=b\n"), "#c\na=b\n")
    assertEquals(PropertiesContext.dropDateLine("#c\r\n#date\r\na=b\r\n"), "#c\r\na=b\r\n")
    assertEquals(PropertiesContext.dropDateLine("a=b\n"), "a=b\n")
  }

  test("json response") {
    propContext.update(
      List(
        PropertiesApi.Property("foo-main::a", "foo-main", "a", "b", 12345L)
      )
    )
    Get("/api/v1/property?asg=foo-main-v001") ~>
      addHeader(Accept(MediaTypes.`application/json`)) ~>
      routes ~>
      check {
        assertResponse(response, StatusCodes.OK)
        val props = Json.decode[List[PropertiesApi.Property]](responseAs[String])
        assertEquals(
          props,
          List(PropertiesApi.Property("foo-main::a", "foo-main", "a", "b", 12345L))
        )
      }
  }

  test("invalid asg name is a bad request") {
    propContext.update(Nil)
    Get("/api/v1/property?asg=foo%20main") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.BadRequest)
    }
  }

  test("empty, no application, and bad characters are a bad request") {
    propContext.update(Nil)
    List("", "-main-v001", "foo-main-v001%20", "foo%0Amain", "foo%2Fmain").foreach { asg =>
      Get(s"/api/v1/property?asg=$asg") ~> routes ~> check {
        assertEquals(response.status, StatusCodes.BadRequest, asg)
      }
    }
  }

  test("cluster name without a sequence") {
    propContext.update(
      List(
        PropertiesApi.Property("foo-main::a", "foo-main", "a", "b", 12345L)
      )
    )
    List("foo-main", "foo-main-v001", "foo-main-v123456").foreach { asg =>
      Get(s"/api/v1/property?asg=$asg") ~> routes ~> check {
        assertEquals(response.status, StatusCodes.OK, asg)
        assert(responseAs[String].contains("a=b"), asg)
      }
    }
  }

  test("index only answers get") {
    Get("/") ~> routes ~> check {
      assertEquals(response.status, StatusCodes.OK)
    }
    Post("/") ~> routes ~> check {
      assertNotEquals(response.status, StatusCodes.OK)
    }
  }

  private def prefersJson(accept: String): Boolean = {
    val h = HttpHeader.parse("accept", accept) match {
      case HttpHeader.ParsingResult.Ok(h, _) => h
      case r                                 => fail(s"bad header: $r")
    }
    endpoint.prefersJson(Get("/").withHeaders(h))
  }

  test("accept header: json") {
    List(
      "application/json",
      "application/json;charset=utf-8",
      "application/json;q=0.9",
      "application/json;q=1",
      "Application/JSON",
      "application/json ; q=1.000",
      "text/plain;q=0.5, application/json",
      "application/json, text/plain;q=0.9"
    ).foreach(v => assert(prefersJson(v), v))
  }

  test("accept header: properties") {
    List(
      "*/*",
      "text/plain",
      "application/json;q=0",
      "text/plain, application/json;q=0.5",
      "application/json, text/plain",
      "application/json, text/plain, */*",
      "application/json;q=0.5, text/plain;q=0.5",
      "application/xml"
    ).foreach(v => assert(!prefersJson(v), v))
    assert(!endpoint.prefersJson(Get("/")))
  }
}
