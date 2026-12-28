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
import org.apache.pekko.actor.ActorRefFactory
import org.apache.pekko.http.scaladsl.model.HttpCharsets
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.model.HttpEntity
import org.apache.pekko.http.scaladsl.model.HttpRequest
import org.apache.pekko.http.scaladsl.model.HttpResponse
import org.apache.pekko.http.scaladsl.model.MediaType
import org.apache.pekko.http.scaladsl.model.MediaTypes
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.model.headers.Accept
import org.apache.pekko.http.scaladsl.server.Route
import com.netflix.atlas.pekko.CustomDirectives.*
import com.netflix.atlas.pekko.WebApi
import com.netflix.atlas.json3.Json
import com.netflix.spectator.ipc.ServerGroup

class PropertiesApi(
  val propContext: PropertiesContext,
  implicit val actorRefFactory: ActorRefFactory
) extends WebApi {

  private val index = Map(
    "description" -> "Read-Only Fast Properties for Atlas Deploy",
    "endpoints"   -> List(
      "/api/v1/property?asg=ASG_NAME"
    )
  )

  def routes: Route = {
    endpointPath("api" / "v1" / "property") {
      get {
        parameter("asg") { asg =>
          extractRequest { request =>
            val group = ServerGroup.parse(asg)
            val cluster = if (group.isValid) Option(group.cluster()) else None
            if (cluster.isEmpty) {
              complete(
                HttpResponse(
                  StatusCodes.BadRequest,
                  entity = HttpEntity(
                    MediaTypes.`application/json`,
                    Json.encode(
                      Map(
                        "type"    -> "error",
                        "message" -> s"invalid asg name '$asg', expected cluster-vNNN or cluster"
                      )
                    )
                  )
                )
              )
            } else if (propContext.initialized) {
              val props = propContext.getClusterProps(cluster.get)
              complete(encode(request, props))
            } else {
              complete(HttpResponse(StatusCodes.ServiceUnavailable))
            }
          }
        }
      }
    } ~
    pathEndOrSingleSlash {
      get {
        complete(
          HttpResponse(
            StatusCodes.OK,
            entity = HttpEntity(MediaTypes.`application/json`, Json.encode(index))
          )
        )
      }
    }
  }

  /**
    * JSON if the client accepts `application/json` more than `text/plain`, so a tie, such as
    * `application/json, text/plain`, keeps the properties file the clients got before. Only
    * ranges whose main type is not a wildcard count, so the match-everything range and no
    * header at all get the properties file as before. A range with a wildcard subtype for
    * the application main type does count for JSON. The header is read as a list of media
    * ranges with quality values, so parameters such as `charset` and `q`, the case of the
    * name and several headers all work.
    */
  private[archaius] def prefersJson(request: HttpRequest): Boolean = {
    val ranges = request.headers.collect { case a: Accept => a.mediaRanges }.flatten
    def quality(mt: MediaType): Float = {
      ranges
        .collect { case r if r.matches(mt) && !r.isWildcard => r.qValue }
        .maxOption
        .getOrElse(0.0f)
    }
    val json = quality(MediaTypes.`application/json`)
    json > 0.0f && json > quality(MediaTypes.`text/plain`)
  }

  private def encode(request: HttpRequest, props: List[PropertiesApi.Property]): HttpResponse = {
    val useJson = prefersJson(request)
    if (useJson) {
      HttpResponse(
        StatusCodes.OK,
        entity = HttpEntity(MediaTypes.`application/json`, Json.encode(props))
      )
    } else {
      val ps = new Properties
      props.foreach { p =>
        ps.setProperty(p.key, p.value)
      }
      val writer = new StringWriter()
      ps.store(writer, s"count: ${ps.size}")
      writer.close()
      val entity =
        HttpEntity(MediaTypes.`text/plain`.toContentType(HttpCharsets.`UTF-8`), writer.toString)
      HttpResponse(StatusCodes.OK, entity = entity)
    }
  }
}

object PropertiesApi {

  case class Property(id: String, cluster: String, key: String, value: String, timestamp: Long)
}
