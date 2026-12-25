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

import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorRefFactory
import org.apache.pekko.http.scaladsl.model.HttpEntity
import org.apache.pekko.http.scaladsl.model.MediaTypes
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.util.Timeout
import com.netflix.atlas.pekko.CallerContext
import com.netflix.atlas.pekko.CustomDirectives.*
import com.netflix.atlas.pekko.WebApi
import com.netflix.atlas.core.index.TagQuery
import com.netflix.atlas.core.model.CustomVocabulary
import com.netflix.atlas.core.model.ModelDataTypes
import com.netflix.atlas.core.model.Query
import com.netflix.atlas.core.model.StyleExpr
import com.netflix.atlas.core.stacklang.Interpreter
import com.netflix.atlas.druid.ForeachApi.RewriteEntry
import com.netflix.atlas.json3.Json
import com.netflix.atlas.webapi.TagsApi.ListValuesRequest
import com.netflix.atlas.webapi.TagsApi.ValueListResponse
import com.typesafe.config.Config

import scala.concurrent.duration.*
import scala.util.Failure

class ForeachApi(config: Config, implicit val actorRefFactory: ActorRefFactory) extends WebApi {

  private val interpreter = Interpreter(new CustomVocabulary(config).allWords)

  private val maxItems = config.getInt("atlas.druid.foreach-max-items")
  require(maxItems > 0, "atlas.druid.foreach-max-items must be positive")

  private val dbRef = actorRefFactory.actorSelection("/user/db")

  private def evalGraph(expr: String): List[StyleExpr] = {
    // The stack lists the top first, reverse it to keep the order the expressions were written
    val stack = interpreter.execute(expr).stack
    if (stack.isEmpty) throw new IllegalArgumentException(s"invalid graph expression: $expr")
    stack.reverse.map {
      case ModelDataTypes.PresentationType(e) => e
      case v => throw new IllegalArgumentException(s"invalid graph expression: $expr ($v)")
    }
  }

  private def containsQuery(exprs: List[StyleExpr], query: Query): Boolean = {
    var found = false
    exprs.foreach { ds =>
      ds.rewrite {
        case q: Query =>
          if (q == query) found = true
          q
      }
    }
    found
  }

  private def evalQuery(expr: String): Query = {
    interpreter.execute(expr).stack match {
      case (q: Query) :: Nil => q
      case _                 => throw new IllegalArgumentException(s"invalid query: $expr")
    }
  }

  override def routes: Route = {
    endpointPath("api" / "v1" / "foreach") {
      get {
        extractCaller { caller =>
          parameters("q".as[String], "in".as[String], "k".as[String].*) { (q, in, ks) =>
            val exprs = evalGraph(q)
            val inQuery = evalQuery(in)
            // Repeated parameters are given last first, reverse to keep the order of the uri
            val keys = ks.toList.reverse
            // Otherwise nothing is rewritten and every item has the same expression. Without
            // keys there is no rewrite and in is not used.
            if (keys.nonEmpty && !containsQuery(exprs, inQuery))
              throw new IllegalArgumentException(s"in query is not part of q: $in")
            // The items are collected before the response starts, so a failure to list the
            // values is an error response and not a body that stops in the middle of an array.
            // Taking one more than the maximum stops the expansion and tells if it is over.
            extractMaterializer { implicit mat =>
              val items = rewrite(caller, RewriteEntry(exprs, inQuery, keys, Map.empty))
                .map(_.toItem)
                .take(maxItems + 1L)
                .runWith(Sink.seq)
              onSuccess(items) { vs =>
                if (vs.size > maxItems)
                  throw new IllegalArgumentException(s"too many items, the maximum is $maxItems")
                complete(HttpEntity(MediaTypes.`application/json`, Json.encode(vs.toList)))
              }
            }
          }
        }
      }
    }
  }

  private def tagValues(
    caller: CallerContext,
    key: String,
    query: Query
  ): Source[List[String], NotUsed] = {
    val tq = TagQuery(Some(query), Some(key))
    val request = ListValuesRequest(tq, caller)
    val future = org.apache.pekko.pattern.ask(dbRef, request)(Timeout(10.seconds))
    Source
      .future(future)
      .collect {
        case ValueListResponse(vs) => vs
        case Failure(t)            => throw t
      }
  }

  private def rewrite(caller: CallerContext, entry: RewriteEntry): Source[RewriteEntry, NotUsed] = {
    if (entry.keys.isEmpty) {
      Source.single(entry)
    } else {
      val key = entry.keys.head
      tagValues(caller, key, entry.inQuery)
        .flatMapConcat(Source.apply)
        .flatMapConcat { v =>
          val newInQuery = Query.And(entry.inQuery, Query.Equal(key, v))
          val newExprs = entry.exprs.map { ds =>
            val expr = ds.rewrite {
              case q: Query => if (q == entry.inQuery) newInQuery else q
            }
            expr.asInstanceOf[StyleExpr]
          }
          val newEntry =
            RewriteEntry(newExprs, newInQuery, entry.keys.tail, entry.tags + (key -> v))
          rewrite(caller, newEntry)
        }
    }
  }
}

object ForeachApi {

  case class RewriteEntry(
    exprs: List[StyleExpr],
    inQuery: Query,
    keys: List[String],
    tags: Map[String, String]
  ) {
    def toItem: Item = Item(exprs.mkString(","), tags)
  }

  case class Item(q: String, tags: Map[String, String])
}
