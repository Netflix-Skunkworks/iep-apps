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
package com.netflix.atlas.slotting

import com.netflix.spectator.api.DefaultRegistry
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.ScanRequest
import software.amazon.awssdk.services.dynamodb.model.ScanResponse

import scala.jdk.CollectionConverters.*

class SlottingServiceSuite extends FunSuite {

  private type Item = java.util.Map[String, AttributeValue]

  private def item(name: String): Item = {
    Map("name" -> AttributeValue.builder().s(name).build()).asJava
  }

  /** A table that returns its items a page at a time, as DynamoDB does over 1 MB. */
  private class PagedTable(pages: List[List[String]]) extends DynamoDbClient {

    var requests = List.empty[ScanRequest]

    override def serviceName(): String = "dynamodb"

    override def close(): Unit = {}

    override def scan(request: ScanRequest): ScanResponse = {
      requests = requests :+ request
      val index =
        if (request.exclusiveStartKey().isEmpty) 0
        else request.exclusiveStartKey().get("name").s().toInt
      val builder = ScanResponse.builder().items(pages(index).map(item).asJava)
      if (index + 1 < pages.size) {
        val next = Map("name" -> AttributeValue.builder().s((index + 1).toString).build())
        builder.lastEvaluatedKey(next.asJava)
      }
      builder.build()
    }
  }

  private def service(ddb: DynamoDbClient): SlottingService = {
    val config = ConfigFactory.load()
    new SlottingService(config, new DefaultRegistry(), null, ddb, null, new SlottingCache())
  }

  test("the items of the table are read from every page") {
    val table = new PagedTable(List(List("a", "b"), List("c"), List("d", "e")))
    val names = service(table).tableItems().toList.asScala.map(_.get("name").s())
    assertEquals(names.toList, List("a", "b", "c", "d", "e"))
    assertEquals(table.requests.size, 3)
  }

  test("a table of one page is read with one request") {
    val table = new PagedTable(List(List("a", "b")))
    val names = service(table).tableItems().toList.asScala.map(_.get("name").s())
    assertEquals(names.toList, List("a", "b"))
    assertEquals(table.requests.size, 1)
  }
}
