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

import java.time.Instant

import com.netflix.atlas.json3.Json
import com.netflix.spectator.api.DefaultRegistry
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import software.amazon.awssdk.core.SdkBytes
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.ScanRequest
import software.amazon.awssdk.services.dynamodb.model.ScanResponse

import scala.collection.immutable.SortedMap
import scala.jdk.CollectionConverters.*

class CacheLoadSuite extends FunSuite with DynamoOps {

  private type Item = java.util.Map[String, AttributeValue]

  /** The active items of a table, as the scan with the filter of the cache load returns them. */
  private class Table(items: List[Item]) extends DynamoDbClient {

    override def serviceName(): String = "dynamodb"

    override def close(): Unit = {}

    override def scan(request: ScanRequest): ScanResponse = {
      ScanResponse.builder().items(items.asJava).build()
    }
  }

  private val created = Instant.parse("2026-01-01T00:00:00Z")

  private def details(name: String, desired: Int): SlottedAsgDetails = {
    SlottedAsgDetails(name, "atlas_app-main-all", created, desired, desired, 0, false, Nil)
  }

  private def item(name: String, data: Array[Byte]): Item = {
    Map(
      Name   -> AttributeValue.builder().s(name).build(),
      Data   -> AttributeValue.builder().b(SdkBytes.fromByteArray(data)).build(),
      Active -> AttributeValue.builder().bool(true).build()
    ).asJava
  }

  private def good(name: String, desired: Int): Item = {
    item(name, Gzip.compressString(Json.encode(details(name, desired))))
  }

  private def corrupt(name: String): Item = item(name, "not gzip".getBytes("UTF-8"))

  private def noData(name: String): Item = {
    Map(Name -> AttributeValue.builder().s(name).build()).asJava
  }

  private def load(
    items: List[Item],
    cache: SlottingCache
  ): DefaultRegistry = {
    val registry = new DefaultRegistry()
    val service =
      new SlottingService(ConfigFactory.load(), registry, null, new Table(items), null, cache)
    service.updateCacheTask()
    registry
  }

  private def errors(registry: DefaultRegistry, asg: String): Long = {
    registry.counter("slots.errors", "asg", asg).count()
  }

  test("an item that cannot be read does not fail the load of the others") {
    val cache = new SlottingCache()
    val registry = load(
      List(good("a-v001", 1), corrupt("b-v001"), noData("c-v001"), good("d-v001", 2)),
      cache
    )
    assertEquals(cache.asgs.keys.toList, List("a-v001", "d-v001"))
    assertEquals(cache.asgs("d-v001").desiredCapacity, 2)
    assertEquals(errors(registry, "b-v001"), 1L)
    assertEquals(errors(registry, "c-v001"), 1L)
    assertEquals(errors(registry, "a-v001"), 0L)
  }

  test("an item that cannot be read keeps the entry the cache had") {
    val cache = new SlottingCache()
    cache.asgs = SortedMap("b-v001" -> details("b-v001", 7), "gone-v001" -> details("gone-v001", 1))
    load(List(good("a-v001", 1), corrupt("b-v001")), cache)
    // the group that is no longer in the table is dropped, the unreadable one is kept
    assertEquals(cache.asgs.keys.toList, List("a-v001", "b-v001"))
    assertEquals(cache.asgs("b-v001").desiredCapacity, 7)
  }

  test("an item that can be read again replaces the old entry") {
    val cache = new SlottingCache()
    cache.asgs = SortedMap("b-v001" -> details("b-v001", 7))
    load(List(good("b-v001", 3)), cache)
    assertEquals(cache.asgs("b-v001").desiredCapacity, 3)
  }
}
