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
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse
import software.amazon.awssdk.services.dynamodb.model.ScanRequest
import software.amazon.awssdk.services.dynamodb.model.ScanResponse
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse

import scala.jdk.CollectionConverters.*

class UpdateSlotsSuite extends FunSuite with DynamoOps {

  private type Item = java.util.Map[String, AttributeValue]

  /** A table with one page that records what is written to it. */
  private class Table(items: List[Item], taken: Set[String] = Set.empty) extends DynamoDbClient {

    var updated = List.empty[String]
    var puts = List.empty[String]
    var conditions = List.empty[String]

    override def serviceName(): String = "dynamodb"

    override def close(): Unit = {}

    override def scan(request: ScanRequest): ScanResponse = {
      ScanResponse.builder().items(items.asJava).build()
    }

    override def updateItem(request: UpdateItemRequest): UpdateItemResponse = {
      updated = updated :+ request.key().get(Name).s()
      UpdateItemResponse.builder().build()
    }

    override def putItem(request: PutItemRequest): PutItemResponse = {
      val name = request.item().get(Name).s()
      conditions = conditions :+ request.conditionExpression()
      // a row of that name that was added after the scan: the condition of the put fails
      if (taken.contains(name)) throw ConditionalCheckFailedException.builder().build()
      puts = puts :+ name
      PutItemResponse.builder().build()
    }
  }

  private val created = Instant.parse("2026-01-01T00:00:00Z")

  private def asg(name: String): AsgDetails = {
    AsgDetails(name, "atlas_app-main-all", created, 1, 1, 0, isDisabled = false, Nil)
  }

  private def data(name: String): Array[Byte] = {
    val details = SlottedAsgDetails(name, "atlas_app-main-all", created, 1, 1, 0, false, Nil)
    Gzip.compressString(Json.encode(details))
  }

  private def item(name: String, active: Boolean, data: Array[Byte]): Item = {
    Map(
      Name      -> AttributeValue.builder().s(name).build(),
      Data      -> AttributeValue.builder().b(SdkBytes.fromByteArray(data)).build(),
      Active    -> AttributeValue.builder().bool(active).build(),
      Timestamp -> AttributeValue.builder().n("1").build()
    ).asJava
  }

  private def replaced(item: Item, key: String, value: AttributeValue): Item = {
    val copy = new java.util.HashMap(item)
    copy.put(key, value)
    copy
  }

  private def without(item: Item, key: String): Item = {
    val copy = new java.util.HashMap(item)
    copy.remove(key)
    copy
  }

  private val instance = Ec2InstanceDetails(None, None, None, None, created, "ami-1", "m5.large")

  private def run(
    table: Table,
    groups: List[String],
    instances: Map[String, Ec2InstanceDetails] = Map("i-1" -> instance)
  ): (DefaultRegistry, SlottingService) = {
    val registry = new DefaultRegistry()
    val service =
      new SlottingService(ConfigFactory.load(), registry, null, table, null, new SlottingCache())
    service.asgs = groups.map(name => name -> asg(name)).toMap
    service.remainingAsgs = groups.toSet
    service.instanceInfo = instances
    service.updateSlots()
    (registry, service)
  }

  private def errors(registry: DefaultRegistry, asg: String): Long = {
    registry.counter("slots.errors", "asg", asg).count()
  }

  test("an item that cannot be read is skipped and the others are updated") {
    val good = item("good-v001", active = true, data("good-v001"))
    val noActive = without(item("noactive-v001", active = true, data("noactive-v001")), Active)
    val wrongActive = replaced(
      item("wrongactive-v001", active = true, data("wrongactive-v001")),
      Active,
      AttributeValue.builder().s("true").build()
    )
    val noName = without(item("x", active = true, data("x")), Name)
    val badData = item("baddata-v001", active = true, "not gzip".getBytes("UTF-8"))
    val noData = without(item("nodata-v001", active = true, data("nodata-v001")), Data)
    val old = item("old-v001", active = true, data("old-v001"))
    val table = new Table(List(noActive, wrongActive, noName, badData, noData, good, old))

    val (registry, service) =
      run(
        table,
        List("good-v001", "noactive-v001", "wrongactive-v001", "baddata-v001", "nodata-v001")
      )

    // the group of a good item is updated, the one that is gone from the crawl is deactivated
    assertEquals(table.updated.sorted, List("good-v001", "old-v001"))
    // the groups with a row that cannot be read are not written over with new slots
    assertEquals(table.puts, Nil)
    assertEquals(service.remainingAsgs, Set.empty[String])
    assertEquals(errors(registry, "noactive-v001"), 1L)
    assertEquals(errors(registry, "wrongactive-v001"), 1L)
    assertEquals(errors(registry, "baddata-v001"), 1L)
    assertEquals(errors(registry, "nodata-v001"), 1L)
    assertEquals(errors(registry, "unknown"), 1L)
    assertEquals(errors(registry, "good-v001"), 0L)
  }

  test("a group that is not in the table is still added") {
    val table = new Table(List(item("good-v001", active = true, data("good-v001"))))
    run(table, List("good-v001", "new-v001"))
    assertEquals(table.updated, List("good-v001"))
    assertEquals(table.puts, List("new-v001"))
  }

  test("a crawl of no groups does not deactivate the groups of the table") {
    val table = new Table(List(item("a-v001", active = true, data("a-v001"))))
    val (registry, _) = run(table, Nil)
    assertEquals(table.updated, Nil)
    assertEquals(table.puts, Nil)
    assertEquals(registry.counter("crawl.errors", "id", "asgs").count(), 1L)
    assertEquals(registry.counter("crawl.errors", "id", "instances").count(), 0L)
  }

  test("a crawl of no instances does not change the slots of the table") {
    val table = new Table(List(item("a-v001", active = true, data("a-v001"))))
    val (registry, _) = run(table, List("a-v001", "new-v001"), Map.empty)
    assertEquals(table.updated, Nil)
    assertEquals(table.puts, Nil)
    assertEquals(registry.counter("crawl.errors", "id", "instances").count(), 1L)
    assertEquals(registry.counter("crawl.errors", "id", "asgs").count(), 0L)
  }

  test("a group is added only if there is still no row of that name") {
    val table =
      new Table(List(item("good-v001", active = true, data("good-v001"))), Set("late-v001"))
    val (registry, _) = run(table, List("good-v001", "late-v001", "new-v001"))
    // the put of the group whose row appeared after the scan is refused and is not an error
    assertEquals(table.puts, List("new-v001"))
    assertEquals(table.conditions, List("attribute_not_exists(#n)", "attribute_not_exists(#n)"))
    assertEquals(registry.counter("dynamodb.errors").count(), 0L)
    assertEquals(errors(registry, "late-v001"), 0L)
  }
}
