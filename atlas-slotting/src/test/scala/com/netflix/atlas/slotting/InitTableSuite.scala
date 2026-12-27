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

import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

import com.netflix.spectator.api.DefaultRegistry
import munit.FunSuite
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.BillingMode
import software.amazon.awssdk.services.dynamodb.model.BillingModeSummary
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest
import software.amazon.awssdk.services.dynamodb.model.DescribeTableResponse
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputDescription
import software.amazon.awssdk.services.dynamodb.model.TableDescription
import software.amazon.awssdk.services.dynamodb.model.UpdateTableRequest
import software.amazon.awssdk.services.dynamodb.model.UpdateTableResponse

class InitTableSuite extends FunSuite with DynamoOps {

  /** An existing active table. DynamoDB refuses to set the throughput of an on-demand one. */
  private class ExistingTable(read: Long, write: Long, billing: Option[BillingMode])
      extends DynamoDbClient {

    var updates = List.empty[UpdateTableRequest]

    /**
      * `initTable` treats the interrupt of `shutdownNow` as an error and goes on. Once stopped the
      * stub throws an `Error`, which it does not catch, so the thread of a failed test ends.
      */
    @volatile var stopped = false

    override def serviceName(): String = "dynamodb"

    override def close(): Unit = {}

    override def describeTable(request: DescribeTableRequest): DescribeTableResponse = {
      if (stopped) throw new AssertionError("the test is over")
      val throughput = ProvisionedThroughputDescription
        .builder()
        .readCapacityUnits(read)
        .writeCapacityUnits(write)
        .build()
      val table = TableDescription
        .builder()
        .tableName(request.tableName())
        .tableStatus("ACTIVE")
        .provisionedThroughput(throughput)
      billing.foreach { mode =>
        table.billingModeSummary(BillingModeSummary.builder().billingMode(mode).build())
      }
      DescribeTableResponse.builder().table(table.build()).build()
    }

    override def updateTable(request: UpdateTableRequest): UpdateTableResponse = {
      updates = updates :+ request
      if (billing.contains(BillingMode.PAY_PER_REQUEST)) {
        throw new IllegalArgumentException(
          "Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when " +
            "BillingMode is PAY_PER_REQUEST"
        )
      }
      UpdateTableResponse.builder().build()
    }
  }

  /**
    * `initTable` retries for ever on an error, so it runs on a daemon thread and the test fails
    * after a while instead of hanging.
    */
  private def init(table: ExistingTable): Double = {
    val errors = new DefaultRegistry().counter("dynamodb.errors")
    val executor = Executors.newSingleThreadExecutor { runnable =>
      val thread = new Thread(runnable, "init-table-test")
      thread.setDaemon(true)
      thread
    }
    try {
      executor
        .submit(new Runnable {
          override def run(): Unit = initTable(table, "test", 10L, 20L, errors)
        })
        .get(15, TimeUnit.SECONDS)
    } finally {
      table.stopped = true
      executor.shutdownNow()
    }
    errors.count().toDouble
  }

  test("the capacity of an on-demand table is not updated") {
    val table = new ExistingTable(0L, 0L, Some(BillingMode.PAY_PER_REQUEST))
    assertEquals(init(table), 0.0)
    assertEquals(table.updates, Nil)
  }

  test("a provisioned table with other capacity is updated") {
    val table = new ExistingTable(1L, 1L, Some(BillingMode.PROVISIONED))
    assertEquals(init(table), 0.0)
    assertEquals(table.updates.size, 1)
    val throughput = table.updates.head.provisionedThroughput()
    assertEquals(throughput.readCapacityUnits().toLong, 10L)
    assertEquals(throughput.writeCapacityUnits().toLong, 20L)
  }

  test("a table that has always been provisioned has no billing summary and is updated") {
    val table = new ExistingTable(1L, 1L, None)
    assertEquals(init(table), 0.0)
    assertEquals(table.updates.size, 1)
  }

  test("a provisioned table with the capacity wanted is left alone") {
    val table = new ExistingTable(10L, 20L, Some(BillingMode.PROVISIONED))
    assertEquals(init(table), 0.0)
    assertEquals(table.updates, Nil)
  }
}
