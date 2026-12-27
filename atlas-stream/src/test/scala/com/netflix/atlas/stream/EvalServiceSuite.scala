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

import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger

import org.apache.pekko.actor.ActorSystem
import com.netflix.atlas.eval.stream.Evaluator.DataSource
import com.netflix.atlas.eval.stream.Evaluator.DataSources
import com.netflix.spectator.api.NoopRegistry
import com.typesafe.config.ConfigFactory
import munit.FunSuite

import scala.jdk.CollectionConverters.*

class EvalServiceSuite extends FunSuite {

  private implicit val system: ActorSystem = ActorSystem(getClass.getSimpleName)

  override def afterAll(): Unit = {
    system.terminate()
    super.afterAll()
  }

  private def newService(max: Int): EvalService = {
    val config = ConfigFactory
      .parseString(s"atlas.stream.max-datasources-total = $max")
      .withFallback(ConfigFactory.load())
    new EvalService(config, new NoopRegistry, null, system)
  }

  private def dataSources(n: Int): DataSources = {
    val uri = "http://local-dev/api/v1/graph?q=name,a,:eq"
    new DataSources(
      (1 to n).map(i => new DataSource(s"ds$i", Duration.ofSeconds(60), uri)).toSet.asJava
    )
  }

  private def counted(service: EvalService, id: String): Int = {
    service.getStreams.getOrElse(id, Nil).size
  }

  test("the count is exact as soon as a stream sets its data sources") {
    val service = newService(10)
    service.register("a")
    service.register("b")
    assertEquals(service.getNumDataSources, 0)
    service.updateDataSources("a", dataSources(3))
    assertEquals(service.getNumDataSources, 3)
    service.updateDataSources("b", dataSources(2))
    assertEquals(service.getNumDataSources, 5)
    service.unregister("a")
    assertEquals(service.getNumDataSources, 2)
  }

  test("a stream that would go over the total is refused and keeps what it had") {
    val service = newService(5)
    service.register("a")
    service.register("b")
    service.updateDataSources("a", dataSources(3))
    service.updateDataSources("b", dataSources(2))
    intercept[EvalService.CapacityLimitException] {
      service.updateDataSources("b", dataSources(3))
    }
    assertEquals(counted(service, "a"), 3)
    assertEquals(counted(service, "b"), 2)
    assertEquals(service.getNumDataSources, 5)
  }

  test("a stream replacing its data sources is counted by the new ones only") {
    val service = newService(5)
    service.register("a")
    service.updateDataSources("a", dataSources(5))
    service.updateDataSources("a", dataSources(5))
    service.updateDataSources("a", dataSources(1))
    assertEquals(service.getNumDataSources, 1)
    intercept[EvalService.CapacityLimitException] {
      service.updateDataSources("a", dataSources(6))
    }
    assertEquals(counted(service, "a"), 1)
  }

  test("an unregistered stream frees its data sources for the others") {
    val service = newService(3)
    service.register("a")
    service.register("b")
    service.updateDataSources("a", dataSources(3))
    intercept[EvalService.CapacityLimitException] {
      service.updateDataSources("b", dataSources(1))
    }
    service.unregister("a")
    service.updateDataSources("b", dataSources(1))
    assertEquals(service.getNumDataSources, 1)
  }

  test("streams updating at the same time never go over the total") {
    val max = 10
    val streams = 50
    val service = newService(max)
    (0 until streams).foreach(i => service.register(s"s$i"))
    val pool = Executors.newFixedThreadPool(16)
    val start = new CountDownLatch(1)
    val accepted = new AtomicInteger(0)
    try {
      val futures = (0 until streams).map { i =>
        pool.submit(
          new Runnable {
            override def run(): Unit = {
              start.await()
              try {
                service.updateDataSources(s"s$i", dataSources(1))
                accepted.incrementAndGet()
              } catch {
                case _: EvalService.CapacityLimitException =>
              }
            }
          }
        )
      }
      start.countDown()
      futures.foreach(_.get())
    } finally {
      pool.shutdown()
    }
    assertEquals(accepted.get(), max)
    assertEquals(service.getNumDataSources, max)
  }
}
