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

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.ImplicitSender
import org.apache.pekko.testkit.TestActorRef
import org.apache.pekko.testkit.TestKitBase
import com.netflix.atlas.json3.Json
import com.netflix.spectator.api.DefaultRegistry
import com.netflix.spectator.api.ManualClock
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.ScanResponse

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.Await
import scala.concurrent.duration.Duration

/**
  * Each test has its own loader, context and mock so that nothing is shared between tests. The
  * refresh interval is an hour, so the only ticks are the ones the tests send, and every wait is
  * on a latch or on a condition with a deadline, never a fixed sleep.
  */
class PropertiesLoaderSuite extends FunSuite with TestKitBase with ImplicitSender {

  implicit val system: ActorSystem = ActorSystem()

  private val waitSeconds = 20L

  private val gates = new java.util.concurrent.ConcurrentLinkedQueue[CountDownLatch]()
  private val services = new java.util.concurrent.ConcurrentLinkedQueue[DynamoService]()

  override def afterAll(): Unit = {
    // Let any scan that a test left hanging finish
    gates.forEach(_.countDown())
    services.forEach(_.stopImpl())
    Await.result(system.terminate(), Duration.Inf)
  }

  private class Fixture(loadTimeout: String = "1h") {

    val config: Config = ConfigFactory.parseString(s"""
        |netflix.iep.archaius.table = "test"
        |netflix.iep.archaius.refresh-interval = 1h
        |netflix.iep.archaius.load-timeout = $loadTimeout
      """.stripMargin)

    val registry = new DefaultRegistry(new ManualClock())
    val propContext = new PropertiesContext(registry)
    val ddb = new MockDynamoDB
    // A pool that does not depend on the machine: hung scans hold threads
    val service = new DynamoService(ddb.client, 4)
    services.add(service)
    val ref = TestActorRef(new PropertiesLoader(config, propContext, service))

    def respond(items: Items): Unit = {
      ddb.scanResponse = ScanResponse.builder().items(items).build()
    }

    def counter(name: String): Long = registry.counter(name).count()

    /** Send a tick and wait for the properties to be updated by the load it starts. */
    def tickAndAwaitUpdate(): Unit = {
      val latch = propContext.latch
      ref ! PropertiesLoader.Tick
      assert(latch.await(waitSeconds, TimeUnit.SECONDS), "properties were not updated")
    }

    /** Make the first scan block until the returned latch is released. */
    def hangFirstScan(): (CountDownLatch, AtomicInteger) = {
      val gate = new CountDownLatch(1)
      gates.add(gate)
      val scans = new AtomicInteger()
      ddb.onScan = () => if (scans.getAndIncrement() == 0) gate.await(waitSeconds, TimeUnit.SECONDS)
      (gate, scans)
    }
  }

  private def eventually(description: String)(condition: => Boolean): Unit = {
    val deadline = System.nanoTime() + waitSeconds * 1_000_000_000L
    while (!condition && System.nanoTime() < deadline) Thread.sleep(5)
    assert(condition, s"timed out waiting for: $description")
  }

  private def prop(cluster: String, key: String, value: String) = {
    PropertiesApi.Property(s"$cluster::$key", cluster, key, value, 12345L)
  }

  private def initialItems(): Items = {
    val items = newItems("foo-main", Map("a" -> "b", "1" -> "2"))
    items.addAll(newItems("bar-main", Map("c" -> "d")))
    items
  }

  private def badRow(id: String, data: AttributeValue): AttrMap = {
    val m = new java.util.HashMap[String, AttributeValue]()
    m.put("id", AttributeValue.builder().s(id).build())
    m.put("data", data)
    m
  }

  test("init") {
    val f = new Fixture()
    f.respond(initialItems())
    assert(!f.propContext.initialized)
    f.tickAndAwaitUpdate()
    assert(f.propContext.initialized)
    assertEquals(
      f.propContext.getAll,
      List(prop("foo-main", "a", "b"), prop("foo-main", "1", "2"), prop("bar-main", "c", "d"))
    )
  }

  test("update") {
    val f = new Fixture()
    f.respond(initialItems())
    f.tickAndAwaitUpdate()

    val items = newItems("foo-main", Map("a" -> "b"))
    items.addAll(newItems("bar-main", Map("c" -> "d")))
    f.respond(items)
    f.tickAndAwaitUpdate()

    assertEquals(f.propContext.getAll, List(prop("foo-main", "a", "b"), prop("bar-main", "c", "d")))
  }

  test("bad row is skipped") {
    val f = new Fixture()
    val items = newItems("foo-main", Map("a" -> "b"))
    items.add(badRow("bad-main::x", AttributeValue.builder().s("{not json").build()))
    items.add(badRow("bad-main::y", AttributeValue.builder().n("1").build()))
    items.addAll(newItems("bar-main", Map("c" -> "d")))
    f.respond(items)

    f.tickAndAwaitUpdate()

    assertEquals(f.propContext.getAll, List(prop("foo-main", "a", "b"), prop("bar-main", "c", "d")))
    assertEquals(f.counter("iep.props.rowsSkipped"), 2L)
  }

  test("all rows bad keeps the previous properties") {
    val f = new Fixture()
    f.respond(initialItems())
    f.tickAndAwaitUpdate()
    val expected = f.propContext.getAll

    val items = new java.util.ArrayList[AttrMap]()
    items.add(badRow("bad-main::x", AttributeValue.builder().s("{not json").build()))
    f.respond(items)
    f.ref ! PropertiesLoader.Tick

    eventually("the bad row to be counted") { f.counter("iep.props.rowsSkipped") == 1L }
    assertEquals(f.propContext.getAll, expected)
  }

  test("failed load is tried again on the next tick") {
    val f = new Fixture()
    f.respond(initialItems())
    val scans = new AtomicInteger()
    f.ddb.onScan = () => {
      if (scans.getAndIncrement() == 0) throw new RuntimeException("dynamodb is down")
    }

    f.ref ! PropertiesLoader.Tick
    // The failure is handled as a message, the next tick is only accepted after that
    eventually("the failure to be handled") { f.counter("iep.props.loadsFailed") == 1L }
    f.tickAndAwaitUpdate()

    assertEquals(scans.get(), 2)
    assertEquals(f.propContext.getAll.size, 3)
  }

  test("tick is skipped while a load is running") {
    val f = new Fixture()
    f.respond(initialItems())
    val (gate, scans) = f.hangFirstScan()

    f.ref ! PropertiesLoader.Tick
    eventually("the scan to start") { scans.get() == 1 }
    // Ticks are handled on this thread, so these have been decided when the send returns
    f.ref ! PropertiesLoader.Tick
    f.ref ! PropertiesLoader.Tick
    assertEquals(scans.get(), 1)

    val latch = f.propContext.latch
    gate.countDown()
    assert(latch.await(waitSeconds, TimeUnit.SECONDS), "properties were not updated")
    assertEquals(scans.get(), 1)
    assertEquals(f.counter("iep.props.loadsAbandoned"), 0L)
  }

  test("hung load is abandoned and the next one recovers") {
    val f = new Fixture(loadTimeout = "100ms")
    f.respond(initialItems())
    val (gate, scans) = f.hangFirstScan()

    // Keep ticking, as the scheduler does, until a load gets through
    val latch = f.propContext.latch
    val deadline = System.nanoTime() + waitSeconds * 1_000_000_000L
    while (latch.getCount > 0 && System.nanoTime() < deadline) {
      f.ref ! PropertiesLoader.Tick
      latch.await(20, TimeUnit.MILLISECONDS)
    }
    assertEquals(latch.getCount, 0L)
    assert(scans.get() >= 2)
    assert(f.counter("iep.props.loadsAbandoned") >= 1L)
    val expected = f.propContext.getAll
    assertEquals(expected.size, 3)

    // The hung call returns at last, with a different answer that must not be used
    f.respond(newItems("stale-main", Map("x" -> "y")))
    gate.countDown()
    eventually("the late result to be ignored") { f.counter("iep.props.loadsStale") >= 1L }
    assertEquals(f.propContext.getAll, expected)
  }

  test("slow load that was abandoned is used if it is the newest to finish") {
    val f = new Fixture(loadTimeout = "100ms")
    f.respond(initialItems())
    val scans = new AtomicInteger()
    val gate1 = new CountDownLatch(1)
    val gate2 = new CountDownLatch(1)
    gates.add(gate1)
    gates.add(gate2)
    f.ddb.onScan = () => {
      scans.getAndIncrement() match {
        case 0 => gate1.await(waitSeconds, TimeUnit.SECONDS)
        case 1 => gate2.await(waitSeconds, TimeUnit.SECONDS)
        case _ => ()
      }
    }

    // Tick until the first load is abandoned, which starts the second
    val deadline = System.nanoTime() + waitSeconds * 1_000_000_000L
    while (f.counter("iep.props.loadsAbandoned") == 0L && System.nanoTime() < deadline) {
      f.ref ! PropertiesLoader.Tick
      Thread.sleep(20)
    }
    eventually("the second scan to start") { scans.get() == 2 }
    assert(!f.propContext.initialized)

    // The first scan finishes while the second still hangs: nothing newer is coming
    val latch = f.propContext.latch
    gate1.countDown()
    assert(latch.await(waitSeconds, TimeUnit.SECONDS), "the slow load was not used")
    assertEquals(f.propContext.getAll.size, 3)
    assertEquals(f.counter("iep.props.loadsStale"), 0L)

    // Once the second is published, the first is older and is not used again
    val latch2 = f.propContext.latch
    gate2.countDown()
    assert(latch2.await(waitSeconds, TimeUnit.SECONDS))
  }

  private def timed(cluster: String, key: String, value: String, ts: Long): AttrMap = {
    val prop = PropertiesApi.Property(s"$cluster::$key", cluster, key, value, ts)
    val m = new java.util.HashMap[String, AttributeValue]()
    m.put("id", AttributeValue.builder().s(prop.id).build())
    m.put("data", AttributeValue.builder().s(Json.encode(prop)).build())
    m
  }

  test("newest timestamp wins for rows with the same cluster and key, whatever the order") {
    val rows = List(
      timed("foo-main", "a", "old", 100L),
      timed("foo-main", "a", "new", 300L),
      timed("foo-main", "a", "mid", 200L),
      timed("foo-main", "b", "x", 100L),
      timed("bar-main", "a", "other", 50L)
    )
    List(rows, rows.reverse).foreach { order =>
      val f = new Fixture()
      val items = new java.util.ArrayList[AttrMap]()
      order.foreach(items.add)
      f.respond(items)
      f.tickAndAwaitUpdate()
      val got = f.propContext.getAll.map(p => (p.cluster, p.key, p.value)).toSet
      assertEquals(
        got,
        Set(("foo-main", "a", "new"), ("foo-main", "b", "x"), ("bar-main", "a", "other"))
      )
    }
  }

  test("same timestamp keeps the larger value, whatever the order") {
    val a = PropertiesApi.Property("foo::k", "foo", "k", "1", 5L)
    val b = PropertiesApi.Property("foo::k", "foo", "k", "2", 5L)
    assertEquals(PropertiesLoader.newest(List(a, b)), List(b))
    assertEquals(PropertiesLoader.newest(List(b, a)), List(b))
  }

  test("same timestamp with a null value does not throw") {
    val a = PropertiesApi.Property("foo::k", "foo", "k", null, 5L)
    val b = PropertiesApi.Property("foo::k", "foo", "k", "2", 5L)
    assertEquals(PropertiesLoader.newest(List(a, b)), List(b))
    assertEquals(PropertiesLoader.newest(List(b, a)), List(b))
  }

  test("stopping the actor cancels the schedule") {
    // The schedule sends to the actor reference, which stays the same when the actor is
    // restarted, so a schedule that is not cancelled would tick twice after a restart
    val f = new Fixture()
    val loader = f.ref.underlyingActor
    assert(!loader.ticks.isCancelled)
    system.stop(f.ref)
    eventually("the schedule to be cancelled") { loader.ticks.isCancelled }
  }

  test("a stopped dynamo service fails the call and does not throw") {
    val f = new Fixture()
    f.service.stopImpl()
    val result = Await.ready(f.service.execute(_ => 1), Duration(waitSeconds, "s"))
    assert(result.value.get.isFailure)
  }

  private def newItems(cluster: String, props: Map[String, String]): Items = {
    val items = new java.util.ArrayList[AttrMap]()
    props.foreach {
      case (k, v) =>
        val prop = PropertiesApi.Property(s"$cluster::$k", cluster, k, v, 12345L)
        val value = AttributeValue.builder().s(Json.encode(prop)).build()
        val timestamp = AttributeValue.builder().n("12345").build()
        val m = new java.util.HashMap[String, AttributeValue]()
        m.put("data", value)
        m.put("timestamp", timestamp)
        items.add(m)
    }
    items
  }
}
