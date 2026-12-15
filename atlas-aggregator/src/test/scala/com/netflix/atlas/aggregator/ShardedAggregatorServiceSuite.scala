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
package com.netflix.atlas.aggregator

import com.netflix.atlas.aggregator.ShardedAggregatorService.UpdateEntry
import com.netflix.spectator.api.Clock
import com.netflix.spectator.api.Id
import com.netflix.spectator.api.ManualClock
import com.netflix.spectator.api.NoopRegistry
import com.netflix.spectator.api.Tag
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import org.apache.pekko.actor.ActorSystem
import tools.jackson.core.ObjectReadContext

import java.io.ByteArrayInputStream
import java.util.zip.GZIPInputStream

class ShardedAggregatorServiceSuite extends FunSuite {

  private val system = ActorSystem("ShardedAggregatorServiceSuite")

  override def afterAll(): Unit = {
    system.terminate()
  }

  private def createAggrService(clock: Clock): AtlasAggregatorService = {
    val registry = new NoopRegistry
    val client = new PekkoClient(registry, system)
    new AtlasAggregatorService(ConfigFactory.load(), clock, registry, client)
  }

  // Requests are sent with `Content-Encoding: gzip`, the shard rejects a body that is not
  // compressed.
  test("encodeEntries is gzip compressed") {
    val id = Id.create("cpu").withTag("app", "www")
    val bytes = ShardedAggregatorService.encodeEntries(Seq(UpdateEntry(id, 0, 42.0))).toArray
    val in = new GZIPInputStream(new ByteArrayInputStream(bytes))
    try {
      // Smile header, so the compressed content is the encoded payload
      val decompressed = in.readAllBytes()
      assertEquals(new String(decompressed, 0, 2, "UTF-8"), ":)")
    } finally {
      in.close()
    }
  }

  test("encodeEntries round trips through the decoder") {
    val clock = new ManualClock()
    val service = createAggrService(clock)
    val id = Id.create("cpu").withTag("app", "www")
    val bytes = ShardedAggregatorService.encodeEntries(Seq(UpdateEntry(id, 0, 42.0))).toArray
    val in = new GZIPInputStream(new ByteArrayInputStream(bytes))
    val data =
      try in.readAllBytes()
      finally in.close()
    val parser = PekkoClient.factory.createParser(ObjectReadContext.empty, data)
    try UpdateApi.processInternal(parser, service)
    finally parser.close()
    clock.setWallTime(62000)
    val expected = id.withTag(Tag.of("atlas.dstype", "sum"))
    assertEquals(service.lookup.counter(expected).actualCount(), 42.0)
  }

  // The shard count can be zero, or the traffic ratio set before the shards are, so there
  // may be no queues to offer to.
  test("offer with no queues is not accepted") {
    val registry = new NoopRegistry
    val client = new PekkoClient(registry, system)
    val config = ConfigFactory.parseString("queue-size = 10\nbatch-size = 10")
    val manager = new ShardedAggregatorService.QueueManager(registry, config, client)
    val id = Id.create("cpu").withTag("app", "www")
    assertEquals(manager.offer(UpdateEntry(id, 0, 42.0)), false)
  }
}
