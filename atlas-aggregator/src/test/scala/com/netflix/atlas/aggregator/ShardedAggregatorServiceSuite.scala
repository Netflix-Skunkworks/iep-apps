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
import com.netflix.atlas.pekko.ByteStringInputStream
import com.netflix.atlas.pekko.ContentCoding
import com.netflix.spectator.api.Clock
import com.netflix.spectator.api.Id
import com.netflix.spectator.api.ManualClock
import com.netflix.spectator.api.NoopRegistry
import com.netflix.spectator.api.Tag
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.model.HttpEntity
import org.apache.pekko.http.scaladsl.model.Uri
import org.apache.pekko.util.ByteString
import tools.jackson.core.ObjectReadContext

import java.util.zip.GZIPInputStream
import scala.util.Using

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

  private def readAll(bytes: ByteString): Array[Byte] = {
    // The same as the shard, the data is recognized when it is read
    Using.resource(ByteStringInputStream.create(bytes))(_.readAllBytes())
  }

  // Requests are sent with the headers of the coding, the shard rejects a body that is not
  // compressed as the header says.
  ContentCoding.values.foreach { coding =>
    test(s"encodeEntries is compressed: $coding") {
      val id = Id.create("cpu").withTag("app", "www")
      val bytes = ShardedAggregatorService.encodeEntries(Seq(UpdateEntry(id, 0, 42.0)), coding)
      // Smile header, so the content is the encoded payload
      val decompressed = readAll(bytes)
      assertEquals(new String(decompressed, 0, 2, "UTF-8"), ":)")
      // Is it in the form that the headers say
      coding match {
        case ContentCoding.Identity => assertEquals(bytes.take(2).utf8String, ":)")
        case ContentCoding.Gzip     => assertEquals(bytes.take(2), ByteString(0x1F, 0x8B))
        case ContentCoding.Zstd     =>
          assertEquals(bytes.take(4), ByteString(0x28, 0xB5, 0x2F, 0xFD))
      }
    }

    test(s"encodeEntries round trips through the decoder: $coding") {
      val clock = new ManualClock()
      val service = createAggrService(clock)
      val id = Id.create("cpu").withTag("app", "www")
      val bytes = ShardedAggregatorService.encodeEntries(Seq(UpdateEntry(id, 0, 42.0)), coding)
      val data = readAll(bytes)
      val parser = PekkoClient.factory.createParser(ObjectReadContext.empty, data)
      try UpdateApi.processInternal(parser, service)
      finally parser.close()
      clock.setWallTime(62000)
      val expected = id.withTag(Tag.of("atlas.dstype", "sum"))
      assertEquals(service.lookup.counter(expected).actualCount(), 42.0)
    }

    test(s"request headers and body agree: $coding") {
      val id = Id.create("cpu").withTag("app", "www")
      val batch = Seq(UpdateEntry(id, 0, 42.0))
      val tuple = new PekkoClient.RequestTuple(
        Uri("http://localhost/api/v4/update-internal"),
        "test",
        coding,
        batch,
        (b, c) => ShardedAggregatorService.encodeEntries(b.asInstanceOf[Seq[UpdateEntry]], c)
      )
      val request = tuple.mkRequest()
      assertEquals(request.headers.toList, coding.headers)
      val body = request.entity.asInstanceOf[HttpEntity.Strict].data
      assertEquals(new String(readAll(body), 0, 2, "UTF-8"), ":)")
    }
  }

  test("gzip body can be read by a GZIPInputStream") {
    val id = Id.create("cpu").withTag("app", "www")
    val bytes = ShardedAggregatorService
      .encodeEntries(Seq(UpdateEntry(id, 0, 42.0)), ContentCoding.Gzip)
    Using.resource(new GZIPInputStream(bytes.iterator.asInputStream)) { in =>
      assertEquals(new String(in.readAllBytes(), 0, 2, "UTF-8"), ":)")
    }
  }

  // The shard count can be zero, or the traffic ratio set before the shards are, so there
  // may be no queues to offer to.
  test("offer with no queues is not accepted") {
    val registry = new NoopRegistry
    val client = new PekkoClient(registry, system)
    val config = ConfigFactory.parseString("queue-size = 10\nbatch-size = 10\ncompression = gzip")
    val manager = new ShardedAggregatorService.QueueManager(registry, config, client)
    val id = Id.create("cpu").withTag("app", "www")
    assertEquals(manager.offer(UpdateEntry(id, 0, 42.0)), false)
  }

  test("queue manager: unknown compression is an error") {
    val registry = new NoopRegistry
    val client = new PekkoClient(registry, system)
    val config = ConfigFactory.parseString("queue-size = 10\nbatch-size = 10\ncompression = br")
    intercept[IllegalArgumentException] {
      new ShardedAggregatorService.QueueManager(registry, config, client)
    }
  }
}
