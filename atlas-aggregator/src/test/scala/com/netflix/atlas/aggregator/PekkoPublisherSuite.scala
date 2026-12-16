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

import com.netflix.atlas.pekko.ByteStringInputStream
import com.netflix.atlas.pekko.ContentCoding
import com.netflix.spectator.api.Id
import com.netflix.spectator.api.Measurement
import com.netflix.spectator.api.NoopRegistry
import com.netflix.spectator.atlas.impl.PublishPayload
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import org.apache.pekko.util.ByteString

import java.util.List as JList
import java.util.Map as JMap
import scala.util.Using

class PekkoPublisherSuite extends FunSuite {

  private val payload = new PublishPayload(
    JMap.of(),
    JList.of(new Measurement(Id.create("cpu").withTag("app", "www"), 60000L, 42.0))
  )

  // The requests are sent with the headers of the coding, the receiver rejects a body that is
  // not compressed as the header says.
  ContentCoding.values.foreach { coding =>
    test(s"encode: $coding") {
      val bytes = PekkoPublisher.encode(payload, coding)
      val data = Using.resource(ByteStringInputStream.create(bytes))(_.readAllBytes())
      // Smile header, so the content is the encoded payload
      assertEquals(new String(data, 0, 2, "UTF-8"), ":)")
      assert(new String(data, "ISO-8859-1").contains("www"))
      coding match {
        case ContentCoding.Identity => assertEquals(bytes.take(2).utf8String, ":)")
        case ContentCoding.Gzip     => assertEquals(bytes.take(2), ByteString(0x1F, 0x8B))
        case ContentCoding.Zstd     =>
          assertEquals(bytes.take(4), ByteString(0x28, 0xB5, 0x2F, 0xFD))
      }
    }
  }

  test("encode: unknown payload type") {
    intercept[IllegalArgumentException](PekkoPublisher.encode("foo", ContentCoding.Gzip))
  }

  test("unknown compression is an error") {
    val config = ConfigFactory
      .parseString("atlas.aggregator.publisher.compression = br")
      .withFallback(ConfigFactory.load())
    val aggr = new AggrConfig(config, new NoopRegistry, null)
    // The coding is read before the client is used
    intercept[IllegalArgumentException](new PekkoPublisher(aggr, null))
  }
}
