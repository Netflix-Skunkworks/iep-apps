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

import com.netflix.atlas.core.validation.CompositeTagRule
import com.netflix.atlas.core.validation.Rule
import com.netflix.atlas.core.validation.TagRule
import com.netflix.atlas.json3.Json
import com.netflix.iep.config.ConfigManager
import com.netflix.spectator.api.Id
import org.openjdk.jmh.annotations.Benchmark
import org.openjdk.jmh.annotations.BenchmarkMode
import org.openjdk.jmh.annotations.Mode
import org.openjdk.jmh.annotations.OutputTimeUnit
import org.openjdk.jmh.annotations.Param
import org.openjdk.jmh.annotations.Scope
import org.openjdk.jmh.annotations.Setup
import org.openjdk.jmh.annotations.State
import org.openjdk.jmh.infra.Blackhole

import java.util.concurrent.TimeUnit

/**
  * Compares the current `PayloadDecoder` against `OldPayloadDecoder` (the version that allocated
  * an `Either`, a `Tuple2` and a boxed `Int` per datapoint) on a payload shaped like the
  * load generator's: `numDatapoints` updates with `numTags` tags each, using the production
  * validation rules. One op is one payload, so divide by `numDatapoints` for per datapoint.
  *
  * Allocation is the point of the change, so run with the GC profiler:
  *
  * > atlas-aggregator-jmh/Jmh/run -wi 3 -i 6 -f 5 -prof gc .*PayloadDecoderBench.*
  *
  * Results (JDK 23, Apple silicon laptop, 5000 datapoints, 8 tags, 5 forks x 6 iterations):
  *
  * ```
  * Benchmark                                  Mode  Cnt        Score      Error   Units
  * PayloadDecoderBench.current                avgt   30     3222.400 ±  171.852   us/op
  * PayloadDecoderBench.old                    avgt   30     3102.573 ±   16.239   us/op
  * PayloadDecoderBench.current:gc.alloc.rate.norm     (2 forks)  700084.587 ±  0.267   B/op
  * PayloadDecoderBench.old:gc.alloc.rate.norm         (2 forks)  900060.839 ±  2.170   B/op
  * ```
  *
  * The change removes 40 bytes per datapoint (200,000 B/op, 22%) of allocation: the `Right`,
  * the `Tuple2` and the boxed `Int`. Time per payload is not improved; the current decoder
  * measured 4% to 5% slower in two runs, but with wide error bars, so there is no speedup. The
  * allocation figures come from a separate 2 fork run with `-prof gc`.
  */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.MICROSECONDS)
class PayloadDecoderBench {

  @Param(Array("5000"))
  var numDatapoints: Int = 5000

  @Param(Array("8"))
  var numTags: Int = 8

  private var payload: String = null

  private var current: PayloadDecoder = null
  private var old: OldPayloadDecoder = null

  private val sink = new CountingAggregator

  @Setup
  def setup(): Unit = {
    val config = ConfigManager.get().getConfig("atlas.aggregator")
    val rules = Rule.load(config.getConfigList("validation.rules"))
    val validator: TagRule = CompositeTagRule(rules.map(_.asInstanceOf[TagRule]))
    current = new PayloadDecoder(s => s, validator, id => id)
    old = new OldPayloadDecoder(s => s, validator, id => id)

    val keys = Array(
      "name",
      "nf.app",
      "nf.cluster",
      "nf.node",
      "id",
      "status",
      "statistic",
      "ipc.endpoint",
      "k8",
      "k9"
    ).take(numTags)
    val values = (0 until 200).map(i => s"value$i").toArray
    val table = keys ++ values
    val items = new java.util.ArrayList[Any]()
    items.add(table.length)
    table.foreach(items.add)
    var d = 0
    while (d < numDatapoints) {
      items.add(numTags)
      var t = 0
      while (t < numTags) {
        items.add(t)
        items.add(keys.length + (d * 7 + t * 13) % values.length)
        t += 1
      }
      items.add(0)
      items.add(1.0)
      d += 1
    }
    payload = Json.encode(items)
  }

  @Benchmark
  def current(bh: Blackhole): Unit = {
    bh.consume(current.decode(Json.newJsonParser(payload), sink))
    bh.consume(sink.n)
  }

  @Benchmark
  def old(bh: Blackhole): Unit = {
    bh.consume(old.decode(Json.newJsonParser(payload), sink))
    bh.consume(sink.n)
  }
}

class CountingAggregator extends Aggregator {

  var n = 0L
  override def add(id: Id, value: Double): Unit = n += 1
  override def max(id: Id, value: Double): Unit = n += 1
}
