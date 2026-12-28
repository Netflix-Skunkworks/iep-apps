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
package com.netflix.atlas.druid

import com.netflix.atlas.core.model.ArrayTimeSeq
import com.netflix.atlas.core.model.DsType
import munit.FunSuite

class ReduceStepTimeSeqSuite extends FunSuite {

  private val minute = 60_000L
  private val step20 = 20_000L

  // Values at the end of each minute: 60s -> 1.0, 120s -> 2.0, 180s -> 3.0
  private val ts = new ArrayTimeSeq(DsType.Gauge, minute, minute, Array(1.0, 2.0, 3.0))

  test("a time that is the end of an interval reads that interval") {
    val seq = new ReduceStepTimeSeq(ts, step20)
    assertEquals(seq(minute), 1.0)
    assertEquals(seq(2 * minute), 2.0)
    assertEquals(seq(3 * minute), 3.0)
  }

  test("a time inside an interval reads the end of the interval") {
    val seq = new ReduceStepTimeSeq(ts, step20)
    assertEquals(seq(minute + step20), 2.0)
    assertEquals(seq(minute + 2 * step20), 2.0)
    assertEquals(seq(2 * minute - 1), 2.0)
    assertEquals(seq(minute - step20), 1.0)
  }

  test("each reduced step of a minute has the value of that minute") {
    val seq = new ReduceStepTimeSeq(ts, step20)
    val values = (1 to 3).map(i => seq(minute + i * step20))
    // 80s and 100s are in the second minute, 120s ends it
    assertEquals(values.toList, List(2.0, 2.0, 2.0))
  }

  test("the original step must be a multiple of the reduced step") {
    intercept[IllegalArgumentException](new ReduceStepTimeSeq(ts, 7_000L))
  }
}
