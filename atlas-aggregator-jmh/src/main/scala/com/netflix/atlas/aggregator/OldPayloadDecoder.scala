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

import com.netflix.atlas.core.model.TagKey
import com.netflix.atlas.aggregator.PayloadDecoder.Result
import com.netflix.atlas.core.util.IdMap
import com.netflix.atlas.core.util.SortedTagMap
import com.netflix.atlas.core.validation.TagRule
import com.netflix.atlas.core.validation.ValidationResult
import com.netflix.spectator.api.Id
import com.typesafe.scalalogging.StrictLogging
import tools.jackson.core.JsonParser
import tools.jackson.core.JsonToken

/**
  * Copy of `PayloadDecoder` as it was before the per-datapoint `Either`/`Tuple2` allocations were
  * removed. Kept only as the baseline for `PayloadDecoderBench`.
  */
class OldPayloadDecoder(
  replaceInvalidCharactersFunction: String => String,
  validator: TagRule,
  rollupFunction: Id => Id
) extends StrictLogging {

  import OldPayloadDecoder.*
  import com.netflix.atlas.json3.JsonParserHelper.*

  /**
    * Decode payload and send the updates to the aggregator implementation.
    *
    * @param parser
    *     Parser to use for reading the payload.
    * @param aggregator
    *     Handler that will receive the updates.
    * @return
    *     Indicates whether or not all of the datapoints in the payload were processed
    *     successfully.
    */
  def decode(parser: JsonParser, aggregator: Aggregator): Result = {
    val validationResults = List.newBuilder[ValidationResult]
    var numDatapoints = 0
    var numDropped = 0

    requireNextToken(parser, JsonToken.START_ARRAY)
    val numStrings = nextInt(parser)
    val strings = loadStringTable(numStrings, parser)
    val nameIdx = findName(strings)

    var t = parser.nextToken()
    while (t != null && t != JsonToken.END_ARRAY) {
      numDatapoints += 1
      val numTags = parser.getIntValue
      val result = loadTags(numTags, strings, nameIdx, parser)
      val value = nextDouble(parser)
      result match {
        case Left(vr) =>
          validationResults += vr
        case Right((id, op)) if id != null =>
          op match {
            case ADD =>
              // Add the aggr tag to avoid values getting deduped on the backend
              logger.debug(s"received updated, ADD $id $value")
              aggregator.add(id, value)
            case MAX =>
              logger.debug(s"received updated, MAX $id $value")
              aggregator.max(id, value)
            case unk =>
              throw new IllegalArgumentException(
                s"unknown operation $unk, expected add ($ADD) or max ($MAX)"
              )
          }
        case _ =>
          numDropped += 1
      }
      t = parser.nextToken()
    }
    Result(numDatapoints, numDropped, validationResults.result())
  }

  private def loadStringTable(n: Int, parser: JsonParser): Array[String] = {
    val strings = new Array[String](n)
    var i = 0
    while (i < n) {
      strings(i) = replaceInvalidCharactersFunction(nextString(parser))
      i += 1
    }
    strings
  }

  private def findName(strings: Array[String]): Int = {
    var i = 0
    while (i < strings.length) {
      if (strings(i) == "name") return i
      i += 1
    }
    -1
  }

  private def loadTags(
    n: Int,
    strings: Array[String],
    nameIdx: Int,
    parser: JsonParser
  ): Either[ValidationResult, (Id, Int)] = {
    var result: String = TagRule.Pass
    var numUserTags = 0
    var name: String = null
    val tags = new Array[String](2 * n + 2)
    var pos = 0
    var i = 0
    while (i < n) {
      val ki = nextInt(parser)
      val k = strings(ki)
      val v = strings(nextInt(parser))
      if (ki == nameIdx) {
        // Needs to be done before pass check so that it will not get
        // incorrectly flagged as missing name if another check fails
        name = v
        numUserTags += 1
        if (result == TagRule.Pass)
          result = validator.validate("name", v)
      } else if (result == TagRule.Pass) {
        // Avoid doing unnecessary work if it has already failed validation. We still need
        // to process the entry as subsequent entries may be fine.
        tags(pos) = k
        tags(pos + 1) = v
        pos += 2
        if (!TagKey.isRestricted(k)) {
          numUserTags += 1
        }
        result = validator.validate(k, v)
      }
      i += 1
    }

    val op = nextInt(parser)
    val dsType = op match {
      case ADD => "sum"
      case MAX => "gauge"
      case _   => "gauge"
    }
    tags(pos) = TagKey.dsType
    tags(pos + 1) = dsType
    pos += 2

    if (name == null) {
      // This should never happen if clients are working properly
      val builder = new SortedTagMap.Builder(n + 1)
      var i = 0
      while (i < pos) {
        builder.add(tags(i), tags(i + 1))
        i += 2
      }
      Left(ValidationResult.Fail("HasKeyRule", s"missing key 'name'", builder.result()))
    } else {
      val id = Id.unsafeCreate(name, tags, pos)
      if (result == TagRule.Pass) {
        // Validation of individual key/value pairs passed, now check rules for the
        // overall tag set
        if (numUserTags > maxUserTags) {
          Left(
            ValidationResult.Fail(
              "MaxUserTagsRule",
              s"too many user tags: $numUserTags > $maxUserTags",
              IdMap(id)
            )
          )
        } else {
          Right(rollupFunction(id) -> op)
        }
      } else {
        // Tag rule check failed
        Left(ValidationResult.Fail("KeyValueRule", result, IdMap(id)))
      }
    }
  }
}

object OldPayloadDecoder {

  private val ADD = 0
  private val MAX = 10
  private val maxUserTags = 20
}
