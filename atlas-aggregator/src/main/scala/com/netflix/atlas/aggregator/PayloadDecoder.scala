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

import tools.jackson.core.JsonParser
import tools.jackson.core.JsonToken
import com.github.benmanes.caffeine.cache.Caffeine
import com.netflix.atlas.core.model.TagKey
import com.netflix.atlas.core.util.IdMap
import com.netflix.atlas.core.util.SortedTagMap
import com.netflix.atlas.core.validation.CompositeTagRule
import com.netflix.atlas.core.validation.Rule
import com.netflix.atlas.core.validation.TagRule
import com.netflix.atlas.core.validation.ValidationResult
import com.netflix.iep.config.ConfigListener
import com.netflix.iep.config.ConfigManager
import com.netflix.spectator.api.Id
import com.netflix.spectator.api.NoopRegistry
import com.netflix.spectator.atlas.impl.Parser
import com.netflix.spectator.atlas.impl.Query
import com.netflix.spectator.atlas.impl.QueryIndex
import com.netflix.spectator.impl.AsciiSet
import com.typesafe.config.Config
import com.typesafe.scalalogging.StrictLogging

import java.util.function.Consumer

/**
  * Helper for encoding and decoding the aggregator payloads. Format of the payload is a simple
  * array containing:
  *
  * - String array
  *     - Int for the number of string values
  *     - String values used in subsequent ids
  * - Meter updates, repeated until end of array
  *     - Int for the number of tags
  *     - For each tag, two ints representing the index in the string array for the key
  *       and value
  *     - Int indicating the operation, 0 means add to counter, 10 means max applied to
  *       max gauge
  *     - Double indicating the value to use when updating the meter
  *
  * @param replaceInvalidCharactersFunction
  *     Map invalid characters in the input string to a replacement character. The spectator
  *     registry will do this internally when publishing, but it is done while parsing to ensure
  *     the expected aggregate is received and there is no deduping.
  * @param validator
  *     Rules used to validate the key/value pairs for the tag maps.
  * @param rollupFunction
  *     Performs rollups if necessary to remove problematic dimensions on the input ids.
  */
class PayloadDecoder(
  replaceInvalidCharactersFunction: String => String,
  validator: TagRule,
  rollupFunction: Id => Id
) extends StrictLogging {

  import PayloadDecoder.*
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

    // Reused for every datapoint in the payload. Avoids allocating an Either, a Tuple2 and
    // a boxed Integer for each datapoint, which is a measurable cost at high datapoint rates.
    val decoded = new Decoded

    requireNextToken(parser, JsonToken.START_ARRAY)
    val numStrings = nextInt(parser)
    val strings = loadStringTable(numStrings, parser)
    val nameIdx = findName(strings)

    var t = parser.nextToken()
    while (t != null && t != JsonToken.END_ARRAY) {
      numDatapoints += 1
      val numTags = parser.getIntValue
      loadTags(numTags, strings, nameIdx, parser, decoded)
      val value = nextDouble(parser)
      if (decoded.failure != null) {
        validationResults += decoded.failure
      } else if (decoded.id != null) {
        val id = decoded.id
        decoded.op match {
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
      } else {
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

  /**
    * Read the tags for one datapoint. The outcome is written to `out`: `failure` is set if
    * validation failed, `id` is set if the datapoint should be processed, and if both are null
    * the datapoint was dropped by a rollup policy.
    */
  private def loadTags(
    n: Int,
    strings: Array[String],
    nameIdx: Int,
    parser: JsonParser,
    out: Decoded
  ): Unit = {
    out.id = null
    out.failure = null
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
      out.failure = ValidationResult.Fail("HasKeyRule", s"missing key 'name'", builder.result())
    } else {
      val id = Id.unsafeCreate(name, tags, pos)
      if (result == TagRule.Pass) {
        // Validation of individual key/value pairs passed, now check rules for the
        // overall tag set
        if (numUserTags > maxUserTags) {
          out.failure = ValidationResult.Fail(
            "MaxUserTagsRule",
            s"too many user tags: $numUserTags > $maxUserTags",
            IdMap(id)
          )
        } else {
          out.id = rollupFunction(id)
          out.op = op
        }
      } else {
        // Tag rule check failed
        out.failure = ValidationResult.Fail("KeyValueRule", result, IdMap(id))
      }
    }
  }
}

object PayloadDecoder {

  case object NoValidation extends TagRule {
    override def validate(k: String, v: String): String = TagRule.Pass
  }

  /** Mutable holder for the outcome of decoding a single datapoint. Not thread safe. */
  private final class Decoded {

    var id: Id = _
    var op: Int = 0
    var failure: ValidationResult = _
  }

  case class Result(numDatapoints: Int, numDropped: Int, failures: List[ValidationResult])

  case class RollupPolicy(query: Query, rollup: java.util.List[String], shouldDrop: Boolean)

  private val ADD = 0
  private val MAX = 10

  private val config = ConfigManager.get().getConfig("atlas.aggregator")

  @volatile private var rollupPolicies = QueryIndex.newInstance[RollupPolicy](new NoopRegistry)

  ConfigManager
    .dynamicConfigManager()
    .addListener(
      ConfigListener.forConfigList(
        "atlas.aggregator.rollup-policy",
        ps => updateRollupPolicies(ps)
      )
    )

  private def updateRollupPolicies(policies: java.util.List[? <: Config]): Unit = {
    val idx = QueryIndex.newInstance[RollupPolicy](new NoopRegistry)
    policies.forEach { c =>
      val query = Parser.parseQuery(c.getString("query"))
      val rollup = c.getStringList("rollup")
      val drop = c.hasPath("drop") && c.getBoolean("drop")
      val policy = RollupPolicy(query, rollup, drop)
      idx.add(query, policy)
    }
    rollupPolicies = idx
  }

  private val maxUserTags = config.getInt("validation.max-user-tags")

  private val validator = {
    val rs = Rule.load(config.getConfigList("validation.rules"))
    require(rs.nonEmpty, "validation rule set is empty")
    rs.foreach { r =>
      require(r.isInstanceOf[TagRule], s"only TagRule instances are permitted: $r")
    }
    CompositeTagRule(rs.map(_.asInstanceOf[TagRule]))
  }

  private val allowedCharacters = AsciiSet.fromPattern(config.getString("allowed-characters"))

  private val stringCache = Caffeine
    .newBuilder()
    .maximumSize(config.getInt("cache.strings.max-size"))
    .build[String, String]()

  /**
    * For internal usage after validation has already been performed. Avoids the cost of
    * validation and data cleaning steps that are normally done while reading. The strings
    * are still canonicalized through the cache so that equal tag keys/values share a single
    * instance. This lets downstream equality checks (registry getOrCreate, query index match
    * caches) short-circuit on reference equality rather than comparing characters.
    */
  val internal: PayloadDecoder = new PayloadDecoder(canonicalize, NoValidation, ts => ts)

  /**
    * Get a default instance for reading/writing the payloads. It will perform full validation
    * and cleanup of data that is read.
    */
  val default: PayloadDecoder = new PayloadDecoder(replaceInvalidCharacters, validator, rollup)

  private def replaceInvalidCharacters(s: String): String = {
    var value = stringCache.getIfPresent(s)
    if (value == null) {
      // To avoid blocking for loading cache, we do an explicit get/put. The replacement may
      // occur multiple times for the same string, but that is not a problem here.
      value = allowedCharacters.replaceNonMembers(s, '_')
      stringCache.put(s, value)
    }
    value
  }

  private def canonicalize(s: String): String = {
    var value = stringCache.getIfPresent(s)
    if (value == null) {
      // No character replacement is needed for internal traffic, so the first-seen instance
      // becomes the canonical one. As with replaceInvalidCharacters, a benign race may briefly
      // leave two instances for the same value until the cache settles.
      stringCache.put(s, s)
      value = s
    }
    value
  }

  /**
    * Handle any automatic rollups on the id.
    */
  private def rollup(id: Id): Id = {
    var shouldDrop = false
    val rollup = new java.util.HashSet[String]()
    val consumer: Consumer[RollupPolicy] = policy => {
      shouldDrop = shouldDrop || policy.shouldDrop
      if (!shouldDrop)
        rollup.addAll(policy.rollup)
    }
    rollupPolicies.forEachMatch(id, consumer)

    if (shouldDrop)
      null
    else if (rollup.isEmpty)
      id
    else
      id.filterByKey(k => !rollup.contains(k))
  }
}
