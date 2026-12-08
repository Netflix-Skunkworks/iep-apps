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

import java.time.Duration
import java.time.Instant
import com.netflix.atlas.core.model.ConsolidationFunction
import com.netflix.atlas.core.model.DataExpr
import com.netflix.atlas.core.model.EvalContext
import com.netflix.atlas.core.model.Query
import com.netflix.atlas.core.model.QueryVocabulary
import com.netflix.atlas.core.stacklang.Interpreter
import com.netflix.atlas.druid.DruidClient.*
import com.netflix.atlas.eval.graph.DefaultSettings
import com.netflix.atlas.eval.graph.Grapher
import com.netflix.atlas.json3.Json
import com.netflix.atlas.webapi.GraphApi.DataRequest
import com.typesafe.config.ConfigFactory
import munit.FunSuite
import org.apache.pekko.http.scaladsl.model.Uri

class DruidDatabaseActorSuite extends FunSuite {

  import DruidDatabaseActor.*

  test("dimension to spec no matches") {
    val spec = toDimensionSpec("key", Query.Equal("app", "www"))
    val expected = DefaultDimensionSpec("key", "key")
    assertEquals(spec, expected)
  }

  test("dimension to spec: equal query") {
    val spec = toDimensionSpec("app", Query.Equal("app", "www"))
    val expected = ListFilteredDimensionSpec(DefaultDimensionSpec("app", "app"), List("www"))
    assertEquals(spec, expected)
  }

  test("dimension to spec: in query") {
    val spec = toDimensionSpec("app", Query.In("app", List("a", "b", "c")))
    val expected =
      ListFilteredDimensionSpec(DefaultDimensionSpec("app", "app"), List("a", "b", "c"))
    assertEquals(spec, expected)
  }

  test("dimension to spec: regex query") {
    val spec = toDimensionSpec("app", Query.Regex("app", "www"))
    val expected = RegexFilteredDimensionSpec(DefaultDimensionSpec("app", "app"), "^www.*")
    assertEquals(spec, expected)
  }

  test("dimension to spec: has key query") {
    val spec = toDimensionSpec("app", Query.HasKey("app"))
    val expected = DefaultDimensionSpec("app", "app")
    assertEquals(spec, expected)
  }

  test("dimension to spec: gt query") {
    val spec = toDimensionSpec("app", Query.GreaterThan("app", "www"))
    val expected = DefaultDimensionSpec("app", "app")
    assertEquals(spec, expected)
  }

  test("dimension to spec: nested") {
    val spec = toDimensionSpec(
      "app",
      Query.And(
        Query.Regex("app", "www"),
        Query.And(
          Query.Equal("app", "abc"),
          Query.In("app", List("a", "b", "c"))
        )
      )
    )
    val expected = ListFilteredDimensionSpec(
      ListFilteredDimensionSpec(
        RegexFilteredDimensionSpec(DefaultDimensionSpec("app", "app"), "^www.*"),
        List("abc")
      ),
      List("a", "b", "c")
    )
    assertEquals(spec, expected)
  }

  test("exactTags: extract equal clauses") {
    val expected = Map("a" -> "1", "b" -> "2")
    val query = Query.And(Query.Equal("a", "1"), Query.Equal("b", "2"))
    assertEquals(exactTags(query), expected)
  }

  test("exactTags: ignore regex") {
    val expected = Map("b" -> "2")
    val query = Query.And(Query.Regex("a", "1"), Query.Equal("b", "2"))
    assertEquals(exactTags(query), expected)
  }

  test("exactTags: ignore OR subtree") {
    val expected = Map("a" -> "1")
    val query =
      Query.And(Query.Equal("a", "1"), Query.Or(Query.Equal("b", "2"), Query.Equal("c", "3")))
    assertEquals(exactTags(query), expected)
  }

  test("toAggregation: sum") {
    val expr = DataExpr.Sum(Query.Equal("a", "1"))
    val aggr = toAggregation(DruidClient.Metric("test"), expr)
    assertEquals(aggr, Aggregation.sum("test"))
  }

  test("toAggregation: count") {
    val expr = DataExpr.Count(Query.Equal("a", "1"))
    val aggr = toAggregation(DruidClient.Metric("test"), expr)
    assertEquals(aggr, Aggregation.count("test"))
  }

  test("toAggregation: min") {
    val expr = DataExpr.Min(Query.Equal("a", "1"))
    val aggr = toAggregation(DruidClient.Metric("test"), expr)
    assertEquals(aggr, Aggregation.min("test"))
  }

  test("toAggregation: max") {
    val expr = DataExpr.Max(Query.Equal("a", "1"))
    val aggr = toAggregation(DruidClient.Metric("test"), expr)
    assertEquals(aggr, Aggregation.max("test"))
  }

  test("toAggregation: sum grouped") {
    val expr = DataExpr.GroupBy(DataExpr.Sum(Query.Equal("a", "1")), List("a"))
    val aggr = toAggregation(DruidClient.Metric("test"), expr)
    assertEquals(aggr, Aggregation.sum("test"))
  }

  test("toAggregation: max grouped") {
    val expr = DataExpr.GroupBy(DataExpr.Max(Query.Equal("a", "1")), List("a"))
    val aggr = toAggregation(DruidClient.Metric("test"), expr)
    assertEquals(aggr, Aggregation.max("test"))
  }

  test("toAggregation: sum grouped max cf") {
    val expr = DataExpr.GroupBy(
      DataExpr.Consolidation(DataExpr.Sum(Query.Equal("a", "1")), ConsolidationFunction.Max),
      List("a")
    )
    val aggr = toAggregation(DruidClient.Metric("test"), expr)
    assertEquals(aggr, Aggregation.sum("test"))
  }

  test("toAggregation: all") {
    intercept[UnsupportedOperationException] {
      val expr = DataExpr.All(Query.Equal("a", "1"))
      toAggregation(DruidClient.Metric("test"), expr)
    }
  }

  test("getDimensions: simple sum") {
    val expr = DataExpr.GroupBy(DataExpr.Sum(Query.Equal("a", "1")), List("a"))
    val expected = List(
      ListFilteredDimensionSpec(
        DefaultDimensionSpec("a", "a"),
        List("1")
      )
    )
    assertEquals(getDimensions(expr), expected)
  }

  test("getDimensions: regex sum") {
    val expr = DataExpr.GroupBy(DataExpr.Sum(Query.Regex("a", "1")), List("a"))
    val expected = List(
      RegexFilteredDimensionSpec(
        DefaultDimensionSpec("a", "a"),
        "^1.*"
      )
    )
    assertEquals(getDimensions(expr), expected)
  }

  test("getDimensions: has sum") {
    val expr = DataExpr.GroupBy(DataExpr.Sum(Query.HasKey("a")), List("a"))
    val expected = List(DefaultDimensionSpec("a", "a"))
    assertEquals(getDimensions(expr), expected)
  }

  test("getDimensions: greater-than sum") {
    val expr = DataExpr.GroupBy(DataExpr.Sum(Query.GreaterThan("a", "1")), List("a"))
    val expected = List(DefaultDimensionSpec("a", "a"))
    assertEquals(getDimensions(expr), expected)
  }

  test("getDimensions: regex sum ignore special") {
    val expr =
      DataExpr.GroupBy(DataExpr.Sum(Query.Regex("nf.datasource", "1")), List("nf.datasource"))
    val expected = List.empty[DimensionSpec]
    assertEquals(getDimensions(expr), expected)
  }

  private val metadata = Metadata(
    List(
      DatasourceMetadata(
        "ds_1",
        Datasource(
          List("a", "b"),
          List(Metric("m1", "LONG"), Metric("m2", "LONG"))
        )
      ),
      DatasourceMetadata(
        "ds_2",
        Datasource(
          List("a", "c"),
          List(Metric("m1", "LONG"), Metric("m3", "LONG"))
        )
      )
    )
  )

  private val endTime = Instant.parse("2019-01-10T12:00:00Z")

  private val context = EvalContext(
    endTime.minus(Duration.ofHours(1)).toEpochMilli,
    endTime.toEpochMilli,
    Duration.ofMinutes(1).toMillis
  )

  private def toTestDruidQueryContext(expr: DataExpr): Map[String, String] = {
    Map(
      "atlasQuerySource" -> "test",
      "atlasQueryString" -> expr.toString(),
      "atlasQueryGuid"   -> "test-query-guid"
    )
  }

  test("toDruidQueryContext: should produce valid map from request") {
    val config = ConfigFactory.load()
    val grapher = Grapher(DefaultSettings(config))
    val uri = Uri("/api/v1/graph?q=b,foo,:eq,:sum&id=test")
    val graphCfg = grapher.toGraphConfig(uri)

    val druidQueryContext = toDruidQueryContext(
      DataRequest(
        context: EvalContext,
        List(),
        Some(graphCfg)
      )
    )
    assertEquals(druidQueryContext("atlasQuerySource"), "test")
    assertEquals(druidQueryContext("atlasQueryString"), "b,foo,:eq,:sum")
    assert(druidQueryContext("atlasQueryGuid").nonEmpty)
  }

  test("toDruidQueries: simple sum") {
    val expr = DataExpr.Sum(Query.Equal("a", "1"))
    val queries = toDruidQueries(metadata, toTestDruidQueryContext(expr), context, expr)

    assertEquals(queries.size, 4)
    assertEquals(queries.map(_._1("name")).toSet, Set("m1", "m2", "m3"))
    assertEquals(queries.map(_._1("nf.datasource")).toSet, Set("ds_1", "ds_2"))
    queries.forall(_._3.asInstanceOf[TimeseriesQuery].context == toTestDruidQueryContext(expr))
  }

  test("toDruidQueries: unknown dimensions") {
    val expr = DataExpr.Sum(Query.HasKey("c"))
    val queries = toDruidQueries(metadata, toTestDruidQueryContext(expr), context, expr)

    assertEquals(queries.size, 2)
    assertEquals(queries.map(_._1("name")).toSet, Set("m1", "m3"))
    assertEquals(queries.map(_._1("nf.datasource")).toSet, Set("ds_2"))
    queries.forall(_._3.asInstanceOf[TimeseriesQuery].context == toTestDruidQueryContext(expr))
  }

  test("toDruidQueries: unknown dimensions missing") {
    val expr = DataExpr.Sum(Query.Not(Query.HasKey("c")))
    val queries = toDruidQueries(metadata, toTestDruidQueryContext(expr), context, expr)

    assertEquals(queries.size, 4)
    assertEquals(queries.map(_._1("name")).toSet, Set("m1", "m2", "m3"))
    assertEquals(queries.map(_._1("nf.datasource")).toSet, Set("ds_1", "ds_2"))
    queries.forall(_._3.asInstanceOf[TimeseriesQuery].context == toTestDruidQueryContext(expr))
  }

  test("toDruidQueries: or with one missing dimension") {
    val expr = DataExpr.Sum(Query.Or(Query.Equal("a", "1"), Query.Equal("d", "2")))
    val queries = toDruidQueries(metadata, toTestDruidQueryContext(expr), context, expr)
    assert(queries.forall(_._1.contains("a")))
    queries.forall(_._3.asInstanceOf[TimeseriesQuery].context == toTestDruidQueryContext(expr))
  }

  test("toDruidQueries: percentile restriction") {
    val expr = DataExpr.Sum(Query.And(Query.Equal("a", "1"), Query.LessThan("percentile", "T00F2")))
    val queries = toDruidQueries(metadata, toTestDruidQueryContext(expr), context, expr)
    assertEquals(queries.size, 4)
    assert(queries.forall(_._1.contains("a")))
    queries.forall(_._3.asInstanceOf[TimeseriesQuery].context == toTestDruidQueryContext(expr))
  }

  test("toDruidQueries: or with name dimension") {
    val expr = DataExpr.Sum(
      Query.Or(
        Query.And(
          Query.Equal("name", "m1"),
          Query.Equal("b", "foo")
        ),
        Query.Equal("name", "m3")
      )
    )
    val queries = toDruidQueries(metadata, toTestDruidQueryContext(expr), context, expr)
    val m1 = queries.filter(t => t._2.name == "m1").head
    val json = Json.encode(m1._3)
    assert(json.contains("""{"dimension":"b","value":"foo","type":"selector"}"""))
    queries.forall(_._3.asInstanceOf[TimeseriesQuery].context == toTestDruidQueryContext(expr))
  }

  test("toDruidQueries: metric value filter keeps measured zeros") {
    val expr = DataExpr.Sum(Query.Equal("name", "m2"))
    val queries = toDruidQueries(metadata, toTestDruidQueryContext(expr), context, expr)
    assertEquals(queries.size, 1)
    val json = Json.encode(queries.head._3)

    // Rows without a value for the metric are still filtered out
    assert(json.contains("""{"dimension":"m2","value":"","type":"selector"}"""))
    assert(json.contains("""{"dimension":"m2","type":"selector"}"""))

    // Rows with a value of 0 are not
    assert(!json.contains("""{"dimension":"m2","value":"0","type":"selector"}"""))
  }

  test("toDruidQueries: no metric value filter for histograms") {
    val md = Metadata(
      List(
        DatasourceMetadata(
          "ds_1",
          Datasource(List("a"), List(DruidClient.Metric("h1", "spectatorHistogramTimer")))
        )
      )
    )
    val expr = DataExpr.Sum(Query.Equal("name", "h1"))
    val queries = toDruidQueries(md, toTestDruidQueryContext(expr), context, expr)
    assertEquals(queries.size, 1)
    assert(!Json.encode(queries.head._3).contains(""""dimension":"h1""""))
  }

  private val sketchMetric = DruidClient.Metric("uniq", "HLLSketchMerge")

  private val sketchMetadata = Metadata(
    List(
      DatasourceMetadata("ds_1", Datasource(List("a", "b"), List(sketchMetric)))
    )
  )

  test("toAggregation: sketch without register grouping uses the distinct count") {
    val expr = DataExpr.Sum(Query.Equal("a", "1"))
    assertEquals(toAggregation(sketchMetric, expr), Aggregation.distinct("uniq"))
  }

  test("toAggregation: sketch grouped by register returns the registers") {
    val expr = DataExpr.GroupBy(DataExpr.Max(Query.Equal("a", "1")), List("distinct"))
    assertEquals(toAggregation(sketchMetric, expr), Aggregation.distinctRegisters("uniq"))
  }

  test("toAggregation: sketch grouped by register and a dimension") {
    val expr = DataExpr.GroupBy(DataExpr.Max(Query.Equal("a", "1")), List("distinct", "a"))
    assertEquals(toAggregation(sketchMetric, expr), Aggregation.distinctRegisters("uniq"))
  }

  test("toAggregation: sketch restricted on register returns the registers") {
    val expr = DataExpr.Sum(Query.And(Query.Equal("a", "1"), Query.Equal("distinct", "R00")))
    assertEquals(toAggregation(sketchMetric, expr), Aggregation.distinctRegisters("uniq"))
  }

  test("toAggregation: register grouping on a non sketch metric is unaffected") {
    val expr = DataExpr.GroupBy(DataExpr.Max(Query.Equal("a", "1")), List("distinct"))
    assertEquals(toAggregation(DruidClient.Metric("m1", "LONG"), expr), Aggregation.max("m1"))
  }

  test("metrics: sketch is tagged with the distinct statistic") {
    val tags = sketchMetadata.datasources.head.metrics.head.tags
    assertEquals(tags("statistic"), "distinct")
    assertEquals(tags("name"), "uniq")
  }

  test("toDruidQueries: sketch register query uses a group by") {
    val expr = DataExpr.GroupBy(DataExpr.Max(Query.Equal("name", "uniq")), List("distinct"))
    val queries = toDruidQueries(sketchMetadata, toTestDruidQueryContext(expr), context, expr)

    assertEquals(queries.size, 1)
    val query = queries.head._3
    // The register dimension is synthesized from the sketch, so it must not be sent to druid as
    // a dimension. That leaves no dimensions, but the response still has to be a group by since
    // the value is a sketch rather than a number.
    val groupBy = query.asInstanceOf[GroupByQuery]
    assertEquals(groupBy.dimensions, Nil)
    assertEquals(groupBy.aggregations, List(Aggregation.distinctRegisters("uniq")))
  }

  test("toDruidQueries: sketch register query with a group by dimension") {
    val expr = DataExpr.GroupBy(DataExpr.Max(Query.Equal("name", "uniq")), List("distinct", "a"))
    val queries = toDruidQueries(sketchMetadata, toTestDruidQueryContext(expr), context, expr)

    val groupBy = queries.head._3.asInstanceOf[GroupByQuery]
    assertEquals(groupBy.dimensions.map(_.outputName), List("a"))
  }

  test("toDruidQueries: register restriction is not sent to druid as a filter") {
    val expr = DataExpr.GroupBy(
      DataExpr.Max(Query.And(Query.Equal("name", "uniq"), Query.Equal("distinct", "R00"))),
      List("distinct")
    )
    val queries = toDruidQueries(sketchMetadata, toTestDruidQueryContext(expr), context, expr)
    val groupBy = queries.head._3.asInstanceOf[GroupByQuery]
    // Druid has no register dimension to filter on, the restriction is applied to the results
    // after the sketch has been expanded.
    assertEquals(groupBy.dimensions, Nil)
    assertEquals(groupBy.filter, None)
  }

  test("toDruidQueries: distinct is an ordinary dimension for a non sketch metric") {
    // A data source is free to have a dimension actually named `distinct`. It is only the
    // sketch register id when the metric is a sketch, otherwise the restriction has to be
    // passed through to druid or the result would silently ignore it.
    val md = Metadata(
      List(
        DatasourceMetadata(
          "ds_1",
          Datasource(List("a", "distinct"), List(DruidClient.Metric("m1", "LONG")))
        )
      )
    )
    val expr = DataExpr.Sum(Query.And(Query.Equal("name", "m1"), Query.Equal("distinct", "foo")))
    val queries = toDruidQueries(md, toTestDruidQueryContext(expr), context, expr)
    val json = Json.encode(queries.head._3)
    assert(json.contains("""{"dimension":"distinct","value":"foo","type":"selector"}"""), json)
  }

  test("toDruidQueries: group by distinct on a non sketch metric is sent to druid") {
    val md = Metadata(
      List(
        DatasourceMetadata(
          "ds_1",
          Datasource(List("a", "distinct"), List(DruidClient.Metric("m1", "LONG")))
        )
      )
    )
    val expr = DataExpr.GroupBy(DataExpr.Sum(Query.Equal("name", "m1")), List("distinct"))
    val queries = toDruidQueries(md, toTestDruidQueryContext(expr), context, expr)
    val groupBy = queries.head._3.asInstanceOf[GroupByQuery]
    assertEquals(groupBy.dimensions.map(_.outputName), List("distinct"))
    assertEquals(groupBy.aggregations, List(Aggregation.sum("m1")))
  }

  test("toDruidQueries: sketch distinct count query is unchanged") {
    val expr = DataExpr.Sum(Query.Equal("name", "uniq"))
    val queries = toDruidQueries(sketchMetadata, toTestDruidQueryContext(expr), context, expr)

    val query = queries.head._3.asInstanceOf[TimeseriesQuery]
    assertEquals(query.aggregations, List(Aggregation.distinct("uniq")))
  }

  private def evalQuery(str: String): Query = {
    Interpreter(QueryVocabulary.allWords).execute(str).stack match {
      case (q: Query) :: Nil => q
      case _                 => throw new IllegalArgumentException("invalid expression")
    }
  }

  private val testMetadata = Metadata(
    List(
      DatasourceMetadata(
        "ds1",
        Datasource(
          Nil,
          List(
            Metric("a", primaryStep = 5_000),
            Metric("b", primaryStep = 30_000),
            Metric("c", primaryStep = 60_000)
          )
        )
      ),
      DatasourceMetadata(
        "ds2",
        Datasource(
          Nil,
          List(
            Metric("a", primaryStep = 20_000)
          )
        )
      ),
      DatasourceMetadata(
        "ds3",
        Datasource(
          Nil,
          List(
            Metric("d", primaryStep = 60_000),
            Metric("e", primaryStep = 60_000),
            Metric("f", primaryStep = 60_000)
          )
        )
      )
    )
  )

  test("determineStepSize: same ds, single step size") {
    val context = EvalContext(0L, 60_000L, 1_000L)
    val expr = DataExpr.Sum(Query.Equal("nf.datasource", "ds3"))
    val step = determineStepSize(testMetadata, context, List(expr)).step
    assertEquals(step, 60_000L)
  }

  test("determineStepSize: same ds, different step sizes") {
    val context = EvalContext(0L, 60_000L, 1_000L)
    val expr = DataExpr.Sum(Query.Equal("nf.datasource", "ds1"))
    val step = determineStepSize(testMetadata, context, List(expr)).step
    assertEquals(step, 60_000L)
  }

  test("determineStepSize: same ds, different step sizes subset of metrics") {
    val context = EvalContext(0L, 60_000L, 1_000L)
    val expr =
      DataExpr.Sum(Query.Equal("nf.datasource", "ds1").and(Query.In("name", List("a", "b"))))
    val step = determineStepSize(testMetadata, context, List(expr)).step
    assertEquals(step, 30_000L)
  }

  test("determineStepSize: same ds, single metric") {
    val context = EvalContext(0L, 60_000L, 1_000L)
    val expr = DataExpr.Sum(Query.Equal("nf.datasource", "ds1").and(Query.Equal("name", "a")))
    val step = determineStepSize(testMetadata, context, List(expr)).step
    assertEquals(step, 5_000L)
  }

  test("determineStepSize: single metric in multiple ds with different step") {
    val context = EvalContext(0L, 60_000L, 1_000L)
    val expr = DataExpr.Sum(Query.Equal("name", "a"))
    val step = determineStepSize(testMetadata, context, List(expr)).step
    assertEquals(step, 20_000L)
  }

  test("determineStepSize: larger context step") {
    val context = EvalContext(0L, 60_000L, 120_000L)
    val expr = DataExpr.Sum(Query.Equal("name", "a"))
    val step = determineStepSize(testMetadata, context, List(expr)).step
    assertEquals(step, 120_000L)
  }

  test("determineStepSize: multiple expressions") {
    val context = EvalContext(0L, 60_000L, 5_000L)
    val expr1 = DataExpr.Sum(Query.Equal("name", "a"))
    val expr2 = DataExpr.Sum(Query.Equal("name", "b"))
    val step = determineStepSize(testMetadata, context, List(expr1, expr2)).step
    assertEquals(step, 30_000L)
  }

  test("simplify: single name with or") {
    val q = evalQuery("name,a,:eq,dim,1,:eq,:and,name,b,:eq,dim,2,:eq,:and,:or")
    val expected = evalQuery("dim,1,:eq")
    assertEquals(simplify(q, List("a"), List("dim")), expected)
  }

  test("simplify: multiple names with or") {
    val q = evalQuery("name,a,:eq,dim,1,:eq,:and,name,b,:eq,dim,2,:eq,:and,:or")
    val expected = evalQuery("dim,1,:eq,dim,2,:eq,:or")
    assertEquals(simplify(q, List("a", "b"), List("dim")), expected)
  }

  test("simplifyExact: conjunctive clause") {
    val q = evalQuery("a,1,:eq,b,2,:eq,:and,c,3,:eq,:and")
    assertEquals(simplifyExact(q), q)
  }

  test("simplifyExact: not eq clause") {
    val q = evalQuery("a,1,:eq,b,2,:eq,:and,c,3,:eq,:not,:and")
    val expected = evalQuery("a,1,:eq,b,2,:eq,:and")
    assertEquals(simplifyExact(q), expected)
  }

  test("simplifyExact: not re clause") {
    val q = evalQuery("a,1,:eq,b,2,:eq,:and,c,3,:re,:not,:and")
    val expected = evalQuery("a,1,:eq,b,2,:eq,:and")
    assertEquals(simplifyExact(q), expected)
  }

  test("simplifyExact: or clause") {
    val q = evalQuery("a,1,:eq,a,2,:eq,:or")
    assertEquals(simplifyExact(q), Query.True)
  }

  test("simplifyExact: or query as part of conjunctive clause") {
    val q = evalQuery("a,1,:eq,b,2,:eq,c,2,:eq,:or,:and")
    val expected = evalQuery("a,1,:eq")
    assertEquals(simplifyExact(q), expected)
  }

  test("createValueMapper: normalize rates, sum") {
    val expr = DataExpr.Sum(Query.Equal("a", "1"))
    val mapper = createValueMapper(true, context, expr)
    assertEquals(mapper(1.0), 1.0 / 60)
  }

  test("createValueMapper: normalize rates, max") {
    val expr = DataExpr.Max(Query.Equal("a", "1"))
    val mapper = createValueMapper(true, context, expr)
    assertEquals(mapper(1.0), 1.0 / 60)
  }

  test("createValueMapper: avg consolidation") {
    val expr = DataExpr.Sum(Query.Equal("a", "1"))
    val mapper = createValueMapper(false, context.copy(step = 300000), expr)
    val multiple = 300000 / 5000
    assertEquals(mapper(1.0), 1.0 / multiple)
  }

  test("createValueMapper: max consolidation") {
    val expr = DataExpr.Max(Query.Equal("a", "1"))
    val mapper = createValueMapper(false, context.copy(step = 300000), expr)
    assertEquals(mapper(1.0), 1.0)
  }

  test("createValueMapper: min consolidation") {
    val expr = DataExpr.Min(Query.Equal("a", "1"))
    val mapper = createValueMapper(false, context.copy(step = 300000), expr)
    assertEquals(mapper(1.0), 1.0)
  }

  test("createValueMapper: sum consolidation") {
    val expr = DataExpr.Sum(Query.Equal("a", "1")).withConsolidation(ConsolidationFunction.Sum)
    val mapper = createValueMapper(false, context.copy(step = 300000), expr)
    assertEquals(mapper(1.0), 1.0)
  }

  test("TimeSeriesAccumulator: drops NaN-only and out-of-window groups") {
    val ctx = EvalContext(0L, 300_000L, 60_000L)
    val acc = new TimeSeriesAccumulator(Map("name" -> "foo"), ctx, Long.MaxValue, v => v)
    acc.accept(60_000L, Map("k" -> "in"), 1.0) // in window
    acc.accept(60_000L, Map("k" -> "nan"), Double.NaN) // in window but NaN
    acc.accept(-60_000L, Map("k" -> "below"), 2.0) // before window
    acc.accept(600_000L, Map("k" -> "above"), 3.0) // after window
    val result = acc.result()
    assertEquals(result.map(_.tags("k")), List("in"))
    assertEquals(result.head.tags("name"), "foo")
  }

  test("TimeSeriesAccumulator: multiple datapoints fold into one series") {
    val ctx = EvalContext(0L, 300_000L, 60_000L)
    val acc = new TimeSeriesAccumulator(Map("name" -> "foo"), ctx, Long.MaxValue, v => v)
    acc.accept(60_000L, Map("k" -> "a"), 1.0)
    acc.accept(120_000L, Map("k" -> "a"), 2.0)
    val result = acc.result()
    assertEquals(result.size, 1)
    assertEquals(result.head.tags, Map("name" -> "foo", "k" -> "a"))
  }

  test("TimeSeriesAccumulator: enforces byte limit across groups") {
    val ctx = EvalContext(0L, 300_000L, 60_000L)
    val bytesPerSeries = 8L * ctx.bufferSize
    // Limit only allows a single series; a second distinct group should trip the guard.
    val acc = new TimeSeriesAccumulator(Map("name" -> "foo"), ctx, bytesPerSeries, v => v)
    acc.accept(60_000L, Map("k" -> "a"), 1.0)
    acc.accept(120_000L, Map("k" -> "a"), 2.0) // same group, still one series
    val ex = intercept[IllegalStateException] {
      acc.accept(60_000L, Map("k" -> "b"), 3.0)
    }
    assert(ex.getMessage.contains("data size exceeds"))
  }

  test("validate: simple expr with name") {
    val query = evalQuery("app,www,:eq,name,cpu,:eq,:and")
    validate(query)
  }

  test("validate: simple expr without name") {
    val query = evalQuery("app,www,:eq,not_name,cpu,:eq,:and")
    intercept[IllegalArgumentException] {
      validate(query)
    }
  }

  test("validate: OR with name") {
    val query = evalQuery("app,www,:eq,name,cpu,:eq,:and,name,disk,:eq,:or")
    validate(query)
  }

  test("validate: OR one side without name") {
    val query = evalQuery("app,www,:eq,not_name,cpu,:eq,:and,name,disk,:eq,:or")
    intercept[IllegalArgumentException] {
      validate(query)
    }
  }

  test("validate: name only in NOT") {
    val query = evalQuery("app,www,:eq,name,cpu,:eq,:not,:and")
    intercept[IllegalArgumentException] {
      validate(query)
    }
  }

  test("validate: IN name") {
    val query = evalQuery("app,www,:eq,name,(,cpu,disk,),:in,:and")
    validate(query)
  }

  test("validate: haskey name") {
    val query = evalQuery("app,www,:eq,name,:has,:and")
    validate(query)
  }

  test("validate: regex name") {
    val query = evalQuery("app,www,:eq,name,cpu,:re,:and")
    validate(query)
  }

  test("validate: greater than name") {
    val query = evalQuery("app,www,:eq,name,cpu,:gt,:and")
    validate(query)
  }
}
