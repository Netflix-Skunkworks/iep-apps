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

import java.time.Instant
import org.apache.pekko.NotUsed
import org.apache.pekko.actor.Actor
import org.apache.pekko.actor.ActorRef
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.model.HttpHeader
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.stream.scaladsl.Source
import com.netflix.atlas.core.db.TimeSeriesBuffer
import com.netflix.atlas.core.index.TagQuery
import com.netflix.atlas.core.model.ArrayTimeSeq
import com.netflix.atlas.core.model.ConsolidationFunction
import com.netflix.atlas.core.model.DataExpr
import com.netflix.atlas.core.model.DefaultSettings
import com.netflix.atlas.core.model.DsType
import com.netflix.atlas.core.model.EvalContext
import com.netflix.atlas.core.model.Query
import com.netflix.atlas.core.model.Query.KeyQuery
import com.netflix.atlas.core.model.Query.KeyValueQuery
import com.netflix.atlas.core.model.Query.PatternQuery
import com.netflix.atlas.core.model.Tag
import com.netflix.atlas.core.model.TagKey
import com.netflix.atlas.core.model.TimeSeries
import com.netflix.atlas.core.util.ArrayHelper
import com.netflix.atlas.core.util.ConcatMap
import com.netflix.atlas.core.util.ListHelper
import com.netflix.atlas.json3.Json
import com.netflix.atlas.webapi.GraphApi.DataRequest
import com.netflix.spectator.impl.PatternMatcher
import com.typesafe.config.Config
import com.typesafe.scalalogging.StrictLogging

import java.time.temporal.ChronoUnit
import java.util.UUID
import scala.concurrent.duration.*
import scala.util.Failure
import scala.util.Success
import scala.util.Try

class DruidDatabaseActor(config: Config, service: DruidMetadataService, client: DruidClient)
    extends Actor
    with StrictLogging {

  import DruidClient.*
  import DruidDatabaseActor.*

  import scala.concurrent.ExecutionContext.Implicits.global

  import ExplainApi.*
  import com.netflix.atlas.webapi.GraphApi.*
  import com.netflix.atlas.webapi.TagsApi.*

  private implicit val sys: ActorSystem = context.system

  private val maxDataSize = config.getBytes("atlas.druid.max-data-size")

  private val metadataInterval = config.getDuration("atlas.druid.metadata-interval")
  private val tagsInterval = config.getDuration("atlas.druid.tags-interval")

  private val datasourceFilter =
    PatternMatcher.compile(config.getString("atlas.druid.datasource-filter"))

  private val datasourceIgnoreFailures =
    config.getBoolean("atlas.druid.datasource-ignore-metadata-failures")

  private val normalizeRates = config.getBoolean("atlas.druid.normalize-rates")

  private var metadata: Metadata = Metadata(Nil)

  private val cancellable =
    context.system.scheduler.scheduleAtFixedRate(0.seconds, 10.minutes, self, Tick)

  def receive: Receive = {
    case Tick        => refreshMetadata(sender())
    case m: Metadata => metadata = Metadata(m.datasources.filter(_.nonEmpty))

    case req: ListTagsRequest   => listValues(sendTags(sender()), req.q, req.caller.forwardedToken)
    case req: ListKeysRequest   => listKeys(sender(), req.q)
    case req: ListValuesRequest =>
      listValues(sendValues(sender()), req.q, req.caller.forwardedToken)
    case req: DataRequest    => fetchData(sender(), req)
    case req: ExplainRequest => explain(sender(), req.dataRequest)
  }

  private def refreshMetadata(ref: ActorRef): Unit = {
    client.datasources
      .flatMapConcat { ds =>
        val sources = ds
          .filter(datasourceFilter.matches)
          .map { d =>
            val query = SegmentMetadataQuery(d, List(queryIntervalString(metadataInterval)))
            client
              .segmentMetadata(query, datasourceIgnoreFailures)
              .filter(_.nonEmpty)
              .mapConcat { rs =>
                // The result can be missing what is needed for the conversion, for example the
                // query granularity. Treat it like a failed request so the other data sources
                // are still loaded when failures are ignored.
                try {
                  List(DatasourceMetadata(d, rs.head.toDatasource))
                } catch {
                  case e: Exception if datasourceIgnoreFailures =>
                    logger.warn(s"failed to convert segment metadata, ignoring data source: $d", e)
                    Nil
                }
              }
          }
        Source(sources)
      }
      .flatMapConcat(v => v)
      .fold(List.empty[DatasourceMetadata]) { (acc, v) =>
        v :: acc
      }
      .map { vs =>
        logger.trace(s"metadata: ${Json.encode(vs)}")
        Metadata(vs)
      }
      .runWith(Sink.head)
      .onComplete {
        case Success(m) =>
          logger.info("completed loading metadata")
          ref ! m
          service.metadataRefreshed()
        case Failure(t) =>
          logger.warn("failed to refresh metadata", t)
      }
  }

  private def listKeys(ref: ActorRef, tq: TagQuery): Unit = {
    val query = tq.query.getOrElse(Query.True)
    val vs = metadata.datasources
      .filter { ds =>
        ds.metricTags.exists(query.couldMatch)
      }
      .flatMap { ds =>
        ds.metricTags.flatMap(_.keys) ::: ds.datasource.dimensions
      }
      .filter(_ > tq.offset)
      .distinct
      .sorted
      .take(tq.limit)
    ref ! KeyListResponse(vs)
  }

  /**
    * Callback for the result of a list request. On failure, the error is sent back to the
    * caller so it will fail right away with the actual cause rather than waiting for the
    * ask to time out.
    */
  type ListCallback = Try[(String, List[String])] => Unit

  private def sendValues(ref: ActorRef): ListCallback = {
    case Success((_, vs)) => ref ! ValueListResponse(vs)
    case Failure(t)       => ref ! Failure(t)
  }

  private def sendTags(ref: ActorRef): ListCallback = {
    case Success((k, vs)) => ref ! TagListResponse(vs.map(v => Tag(k, v)))
    case Failure(t)       => ref ! Failure(t)
  }

  private def listValues(callback: ListCallback, tq: TagQuery, token: Option[String]): Unit = {
    try {
      tq.key.getOrElse("name") match {
        case "name"          => listNames(callback, tq)
        case "nf.datasource" => listDatasources(callback, tq)
        case "statistic"     => listStatistics(callback, tq)
        case _               => listDimension(callback, tq, token)
      }
    } catch {
      case e: Exception => callback(Failure(e))
    }
  }

  private def getListQuery(tq: TagQuery): Query = {
    val userQuery = tq.query.getOrElse(Query.True)
    if (tq.offset == null || tq.offset == "")
      userQuery
    else
      userQuery.and(Query.GreaterThan(tq.key.getOrElse("name"), tq.offset))
  }

  private def listNames(callback: ListCallback, tq: TagQuery): Unit = {
    val query = getListQuery(tq)
    val vs = metadata.datasources
      .flatMap(_.metricTags)
      .filter(query.couldMatch)
      .map(m => m("name"))
      .distinct
      .sorted
      .take(tq.limit)
    callback(Success("name" -> vs))
  }

  private def listDatasources(callback: ListCallback, tq: TagQuery): Unit = {
    val query = getListQuery(tq)
    val vs = metadata.datasources
      .flatMap(_.metricTags)
      .filter(query.couldMatch)
      .map(m => m("nf.datasource"))
      .distinct
      .sorted
      .take(tq.limit)
    callback(Success("nf.datasource" -> vs))
  }

  private def listStatistics(callback: ListCallback, tq: TagQuery): Unit = {
    val query = getListQuery(tq)
    val vs = metadata.datasources
      .flatMap(_.metricTags)
      .filter(query.couldMatch)
      .flatMap(_.get("statistic"))
      .distinct
      .sorted
      .take(tq.limit)
    callback(Success("statistic" -> vs))
  }

  private def listDimension(callback: ListCallback, tq: TagQuery, token: Option[String]): Unit = {
    val query = getListQuery(tq)
    tq.key match {
      case Some(k) =>
        val datasources = metadata.datasources.filter { ds =>
          ds.datasource.dimensions.contains(k) && ds.metricTags.exists(query.couldMatch)
        }

        if (datasources.nonEmpty) {
          val dimensionFilterMatches = Query
            .cnfList(query)
            .map(toInClause)
            .collect {
              case q: KeyValueQuery if q.k == k => q
              case q: PatternQuery if q.k == k  => q
            }
          val druidQueries = datasources
            .flatMap { ds =>
              // If there's a metric name in the query, ensure we simplify the query taking
              // into account the name match earlier so only the branch of the :or for the particular
              // metric will be present when constructing the filter
              val names = ds.metrics.filter(m => query.couldMatch(m.tags)).map(_.metric.name)

              val filterQuery = simplify(query, names, ds.datasource.dimensions)
              if (filterQuery == Query.False) None
              else {
                Some(
                  TopNQuery(
                    dataSource = ds.name,
                    dimension =
                      toDimensionSpec(DefaultDimensionSpec(k, "value"), dimensionFilterMatches),
                    intervals = List(queryIntervalString(tagsInterval)),
                    filter = DruidFilter.forQuery(filterQuery),
                    threshold = if (tq.limit < Int.MaxValue) tq.limit else 1000
                  )
                )
              }
            }

          if (druidQueries.nonEmpty) {
            Source(druidQueries.map { q => client.topn(q, token) })
              .flatMapMerge(Int.MaxValue, v => v)
              // The merge needs sorted lists without duplicates and nothing else makes sure
              // of that, so do not rely on the order of the answer
              .map(_.flatMap(_.values).distinct.sorted)
              .fold(List.empty[String]) { (vs1, vs2) =>
                ListHelper.merge(tq.limit, vs1, vs2)
              }
              .runWith(Sink.head)
              .onComplete(result => callback(result.map(vs => k -> vs)))
          } else {
            callback(Success((null, Nil)))
          }
        } else {
          callback(Success((null, Nil)))
        }
      case None =>
        callback(Success((null, Nil)))
    }
  }

  private def queryIntervalString(duration: java.time.Duration): String = {
    val now = Instant.now().truncatedTo(ChronoUnit.MINUTES)
    s"${now.minus(duration)}/$now"
  }

  private def explain(ref: ActorRef, request: DataRequest): Unit = {
    // Like fetch, reply with the failure when a query cannot be planned. Otherwise the caller waits
    // until its ask times out, and the cause is only in the log. Unlike fetch, the query is not
    // validated, so a query without a name clause is explained rather than rejected.
    try {
      val context = determineStepSize(metadata, request.context, request.exprs)
      val druidQueryContext = toDruidQueryContext(request)
      val explanation = request.exprs
        .flatMap { expr =>
          val fetchContext = toFetchContext(context, expr)
          val exprStr = expr.toString()
          toDruidQueries(metadata, druidQueryContext, fetchContext, expr)
            .map {
              case (tags, _, q) => Map("data-expr" -> exprStr, "tags" -> tags, "druid-query" -> q)
            }
        }
        .sortWith { (m1, m2) =>
          m1("data-expr").asInstanceOf[String] < m2("data-expr").asInstanceOf[String]
        }
      ref ! explanation
    } catch {
      case e: Exception => ref ! Failure(e)
    }
  }

  /**
    * Context used to query druid for an expression. Shared by fetch and explain so the explained
    * intervals are the ones that are queried.
    */
  private def toFetchContext(context: EvalContext, expr: DataExpr): EvalContext = {
    // Adjust start time for druid fetch to avoid alignment issue of /v2/fetch chunks
    val druidContext = context.copy(start = context.start - context.step)
    val offset = expr.offset.toMillis
    if (offset == 0L) druidContext
    else druidContext.copy(druidContext.start - offset, druidContext.end - offset)
  }

  private def fetchData(ref: ActorRef, request: DataRequest): Unit = {
    try {
      request.exprs.foreach(expr => validate(expr.query))
      val context = determineStepSize(metadata, request.context, request.exprs)
      val druidQueryContext = toDruidQueryContext(request)
      // Relay the end-to-end token from the incoming request, if there was one, so the
      // druid calls can be authorized based on the initial caller
      val token = request.config.flatMap(_.caller.forwardedToken)
      val traceHeaders = request.config.fold(List.empty[HttpHeader])(_.traceHeaders)
      val druidQueries = request.exprs.map { expr =>
        fetchData(druidQueryContext, context, expr, token, traceHeaders).map(ts => expr -> ts)
      }
      Source(druidQueries)
        .flatMapMerge(Int.MaxValue, v => v)
        .fold(Map.empty[DataExpr, List[TimeSeries]]) { (acc, t) =>
          acc + t
        }
        .runWith(Sink.head)
        .onComplete {
          case Success(data) => ref ! DataResponse(context.step, data)
          case Failure(t)    => ref ! Failure(t)
        }
    } catch {
      case e: Exception => ref ! Failure(e)
    }
  }

  private def fetchData(
    druidQueryContext: Map[String, String],
    context: EvalContext,
    expr: DataExpr,
    token: Option[String],
    traceHeaders: List[HttpHeader]
  ): Source[List[TimeSeries], NotUsed] = {
    val offset = expr.offset.toMillis
    val fetchContext = toFetchContext(context, expr)
    val query = expr.query

    val druidQueries = toDruidQueries(metadata, druidQueryContext, fetchContext, expr).map {
      case (tags, metric, groupByQuery) =>
        val druidStep = math.max(metric.primaryStep, fetchContext.step)
        val metricContext = withStep(fetchContext, druidStep)
        // For sketches just use the distinct count, other types are assumed to be counters.
        val valueMapper =
          if (metric.isSketch)
            (v: Double) => v
          else
            createValueMapper(normalizeRates, metricContext, expr)
        val accumulator = new TimeSeriesAccumulator(tags, metricContext, maxDataSize, valueMapper)
        client.parseDatapoints(groupByQuery, token, traceHeaders)(accumulator).map { acc =>
          val candidates = acc.result()
          // See behavior on multi-value dimensions:
          // http://druid.io/docs/latest/querying/groupbyquery.html
          //
          // The queries sent to druid will include a filtering dimension spec to do as
          // much of the reduction server side as possible. However, it only supports list
          // and regex filters. Some queries, e.g., greater than, cannot be done with the
          // server side filter so we filter candidates locally to ensure the correct
          // results are included.
          val matchingSeries = candidates.filter(ts => query.couldMatch(ts.tags))

          // Some data may be at a higher resolution than others, if the step for the
          // output is higher resolution than a metric supports, spread it out so it
          // can be compared with the other signals.
          val series =
            if (fetchContext.step == metricContext.step) matchingSeries
            else {
              matchingSeries.map { ts =>
                val seq = new ReduceStepTimeSeq(ts.data, fetchContext.step)
                TimeSeries(ts.tags, seq)
              }
            }

          // Apply offset if present
          if (offset == 0L) series else series.map(_.offset(offset))
        }
    }

    // Filtering should have already been done at this point, just focus on the aggregation
    // behavior when evaluating the results. The query is simplified to exact matches that
    // are extracted to generate the labels. At this stage it is effectively true for matches.
    //
    // For :count, we rewrite to sum at this stage because the count will be computed on druid
    // and the final result should be summed.
    val evalExpr = expr
      .rewrite {
        case _: Query => simplifyExact(expr.query)
      }
      .rewrite {
        case af: DataExpr.Count => DataExpr.Sum(af.query, af.cf, af.offset)
      }
      .asInstanceOf[DataExpr]

    Source(druidQueries)
      .flatMapMerge(Int.MaxValue, v => v)
      .fold(List.empty[TimeSeries])(_ ::: _)
      .map { ts =>
        evalExpr.eval(context, ts).data
      }
  }

  override def postStop(): Unit = {
    cancellable.cancel()
    super.postStop()
  }
}

object DruidDatabaseActor {

  import DruidClient.*

  case object Tick

  case class Metadata(datasources: List[DatasourceMetadata])

  case class DatasourceMetadata(name: String, datasource: Datasource) {

    val metrics: List[MetricMetadata] = datasource.metrics.map { metric =>
      val baseTags = Map("name" -> metric.name, "nf.datasource" -> name)
      val tags =
        if (metric.isHistogram)
          baseTags + ("statistic" -> "percentile")
        else if (metric.isSketch)
          baseTags + ("statistic" -> "distinct")
        else
          baseTags
      MetricMetadata(metric, tags)
    }

    val metricTags: List[Map[String, String]] = metrics.map(_.tags)

    def nonEmpty: Boolean = datasource.metrics.nonEmpty
  }

  case class MetricMetadata(metric: DruidClient.Metric, tags: Map[String, String])

  private def withStep(ctx: EvalContext, step: Long): EvalContext = {
    if (step == ctx.step) {
      ctx
    } else {
      val s = ctx.start / step * step
      val e = ctx.end / step * step + step
      ctx.copy(start = s, end = e, step = step)
    }
  }

  def isSpecial(k: String): Boolean = {
    // statistic is included to support adding a percentile dimension for histogram
    // types. This will need to be refactored if we need to support explicit uses
    // in the future.
    //
    // percentile is included since it comes from the histogram type and isn't
    // available on druid. It will need to be handled in a post filter.
    k == "name" || k == "nf.datasource" || k == "statistic" || k == TagKey.percentile
  }

  /**
    * Keys that are synthesized from the value of a metric rather than being dimensions druid
    * knows about, so they must not be sent to druid as a dimension or a filter. Unlike
    * [[isSpecial]] this depends on the metric: `distinct` is only the sketch register id for a
    * sketch metric, for anything else it is an ordinary dimension name that a data source is
    * free to use.
    */
  def isSynthetic(metric: DruidClient.Metric, k: String): Boolean = {
    syntheticKeys(metric).contains(k)
  }

  /**
    * Keys synthesized from the value of `metric`. See [[isSynthetic]].
    *
    * `percentile` belongs here as well, it is synthesized from a histogram in exactly the same
    * way, but it is left in [[isSpecial]] for now because moving it would change the result of
    * existing queries that restrict on `percentile` while matching non-histogram metrics: those
    * restrictions are currently ignored and would start excluding the metric instead.
    */
  def syntheticKeys(metric: DruidClient.Metric): Set[String] = {
    if (metric.isSketch) Set(TagKey.distinct) else Set.empty
  }

  def toDimensionSpec(key: String, query: Query): DimensionSpec = {
    val matches = Query
      .cnfList(query)
      .map(toInClause)
      .collect {
        case q: KeyQuery if q.k == key => q
      }
    toDimensionSpec(DefaultDimensionSpec(key, key), matches)
  }

  private def getKey(query: Query): Option[String] = {
    query match {
      case q: Query.Equal             => Some(q.k)
      case q: Query.In                => Some(q.k)
      case Query.Not(Query.HasKey(k)) => Some(k)
      case _                          => None
    }
  }

  private def getValue(query: Query): List[String] = {
    query match {
      case q: Query.Equal             => List(q.v)
      case q: Query.In                => q.vs
      case Query.Not(Query.HasKey(_)) => List("")
      case _                          => Nil
    }
  }

  def toInClause(query: Query): Query = {
    val qs = Query.dnfList(query)
    val keys = qs.map(getKey).distinct
    keys match {
      case List(Some(k)) => Query.In(k, qs.flatMap(getValue).distinct)
      case _             => query
    }
  }

  @scala.annotation.tailrec
  private def toDimensionSpec(delegate: DimensionSpec, queries: List[Query]): DimensionSpec = {
    queries match {
      case Query.Equal(_, v) :: qs =>
        toDimensionSpec(ListFilteredDimensionSpec(delegate, List(v)), qs)
      case Query.In(_, vs) :: qs =>
        toDimensionSpec(ListFilteredDimensionSpec(delegate, vs), qs)
      case Query.Regex(_, p) :: qs =>
        toDimensionSpec(RegexFilteredDimensionSpec(delegate, s"^$p.*"), qs)
      case Query.RegexIgnoreCase(_, p) :: qs =>
        toDimensionSpec(RegexFilteredDimensionSpec(delegate, s"(?i)^$p.*"), qs)
      case _ :: qs =>
        toDimensionSpec(delegate, qs)
      case Nil =>
        delegate
    }
  }

  @scala.annotation.tailrec
  def toAggregation(metric: DruidClient.Metric, expr: DataExpr): Aggregation = {
    expr match {
      case _: DataExpr.All                        => throw new UnsupportedOperationException(":all")
      case Histogram(_) if metric.isTimer         => Aggregation.timer(metric.name)
      case Histogram(_) if metric.isDistSummary   => Aggregation.distSummary(metric.name)
      case DistinctRegisters() if metric.isSketch => Aggregation.distinctRegisters(metric.name)
      case DataExpr.GroupBy(e, _)                 => toAggregation(metric, e)
      case DataExpr.Consolidation(e, _)           => toAggregation(metric, e)
      case _ if metric.isSketch                   => Aggregation.distinct(metric.name)
      case _: DataExpr.Sum                        => Aggregation.sum(metric.name)
      case _: DataExpr.Max                        => Aggregation.max(metric.name)
      case _: DataExpr.Min                        => Aggregation.min(metric.name)
      case _: DataExpr.Count                      => Aggregation.count(metric.name)
    }
  }

  case object Histogram {

    def unapply(value: Any): Option[List[String]] = value match {
      case DataExpr.GroupBy(_: DataExpr.Sum, ks) if ks.contains(TagKey.percentile) => Some(ks)
      case e: DataExpr if restrictsOnKey(e, TagKey.percentile)                     => Some(Nil)
      case _                                                                       => None
    }
  }

  /**
    * Matches an expression that needs the raw registers of a distinct count sketch rather than
    * the finalized distinct count. This is what `:approx-distinct` produces: the registers are
    * merged by taking the max, so the estimate can be computed after both the space and time
    * aggregation rather than by combining per-interval estimates.
    */
  case object DistinctRegisters {

    def unapply(value: Any): Boolean = value match {
      case e: DataExpr =>
        e.finalGrouping.contains(TagKey.distinct) || restrictsOnKey(e, TagKey.distinct)
      case _ => false
    }
  }

  private def restrictsOnKey(expr: DataExpr, key: String): Boolean = {
    restrictsOnKey(expr.query, key)
  }

  private def restrictsOnKey(query: Query, key: String): Boolean = query match {
    case Query.And(q1, q2) => restrictsOnKey(q1, key) || restrictsOnKey(q2, key)
    case Query.Or(q1, q2)  => restrictsOnKey(q1, key) || restrictsOnKey(q2, key)
    case Query.Not(q)      => restrictsOnKey(q, key)
    case q: Query.KeyQuery => q.k == key
    case _                 => false
  }

  def toInterval(context: EvalContext): String = {
    val start = Instant.ofEpochMilli(context.start)
    val end = Instant.ofEpochMilli(context.end)
    s"$start/$end"
  }

  def createValueMapper(
    normalizeRates: Boolean,
    context: EvalContext,
    expr: DataExpr
  ): Double => Double = {

    if (isCount(expr)) {
      // Just use the raw value if count aggregation, druid will already have performed
      // the calculation.
      (v: Double) => v
    } else if (normalizeRates) {
      // Assume all values are counters that are in a rate per step. To make it consistent
      // with Atlas conventions, the value should be reported as a rate per second. This
      // may need to be revisited in the future if other types are supported.
      val stepSeconds = context.step / 1000.0
      (v: Double) => v / stepSeconds
    } else {
      expr.cf match {
        case ConsolidationFunction.Avg =>
          // If consolidating using average, divide by the multiple to preserve the unit
          // for the consolidated value.
          val multiple = context.step / DefaultSettings.stepSize
          (v: Double) => v / multiple
        case _ =>
          // For other consolidation functions like min, max, and sum, the value does not
          // need to be modified.
          (v: Double) => v
      }
    }
  }

  @scala.annotation.tailrec
  private def isCount(expr: DataExpr): Boolean = expr match {
    case by: DataExpr.GroupBy => isCount(by.af)
    case _: DataExpr.Count    => true
    case _                    => false
  }

  /**
    * Folds group by datapoints into one array per output series as they are consumed. Doing this
    * incrementally as the response is parsed avoids materializing the full set of datapoints,
    * bounding peak memory by the number of output series rather than the response size.
    */
  class TimeSeriesAccumulator(
    commonTags: Map[String, String],
    context: EvalContext,
    limit: Long,
    valueMapper: Double => Double
  ) extends DatapointConsumer {

    private val arrays = scala.collection.mutable.HashMap.empty[Map[String, String], Array[Double]]
    private val length = context.bufferSize
    private val bytesPerTimeSeries = 8L * length

    override def accept(timestamp: Long, tags: Map[String, String], value: Double): Unit = {
      val i = ((timestamp - context.start) / context.step).toInt
      if (i >= 0 && i < length) {
        val v = valueMapper(value)
        // Only materialize a buffer for groups with a non-NaN value in the window. Groups
        // with data only in neighboring time segments, or that are entirely NaN, contribute
        // nothing and are skipped to avoid allocating and aggregating empty arrays.
        if (!java.lang.Double.isNaN(v)) {
          val array = arrays.getOrElseUpdate(tags, ArrayHelper.fill(length, Double.NaN))
          array(i) = v
        }
      }
      // Stop early if data size is too large to avoid GC issues. This caps the number of
      // retained series and now fires while the response is still being parsed.
      if (arrays.size * bytesPerTimeSeries > limit) {
        throw new IllegalStateException(s"data size exceeds $limit bytes")
      }
    }

    def result(): List[TimeSeries] = {
      arrays.toList.map {
        case (tags, vs) =>
          val seq = new ArrayTimeSeq(DsType.Rate, context.start + context.step, context.step, vs)
          // Use TimeSeriesBuffer rather than TimeSeries(tags, seq) so the label is
          // computed lazily. These raw rows are immediately re-aggregated and re-labeled
          // by the eval below, so their labels are never read and the toLabel cost (a
          // large share of allocations for big group by queries) is avoided.
          //
          // ConcatMap is a lazy view of `commonTags ++ tags` that avoids materializing a
          // new map per output series. The combined tags are only read a bounded number of
          // times (query matching and the re-aggregation/labeling in eval), which is the
          // access pattern the view is intended for.
          new TimeSeriesBuffer(new ConcatMap(commonTags, tags), seq)
      }
    }
  }

  def toDruidQueryContext(request: DataRequest): Map[String, String] = {
    Map(
      "atlasQuerySource" -> request.config.map(_.id).getOrElse("unknown"),
      "atlasQueryString" -> request.config.map(_.query).getOrElse("unknown"),
      "atlasQueryGuid"   -> UUID.randomUUID().toString
    )
  }

  /**
    * Druid data sources can potentially have different step sizes. This method will look
    * at the step size of matching data sources as well as the request step in the context
    * and use the maximum of those values.
    */
  def determineStepSize(
    metadata: Metadata,
    context: EvalContext,
    exprs: List[DataExpr]
  ): EvalContext = {
    val metricSteps = exprs.flatMap { expr =>
      val query = expr.query
      metadata.datasources.flatMap { ds =>
        ds.metrics.filter(m => query.couldMatch(m.tags)).map(_.metric.primaryStep)
      }
    }
    val step = if (metricSteps.isEmpty) context.step else math.max(context.step, metricSteps.max)
    context.increaseStep(step)
  }

  def toDruidQueries(
    metadata: Metadata,
    druidQueryContext: Map[String, String],
    context: EvalContext,
    expr: DataExpr
  ): List[(Map[String, String], DruidClient.Metric, DataQuery)] = {
    val query = expr.query
    val metrics = metadata.datasources.flatMap { ds =>
      ds.metrics.filter(m => query.couldMatch(m.tags)).map { m =>
        m -> ds.datasource.dimensions
      }
    }

    metrics.flatMap {
      case (m, ds) =>
        val name = m.tags("name")
        val datasource = m.tags("nf.datasource")

        val druidStep = math.max(m.metric.primaryStep, context.step)
        val druidContext = withStep(context, druidStep)
        val intervals = List(toInterval(druidContext))

        // Common tags should be extracted for the simplified query rather than the raw
        // query. The simplified query may have additional exact matches due to simplified
        // OR clauses that need to be maintained for correct processing in the eval step.
        //
        // Synthetic keys are treated as known dimensions so that a restriction on one does not
        // simplify the whole query away, but they are excluded from the common tags: their
        // value comes from expanding the metric value, not from the query.
        val synthetic = syntheticKeys(m.metric)
        val simpleQuery = simplify(query, List(name), ds ++ synthetic)
        val commonTags = exactTags(simpleQuery) -- synthetic
        val tags = commonTags ++ m.tags

        // Add has key checks for all keys within the group by. This allows druid to remove
        // some of the results earlier on in the historical nodes.
        val finalQuery = expr.finalGrouping
          .filterNot(isSpecial)
          .filterNot(k => isSynthetic(m.metric, k))
          .map(k => Query.HasKey(k))
          .foldLeft(simpleQuery) { (q1, q2) =>
            q1.and(q2)
          }

        if (simpleQuery == Query.False) {
          None
        } else {
          val dimensions = getDimensions(simpleQuery, expr.finalGrouping, m.metric)

          // Add to the filter to remove rows that don't include the metric we're aggregating.
          // This reduces what needs to be merged and passed back to the broker, improving query
          // performance, and keeps groups without a value for the metric out of grouped results.
          // Rows with a value of 0 are kept so a measured zero can be told apart from missing
          // data. This filter cannot be used with the spectatorHistogram type in druid.
          val metricValueFilter = Query.HasKey(name)
          val finalQueryWithFilter =
            if (m.metric.isHistogram || m.metric.isSketch) finalQuery
            else finalQuery.and(metricValueFilter)

          val aggregation = toAggregation(m.metric, expr)
          val groupByQuery = GroupByQuery(
            dataSource = datasource,
            dimensions = dimensions,
            intervals = intervals,
            aggregations = List(aggregation),
            filter = DruidFilter.forQuery(finalQueryWithFilter, synthetic),
            granularity = Granularity.millis(druidStep)
          )
          // A timeseries query is cheaper, but it can only be used for aggregations that
          // return a simple numeric value. Types that expand into an additional dimension,
          // histogram buckets or sketch registers, have to use the group by response format.
          val compoundValue = m.metric.isHistogram || Aggregation.expandsToDimension(aggregation)
          val druidQuery =
            if (groupByQuery.dimensions.isEmpty && !compoundValue)
              groupByQuery.toTimeseriesQuery
            else
              groupByQuery
          Some((tags, m.metric, druidQuery.withAdditionalContext(druidQueryContext)))
        }
    }
  }

  def exactTags(query: Query): Map[String, String] = {
    query match {
      case Query.And(q1, q2) => exactTags(q1) ++ exactTags(q2)
      case Query.Equal(k, v) => Map(k -> v)
      case _                 => Map.empty
    }
  }

  def getDimensions(expr: DataExpr): List[DimensionSpec] = {
    getDimensions(expr.query, expr.finalGrouping)
  }

  def getDimensions(
    query: Query,
    groupByKeys: List[String],
    metric: DruidClient.Metric = DruidClient.Metric("")
  ): List[DimensionSpec] = {
    groupByKeys
      .filterNot(isSpecial)
      .filterNot(k => isSynthetic(metric, k))
      .map(k => toDimensionSpec(k, query))
  }

  /**
    * Simplify the query by mapping clauses for dimensions that are not present in the data source
    * to false.
    */
  private[druid] def simplify(query: Query, names: List[String], ds: List[String]): Query = {
    val simpleQuery = query match {
      case Query.And(q1, q2) => Query.And(simplify(q1, names, ds), simplify(q2, names, ds))
      case Query.Or(q1, q2)  => Query.Or(simplify(q1, names, ds), simplify(q2, names, ds))
      case Query.Not(q)      => Query.Not(simplify(q, names, ds))
      case q: KeyValueQuery if q.k == "name" => checkNameClause(q, names)
      case q: KeyQuery if q.k == "statistic" => Query.True
      case q: KeyQuery if isSpecial(q.k)     => q
      case q: KeyQuery if ds.contains(q.k)   => q
      case _: KeyQuery                       => Query.False
      case q: Query                          => q
    }
    Query.simplify(simpleQuery)
  }

  private def checkNameClause(q: KeyValueQuery, names: List[String]): Query = {
    if (names.exists(q.check)) Query.True else Query.False
  }

  /**
    * Simplify the query by keeping only clauses that have exact matches.
    */
  private[druid] def simplifyExact(query: Query): Query = {
    val simpleQuery = query match {
      case Query.And(q1, q2) => Query.And(simplifyExact(q1), simplifyExact(q2))
      case q: Query.Equal    => q
      case _: Query          => Query.True
    }
    Query.simplify(simpleQuery)
  }

  private[druid] def validate(query: Query): Unit = {
    Query.dnfList(query).foreach { q =>
      // Without a name clause, it can result in many broad druid queries that are quite
      // expensive. These vague queries can be common as intermediates when building a query,
      // but are not typically useful.
      require(hasNameClause(q), s"query does not restrict by name: $q")
    }
  }

  private def hasNameClause(query: Query): Boolean = query match {
    case Query.And(q1, q2) => hasNameClause(q1) || hasNameClause(q2)
    case q: Query.KeyQuery => q.k == "name"
    case _                 => false
  }
}
