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
package com.netflix.atlas.slotting

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import com.netflix.atlas.json3.Json
import com.netflix.iep.service.AbstractService
import com.netflix.spectator.api.Functions
import com.netflix.spectator.api.Registry
import com.netflix.spectator.api.patterns.PolledMeter
import com.typesafe.config.Config
import com.typesafe.scalalogging.StrictLogging
import software.amazon.awssdk.services.autoscaling.AutoScalingClient
import software.amazon.awssdk.services.autoscaling.model.DescribeAutoScalingGroupsRequest
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException
import software.amazon.awssdk.services.dynamodb.model.ScanRequest
import software.amazon.awssdk.services.ec2.Ec2Client
import software.amazon.awssdk.services.ec2.model.DescribeInstancesRequest
import software.amazon.awssdk.services.ec2.model.InstanceStateName

import scala.jdk.CollectionConverters.*
import scala.jdk.StreamConverters.*
import scala.collection.immutable.SortedMap

class SlottingService(
  config: Config,
  registry: Registry,
  asgClient: AutoScalingClient,
  ddbClient: DynamoDbClient,
  ec2Client: Ec2Client,
  slottingCache: SlottingCache
) extends AbstractService
    with Grouping
    with DynamoOps
    with StrictLogging {

  private type Item = java.util.Map[String, AttributeValue]

  private val clock = registry.clock()

  private val tableName = config.getString("aws.dynamodb.table-name")
  private val dynamodbErrors = registry.counter("dynamodb.errors")

  private val apps = config.getStringList("slotting.app-names").asScala.toSet

  @volatile
  private[slotting] var asgs = Map.empty[String, AsgDetails]

  @volatile
  private[slotting] var remainingAsgs = Set.empty[String]

  @volatile
  private var asgsAvailable = false

  private val asgPageSize = config.getInt("aws.autoscaling.page-size")

  private val crawlAsgsTimer = registry.timer("crawl.timer", "id", "asgs")
  private val crawlAsgsCount = registry.counter("crawl.count", "id", "asgs")
  private val crawlAsgsErrors = registry.counter("crawl.errors", "id", "asgs")

  private val lastUpdateAsgs = PolledMeter
    .using(registry)
    .withId(registry.createId("last.update", "id", "asgs"))
    .monitorValue(new AtomicLong(clock.wallTime()), Functions.AGE)

  private def crawlAsgsTask(): Unit = {
    if (!asgsAvailable) {
      val start = registry.clock().monotonicTime()
      var elapsed = 0L

      try {
        asgs = crawlAutoScalingGroups(asgPageSize, apps)
        remainingAsgs = asgs.keySet
        asgsAvailable = true
      } catch {
        case e: Exception =>
          crawlAsgsErrors.increment()
          throw e
      } finally {
        elapsed = registry.clock().monotonicTime() - start
        crawlAsgsTimer.record(elapsed, TimeUnit.NANOSECONDS)
      }

      logger.info(s"crawled ${asgs.size} asgs in ${fmtTime(elapsed)}")
      lastUpdateAsgs.set(clock.wallTime())
    }

    if (allDataAvailable) updateSlots()
  }

  /** Crawl ASGs and return a map of asgName -> AsgDetails, for defined appNames.
    *
    * Count the ASGs here, to avoid data consistency issues with publishing the count
    * on the minute boundary when the task runs.
    *
    */
  private def crawlAutoScalingGroups(
    pageSize: Int,
    includedApps: Set[String]
  ): Map[String, AsgDetails] = {
    val request = DescribeAutoScalingGroupsRequest
      .builder()
      .maxRecords(pageSize)
      .build()

    asgClient
      .describeAutoScalingGroupsPaginator(request)
      .autoScalingGroups()
      .stream()
      .toScala(List)
      .filter(asg => includedApps.contains(getApp(asg.autoScalingGroupName())))
      .map { asg =>
        crawlAsgsCount.increment()
        asg.autoScalingGroupName() -> mkAsgDetails(asg)
      }
      .toMap
  }

  @volatile
  private[slotting] var instanceInfo = Map.empty[String, Ec2InstanceDetails]

  @volatile
  private var instanceInfoAvailable = false

  private val ec2PageSize = config.getInt("aws.ec2.page-size")

  private val crawlInstancesTimer = registry.timer("crawl.timer", "id", "instances")
  private val crawlInstancesCount = registry.counter("crawl.count", "id", "instances")
  private val crawlInstancesErrors = registry.counter("crawl.errors", "id", "instances")

  private val lastUpdateInstances = PolledMeter
    .using(registry)
    .withId(registry.createId("last.update", "id", "instances"))
    .monitorValue(new AtomicLong(clock.wallTime()), Functions.AGE)

  private def crawlInstancesTask(): Unit = {
    if (!instanceInfoAvailable) {
      val start = registry.clock().monotonicTime()
      var elapsed = 0L

      try {
        instanceInfo = crawlInstances(ec2PageSize)
        instanceInfoAvailable = true
      } catch {
        case e: Exception =>
          crawlInstancesErrors.increment()
          throw e
      } finally {
        elapsed = registry.clock().monotonicTime() - start
        crawlInstancesTimer.record(elapsed, TimeUnit.NANOSECONDS)
      }

      logger.info(s"crawled ${instanceInfo.size} instances in ${fmtTime(elapsed)}")
      lastUpdateInstances.set(clock.wallTime())
    }
  }

  /** Crawl Ec2 Instances and return a map of instanceId -> Ec2InstanceDetails.
    *
    * Filtering out instances in states other than "running" keeps the slot numbers stable for
    * a given desired capacity.
    *
    * See [[software.amazon.awssdk.services.ec2.model.InstanceStateName]] for a list of possible states.
    *
    * Count the instances here, to avoid data consistency issues with publishing the count
    * on the minute boundary when the task runs.
    *
    */
  private def crawlInstances(pageSize: Int): Map[String, Ec2InstanceDetails] = {
    val request = DescribeInstancesRequest
      .builder()
      .maxResults(pageSize)
      .build()

    ec2Client
      .describeInstancesPaginator(request)
      .reservations()
      .stream()
      .flatMap(_.instances().stream())
      .filter(_.state().name() == InstanceStateName.RUNNING)
      .map { instance =>
        crawlInstancesCount.increment()
        instance.instanceId() -> mkEc2InstanceDetails(instance)
      }
      .toScala(List)
      .toMap
  }

  private val lastUpdateCache = PolledMeter
    .using(registry)
    .withId(registry.createId("last.update", "id", "cache"))
    .monitorValue(new AtomicLong(clock.wallTime()), Functions.AGE)

  private[slotting] def updateCacheTask(): Unit = {
    val request = activeItemsScanRequest(tableName)
    val previous = slottingCache.asgs
    val updatedAsgs = SortedMap.empty[String, SlottedAsgDetails] ++ ddbClient
      .scanPaginator(request)
      .items()
      .stream()
      .map(item => cacheEntry(item, previous))
      .toScala(List)
      .flatten
      .toMap

    logger.info(s"replace cache with ${updatedAsgs.size} active asgs")
    slottingCache.asgs = updatedAsgs
    lastUpdateCache.set(clock.wallTime())
  }

  /**
    * The entry of the cache for an item. An item that cannot be read is logged and counted in
    * `slots.errors`, and does not fail the refresh of every other group. It keeps the entry
    * that the cache had for the group, since the old data is better to serve than none, and
    * it is replaced as soon as the item can be read.
    */
  private def cacheEntry(
    item: Item,
    previous: Map[String, SlottedAsgDetails]
  ): Option[(String, SlottedAsgDetails)] = {
    val name = Option(item.get(Name)).flatMap(v => Option(v.s()))
    name.flatMap { name =>
      try {
        val data = Gzip.decompressString(attribute(item, Data).b().asByteArray())
        Some(name -> Json.decode[SlottedAsgDetails](data))
      } catch {
        case e: Exception =>
          logger.error(s"keep the cache of asg $name, its item cannot be read: ${e.getMessage}")
          registry.counter(slotsErrorsId.withTag("asg", name)).increment()
          previous.get(name).map(name -> _)
      }
    }
  }

  private val deletedCount = registry.counter("deleted.count")

  private val lastUpdateJanitor = PolledMeter
    .using(registry)
    .withId(registry.createId("last.update", "id", "janitor"))
    .monitorValue(new AtomicLong(clock.wallTime()), Functions.AGE)

  private val cutoffInterval = config.getDuration("slotting.cutoff-interval")

  private def janitorTask(): Unit = {
    var count = 0
    val request = oldItemsScanRequest(tableName, cutoffInterval)
    ddbClient
      .scanPaginator(request)
      .items()
      .stream()
      .forEach { item =>
        val name = item.get(Name).s()
        try {
          logger.debug(s"delete item $name")
          ddbClient.deleteItem(deleteItemRequest(tableName, name))
          count += 1
        } catch {
          case e: Exception =>
            logger.error(s"failed to delete item $name", e)
            dynamodbErrors.increment()
        }
      }

    logger.info(s"removed $count items older than $cutoffInterval from table $tableName")
    deletedCount.increment(count)
    lastUpdateJanitor.set(clock.wallTime())
  }

  override def startImpl(): Unit = {
    val desiredRead = Util.getLongOrDefault(config, "aws.dynamodb.read-capacity")
    val desiredWrite = Util.getLongOrDefault(config, "aws.dynamodb.write-capacity")

    initTable(ddbClient, tableName, desiredRead, desiredWrite, dynamodbErrors)

    updateCacheTask()

    val asgInterval = config.getDuration("aws.autoscaling.crawl-interval")
    val ec2Interval = config.getDuration("aws.ec2.crawl-interval")
    val cacheInterval = config.getDuration("slotting.cache-load-interval")
    val janitorInterval = config.getDuration("slotting.janitor-interval")

    Util.startScheduler(registry, "crawlAsgs", asgInterval, () => crawlAsgsTask())
    Util.startScheduler(registry, "crawlInstances", ec2Interval, () => crawlInstancesTask())
    Util.startScheduler(registry, "cacheLoad", cacheInterval, () => updateCacheTask())
    Util.startScheduler(registry, "janitor", janitorInterval, () => janitorTask())
  }

  override def stopImpl(): Unit = {}

  private def allDataAvailable: Boolean = {
    asgsAvailable && instanceInfoAvailable
  }

  private def fmtTime(elapsed: Long): String = {
    f"${elapsed / 1000000000d}%.2f seconds"
  }

  private val lastUpdateSlots = PolledMeter
    .using(registry)
    .withId(registry.createId("last.update", "id", "slots"))
    .monitorValue(
      new AtomicLong(clock.wallTime),
      Functions.AGE
    )

  /** Update the slot mappings. This should only be invoked by a single thread at a given time. Since the
    * set of remaining ASGs is updated while updating slots, this operation will be performed after crawling
    * ASGs if the instance data is available.
    */
  private[slotting] def updateSlots(): Unit = {
    // Instance data is updated in another thread. Capture it to ensure there is a consistent copy used for
    // this update operation.
    val instanceData = instanceInfo
    asgsAvailable = false
    instanceInfoAvailable = false

    // A crawl that finds nothing is more likely an AWS or permissions problem than a region with
    // no groups or no running instances. Acting on it would deactivate every group (no ASGs) or
    // drop the slot of every instance (no instances), so leave the table alone. Both crawls run
    // again before the next round.
    if (asgs.isEmpty || instanceData.isEmpty) {
      if (asgs.isEmpty) crawlAsgsErrors.increment()
      if (instanceData.isEmpty) crawlInstancesErrors.increment()
      logger.error(
        s"skip the update of slots, a crawl found nothing: ${asgs.size} asgs, " +
          s"${instanceData.size} instances"
      )
      return
    }

    tableItems().forEach(item => updateSlotsOfItem(item, instanceData))

    remainingAsgs.foreach { name =>
      addItem(name, asgs(name), instanceData)
    }

    lastUpdateSlots.set(clock.wallTime)
  }

  private def attribute(item: Item, key: String): AttributeValue = {
    Option(item.get(key)).getOrElse(throw new IllegalArgumentException(s"no attribute $key"))
  }

  /**
    * Update, or deactivate, the group of one item of the table. An item that cannot be read (an
    * attribute that is missing or of another type, data that does not decode) is logged and
    * counted in `slots.errors` and left as it is, so one bad row does not stop the update of
    * every other group. The group is also left out of the ones to add: its row is there, so the
    * conditional put of a new row for it would only be refused.
    */
  private[slotting] def updateSlotsOfItem(
    item: Item,
    instanceData: Map[String, Ec2InstanceDetails]
  ): Unit = {
    val name = Option(item.get(Name)).flatMap(v => Option(v.s()))
    name match {
      case None =>
        logger.error(s"skip item without a name, its attributes are ${item.keySet()}")
        registry.counter(slotsErrorsId.withTag("asg", "unknown")).increment()
      case Some(name) =>
        try {
          val active = Option(attribute(item, Active).bool()).getOrElse(
            throw new IllegalArgumentException(s"attribute $Active is not a bool")
          )

          if (remainingAsgs.contains(name))
            updateItem(name, item, asgs(name), instanceData)
          else if (active)
            deactivateItem(name)
        } catch {
          case e: Exception =>
            logger.error(s"skip item $name: ${e.getMessage}", e)
            registry.counter(slotsErrorsId.withTag("asg", name)).increment()
            remainingAsgs = remainingAsgs - name
        }
    }
  }

  /** Every item of the table. A scan returns one page (at most 1 MB) and the paginator reads the
    * rest, so a group is only missing from here if it is not in the table. Taking the first page
    * only would make the groups on later pages look new, and they would get their slots assigned
    * again from 0.
    */
  private[slotting] def tableItems(): java.util.stream.Stream[Item] = {
    val request = ScanRequest.builder().tableName(tableName).build()
    ddbClient.scanPaginator(request).items().stream()
  }

  private val slotsChangedId = registry.createId("slots.changed")
  private val slotsErrorsId = registry.createId("slots.errors")

  private def updateItem(
    name: String,
    item: Item,
    newAsgDetails: AsgDetails,
    instanceData: Map[String, Ec2InstanceDetails]
  ): Unit = {
    val oldData = Gzip.decompressString(item.get(Data).b().asByteArray())
    val slotsErrors = registry.counter(slotsErrorsId.withTag("asg", name))
    val newData = mkNewDataMergeSlots(oldData, newAsgDetails, instanceData, slotsErrors)

    try {
      if (newData == oldData) {
        logger.debug(s"update timestamp for asg $name")
        val timestamp = item.get(Timestamp).n().toLong
        ddbClient.updateItem(updateTimestampItemRequest(tableName, name, timestamp))
      } else {
        logger.info(s"merge slots for asg $name")
        ddbClient.updateItem(
          updateAsgItemRequest(
            tableName,
            name,
            Gzip.compressString(oldData),
            Gzip.compressString(newData)
          )
        )
        registry.counter(slotsChangedId.withTag("asg", name)).increment()
      }
    } catch {
      case e: Exception =>
        logger.error(s"failed to update item $name: new: $newData, old: $oldData", e)
        dynamodbErrors.increment()
    }

    remainingAsgs = remainingAsgs - name
  }

  private def deactivateItem(name: String): Unit = {
    try {
      logger.info(s"deactivate asg $name")
      ddbClient.updateItem(deactivateAsgItemRequest(tableName, name))
    } catch {
      case e: Exception =>
        logger.error(s"failed to deactivate item $name", e)
        dynamodbErrors.increment()
    }
  }

  private def addItem(
    name: String,
    newAsgDetails: AsgDetails,
    instanceData: Map[String, Ec2InstanceDetails]
  ): Unit = {
    val newData = mkNewDataAssignSlots(newAsgDetails, instanceData)
    try {
      logger.info(s"assign slots for asg $name")
      ddbClient.putItem(putAsgItemRequest(tableName, name, Gzip.compressString(newData)))
      registry.counter(slotsChangedId.withTag("asg", name)).increment()
    } catch {
      case _: ConditionalCheckFailedException =>
        // Another instance of the service added the row after the scan. Its slots stand, and
        // the next round merges into them.
        logger.info(s"item $name was added by another writer, keep it")
      case e: IllegalArgumentException =>
        logger.error(s"failed to assign slots, not updating item $name: $newData", e)
        registry.counter(slotsErrorsId.withTag("asg", name)).increment()
      case e: Exception =>
        logger.error(s"failed to put item $name: $newData", e)
        dynamodbErrors.increment()
    }
  }
}
