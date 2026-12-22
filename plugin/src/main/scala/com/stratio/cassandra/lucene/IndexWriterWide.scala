/*
 * Copyright (C) 2014 Stratio (http://stratio.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.stratio.cassandra.lucene

import org.apache.cassandra.db.rows.Row
import org.apache.cassandra.db.{Clustering, DecoratedKey, RangeTombstone, SinglePartitionReadCommand, Slice}
import org.apache.cassandra.index.transactions.IndexTransaction
import org.apache.cassandra.index.transactions.IndexTransaction.Type.CLEANUP
import org.apache.cassandra.utils.concurrent.OpOrder

import scala.jdk.CollectionConverters._
import scala.collection.mutable.ListBuffer


/** [[IndexWriter]] for wide rows.
  *
  * The rows and deletions passed to this writer are the incoming update, not the data Cassandra
  * keeps after reconciling it.  An update can be older than data already flushed to disk, for
  * example when a hint is replayed.  So nothing is written to Lucene until [[commit]], which runs
  * after the update has been applied and reads the affected rows back from the storage engine.
  * Lucene is then written with what the base table actually holds.
  *
  * @param service         the service to perform the indexing operation
  * @param key             key of the partition being modified
  * @param nowInSec        current time of the update operation
  * @param opGroup         operation group spanning the update operation
  * @param transactionType what kind of update is being performed on the base data
  * @author Andres de la Pena `adelapena@stratio.com`
  */
class IndexWriterWide(
    service: IndexServiceWide,
    key: DecoratedKey,
    nowInSec: Int,
    opGroup: OpOrder.Group,
    transactionType: IndexTransaction.Type)
  extends IndexWriter(service, key, nowInSec, opGroup, transactionType) {

  /** The clustering keys of the updated rows. */
  private val clusterings = new java.util.TreeSet[Clustering[_]](metadata.comparator)

  /** The clustering slices covered by range deletions in the update. */
  private val deletedSlices = new ListBuffer[Slice]()

  /** Whether the update contains a partition deletion. */
  private var partitionDeleted = false

  /** @inheritdoc */
  override def delete() {
    // Cleanup removes partitions this node no longer owns, and finish() skips commit() for it.
    if (transactionType == CLEANUP) service.delete(key) else partitionDeleted = true
  }

  /** @inheritdoc */
  override def delete(tombstone: RangeTombstone): Unit = {
    val slice = tombstone.deletedSlice
    if (transactionType == CLEANUP) service.delete(key, slice) else deletedSlices += slice
  }

  /** @inheritdoc */
  override def index(row: Row) {
    clusterings.add(row.clustering)
  }

  /** @inheritdoc */
  override def commit() {
    if (partitionDeleted) {
      // Remove every document of the partition, then restore the rows that are still live,
      // because the deletion may be older than some of them.
      service.delete(key)
      read(SinglePartitionReadCommand.fullPartitionRead(metadata, nowInSec, key)).asScala.foreach(write)
    } else {
      deletedSlices.foreach(slice => {
        service.delete(key, slice)
        read(SinglePartitionReadCommand.create(metadata, nowInSec, key, slice)).asScala.foreach(write)
      })

      if (!clusterings.isEmpty) {
        val found = new java.util.TreeSet[Clustering[_]](metadata.comparator)
        read(SinglePartitionReadCommand.create(metadata, nowInSec, key, clusterings)).asScala.foreach(row => {
          found.add(row.clustering)
          write(row)
        })
        clusterings.forEach(clustering => if (!found.contains(clustering)) {
          tracer.trace("Lucene index deleting document")
          service.delete(key, clustering)
        })
      }
    }
  }

  /** Writes a row read from the storage engine to Lucene. */
  private[this] def write(row: Row): Unit = {
    if (row.hasLiveData(nowInSec, metadata.enforceStrictLiveness)) {
      tracer.trace("Lucene index writing document")
      service.upsert(key, row, nowInSec)
    } else {
      tracer.trace("Lucene index deleting document")
      service.delete(key, row.clustering)
    }
  }
}
