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
import org.apache.cassandra.db.{DecoratedKey, RangeTombstone, SinglePartitionReadCommand}
import org.apache.cassandra.index.transactions.IndexTransaction
import org.apache.cassandra.index.transactions.IndexTransaction.Type.CLEANUP
import org.apache.cassandra.utils.concurrent.OpOrder

/** [[IndexWriter]] for skinny rows.
  *
  * @param service         the service to perform the indexing operation
  * @param key             key of the partition being modified
  * @param nowInSec        current time of the update operation
  * @param opGroup         operation group spanning the update operation
  * @param transactionType what kind of update is being performed on the base data
  * @author Andres de la Pena `adelapena@stratio.com`
  */
class IndexWriterSkinny(
    service: IndexServiceSkinny,
    key: DecoratedKey,
    nowInSec: Int,
    opGroup: OpOrder.Group,
    transactionType: IndexTransaction.Type)
  extends IndexWriter(service, key, nowInSec, opGroup, transactionType) {

  /** Whether the update touched the partition's row or deleted the partition. */
  private var modified = false

  /** @inheritdoc */
  override def delete() {
    // Cleanup removes partitions this node no longer owns, and finish() skips commit() for it.
    if (transactionType == CLEANUP) service.delete(key) else modified = true
  }

  /** @inheritdoc */
  override def delete(tombstone: RangeTombstone): Unit = {
    logger.warn(s"Ignoring range tombstone $tombstone in skinny table")
  }

  /** @inheritdoc */
  override def index(row: Row) {
    modified = true
  }

  /** Indexes the row the storage engine holds after the update, not the row in the update.
    *
    * The update can be older than data already flushed to disk, for example when a hint is
    * replayed, so the row is always read back before Lucene is written.
    */
  override def commit() {
    if (!modified) return

    tracer.trace("Lucene index reading before write")
    val readRows = read(SinglePartitionReadCommand.fullPartitionRead(metadata, nowInSec, key))
    val row = if (readRows.hasNext) Some(readRows.next) else None
    if (row.exists(_.hasLiveData(nowInSec, metadata.enforceStrictLiveness))) {
      tracer.trace("Lucene index writing document")
      service.upsert(key, row.get, nowInSec)
    } else {
      tracer.trace("Lucene index deleting document")
      service.delete(key)
    }
  }
}
