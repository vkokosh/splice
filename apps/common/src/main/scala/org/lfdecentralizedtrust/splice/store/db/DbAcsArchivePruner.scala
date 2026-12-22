// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.store.db

import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.CloseContext
import com.digitalasset.canton.tracing.TraceContext
import org.lfdecentralizedtrust.splice.util.FutureUnlessShutdownUtil.futureUnlessShutdownToFuture
import slick.jdbc.canton.ActionBasedSQLInterpolation.Implicits.actionBasedSQLInterpolationCanton

import scala.concurrent.{ExecutionContext, Future}

/** Prunes the archive table of an ACS store by the ledger effective time of the archive.
  *
  * Requires `storeArchivedAtLet` in the archive config. Filter rows of pruned records
  * are deleted by the foreign key cascade of the filter archive table.
  */
class DbAcsArchivePruner(
    val acsStore: DbMultiDomainAcsStore[?],
    archiveConfig: AcsArchiveConfig,
)(implicit ec: ExecutionContext, closeContext: CloseContext)
    extends AcsTables {

  require(archiveConfig.storeArchivedAtLet, "pruning by LET needs storeArchivedAtLet")

  private val archiveTableName = archiveConfig.archiveTableName
  private val storage = acsStore.storage

  /** Deletes the archive rows of this store and migration with `archived_at_let < cutoff`, oldest first,
    * in batches of `batchSize` rows, until a batch deletes fewer than `batchSize` rows.
    *
    * Each batch is its own short DB transaction. A single statement over a large backlog would hold
    * its locks and the transaction open for long, and would cascade to the filter rows in one go.
    * [[DbTcsStore.pruneArchivedUpTo]] is the single-statement variant, by record time.
    *
    * Returns the total number of deleted rows.
    */
  def pruneArchivedBefore(cutoff: CantonTimestamp, batchSize: Int)(implicit
      tc: TraceContext
  ): Future[Long] = acsStore.waitUntilAcsIngested {
    require(batchSize > 0, "batchSize must be positive")
    val storeId = acsStore.acsStoreId
    val migrationId = acsStore.domainMigrationId
    val cutoffMicros = cutoff.toMicros
    def pruneBatches(deletedSoFar: Long): Future[Long] =
      futureUnlessShutdownToFuture(
        storage.update(
          sql"""delete from #$archiveTableName
                 where store_id = $storeId and migration_id = $migrationId
                   and event_number in (
                     select event_number from #$archiveTableName
                     where store_id = $storeId and migration_id = $migrationId
                       and archived_at_let < $cutoffMicros
                     order by archived_at_let
                     limit $batchSize
                   )""".asUpdate,
          "pruneArchivedBefore",
        )
      ).flatMap { deleted =>
        val total = deletedSoFar + deleted
        if (deleted < batchSize) Future.successful(total) else pruneBatches(total)
      }
    pruneBatches(0L)
  }
}
