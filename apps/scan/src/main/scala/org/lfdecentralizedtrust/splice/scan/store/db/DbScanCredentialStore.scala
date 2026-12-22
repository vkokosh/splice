// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.scan.store.db

import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.CloseContext
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.resource.DbStorage
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.tracing.TraceContext
import org.lfdecentralizedtrust.splice.config.IngestionConfig
import org.lfdecentralizedtrust.splice.environment.RetryProvider
import org.lfdecentralizedtrust.splice.scan.store.ScanCredentialStore
import org.lfdecentralizedtrust.splice.store.Limit
import org.lfdecentralizedtrust.splice.store.db.{
  AcsArchiveConfig,
  DbAcsArchivePruner,
  DbAppStore,
  DbMultiDomainAcsStore,
  StoreDescriptor,
}
import org.lfdecentralizedtrust.splice.util.TemplateJsonDecoder

import scala.concurrent.{ExecutionContext, Future}

object DbScanCredentialStore {

  /** Looks up the store ids, and creates the store. */
  def create(
      key: ScanCredentialStore.Key,
      storage: DbStorage,
      loggerFactory: NamedLoggerFactory,
      retryProvider: RetryProvider,
      migrationId: Long,
      participantId: ParticipantId,
      ingestionConfig: IngestionConfig,
      defaultLimit: Limit,
  )(implicit
      ec: ExecutionContext,
      templateJsonDecoder: TemplateJsonDecoder,
      closeContext: CloseContext,
      tc: TraceContext,
  ): Future[DbScanCredentialStore] =
    DbMultiDomainAcsStore
      .lookupStoreIds(storage, acsStoreDescriptor(key, participantId), None)
      .map { storeIds =>
        new DbScanCredentialStore(
          key = key,
          storage = storage,
          loggerFactory = loggerFactory,
          retryProvider = retryProvider,
          migrationId = migrationId,
          participantId = participantId,
          ingestionConfig = ingestionConfig,
          storeIds = storeIds,
          defaultLimit = defaultLimit,
        )
      }

  // Any change in the store descriptor will lead to previously deployed applications
  // forgetting all persisted data once they upgrade to the new version.
  // WARNING: Reinitializing the acs store is a very expensive operation, as it currently fetches the full
  // unfiltered ACS from the participant, irrespective of the filter defined by `acsContractFilter`.
  // Do not modify any part of the store descriptor unless you are sure that the resulting downtime is acceptable.
  def acsStoreDescriptor(
      key: ScanCredentialStore.Key,
      participantId: ParticipantId,
  ): StoreDescriptor =
    StoreDescriptor(
      version = 1,
      name = "DbScanCredentialStore",
      party = key.dsoParty,
      participant = participantId,
      key = Map(
        "dsoParty" -> key.dsoParty.toProtoPrimitive,
        "synchronizerId" -> key.synchronizerId.toProtoPrimitive,
      ),
    )

  /** Records created and archived within one batch are kept in the archive, the archive time is
    * stored as LET too, and the filter rows move to their own archive table, so that
    * the tables are the same for every ingestion batching.
    */
  val acsArchiveConfig: AcsArchiveConfig =
    AcsArchiveConfig
      .withIndexColumns(
        ScanCredentialTables.archiveTableName,
        ScanCredentialTables.ScanCredentialStoreRowData.hasIndexColumns.indexColumnNames,
      )
      .copy(
        storeArchivedAtLet = true,
        keepShortLivedRecords = true,
        filterRows = Some(ScanCredentialTables.filterRowsConfig),
      )
}

class DbScanCredentialStore private (
    override val key: ScanCredentialStore.Key,
    storage: DbStorage,
    override protected val loggerFactory: NamedLoggerFactory,
    override protected val retryProvider: RetryProvider,
    migrationId: Long,
    participantId: ParticipantId,
    ingestionConfig: IngestionConfig,
    storeIds: DbMultiDomainAcsStore.StoreIds,
    override val defaultLimit: Limit,
)(implicit
    override protected val ec: ExecutionContext,
    templateJsonDecoder: TemplateJsonDecoder,
    closeContext: CloseContext,
) extends DbAppStore(
      storage = storage,
      acsTableName = ScanCredentialTables.acsTableName,
      interfaceViewsTableNameOpt = None,
      acsStoreDescriptor = DbScanCredentialStore.acsStoreDescriptor(key, participantId),
      storeIds = storeIds,
      migrationId = migrationId,
      synchronizerId = key.synchronizerId,
      ingestionConfig = ingestionConfig,
      acsArchiveConfigOpt = Some(DbScanCredentialStore.acsArchiveConfig),
      persistStoreStartTime = true,
    )
    with ScanCredentialStore {

  override def lookupStoreStartTime()(implicit
      tc: TraceContext
  ): Future[Option[CantonTimestamp]] = multiDomainAcsStore.lookupStoreStartTime()

  override def lastIngestedRecordTime: Option[CantonTimestamp] =
    multiDomainAcsStore.lastIngestedRecordTimes.get(key.synchronizerId)

  private val pruner =
    new DbAcsArchivePruner(multiDomainAcsStore, DbScanCredentialStore.acsArchiveConfig)

  override def pruneArchivedBefore(cutoff: CantonTimestamp, batchSize: Int)(implicit
      tc: TraceContext
  ): Future[Long] = pruner.pruneArchivedBefore(cutoff, batchSize)
}
