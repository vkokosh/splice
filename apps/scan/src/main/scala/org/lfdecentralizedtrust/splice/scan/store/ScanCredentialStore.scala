// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.scan.store

import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.CloseContext
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.logging.pretty.{Pretty, PrettyPrinting}
import com.digitalasset.canton.resource.DbStorage
import com.digitalasset.canton.topology.{ParticipantId, PartyId, SynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import org.lfdecentralizedtrust.splice.codegen.java.splice
import org.lfdecentralizedtrust.splice.config.IngestionConfig
import org.lfdecentralizedtrust.splice.environment.RetryProvider
import org.lfdecentralizedtrust.splice.scan.store.db.ScanCredentialTables.ScanCredentialStoreRowData
import org.lfdecentralizedtrust.splice.store.{AppStore, Limit, MultiDomainAcsStore}
import org.lfdecentralizedtrust.splice.store.db.AcsInterfaceViewRowData
import org.lfdecentralizedtrust.splice.util.TemplateJsonDecoder

import scala.concurrent.{ExecutionContext, Future}

/** The store of the CredentialRecord contracts of the credential registry, with the active
  * records, the records archived in the recent past, and the filter rows of both.
  */
trait ScanCredentialStore extends AppStore {

  def key: ScanCredentialStore.Key

  override def dsoPartyId = key.dsoParty

  /** The record time of the first transaction or offset checkpoint that the store processed after
    * its ACS. Archives before that time are missing in the store.
    */
  def lookupStoreStartTime()(implicit tc: TraceContext): Future[Option[CantonTimestamp]]

  /** The highest record time that the store ingested. */
  def lastIngestedRecordTime: Option[CantonTimestamp]

  /** Deletes the archived records (with their filter rows) with an archived_at_let before `cutoff`,
    * in batches of `batchSize`. Returns the number of deleted records.
    */
  def pruneArchivedBefore(cutoff: CantonTimestamp, batchSize: Int)(implicit
      tc: TraceContext
  ): Future[Long]

  override lazy val acsContractFilter: MultiDomainAcsStore.ContractFilter[
    ScanCredentialStoreRowData,
    AcsInterfaceViewRowData.NoInterfacesIngested,
  ] = ScanCredentialStore.contractFilter(key)
}

object ScanCredentialStore {

  def apply(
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
  ): Future[ScanCredentialStore] =
    db.DbScanCredentialStore.create(
      key = key,
      storage = storage,
      loggerFactory = loggerFactory,
      retryProvider = retryProvider,
      migrationId = migrationId,
      participantId = participantId,
      ingestionConfig = ingestionConfig,
      defaultLimit = defaultLimit,
    )

  case class Key(
      dsoParty: PartyId,
      synchronizerId: SynchronizerId,
  ) extends PrettyPrinting {
    override def pretty: Pretty[Key] = prettyOfClass(
      param("dsoParty", _.dsoParty),
      param("synchronizerId", _.synchronizerId),
    )
  }

  def contractFilter(
      key: ScanCredentialStore.Key
  ): MultiDomainAcsStore.ContractFilter[
    ScanCredentialStoreRowData,
    AcsInterfaceViewRowData.NoInterfacesIngested,
  ] = {
    import MultiDomainAcsStore.mkFilter
    val dso = key.dsoParty.toProtoPrimitive

    MultiDomainAcsStore.SimpleContractFilter[
      ScanCredentialStoreRowData,
      AcsInterfaceViewRowData.NoInterfacesIngested,
    ](
      key.dsoParty,
      templateFilters = Map(
        mkFilter(splice.credentials.CredentialRecord.COMPANION)(
          co => co.payload.dso == dso,
          versionGuard = { case (pkgVersionSupport, now) =>
            (tc) =>
              pkgVersionSupport
                .supportsCredentialRegistry(Seq(key.dsoParty), Seq(key.dsoParty), now)(tc)
          },
        ) { contract =>
          ScanCredentialStoreRowData(contract)
        }
      ),
      interfaceFilters = Map.empty,
    )
  }
}
