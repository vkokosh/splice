// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.store.db

import cats.data.NonEmptyList
import com.daml.metrics.api.noop.NoOpMetricsFactory
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.resource.DbStorage
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.daml.lf.data.Time.Timestamp
import org.lfdecentralizedtrust.splice.codegen.java.splice.amulet.AppRewardCoupon
import org.lfdecentralizedtrust.splice.config.IngestionConfig
import org.lfdecentralizedtrust.splice.environment.{DarResources, RetryProvider}
import org.lfdecentralizedtrust.splice.environment.ledger.api.{
  TransactionTreeUpdate,
  TreeUpdateOrOffsetCheckpoint,
}
import org.lfdecentralizedtrust.splice.store.StoreTestBase.testTxLogConfig
import org.lfdecentralizedtrust.splice.store.db.AcsRowData.HasIndexColumns
import org.lfdecentralizedtrust.splice.store.{HardLimit, Limit, MultiDomainAcsStore, StoreTestBase}
import org.lfdecentralizedtrust.splice.util.{Contract, ResourceTemplateDecoder, TemplateJsonDecoder}
import slick.jdbc.JdbcProfile

import scala.concurrent.Future

/** The ingestion options of [[DbMultiDomainAcsStore]] that are off by default, each on a test store. */
class DbAcsStoreIngestionOptionsTest
    extends StoreTestBase
    with SplicePostgresTest
    with AcsJdbcTypes {

  private val archiveTableName = "acs_store_archived_options_test"

  private def mkStore(id: Int, archiveConfig: AcsArchiveConfig): DbMultiDomainAcsStore[?] = {
    val participantId = mkParticipantId("DbAcsStoreIngestionOptionsTest")
    implicit val templateJsonDecoder: TemplateJsonDecoder =
      new ResourceTemplateDecoder(
        ResourceTemplateDecoder.loadPackageSignaturesFromResources(DarResources.amulet.all),
        loggerFactory,
      )
    DbMultiDomainAcsStore
      .create(
        storage,
        "acs_store_template",
        Some("txlog_store_template"),
        None,
        storeDescriptor(2 * id, participantId),
        Some(storeDescriptor(2 * id + 1, participantId)),
        loggerFactory,
        contractFilter,
        testTxLogConfig,
        0L,
        dummyDomain,
        RetryProvider(loggerFactory, timeouts, FutureSupervisor.Noop, NoOpMetricsFactory),
        IngestionConfig(),
        defaultLimit = HardLimit.tryCreate(Limit.DefaultMaxPageSize),
        acsArchiveConfigOpt = Some(archiveConfig),
      )
      .futureValue
  }

  private def c(i: Int): Contract[AppRewardCoupon.ContractId, AppRewardCoupon] =
    appRewardCoupon(i, dsoParty, contractId = validContractId(i))

  private def archivedTimes(contract: Contract[?, ?]): Future[Seq[(Long, Option[Long])]] = {
    import storage.api.jdbcProfile.api.*
    storage
      .query(
        sql"""select archived_at, archived_at_let from #$archiveTableName
              where contract_id = ${contract.contractId.contractId}"""
          .as[(Long, Option[Long])],
        "test.archivedTimes",
      )
      .failOnShutdown
  }

  "storeArchivedAtLet" should {

    "store the ledger effective time of the archive next to its record time" in {
      implicit val store: DbMultiDomainAcsStore[?] = mkStore(
        0,
        AcsArchiveConfig(
          archiveTableName,
          AcsArchiveConfig.defaultBaseColumns,
          storeArchivedAtLet = true,
        ),
      )
      val coupon = c(1)
      val effectiveAt = CantonTimestamp.ofEpochSecond(200)
      val recordTime = CantonTimestamp.ofEpochSecond(230)
      for {
        _ <- initWithAcs()
        _ <- dummyDomain.create(coupon)
        _ <- dummyDomain.archive(
          coupon,
          txEffectiveAt = effectiveAt.toInstant,
          recordTime = recordTime.toInstant,
        )
        times <- archivedTimes(coupon)
      } yield times shouldBe Seq(recordTime.toMicros -> Some(effectiveAt.toMicros))
    }

    "leave archived_at_let out when it is off" in {
      implicit val store: DbMultiDomainAcsStore[?] = mkStore(
        1,
        AcsArchiveConfig(archiveTableName, AcsArchiveConfig.defaultBaseColumns),
      )
      val coupon = c(2)
      val recordTime = CantonTimestamp.ofEpochSecond(230)
      for {
        _ <- initWithAcs()
        _ <- dummyDomain.create(coupon)
        _ <- dummyDomain.archive(
          coupon,
          txEffectiveAt = CantonTimestamp.ofEpochSecond(200).toInstant,
          recordTime = recordTime.toInstant,
        )
        times <- archivedTimes(coupon)
      } yield times shouldBe Seq(recordTime.toMicros -> None)
    }
  }

  "keepShortLivedRecords" should {

    def inAcs(contract: Contract[?, ?])(implicit store: DbMultiDomainAcsStore[?]) =
      store.lookupContractById(AppRewardCoupon.COMPANION)(contract.contractId).futureValue

    val recordTime = CantonTimestamp.ofEpochSecond(230)
    val effectiveAt = CantonTimestamp.ofEpochSecond(200)

    def createAndArchiveTx(
        coupon: Contract[AppRewardCoupon.ContractId, AppRewardCoupon],
        offset: Long,
    ) =
      mkTx(
        offset,
        Seq(toCreatedEvent(coupon, Seq(dsoParty)), toArchivedEvent(coupon)),
        dummyDomain,
        effectiveAt.toInstant,
        recordTime = recordTime.toInstant,
      )

    "archive a record created and archived in one transaction" in {
      implicit val store: DbMultiDomainAcsStore[?] = mkStore(
        2,
        AcsArchiveConfig(
          archiveTableName,
          AcsArchiveConfig.defaultBaseColumns,
          storeArchivedAtLet = true,
          keepShortLivedRecords = true,
        ),
      )
      val coupon = c(3)
      for {
        _ <- initWithAcs()
        _ <- dummyDomain.ingest(createAndArchiveTx(coupon, _))
        times <- archivedTimes(coupon)
      } yield {
        times shouldBe Seq(recordTime.toMicros -> Some(effectiveAt.toMicros))
        inAcs(coupon) shouldBe None
      }
    }

    "archive a record created and archived in two transactions of one batch" in {
      implicit val store: DbMultiDomainAcsStore[?] = mkStore(
        3,
        AcsArchiveConfig(
          archiveTableName,
          AcsArchiveConfig.defaultBaseColumns,
          storeArchivedAtLet = true,
          keepShortLivedRecords = true,
        ),
      )
      val coupon = c(4)
      def createTx = mkCreateTx(
        nextOffset(),
        Seq(coupon),
        effectiveAt.toInstant,
        Seq(dsoParty),
        dummyDomain,
        "",
      )
      def archiveTx = mkTx(
        nextOffset(),
        Seq(toArchivedEvent(coupon)),
        dummyDomain,
        effectiveAt.toInstant,
        recordTime = recordTime.toInstant,
      )
      for {
        _ <- initWithAcs()
        // one repeated-ingestion warning per transaction in the batch
        _ <- withoutRepeatedIngestionWarning(
          store.testIngestionSink.underlying.ingestUpdateBatch(
            NonEmptyList.of(
              TreeUpdateOrOffsetCheckpoint.Update(TransactionTreeUpdate(createTx), dummyDomain),
              TreeUpdateOrOffsetCheckpoint.Update(TransactionTreeUpdate(archiveTx), dummyDomain),
            )
          ),
          maxCount = 2,
        )
        times <- archivedTimes(coupon)
      } yield {
        times shouldBe Seq(recordTime.toMicros -> Some(effectiveAt.toMicros))
        inAcs(coupon) shouldBe None
      }
    }

    "skip a record created and archived in one transaction when it is off" in {
      implicit val store: DbMultiDomainAcsStore[?] = mkStore(
        4,
        AcsArchiveConfig(archiveTableName, AcsArchiveConfig.defaultBaseColumns),
      )
      val coupon = c(5)
      for {
        _ <- initWithAcs()
        _ <- dummyDomain.ingest(createAndArchiveTx(coupon, _))
        times <- archivedTimes(coupon)
      } yield {
        times shouldBe empty
        inAcs(coupon) shouldBe None
      }
    }
  }

  override lazy val profile: JdbcProfile = storage.api.jdbcProfile

  private case class GenericAcsRowData(contract: Contract[?, ?])
      extends AcsRowData.AcsRowDataFromContract {
    override def contractExpiresAt: Option[Timestamp] = None
    override def indexColumns: Seq[(String, IndexColumnValue[?])] = Seq.empty
  }
  private object GenericAcsRowData {
    implicit val hasIndexColumns: HasIndexColumns[GenericAcsRowData] =
      new HasIndexColumns[GenericAcsRowData] {
        override def indexColumnNames: Seq[String] = Seq.empty
      }
  }

  private def contractFilter = {
    import MultiDomainAcsStore.mkFilter
    MultiDomainAcsStore
      .SimpleContractFilter[GenericAcsRowData, AcsInterfaceViewRowData.NoInterfacesIngested](
        dsoParty,
        templateFilters = Map(
          mkFilter(AppRewardCoupon.COMPANION)(_ => true)(GenericAcsRowData(_))
        ),
        interfaceFilters = Map.empty,
      )
  }

  private def storeDescriptor(id: Int, participantId: ParticipantId) =
    StoreDescriptor(
      version = 1,
      name = "DbAcsStoreIngestionOptionsTest",
      party = dsoParty,
      participant = participantId,
      key = Map("id" -> id.toString),
    )

  override protected def cleanDb(
      storage: DbStorage
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[?] = {
    import storage.api.jdbcProfile.api.*
    for {
      _ <- resetAllAppTables(storage)
      _ <- storage.queryAndUpdate(
        sqlu"""create table if not exists #$archiveTableName(
            like acs_store_template including all,
            foreign key (store_id) references store_descriptors(id),
            archived_at bigint not null,
            archived_at_let bigint
          )""",
        "createArchiveTestTable",
      )
      _ <- storage.queryAndUpdate(sqlu"truncate #$archiveTableName", "truncateArchiveTestTable")
    } yield ()
  }

}
