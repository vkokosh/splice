// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.store.db

import cats.data.NonEmptyList
import com.daml.ledger.javaapi.data.{OffsetCheckpoint, SynchronizerTime}
import com.daml.metrics.api.noop.NoOpMetricsFactory
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.resource.DbStorage
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.MonadUtil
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

  private val filterTableName = "acs_filter_rows_test"
  private val filterArchiveTableName = "acs_filter_rows_archived_test"
  private val filterRowsConfig =
    AcsFilterRowsConfig(filterTableName, filterArchiveTableName, Seq("label", "created_at_let"))

  private def mkStore(
      id: Int,
      archiveConfig: AcsArchiveConfig,
      filter: MultiDomainAcsStore.ContractFilter[? <: AcsRowData, ? <: AcsInterfaceViewRowData] =
        contractFilter,
      persistStoreStartTime: Boolean = false,
  ): DbMultiDomainAcsStore[?] = {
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
        filter,
        testTxLogConfig,
        0L,
        dummyDomain,
        RetryProvider(loggerFactory, timeouts, FutureSupervisor.Noop, NoOpMetricsFactory),
        IngestionConfig(),
        defaultLimit = HardLimit.tryCreate(Limit.DefaultMaxPageSize),
        acsArchiveConfigOpt = Some(archiveConfig),
        persistStoreStartTime = persistStoreStartTime,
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

  "filterRows" should {

    val effectiveAt = CantonTimestamp.ofEpochSecond(200)
    val recordTime = CantonTimestamp.ofEpochSecond(230)

    def filterRowsStore(id: Int, keepShortLivedRecords: Boolean = false) =
      mkStore(
        id,
        AcsArchiveConfig(
          archiveTableName,
          AcsArchiveConfig.defaultBaseColumns,
          storeArchivedAtLet = true,
          keepShortLivedRecords = keepShortLivedRecords,
          filterRows = Some(filterRowsConfig),
        ),
        filterRowsContractFilter,
      )

    // (label, created_at_let, record event number), ordered by label
    def activeFilterRows(contract: Contract[?, ?]): Future[Seq[(String, Long, Long)]] = {
      import storage.api.jdbcProfile.api.*
      storage
        .query(
          sql"""select f.label, f.created_at_let, f.record_event_number
                from #$filterTableName f join acs_store_template a on a.event_number = f.record_event_number
                where a.contract_id = ${contract.contractId.contractId} order by f.label"""
            .as[(String, Long, Long)],
          "test.activeFilterRows",
        )
        .failOnShutdown
    }

    // (label, created_at_let, record event number, archived_at_let), ordered by label
    def archivedFilterRows(
        contract: Contract[?, ?]
    ): Future[Seq[(String, Long, Long, Long)]] = {
      import storage.api.jdbcProfile.api.*
      storage
        .query(
          sql"""select f.label, f.created_at_let, f.record_event_number, f.archived_at_let
                from #$filterArchiveTableName f join #$archiveTableName a on a.event_number = f.record_event_number
                where a.contract_id = ${contract.contractId.contractId} order by f.label"""
            .as[(String, Long, Long, Long)],
          "test.archivedFilterRows",
        )
        .failOnShutdown
    }

    def archiveEventNumber(contract: Contract[?, ?]): Future[Seq[Long]] = {
      import storage.api.jdbcProfile.api.*
      storage
        .query(
          sql"""select event_number from #$archiveTableName
                where contract_id = ${contract.contractId.contractId}""".as[Long],
          "test.archiveEventNumber",
        )
        .failOnShutdown
    }

    def expectedLabels(coupon: Contract[AppRewardCoupon.ContractId, AppRewardCoupon]) =
      Seq("provider", s"round-${coupon.payload.round.number}")

    def createdAtLet(contract: Contract[?, ?]): Long =
      Timestamp.assertFromInstant(contract.createdAt).micros

    "move the filter rows to the archive together with their record" in {
      implicit val store: DbMultiDomainAcsStore[?] = filterRowsStore(5)
      val coupon = c(6)
      for {
        _ <- initWithAcs()
        _ <- dummyDomain.create(coupon)
        active <- activeFilterRows(coupon)
        _ <- dummyDomain.archive(
          coupon,
          txEffectiveAt = effectiveAt.toInstant,
          recordTime = recordTime.toInstant,
        )
        activeAfter <- activeFilterRows(coupon)
        archived <- archivedFilterRows(coupon)
        recordEventNumbers <- archiveEventNumber(coupon)
      } yield {
        active.map(_._1) shouldBe expectedLabels(coupon).sorted
        active.map(_._2).distinct shouldBe Seq(createdAtLet(coupon))
        active.map(_._3).distinct should have size 1
        activeAfter shouldBe empty
        archived.map(_._1) shouldBe expectedLabels(coupon).sorted
        archived.map(_._2).distinct shouldBe Seq(createdAtLet(coupon))
        archived.map(_._3).distinct shouldBe recordEventNumbers
        archived.map(_._4).distinct shouldBe Seq(effectiveAt.toMicros)
        // the filter rows keep the event number of the active record
        archived.map(_._3).distinct shouldBe active.map(_._3).distinct
      }
    }

    "store the filter rows once when a contract that is already in the ACS is assigned" in {
      implicit val store: DbMultiDomainAcsStore[?] = filterRowsStore(6)
      val coupon = c(7)
      for {
        _ <- initWithAcs(Seq(StoreTestBase.AcsImportEntry(coupon, dummyDomain, 0)))
        before <- activeFilterRows(coupon)
        _ <- dummyDomain.assign(coupon -> dummyDomain, "assign-1", 1)
        after <- activeFilterRows(coupon)
      } yield {
        before.map(_._1) shouldBe expectedLabels(coupon).sorted
        after shouldBe before
      }
    }

    "keep the filter rows of a short-lived record in the archive only" in {
      implicit val store: DbMultiDomainAcsStore[?] =
        filterRowsStore(7, keepShortLivedRecords = true)
      val coupon = c(8)
      for {
        _ <- initWithAcs()
        _ <- dummyDomain.ingest(
          mkTx(
            _,
            Seq(toCreatedEvent(coupon, Seq(dsoParty)), toArchivedEvent(coupon)),
            dummyDomain,
            effectiveAt.toInstant,
            recordTime = recordTime.toInstant,
          )
        )
        active <- activeFilterRows(coupon)
        archived <- archivedFilterRows(coupon)
      } yield {
        active shouldBe empty
        archived.map(_._1) shouldBe expectedLabels(coupon).sorted
        archived.map(_._4).distinct shouldBe Seq(effectiveAt.toMicros)
      }
    }

    "delete the archived filter rows with their archived record" in {
      implicit val store: DbMultiDomainAcsStore[?] = filterRowsStore(8)
      val coupon = c(9)
      for {
        _ <- initWithAcs()
        _ <- dummyDomain.create(coupon)
        _ <- dummyDomain.archive(
          coupon,
          txEffectiveAt = effectiveAt.toInstant,
          recordTime = recordTime.toInstant,
        )
        before <- archivedFilterRows(coupon)
        _ <- {
          import storage.api.jdbcProfile.api.*
          storage
            .update(
              sqlu"delete from #$archiveTableName where contract_id = ${coupon.contractId.contractId}",
              "test.deleteArchived",
            )
            .failOnShutdown
        }
        after <- archivedFilterRows(coupon)
      } yield {
        before should have size 2
        after shouldBe empty
      }
    }
  }

  "DbAcsArchivePruner" should {

    def pruneStore(id: Int, filterRows: Boolean) = {
      val config = AcsArchiveConfig(
        archiveTableName,
        AcsArchiveConfig.defaultBaseColumns,
        storeArchivedAtLet = true,
        filterRows = if (filterRows) Some(filterRowsConfig) else None,
      )
      val store =
        if (filterRows) mkStore(id, config, filterRowsContractFilter) else mkStore(id, config)
      new DbAcsArchivePruner(store, config)
    }

    def lets(i: Int): CantonTimestamp = CantonTimestamp.ofEpochSecond(1000L + 100L * i)

    // archives the contracts c(first), ..., c(first + 4) with effective times lets(1), ..., lets(5)
    def archiveFive(first: Int)(implicit store: DbMultiDomainAcsStore[?]) =
      for {
        _ <- initWithAcs()
        _ <- MonadUtil.sequentialTraverse(1 to 5) { i =>
          for {
            _ <- dummyDomain.create(c(first + i - 1))
            _ <- dummyDomain.archive(
              c(first + i - 1),
              txEffectiveAt = lets(i).toInstant,
              recordTime = lets(i).plusSeconds(10).toInstant,
            )
          } yield ()
        }
      } yield ()

    def remainingLets(store: DbMultiDomainAcsStore[?]): Future[Seq[Long]] = {
      import storage.api.jdbcProfile.api.*
      storage
        .query(
          sql"""select archived_at_let from #$archiveTableName
                where store_id = ${store.acsStoreId} order by archived_at_let""".as[Long],
          "test.remainingLets",
        )
        .failOnShutdown
    }

    def archivedFilterRowCount(store: DbMultiDomainAcsStore[?]): Future[Seq[Long]] = {
      import storage.api.jdbcProfile.api.*
      storage
        .query(
          sql"""select archived_at_let from #$filterArchiveTableName
                where store_id = ${store.acsStoreId} order by archived_at_let""".as[Long],
          "test.archivedFilterRowLets",
        )
        .failOnShutdown
    }

    "prune the archive before the cutoff in batches" in {
      val pruner = pruneStore(9, filterRows = false)
      implicit val store: DbMultiDomainAcsStore[?] = pruner.acsStore
      for {
        _ <- archiveFive(10)
        deleted <- pruner.pruneArchivedBefore(lets(4), batchSize = 2)
        remaining <- remainingLets(store)
      } yield {
        remaining shouldBe Seq(lets(4).toMicros, lets(5).toMicros)
      }
    }

    "delete the archived filter rows of the pruned records only" in {
      val pruner = pruneStore(10, filterRows = true)
      implicit val store: DbMultiDomainAcsStore[?] = pruner.acsStore
      for {
        _ <- archiveFive(20)
        before <- archivedFilterRowCount(store)
        deleted <- pruner.pruneArchivedBefore(lets(4), batchSize = 2)
        after <- archivedFilterRowCount(store)
      } yield {
        deleted should (be > 0L and be <= 3L)
        before should have size 10
        // two filter rows per record
        after shouldBe Seq(lets(4), lets(4), lets(5), lets(5)).map(_.toMicros)
      }
    }

    "delete nothing when no record qualifies" in {
      val pruner = pruneStore(11, filterRows = false)
      implicit val store: DbMultiDomainAcsStore[?] = pruner.acsStore
      for {
        _ <- archiveFive(30)
        deleted <- pruner.pruneArchivedBefore(lets(1), batchSize = 2)
        remaining <- remainingLets(store)
      } yield {
        deleted shouldBe 0L
        remaining should have size 5
      }
    }
  }

  "persistStoreStartTime" should {

    def mkStartTimeStore(id: Int, persist: Boolean) =
      mkStore(
        id,
        AcsArchiveConfig(archiveTableName, AcsArchiveConfig.defaultBaseColumns),
        persistStoreStartTime = persist,
      )

    def startTimeRows(store: DbMultiDomainAcsStore[?]): Future[Seq[Long]] = {
      import storage.api.jdbcProfile.api.*
      storage
        .query(
          sql"select record_time from acs_store_start_time where store_id = ${store.acsStoreId}"
            .as[Long],
          "test.startTimeRows",
        )
        .failOnShutdown
    }

    def createTx(i: Int, offset: Long, recordTime: CantonTimestamp) =
      mkCreateTx(
        offset,
        Seq(c(i)),
        recordTime.toInstant,
        Seq(dsoParty),
        dummyDomain,
        "",
        recordTime = recordTime.toInstant,
      )

    def ingestTx(store: DbMultiDomainAcsStore[?], i: Int, recordTime: CantonTimestamp) =
      dummyDomain.ingest(offset => createTx(i, offset, recordTime))(store)

    "be empty before any update after the ACS" in {
      implicit val store: DbMultiDomainAcsStore[?] = mkStartTimeStore(12, persist = true)
      for {
        _ <- initWithAcs()
        startTime <- store.lookupStoreStartTime()
      } yield startTime shouldBe None
    }

    "record the record time of the first transaction after the ACS" in {
      implicit val store: DbMultiDomainAcsStore[?] = mkStartTimeStore(13, persist = true)
      val r1 = CantonTimestamp.ofEpochSecond(300)
      val r2 = CantonTimestamp.ofEpochSecond(400)
      for {
        _ <- initWithAcs()
        _ <- ingestTx(store, 40, r1)
        afterFirst <- store.lookupStoreStartTime()
        _ <- ingestTx(store, 41, r2)
        afterSecond <- store.lookupStoreStartTime()
      } yield {
        afterFirst shouldBe Some(r1)
        afterSecond shouldBe Some(r1)
      }
    }

    "record the time of the first offset checkpoint when it comes first" in {
      implicit val store: DbMultiDomainAcsStore[?] = mkStartTimeStore(14, persist = true)
      val checkpointTime = CantonTimestamp.ofEpochSecond(500)
      for {
        _ <- initWithAcs()
        _ <- store.testIngestionSink.ingestUpdateBatch(
          NonEmptyList.of(
            TreeUpdateOrOffsetCheckpoint.Checkpoint(
              new OffsetCheckpoint(
                nextOffset(),
                java.util.List.of(
                  new SynchronizerTime(
                    dummyDomain.toProtoPrimitive,
                    checkpointTime.toInstant,
                  )
                ),
              )
            )
          )
        )
        startTime <- store.lookupStoreStartTime()
      } yield startTime shouldBe Some(checkpointTime)
    }

    "keep the original time after a restart" in {
      val first = mkStartTimeStore(15, persist = true)
      val r1 = CantonTimestamp.ofEpochSecond(600)
      val r2 = CantonTimestamp.ofEpochSecond(700)
      for {
        _ <- initWithAcs()(first)
        _ <- ingestTx(first, 50, r1)
        // a new store object on the same descriptor, as after a restart: it resumes after the ACS
        restarted = mkStartTimeStore(15, persist = true)
        _ <- restarted.testIngestionSink.initialize()
        _ <- ingestTx(restarted, 51, r2)
        startTime <- restarted.lookupStoreStartTime()
      } yield startTime shouldBe Some(r1)
    }

    "write nothing when it is off" in {
      implicit val store: DbMultiDomainAcsStore[?] = mkStartTimeStore(16, persist = false)
      for {
        _ <- initWithAcs()
        _ <- ingestTx(store, 60, CantonTimestamp.ofEpochSecond(800))
        startTime <- store.lookupStoreStartTime()
        rows <- startTimeRows(store)
      } yield {
        startTime shouldBe None
        rows shouldBe empty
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

  private case class FilterRowsAcsRowData(contract: Contract[?, ?])
      extends AcsRowData.AcsRowDataFromContract {
    override def contractExpiresAt: Option[Timestamp] = None
    override def indexColumns: Seq[(String, IndexColumnValue[?])] = Seq.empty
    override def filterRows: Seq[Seq[(String, IndexColumnValue[?])]] = {
      val createdAtLet: Long = Timestamp.assertFromInstant(createdAt).micros
      val labels = contract.payload match {
        case coupon: AppRewardCoupon => Seq("provider", s"round-${coupon.round.number}")
        case _ => Seq.empty
      }
      labels.map(label =>
        Seq[(String, IndexColumnValue[?])](
          "label" -> label,
          "created_at_let" -> createdAtLet,
        )
      )
    }
  }
  private object FilterRowsAcsRowData {
    implicit val hasIndexColumns: HasIndexColumns[FilterRowsAcsRowData] =
      new HasIndexColumns[FilterRowsAcsRowData] {
        override def indexColumnNames: Seq[String] = Seq.empty
      }
  }

  private def filterRowsContractFilter = {
    import MultiDomainAcsStore.mkFilter
    MultiDomainAcsStore
      .SimpleContractFilter[FilterRowsAcsRowData, AcsInterfaceViewRowData.NoInterfacesIngested](
        dsoParty,
        templateFilters = Map(
          mkFilter(AppRewardCoupon.COMPANION)(_ => true)(FilterRowsAcsRowData(_))
        ),
        interfaceFilters = Map.empty,
      )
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
      _ <- storage.queryAndUpdate(
        sqlu"truncate #$archiveTableName cascade",
        "truncateArchiveTestTable",
      )
      _ <- storage.queryAndUpdate(
        sqlu"""create table if not exists #$filterTableName(
            store_id int not null references store_descriptors(id),
            migration_id bigint not null,
            record_event_number bigint not null references acs_store_template(event_number) on delete cascade,
            label text not null,
            created_at_let bigint not null,
            primary key (record_event_number, label)
          )""",
        "createFilterTestTable",
      )
      _ <- storage.queryAndUpdate(
        sqlu"""create table if not exists #$filterArchiveTableName(
            like #$filterTableName including all excluding indexes,
            foreign key (store_id) references store_descriptors(id),
            foreign key (record_event_number) references #$archiveTableName(event_number) on delete cascade,
            primary key (record_event_number, label),
            archived_at_let bigint not null
          )""",
        "createFilterArchiveTestTable",
      )
      _ <- storage.queryAndUpdate(
        sqlu"truncate #$filterTableName, #$filterArchiveTableName",
        "truncateFilterTestTables",
      )
    } yield ()
  }

}
