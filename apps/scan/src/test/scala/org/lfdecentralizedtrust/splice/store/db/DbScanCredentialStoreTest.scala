// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.store.db

import cats.data.NonEmptyList
import com.daml.metrics.api.noop.NoOpMetricsFactory
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.resource.DbStorage
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.daml.ledger.javaapi.data.Transaction
import org.lfdecentralizedtrust.splice.codegen.java.splice.api.credential.recordv1.Claim
import org.lfdecentralizedtrust.splice.codegen.java.splice.credentials.CredentialRecord
import org.lfdecentralizedtrust.splice.config.IngestionConfig
import org.lfdecentralizedtrust.splice.environment.ledger.api.{
  TransactionTreeUpdate,
  TreeUpdateOrOffsetCheckpoint,
}
import org.lfdecentralizedtrust.splice.environment.{DarResources, RetryProvider}
import org.lfdecentralizedtrust.splice.scan.store.{CredentialFilterHash, ScanCredentialStore}
import org.lfdecentralizedtrust.splice.scan.store.db.DbScanCredentialStore
import org.lfdecentralizedtrust.splice.store.{HardLimit, Limit, StoreTestBase}
import org.lfdecentralizedtrust.splice.store.db.AcsQueries.AcsStoreId
import org.lfdecentralizedtrust.splice.util.{Contract, ResourceTemplateDecoder, TemplateJsonDecoder}
import slick.jdbc.JdbcProfile

import java.util.Optional
import scala.concurrent.Future
import scala.jdk.CollectionConverters.*

class DbScanCredentialStoreTest extends StoreTestBase with SplicePostgresTest with AcsJdbcTypes {

  override lazy val profile: JdbcProfile = storage.api.jdbcProfile

  private val sync1: SynchronizerId = SynchronizerId.tryFromString("domain1::domain")

  private val issuer = userParty(1)
  private val holder = userParty(2)
  private val bob = userParty(3)

  private def ts(epochSecond: Long): CantonTimestamp = CantonTimestamp.ofEpochSecond(epochSecond)

  private def claim(property: String, subject: Option[String] = None, value: String = "v") =
    new Claim(Optional.ofNullable(subject.orNull), property, value)

  private def record(
      i: Int,
      claims: Seq[Claim],
      createdAt: CantonTimestamp,
      validFrom: Option[CantonTimestamp] = None,
      validUntil: Option[CantonTimestamp] = None,
  ): Contract[CredentialRecord.ContractId, CredentialRecord] =
    contract(
      CredentialRecord.TEMPLATE_ID_WITH_PACKAGE_ID,
      new CredentialRecord.ContractId(validContractId(i)),
      new CredentialRecord(
        dsoParty.toProtoPrimitive,
        issuer.toProtoPrimitive,
        holder.toProtoPrimitive,
        claims.asJava,
        Optional.ofNullable(validFrom.map(_.toInstant).orNull),
        Optional.ofNullable(validUntil.map(_.toInstant).orNull),
        createdAt.toInstant,
        createdAt.toInstant.plusSeconds(86400),
      ),
    ).copy(createdAt = createdAt.toInstant)

  private def createTx(
      c: Contract[?, ?],
      effectiveAt: CantonTimestamp,
      recordTime: CantonTimestamp,
  ): Transaction =
    mkTx(
      nextOffset(),
      Seq(toCreatedEvent(c, Seq(dsoParty))),
      sync1,
      effectiveAt.toInstant,
      recordTime = recordTime.toInstant,
    )

  private def archiveTx(
      c: Contract[CredentialRecord.ContractId, CredentialRecord],
      effectiveAt: CantonTimestamp,
      recordTime: CantonTimestamp,
  ): Transaction =
    mkTx(
      nextOffset(),
      Seq(toArchivedEvent(c)),
      sync1,
      effectiveAt.toInstant,
      recordTime = recordTime.toInstant,
    )

  private def update(tx: Transaction) =
    TreeUpdateOrOffsetCheckpoint.Update(TransactionTreeUpdate(tx), sync1)

  private def ingestEach(store: DbScanCredentialStore, txs: Seq[Transaction]): Future[Unit] =
    txs.foldLeft(Future.unit) { (acc, tx) =>
      acc.flatMap(_ =>
        store.multiDomainAcsStore.testIngestionSink
          .ingestUpdateBatch(NonEmptyList.one(update(tx)))
      )
    }

  private def ingestBatch(store: DbScanCredentialStore, txs: Seq[Transaction]): Future[Unit] =
    NonEmptyList.fromList(txs.toList).fold(Future.unit) { batch =>
      // one repeated-ingestion warning per transaction in the batch
      withoutRepeatedIngestionWarning(
        store.multiDomainAcsStore.testIngestionSink.underlying.ingestUpdateBatch(batch.map(update)),
        maxCount = txs.size,
      )
    }

  private def query[A](
      store: DbScanCredentialStore,
      name: String,
  )(
      q: Int => slick.dbio.DBIOAction[
        Seq[A],
        slick.dbio.NoStream,
        slick.dbio.Effect.Read,
      ]
  ): Future[Seq[A]] =
    storage
      .query(q(AcsStoreId.unwrap(store.multiDomainAcsStore.acsStoreId)), name)
      .failOnShutdown

  private case class Contents(
      active: Seq[String],
      archived: Seq[String],
      filter: Seq[String],
      filterArchived: Seq[String],
  )

  private type FilterRow =
    (Long, Option[Long], Option[Long], Option[String], Option[String], Option[String], String)

  private def activeFilterRows(
      store: DbScanCredentialStore,
      c: Contract[?, ?],
  ): Future[Seq[FilterRow]] = {
    import storage.api.jdbcProfile.api.*
    query(store, "test.activeFilterRows") { storeId =>
      sql"""select f.created_at_let, f.valid_from, f.valid_until, f.property_hash::text,
                   f.property_issuer_hash::text, f.property_issuer_holder_hash::text,
                   f.property_issuer_holder_subject_hash::text
            from scan_credential_filter f
              join scan_credential_store_active a on a.event_number = f.record_event_number
            where a.store_id = #$storeId and a.contract_id = ${c.contractId.contractId}"""
        .as[FilterRow]
    }
  }

  private def uuidText(u: java.util.UUID): String = u.toString

  /** The contents of the four tables, with event numbers replaced by contract ids and without store ids. */
  private def normalizedContents(store: DbScanCredentialStore): Future[Contents] = {
    import storage.api.jdbcProfile.api.*
    def rows(name: String)(sqlText: Int => String) =
      query(store, s"test.normalized.$name") { storeId =>
        sql"#${sqlText(storeId)}".as[String]
      }.map(_.sorted)
    val recordColumns =
      "a.contract_id, a.template_id_qualified_name, a.create_arguments::text, a.created_at, " +
        "coalesce(a.valid_from::text, '-'), coalesce(a.valid_until::text, '-')"
    val filterColumns =
      "a.contract_id, f.created_at_let, coalesce(f.valid_from::text, '-'), " +
        "coalesce(f.valid_until::text, '-'), coalesce(f.property_hash::text, '-'), " +
        "coalesce(f.property_issuer_hash::text, '-'), " +
        "coalesce(f.property_issuer_holder_hash::text, '-'), " +
        "f.property_issuer_holder_subject_hash::text"
    for {
      active <- rows("active")(id =>
        s"select concat_ws('|', $recordColumns) from scan_credential_store_active a where a.store_id = $id"
      )
      archived <- rows("archived")(id =>
        s"select concat_ws('|', $recordColumns, a.archived_at, a.archived_at_let) from scan_credential_store_archived a where a.store_id = $id"
      )
      filter <- rows("filter")(id =>
        s"""select concat_ws('|', $filterColumns) from scan_credential_filter f
           join scan_credential_store_active a on a.event_number = f.record_event_number
           where f.store_id = $id"""
      )
      filterArchived <- rows("filterArchived")(id =>
        s"""select concat_ws('|', $filterColumns, f.archived_at_let) from scan_credential_filter_archived f
           join scan_credential_store_archived a on a.event_number = f.record_event_number
           where f.store_id = $id"""
      )
    } yield Contents(active, archived, filter, filterArchived)
  }

  "DbScanCredentialStore" should {

    "store an active record with its filter rows" in {
      val store = mkStore("a")
      val created = ts(100)
      // the second claim of "name" has no subject, so its subject is the holder
      val r1 = record(
        1,
        Seq(
          claim("name", Some(bob.toProtoPrimitive)),
          claim("name"),
          claim("age"),
        ),
        created,
        validFrom = Some(ts(50)),
        validUntil = Some(ts(500)),
      )
      // the first claim of "name" has no subject, the second one does
      val r2 = record(2, Seq(claim("name"), claim("name", Some(bob.toProtoPrimitive))), ts(110))
      val i = issuer.toProtoPrimitive
      val h = holder.toProtoPrimitive
      val b = bob.toProtoPrimitive
      def first(p: String): (Option[String], Option[String], Option[String]) = (
        Some(uuidText(CredentialFilterHash.property(p))),
        Some(uuidText(CredentialFilterHash.propertyIssuer(p, i))),
        Some(uuidText(CredentialFilterHash.propertyIssuerHolder(p, i, h))),
      )
      val none = (None, None, None)
      def row(
          let: CantonTimestamp,
          validFrom: Option[CantonTimestamp],
          validUntil: Option[CantonTimestamp],
          hashes: (Option[String], Option[String], Option[String]),
          p: String,
          subject: String,
      ): FilterRow =
        (
          let.toMicros,
          validFrom.map(_.toMicros),
          validUntil.map(_.toMicros),
          hashes._1,
          hashes._2,
          hashes._3,
          uuidText(CredentialFilterHash.propertyIssuerHolderSubject(p, i, h, subject)),
        )
      for {
        _ <- initWithAcs()(store.multiDomainAcsStore)
        _ <- ingestEach(store, Seq(createTx(r1, created, created), createTx(r2, ts(110), ts(110))))
        active <- query(store, "test.active") { storeId =>
          import storage.api.jdbcProfile.api.*
          sql"""select contract_id, valid_from, valid_until from scan_credential_store_active
                where store_id = #$storeId order by contract_id"""
            .as[(String, Option[Long], Option[Long])]
        }
        rows1 <- activeFilterRows(store, r1)
        rows2 <- activeFilterRows(store, r2)
      } yield {
        active shouldBe Seq(
          (r1.contractId.contractId, Some(ts(50).toMicros), Some(ts(500).toMicros)),
          (r2.contractId.contractId, None, None),
        )
        rows1 should have size 3
        rows1.toSet shouldBe Set(
          row(created, Some(ts(50)), Some(ts(500)), first("name"), "name", b),
          row(created, Some(ts(50)), Some(ts(500)), none, "name", h),
          row(created, Some(ts(50)), Some(ts(500)), first("age"), "age", h),
        )
        rows2.toSet shouldBe Set(
          row(ts(110), None, None, first("name"), "name", h),
          row(ts(110), None, None, none, "name", b),
        )
      }
    }

    "move an archived record and its filter rows to the archive tables" in {
      val store = mkStore("a")
      val created = ts(100)
      val archivedLet = ts(200)
      val r = record(1, Seq(claim("name"), claim("age")), created)
      for {
        _ <- initWithAcs()(store.multiDomainAcsStore)
        _ <- ingestEach(
          store,
          Seq(createTx(r, created, created), archiveTx(r, archivedLet, ts(230))),
        )
        contents <- normalizedContents(store)
        archivedRows <- query(store, "test.archived") { storeId =>
          import storage.api.jdbcProfile.api.*
          sql"""select a.contract_id, a.archived_at, a.archived_at_let, a.valid_from
                from scan_credential_store_archived a where a.store_id = #$storeId"""
            .as[(String, Long, Long, Option[Long])]
        }
        filterArchivedLets <- query(store, "test.filterArchived") { storeId =>
          import storage.api.jdbcProfile.api.*
          sql"""select f.archived_at_let, f.created_at_let from scan_credential_filter_archived f
                where f.store_id = #$storeId""".as[(Long, Long)]
        }
      } yield {
        val Contents(active, archived, filter, filterArchived) = contents
        active shouldBe empty
        filter shouldBe empty
        archived should have size 1
        filterArchived should have size 2
        archivedRows shouldBe Seq(
          (r.contractId.contractId, ts(230).toMicros, archivedLet.toMicros, None)
        )
        filterArchivedLets shouldBe Seq.fill(2)((archivedLet.toMicros, created.toMicros))
      }
    }

    "have the same contents regardless of the batching of the ingestion" in {
      val storeA = mkStore("a")
      val storeB = mkStore("b")
      def cl(n: Int) = Seq(claim("name"), claim(s"p$n", Some(bob.toProtoPrimitive)))
      val r1 = record(1, cl(1), ts(100))
      val r2 = record(2, cl(2), ts(110))
      val r3 = record(3, cl(3), ts(120), validUntil = Some(ts(900)))
      // created and archived in the same transaction
      val r4 = record(4, cl(4), ts(135))
      val r5 = record(5, cl(5), ts(150))
      for {
        _ <- initWithAcs()(storeA.multiDomainAcsStore)
        _ <- initWithAcs()(storeB.multiDomainAcsStore)
        txs = Seq(
          createTx(r1, ts(100), ts(101)),
          createTx(r2, ts(110), ts(111)),
          createTx(r3, ts(120), ts(121)),
          archiveTx(r1, ts(125), ts(126)),
          mkTx(
            nextOffset(),
            Seq(toCreatedEvent(r4, Seq(dsoParty)), toArchivedEvent(r4)),
            sync1,
            ts(135).toInstant,
            recordTime = ts(136).toInstant,
          ),
          createTx(r5, ts(150), ts(151)),
          archiveTx(r2, ts(155), ts(156)),
        )
        _ <- ingestEach(storeA, txs)
        _ <- ingestBatch(storeB, txs.take(4))
        _ <- ingestBatch(storeB, txs.drop(4))
        contentsA <- normalizedContents(storeA)
        contentsB <- normalizedContents(storeB)
      } yield {
        val Contents(active, archived, filter, filterArchived) = contentsA
        // r3, r5 are active, r1, r2, r4 archived, with two claims each
        active should have size 2
        archived should have size 3
        filter should have size 4
        filterArchived should have size 6
        contentsB shouldBe contentsA
      }
    }

    "prune the archived records older than the cutoff with their filter rows" in {
      val store = mkStore("a")
      def cl(n: Int) = Seq(claim("name"), claim(s"p$n"))
      val old1 = record(1, cl(1), ts(100))
      val old2 = record(2, cl(2), ts(100))
      val newer = record(3, cl(3), ts(100))
      val atCutoff = record(4, cl(4), ts(100))
      val active = record(5, cl(5), ts(100))
      def ids(rows: Seq[String]) = rows.map(_.takeWhile(_ != '|')).toSet
      for {
        _ <- initWithAcs()(store.multiDomainAcsStore)
        _ <- ingestEach(
          store,
          Seq(
            createTx(old1, ts(100), ts(101)),
            createTx(old2, ts(100), ts(101)),
            createTx(newer, ts(100), ts(101)),
            createTx(atCutoff, ts(100), ts(101)),
            createTx(active, ts(100), ts(101)),
            archiveTx(old1, ts(200), ts(201)),
            archiveTx(old2, ts(210), ts(211)),
            archiveTx(newer, ts(400), ts(401)),
            archiveTx(atCutoff, ts(300), ts(301)),
          ),
        )
        before <- normalizedContents(store)
        _ <- store.pruneArchivedBefore(ts(300), batchSize = 1)
        after <- normalizedContents(store)
      } yield {
        before.active should have size 1
        before.archived should have size 4
        before.filter should have size 2
        before.filterArchived should have size 8
        after.active shouldBe before.active
        after.filter shouldBe before.filter
        // archived_at_let < cutoff is deleted: old1 and old2 go, atCutoff and newer stay
        val kept = Set(atCutoff, newer).map(_.contractId.contractId)
        after.archived should have size 2
        ids(after.archived) shouldBe kept
        after.filterArchived should have size 4
        ids(after.filterArchived) shouldBe kept
      }
    }

    "record the store start time with the first transaction" in {
      val store = mkStore("a")
      val r = record(1, Seq(claim("name")), ts(100))
      for {
        _ <- initWithAcs()(store.multiDomainAcsStore)
        before <- store.lookupStoreStartTime()
        _ <- ingestEach(store, Seq(createTx(r, ts(100), ts(101))))
        afterFirst <- store.lookupStoreStartTime()
        _ <- ingestEach(store, Seq(archiveTx(r, ts(200), ts(201))))
        afterSecond <- store.lookupStoreStartTime()
      } yield {
        before shouldBe None
        afterFirst shouldBe Some(ts(101))
        afterSecond shouldBe Some(ts(101))
        store.lastIngestedRecordTime shouldBe Some(ts(201))
      }
    }
  }

  private def mkStore(name: String): DbScanCredentialStore = {
    val participantId = mkParticipantId(s"DbScanCredentialStoreTest-$name")
    val packageSignatures =
      ResourceTemplateDecoder.loadPackageSignaturesFromResources(DarResources.amulet.all)
    implicit val templateJsonDecoder: TemplateJsonDecoder =
      new ResourceTemplateDecoder(packageSignatures, loggerFactory)

    DbScanCredentialStore
      .create(
        key = ScanCredentialStore.Key(dsoParty, sync1),
        storage,
        loggerFactory,
        RetryProvider(loggerFactory, timeouts, FutureSupervisor.Noop, NoOpMetricsFactory),
        0L,
        participantId,
        IngestionConfig(),
        defaultLimit = HardLimit.tryCreate(Limit.DefaultMaxPageSize),
      )
      .futureValue
  }

  override protected def cleanDb(
      storage: DbStorage
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[?] =
    resetAllAppTables(storage)

}
