// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.scan.store.db

import com.digitalasset.daml.lf.data.Time.Timestamp
import org.lfdecentralizedtrust.splice.codegen.java.splice.credentials.CredentialRecord
import org.lfdecentralizedtrust.splice.scan.store.CredentialFilterHash
import org.lfdecentralizedtrust.splice.store.db.{
  AcsFilterRowsConfig,
  AcsRowData,
  AcsTables,
  IndexColumnValue,
}
import org.lfdecentralizedtrust.splice.util.Contract

import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*

object ScanCredentialTables extends AcsTables {

  val acsTableName = "scan_credential_store_active"
  val archiveTableName = "scan_credential_store_archived"
  val filterTableName = "scan_credential_filter"
  val filterArchiveTableName = "scan_credential_filter_archived"

  /** The columns of a filter row, in the order of `ScanCredentialStoreRowData.filterRows`. */
  val filterColumnNames: Seq[String] = Seq(
    "created_at_let",
    "valid_from",
    "valid_until",
    "property_hash",
    "property_issuer_hash",
    "property_issuer_holder_hash",
    "property_issuer_holder_subject_hash",
  )

  val filterRowsConfig: AcsFilterRowsConfig =
    AcsFilterRowsConfig(filterTableName, filterArchiveTableName, filterColumnNames)

  case class ScanCredentialStoreRowData(
      contract: Contract[CredentialRecord.ContractId, CredentialRecord]
  ) extends AcsRowData.AcsRowDataFromContract {

    override def contractExpiresAt: Option[Timestamp] = None

    private val credential = contract.payload
    private val validFrom: Option[Long] =
      credential.validFrom.toScala.map(Timestamp.assertFromInstant(_).micros)
    private val validUntil: Option[Long] =
      credential.validUntil.toScala.map(Timestamp.assertFromInstant(_).micros)

    override def indexColumns: Seq[(String, IndexColumnValue[?])] = Seq(
      "valid_from" -> validFrom,
      "valid_until" -> validUntil,
    )

    /** One row per claim. The first three hashes are set only on the first claim of each property,
      * so that a record appears at most once per key in the indexes on these hashes.
      */
    override def filterRows: Seq[Seq[(String, IndexColumnValue[?])]] = {
      val createdAtLet = Timestamp.assertFromInstant(contract.createdAt).micros
      val (rows, _) = credential.claims.asScala.foldLeft(
        (Vector.empty[Seq[(String, IndexColumnValue[?])]], Set.empty[String])
      ) { case ((acc, seenProperties), claim) =>
        val first = !seenProperties.contains(claim.property)
        val subject = claim.subject.toScala.getOrElse(credential.holder)
        val row = Seq[(String, IndexColumnValue[?])](
          "created_at_let" -> createdAtLet,
          "valid_from" -> validFrom,
          "valid_until" -> validUntil,
          "property_hash" ->
            Option.when(first)(CredentialFilterHash.property(claim.property)),
          "property_issuer_hash" ->
            Option.when(first)(CredentialFilterHash.propertyIssuer(claim.property, credential.issuer)),
          "property_issuer_holder_hash" ->
            Option.when(first)(
              CredentialFilterHash
                .propertyIssuerHolder(claim.property, credential.issuer, credential.holder)
            ),
          "property_issuer_holder_subject_hash" ->
            CredentialFilterHash.propertyIssuerHolderSubject(
              claim.property,
              credential.issuer,
              credential.holder,
              subject,
            ),
        )
        (acc :+ row, seenProperties + claim.property)
      }
      rows
    }
  }

  object ScanCredentialStoreRowData {
    implicit val hasIndexColumns: AcsRowData.HasIndexColumns[ScanCredentialStoreRowData] =
      new AcsRowData.HasIndexColumns[ScanCredentialStoreRowData] {
        override val indexColumnNames: Seq[String] = Seq("valid_from", "valid_until")
      }
  }
}
