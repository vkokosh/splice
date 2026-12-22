// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.store.db

/** Configuration for archiving deleted ACS rows into a separate table.
  * @param archiveTableName The name of the archive table to copy deleted rows into.
  * @param baseColumns Comma-separated column names to copy from the ACS table to the archive table.
  * @param storeArchivedAtLet Whether to also store the ledger effective time of the archiving
  *                           transaction, in the column archived_at_let, next to its record time
  *                           in archived_at.
  * @param keepShortLivedRecords Whether records created and archived within one transaction tree or
  *                              one ingestion batch are inserted and moved to the archive, instead
  *                              of being skipped.
  * @param filterRows Optional filter rows that are stored per ACS row in a separate table and moved
  *                   to a filter archive table together with the ACS row. Requires storeArchivedAtLet.
  */
case class AcsArchiveConfig(
    archiveTableName: String,
    baseColumns: String,
    storeArchivedAtLet: Boolean = false,
    keepShortLivedRecords: Boolean = false,
    filterRows: Option[AcsFilterRowsConfig] = None,
) {
  require(filterRows.isEmpty || storeArchivedAtLet, "filter rows need storeArchivedAtLet")
}

object AcsArchiveConfig {

  /** Default base columns matching acs_store_template. */
  val defaultBaseColumns: String =
    "store_id, migration_id, event_number, contract_id, " +
      "template_id_package_id, template_id_qualified_name, package_name, " +
      "create_arguments, created_event_blob, created_at, contract_expires_at"

  def withIndexColumns(
      archiveTableName: String,
      indexColumns: Seq[String],
  ): AcsArchiveConfig =
    AcsArchiveConfig(
      archiveTableName,
      if (indexColumns.isEmpty) defaultBaseColumns
      else defaultBaseColumns + indexColumns.mkString(", ", ", ", ""),
    )
}

/** Configuration for rows that are stored per ACS row in a separate table, keyed by
  * `record_event_number` (the `event_number` of the ACS row), together with `store_id`,
  * `migration_id` and the given columns. When the ACS row is archived, its filter rows are moved
  * to the archive table, which has the same columns plus `archived_at_let`.
  * @param tableName The table holding the filter rows of active ACS rows.
  * @param archiveTableName The table holding the filter rows of archived ACS rows.
  * @param columnNames The columns, in the order of the values given by `AcsRowData.filterRows`.
  */
final case class AcsFilterRowsConfig(
    tableName: String,
    archiveTableName: String,
    columnNames: Seq[String],
)
