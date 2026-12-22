-- Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- Store for the CredentialRecord contracts of the credential registry: active and archived records,
-- and one filter row per claim, with hashes of the filter fields, to serve filtered lists.

-- active credential records
create table scan_credential_store_active
(
    like acs_store_template including all excluding indexes,

    -- reestablish foreign key constraint as that one is not copied by the LIKE statement above
    foreign key (store_id) references store_descriptors (id),

    -- reestablish primary key as that one is not copied by the LIKE statement above
    primary key (event_number),

    -- index columns
    ----------------

    -- for effectiveOnly in a list without filters
    valid_from  bigint,
    valid_until bigint
);

-- archived records; event_number is copied from the active row
create table scan_credential_store_archived
(
    like scan_credential_store_active including all,

    -- reestablish foreign key constraint as that one is not copied by the LIKE statement above
    foreign key (store_id) references store_descriptors (id),

    archived_at     bigint not null, -- record time of the archive
    archived_at_let bigint not null  -- LET of the archive
);

-- one row per claim of an active record
create table scan_credential_filter
(
    store_id            int    not null references store_descriptors (id),
    migration_id        bigint not null,
    record_event_number bigint not null
        references scan_credential_store_active (event_number) on delete cascade,
    created_at_let      bigint not null, -- LET of the record's create
    valid_from          bigint,
    valid_until         bigint,
    -- set only on the first row of each property in a record
    property_hash                       uuid, -- hash of (property)
    property_issuer_hash                uuid, -- hash of (property, issuer)
    property_issuer_holder_hash         uuid, -- hash of (property, issuer, holder)
    -- set on every row
    property_issuer_holder_subject_hash uuid not null,
    primary key (record_event_number, property_issuer_holder_subject_hash)
);

-- filter rows of archived records, moved here with the record
create table scan_credential_filter_archived
(
    like scan_credential_filter including all excluding indexes,
    foreign key (store_id) references store_descriptors (id),
    foreign key (record_event_number)
        references scan_credential_store_archived (event_number) on delete cascade,
    primary key (record_event_number, property_issuer_holder_subject_hash),
    archived_at_let bigint not null -- LET of the record's archive
);

-- filtered lists, active records, newest first
create index scan_credential_filter_property_hash_idx
    on scan_credential_filter (store_id, migration_id, property_hash, created_at_let desc)
    where property_hash is not null;
create index scan_credential_filter_property_issuer_hash_idx
    on scan_credential_filter (store_id, migration_id, property_issuer_hash, created_at_let desc)
    where property_issuer_hash is not null;
create index scan_credential_filter_property_issuer_holder_hash_idx
    on scan_credential_filter (store_id, migration_id, property_issuer_holder_hash, created_at_let desc)
    where property_issuer_holder_hash is not null;
create index scan_credential_filter_property_issuer_holder_subject_hash_idx
    on scan_credential_filter (store_id, migration_id, property_issuer_holder_subject_hash, created_at_let desc);

-- filtered lists, records archived after asOf;
-- each index is named after the last field of its hash
create index scan_credential_filter_archived_property_idx
    on scan_credential_filter_archived (store_id, migration_id, property_hash, archived_at_let)
    where property_hash is not null;
create index scan_credential_filter_archived_issuer_idx
    on scan_credential_filter_archived (store_id, migration_id, property_issuer_hash, archived_at_let)
    where property_issuer_hash is not null;
create index scan_credential_filter_archived_holder_idx
    on scan_credential_filter_archived (store_id, migration_id, property_issuer_holder_hash, archived_at_let)
    where property_issuer_holder_hash is not null;
create index scan_credential_filter_archived_subject_idx
    on scan_credential_filter_archived (store_id, migration_id, property_issuer_holder_subject_hash, archived_at_let);

-- snapshot (read backwards) and creates for /events
create index scan_credential_store_active_let
    on scan_credential_store_active (store_id, migration_id, created_at);
-- lookup, and the uniqueness that ingestion relies on
create unique index scan_credential_store_active_cid
    on scan_credential_store_active (store_id, migration_id, contract_id);

-- creates of archived records for /events, archived part of a snapshot page with a lower bound
create index scan_credential_store_archived_created
    on scan_credential_store_archived (store_id, migration_id, created_at);
-- archives for /events, pruning, archived part of a snapshot page without a lower bound
create index scan_credential_store_archived_alet
    on scan_credential_store_archived (store_id, migration_id, archived_at_let);
-- lookup
create unique index scan_credential_store_archived_cid
    on scan_credential_store_archived (store_id, migration_id, contract_id);
