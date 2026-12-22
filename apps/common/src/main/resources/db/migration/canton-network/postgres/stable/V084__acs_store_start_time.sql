-- Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

-- The record time of the first transaction or offset checkpoint that a store ingested after its ACS,
-- for stores that enable it. Before this time the store lacks archives that happened before its ACS.
create table acs_store_start_time (
    store_id int not null references store_descriptors (id),
    migration_id bigint not null,
    record_time bigint not null,
    primary key (store_id, migration_id)
);
