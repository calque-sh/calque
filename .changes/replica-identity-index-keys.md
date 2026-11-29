---
kind: added
---
A table can be keyed by a unique index made its replica identity, as with
`ALTER TABLE tasks REPLICA IDENTITY USING INDEX tasks_by_tenant_id`, and then
needs no primary key. A tenant's table whose primary key is `id` alone is
served one tenant at a time this way: `calque init --tenant-column` and
`calque dev --tenant-column` print the statements that create such an index
for a table whose key does not lead with the tenant column. Enrollment now
refuses only `REPLICA IDENTITY NOTHING` (`REPLICA_IDENTITY_INSUFFICIENT`), and
an index identity whose index is gone with `REPLICA_IDENTITY_INDEX_UNUSABLE`;
`CUSTOM_REPLICA_IDENTITY_UNSUPPORTED` is no longer reported.
