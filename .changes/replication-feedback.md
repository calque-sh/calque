---
kind: changed
---
`calque serve` confirms what it has appended to the replication slot at most
every 100 ms while transactions keep coming, instead of after every group, so
a source committing 40 transactions a second costs it about 3 fewer round
trips to PostgreSQL per transaction. The slot's `confirmed_flush_lsn` can
trail the log by those 100 ms, and never passes it.
If `synchronous_standby_names` on the source matches calque, as `*` does, each
commit there can wait those 100 ms: name only your physical standbys.
