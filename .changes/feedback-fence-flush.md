---
kind: changed
---
calque's acknowledgements to a source's replication slot no longer wait for a
WAL flush of their own, so the source database flushes its WAL less often for
each transaction calque replicates.
