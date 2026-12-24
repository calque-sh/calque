---
kind: fixed
---
A page opened while calque takes more than two minutes to prepare its data, or
while the source's schema is suspended, no longer stays failed until it is
reloaded. `@calque/client` still reports `ARTIFACT_PREPARING` or
`SCHEMA_SUSPENDED` after two minutes, then asks again every 4 to 6 seconds and
moves to `ready` by itself.
