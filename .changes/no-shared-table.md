---
kind: fixed
---
`calque serve` and `calque dev` start on a partitioned scope whose every table
holds tenants' rows. They exited with `local snapshot table plan is invalid`
unless one table was shared. A table plan that cannot be prepared now says why.
