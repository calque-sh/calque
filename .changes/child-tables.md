---
kind: breaking
---
`calque init --tenant-column` and `calque dev --tenant-column` refuse a table
that references a tenant's table and has no tenant column, such as the comments
of a task; every tenant used to read it whole. The refusal prints the statements
that give its rows their tenant. Pass `--shared-table SCHEMA.TABLE` for a table
every tenant may read whole, and run `calque inspect` again before `init`.
