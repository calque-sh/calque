---
kind: added
---
An insert may leave a column to its PostgreSQL default. List the column under
its command's `databaseDefaults` in `calque.config.json`, which `calque init`
does for every column that has a default or an identity, and pass
`databaseDefault(placeholder)` from `@calque/client` for it. The page shows the
placeholder until the stored row arrives. `calque serve` refuses to start when
a listed column has no default (`E_SERVE_COMMAND_COLUMN_WITHOUT_DEFAULT`). A
primary-key column is always sent.
