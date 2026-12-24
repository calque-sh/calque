---
kind: added
---
`calque init` and `calque dev` take `--tenant-column` more than once, as
`--tenant-column public.project=workspace_id` for a table whose tenant column
has another name. A name or table the database does not have is refused, and
`init` prints the tables it leaves shared by every tenant, so a table that
holds one tenant's rows under another column name is not missed.
