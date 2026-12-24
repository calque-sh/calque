---
kind: added
---
A grant may name several tenants: `{ text: ["workspace-1", "project-4"] }`
gives a page the rows of both at one cursor, with writes to either. Lists hold
1 to 64 values of an integer, `uuid` or `text` tenant column.
`calque-grant mint` spells one `--attribute tenant_id=text[]:a,b`, and
`calque dev` takes `--tenant` more than once. Each distinct set of tenants is
prepared once and shared by every user who has it, and evicting a tenant drops
every prepared set that holds it.
