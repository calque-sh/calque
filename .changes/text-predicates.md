---
kind: added
---
`contains`, `startsWith` and `ilike` from `@calque/client` search a text
column on the page, as PostgreSQL's `strpos`, `starts_with` and `ILIKE` do:
`contains("title", search, { ignoreCase: true })` takes what a search box
holds with nothing to escape. A NULL column matches neither the predicate nor
its `not`. Lower case follows the Unicode simple lower case, which PostgreSQL
gives under a libc UTF-8 collation and `pg_c_utf8`; under ICU and `C`
collations a few letters differ, as `docs/postgresql.md` lists.
