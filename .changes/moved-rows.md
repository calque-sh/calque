---
kind: changed
---
A row whose tenant column changes no longer makes every page that holds either
tenant load its rows again: the pages it leaves receive a delete and those it
enters an insert. Only when the update leaves out a value PostgreSQL stores out
of line do the pages the row enters load again, and `docs/postgresql.md` gives
a trigger that prevents it.
