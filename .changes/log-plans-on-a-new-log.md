---
kind: fixed
---
Realtime changes no longer slow down while calque's log grows on a new control
database. PostgreSQL kept the plans it made while the log was nearly empty, so
each append, and after an early analyze each read that delivers changes, went
through the whole log until autovacuum next analyzed it, often a minute or
more later.
