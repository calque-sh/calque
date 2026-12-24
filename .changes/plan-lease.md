---
kind: changed
---
`calque serve` answers a first visit's plan with 2 round trips to PostgreSQL
instead of 17, so visits that arrive together wait less for each other,
most of all when PostgreSQL is on another machine.
