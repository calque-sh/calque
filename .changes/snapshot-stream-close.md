---
kind: fixed
---
A preparation no longer leaves `FATAL: connection to client lost` in the
PostgreSQL log when it closes its temporary snapshot slot while PostgreSQL is
still sending on it.
