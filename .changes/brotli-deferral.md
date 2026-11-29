---
kind: changed
---
Under steady writes, `calque serve` and `calque dev` no longer start a
re-cut's brotli encode when the next re-cut is due before it would end and
would cancel it, so the server stops spending CPU on encodes it then throws
away. A skipped encode starts once writes slow enough for it to end first.
The log says `brotli encode deferred` when one is skipped and
`deferred brotli encode started` when it starts later.
