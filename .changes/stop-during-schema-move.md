---
kind: fixed
---
`calque dev` and `calque serve` act on a SIGTERM at once while they move to the
next schema generation with PostgreSQL not answering, instead of exiting up to
19 s later with status 0. The 10 s stop bound starts at the signal, and a stop
that could not release the retired generation's lease exits with status 1.
