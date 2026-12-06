---
kind: breaking
---
`calque dev` and `calque serve` no longer answer HTTP/2 sent without TLS. A
proxy that sent them HTTP/2 must send HTTP/1.1.
