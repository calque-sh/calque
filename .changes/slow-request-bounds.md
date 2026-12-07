---
kind: security
---
`calque dev` and `calque serve` close a connection whose request head has not
arrived whole within 10 s, counted on a new connection from its opening and on
a kept-alive one from the head's first byte, and answer `408` to a request
whose body has not arrived 30 s after it began to be read. A client sending a
few bytes a minute no longer holds a connection and a request's place under
`--max-inflight-requests` for good. An idle kept-alive connection stays open
as before. With `RUST_LOG=info,pg_walstream=warn,calque::listen=debug`, each
close on the head bound is logged with the peer's address.
