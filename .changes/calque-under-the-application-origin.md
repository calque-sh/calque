---
kind: breaking
---
The self-host composition now serves `calque serve` under `/_calque/` on the
edge's origin and sends every other path to your application, by default a
service named `app` on port 8080 (`CALQUE_SELFHOST_APP_UPSTREAM`); point the
client's `endpoint` at `"/_calque/"`. The allowed origin now defaults to the
edge's own and the public base URL to `/_calque/` on it
(`CALQUE_SELFHOST_PUBLIC_BASE_URL`). The edge drops the `Cookie` header before
it reaches the server, and deletes artifact capabilities from what it logs.
A page whose `endpoint` is still `https://<host>/` now reaches the
application's upstream and gets `502`. To keep calque on a host of its own,
with your application served elsewhere, set `CALQUE_SELFHOST_ALLOWED_ORIGIN`
to your application's origin and point the client's `endpoint` at
`https://<calque's host>/_calque/`.
