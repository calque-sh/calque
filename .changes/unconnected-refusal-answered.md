---
kind: fixed
---
A request with a body that `calque serve` or `calque dev` refuses while its
source is not connected now gets the 503 answer. The connection used to be
reset, which a reverse proxy such as Caddy reported as a 502.
