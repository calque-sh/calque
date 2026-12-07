---
kind: changed
---
Every response from `calque dev` and `calque serve`, errors and the metrics
listener included, carries `X-Content-Type-Options: nosniff`, except the empty
refusal of a request head that cannot be parsed.
