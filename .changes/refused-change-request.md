---
kind: fixed
---
One stray 4xx from a proxy no longer stops a synced page. `@calque/client`
retries a change request refused with a 4xx that does not come from calque for
about half a minute. If every answer is one, it reports `SERVER_ERROR` with the
status, as in `change request failed with HTTP 404`, and `refresh()` starts
again. It used to report `INTEGRITY_FAILED` at the first one, with the message
`artifact integrity verification failed`.
