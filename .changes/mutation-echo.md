---
kind: fixed
---
`@calque/client` keeps a write or backend command confirmed when its HTTP
response arrives late or is lost. If PostgreSQL confirms it during a retry
delay, the call resolves immediately without another request.
