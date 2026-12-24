---
kind: fixed
---
A page opened while the server is down loads by itself when the server comes
back. After its first retries `@calque/client` still reports `error`, with
`NETWORK_ERROR` or `SERVER_ERROR`, and then loads again about every 5 seconds,
with a fresh `auth()` each time, until it reaches `ready` or meets another
error. `useSyncStatus` and the live queries follow. An application that calls
`refresh()` on a timer for this can stop.
