---
kind: changed
---
During a rebuild, `@calque/client` updates subscribed queries before reporting
`ready`. Calling `reset()` clears previous rows immediately. While `status.state`
is `initializing` and `status.servingSnapshot` is true, queries can read the
last authorized snapshot and writes wait.
