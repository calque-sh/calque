---
kind: fixed
---
Two Calque deployments can accept writes on one database. Each reads the
other's write markers from the WAL, and used to take the first one for a
corrupt record: it exited, and exited again at every restart until
`calque destroy`.
