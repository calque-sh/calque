---
kind: changed
---
`calque dev --metrics-port` listens on `--bind-address`, as the HTTP listener
does, so `calque dev` in a container whose ports the host publishes on its
loopback address serves `/metrics` there too.
