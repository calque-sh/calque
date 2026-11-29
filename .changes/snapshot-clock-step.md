---
kind: fixed
---
A snapshot build no longer fails with `snapshot build status has an invalid or
regressing timestamp` when the host's wall clock steps back, as NTP or a
Docker VM's time sync can do while `calque dev` or `calque serve` prepares a
table.
