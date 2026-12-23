---
kind: fixed
---
`client.mutationStatus(id)` stops offering a retry when a reset, rebuild,
close or eviction discards it. A late server refusal no longer overwrites
the outcome recorded during a reset.
