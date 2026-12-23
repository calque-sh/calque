---
kind: fixed
---
If a catch-up needs more than 16,384 batches, `@calque/client` uses the
load's one retry with a fresh plan to request the newest snapshot. If it
still cannot catch up within the limit, it reports `CAPACITY_EXCEEDED`.
