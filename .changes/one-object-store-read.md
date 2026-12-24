---
kind: changed
---
With an S3 object store, `calque serve` sends an artifact after one request to
the store instead of two, so a first visit's download starts one store round
trip earlier.
