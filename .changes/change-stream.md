---
kind: fixed
---
`@calque/client` detects a stalled catch-up or a batch past the activation
cursor even when several batches arrive together. It stops reading error
responses past 64 KiB, and a write that restarts the stream can no longer
hide a failed batch.
