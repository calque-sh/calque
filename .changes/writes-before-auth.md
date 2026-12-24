---
kind: fixed
---
A write shows on the page before `auth()` answers. `@calque/client` called
`auth()` first, so a slow token endpoint delayed every write on screen by as
much, and a write made while the network was down never appeared.

The client now shows the write, calls `auth()`, and sends it. An `auth()` that
rejects is called again on the write's resend delays, about 4 seconds by
default. If it still fails, the write leaves the page and the call rejects
with a `MutationSubmissionError` whose code is `MUTATION_REJECTED` and whose
message says the mutation was not sent; before, it rejected at the first
failure with what `auth()` threw. A `reset()` that overtakes a write nobody
has sent now ends its status as `rejected`.
