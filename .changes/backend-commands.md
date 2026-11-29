---
kind: added
---
A page can have your backend execute a command: `client.execute` shows the rows
its `optimistic` callback writes, sends the command through `commandExecutor`,
and confirms it on the stored rows. Declare it in `calque.config.json` as
`{ "id": "close-issue", "kind": "backend" }`, start `calque serve` or
`calque dev` with `--command-role`, the role your backend connects as, and run
it with `executeCommand` from `@calque/grant/commands`. The commands a backend
refuses carry their code in `MutationSubmissionError.rejectionCode`. See
`docs/backend-commands.md`.
