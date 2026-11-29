---
kind: added
---
A collection may be read-only: leave its command out of `calque.config.json`,
or leave `commands` empty. Its bindings have no write methods and no grant can
write its table. With no command at all, `calque serve` mounts no mutation
route, opens no connection to write through and prints `mutations=none`.
`calque init` writes a collection without a command for a table whose key it
cannot write by, where it used to refuse.
