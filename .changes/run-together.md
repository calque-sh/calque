---
kind: added
---
`client.runTogether([...queries])` reads several queries at one state, so a
screen built from more than one never shows half of a transaction. Its rows
come back in the order asked, each with its query's own type.
