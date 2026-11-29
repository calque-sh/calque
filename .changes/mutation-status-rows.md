---
kind: breaking
---
A `MutationStatus` has `rows` in place of `collection` and `key`, because a
command may change several. For a row write, read `status.rows[0]?.collection`
and `status.rows[0]?.key`.
