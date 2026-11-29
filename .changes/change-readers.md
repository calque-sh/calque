---
kind: added
---
`calque serve --change-readers` and `calque dev --change-readers` set how many
PostgreSQL connections read changes for browsers further behind than the
server keeps in memory, 8 by default. With 1, a source-wide server needs 23
connections instead of 30, so it starts on a database plan with fewer, and a
start refused for connections now says how many change readers would fit.
