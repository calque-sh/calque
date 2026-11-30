---
kind: fixed
---
`calque serve` and `calque dev` stop at once on SIGTERM while a page holds a
change stream open, such as the catch-up a page runs after a fence, instead of
waiting out the 10 s stop bound and exiting with status 1.
