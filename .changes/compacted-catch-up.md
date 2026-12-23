---
kind: fixed
---
`calque serve` and `calque dev` can now catch up a page when updates to
different columns of one row would exceed a change frame if combined, or
when mutation acknowledgements need a separate batch.
