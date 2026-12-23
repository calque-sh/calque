---
kind: fixed
---
An idle query's `getSnapshot()` now returns `loading` when its rows no
longer match the other views on the page. A view that resubscribes during
an update now receives the same version of a row as the other views.
