---
kind: changed
---
The client's scripts are 10.7 KB smaller after brotli, 5.4 KB in the page and
5.2 KB in the engine worker, and each spends about half as long evaluating its
message schema. `@calque/protocol` now builds its descriptors from plain
objects instead of parsing encoded ones.
