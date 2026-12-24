---
kind: changed
---
An update re-reads only the live queries that read a column it changed. A page
with many live queries spends less worker time on each change, and a component
whose rows did not move is no longer rendered again.
