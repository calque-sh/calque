---
kind: changed
---
Under a partitioned scope, a page whose bindings name fewer tables than its
tenant's artifact holds now downloads only those tables from its tenant's
second such page on, as a source-wide scope's pages already did. The first
such page after each of the tenant's refreshes still downloads every table.
