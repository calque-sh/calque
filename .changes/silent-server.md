---
kind: fixed
---
A page no longer waits forever on a server that stops answering without closing
the connection, as when a process freezes or a firewall drops an idle one.
`@calque/client` gives up on a change stream after 10 seconds of silence past
its wait, on an artifact download after 30 and on a bootstrap after 120, and
asks again, keeping the rows and the parts of the artifact it already has.
