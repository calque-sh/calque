---
kind: changed
---
A page's insert, update or delete no longer restarts its change stream: the
open stream confirms the write's echo, so changes from other writers keep
arriving without a gap. A backend command still restarts it. Behind a proxy
that sets its own CORS headers, expose `X-Calque-Registers-Writes`, or the
page keeps restarting its stream on each write.
