---
kind: changed
---
A page keeps each live change stream open for 30 s instead of 1 s, so it
sends a change request about every 30 s instead of every second. A change
that commits while the page reopens its stream, and so waits for the next
one, happens about a thirtieth as often.
