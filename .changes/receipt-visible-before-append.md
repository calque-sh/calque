---
kind: fixed
---
A browser write whose commit reaches Calque before PostgreSQL shows it to other
sessions, which a loaded primary or a synchronous standby can cause, no longer
stops `calque serve` or leaves the write pending on the page. Calque waits for
the commit to turn visible, and after 2 seconds reconnects and waits again.
