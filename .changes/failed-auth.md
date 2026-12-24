---
kind: fixed
---
One `auth()` that fails no longer locks a page and erases its stored rows.
When a page has to rebuild, `@calque/client` keeps the rows on screen and
calls `auth()` again until their grant ends, and only then becomes `locked`. A
page that is still loading calls it again too, reports `error` with
`INTERNAL_ERROR` after about 10 seconds, and loads by itself once `auth()`
answers. After the server refused or revoked a grant, one failed `auth()`
still locks the page.

A call to `auth()` that has not settled for 30 seconds now counts as failed;
before, it held the page forever. If your `auth()` waits for a person to sign
in, make it throw instead, and call `client.reset()` after the sign-in.
