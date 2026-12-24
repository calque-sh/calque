---
kind: added
---
The backend can end one person's access at once: post
`mintSubjectRevocation(...)` from `@calque/grant`, or the output of
`calque-grant revoke`, to `/v1/authorization/revocations`. Their pages load
what `auth()` gives them next, and nobody else's page rebuilds. A page open
while the server is upgraded loads its rows once more.
