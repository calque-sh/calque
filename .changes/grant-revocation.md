---
kind: added
---
`@calque/grant` signs both steps of a revocation: `mintFenceOrder` for
`POST /v1/authorization/fence` and `signRevocationBarrier` for
`POST /v1/authorization/barriers`. `calque-grant fence` and
`calque-grant barriers` print the two request bodies from a shell.
