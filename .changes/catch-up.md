---
kind: added
---
`client.catchUp()` resolves once the page holds every transaction PostgreSQL
committed before the call. Await it after one of your own routes wrote rows,
before you read them again. It works with a grant that only reads, and
`calque serve` now opens its writing connection for every manifest. A proxy
that lists Calque's paths has to pass `/v1/catch-up`.
