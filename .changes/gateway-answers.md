---
kind: fixed
---
A page that loads while calque restarts behind a proxy waits for it.
`@calque/client` asks again for a bootstrap or an artifact download answered
429, 502, 503 or 504, for about 10 seconds or as `Retry-After` asks, up to 120
seconds. It used to report `SERVER_ERROR` at the first one.
