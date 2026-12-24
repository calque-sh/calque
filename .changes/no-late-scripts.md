---
kind: fixed
---
A network change while the change stream's code or the brotli decoder's
WebAssembly module loads no longer leaves the page in the `error` state. The
change stream's code now comes with the client's own bundle and with its engine
worker, which is two requests fewer on every load, and a decoder module that did
not load starts the load over once.
