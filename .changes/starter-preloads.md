---
kind: changed
---
A page that starts its bootstrap request before the client loads, with
`BOOTSTRAP_START_SCRIPT`, `startBootstrap` or the Vite plugin's `bootstrap`
option, now also starts the artifact's download as soon as the plan arrives,
instead of once the page's scripts have loaded. The starter's text changed, so
a page that names its hash in a Content-Security-Policy by hand needs the new
`BOOTSTRAP_START_SCRIPT_SHA256`.
