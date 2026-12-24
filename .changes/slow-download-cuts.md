---
kind: fixed
---
An artifact download on a slow connection no longer fails after six cuts in
all. Each time it gets further, `@calque/client` starts counting again.
