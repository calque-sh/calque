---
kind: changed
---
A first visit decodes the rows changed since its artifact was cut while the
artifact still downloads, so it paints sooner. A change stream that fails, or a
revocation that arrives, during that download now ends the load at once instead
of after the last byte.
