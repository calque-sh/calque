---
kind: added
---
A tenant column may be `text` or `varchar`, so an application whose ids are
CUIDs, ULIDs or slugs can give each grant one tenant without changing them.
Mint the grant with `{ text: "acme" }`, or
`calque-grant mint --attribute tenant_id=text:acme`. The value is matched byte
for byte, and is 1 to 256 bytes with no control character.
