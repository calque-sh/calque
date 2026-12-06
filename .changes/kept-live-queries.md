---
kind: added
---
`LiveQueryResource.keep()` keeps a live query's rows current while no
component listens to it, until the function it returns is called, so a
component that subscribes it later draws its rows on its first render. The
rows are read between the page's own reads, after the browser paints, and
`getSnapshot` answers `loading` while they are not those of the state the
rest of the page shows. An object written by hand to stand in for a
`LiveQueryResource` needs a `keep` member.
