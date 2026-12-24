---
kind: fixed
---
A page follows a row whose primary key changes. The row used to stay under its
old key: the next change to it made the page download everything again, and a
change to another row that took the old key could be shown on the wrong row.
