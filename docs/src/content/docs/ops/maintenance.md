---
title: Maintenance
---

This document outlines maintenance actions that can be manually triggered against a running database node.

## POST /system/finish-block

This endpoint asks each database this node writes to cut a block now, if its flush policy calls for one.
This is especially useful in operational contexts such as after significant batch jobs, data imports, or migrations.

Pass `?db=<name>` to ask one database; a database this node only reads has no block to cut.

The endpoint is exposed via the `healthz` service on the configured HTTP port (typically `8080`):

    POST /system/finish-block

### Example

``` bash
curl -X POST http://localhost:8080/system/finish-block
## HTTP/1.1 200 OK
## Block flushed in 1 of 1 database(s).
```
