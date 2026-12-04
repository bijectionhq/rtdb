# Adapter pool watch

`rtdb.adapter.v1.pool_watch` is a unary Arrow Flight DoExchange with the adapter schema and no rows.
Send a `PoolWatchRequest` in the control frame to a node serving the requested pool, using credentials with read access to the databases to watch.
The node discovers databases through current directory bindings and only reports databases whose names the principal can read.
Pool watch uses the node's storage domain and accepts ordinary database read credentials.
It needs no database attachment or writer epoch.

## Poll and resume

Start a sweep with `after_name` absent.
If the reply has `next_name`, pass it back as `after_name` on the next poll.
The continuation advances through the name listing even when a page has no changes.
After a page without `next_name`, begin another sweep to see subsequent appends and names that appeared behind the listing position.
A sweep is a sequence of independent observations of each database, in name-listing order.

For each database, persist the last `SealEvidence` whose batch you processed, together with its database ID.
Send it as that database's `PoolWatchCursor` on subsequent polls.
An omitted cursor starts at the database's birth, above inherited fork history.
An unchanged database is omitted from `changes`.
The server returns up to 16 batches per database per poll and accepts up to 1,024 cursors in a request.
When using cursor subsets for a large pool, include the cursors for the names in the range being scanned.
Reusing a cursor can replay batches, so store the cursor after processing the corresponding change.
Batch ends are ordered within a database, and each batch covers the log positions `(previous_last, last]`.
Watch entries contain seals, so use the database's data APIs if you need row changes.

The watch follows committed batches across a roll, failover or wake and reads archived seals when compaction has reclaimed a segment.
Polling performs no writes, never consults a writer, and never wakes or extends the residency of a database.
A parked database can deliver an unseen backlog from the archive and is quiet once its cursor reaches the last batch.
An empty segment adds no batch.
The keeper can return a seal originally signed during append, so its signed commit watermark can precede its batch end.
Logkeeper confirms the batch was committed when serving retained seals, and RTDB archives committed evidence before releasing a segment.

A per-database refusal leaves that database's cursor where it was.
A cursor below the database's published history floor receives a definite `CutRetired`.
Rebuild that database from its current head and resume from there.
At or above the floor, the server follows the signed path through archived segment packs and retained keeper segments.
The database's window and pins determine the floor independently of segment drops.
Retry a temporary refusal on the next sweep with the same cursor.
If the server cannot establish a consecutive signed history, it refuses the database and preserves the cursor.
This can happen after a lifecycle operation that replaces history or publishes a root without a corresponding signed batch.
Bindings that have left the watched pool disappear from its listing.

The request, reply and seal encodings are defined in [the adapter protobuf](../../rust/proto/rtdb.adapter.v1.proto).
