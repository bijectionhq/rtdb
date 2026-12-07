# Pool watch

`rtdb.adapter.v1.pool_watch` is a unary exchange that reads one page and returns at the available tail or page limit.
It reads ordered feed-key intervals and returns one entry per changed database.
It can run with every database detached. An idle database requires no name, head, archive or segment reads.

## Feed keys and changes

A successful public head update publishes its feed entry before acknowledging.
A later update publishes any interrupted predecessor first to preserve the database's transition order.
The repair pass discovers unfinished intents at the ring positions of their feed shards.
Each live node pages its own clockwise range and publishes recovered changes through the current shard tree.

Create and Fork fix an immutable byte key of at most 64 bytes.
An omitted key uses the database's 16-byte ID.
The birth register records it before the backend publishes the head. All segment geneses bind the same key.
A pool move retains the key.

A page coalesces changes into each database's latest serving scope, committed cut and time, and chain-resume evidence.
It also preserves that database's lifecycle events in source order, including create, fork, park, wake, segment succession, suspend, resume, restore, split, drop and declared loss.
A split entry carries the ended head at the closing cut and the ordered successors at their birth pools, each with its signed birth filter digest.
A split `seal_terminal` request supplies those same digests from the verified child birth headers.
The request may name a separate source database and timed cut, which the signed birth of every child must match.
Omitting the source uses the closing cut and requires at least two children.
An explicit source permits a single child, as when replacing a leaf with a filtered fork of its ancestor.
The terminal register and receipt retain the explicit source, including on replay after a drop.
The terminal decision, its receipt and the Logkeeper head retain the ordered identifiers and digests.
Every terminal seal request supplies `retain_for` in seconds, with zero for ordinary retention.
The receipt echoes the accepted duration on the original response and on replay.
Standard databases, including catalog databases, allow up to 35 days, and Free databases allow up to one day.
RTDB preserves the restorable floor from the terminal seal and defers disposal until keeper-witnessed time reaches the sealed time plus the accepted duration.
A whole-database destroy witnessed by the key home ends the hold early.
A reserved fork can use a sealed parent during its hold at an Exact cut from that floor through the terminal end, inclusive.
RTDB checks the supplied seal and cut time against retained cold history and leaves the sealed parent ended.
A fork request below that floor receives `CutRetired` for the supplied cut.
Record erases, predicate erases and custody key destroys keep their original deadlines during the hold.
A fork from retained history leaves the parent's expiry unchanged, and the parent's disposal keeps the pages the child still reaches.
While the hold is active, `rtdb.adapter.v1.sealed_changes` serves unary paged Exact changes over `(after, terminal]` on a pool node without a writer epoch, including after a drop during the hold.
Sealed changes apply erase and custody masking before paging, attach an Exact seal with inline genesis on every positive-position page, and refuse below the pinned floor (`CursorExpired`), above terminal (`CutUnsealable`), outside the hold (`BasisRetired{HOLD_EXPIRED}`), or after disposal (`BasisRetired{DISPOSED}`).
A restore carries the durable Restored receipt and signed marker.
Named deadline fires share the same range positions and carry a stable event ID.
`roots-rotated` is a pool-level lifecycle event carrying the pool and the new root-set version.
Use `rtdb.adapter.v1.grant_roots` with a current v8 grant for the pool to read the cached public root set.

## Retained footprint

Use the unary `rtdb.adapter.v1.retained_footprint` command with up to 1024 distinct database ids and no database route.
The response preserves request order and gives each database its own result or refusal.
A result identifies the recorded cut and inclusive restorable floor from the observed head version.
An active writer quarantine, an awake head, missing inventory, or a head that changes during measurement yields a typed unknown bound.
A keeper-fenced cut can be measured without an Exact writer frame.

For a never-written empty head, the matching birth root is the complete published data inventory at cut zero.
For other parked heads the matching cold root and a bounded sample of reachable catalog pages and files provide a lower bound in stored bytes.
Provider sizes cover the database's published storage objects.
Uncounted files, history below the measured root and asynchronous reclamation can account for additional bytes.
Bijection's File purge markers are application facts with per-record scope.

A principal who can read the heads of a database can read its footprint.
To give a client only footprint access, configure a grant root or sign a capability link with scope `{"kind":"footprint","scope":{"kind":"pool"}}`.
The nested scope can also be a `feed_key` interval or a `database_id`.
Present the signed delegation with its bound client certificate.
A node outside the granting pool obtains its verification root from a cell control replica.

## Logical census

`Create` accepts a `census_register` with a positive version and up to 64 named, non-overlapping key prefixes.
An omitted register selects version 1 with all keys ungrouped.
The register is part of the database's birth and is carried across pool moves, forks and restores.
Its digest is SHA-256 over `rtdb/census-register/v1` followed by a zero byte, the big-endian 32-bit version, and the big-endian 64-bit group count.
The digest then takes each group in UTF-8 name order, with the name bytes and the prefix bytes each preceded by a big-endian 64-bit byte length.
Authenticated `ReadPage` replies carry `register_version` and `register_digest` for the `CensusRegister` in force at the selected database and cut, reflecting the Create declaration at genesis, the inherited register at a fork cut, the restored source's register after a restore, and the version in force at historical cuts before or after register edits.

Use the unary `rtdb.adapter.v1.logical_census` command with a database id and the expected head version.
It uses the same grants as retained footprint and returns aggregate counts without row access.
`Suspend` and `ReadSuspension` return `fence_cut` and `fence_head_version` from the same parked head.
Use that version to read the fence census.
If the head changed, the reply carries `HEAD_CHANGED` with the current version and recorded cut.
It carries the held suspension's retry key and scope when that suspension's verified erase-only prefix covers the replacement cut, including across a pool move of a suspended database, and omits it when no suspension holds.
The census refuses `Gone` for an ended head (with `Moved` on a pool-moved source head) or a version retired by a resume.
The exchange reads the recorded cut of both a parked head and a head whose writer is sealing, without waking or resuming the database.
An active writer quarantine returns a typed unknown with the version and recorded cut.

Tables are sorted by schema and name.
A live key is counted once when its value is visible at the recorded system time and at that same valid time, under the lineage's erase and custody masks.
Logical key bytes are the typed identity bytes and logical value bytes are the Transit MessagePack document bytes excluding the identity and RTDB's write bookkeeping.
The Store value table uses its binary keys and values directly.
Index bytes are the catalogued sizes of distinct derived index files reached by the table's published tries.
Each metric is exact or carries a typed unknown.
If the recorded prefix or a complete table roster cannot be established, the reply carries an unknown for the database.
Examples include a sharded prefix without all its streams and inherited erase evidence newer than the cut.
The response carries the set's version and each root's ID, installing version, signature rule and maximum scope.
The read uses the node's fresh cache, so it can be refused while a rotation's version is being loaded.
The control process pushes the committed version to pool nodes, which consume it on the head-change feed's control shard and swap their cached grant roots within feed delivery time.
A missed event falls back to the 30-second maximum cache age.
A presented newer version triggers an immediate refresh.
Pool watch pages report the latest observed version in `pool_lifecycle` and echo it in `position.root_set_version`.
A delivered Due event includes a 30-second ticket scoped to the changed database and bound to the TLS client certificate.
The current built-in due root signs the ticket, and a node refuses its old tickets once the node observes the root rotation.
A head change includes the version and the evidence of the CAS that published it, with a parked cut's fence or Exact evidence, terminal evidence, or its new genesis and predecessor.
A keeper advance contains a writer-signed batch seal and inline genesis. The held end and the signed commit can differ.
RTDB checks the inline evidence and links the seal against the supplied database cursor. Custody still checks rollback against the evidence it holds.

## Subscriptions and resume

The request carries up to 16 half-open byte intervals. An omitted end is unbounded.
A client must present a certificate-bound v8 grant with the sole operation `feed`, from an assignment issuer's dedicated `feedClientIdPrefix`. The grant binds the cell, pool, intervals and expiry. The server checks authorization for every delivered change.
Tenant and database serving grants do not grant interval access.

The source cursor is the page's `position`. Send it back with the database cursors returned in the entries. Keep the existing database cursor for a database absent from the page.
The position binds the cell, pool and subscribed intervals. A later request may narrow those intervals.
Its vector contains the exclusive sequence processed and observed completeness horizon for each visited head range.
For keeper advances it records one cursor per Logkeeper range birth, with the issuing owner, generation and exclusive sequence.
Logkeeper resolves the selected feed-key intervals to ranges and ranked owners at its current view.
A watcher drains its held predecessor positions before continuing at the corresponding successor starts.
A merge waits for the terminal page of every predecessor in the selection's held vector.
A retryable busy response preserves the previously held vector.
There is no sequence shared by the pool.

A head range keeps its last 8,192 entries. The entry and its authority CAS are recoverable from the range's durable intent.
The keeper keeps advances by pool and feed key with a time and byte bound and maintains its feed generation across restart.
If only a keeper interval has a gap, CursorExpired carries `keeper_feed_floor`.
Reconcile the affected interval from trusted database evidence and resume that keeper from its returned floor.
Use `rtdb.adapter.v1.feed_position` to sample head-shard tails and the current Logkeeper range tails.
The exchange reads source metadata and leaves databases detached.
Each source has its own observation point.
For a head-range gap, reconcile the requested interval and resume from the sampled vector.
A response refills source batches until it reaches the page byte budget or the available tail.
The page budgets 4 MiB each for consumed evidence and encoded database changes.
The first change beyond that budget stays at its source position for the next page.
An empty page can advance source positions when it crosses filtered entries.
Record its position even when it contains no changes.
Head publication signals the changed database once the head entry is visible.
The summary tracks a separate watermark for each root of the head feed.
The publisher advances the root watermark and queues the summary notice before returning.
The first live node clockwise from the root's ring position repairs interrupted summary advances.
Each node shares tagged observations of the selected roots among its watch requests and revalidates invalidated observations with conditional GETs.
Summary notices carry the changed feed keys, invalidate the root observation and wake pool-feed subscriptions whose intervals contain at least one of the keys.
A relay gap invalidates the affected root and prompts its listeners to catch up.
Cached observations expire so later reads recover from missed notices.
Acknowledged log appends signal the database and matching range watches directly.
The pool membership ring locates each key interval's feed brokers and splits hot intervals across the ring by load.
Each node opens one filtered notification stream per active broker interval, registers its feed-key intervals and held per-database keys with the broker, and receives only matching Changes and Summary keys.
Feed brokers admit subscriber streams and registered filters against a byte budget rather than a fixed stream cap.

The request, reply and seal encodings are defined in [rtdb.data.v1.proto](../../rust/proto/rtdb.data.v1.proto) and [rtdb.cell.v1.proto](../../rust/proto/rtdb.cell.v1.proto).


## Pool head replay

Use the unary `rtdb.adapter.v1.pool_head_replay` exchange with the certificate-bound feed capability for one exact half-open feed-key interval.
Send the held `after` position and the `through` horizon sampled by `feed_position` for the same cell, pool and interval.
Each page echoes both positions and the interval.
Pass that same selection and both original positions with every continuation.

The durable head feed returns the public transitions after `after` through the sampled horizon.
Each returned change preserves its witnessed cut, head and lifecycle evidence, including ended, lost, moved, restored and replaced writers.
When a head transition changes writer epoch, its lifecycle event identifies the previous scope as well as the new head.
A database can appear multiple times in publication order, including across page boundaries.
Replay follows stored shard fold boundaries and visits only ranges intersecting the selection.
It reads the retained entries from those ranges without a writer or keeper query, database activation, or subscriber lease.

The durable replay floor advances per intersecting shard and keeps up to 16,384 entries per shard.
A normal watch retains 8,192 entries per shard.
A replay below the floor returns `pool_head_replay_history_loss` with the interval and the blocking shard's exclusive floor.
Missing evidence also returns history loss.
A complete page with no changes means the selected span was proved empty.
The continuation binds the original source vector and the replay floor observed at admission.
Each page rechecks the held position against the current floor.

Use the changes to select addressed `heads` and `seals_after` reads and verify their signed evidence before advancing the held positions.
Requests carrying `keeper_floor` receive `Unsupported` with feature `rtdb.adapter/replay-keeper-floor`.
Keeper-only advances remain on the keeper feed.

A fresh installation can establish its initial baseline by sampling `feed_position` and sending that horizon with `after` omitted.
This path selects the latest published heads, including terminal heads, in feed-key and database-ID order.
After verifying the selected evidence, begin the live feed from the independently sampled horizon.

## Signed batch history

`rtdb.adapter.v1.seals_after` takes a database ID, an exclusive starting anchor, and an upper cut for the same database.
Use `after` for a signed batch seal with inline genesis.
Use `genesis` with the admitted segment ID, its chain-base digest and the position immediately before its first record.
The exchange accepts a database read or a feed grant covering that database's birth key.
It reads evidence packs and keeper seals without opening the database.
Each entry is a signed batch with inline genesis.
The first entry links directly to the supplied seal or the database's admitted segment genesis, and each subsequent entry extends the chain.
The upper cut bounds the position, and the last batch can hold that position in its span.
When a page carries a continuation, send it as the next anchor with the original upper cut.
If the anchor precedes the retained archive floor, the server returns `CutRetired` with that floor.
A foreign genesis, a gap or a conflicting chain returns `IncompleteHistory`.

### What a batch seal authenticates

Logkeeper's `writer_host.rs` seals each RTDB record using a fresh nonce and folds the ciphertext records into the chain before signing.
In the pinned contract, `segment.rs` defines the leaf as the SHA-256 of the masking byte, nonce, ciphertext and tag.
A verifier needs those bytes to recompute the chain.

For transaction records, RTDB's `tx/src/log_entry.rs::frame_evidence` reads `receipt.system_time` and, for an applied adapter receipt, its embedded `batch_digest`.
Other frame digests are computed from the plaintext frame.
Control records have no recorded-time field, and a pending transaction can derive its recorded time from a separate terminal record.
The archive keeps per-position digests and batch seals, so it cannot supply an independently checkable time and plaintext-digest header for each batch.
Public verification of such headers requires a commitment available to the verifier, a Logkeeper contract change and a storage format cutover.

Format 138 retains each signed frame's public header and opaque record leaf, with its position in the batch.
The header names the recorded time and a hiding frame digest.
The batch's `plain_root` authenticates each opening without access to the record's decryption key or salt.
`seals_after` returns the header, record leaf and Merkle path for every frame in each signed batch.
A fork's birth header includes the child database id, parent cut and, for a filtered fork, a hiding digest of the canonical range set.
The adapter's `Forked` reply and the pool feed's `FORKED` event carry the child's signed singleton birth batch with genesis inline.
Both follow the successful seal of that batch.
The birth record's encrypted payload holds the canonical range set and the same salt used for the record leaf.
To replay a fork, send the original request including its feed key under the original principal and retry key.
`REPLAY_ONLY` recovers the receipt if the child has sealed its birth, and returns `Unavailable` for an admitted request still awaiting a birth seal.
Replay leaves an unborn or parked child in its current state.

To check a selection, send the child database id to `rtdb.adapter.v1.fork_filter_opening` on a node serving the child's pool.
A feed grant must cover the child's immutable feed key, or the caller must have current read access to the child.
A serving workload grant needs `AdapterRead` for the child and its current writer epoch.
Verify the child's signed birth header, then check the opening against its filter digest as `SHA-256("rtdb/fork-filter/v1\0" || salt || canonical_filter)`.
The opening uses the canonical `ForkFilter::split_bytes` encoding described in the adapter proto.
The opening is available while the original birth record is retained and its per-record key can decrypt it.
After puncture or segment retirement, the exchange returns the definite `CutUnsealable` refusal.
The retained evidence still verifies the birth and keeps the filter digest hiding.

## Watch sessions

Open one bidirectional `rtdb.adapter.v1.watch_session` exchange per process and pool, with `x-rtdb-watch-session: 1` and the client's TLS certificate.
Keep the request side open and send Subscribe, PoolFeed and Unsubscribe commands on that exchange.
Each new registration uses an increasing subscription ID.
A registration can supply a certificate-bound capability chain scoped to its database or feed intervals.
An empty chain uses the feed grant supplied when the session opened.
Each reply carries its subscription ID.
Unsubscribe releases that registration while other subscriptions continue on the exchange.
The session uses its own 64 MiB ceiling within the node's shared 256 MiB watch budget and consumes no unary call permit.
A subscription the watch-session memory budget cannot admit or sustain receives a definite `Overloaded{WATCH_SESSION_BYTES}` refusal for that subscription ID while the session and its other registrations continue.

### Pool feed

Send a `pool_feed` command with a `PoolWatchRequest` selection, its starting `position` and any held database cursors.
Group owned intervals into selections of at most `MAX_FEED_INTERVALS` intervals each.
A registration returns `subscribed` and streams `PoolWatchReply` messages in the session's `pool_feed` reply arm.
The registration drains available pages and then waits for a range notification or a five-second liveness recheck.
The server advances the position and keeps the latest database cursors in session memory.
An empty page can carry an advanced position.
Save each processed page's position and database cursors for reconnection.
A refusal ends that registration.
Handle `CursorExpired` with the same interval recovery as for a unary pool watch, then register again with a fresh subscription ID.
Waiting for range changes leaves databases eligible to park.

#### Row-prefix selection

`PoolWatchRequest.row_selections` selects physical row prefixes (`RowFeedSelection{key_space, prefix, table?}`), capped at `Capabilities.max_row_selections` (64).
`PoolWatchRequest.database_id` optionally narrows a row-prefix selection to one database.
`rtdb.adapter.v1.feed_position` binds the same `row_selections` and optional `database_id` into `PoolWatchPosition`.
Row-prefix selections ride the watch session's `pool_feed` arm (and unary `pool_watch`), never `SubscribeRequest`.
Pages carry ordered `RowChange` entries (`PoolWatchPage.row_changes`), with `snapshot_reset` and `snapshot_complete` marking selected prefix snapshots.
A cold start (`position` absent) or `CursorExpired` (or an in-place restore or erase in the inspected window) returns a selected prefix snapshot with its continuation `position`; multi-page snapshots resume through `PoolWatchPosition.row_snapshot`.
A fork keeps the physical row key under the child database ID.
Custody and erase masking apply before prefix filtering so a masked row is never revealed by presence, absence, delete markers, or snapshot pagination.
Idle row-prefix watches and snapshot/delta reads leave parked databases parked.

### Per-database subscriptions

Each Subscribe command names the database ID and its exclusive starting cut.
The subscription reuses the pool feed and requires a version 8 feed grant that covers the database's birth key.
The node registers each subscription in memory against the database's notifier shard.
Publication wakes subscriptions for the changed database.
A relay reconnect or gap wakes the shard's registered subscriptions to catch up from their own cursors.
The subscription reads the birth key's head shard directly and follows the keepers named by the database's segment evidence.
After a database parks and the subscriber catches up, only the head shard is needed until a writer opens a new segment.
Each event includes its database id.
Changed reports a committed cut, Rescoped reports new serving coordinates, Ended reports termination, and Rescan reports that the stream cannot continue from its cursor.
Keep the latest resume cursor after processing the event and supply it on reconnection with the last processed cut.
The server retains no durable subscriber state and a subscription leaves an idle database eligible to park.


### Row deadlines

An adapter Submit can edit a deadline on a physical byte row in the same append as its row mutations.
The retained Submit receipt carries the event identity and edit generation for each armed deadline.
A move or cancellation names the event currently in that slot.
Deleting a row in Submit clears its slots at the deletion cut.

The pool due runner advances a slot from Armed to FiredPending without waking the database, deferring due firings while a suspension holds until Resume clears it.
Incremental row feeds carry signed RowDue events on their head-shard continuations.
A prefix snapshot includes pending events for each visible selected row.
The signed ticket binds the serving epoch, table, row key, purpose, deadline, and event identity and generation.

The unary Exact pending row due read serves the fired index in witnessed firing order, breaking ties by event identity, and while a database is suspended also includes armed slots whose original due time has reached keeper-witnessed time without advancing the head.
It applies erase and custody masking and supports an optional half-open key range and table selection.
A continuation resumes after the last event on its page at the same fired index root and cut.
A changed live cut or index root expires that continuation so the consumer can restart from the current pending view.
A sealed database serves the frozen fired index at the terminal cut and marks the page terminal during its retention hold.

Row-deadline slots live in the folded state and rewind with their rows on an in-place restore (rtdb-8c):
a deadline armed above the restore cap is gone;
a deadline disarmed or moved above the cap returns as it was at the cap;
a deadline that fired above the cap (whose `RowDueEvent` was already published) returns armed and fires again with a new `event_id` derived from the restore marker, because the earlier firing was undone with its history;
the cell's due timer registers outside the fold are reconciled to the restored fold and no stale `FiredPending` entry survives.
Both `pool_watch` (`PoolWatchLifecycle` `RESTORED`, or `PoolWatchPage.snapshot_reset` on row-prefix streams) and `pending_row_dues` (`PendingRowDuesReply.restored` for a continuation predating the restore, and `PendingRowDuesPage.last_restore` on every post-restore page) report the restore discontinuity before any re-fired due so consumers can distinguish a re-fired deadline from an original firing.
