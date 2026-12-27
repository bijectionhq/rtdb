# The database interface and its hosted client

`rtdb-client-api` declares `Database`, what a caller can ask of one RTDB database.
`rtdb-embedded` answers it with `EmbeddedDatabase`, from a directory of the process, once `EmbeddedDatabase::bind` has put it under an authority.
`rtdb-client` answers it with `HostedDatabase`, from a cell over `rtdb.data.v1`.
An application is written against the interface and chooses the database when it starts.

Spec: [transaction.allium](../../spec/transaction.allium).
Nothing here is compiled, tested or proved yet; `VERIFY-DEBT.md` lists what is owed.

## What both promise

A handle is bound to one database and one authority when it is made, so no call names either.

| Call | Promise |
| --- | --- |
| `submit` | Decides one request. The decision is durable before it is returned, and the same request again gets the same decision. |
| `settle` | Finds out what became of a request whose answer was lost, and closes its key if nothing did. |
| `read` | Answers every ask at one cut: the head, an exact version, or a version and whatever is newer. |
| `query_join` | Joins two to eight tables at one cut inside the database, and answers with rows or with groups. |
| `read_view` | What a maintained sum, set of distinct values or top k holds for one scope at one cut. |
| `changes` | Waits for a commit after the cursor, and returns the first page that follows it, in whole commits. |
| `pin`, `unpin` | Hold the history after a version, until a time, under a name of the caller's choice. |
| `retained_floor` | The oldest version that can still be read and followed. A cursor below it has expired. |
| `raise_floor` | Gives up the history below a version, as far as nothing keeps it, and names what kept it. |
| `retire_scope` | Closes the erasure units that a set of rows was written under. No later read returns such a row, and no later write uses such a unit. |
| `witnessed_time` | A time that has passed for certain, by the keepers of the log and by no clock of the caller. |
| `apply_schema` | Takes every table of a schema to its definition, builds the indexes that this needs, and returns once all of them stand. |
| `schema_status` | How far each table of a schema is. It changes nothing. |

`settle`, `retire_scope`, `read_view` and the schema calls are written once, over the other calls, so they cannot differ between the two.

### Applying a schema

`apply_schema` replaces a loop that each application had to write around `Define`, `PrepareIndex` and `Describe`.
It is written once, in `rtdb_client_api::schema`, over the other calls. A host adds only its randomness and its way to wait.

It looks at each table in turn, and asks for the definition.
Where the database answers that an index is still missing, it prepares the index under a lease of ten minutes, takes the lease again when less than five are left, and asks again once the index is whole.
All tables are taken forward in the same round, so their builds go on side by side.
The database alone judges each step, by its own time.

The owner of a lease is the digest of the definition that it prepares.
A process that starts again, and a second one with the same schema, therefore go on with the same build.
A preparation of another definition under the same index name is waited for until its lease ends.

A schema is declared and not merged: an index that a definition leaves out goes away, so applying an older schema takes back a newer one.
A table that the schema does not name is left alone.
A table that stands is not defined again, because each definition ends the preparations of others on that table.
The one exception is a definition with a label column, which `Describe` does not show. It is sent at each call, after the preparations of others have ended.

| Error | What it says |
| --- | --- |
| `Refused` | The database refused a step for good, for example because the change would discard stored values. |
| `Blocked` | A stored row can be in no build of the index. Change the row and apply the schema again. |
| `Unbuilt` | The host builds nothing beside its calls, and the table waits for a build. Only a new bound over a table with rows does so in an embedded database. |
| `Database` | The database gave no answer for eight calls in a row. |
| `Unsettled` | A step can still be applied, for up to an hour. Apply the same schema before another one. |

The handle needs authority over the whole database, as `Describe` does.
The hosted client looks again after 100 ms and at most every 5 s.

### What became of a submission

`Decision` is an answer of the database, and `SubmitError` says why there is none.

| Answer | What the caller knows |
| --- | --- |
| `Applied` | The batch is durable at the version it names. |
| `Validated` | The request writes nothing. Its key is still free. |
| `Refused`, `recorded` | Nothing was applied, and nothing ever will be under this key. |
| `Refused`, not `recorded` | Nothing was applied by this call. |
| `NotApplied` | No send of this call applied anything. |
| `Unknown` | It may have been applied, or may still be. Send it again under its key, or settle it. |
| `Forgotten` | The key is decided or past its horizon, and nobody says how any more. |

A future that is dropped ends the wait only.
A submission that was dropped is `Unknown`.

### What a read can hold a page to

`ReadRequest::expect_versions` names table versions that must be in force at the cut of the page.
A hit tells every one of them in `ReadPage::versions`, in the order of the expectation.
A miss reads no row and fails with an anomaly from which `VersionMismatch::of_anomaly` gives the difference back.
An entry without a version is only observed.
A page leaves its versions out only for a read that checks none, where the history of the versions no longer reaches back to the cut.

`ReadRequest::verify` fails the read unless the record at the cut was verified, and `ReadPage::verified` then holds a `VerifiedCut`.
`Verify::Record` takes the record of any writer that the handle believes, and `Verify::Certified` only that of a writer that a cell certified.

### Joins

`query_join` takes a `JoinRequest` and answers with a `JoinedPage`. The database runs the join, so no caller pages through a table to put pairs together.

A join has a base and one to seven steps. Each step joins one table to a table before it by one to eight equal columns, as `Inner`, `Left`, `Semi` or `Anti`, and a null equals nothing.
It answers with columns of the pairs, or with groups and their counts, sums, least and greatest values. Groups without a measure are the distinct keys.
Every table is read at the cut of the page and under the authority of the handle, so a join shows no row that a read of its table would not show.
An expired row that no sweep has removed yet is joined, as a read returns it. Name `_expires` in the filter of a table to leave such rows out.

The rows go by the order of the request and then by the whole row.
A page ends at the limit, which is at most 4096 rows, or at 8 MiB, and then says `more`. The next page names the cut of the first and skips the rows that the caller has.
Each page runs the join again, so a caller that wants all of a large join asks for groups or for a high limit.

Every table but the base is read whole and held while the join runs. What a join holds is at most 64 MiB, and one that needs more is refused for good, as a request over a memory limit.
Put the largest table first, and give each other table a filter. A join uses no index of a step's column and takes no condition that compares two tables beside its keys.
A page of a join carries no observation, so no submission can be guarded by it, and it has no form for a speculative read.

### Scans as Arrow

`AnalyticalReader` answers the rows of one table as Arrow, a page at a time, and every implementation of `Database` answers it too.
`read_arrow_stream` reads all pages of an `ArrowScan` in the order of their primary keys.
Every page is read at the same cut, so a long scan is one answer, and a caller that lost the stream gets the same rows by starting it again.
Both databases answer with the same columns, built by the same code, and tell the commit time of each version where the scan asks for it.
A cursor must lie beyond the last one, even where the page holds no row.
Where a page is refused for its size, the stream asks again at the same cursor for half as many rows.

`ArrowPage::mark` is the newest version of the erasure state that the page depends on.
It is opaque, and only its order says something. `None` says that the database looked up to the cut and found none.

### Maintained views

A `ViewDef` names a view of one table, the columns whose values tell its scopes apart, and what it keeps for each scope.
`TableSchema::with_views` declares it as an index of the table, and `apply_schema` builds it. `read_view` reads one scope of it.

| View | Kept by | A read costs | It holds |
| --- | --- | --- | --- |
| `Sum` | `IndexKind::Total` | one group | The number of the rows and the sum of each column, without the rows that have expired at the cut. |
| `Distinct` | `IndexKind::Ordered` over the scope and the columns | one step for each different value, and not for each row | Each value and the number of its rows. |
| `TopK` | `IndexKind::Ordered` over the scope and the order | the rows that it returns | The first rows, whole. |

The database derives an index in the commit that changes the rows. A view is therefore as durable as its rows, and it stands at every cut at which they can be read, also after a restart.
`Distinct` and `TopK` hold an expired row until a sweep removes it.
A top k goes by all its columns in one direction, and then by the id in the same direction. It keeps no fewer rows than the table has, so the same index serves another k.
A sum is of `Int64` or decimal columns, in units of the last digit that the column keeps. A top k that takes more than one page is finished at the cut of the first.
A table that does not keep the view is refused, and is never read row by row instead. A view has no filter of its own and joins nothing.

### What a handle of evidence says

`VerifiedCut` and `CommitReceipt` hold what the client found when it verified a reply.
They carry no segment, seal, frame or key, so a caller names no type of the proof.

| Handle | What was verified | What is still the word of the server |
| --- | --- | --- |
| `VerifiedCut` | The writer of this database made the record at the cut. `writer` says whether a cell certified it or it is the database of the process. `is_committed` says whether a signature also shows that the cut was committed. | The rows, that none is missing, and the time of a record that signs none. |
| `CommitReceipt` | A certified writer signed that this request of this owner was decided as the answer says, at this cut. `is_committed` is false only for a repeated answer whose proof of commit is gone. | The details of a refusal beyond its class. |

`Applied` and a recorded `Refused` have a receipt if the client verifies. Every other answer has no record, and so no receipt.

The digest in a `VerifiedCut` names the record, so two handles at one cut of one database can be compared.
`CutRecord::Birth` is told at the cut where a fork began, and is the record of its birth. `CutRecord::Frame` at the marker of a restore names the cut that the restore went back to.

### Where a feed ends

A page never leaves something out without saying so.
It names the cursor that it follows, `after`, and the cut that it reaches, `through`, so a caller that keeps pages can show that none is missing between two of them.
`Restored` says that a restore undid the span in which the cursor lies: drop what came after `cap`, and go on from `at`. A read at `at` that verifies gives the record of the restore.
`Expired` says that no page can tell of everything after the cursor: read again, at `at_least` or later, and go on from the cut of that read.

### Where the two differ

- The embedded database works on the caller's thread. The hosted one needs a Tokio runtime.
- A pin of the embedded database has its own terms, and a cell applies the terms of its configuration.
- A continuation is read only by the database that gave it.
- The embedded database has no certified writer. It refuses `Verify::Certified` as unsupported, and its decisions have no receipt.
  It answers `Verify::Record` from its own log. Such a digest is made under the key of the database: it shows that two answers of the database agree, and proves nothing to anyone else.
- The hosted client answers `Verify::Record` as it does `Verify::Certified`, and refuses both without an authority over the writers.
- A cell tells `retained_floor` only to an authority that reads the footprint of the database.
- `EmbeddedDatabase` answers the interface for a standalone database. The registered and the linked ones keep the interface of their host's projection, so a fork or a restore reaches a handle only through the family of `rtdb-typed-memory`.

## What the hosted client does

It holds no clock and no randomness of its own.
`Effects` brings both, as ports of `logkeeper-effects`.
No object of it spawns a task. The work of a call is done while its caller waits, and stops when the caller does.
The connections are the exception, which tonic drives on the runtime over the network of the `Origin`.

### Connections

`Connections` is what a process has to one cell, and all its databases there share it.
`Connections::connect` builds the TCP transport and host effects from the HTTPS endpoint, installation anchors and optional client identity.
`Connections::new` accepts a network and effects supplied by the caller through its origin and clock configuration.
`HandleEvidence::account` binds receipts to a name and account incarnation.
`HandleEvidence::member` binds them to a cell and stable member digest across signing key rotations.
Calls take turns over eight HTTP/2 connections.
Feeds have four of their own, because a feed holds a stream for as long as it is followed.
A cell is reached over TLS with the certificate of the caller. Without TLS only a loopback address is accepted.
An `Origin` names the network that carries it: `TcpNetwork` in a process, and `MemoryNetwork` or a faulty one in a test.
`rtdb_outbound::grpc` opens the connections and owns their bounds.

A request names its database by its id, and the router of the cell finds the pool ([the boundary](bijection-boundary-endgame.md)).
The client reads no pool envelope, and asks for the route only to learn which pool seals the evidence of a database.
`DatabaseSession` owns the highest generation and bounded retries of an ordinary exact read for both clients.
Session state, watch registration, head fences and restore walks stay inside the client.
The client API owns the public retention results and pin choices.
The hosted and embedded handles both implement `CommitProver`.
A saved proof is data until the verifier checks its kind, database, version and writer.
`submit_hedged` holds one pipeline turn across both sends of the keyed order and charges a separate copy budget.
Only an answer that settles the key can win while another send is outstanding.
Of a `Moved` the client keeps only the highest route generation, and sends it with each later request, so that the router passes over a route that it cached before the move.
A database that the cell does not have, and one in a pool that the client's certificate does not grant, are refused alike.

### Administration

`AdminClient` gives the orders of `rtdb.admin.v1` for one account: create, fork, suspend, resume, restore and delete.
The SDK keeps `rtdb.cell.v1` private.
`AdminClient::apply_assignment` sends capability-authorized placement orders to a named pool and checks birth, discard and terminal evidence.
`AdminClient::grant_roots` uses operator connections to read and publish typed rules, rotate roots and fetch a pool key.
`grants` signs root leaves, delegations, narrowed leaves and root rotations.
A delegated parent can also supply `narrow_read_token`.

An order to create goes to the pool that the host configured as its entry.
Every other order names its database by its id, as a read does, and the router of the cell finds the pool.
The account is proved by the certificate of the connection or by a password. A capability authorizes assignment separately from account administration.

`failover_region` is the exception to both. It carries every order about a lost cell: read what can be taken over, take databases over into this one, and record that the lost cell is destroyed ([storage.md](storage.md)). Only an operator can give one.
So the connections of that client lead to the operator listener of the cell's Control, under the certificate of an operator. A pool does not have the call.
It has no patience of its own, because the images of the databases are read meanwhile. HTTP/2 pings end a send whose connection is gone.
`AdminClient::failover_region` gives the order to take databases over, and no other yet.
It verifies the certificate under the key of Control in the trust anchors of the replacement cell before it returns, and refuses the order where they name none ([what it verifies](#what-it-verifies)).

Every order can be given again as it was and gets the first answer, so the client repeats it like a call that has the same effect however often it is sent.
A create and a delete are told apart by their database, and the others by an `OrderKey`, which begins with its time and which RTDB forgets about a day after it.
The caller writes the key down first, because only that key finds out what became of an order whose client is gone.
An error says whether any send of the order may have had an effect.

A suspension is kept as it was answered: a resume and a delete are ordered over it.
A restore needs none. It is one order that stops the database, restores it and lets it serve again, and names the head that the caller judged.
A delete also carries the statement of the owner that the data may go, and with `cascade_forks` it ends every fork of the database under that one statement.
A restore carries no statement about holds.
An answer about another database, name or key is not an answer.

### Narrowed tokens

`narrow_read_token` turns the capability of a delegate into a token for the reads of one database.
The token names the labels whose rows it may see, as bytes without a meaning to RTDB, and the key that its holder proves.
It ends at the deadline of the grant, with its parent, or after 270 s, whichever is first.
A cell admits no leaf that lives longer than 300 s, and the last 30 s are left for a pool whose clock is behind.
`rtdb-trust` alone encodes and signs the chain. It refuses a grant that the capability does not cover, and the cell verifies the whole chain again.
A read that outlives its token takes the next one from its `Credentials`, which are asked before every call.

### What a handle is bound to

`Binding` narrows who may answer. Both of its parts are optional.

- `pool` is the pool whose signer the caller admitted. The router refuses the call if the database is in another pool, so no answer comes from under another signer. After a move the caller admits the new signer and makes a new handle.
- `writer_epoch` is the one writer that may answer. Submissions, reads, feeds and raised floors carry it, and another writer refuses them. The requests of a pin have no such field, so a pin goes to whichever writer serves.

### Capabilities

The client and the cell agree on the names of features, and never on builds.
`HostedConfig::requires` lists what the caller relies on. Every call carries the list in `x-rtdb-require`, feeds included.
Each process that relays or serves the call judges it and refuses before the work, so a reconnect cannot bring an answer from a process that lacks a feature.
`HostedDatabase::capabilities` asks a cell what it has, and `Capabilities::missing` compares, so that a host can say at its start what is absent.
That answer speaks of one process at one time. Only the names on the call itself hold the process that serves it.
The client reads neither `Capabilities.revision` nor the Logkeeper revision.

The same answer tells what the caller may do. `HostedDatabase::caller` asks for the capability of a handle, and `AdminClient::caller` for an account.
A host that needs certain rights compares `EffectiveCapabilities` with them at its start and does not serve without them, because a read under too narrow a scope leaves rows out without an error.
`DatabaseGrant::gives_everywhere` is that comparison: all the rights, at every place.
An answer without its caller, or with a right that the client does not know, is unreadable and never counts as a grant.

### Second copies

A read at an exact cut that records nothing has one answer wherever it is served, so it can be asked for twice.
The second copy goes out on another connection once the first takes longer than the recent p95, which a DDSketch keeps to within one percent.
The delay stays between 1 ms and 25 ms.
Each finished read earns a twentieth of a copy, up to ten, and at most ten copies are in flight.
A slow cell therefore gets at most a twentieth more reads, and not twice as many.
The first answer wins, and a judgement of the request, such as a refusal of its scope, is never hidden behind the other copy.

Adapters use `ExactReads::exchange` with their own clock and response classifier. A simulated host can supply a
wait that never finishes. Only a served answer earns budget. A final refusal cannot be hidden behind another copy.

### Rows as Arrow

`HostedDatabase` passes on the Arrow of the cell without making rows of it.
The [interface](#scans-as-arrow) is the same for the embedded database.

The hosted reader bounds a reply to 64 MiB on the wire and 128 MiB decoded, before it decodes it.
A page must name the database and the position that were asked for, hold one witnessed answer without a ranking, and state the custody of its keys up to that position, which each of its footprints repeats.
Its cursor must lie beyond the last one, even where the page holds no row.
`ReadStatus` gives a refusal the same meaning on Flight SQL and on `Data.Read`, for a proxy between the two.

### The order of submissions

Each submission reserves its retry identity and the rows its guards, conditions and operations name in either arm.
A range or family holds the table. An indexed selector also holds its membership registry, even for an empty answer.
A fence, opaque evidence without a known scope or an operation of unknown reach holds the database.
Two submissions of one handle whose footprints meet are sent one after the other, in the order in which they were made.
All others are in flight together, up to 64.
A guard counts as a write, and an operation that names no row, such as an erase, meets everything.
A footprint can be wider than the truth, which costs time, and is never narrower.

The database session holds one submission queue. An adapter enters it before encoding an order by projecting its `SubmissionFootprint`.
It holds a `SubmissionTurn` through the answer. Cancelling a queued or active turn
releases its place. The queue controls local dispatch only. The database still decides admission and deduplication.

A repeat keeps its place, so a later submission never overtakes an earlier one that is still being settled.
The order is that of the first poll, and ends at the handle: two handles, or another process, are ordered by the database alone.

The adapter uses `typed::append::limits(expects_versions)` for the whole request. An epoch premise
takes the smaller indivisible envelope. The meter also checks erases across both arms
against that envelope and charges the reserved lease and framing before the first send.

Every handle and every adapter sends a batch as one `Submit`. No call stages a part of one.

For one hosted request, [`typed::submit_stream::Exchange`](../../rust/crates/adapter-api/src/typed/submit_stream.rs) admits at most one advisory decision and exactly one terminal reply.
It waits for a clean end before exposing that reply.
A progress notice must advance the supplied floor in the requested generation.
The terminal position must agree, except for a definite withdrawal or end of generation.
A refusal can settle a prior send only with a positive, timed cut of the same database, a recordable reason and the evidence envelope.
The [retry fingerprint](../../rust/crates/tx/src/adapter/fingerprint.rs) binds the window, so a replay compares its recorded time with the original request bounds, even long after that window has closed.
A recorded late refusal must be at or beyond the exclusive upper bound.
An in-process caller can leave a refusal without a signed commitment.
If a hosted reply carries that refusal, the missing opening leaves the hosted outcome unknown.
A missing commit field alone is permitted because an empty commit proof uses the seal itself.
Uncertain transport, malformed evidence and a second reply leave a lost send unresolved.
These are protocol checks under the authenticated server assumption.
Independent writer evidence is a further check ([below](#what-it-verifies)).

`HostedDatabase::submit_phased` is `submit` with two additions for a speculative caller.
`basis` is the position and the generation of the speculative read that the request stands on. The writer decides the request in that generation after that position, or refuses it.
`progress` is told the place of the request in the order before it is durable, at most once in each send, and again if a send is repeated.
That place can still be withdrawn. Only the returned decision stands.

### Pools

`rtdb_domain::pool` owns the route hint, public capacity snapshot and roster. A complete directory listing
replaces the live rows together. An omitted pool that previously had a row stops serving locally, including
when a commissioned entry underlies that row. The refresh deadline is the first stale instant.

The operator supplies commissioned labels, grant limits, order authorization, live route obligations and signed
receipts. A permanent mark suppresses capacity and calls for reconciliation when the directory lags. An empty
scan can prompt a fresh retirement request. Only the atomic retirement receipt authorizes teardown.

### Retries

A call is sent at most four times, with a random pause of up to 20, 40 and 80 ms, or the longer one that the server asks for.
Each send has the patience that the host configured.

Every call but `submit` has the same effect however often it is sent, so it is repeated wherever the refusal can pass.
A read at a cut that is not there yet is not: its caller knows how long it is worth waiting for.
A submission is repeated as it was, under its key.
Once one send has no answer, the client answers only with a decision of the key itself, and otherwise with `Unknown`.
It never settles a key on its own, because `settle` closes it for good.

### Feeds

A [registration window](../../rust/crates/client/src/window.rs) tracks each issued interest at the original cursor.
Only a complete set admits a page. A late registration requires another opening.
A broken feed can reuse its cursor under the same bounded pause policy as a call.
Ten seconds of continuous service reset that budget. A finite window keeps its original deadline across attempts.
The [watch rules](../../rust/crates/client/src/watch.rs) decide which registrations a shared stream may keep, replace or resume.
A host that multiplexes credentials supplies its own authenticated streams and active tasks.

The client keeps up to 16 open feeds between two calls of their followers, each at the cursor that it reached.
A call goes on with the feed that stands at its cursor, or opens one.
A page that does not start at the cursor is a gap. The feed is dropped and another one is opened at the cursor, so the caller sees neither a gap nor a page twice.
A page that states a loss becomes `Expired`.
An authority that lapses breaks the feed, and the next one takes a fresh token from the `Credentials`.

### Interests

A process that follows much of one database shares one feed for all of it.
`InterestHub` registers each selection once, however many readers follow it.
`Follower` reads the commits of one selection, and `Subscription` waits for a change of any of several and names those that changed.
`wake_within` gathers what else changes in a short time after the first change, so that one read answers all of it.

No task drives the feed. One of the followers that wait does, for all of them, and gives the turn to the next one when its own wait ends.
A wait that is dropped loses nothing.
A wait that is kept and not polled can hold up the others, so a caller polls it or drops it.

| What happens | What a follower sees |
| --- | --- |
| Its cursor lies before what the feed tells of the selection | It reads the gap with `Database::changes`, and joins after that. |
| It reads slowly | The hub keeps up to 256 commits of a selection for it, and 32 MiB for all selections together. The rest is a gap. |
| The feed breaks | Nothing. The next one opens where the last page ended, under the pauses of a call. |
| No feed opens in four sends | Every wait fails, and the next wait tries again. |
| A restore undid the cursor | `Restored`. It goes on from `at` by itself, and is registered again. |
| Nothing can tell what follows the cursor | `Expired`, until the reader has read again and says where it goes on. |
| The cell takes no more interests on the feed, or ends one of them | A feed of its own. The others stay. |

Only the followers that stood where the feed ended take its word for a restore or an expiry. Every other one asks about its own cursor.
A page counts for a selection only after the open feed has answered its registration.
A slow reader holds up neither the feed nor the others. Over 32 MiB the selection that holds the most lets go of its oldest commits, and its reader asks for them at its own pace.
At most 64 commands wait for an answer of the cell (`COMMANDS_IN_FLIGHT`). Each answer gives one credit back, and what was asked beyond them waits in the hub, at most one order for each selection.
The last follower of a selection ends its interest, and the last one of the hub ends the feed, so that an idle process holds no stream.

`rtdb-client-api` declares the stream as `InterestSource` and `InterestStream`, without a transport.
`InterestHub::apart` serves the same followers over a `Database` without such a stream, such as the embedded one, where each follower asks for its own changes.

### What it verifies

Without `HostedConfig::evidence` the client trusts the server that TLS authenticated.
It checks that a reply names its database, its cut and its cursor, and verifies no signature.

`HandleEvidence` holds the `CellTrustAnchors` and the owner under whose name the handle submits.
Both come from the installation, and never from a reply.

`CellTrustAnchors` names everything that a caller believes about one cell:

| Anchor | What it judges |
| --- | --- |
| The name of the cell | Everything. One CA can certify the writers of several cells. |
| `connection_ca_pem` | The connection, and evidence of this moment. |
| `evidence_cas_pem` | The writers of the records that the cell or the caller still keeps. It contains the CAs of today. |
| A `PoolKey` for each key that a pool had | What a pool states of its own work: purges, floors, raises and ends. No CA certifies the signer of a pool. |
| The key of Control | The takeover of a lost cell. |

Provision each current signer with `PoolKey::from_operator` from the authenticated `Operator.GrantRoots` answer for that pool.
Keep earlier keys in the evidence anchors when the pool changes its signer.
The client verifies against those anchors without consulting the routing directory.

With the anchors, each of these calls verifies its answer before it returns:

| Call | Conclusion | What the caller keeps |
| --- | --- | --- |
| A submission | `CommitReceipt` | |
| A read that asks to verify | `VerifiedCut` | |
| `HostedDatabase::erase_progress` | `VerifiedPurgeReceipt`, once it is purged | `PurgeReceipt` |
| `HostedDatabase::floor_inventory` | `VerifiedFloorInventory` | `FloorStatement` |
| `Database::retained_floor` and `raise_floor`, under a capability | Their plain answer | |
| `HostedDatabase::lineage` | `VerifiedLineage` | `LineageEnvelope` |
| `HostedDatabase::database_end` | `VerifiedDatabaseEnd` | `DatabaseEnd` |
| `AdminClient::failover_region` | `VerifiedRecoveryCertificate` | `RecoveryCertificate` |

What the caller keeps is an envelope: bytes that only RTDB reads, and that prove nothing by themselves.
`EvidenceVerifier::new(anchors)` reads one later. It asks no server and no clock, so it says that the statement was made, and not that it still holds.
No call names a frame, a segment, a seal or a certificate authority of RTDB or Logkeeper.

- Each submission keeps the digest of its request, and the reply is judged against it. A decision without a valid record is `Unknown`, and is not sent again on its own: the caller settles it.
- A key that is erased stays `Forgotten`. The position and any frame beside it are verified, and prove nothing of the request.
- A read that asks to verify also asks for the frame at the cut and for the signature over a committed prefix.
  The frame is mandatory. A follower holds no signature for a cut that the caller named and leaves it out, and then `is_committed` is false. A signature that is there and does not hold fails the read.
- An answer that does not hold under the key that the handle learned last is judged once more under the key of now, because the pool can have changed it.
- A pool seals nothing for a caller without a capability. `erase_progress` and `floor_inventory` need one. `retained_floor` and `raise_floor` verify the seal of their answer only for a caller that has one, and are the word of the server for any other.
- A purge receipt names the erase and not its units. A purge without attested key custody does not verify.
- An end carries the challenge that its call drew. A kept one can be old, and answer somebody else.
  It is no permission to delete: whoever deletes on it reads the end on the head of the database too, with credentials of its own.
- No restore is missing between two restores of a lineage. That the first one is the newest, that a restore was committed, and that the older ones are out of retention is the word of the server.
- Feeds and Arrow scans are not verified. Their pages carry evidence that the client does not open.

## Archives and replication

`rtdb-client-api::archive` is for the custodian of physical copies: a point-in-time archive, a replica, a published population.
It is private to that custodian. A reader of a copy gets neither its cursor nor its erasure units.

An `ArchiveSource` lends what a database holds at one cut, and an `ArchiveHandle` asks it.
The answer goes to a callback that runs while the source holds still, so what the callback publishes is still true when it is published.
The callback calls neither the source nor its handle again.

| Object | What it is |
| --- | --- |
| `ArchiveHandle` | Asks for a snapshot of a scope, for what follows a cursor, for the units that are erased by now, and for the revision of the erasures. |
| `ReplicationCursor` | Where a copy stands. It is opaque, and is stored beside the copy. |
| `ArchiveCatalog`, `ArchiveCut` | The order of the sealed objects of an archive, and one restorable point in it. |
| `ArchiveSink` | Where the host keeps those objects, each under its digest. |
| `ArchiveJournal` | The one private image of a derived copy. `publish` replaces it only while no unit of it is erased. |
| `ArchiveCustody` | Every copy that an erasure still has to reach, and what is owed to each. |
| `ArchiveError` | Why there was no answer. None of its reasons advances a copy. |

`ArchiveCatalog` hands out a new catalog only once the object that it names is stored.
`archive::register` is the conditional register that excludes two publications from each other.
`archive::provider` is for the crates that implement a source, and a custodian uses nothing in it.

Only an unrestricted authority reads an archive.

- The embedded database answers under its own lock. `DirectoryJournal` keeps the image of a copy in a directory of its own.

## The simulated database

`rtdb-sim` answers `Database` and `ArchiveSource` for the deterministic tests of a caller.
A suite needs `rtdb-sim` and `rtdb-client-api`, and no server crate of RTDB or Logkeeper.

`SimDatabase` is the embedded database over Logkeeper's simulated disk.
One seed decides its identity, its key, its random draws and every fault.
The log runs on one thread, and its waits end when nothing else is left to run, so no wait takes real time and the same calls take the same turns.

- `SimHandle` stands at the caller's end of a link, which can lose a request or an answer, delay it, or be cut. A lost call is `Unknown`, and a cut link applies nothing.
- `FaultController` sets the chances, crashes and restarts the machine, breaks the disk, and moves the clocks.
- `EffectTrace` tells each call with its end, the head after it and what it did to the disk. `divergence` finds where two runs of one seed part.

A crash goes through the disk: what was not synced may be lost, torn or reordered.
Expiry, deadlines and checkpoints run only in `SimDatabase::tend`, as they do in a host of the embedded database.

## Simulating a hosted cell

A hosted test links `rtdb-testkit` and `rtdb-client`.
Call `rtdb_testkit::run` from a synchronous test with a seed, a nonzero node count and an async closure.
The harness starts Control, a pool of serving nodes and six simulated keepers, waits for placement capacity and drains the hosts after the scenario.
Each endpoint supplies an `AdminClient` and opens a `HostedDatabase` with the simulated account and its evidence authority.
The clients use gRPC on a private memory network and authenticate by password.
A test can sever, delay and heal one client link, stop or restart a keeper, crash its unsynced tail, or fail disk writes.
The paused runtime advances the client, node and keeper clocks together.
See `rust/crates/testkit/tests/hosted.rs` for a two-node example.

## What may depend on what

`rtdb-client-api` is a wire contract. It depends on the Arrow arrays and on `rtdb-derivation`, `rtdb-effects`, `rtdb-frame-evidence`, `rtdb-history`, `rtdb-typed-model` and `rtdb-value`, and links no query execution.
Another repository links none of `rtdb-derivation`, `rtdb-frame-evidence` and `rtdb-history` ([internal crates](README.md#internal-crates)).
`rtdb-client` is a protocol client.
It uses Foundation, `rtdb-adapter-api` for the messages and codecs, `rtdb-trust` for the chain that `narrow_read_token` signs, `rtdb-identity` for the authority that certifies the writers of a cell, and the Arrow crates for scans.
`rtdb-embedded` and `rtdb-ffi` never link `rtdb-client`, `tonic` or `hyper`, directly or through another crate; `tools/crate-graph/ideal.py` refuses each.
Both still reach `h2` and `rustls` through Logkeeper's network client.

## What is still open

- Installation adapters that used the private session and channel types must switch to the hosted SDK.
- Bijection does not use `HostedDatabase` yet. Its adapter has to name features in the place of a set of builds before it meets a cell of this build.
- No `VerifiedCut`, `CommitReceipt`, purge receipt or lineage of the client is tested against signed replies. The verifier under each is, except for lineages of forks.
- Bijection still judges evidence through `rtdb-history` and `rtdb-identity`. It can leave both once it uses `rtdb_client::evidence`.
- The client reads neither the certified cut of a lost cell nor the recovery certificate of a database, and records no destroyed cell.
- Bijection's `store_interests` can be deleted once it follows through `InterestHub`. Its delay between the last follower and the end of an interest has no counterpart here: a reader that comes back at once registers again.
- The kept commits of a selection are bounded by their number and not by their bytes.
- An embedded database shares no feed among its followers.
- Bijection does not use the archive facade or `rtdb-sim` yet, and still pins `rtdb-derivation` and `rtdb-history`.
- `ArchiveHandle` does not end a copy that was never published, and does not maintain a population.
- No test runs both implementations through one suite against a cell. The hosted one is tested only in its parts.
