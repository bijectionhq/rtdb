# The database interface and its hosted client

`rtdb-client-api` declares `Database`, what a caller can ask of one RTDB database.
`rtdb-embedded` answers it with `Session`, from a directory of the process.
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
| `changes` | Waits for a commit after the cursor, and returns the first page that follows it, in whole commits. |
| `pin`, `unpin` | Hold the history after a version, until a time, under a name of the caller's choice. |
| `raise_floor` | Gives up the history below a version, as far as nothing keeps it, and names what kept it. |
| `retire_scope` | Closes the erasure units that a set of rows was written under. No later read returns such a row, and no later write uses such a unit. |

`settle` and `retire_scope` are written once, over `submit`, so they cannot differ between the two.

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

### Where a feed ends

A page never leaves something out without saying so.
`Restored` says that a restore undid the span in which the cursor lies: drop what came after `cap`, and go on from `at`.
`Expired` says that no page can tell of everything after the cursor: read again, at `at_least` or later, and go on from the cut of that read.

### Where the two differ

- The embedded database works on the caller's thread. The hosted one needs a Tokio runtime.
- A pin of the embedded database has its own terms, and a cell applies the terms of its configuration.
- A continuation is read only by the database that gave it.

## What the hosted client does

It holds no clock and no randomness of its own.
`Effects` brings both, as ports of `bijection-effects`.
No object of it spawns a task. The work of a call is done while its caller waits, and stops when the caller does.
The connections are the exception, which tonic drives on the runtime.

### Connections

`Connections` is what a process has to one cell, and all its databases there share it.
Calls take turns over eight HTTP/2 connections.
Feeds have four of their own, because a feed holds a stream for as long as it is followed.
A cell is reached over TLS with the certificate of the caller. Without TLS only a loopback address is accepted.

A request names its database by its id, and the router of the cell finds the pool ([the boundary](bijection-boundary-endgame.md)).
The host configures no pool, and reads no route and no pool envelope.
Of a `Moved` the client keeps only the highest route generation, and sends it with each later request, so that the router passes over a route that it cached before the move.
A database that the cell does not have, and one in a pool that the client's certificate does not grant, are refused alike.

### Second copies

A read at an exact cut that records nothing has one answer wherever it is served, so it can be asked for twice.
The second copy goes out on another connection once the first takes longer than the recent p95, which a DDSketch keeps to within one percent.
The delay stays between 1 ms and 25 ms.
Each finished read earns a twentieth of a copy, up to ten, and at most ten copies are in flight.
A slow cell therefore gets at most a twentieth more reads, and not twice as many.
The first answer wins, and a judgement of the request, such as a refusal of its scope, is never hidden behind the other copy.

Adapters use `ExactReads::exchange` with their own clock and response classifier. A simulated host can supply a
wait that never finishes. Only a served answer earns budget. A final refusal cannot be hidden behind another copy.

### The order of submissions

Each submission reserves its retry identity and the rows its guards, conditions and operations name in either arm.
A range or family holds the table. An indexed selector also holds its membership registry, even for an empty answer.
A fence, opaque evidence without a known scope or an operation of unknown reach holds the database.
Two submissions of one handle whose footprints meet are sent one after the other, in the order in which they were made.
All others are in flight together, up to 64.
A guard counts as a write, and an operation that names no row, such as an erase, meets everything.
A footprint can be wider than the truth, which costs time, and is never narrower.

An adapter can use the same `SubmissionQueue` before encoding an order by projecting its `SubmissionFootprint`.
It holds a `SubmissionTurn` through the answer, including a staged publication. Cancelling a queued or active turn
releases its place. The queue controls local dispatch only. The database still decides admission and deduplication.

A repeat keeps its place, so a later submission never overtakes an earlier one that is still being settled.
The order is that of the first poll, and ends at the handle: two handles, or another process, are ordered by the database alone.

The adapter uses `AppendMode::Submission.limits(expects_epochs)` for the whole request. An epoch premise
or a publication part takes the smaller indivisible envelope. The meter also checks erases across both arms
against that envelope and charges the reserved lease and framing before the first send.

The standalone hosted handle sends inline `Submit`. Adapters that also support staged publication use
`typed::publication::plan` and `evidence::publication::StagingTranscript`. A stage or renewal must echo its lease.
An exact retry can encounter a longer remote prefix. In that case the transcript withholds both Publish and
Abandon until its own ordered acknowledgements reproduce the manifest. A renewal can revoke that authority
but cannot restore it. The caller schedules lease refreshes and retains custody of an unanswered publication.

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

The client keeps up to 16 open feeds between two calls of their followers, each at the cursor that it reached.
A call goes on with the feed that stands at its cursor, or opens one.
A page that does not start at the cursor is a gap. The feed is dropped and another one is opened at the cursor, so the caller sees neither a gap nor a page twice.
A page that states a loss becomes `Expired`.

### What it does not check

The client trusts the server that TLS authenticated.
It checks that a reply names its database, its cut and its cursor, and does not verify the signatures of certificates and seals.
A caller that needs evidence for a third party reads it through `rtdb-adapter-api::evidence`.

## What may depend on what

`rtdb-client-api` is Foundation, and depends on `rtdb-typed`, `rtdb-history` and `rtdb-value`.
`rtdb-client` is a protocol client.
`rtdb-embedded` and `rtdb-ffi` never depend on `rtdb-client`, `tonic` or `hyper`, under any dependency kind; `tools/crate-graph/ideal.py` forbids each edge.
`rtdb-ffi` still reaches tonic through `rtdb-adapter-api` and `rtdb-host`, and `rtdb-embedded` still reaches `h2` and `rustls` through Logkeeper's network client.
Neither is new.

## What is still open

- Bijection has its own hosted client and does not use this one yet.
- No test runs both implementations through one suite against a cell. The hosted one is tested only in its parts.
