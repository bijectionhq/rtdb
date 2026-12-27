# Who may ask for what

## Peers

Each row is a call between two processes of a cell in which the sender names a principal, a tenant, a pool, a database or a time that the receiver then uses.
The threat is one compromised data node, or a process that was Control and is no longer.
A certificate says what a process is.
A live roster entry says that it is still that now.
Neither says for whom it acts.

The requests are the variants of `Request` in `rust/crates/cell/src/peer.rs`, unless a row names another protocol.
"Live" means a roster entry whose lease has not ended.

### From a data node to Control

| Call | What the sender names | What proves it | Finding |
|---|---|---|---|
| `CreatePlaced`, `AttachPlaced` | Principal, audience, order | The caller's signed capability chain, which Control verifies and binds to the order | Closed. Open: a node that holds the chain can withhold the order or repeat it for up to 300 s, and orders another birth within the pools that the chain covers ([proposal](placement-consent-proposal.md)). Control puts the database only into a covered pool |
| `CreateDatabase` | Pool, account, terms | The pool: certificate and live entry. The account and the terms: nothing | **Open.** The account is the node's word |
| `ReadReceiptBirth` | The caller and the retry key | Live entry. A caller with a chain: the chain, which Control verifies, and it takes the actor from it. An account: nothing | Closed for chains, except that a node holds the chain for up to 300 s. **Small, open** for accounts: a node that knows an account and its key learns the binding if the database is or ended in its own pool. Of a binding elsewhere it learns that the key can have been used |
| `BindReceiptBirth` | The caller, the retry key, the database | The same, and the chain covers the database. The database routes to the sender's pool; the feed key, the tenant's access, the horizon and revocations are checked | Closed for chains, with the same 300 s. **Open** for accounts: a node can bind an account's key, before the account uses it, to a database of its own pool that admits the account. The account's write under that key elsewhere is then answered as unknown |
| `ClaimRoute` | Name, database, whether the name is vacant | The pool: certificate and live entry. A name that another pool holds is refused | Small, open. A node can take a free name of the cell for a database of its own pool that no caller ordered |
| `SucceedRoute` | The lost database and its successor | The lost one is in the sender's pool, and that pool's register binds the successor | Sound |
| `DisposeRegisters` | The register key | The marker is of the sender's pool, and the head proves the drop | Sound |
| `RotateGrantRoot` | The rotation | The signatures of the rotation itself | Sound |
| `RegisterReceiptPolicy` | The clock bounds of a node | Certificate alone, because a node sends it before it publishes its entry | Small, open. The bounds join and never shrink, up to `MAX_CLOCK_BOUND_US`, so one node can delay collection in its pool for good |
| `ReclaimReceiptBirths` | A keeper time | Control's own clock bounds it from above (60 s, or the configured lag) | Closed upwards. It raises receipt floors alone, by up to that lag too early. See "Keeper time" |

#### Two gaps that stay open

| Gap | Who could do harm | What the harm is | What limits it | What it would cost to close |
|---|---|---|---|---|
| A process that was shown a chain can use it again until its leaf ends, at most 300 s | A compromised data node, for the chains of the clients that call it and with a live entry. The ingress of the cell, for the chains of all its clients. A former client of a node cannot, because the chain names the client's key | It orders what the chain allows, in the name of the client: a Create or an Attach under another id, and through the relay of its pool or through the ingress also reads, writes and a Drop | The rights, the cell, the pools and the databases of the chain. A leaf over one database and one act leaves nearly nothing. The client signs the leaf itself and can let it end sooner | The client signs each call, over the method, the digest of the request, the digest of the chain, a time and a nonce ([proposal](client-channel-binding-proposal.md)). That is one signature and one check for each call, a digest of each first message, a client key that can sign outside TLS, and two releases, because every client has to send it before RTDB can demand it. For orders alone, the statement of [signed consent](placement-consent-proposal.md) is enough and costs one signature for each order. Shorter leaves cost only more signatures of the client, and no change here |
| A node can bind a retry key to a database before the caller uses the key | A compromised data node with a live entry that knows the account and guesses or sees the key. For a caller with a chain it also needs that chain, within its 300 s | The caller's write under that key to another database is answered as unknown, or finds the receipt of the wrong database, until the key expires. Nothing is written or read in its name | The database has to be in the node's own pool and has to admit the account. A key that is random and sent only once is not known in advance, so the node needs a call that came to it | The key carries a proof of the caller: its signature over the key and the database. An account with a password or a token has no key to sign with, so it would first need one, as a chain has. Or Control asks the account's own provider for each first use of a key, which is one more round for each new key. For chains, the signed call of the row above closes it too |

The first gap is worth closing when an ingress carries clients that do not trust it.
The second one delays a write and never forges one, so it alone is no reason for a change of the wire.

### From Control to a data node

| Call | What the sender names | What proves it | Finding |
|---|---|---|---|
| `Act`, `Read` | Principal, database, order | Live entry of the Control process. An act reads it anew, a read reuses it no longer than its lease | Closed. The principal is Control's word, and Control judged it |
| `FenceRecovery`, `PartnerRecovery`, `PoolKek` | Pool, database, key | Live entry, read anew | Closed |
| `RootsRotated` | A version of the grant roots | Live entry, reused no longer than its lease | Closed. Before, a former Control could name the highest version and stop all admission |
| `AppendRoutes` | The pool | Live entry | Sound |
| `Maintenance.Apply` | Database, work | Live entry at the open and at each call | Sound |
| `Read` of the fork time, answered by the node | A keeper time | Control's own clock bounds it from above, and for a store admission from below too | Closed in the harmful direction. Small, open: a node can still delay a store admission. See "Keeper time" |

#### Keeper time

A node states keeper time in its own words, and the keepers' signatures stay with the node.
Logkeeper's `Witnessed` could go to Control: it carries the nonce and every signed answer, and `Witnessed::offline_bounds` checks it without the round.
We do not send it, for three reasons:

- It would prove the lower end only. A lower end stays true for ever, so an old answer does no harm there. Control sees no sign that the upper end is new: `Clock::witness` draws the nonce itself, so Control cannot give one.
- Control holds no trust anchors of the keepers today, and would need them and the retired list.
- What it would win is the lag of 60 s by which a node can raise a receipt floor too early. The store admission does not depend on it.

To close it, Logkeeper has to take a nonce from the caller of `Clock::witness`. Then Control sends one with `Read(ForkTime)` and the answer proves both ends.

### Between nodes

| Call | What the sender names | What proves it | Finding |
|---|---|---|---|
| `Act`, `Read` forwarded in a pool | Caller, the party of a suspension, the origin of a drop | Live entry of the same pool, for acts that follow the pool's writer. Never Create, a pool move or retirement, a declared loss, or the end of a quarantine | **Open.** The record can name somebody else. The effect stays in the pool, whose keys and log the sender holds anyway |
| `ShipRecoveryImage`, `RefreshParkRecovery` | Database, image | Live entry of the designated pool | Closed. Before, a certificate was enough |
| `SealHandoff` | The last writer | It must be the sender's own key, with a live entry | Sound |
| `ProbeKeys`, `Maintain`, `RunScopeJob` | Database | Live entry of the same pool | Sound |
| `ProbeKeepers` | Nothing | Live entry of the same pool | Small. The receiver rolls its own empty log, at most once a minute |
| `ArmDues` | Asker and family | Published membership, the share, and the receiver's own records | Sound |
| `KeepServedClaim` | Database, position | A reader of the pool with a live entry | Sound |
| `OpenServedClaims` | Nothing but its role | Certificate alone, because a reader that starts has no entry yet | Small. It only opens the receiver's own served log |
| `PeerPort.Mark` | Database, time | The same pool. A reader passes on its certificate | Small. It answers a time and nothing else |
| Adapter relay (`AdapterOpen`) | The client's proof, connection key and address | The proof is signed. The connection key and the address: the relaying node | **Open.** A node of the pool can use a proof that it was shown on another connection. TLS alone cannot close it. The client has to sign the call ([proposal](client-channel-binding-proposal.md)) |
| Family member page, descendant probe | Principal, request | The pool's signature over the whole chain, the actor and the digest of the request, and the chain is admitted again | Sound |
| Gossip (`rtdb-membership/4`) | A summary | It is only a hint, and the roster decides | Sound |
| Jobs (`rtdb-jobs/1`) | Database, root, erase ledgers | Certificate of the same pool, and the writer's live entry, read for each job and compared with its key | Closed. The database is the writer's word: a worker builds for every live writer of its pool, and the writer that takes the result checks it |
| Cache (`rtdb-cache/1`) | Object | Certificate of the same pool, and a live entry in the view that the process holds in memory | Closed, but for the seconds until a withdrawal reaches that view. It serves sealed objects only, which the asker's own role may read from the store too. The asker compares a digest or opens the seal, so a false answer costs a read of the provider and no wrong row |

### From an ingress

| Call | What the sender names | What proves it | Finding |
|---|---|---|---|
| `rtdb-pool-http2/1` | The client's connection key | Ingress certificate of the cell, with no live check | **Open, by design.** The ingress ends the client's TLS, so its word is all there is |

## Callers

Each row is a call by a client, and says what a caller hears who may not see the database that the call names.
The threat is a tenant with a true grant that is wider than its own databases: it covers a pool, a range of keys or the whole cell.

A grant says what a caller may do and in which part of the cell.
It never says that a database is the caller's.
That proof is the audience in the birth record: the account, or the key of the first delegation of a chain.
"Audience first" means that the call asks it before it tells anything of the database, and that a foreign, an unknown and a disposed database give one and the same refusal.
"Marked" means that an id, a birth key or a wide grant is the only proof.

### Cell: reads

`audience` in `rust/crates/adapter-server/src/cell/service/call_step.rs` says for each method who may open it, and is verified.

| Call | Who | What proves that the caller may see the database | What another caller learns |
|---|---|---|---|
| `GrantRoots`, `RotateGrantRoot` | Anybody | The call names none. A rotation carries its own signatures | The public roots, which are meant to be known |
| `PoolEnvelope` | Any account or capability of the cell | The call names a pool, and none of its databases | **Marked.** Limits, headroom and the number of nodes of a pool |
| `Heads`, `SealsAfter`, `RestoreChain`, `ForkFilterOpening`, `ServingScope`, `WriterContinuation`, `ConfirmScopes`, `Route`, `DatabaseEnd`, `ForkAttachable`, `PendingOwnerCounterWakes`, `FiredDeadlines` | Readers | Audience first, then coverage | Nothing |
| `WatchSession`, `PoolWatch`: what they tell of a database | Readers | Audience of each database, and before each page the account behind the caller | Nothing |
| `PoolWatch`, `FeedPosition`, `PoolHeadReplay`: positions, horizons and full pages without a match | Readers of the pool | None is named. The grant covers the pool | **Marked.** That the pool commits, and how fast its feed grows |
| `ArmedDeadlines` | Readers | Audience of each deadline | **Marked.** A continuation can name a time at which the pool has a deadline of somebody |
| `RouteChanges`, `RouteSnapshot` | Readers of the whole cell | The grant for the whole cell alone | **Marked, by design.** Id, pool and generation of every database, without its name. The sentences below say who holds the grant |

A grant to read whose coverage and pool ceiling are both the whole cell learns from the route journal the id, pool and route generation of every database of the cell, when each was born, moved and ended, and which pools drain or closed, but no name and no content.
Any grant that the pool admits, also one over a single database, learns from the pool envelope the limits, the free capacity and the number of live and draining nodes of its own pool, and how many appends and submits a second one writer of it manages, which shows the load of all tenants together and names none.
In Bijection at `347068d1870b` only an Agent (`Scope::RouteFeed`) and an Usher (`Scope::Route`) are assigned a grant that opens the journal, and every process that serves a database holds one that opens the envelope.

A configured account whose grant does not cover the name hears that the id is unknown, as a stranger does.
`heads::unbound` gives that answer, and its decision is verified in `rust/crates/adapter-server/src/cell/heads/address_step.rs`.
An account whose grant names the database for fewer rows hears which right it lacks, because its grant tells it the name already.
An owner-scoped feed answers `Forbidden` for an unknown database and for one that the caller may not read.

#### The proof that a read demands

`AdmittedDatabase` (`rust/crates/cell/src/head_access/audience.rs`) says that the audience of a database admitted the caller.
Only the audience checks of `HeadAccess` make one, and each read below takes it in place of an id, so a new call cannot forget the check:
heads, serving scope, writer continuation, class and signed birth, seals, restore chain, sealed reads and changes, owner archives, pending row dues, wakeup debt, footprint, census and floors.
`ForkOpening` is the same for the one read of a child that its parent's audience may order before the child is attached.
It does not prove the grant, which each call judges beside it, and a call checks both again before it releases an answer.

These stay outside, because they take an id and answer no caller by themselves:

- the head reads of the change feed (`read_feed_head`, `version_line`, `committed_end`): the feed checks each database before it tells of it;
- `name_birth_generation`, `unnamed`, `birth_feed_key` and `feed_pin_witness`: their callers hold a binding already;
- `told_end`, `moved_from`, `route` and the answers on ended and attachable databases: each asks the audience itself;
- the listing of fired and armed deadlines: a gate asks the audience of each database;
- positions of the pool feed, the route journal and the pool envelope: they name no database, or every one;
- `FootprintAudience::CensusClient` and `Unreleased` make a proof without asking. The first is the configured exception, the second serves a feed that checks its caller before delivery;
- the lifecycle orders and the Data service, which have their own one door.

### Cell: lifecycle orders

| Call | Who | What proves that the caller may order it | What another caller learns |
|---|---|---|---|
| `Create` | A grant to create, in a pool that it covers | A new database has no audience yet. That an id is taken is told only to a caller who reaches it | **Marked.** `NameTaken` tells a grant for the whole cell that a name exists |
| `Drop`, `Fork`, `DiscardFork`, `Restore`, `Suspend`, `ReadSuspension`, `Resume` | A grant with the verb | `reaches` (`rust/crates/cell/src/lifecycle/reach_step.rs`): audience and coverage, or the receipt of the caller's own order | The same `Forbidden` for a foreign, uncovered, unattached, unknown or disposed database. **Marked:** an order that also binds a name can hear `NameTaken`, as `Create` does |
| `Attach` | A grant to fork that covers the parent | The caller's own reservation | **Marked,** for the name as above. A child that the caller's reservation did not fork is refused as one that does not exist, whatever the grant covers |
| `ListForks` | A grant with ReadSuspension over exactly the parent | Reach of the parent | **Marked.** Forks that the caller does not reach are counted and not named |
| `SealTerminal` | The configured operator. A split also proves its source | The account | Nothing |
| `ReadLossHolds`, `DecideLossHolds` | A grant with the access bit of that call over exactly the lost database | Audience and coverage, by the birth record, which stays after the loss | The same `Forbidden` for a foreign, uncovered or unknown database. The configured operator hears it too |

A database that ended is told as ended only after the same proof.
The configured operator of the control plane reaches every database, but decides about no loss.

### Administration

| Call | Who | What proves it | What another caller learns |
|---|---|---|---|
| `Admin.CreateDatabase` | An account in `databaseCreatePrincipals` or `databaseAdminPrincipals` | The configuration | `NameTaken`, `Moved` with the pool, or `Gone`, and only such an account |
| `Admin.DeleteDatabase` | An account in `databaseAdminPrincipals` | The configuration, and its right to erase the name | The same |
| `Admin.ForkDatabase`, `Admin.RestoreDatabase`, `Admin.SuspendDatabase`, `Admin.ResumeDatabase` | An account in `databaseAdminPrincipals` | The configuration | Nothing: another caller is refused before the database is looked up |
| `rtdb.operator.v1.Operator`, all calls | A process with an operator's certificate | The certificate, and `authorize_operator` | It sees the whole cell and serves no tenant |

### Data

Every call that names a database goes through one door, `PoolReads::admit`: audience, then coverage.
Each refusal there is the same `not_bound`.
`needs` in `rust/crates/adapter-server/src/data/writer_step.rs` says which right a call to the writer asks for, and is verified.
The rows say what a call asks for beyond that, and what is marked.

| Call | Who, beyond the door | What another caller learns |
|---|---|---|
| `Read`, `PlanJoinOrder`, `ReadFences`, `ReadGlobalGenerations`, `SubscribeGlobalChanges`, `Changes`, `LookupReactionLane`, `LookupReactionLayout` | A grant to read | Nothing |
| `ReadIndex` | A node of the pool that relays the call of a client. A client itself is refused | Nothing |
| `PlaceCensus` | The right to footprints | Nothing |
| `OwnerCounterPage`, `WatchIndexCoverage` | A grant to read. The first also needs a scope without a row limit | Nothing |
| `ReadFenceActor`, `ListFenceEnrollments` | A grant to read | Nothing. Also a caller in the audience hears of its own actor alone |
| `Place` | A grant to read. A key that is the address of a unit binding needs a grant to write | Nothing |
| `Submit` | A grant to write. A submit that only erases needs the right to erase | Nothing, and not whether a receipt exists under the key |
| `PinFeed`, `ReleaseFeedPin`, `ReadPinRegister` | A grant to write the whole name. A capability has to see every row, as an account does | Nothing |
| `SwapFenceLineage` | A configured grant to write the whole name, or a capability with Read and Write on all rows of the next ledger, audience first | Nothing |
| `Handoff` | The right to hand off the writer, for the whole name. A capability has to see every row, as an account does | Nothing |
| `EraseStatus` | The right to erase the name. What can hold a pending erase is named only to a caller that may also read the whole database | The kinds of those holds, without an enrollment or the name of a counter or group |
| `RaiseFloor` | A proved configured account that controls the name, or an assigned RaiseFloor grant with Read and Write on every row of exactly this database | Audience and exact birth for a grant. The writer clamps the raise and seals the reply under the pool signer |
| `SealedRead`, `SealedChanges`, `PendingRowDues`, `WakeupDebt` | A grant to read. The audience is asked by the same rule as for the Cell reads, and no writer is needed | Nothing |
| `RetainedFootprint`, `LogicalCensus`, `RetainedFloor`, `RestorableFloors` | The right to footprints. The audience is asked as for the Cell reads | Nothing. **Marked:** a grant root in `censusClientRoots` reads sizes, counts and floors of every database that it covers |
| `FamilyScan`, `FamilyMemberPage`, `DescendantBindingProbe` | A grant to read the member that is named | **Marked.** `ProtectedRowUnreadable` tells that a descendant exists which the caller may not read. It names none |
| `Capabilities`, `FamilyRelayCapabilities` | Any admitted caller. The second: anybody | What this build can do |
| `ReadRecoveryCertificate` | It is not served | Nothing |

### SQL, HTTP and embedded

| Call | Who | What proves that the caller may see the database | What another caller learns |
|---|---|---|---|
| `rtdb.v1.Rtdb`: `Query`, `Transact`, `TxStatus`, `Changes`; pgwire; Flight SQL; the C ABI | An account or a chain | `ServiceAdmission::resolve_and_check` when the session opens | One refusal, `catalog_not_admitted` |
| `rtdb.v1.Rtdb.Capabilities` | Any admitted caller | None is named | What this build can do |
| Flight SQL: the list of catalogs | The same | `admits_catalog` filters each name | Nothing |
| Flight SQL: tickets, prepared statements, transactions | The same | A ticket carries a MAC over the principal, and a handle must belong to it | A foreign handle is unknown |
| Flight SQL: another database in an open session | A session that has its database | The grants of the session | `DATABASE_NOT_GRANTED`, which does not tell whether that database exists |
| pgwire cancel | Whoever knows the process number and the secret | The secret | Nothing |
| A retry key | The same as for the write | The binding of the key to the caller and the database | One answer, `unknown` |
| HTTP probes | Anybody who reaches the port | None is named | Whether the process has started, lives and is ready |
| `HostHandle::attach` in an embedding process | The process | None, and none is meant: the process owns the store | A free name creates a database. This is no boundary between tenants |
