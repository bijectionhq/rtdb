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
| `CreateInstallation` | Pool, account, terms | The pool: certificate and live entry. The account and the terms: nothing | **Open.** The account is the node's word |
| `ReadReceiptBirth` | The caller and the retry key | Live entry. A caller with a chain: the chain, which Control verifies, and it takes the actor from it. An account: nothing | Closed for chains, except that a node holds the chain for up to 300 s. **Small, open** for accounts: a node that knows an account and its key learns the binding if the database is or ended in its own pool. Of a binding elsewhere it learns that the key can have been used |
| `BindReceiptBirth` | The caller, the retry key, the database | The same, and the chain covers the database. The database routes to the sender's pool; the feed key, the tenant's access, the horizon and revocations are checked | Closed for chains, with the same 300 s. **Open** for accounts: a node can bind an account's key, before the account uses it, to a database of its own pool that admits the account. The account's write under that key elsewhere is then answered as unknown |
| `ClaimRoute` | Name, database, whether the name is vacant | The pool: certificate and live entry. A name that another pool holds is refused | Small, open. A node can take a free name of the cell for a database of its own pool that no caller ordered |
| `SucceedRoute` | The lost database and its successor | The lost one is in the sender's pool, and that pool's register binds the successor | Sound |
| `DisposeRegisters` | The register key | The marker is of the sender's pool, and the head proves the drop | Sound |
| `RotateGrantRoot` | The rotation | The signatures of the rotation itself | Sound |
| `RegisterReceiptPolicy` | The clock bounds of a node | Certificate alone, because a node sends it before it publishes its entry | Small, open. The bounds join and never shrink, up to `MAX_CLOCK_BOUND_US`, so one node can delay collection in its pool for good |
| `ReclaimReceiptBirths` | A keeper time | Control's own clock bounds it from above (60 s, or the configured lag) | Closed upwards. It raises receipt floors alone, by up to that lag too early. See "Keeper time" |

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
