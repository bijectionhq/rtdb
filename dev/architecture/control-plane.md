# Control-plane subsystem

Spec: [control-plane.allium](../../spec/control-plane.allium) · Lean namespace: `RTDB.ControlPlane` · Crates: `rtdb-cell`, `rtdb-cell-records`, `rtdb-cell-membership`, `rtdb-cell-due`, `rtdb-head-look`, `rtdb-pool-feed`.

## Scope and invariants

For a confined Copy, the hosting adapter checks the fork parent’s tenant audience, placement and exact birth before preparation, replay or discard.
Control resolves the parent independently from the prepared child for fresh Attach.
`LifecycleDesk::copy_export` verifies consent and uses `authorize_copy_export` against that parent’s current pool, database id, feed key and explicit ceilings.
A database leaf can therefore publish only from its own source, while broader coverage still admits any source it contains with the required rights.

`rtdb-cell` owns class-based control registers (`RegisterFamily`, with route and name-binding rows create-only for node roles), `LifecycleDesk` receipt idempotence under a single per-pool `expired_through` watermark, `MembershipAgent` conditional own-tag renewal (`Displaced` only on present foreign conflict; absent records rejoin by Absent-CAS), and three-valued lookups in a published `PoolView` (`PoolView::{by_writer_key, by_node}`: `Live | Absent | Unknown`, `Unknown` at or after the summary's refresh deadline).
Home writer lookup gives the idle time client a Membership projection bound to the selected cell, pool, node and writer key.
It can inspect exact advertisements in the local pool and uses a joined publication for a different pool.
The client checks the selected identity and the earlier of the lease expiry and any publication refresh deadline after TLS, before writing the owner opening.
The idle requester shares its deadline across the Home route and head reads, membership, the owner opening, and all Mark attempts and retry waits.
The successor of a drain is a node of the pool other than the source that advertises every schema the database has admitted (`Membership::handoff_successor`), and a drain parks a database that no such node can take.
A move to a node that the caller names is not ranked. There the look before the seal refuses, and the next request or due wakes the database.
A planned handoff stops the source, settles its admitted writes and waits for the keeper fence of its checked Hot segment before opening the private `SealHandoff`.
No RPC lets a caller ask for a handoff: RTDB alone moves a writer.
No process runs a pre-warmed handoff: nothing calls `Mover::move_to_prewarmed` or `Mover::hand_over_prewarmed`, only the tests of `handoff.rs` run its phases, and nothing carries a `PreWarmPort` between two nodes.
There, the installed Hot genesis must continue the staged segment through its applied prefix.
The predecessor end fixes the handoff delta even when the source committed again after staging or the successor appended its own boundary during open.
That delta measures the source interval, while a failed branch comparison can require a longer replay.
The source waits for the database turn under the caller deadline it used to select the successor.
A fence that already started can settle under the turn, and the same cutoff governs releasing the successor frame.
The frame carries the database, checked head revision and source writer key.
The receiver authenticates the same-pool source key and seats over that exact Hot revision.
An intervening annex edit invalidates the selection at the keeper compare.
Handoff and maintenance carry the exact selected writer evidence into the framed dial, which checks the certificate and the earlier lease or publication cutoff before releasing the request.
A maintenance redirect must still name the Membership candidate for the writer in the current Home head.
Recovery fences another node's Hot writer only on `Membership`'s settled named-writer absence.
`HotWriter::bound` takes the writer's node from the Hot genesis only after its CA-certified writer binding verifies, and that node names the one advertisement key that decides.
A publication or scan negative only triggers that exact read, which samples its start on the lease clock and must settle strictly before the key-read and caller deadlines.
A certified miss, a matching lease that ended at or before the read start, or another writer key at that node yields the sealed `WriterAbsence`, naming the database, head version, segment, writer and node.
A failed, uncertified or late read is `Unknown`, and `Unknown` never nominates a fence.
A demand wake passes the absence as `WakeBasis::Absent`, which seals only over the exact head version and writer it names; the keeper seal compares the same version.
The awake timer reevaluates this node's own head and first takes the exact standing read of another node's bound writer.
A writer whose own advertisement lease was live at read start is asked to bring its hold lease up to date, with no quorum-fence round.
An eraser waits for that lease, so the due ends only when the writer has renewed it and everything it sent is settled.
A live node that the head names and that holds no writer of the database seats one for this and for every other due that asks for the writer, because no other node may seal over a live one.
A settled absence fences through the wake as above.
Only when the standing is neither, as after a handoff that fenced its segment and then failed, does the timer read a read-only Logkeeper quorum-fence round of that segment.
Only a `Certified` round, whose certificate RTDB verifies again where it uses it, recovers the head: the timer seats over that exact Hot revision and writer, and the certificate's fenced end bounds every committed position of the predecessor.
An `Unknown` round is neither liveness nor a fence, so the due retries; contradicting fenced positions or a certificate for another segment are the typed `Corrupted` refusal.
The pool-side `SealAbsent` receiver resolves the same exact read for its observed predecessor before sealing.
A writer adapter relay and a claimed scope job also carry that candidate through TLS and require its lease and any publication to remain fresh before sending.
An admitted follower relay carries its selected rank entry through TLS and releases the adapter opening only to the same cell, pool, node and follower role while the lease and publication remain fresh.
Fence recovery sends pool-ranked and writer-specific requests using the selected publication's writer evidence, whose lease and refresh deadline are checked after TLS.
On the receiving node only Control can dispatch a fence recovery, while Control or a live same-pool member can dispatch a terminal seal.
`LifecycleActs::dispatch_act` returns the terminal work intact before any seal read, keeping the local desk and authenticated peer dispatch separate.
The peer handler binds that work or Control's fence request in a move-only `HostLifecycleRead<T>`.
The [read authority record](read.md#answer-release-authority) lists its two consumers and the effects they admit.
A Fence or Orphan due can schedule seating only from a verified keeper fence of the segment in its checked Hot revision.
An unresolved operation or a missing current segment leaves the invitation eligible for retry.
If the revision changes before seating, the exact seal refuses and the invitation can reevaluate its own segment.
An admitted Control lifecycle read or act checks a warm rank for its routing key and then shares an authority refresh and one bounded name-page probe while the rank is unavailable.
Each caller filters the independently verified advertisements for its own routing key and schema requirements and can use a match while the authority is loading.
A settled complete probe supplies a dispatch negative after the summary settles and the installed publication is checked.
The caller shares one monotonic deadline across resolution, forwarding, peer exchange and retry waits in its dispatch.
If an effect may have crossed the framed connection, the desk can return the exact recorded receipt or preserve indeterminate prior use.
A redirect resolves its writer for that request and leaves the published rank intact.
`rtdb-standing` owns `Standing`, its head-annex codec and the receipt key retained for Resume.
The desk's admission module checks caller authority and request policy before reserving a receipt, rechecks the pool watermark before dispatch, and returns the recorded outcome when a retry races with a completed receipt.
The [founder client](../../rust/crates/adapter-api/src/founder.rs) reads and raises the bound over `rtdb.operator.v1.Operator/Admin`.
The authenticated operator's cell and name identify a retry through leaf renewal.
The reply names the requested founder and a positive revision.
A successful raise must return the requested bound at the expected revision or its immediate successor.
The in-process founder raise first checks the Control caller and ownership of the retry key.
The Control dispatcher creates the signed founder entry before sending Create to the owning pool.
Genesis commissioning, operator creates and granted creates all use that dispatcher.
Granted Create carries the optional initial microsecond bound in its fingerprint and durable birth reservation.
The dispatcher reads the reservation for the selected database and pool and signs its bound at revision one.
Omission yields an undeclared founder.
An exact commissioned birth can replay after a raise without replacing the live declaration.
Founder reads and retained successful decisions verify the stored signature under a same-cell Control member certificate anchored in the configured regional trust.
Historical verification decodes the same Logkeeper certificate subject as live Control authentication.
The historical certificate check applies to records already committed to the Control register and allows those records to outlive the signing credential.
The family policy read resolves the member's founder from its immutable UnitStore birth record and opens that founder's current signed declaration.
It follows a direct founder identity through forks and declared loss, so an intermediate parent's disposal cannot remove or rewind the inherited bound.
The signed body distinguishes an undeclared bound from a declared count of microseconds.
The founder register binds receipts to the commissioning pool's watermark and keeps that scope across later routing changes.
One tagged replacement stores the signed authority and the exact keyed outcome, so a retry after an ambiguous acknowledgement can reopen its original revision after later raises.
A replacement may collect decisions at or below the confirmed watermark, which also refuses those keys at admission.
A raise whose CAS applied returns the decision it installed, including when the watermark advances before reply.
An expiry refusal says that fresh admission is closed and leaves prior use indeterminate.
A request to lower the declared bound records a typed refusal and leaves the signed declaration and its revision intact.
Operators read and raise the declaration through the same-cell mTLS admin channel.
The raise carries the exact nonnegative issuance stamp and stable retry nonce, and Control assigns the caller's receipt namespace.
The Move desk carries the selected source route stamp through peer preparation, destination adoption, and source marking.
The acting pool verifies the selected phase after observing its keeper predecessor.
The source marker removes only the invitation generations, fired entry tags, and name tag observed under that published move.
`rtdb-cell-records` records each database's `LineagePolicy` (`Mutable` or `Immutable`) immutably in its create-only name-binding `NamedRecord`, from `CreateRequest.lineage_policy`.
The first writer signs the same policy in the database's birth header, which `Birth::Created` carries.
Every signed birth also carries a statement: 32 bytes, not all zero, that the creator chooses, RTDB never interprets, and `Birth::statement` returns.
`CreateRequest`, `CreateDatabaseRequest`, operator `create` and each genesis declaration must supply it, and a replay with another statement conflicts.
The lineage policy and the statement are recorded in the same `NamedRecord`.
Every signed birth carries a second value: the SHA-256 digest of the database's audience and explicit ceilings (`rtdb_history::lineage::Audience::digest`) under a salt of 32 bytes (`AdmittedDigest::salted`). `Birth::audience` returns it.
An audience is easy to guess, and the signed birth is handed on as evidence. The salt follows from a secret seed in `NamedRecord.audience_seed`. Only a reply that opens the database tells the salt, and no reply tells the seed.
A create takes the seed from its founder entry, which stands before the birth, or from the record that reserved the id, so every attempt signs the same bytes. A fork's seed follows from its parent's and the child's id, so whoever hears the salt of one database finds that of no parent and no fork. The successor of a loss and a regional replacement keep the seed of their source.
The disposal of a database takes the seed off both records. The founder entry itself stays, because forks and successors read its bound. The signed birth stays on the head, and nobody can test a guess with it any more, unless somebody kept the salt, or a parent, successor or replacement that lives has the seed.
RTDB computes it from the access it stores, and a regional replacement computes it over the keys renamed to its Cell, without any selector that named that Cell before.
A fork's birth is signed at `PrepareFork`, before Attach binds its audience, so its caller states the digest there; an absent one means the parent's audience.
A fork for its parent's audience is born with its parent's statement, and one for another audience must send its statement.
`PrepareFork` refuses other combinations `rtdb.multi/fork-statement` before the fork exists, and `ForkPreparation.audience` keeps the digest without the salt.
Attach refuses `rtdb.multi/fork-audience` when the audience and ceilings it would bind have another digest.
A one-phase fork, a restore's kept fork, a declared loss's successor and a regional replacement keep their source's statement, and the certified image carries it beside the birth access.
A fork keeps its parent's history window, and so do the copy that a restore keeps and the successor of a declared loss: the birth reads the window with the parent's image.
Only an order that names a window sets another one, and `HistoryPolicy` bounds it.
The lower bound is one hour, `DEFAULT_MAX_RETRY_WINDOW`: a shorter window would refuse retry keys with a longer horizon (`KeyWindowTooLong`), which every other database takes.
It binds only an order that sets a window. A database that already keeps a shorter one opens and goes on with it.
The default of the policy is for a new database that names none.
No operation changes the audience or the statement of an existing database, and a destroyed database's id is never born again (`RTDB.Cell.FixedAudience`).
A refused fork answers `rtdb.multi/fork-id-spent` (`ForkIdSpent`) once no fork can exist under its child id any more, and every retry answers the same.
The preparation in the child's birth record holds the audience and a digest of the principal, retry key and complete request fingerprint.
An ordered retry must match it before adopting an existing image.
Replaying a live birth compares the retained receipt when present and requires the same preparation even after receipt collection.
A replay without a live birth keeps three cases apart. `ForkIdSpent`: no fork exists under the id and none will. `Gone` with `Dropped`, `Ended` or `Lost`: the fork was born and ended so. `NoDecision`: nothing tells of such a fork.
`NoDecision` requires silence from the birth record, disposition, lineage registers and local receipt (`LifecycleActs::fork_told`, `receipt_step::no_fork_step`).
It leaves expiry open, even when the caller's clock has passed the retry window.
A child held elsewhere, an unreadable birth, an unattributed loss or an unfinished order with a live reservation gives `Unavailable`.
`ForkMode::ResolveForkExpiry` reads the same order and never prepares, attaches or discards a child.
Only an exact preparation digest or its matching completed receipt together with a never-attached disposition gives the `NeverAttached` reply.
A surviving route, loss or recorded audience prevents that answer.
After disposal, the recorded drop of a child hidden in its reservation pool still agrees with expiry or discard.
Expiry can win before the head ends, and a spent id or an end alone leaves earlier publication open.
An Attach that finds no matching preparation reports `ForkReservationMissing`, even when a pending Fork can still prepare it.
Only a settled parent route in the queried pool can establish the `NeverAdmitted` reply.
The desk reads the watermark before the receipt in each current and departed pool, then checks the replay evidence, the child's route and end and the unchanged parent placement.
Every watermark must cover the key and no receipt may still admit publication.
A delayed preparation may still bear a child, but Attach cannot publish it after expiry.
Before creating a new preparation receipt and again before dispatch the desk requires a settled serving route and honors every departed pool's watermark, so a later move cannot reopen the key.
Directory, lifecycle and balancing moves all retain the departing pool in the route slot.
The [reclamation worker](reclamation.md) follows tagged holds in pages. It releases a hold only against the tag that started its inspection, so a later move can renew that hold while cleanup is running.
A hosted caller gets that `Gone` only when the child's birth record, signed birth, recorded end or the caller's own receipt says that it was a fork of the parent it asks about. When nothing does, it gets `ForkIdSpent` for a dropped or ended child, so an id tells nobody how another tenant's database ended.
If the parent is disposed of as well and the receipt has expired, the replay is refused. The child's own end is still told to its audience, under a grant that names its id and birth key.
`ForkIdSpent` is judged after any refusal, from the child's lineage register and its create-only head slot, never from the attempt.
When the parent opens no fork edge any more and no birth image of the child stands, the act fences that slot first, as the reservation timer does.
It speaks of the id and not of the order, so its effect is `MAY_HAVE_APPLIED` unless no attempt under the key was recorded.
Any other refusal says nothing about the id. After `ForkIdSpent` the caller forks under another id and has nothing to discard.
RTDB does not check the statement against the audience: databases with different audiences may carry the same one.
`ServingScope` answers the recorded lineage policy and that signed birth, and refuses when the birth's policy, statement or salted audience digest differs from the record. It tells the salt in `audience_salt`.
No reply lists a database's members.
An opener knows whom the database should admit, computes `Audience::digest` over that and refuses a birth that signs another one under the salt of the reply (`BirthTerms::admits`). A false salt never makes another audience pass.
A database without a birth record has no known lineage policy: `ServingScope` and `ConfirmScopes` fail and never answer `Mutable`, and a fork, restore or declared loss of it is refused `rtdb.multi/lineage-policy-unrecorded` by the act.
Every birth writes the record, though a birth interrupted before it, and a region replacement until its admission, has a head and no record.
Disposal deletes the record, so the desk reads the receipt of a repeated request before the act looks for it.
`rtdb_adapter_api::evidence::reply::ReplyVerifier::lineage_policy` lets a caller refuse a wrong policy on reopen from the reply and the cell's certificate authority.
An immutable database is never forked, restored, rewound or succeeded after a declared loss: the control process and the pool node both refuse those acts `IMMUTABLE_LINEAGE`, answered `Refusal.immutable_lineage`.
The policy says only what RTDB may do with the history. What a caller keeps in such a database is not RTDB's concern.
The control plane enforces the shared `MAX_FORK_FILTER_ENTRIES = 64` bound from `rtdb-value::fork_filter`.
A fork filter is a set of (table, place selector, optional id range) entries in canonical sorted order (`rtdb_history::fork_scope::ForkScopeFilter`, which a caller makes with its builder and never from entries); a parent row is inherited when an entry names its table, its selector admits the row's place and its id range holds the row's id.
The cell compares the root bytes and basis with the current registered birth before it adopts a fork or a loss successor.
Fork deadline preparation checks the exact pinned Home catalog against the retained-root inventory before reading its placement version.
The cell adapter decodes `Heads` and `ForkFilterOpening` to database identities before dispatching to the directory.
The heads batch preserves request order and refuses duplicate identities or more than 1024 entries.
Entries of one table select disjoint, non-adjacent rows; raw key ranges are not accepted.
`rtdb-cell::edge` (the client splice and front) and `rtdb-adapter-server::ingress` (the cell ingress) route through `rtdb-cell-membership::routing::CellRouter`, which resolves `route/` and ranks a pool's published `PoolView`.
The cell ingress sees it through the port `rtdb_adapter_server::ingress::PoolRouter`, which answers the pool that serves a database and the members that can take a call; no second pool-membership monitor exists.
A node's client front (`rtdb_cell::edge::front`) terminates TLS for its pool's SNI name and speaks the protocol the client's ALPN offers that the node serves, pgwire (`postgresql`) before its gRPC listener (`h2`), which serves Flight SQL beside RTDB's gRPC services.
The shared `rtdb.error.v1.Error` codec carries the producer's RTDB code for every non-overload Busy in `busy_code`, including through a relay.
The decoded kind determines retry and effect and holds its own local code.
Pgwire puts the producer's Busy code in `ErrorResponse` field `y` and derives SQLSTATE from the kind.
An unmet prerequisite such as `rtdb.shard/merge-folding` or `rtdb.shard/floor-untaken` uses `55000`, while connection overload uses `53300`.
Hosted replies and gRPC adapter status details carry non-overload Busy as `Refusal.busy` with `Busy.code`, or use the existing typed arm for staging, erasure, or SPAN.
Connection and admission limits carry their actual overload dimension.
Each RPC on the cell ingress, including a streaming one, names its database or its pool in metadata, and never both.
The selector in `x-rtdb-database-target-bin` carries the 16 id bytes, a byte indicating generation presence (0 or 1) and a byte giving the pool restriction length (0 to 63).
The eight big-endian bytes of the last known route generation follow when present, then the pool name bytes when restricted.
A restriction pins the pool whose signer the caller admits.
It cannot choose a destination or grant access.
The ingress refuses a mismatch before forwarding, just as it refuses an unknown database.
The ingress reads the pool from the database's route and caches it for `route_ttl`, and reads it again when the cached generation is below the one that the caller was told.
It then checks that pool against the client certificate, as if the caller had named it.
A database without a route gets the same refusal as a pool that the certificate does not grant, so the refusal does not say which of the two it was.
An RPC that concerns a pool, or that goes through an authorized home or root pool, carries one `rtdb.gateway.v1.PoolTarget` in `x-rtdb-pool-target-bin`.
Its separately configured client CA certifies one `urn:rtdb:client-cell:<cell>` URI and one `urn:rtdb:client-pool:<pool>` URI for each allowed data pool.
The certificate can carry names for other programs, such as a SPIFFE ID or a sign-in name; they give nothing at the ingress.
Any other name that begins with `urn:rtdb:`, in any letter case, refuses the certificate, and so do bytes that are no name.
An ordinary route requires the certificate to name the target pool.
For owner-scoped `Changes` and `SealedChanges`, the selector may name the certificate-authorized home as `authorized_pool` and the physical owner pool as `pool`.
For `FamilyMemberPage` and `DescendantBindingProbe`, the selector may name the certificate-authorized root pool and the member’s physical pool.
The ingress authenticates the target member in its own cell and preserves the client's proved key for the target pool's capability admission.
On cross-pool requests the ingress requires `changes.owner-relay` for feeds or `typed.family-member-relay` for family reads and probes.
The ingress checks the family relay feature through a private capability exchange with the addressed member.
The Cell-owned ingress process uses the reserved `ingress` identity and the cell's client DNS wildcard.
Under `rtdb-pool-http2/1` a data node accepts a relay from that cell's ingress identity and checks the pool and client key carried by each routed RPC.
The relayed client metadata also names the pool the ingress authorized against the client certificate.
The owner-feed handlers check the home recorded by the cell route register and the installed owner head before serving.
The family member handlers check the named root's recorded route and the addressed member, then require the client's own chain under the cell roots.
A private ingress exchange drives the root's ordered family scan while the ingress supplies its original client's key and credentials to each remote sub-read.
The ingress identity carries no storage domain or operator authority.
Clients multiplex calls to multiple pools on the same HTTPS connection and keep one target for each RPC stream.
The initial SNI selects the client DNS endpoint and contributes to member ranking over the pool named in the RPC.
The ingress authenticates the target member and reuses bounded upstream HTTP/2 channels across clients.
Protected replies install the target's delivery cutoff on the client socket before forwarding the response.
The public pgwire listener accepts only the PostgreSQL ALPN and uses the pool name from SNI.
Whether a node serves pgwire is one typed switch, `process.node.pgwire` (`rtdb_deploy::config::Pgwire::{Served, Off}`, the pool's `pgwire` field in `rtdb-cell`, wave 46 P4): off, the node runs no pgwire service, its engine settings name no `pgwire` section, its client front never negotiates ALPN `postgresql`, and a client offering both protocols speaks Flight SQL.

The cell arms a `row_expiry` wake from the writer's settled park before sealing the Cold head.
It retains the invitation while the head is suspended, wakes a Cold serving database, and settles an invitation for an ended database.
A held seat keeps the same invitation armed one hour behind its next row expiry.
The writer arms it before it appends the first expiring row (`writer/src/pipeline/writer/append.rs` `invite_row_expiry`), and the visit of the seat arms it for rows that the seat opened with, for an earlier row and after a failed arm (`cell/src/agent/residency.rs` `invite_row_expiry`).
Both read and write one record of what stands (`ExpiryInvitation`).
A live writer sweeps before that time and names the next one when it is asked.
Where the writer died and nobody asks for the database, the invitation seats a new writer, which sweeps.
Nothing is written for a database without an expiring row, and each database of a dead node comes at its own time.
Restore re-arms inspection from the restored head.
Lifecycle seals record the exact due set at the committed head version and LSN from the seal outcome.
A writer-derived exact report uses the applied LSN for ordering within a head version, including on an offset log.
For a cold restore that LSN identifies the restore marker; the requested historical version identifies the surviving cut.
Cell.Restore decodes the suspended scope, same-database target, retry key, the suspension's retry key and fence and the optional kept name before lifecycle dispatch.
A restore undoes commits, and a pin that the caller placed can be one of them.
The caller therefore suspends the database, looks at what the restore would undo, and orders it for exactly that suspension. The order says nothing about holds.
[`admit_restore`](../../rust/crates/cell-records/src/records/restore_step.rs) compares the whole suspension under the database's turn, before the kept fork and before the record, and only its token reaches the seal.
It also asks who began the suspension, because an operator freezes a database to look at something and Control freezes one for a fence rebuild.
A hosted caller restores under neither. It restores under the suspension of any hosted caller, because the service that freezes a database and reads it need not be the one that restores it.
The configured operator restores under any.
A `Drop` has no such rule: a legal hold is the means to stop a deletion, and a freeze is not.
RTDB checks that nothing was committed after that look.
An order that arrives after a `Resume` is refused `WriterEpochStale`, one that meets another suspension is refused `Suspended`, and neither undoes anything.
A refused restore leaves the suspension. The register write that shows the restored head ends it, and retires every epoch through the replaced head.
Control fixes custody at creation in the immutable name binding. The adapter's `CreateRequest` defaults to managed. Only an explicit `standalone` creation opts out. Native operator creation and control genesis are standalone. This is separate from the signed database class, audience, name, pool and erasure dependency. The custodian decides at provisioning which data needs managed custody. RTDB does not infer a business relationship or authenticate the external register of holds.

The reservation and retry fingerprint include custody. A fork inherits it from the parent, including prepared, filtered and kept copies. A loss successor inherits it from the lost birth. Regional export binds custody into the certified image and the replacement records that same value. An in-place restore keeps the birth. An absent binding, a pre-birth fence or an undecodable record never proves an exemption.

For a standalone database the operator can state `standalone` or the digest of a signed release instead. Either covers a serving database only, and names the last commit that `restore_points` answered before the operator looked at the holds.
Any other last commit refuses the order with `rtdb/head-moved`. It is compared before the kept fork, and again on the parked head that the restore replaces, because a writer commits until its park.
A database that is written all the time is suspended first and restored under `none_stands`.
The digest that the log and the records know a restore by covers the retry key, so a second order for the same cut is never answered by the first.
A caller whose reply was lost repeats the order. The answer comes from the record, also when another caller finished the restore.
A stored receipt is written before the head shows the restore, so it counts only while the head lists that restore.
If a later restore to the same cut or below dropped it from the list, the receipt still answers. A receipt is written only for a committed record in a fenced segment, and a declared loss that gives a restore up writes its own word under the same write-once key. So a restore with a receipt was never given up, and the later one could begin only after it was shown.
The recorded head's fold supplies the version for cold-restore admission, the no-op check and the kept fork.
The adapter checks the returned predecessor scope and signed rewind evidence against that admission.
For an in-place rewind, the full-coverage Mark authenticates the surviving version, the undone interval ending at the marker version, and the home LSN that identifies the new incarnation within the same serving epoch.
For a cold rewind, the marker frame opens both logical versions and its physical home LSN.
The marker must start the successor segment in a committed singleton batch immediately after the source root's physical frontier.
Cell.SealTerminal admits the requested head and cause as typed terminal evidence, preserving the order of split children and any explicit source cut.
It checks the time carried by the observation of the requested physical position.
The cut is a version. With a successor it is the version of the head. A split parent parks first, and it ends past the cut only when it decided nothing after it (`decide::terminal_step::ends_past_cut`).
The ending node records the exact seal of the cut's batch and the frame at the cut in the evidence, outside the digest of the order (`Seats::terminal_cut_seal`).
The frame states the version and the seal names log positions, so the reply check opens the frame under the seal and compares its version with the cut (`sealed_version`).
A cut above zero without both is refused before the End, since no receipt could ever prove it.

A database lacks them in one place, the history that it inherited. After a crash, a wake, a move, a restore or a change of its signer each record is still under the exact seal of the writer that wrote it, in the log or in the archive.
A fork or an import that no writer has opened yet stands at an inherited cut. `SealTerminal` and `Suspend` seat it once (`LifecycleActs::sign_birth`), and its first writer signs the birth record above that cut.
The `SealTerminal` is then refused `HeadMoved` with the new head, and a new order at that head ends the database. A repeat signs nothing more.
A split at an inherited cut is refused `CutUnsealable` with the version that the database was born at. The way out is to fork the children at the head.
A log or an archive that does not answer is refused `SealUnavailable`, and the same order can be repeated.
A Drop never needs the seal of a cut, so a database can always be deleted.
Replay reads the retained decision through the lifecycle desk, and replies are checked against the admitted request.
An authorized replay reports a terminal child through `ForkReply.ended_child`, including a loss with no surviving prefix.
A supplied prefix must name the child, omit the time at zero and give the reading at every positive position.
An ordinary Gone refusal names the parent. A client never needs to resolve either database again to infer which ended.
A spent id by itself establishes neither a parent relation nor that the original order had no effect.

Terminal evidence is create-only at the database and Cold predecessor version.
The terminal CAS uses that exact predecessor, and the committed End selects the evidence used for replay.
Logkeeper's `Heads::seal` commits the terminal transition and the exact annex together through one exact-predecessor `SealEnvelope`. The annex names the stored evidence by its digest.
A lifecycle retry key starts with its issue time, 8 big-endian bytes in Unix milliseconds, and `ReceiptKey::issued` refuses a key without one (`rtdb.multi/retry-key-time`) instead of choosing a time for it.
Its receipt ages from that time, and an expired key answers `KeyExpired` with prior use unknown.
An operator declares a loss under a retry key of their own: 8 big-endian bytes with its issue time in Unix milliseconds, then 24 random bytes.
A key of another form, such as a digest, is refused `rtdb.multi/loss-retry-key` before anything is recorded, and no key of a loss expires.
All operators of the Cell share the key's record, which belongs to the exact statement and lies in the control scope, where no sweep removes it.
Before any act the record fixes one successor id and the version of the lost head, and every call under the key uses them (`LossPlan`, `LifecycleDesk::declare_loss`).
The version that the lost database and its successor share is recorded before the name passes (`Seats::surviving_cut`).
It comes from the successor's lineage register and birth root, because its head changes with its first writer, a move or a restore.
Whoever finishes a loss that was sealed without it records it then. After the successor's own disposal nothing tells that version, and the loss is recorded without it.
`Gone{Dropped}` is answered only for a recorded drop: the drop record, the kept end (`EndedDatabase`) or the End of the head, never the state of a name.
A live database that is asked for under a name which does not bind it is told as under way or, for a name that never belonged to it, as an unknown one.
`Gone{Rebound}` is answered where the name binds another database, and it says nothing of how the database ended.
Every read that finds a database ended answers what its End says: `Dropped`, `Lost` with the successor, or `Ended` for a terminal seal or a split, whose databases carry the data on.
A drop record goes about a day after the legal erasure bound, and register disposal then deletes the birth record.
Before it does, it records the end for good (`EndedDatabase`, written once by the control process and never deleted), so an owner who asks years later still learns it.
A stop between the two leaves the birth record, and the repeat finds the same record.
That record is what stays of a database after its deletion, also when `DeleteDatabase` ends it.
It holds the id, the id of the database it was forked from, a digest of the birth key, the end, and who may hear it (`EndedAccess`): the pool of the End, and the audience of the birth as one digest for each member. It holds no database name, label or key, and no erase reaches it.
Somebody who can read the registers and guesses a member can check the guess against its digest.
It also says where and when the database ended (`EndedAt`): the version of the head that holds the End, the last position, the drop's `unreadable_by`, and when the control process recorded the end by its own clock.
For a drop it says when the drop was admitted at the earliest (`dropped_at_micros`, the keepers' witnessed time that `DropRecord.admitted_at_micros` keeps), and whether somebody ordered it or RTDB ended a database that no name served.
Which order it was, the head shows in its annex (`EndOrder`), from the write that ended the database. The kept record does not repeat it.
Nobody may calculate that time from the deadline, because the bound that was configured then is not kept.
A record from before one of these fields stays without it for good, because the birth record that proved the rest is gone.
A build from before one of them cannot read a record that has it. It refuses the question about that database with an error and never with another end, so an older node answers again only after its upgrade.
A later end of a child or a successor does not change it. A lost database keeps its birth record and its loss record, so none is written for it.
After disposal the end is told to a member of that audience whose grant covers that pool and names exactly this id and its birth key, with the right to read (`told_end::hears_end`). Every other caller gets the answer of an unknown database.
The birth key tells one incarnation from another. It is no secret and admits nobody by itself: a database that was created without one was born with its own id as the key, and a holder of a wide grant can narrow it to any id.
While the birth record still stands, the end is read from the head, and every grant that could read the database is told of it: the birth admits the caller, and the grant covers the pool and the birth key with the right to read. An interval or a whole-cell grant counts there, and after disposal it does not, because a digest cannot be compared with an interval.
The pool is that of the route. A lost database has no route once its name passed on to the successor. Its head is then read through a pool of the same storage domain, and the pool that the head names is the one that the grant must cover.
Route questions (`Cell/Route`) and scope questions follow this one rule (`HeadAccess::told_end`).
A signed end follows it as well (`HeadAccess::stated_end`), and the head is read for it in every case. `told_end::state_end` decides: only the kind that the head states is signed, and a record that contradicts the head stops it.
`Cell/DatabaseEnd` answers it (`BoundHeads::database_end`) under the signer of the pool that serves the call, for a database of any pool of the cell, and [the page on the signed end](signed-end-proposal.md) says what it proves.
The callers are those that a route question tells. A configured principal gets no statement. "It lives" is answered and not signed, and there is no signed "unknown".
A head that contradicts a record signs nothing: the caller hears `Unavailable`, and the node raises `rtdb_database_end_disagrees_total`, on which `RtdbDatabaseEndDisagrees` alerts. A node without a place to raise it, such as a read follower, signs no end.
A person then compares the head with the records `EndedDatabase` and `LossRecord` of the database. Either a record is wrong, or the head is, and until that is known nobody deletes anything because of that database.
Head, seal history, restore chain and sealed reads follow it wherever they refuse the grant itself (`NodeHeads::confirmed_or_end`). A grant that has ended hears only that, for a known and for an unknown id.
A data read, a write or a subscription tells no cause: it answers `Gone` without one, or `Unauthorized` for a subscription, and the caller asks `Cell/Route`. A database that was never born, or whose standing birth is closed to the caller, answers `Unauthorized` like one that the grant does not cover. A name that passed on to another database is not told to a grant.
A record from before the audience was kept tells its end to no grant, because nothing says any more whose the database was. An operator still reads it from the registers, or from the head.
The audience of a fork is that of its attach. A fork that nobody attached has none, so its end is told to no grant after disposal.
The filter of a fork is opened for the audience of the child, and before its attach for the audience of its parent (`fork_opening_birth_feed_key`).
An id with a recorded end takes no second birth record (`ControlRecords::create_named` refuses `rtdb.multi/planned-ended`), so a refused birth under it changes neither whom it admits nor its recorded end.
A declared loss ends the lost log for good. The successor starts at once.
Commits after the surviving point exist nowhere else, and the declaration gives them up. RTDB asks nobody about them and records no reason: whoever may still need them has to be asked before the call, and that is the caller's own process.
Once the successor has a root or has ended, the next pass records what was lost (`LostCut`, [Reclamation](reclamation.md)): the successor, the version up to which it continues, and the ids of the pins that ended with the database, with whether that list is complete. Only then collection destroys the log's keys and objects (`retire_lost_log`).
`Cell/DatabaseEnd` tells it as `lost_cut` beside the signed end, to whoever may read that end, and leaves it out until it is recorded. It is not part of the signed statement.
A copy of the bucket or of a keeper's disk made before is ciphertext and cannot be read after that.
No RTDB command reads those commits back.
The segment before the lost one can be lost too, before any checkpoint covers its end.
RTDB first tries to recover the boundary from the keepers of that segment, so a member that answers with the records keeps them, whatever the operator named.
Only a recovery that got nothing from the keepers leads further (`decide::keepers_gave_nothing`). An error of the object store, a register, a key or a permission is returned as it is: nothing is declared and the operator repeats the call.
The newest checkpoint must cover everything below that segment. Otherwise an older segment holds acknowledged records that nobody asked about, and the loss is refused (`rtdb.multi/loss-uncovered`).
That happens after two takeovers in a row that wrote nothing: the empty segment between is gone, and the records lie whole in the segment below it.
Each refusal of that kind tells an operator (`rtdb_open_refused_total`, `Seats::report_refused_loss`), and so does each refused open (`Seats::report_refused_open`).
A fork whose root cannot be installed (`rtdb.fold/install-refused`) is told as well, under the name of its parent (`Seats::report_refused_fork`): its child gets no head, so no open of the child would tell it.
`says` in `seats/refused_open.rs` names the refusals of an open that are not told at once: those that pass by themselves are told after five minutes of failing tries, and those of a database that is due no writer or whose root is damaged are told elsewhere.
A code that `METRICS` does not name counts under `rtdb/open-refused`, and the log line begins with it. A replay adds the position of the record that it refused (`rtdb_tx::replay::refused_at`).
A seat reads the way to the records before it seals ([The look before a seal](writer.md#the-look-before-a-seal)), so such a refusal leaves the head as it is.
It is no sign of a loss. Nothing declares a loss or disposes of a database because of it, and no operator should: the head still names the way to every acknowledged record.
Then every member of that segment is asked once in the birth of the successor and once more before the seal (`Seats::give_up_replaced`, `DatabaseLog::account_replaced`). The head, the key home and the listing of stored roots must answer first.
A root object at or below the end of that segment that does not open refuses the loss with its own error, even when nobody published it: put back from an older version of the object, it can hold the records.
A signed absence settles a member. Silence settles only a member that `replaced` names by its own id, under the confirmed statement that its instance is terminated and its store gone (premise X-4). A silent member that nobody named refuses the loss (`rtdb.multi/loss-evidence`), and any other answer outranks the statement and refuses it (`rtdb.multi/loss-refuted`). Both name the member.
The End's control record keeps what was given up: the segment, the first and last lost position, the silent members and the absent ones with their stores (`GivenUp`), and the principal whose call recorded the plan with the time of that call (`LossOrder::stated`). A reader of an End without a root refuses a record that does not account for every member.
The seal waits out the lost writer's lease, so the head register asks every member a third time right before it writes the End (`ScopedHeadRegisters::refuse_an_answering_member`). A member that answers there refuses the loss with `rtdb.multi/loss-refuted`, and nothing is written.
Only a handle of the segment's own pool can ask. The node's log tier binds keeper inspection to its original cell and pool.
A home lookup or family read can route a log within its domain. Changing pools discards local inspection and append capacity.
Inspection and release both compare the database address with the original keeper scope and the recorded duty.
An End without a root that no such handle sends is refused.
Open: when the segment below the replaced one is lost as well, the operator cannot say so, and the database waits. That needs a statement about the keepers of that older segment too.
One gap is left: a member that comes back after it was silent to the third question and before the head write lands is not seen.
Otherwise the successor starts at the newest checkpoint and the End stands, without a root, at the end that the lost segment's genesis records for the segment before it. The commits between the two were acknowledged and are lost. The control record of the End names where the successor starts (`Survivor`), because the End does not show it.
Without `replaced` such a loss is refused, and nothing ends the head.
A keeper that restarts can be silent for `hint_ttl_secs` plus the time of its start, which can be longer than the wait of a declared loss. So the operator waits longer than that before naming a silent keeper: its answer refutes a wrong statement only if it comes within the wait.
A finished loss answers the same outcome from the record or from the End. Any other repeated call seals again with the whole wait.
Logkeeper alone waits out the quiet window, inside the seal (`TenureWait`), and it holds the database's turn meanwhile.
The wait may take half of the 120 s call (`QuietWindow::admit`), so `keepers.quietMs` is at most 59699. The Terraform modules admit at most 29849, because the keeper fleet module of Logkeeper does.
If the lost head is at another version, the key declares nothing any more, and a loss that still stands needs a new key.
A call that stops between the seal and the name record leaves the rest to any later caller, because the End selects the whole order (`LifecycleActs::finish_sealed_loss`).
The record of that order can be damaged or gone (`rtdb.multi/terminal-evidence-damaged`, told in `rtdb_open_refused_total`). The End itself names the successor, so the timer of the successor still passes the name, from the birth records (`finish_unread_loss`). A repeated declaration is refused, because nobody can compare the two orders. The keys of the lost segment and its copies stay, because only the record says which segment was lost. The exact bytes put back end that; the registers accept no others. Without a copy of them the last segment stays for good.
A repeat, a declaration under another key and the unbound timer of the successor all finish it, and a new key plans the sealed successor instead of a second one.
A declared loss and a pool move end a restore that another caller left pending before they judge the head (`HeadAuthority::settle_standing_restore`).
A suspension and a resume end it under the turn that they seal under, and read the dues there, because a restore changes them. Their seal replaces only the version that the dues were read at.
A suspension of a parked head writes its annex alone, and a restore may claim a base whose annex moved. So the writer compares the standing of the base it hid with the one that the order was judged over (`JudgedStanding`), before it records anything, and refuses another one `rtdb/restore-head-moved`.
A terminal seal and a fork end it before they read the head, the fork for its parent. If the restore was committed, a cut that it undid is refused.
A due that reads the head ends such a restore first, under the same turn (`NodeDueExecutor::classify_head`), so a restored deadline waits for no caller.
A restore that cannot be ended yet fails the due, which waits longer each time.
Every parked restore arms such a due for itself (`DueKind::Restore`), so a restore whose process stopped waits for no other timer.
The restore reads the parked head, arms the due five minutes ahead, and then marks exactly the head it read (`UnmarkedBase::mark`).
A due that finds no mark writes the parked head again with a new revision (`withdraw_unmarked_restores`), so a mark still on its way is lost and the restore reads and arms again.
So no mark stands without its due, and no clock is part of that argument.
The five minutes only keep another node's due from ending a live restore that has not reserved its segment.
A finished restore leaves its due in place, because a clear could take the due of the next restore. It fires once, reads the head, writes it once if it is parked, and is gone.
A pool move does not take this due along, because the move ends the restore first.
A node of a build before this kind of due cannot read its key. It fires every other due of the shard, keeps the one that it cannot read, and names it once in each tenure as an incident (`DueRegisters::repair_page`). Nobody fires that due while such a node owns its shard, so every older node of a pool still stops before the first newer one starts there.
While the due fails, the database does not open, and a read of its head answers `rtdb.multi/log-refused-busy`. The due comes again after at most a minute, without an end. From the fifth failure on, each one writes the warning `A due item escalated` with the key and the error code.
From one hour after the time it was armed for, each failure also raises `rtdb_restore_unfinished_total`, with the database, the minutes since then and the code of the last error, and `RtdbRestoreUnfinished` alerts on it.
The due of an earlier restore can still wait when a new one begins. The new restore then shows the age of that due, so its age can be too high, never too low.
A fire that waits for the turn of its database has not failed and raises nothing.
For the other kinds of due the queue records when the first failure since the last success was settled (`MarkerBody::failing_since`), because a recurring due keeps the time it was armed for through every success. It also records the last failure (`failed_at`), so what an operator is told of lies between two failures and never between two guesses.
A due that cannot even be claimed or settled writes nothing. The runner counts such failures in memory (`DueRunner::refusals`) and tells of them after an hour, for every kind. A panic of an act counts as a failure of its due.
A due that a node moved keeps how long it was to wait (`MarkerBody::waits`, also in its key). A reader that finds it further ahead than that whole wait lets it wait that long from its own time on, and names it as an incident (`DueRunner::bring_back`). It need not know which of the two clocks was wrong. If its own is the slow one, the due fires early by the others, which does no harm: each act judges its time again by the keepers, or does what is owed at any time.
The one place that settles a failure (`DueRunner::fire_work`) counts it as `overdue` from one hour after that time on. `rtdb_due_failures_total` exports the count by kind, and `RtdbDueOverdue` alerts on it.
`DueKind::told` says when each kind tells. A due that the pool of its database does not take tells after an hour for every kind (`FireOutcome::NotHandedOver`). An erase and a restore have alerts of their own. An unbound database can wait lawfully without a bound, so it tells after a day and then once a week. The [monitoring guide](../../monitoring/README.adoc) says what to do for each kind.
An operator cannot restore a managed database. A matching last commit, a release digest and even an operator suspension confer no such authority. Its custodian sends the order under a live custodian suspension with the exact database, epoch, retry key, version and time. A suspension already relied on by another act refuses it.
An operator's restore carries no retry key, so each one is a new order. After a lost answer the operator can send the unchanged request again. A restore is a commit, so once it landed the old `last_commit` refuses the order `rtdb/head-moved`, and nothing is undone twice. An order with a newer `last_commit` undoes what was committed since.
If the restore's own segment lost its keepers before its receipt was stored, no act can end it, and an erase that needs the head stays owed and says so.
A declared loss whose evidence names those keepers gives the restore up (`HeadAuthority::give_up_lost_restore`), answers `rtdb.multi/loss-refuted` because no database was lost, and leaves the database as it was before the restore.
The operator finds those keepers in the refusal of a declaration that names others.
A restore whose receipt is stored is decided, and a declaration cannot give it up. A rewind is then finished from the receipt and the parked base (`Forks::finish_from_receipt`), by its own due or by any act that settles it, and no keeper of its segment is asked. The receipt keeps the fence that closed the segment. It does not matter where the first writer stopped, also when the private head was parked already.
The finisher must read every erase that the receipt names. If an erase ledger answers fewer, the try is refused `rtdb/restore-evidence` and changes nothing, and the next try reads the ledgers again. If a ledger lost an entry for good, no writer can finish the restore, and a Drop ends the database.
Three states have no way on by themselves, and only a Drop of the database ends them. A stamp is a restore to the newest version that undoes nothing and only records a custody dependency. Its receipt keeps no fence, so if its keepers are lost before its head is parked, it waits for a quorum of them with their disks. The second state is a receipt that is proven absent or damaged, or whose key is destroyed. The third is a root, or the history below it, that the finisher reads and that is damaged or gone (`Unfinishable::DamagedBase`). The error of the last try says so, but not what is damaged, so the Drop needs `owed_counters_abandoned` there, and its refusal names it. An error that can pass, as in an outage, ends nothing, also with the statement: `rtdb/restore-evidence` is one, because another reading of the erase ledgers can answer it. The same code tells of a receipt that can be read and that does not fit its record, its head or its proof, and that does not pass by itself. No order ends the database then, and its content stays until the exact bytes are back. The incident of the unfinished restore says so. The Drop then ends the parked base below the restore. For a stamp the order must also name the lost keepers (`lost_keepers`). A receipt that merely could not be read refuses the Drop, which changes nothing. So does a key home that does not answer, that needs a repair (`rtdb.storage/key-home-damaged`) or that knows no key for it. An order that gives the owed counters up (`owed_counters_abandoned`) is not refused there. Only a hosted caller orders a stamp. An operator's restore is never one.
The successor ends as unbound only once no seal to it can land (`loss_can_land`), so a rejected declaration can leave it until the lost head moves on. Until then each try writes a warning with both databases, and an operator is told after a day.
Declared Hot loss uses Logkeeper's quorum judgment at the exact predecessor.
Disposal collects other staged evidence for the database and preserves the selected record.
The historical terminal register port opens records for retained reads and forgets them during proven disposal.
Fresh terminal orders use the keeper head and the versioned evidence family.

### Terminal evidence activation

Quiesce pre-cutover writers before activating this format.
Inventory database-only terminal evidence across the cell and unexpired terminal receipts in each pool.
Control, writer and follower startup reject database-only evidence, and writer startup also rejects unexpired terminal receipts that have no End version.
If the inventory contains retained terminal decisions, use an offline store operation to verify the committed End and match its position and successor memo or ordered split children against the legacy evidence.
Copy each verified winner into the format-2 record at `(database, end_version - 1)` and populate `end_version` on its unexpired receipts after verifying that each receipt refers to that decision.
Re-read the new records and receipts before removing the old keys.
Evidence staged without a matching verified committed End cannot be migrated as a winner.

## Crate boundaries

`register_owner!` uses the declaring package's name as the durable `<owner>` segment when a register family is first declared.
A moved declaration explicitly retains its persisted owner, preserving its register keys and IAM prefixes.
`ControlFamily` declares cell-private register families under the `rtdb-cell` owner.
They include the directory, due queue and fired-due index, tenure fences, and grant roots.
`rtdb-issuer-records` declares the two families read by certificate issuance.
The account register keeps its `rtdb-identity` owner, and the pool-domain binding keeps its `rtdb-cell` owner.

`rtdb-cell-records` owns the durable directory, receipt, enrollment and lineage contracts and the `Standing` head annex.
It orders route journal pages under a control-provided appender authority and publishes names through a control-provided route port.
`rtdb-cell-membership` depends on records and owns membership publication, gossip, ranking and routing.
`rtdb-cell-due` depends on both crates and owns timer invitations, shard scheduling, reports and the fired-due index.
`DueStore` shares register access with the directory and keeps the timer maps and notices local to the process.
`rtdb-cell` supplies the timer executor and remote disposal transport, drives lifecycle acts, and supervises writer residency.
`rtdb-pool-feed` owns the pool change feed over Logkeeper's head-advance stream, including its positions and continuity checks.
The host supplies the projection from the annex's `Standing` with each keeper advance, and the feed refuses a decode error when it selects the advance.
`decide` is the pure core of the lifecycle act, with no consumer outside the lifecycle.
`Seat` supervises one placed writer for the cell's residency, its only consumer.

`rtdb-cell` and the issuer use the same `PoolDomainRecord` declaration to address and decode the durable binding.
`rtdb-edge` ranks candidates with `CellRouter::ranked_members` over the published `PoolView`, which is built from `MemberRecord`, the format of a control register family.

## Pool membership as a log

A pool's published membership is three register families, not one record.
The membership log (`membership-log`) holds one create-only entry per log version, carrying the members that joined, changed their advertisement or left; its key is the linearization point, so two refreshers racing for a version write it once, and the loser folds the winner's entry before diffing again.
A checkpoint (`membership-view`) is the advertised membership at one log version, split by node into `MEMBERSHIP_VIEW_SHARDS` create-only shards that readers fetch concurrently.
The summary (`membership-summary`), replaced by CAS at every refresher publish, names the log version, the newest checkpoint, the retained log floor and the refresh deadline, and holds the observed live members' leases and load plus whether the census was complete.
Every projection uses the held publication strictly before its refresh deadline on the membership lease clock.
A usable publication conveys a live lease only while its expiry is strictly after the same clock reading.
A pool envelope requires a fresh, complete publication and reads it from memory.
Membership supplies job dispatch with live, undrained workers from the pool's current publication.
After TLS the job sender rechecks the worker's lease and publication and requires the certificate to name the selected cell, pool and node.
It also checks that the current publication still identifies the same worker and endpoint.
The worker checks the writer in turn: each job reads the writer's exact advertisement, one register read beside a whole build.
The zone peer cache answers a range in milliseconds and saves only a provider read, so it judges its asker by the view in memory and reads no register.
The certificate's member role authenticates the node identity, and the worker role comes from that node's advertisement.
Membership projects Control discovery, ranking and exact peer admission from the dedicated roster CAS.
The certificate authenticates the Control node.
Before releasing a framed request, the outbound Control dial compares the selected registration with the live entry in the current roster.
A node judges an order of Control by the same roster (`peer::control_entries::ControlEntries`).
It reads the entry anew for every order, so an order costs one register read and a process that was taken out of the roster orders nothing more.
A read, and the notice of a root rotation, use a kept entry until the lease that it states ends.
The route journal and class work still contend on their own ordered resources using the elected process incarnation.
The publisher reads the exact key of each retained advertisement omitted from a listing, including when the listing reaches a complete final page.
An unresolved exact key keeps its advertisement in the log without a lease and withholds complete coverage.
A pool's node and follower relay listeners and Control's authenticated data-peer ingress use the same membership projection.
It rejects another cell, pool or role before opening the certificate's exact advertisement key.
The advertised writer key must match, and expiry is compared after the read settles.
The record of a follower, an analytical reader or a Control process names no key, so these are admitted by node ID, role and lease alone.
A node ID is the ID of the ECS task, and a process keeps its key for its life, so a replaced task has another ID and a renewed certificate has the same key.
Membership supplies the positive writer evidence used by a redirect, first from the current local publication and then from a direct observation.
After a failed dispatch dial, Membership may supply a changed address for the same eligible writer from its exact advertisement.
Control sends a fence-recovery frame only after the peer certificate matches the selected advertisement's cell, pool, member role, node and writer key.
A census member with no born head is settled by a permanent unborn fence, never by the expiry of a fork reservation.
Before deleting the reservation record the reserving pool records the fenced fork id in the create-only UnbornBirth register.
A later disposal call can still answer retired-unborn after the pool address has gone.
The admitted rebuild shares one monotonic cutoff across Home enumeration, route and membership reads, and recovery peer exchanges.
If the cutoff interrupts an enrollment page, the rebuild keeps its existing loss admission for the retry under the same rebuild identity.
A member record splits into its advertisement (`MemberAdvert`: node, instance, build revision, zone, role), which enters the log only when it changes, and its lease (`MemberLease`: expiry and utilization), which only the summary carries.
Every `COMPACT_EVERY` entries the refresher writes a checkpoint at the summary's log version, then retires log entries at or below the previous checkpoint and checkpoints older than it, so a reader of the previous summary still finds what it names.
A reader whose log version is at or above the summary's log floor catches up from the log; an older one reads the checkpoint and the entries after it.
Gossip ships a follower the summary and the log entries after the log version it holds; a follower older than its peer's retained log reads the checkpoint from storage, so no exchange carries a whole membership.
Identity issues the gossip channel for the advertised member after authenticating the exact cell, pool, member class, node and writer key.
The listener dispatches this ALPN only to the passive membership view and does not authenticate a client.
The client checks the same handshake after decoding a complete reply before handing the result to membership.
Member records are read concurrently.
A failed advertisement read leaves the census incomplete while readable members remain eligible for placement.
The refresher retains the last readable advertisement without renewing its lease until an exact read establishes withdrawal or a replacement.
An incomplete view allows positive lookups.
Placement accounts for each counted unreadable advertisement as a saturated node and requires an enumerated census.
Absence, total pool headroom and member-derived balancing pressure require a complete view.

A pool publishes its envelope (round 28 converged item 3), its limits and headroom in one record, through `rtdb.cell.v1` `Cell.PoolEnvelope`, for clients placing databases and for Control deciding when a class needs another pool.
The limits (`PoolLimits`: the node bound `maxNodes`, the databases one node holds awake, a database's retained-byte quota and largest record) are the pool's node configuration, which every node of the pool runs under.
Membership projects fresh placement capacity separately from observed load.
An enumerated unreadable member counts as saturated when computing a safe weight.
Insufficient headroom requires complete coverage.
Control reprojects capacity after reading class, storage domain and Open route admission.
The headroom (`PoolHeadroom`) is the pool's membership summary: its version and refresh deadline, the live and draining nodes, and the free share `1 - utilization` summed over the live nodes taking placement.
A node answers from the complete `PoolView` it already holds (`PoolEnvelopeSource`) in time linear in the pool's members.
It refuses Unavailable until it has a complete view.
A client replaces a pool's envelope only with one at a higher summary version.

For R46, one live control member owns balance work for a pool class by rendezvous on the class.
The owner's process incarnation and work are held in a cell-admin CAS register, `pool-class-balance/<cell>/<class>`.
Membership publications wake the owner and it drains a Closed pool through the ordinary source reservation, destination admission, source seal and adoption.
The destination must be Open, have fresh headroom, and share the source's pool class and storage domain.
Hosted Attach uses the same class and domain policy for a prepared fork.
The destination appender reserves a birth and pins the destination before any source seal.
Its reservation advances the pool cursor and carries no database id.
An admitted birth can publish into a pool that has since begun draining and holds its reference until publication.
The destination adopts the child before publishing its first route, at generation one.
The preparation disposition links the original signed birth and owner to the publication outcome across a change of pool.
Every family member's route locates it for erase propagation within the storage domain.
The route reservation records the move identity and exact source generation.
Control records successful adoption before publishing and recording the completed departure on the source.
Before adopting, the destination folds the source End and records the physical pool of each undisposed retired or unplaced owner database.
The cell-scoped `owner-pool` register is keyed by home database and owner database, so later moves retain locations from earlier pools.
Source move fencing checks those owners in their physical pools.
The permanent disposal receipt, after keeper time proves its key leases elapsed, retires the location on lookup or move replay.
The hosted writer's opener supplies the cell resolver to both home and remote owner construction.
Tenure transfer keeps the same work and its publication phase so a restart can resume without a client retry key.
A different terminal source decision can win the source seal while a balance move is admitted.
The owner then journals the release in the destination and leaves the source route for disposal.
When the class owner finds a Closed pool without references, its journal appender verifies the scan at the same bounds CAS that retires the pool.
The scan covers what a node of the pool still has to do (`pool_still_needed`): the routes that name it, the attaches of forks that were prepared in it, every armed timer, and the segments that a moved database left.
No timer belongs to the pool itself, so each one that holds it names a database.
A disposal can wait without a bound, for a legal hold or for the last fork that reads a file of the dropped database, and holds the pool as long, because no other pool takes it over. One node is enough for that.
A refused `RetireIfEmpty` answers `PoolNotEmpty`, which says what was found first (a route, an attach, a timer or segments that were left), when a timer fires next, and whether the pool drains.
The database is named only to a chain that may also list the databases of the cell: every pool, the whole cell and Read. The log of the control process that appends to the pool's journal names it always, together with the kind of the timer. `RtdbDueOverdue` tells of a timer that keeps failing.
A pool drains before the scan that lets it close, and a preparation and the claim of an attach write their own record before they ask whether the pool drains, so one of the two finds the other (`RTDB.System.Multi.PoolRetirement`).
A retirement that finds the pool in use only after it drained is refused and leaves the pool draining.
Nothing opens a draining pool again. A pool that is wanted back needs a new name.
After Closed-pool work, the owner uses the newest pool envelopes to balance Open pools.
It compares physical appends with R20 capacity, ingress reads with R13 serving capacity, and settled journal position changes with a one-hour cursor retention budget.
At 85 percent occupancy it ranks database contributions in the pressured dimensions.
The same-class and same-domain destination must retain its placement headroom and stay at or below 70 percent after the move.
An unobserved destination dimension cannot accept an incoming load in that dimension.
The journal observer samples on membership publications and the balancer runs without a timer. Move recovery scans every five seconds beside it.

Nodes include their [writer append capacity and submit grouping estimates](log.md) in member renewals.
The observation follows the lease into the membership summary and does not enter the membership log.
`PoolLimits.writer_appends_per_second` gives the lowest fresh estimate in whole Logkeeper batches per second among live, undrained nodes that have observations.
`PoolLimits.writer_submits_per_batch` gives the lowest fresh per-node mean among those nodes, in thousandths of a submit per Logkeeper batch, rounded down.
Each node measures grouping over the same rolling one-minute window as append latency, counting submits in each acknowledged physical batch that group commit sent.
Each observation ages out independently when its newest sampled completion bucket leaves that window.
The R46 placement load in the same lease counts the last minute's acknowledged nonempty appends and R13 ingress reads.
Its exact totals include all observed databases.
Its bounded per-database counts retain the largest observations so Control can identify which databases contribute load.
`PoolLimits.writer_submits_per_second` multiplies the two estimates at their declared scales, rounds down to whole submits per second, and saturates at the unsigned 64-bit maximum.
The two minima make the product conservative across the observed nodes even if their lowest values come from different nodes.
Grouping rises with load, so submit capacity at low load is a lower bound: it reports capacity at the observed grouping and never overestimates by assuming fuller batches.
A stale summary or no eligible append observation leaves all three fields absent, and no eligible grouping leaves both submit fields absent.
An observed rate below one whole batch or submit per second is present as zero.
The capacity is for one writer in the addressed pool, so a split policy can compare it against the client's existing range submits per second without another per-database demand field.
The cell.v1 fields are additive, and current membership readers accept earlier leases with no grouping.
Coordinate the upgrade of membership participants before enabling the signal because older readers reject populated observation fields they do not recognize in the internal JSON records.

## Read followers

A member advertises one of `Node`, `Worker`, `Follower`, `AnalyticalReader` or `Control` (`rtdb-cell-records::records::MemberRole`).
A read follower and a stateless analytical reader are two roles, not one.
A follower runs under a `PoolRole::Follower` certificate and serves the reads its pool's nodes relay to it.
It writes nothing: a node of its pool keeps its served claims, and it starts only once one can ([log](log.md)).
A reader runs under a `PoolRole::AnalyticalReader` certificate, and only Flight SQL tickets planned by a read-write node reach it (see [Stateless analytical readers](#stateless-analytical-readers)).
`MembershipAgent::new` takes the role the process's certificate names and refuses `rtdb.cell/member-certificate-role` unless that role runs the kind of process that the member role names (`PoolRole::runs`): a `Member` certificate cannot advertise `AnalyticalReader`, and an `AnalyticalReader` certificate cannot advertise `Follower`.
`PoolView` holds readers apart from its followers, so no relay ranking, follower count, read placement or scaling ever sees a reader.
`PoolView` keeps the pool's followers beside its nodes, and `PoolView::followers` ranks the live, undrained ones for a database by headroom-weighted rendezvous (`rank::follower_order`), as `placement_order` ranks nodes, so every node relays one database's reads to the same followers.
Followers serve caller-bounded reads and writer-certified head reads after they apply the required cut.
A certified read uses the database's first k eligible rendezvous ranks.
The writer chooses k from the larger of the current and previous minute counts of certified reads for that database, divided into bands of the class's follower read target.
A per-database ticket rotates first choice within the prefix, and the ingress tries available peers inside that same prefix.
An empty prefix or failure to open any peer refuses a certified read.

### Follower count (Bijection R13, R13b)

RTDB alone sizes a pool's read followers from the read demand its nodes observe; the client sends no demand signal, and no deployment input sets their count (`spec/control-plane.allium` `ReadFollowerScaling`).

Demand is counted where reads are routed, never where they are served.
A node's one routing point for a client's bounded read is `PoolAdapter::reader` (`rtdb-host::process`), which `DataService::reader` reaches only with a `ReplicaRead`, the token `ReadConsistency::of` mints for a read bounded by its own min cut or exact position.
There, before choosing between the follower its pool places the database's reads on and its own followed replica, the node counts the read (`rtdb-host::read_demand::PoolReadDemand::place`), so a read relayed to a follower and one the node serves itself count alike.
A read a pool member relayed to the node is served there uncounted: the node that relayed it counted it.
The certifying writer also counts each certified head read exactly once, including when no follower accepts the relay.
Each node registers the shared series `rtdb.pool.bounded_reads` with the `cell` and `pool` dimensions (`rtdb-metrics::MetricScope::Shared`).
The cell renders `deployment.cloud.metrics.namespace` as `rtdb.metrics` in the non-secret deployment document.
Cloud configuration requires this destination, so a node always starts its CloudWatch exporter even when a secret supplies its engine settings.
The exporter publishes `rtdb.pool.bounded_reads.count` once a minute with unit `Count`, so the per-minute `Sum` over the pool's nodes is the pool's bounded read demand.
The pool's IAM grant and alarms use the namespace from the same deployment document.
A follower counts nothing and publishes nothing.

Nodes always run, so the demand series exists while the pool has no follower, and the floor is zero (`pool-classes.json` `followers.min`, the release manifest's `pool_classes`).
A deployment names and sizes its pool classes in `rtdb-cell`'s `pool_classes`, which states no follower sizing: `followers.min`, `followers.max` and `followers.target` are RTDB's for every class.
While the pool has no follower, `Mover::read_follower` finds none and the node serves every bounded read from its own followed replica.

`rtdb-pool` scales the follower ECS service with two Application Auto Scaling step policies, each setting an exact capacity, on two CloudWatch alarms over that `Sum`:

* *demand*: in ALARM after 3 consecutive minutes with at least one bounded read; its policy sets the count to the band the minute's demand reaches, band `k` being `[k-1, k)` times `followers.target` per second times 60, from 1 to `followers.max` (the last band open);
* *idle*: in ALARM after 15 consecutive minutes with none, or with no node reporting; its policy sets 0.

An alarm with an Auto Scaling action invokes its policy once a minute while it stays in ALARM, so the count follows the band as demand moves.
Each policy's cooldown, 300 s, spaces the lower counts it sets.
The two alarms are never in ALARM together, and demand that comes and goes between their windows moves neither, so the count does not flap.
The windows, the cooldown and `followers.target` are owed to measurement (E14).

Why step scaling with exact capacities rather than target tracking: target tracking scales a per-capacity metric in proportion to the running count, which from zero stays zero, and a per-capacity metric has no capacity to divide by at zero.
Metric math over a running-follower count would need that count as a metric (ECS Container Insights, which the cell does not enable, or a series followers publish, which only a running follower can).
An exact-capacity band is a function of the pool's demand alone, so it needs neither.
Why AWS-native scaling rather than a control-process scaler: sizing is a platform act on a deployment resource (the ECS service's desired count), which the platform already owns for nodes and workers (R8); the measurement stays in RTDB, and the only RTDB surface is one counter on the existing metric export path.
The data path makes no AWS call: the routing point increments an atomic, and the exporter, a separate Active Object, publishes on its own step.
A new follower takes its share once its member record is published, since nodes place a database's reads on their pool's followers by rendezvous over membership; no node is reconfigured.
A hot database's certified demand widens its rendezvous prefix as more followers become available.

A follower scaled in drains on `SIGTERM` (`rtdb-host::follower::drain`, bounded by `FOLLOWER_DRAIN_WITHIN`, 20 s, inside its task's 30 s stop timeout): it closes `rtdb-edge::relay::FollowerRelays`, a Monitor Object over its relayed reads in flight, so its peer end refuses a new relay `rtdb.edge/follower-draining` (Unavailable) and the node relays to its next follower or reads itself; it advertises its member record draining, so placement drops it (`MemberRecord::is_follower`); and it waits until every relayed read's permit, held on that read's stream, is back.
Its member record is withdrawn when its membership agent stops, after the drain.

## Where a database lives

Cell.Create decodes the typed birth placement and retry key after service admission.
The lifecycle desk receives that placement with its caller-scoped retry key, and the adapter verifies the returned birth against the admitted database and feed key.
The first Create of an id reserves it in the birth record with the caller, the digest of the request and the pool.
The same caller continues that birth with the same request under every later retry key (`Provisioned::owned_by`), also after the first key expired.
A continued birth is dispatched as a retry, because its own birth root and head are no other database's. Both are create-only under the id, so two attempts make one database.
A birth that finished answers the same outcome again, or `Moved` once its database left the pool it was born in. While that pool drains or is closed, a later key is refused `rtdb.cell/pool-closed`. An id that ended stays spent (`rtdb.multi/planned-ended`).
The unbound timer fires 420 s after an attempt stopped. It ends no birth that its caller can continue.
It gives a born database the name that the Create reserved, and the first writer signs the birth.
An unborn one keeps its id, its name and its pool for 7 days from the first request (`Provisioned::held_until_micros`).
The reservation and clients share `rtdb_history::lineage::UNBORN_HOLD_MICROS`.
The deadline schedules review and supplies no evidence that a particular database was never born.
The timer stays armed and asks again every 420 s, so the pool cannot retire over the birth.
Each review of a birth that still waits puts it into the gauges `rtdb_births_awaited` and `rtdb_births_awaited_oldest_age_seconds` of its node (`AwaitedBirths`).
After the 7 days, or at the next review once the pool drains, the timer fences the unborn id for good, and disposal frees the name. The caller then begins again under a new id.
It still ends a born database whose name another one holds, or whose pool is closed.
Control arms that timer before it writes the birth record, so no record is left without an end. It reads the pool again between the two: a pool drains before the scan that lets it retire, so either that scan finds the timer or the reservation finds the drain. It takes the timer's deadline from the time of the pool's keepers. It refuses a taken name before the record. A name that is taken after that read leaves a record with the same end.
It also refuses an id whose head slot is used or fenced before it writes a record (`ActDispatcher::arm_birth`).
`CreateDatabase` with a `database_id` follows the same rule. The same administrator repeats the call and gets the database.
Without a `database_id`, and for the operator's `create`, every order plans a new id, so no later order can ask for the first one. The caller orders the create again. If the name is then taken, an earlier attempt has finished or can still finish.
Once an attempt that never bound its name has ended, the name is free, although the disposal of what it left can wait for days or for a legal hold.
A genesis declaration fixes its name, id and pool for good, so the timer names a born genesis database and leaves an unborn one to the control process, which repeats the declaration at every start.
An unborn genesis id has no 7-day limit, because the deployment could not begin again under the same name. It ends when its pool drains.
A first claim that meets a birth of its own reservation is dispatched again as a retry, so the caller gets the database that its later key bore.
Any other Create of a reserved id is refused `rtdb.multi/claimed-id-taken`, and one of an ended id `rtdb.multi/planned-ended`.
The refusal of a lifecycle order carries `EFFECT_NOT_APPLIED` only if no attempt at it was recorded until then, or if it was decided to do nothing.
Without such a decision it does not say that the order can never take effect: another send of it that is still under way can do it later.
Two sends under one key can run at once, so a later attempt marks the receipt (`ordered_again`) before it acts. The first attempt speaks for the key only if it finds no mark after its refusal.
The desk knows the first from the receipt (`receipt_step::nothing_recorded`) and Control from the reservation of the birth or of the fork. `OrderRefused` carries it, also between nodes, and `status::Refused` alone turns it into the effect.
Any other refusal is `EFFECT_MAY_HAVE_APPLIED`, whoever is refused and why, so such an order stays open until it is answered or its key expires.
The caller can have lost its right after an attempt that took effect, so it must not conclude that nothing was done. It repeats the request with a chain that admits it.
The caller whose birth ended unborn is told exactly that when it repeats its request, under any retry key: `rtdb.multi/birth-ended-unborn` (`BirthEndedUnborn`). It has nothing to delete and creates under another id.
Before disposal the birth record and the fenced head slot prove it. Disposal then writes `UnbornBirth`, a digest of the id, the caller and the request, which is never deleted, so the answer never lapses. Another caller, or the same one with another request, gets the answer of any ended id.
A caller that reaches the database of that birth is told so (`DatabaseIdTaken`), and any other gets the same `Forbidden` as for a grant that creates nothing.

A chain header may have 7168 bytes, and a longer one is refused `limit_exceeded` before it is read.
The pool names of a chain stand in both delegations and in the leaf, so 32 names of 42 bytes fit and 32 of 63 bytes do not.
Not built: the list could stand once. The leaf would carry it, and each delegation the SHA-256 of the sorted list that it allows, so a delegation with a digest passes on exactly that list and no part of it. A chain then grows by one list and 64 bytes, and 32 names of 63 bytes take about 4 KiB of the header.
The verifier would hash the list of the leaf and compare it with each digest before it takes the ceiling from it. A signer that wants to narrow the list has to be asked for a new delegation, where it can narrow alone today, and an old verifier has to refuse the new form and not read it as a chain without a ceiling. So it is a new version of the token, admitted by every node before anybody signs one.

The pool's `head/` registers and the cell's `route/<cell>/` register are the only authority for which pool holds a database (round 28 G3); a client's copy is a hint.
A route record carries its claim's `incarnation` and a `RouteGeneration`: 1 when a vacant name is claimed, one more at every change of the route's pool.
A client stamps its hint with the generation and replaces it only with a higher one, so a lazy correction never regresses.
A pool move's receipt (`LifecycleOutcome::PoolMoved`, answered to the operator as `Routed`) stamps the generation of the route that names the destination, as does a route repair.
A route is forgotten only at the stamp (incarnation and generation) its disposer observed, so a stale disposal never removes a newer claim or placement.
A request for a database at a pool it left is refused `Moved { pool, generation }`, a `RouteRefusal` leaf (`rtdb/moved`).
Every refusing site (a wake's `Outcome::Elsewhere`, a directory read, census or footprint of an `End{Moved}` head, a restore chain, a serving scope) resolves it through `ControlRecords::departure` from the head that it read and one read of the route.
`Gone` is final for its reader, so only an ended head answers it.
A live database that left this pool answers the route's pool and generation once the route names the pool that holds the head, and `rtdb.multi/move-in-flight` (Unavailable) until then.
A pool that never held the database answers `rtdb.node/database-not-held` and does not name the pool that does.
The Verus area `departure` states this decision.
The source's head and name name only the next pool of a chain of moves, so no refusal reads them for the destination.
A capability's footprint or census read of a covered database that another pool binds, whether it moved there or was born there, is refused `Moved` with that binding's route pool and generation (`head_evidence::Binding`), since a chain names no pool; an uncovered one, or one outside the caller's audience, is Unauthorized ([Footprint reads](trust.md#footprint-reads)).
A client re-pins through `rtdb.cell.v1` `Cell.Route`, which any node of any pool of the cell answers from the route register as `DatabaseRoute { pool, route_generation }` (`HeadAccess::route`); it wakes nothing, reads no log, and confirms that the route's pool binds the database, so a move whose route has not been rebound answers Unavailable. That too is told only to a grant that covers the birth key: route, scope and footprint questions judge coverage before they read the name or the head, and answer any other grant `Unauthorized`.
A grant that covers the birth key and whose pool ceiling does not cover the serving pool is answered `Unauthorized { outside_pool_ceiling }`, which names no pool and says that a wider ceiling helps (`address_step::pool_told`).
A capability of any pool of the cell reads it under Read on the database's birth key, a configured principal under Read on its name.
The surfaces render it typed: `rtdb.data.v1` `Refusal.moved`, `rtdb.error.v1` `ERROR_KIND_ROUTE_MOVED` with `RouteRefusal.moved` (gRPC `NOT_FOUND`, also Flight SQL), and pgwire SQLSTATE `08004` with the pool and generation in ErrorResponse fields `j` and `k`.

### Who ends a state that asks the caller again

A caller is told to ask again only where something ends the state without that caller.
Every timer below is durable, and any node of the pool can fire it, so a node that dies delays it and does not lose it.
A pool without a node ends nothing until one comes back.

| State | Answer | Who ends it | After how long |
| --- | --- | --- | --- |
| A birth has a record and no head or no name | `rtdb.multi/database-under-way` | The `Unbound` timer ends the database, or binds the name where its caller chose the id. An operator can drop it by name before, once it has a head and its claim of the name stands. | 7 minutes after the last attempt began |
| An id that its caller chose, unborn | the same, by id | The caller's retry, or the `Unbound` timer. The caller's repeat is then refused `rtdb.multi/birth-ended-unborn`. | 7 days from the first request, or when the pool closes |
| A declared genesis database, unborn | the same, by id | The deployment repeats the birth. | As long as it is declared and its pool takes births |
| A prepared fork | the same, by id | An attach, a discard or the `Fork` timer | The expiry that the preparation names |
| A fork whose attach stopped | the same | Control finishes the attach (`recover_attaches`). | The next scan, every 5 seconds |
| A move whose route is not published | `rtdb.multi/move-in-flight` | Control finishes the move (`recover_moves`). | The next scan, every 5 seconds |
| The successor of a loss that is not sealed | the same as for a birth, by id | The seal accepts it, or the lost head moves past the version that the seal replaces and the `Unbound` timer ends it. | No bound while neither happens. The name still leads to the lost database. The alert `RtdbDueOverdue` of kind `unbound` tells an operator after a day and then once a week, and `monitoring/README.adoc` says what ends it. |
| An ended database whose disposal waits | none: it is gone by its End | | A legal hold or an unread log can keep its birth record for ever, and that of a lost database always stays. |

A name that nobody ever claimed is `rtdb.multi/unknown-name` for an operator and gone for a reader.
Both answers are final.

### Who finishes an act whose process died

Each act below writes a durable mark before its effect.
The table says who finds the mark when the process dies between the two.

| Mark | Who finds it | After how long | What users see until then |
| --- | --- | --- | --- |
| The claim of a due item | The node that owns the shard next. A node that drains gives its claims back itself. | When the claim runs out, at most a minute, and the next review of the shard, every 5 seconds. At once after a drain. | The timer is late. |
| A Resume whose annex says `Resuming` | The next wake or due item of the database, or the next Suspend, Resume, Restore or Drop under any key | With that wake or order | `rtdb/resuming` |
| A Suspend | Nobody has to: one seal parks the database and suspends it. A head that was fenced before the seal is served again by the next wake: a request, or a due item that needs the writer. No timer opens it. | With that wake | The writer changes. The caller repeats the Suspend. |
| A route that says `Moving` | Every control process (`recover_moves`) | Two scans, every 5 seconds each | `rtdb.multi/move-in-flight` |
| The balance work of a pool class (`ClassTenure`) | The control process that ranks first for the class takes over the holder and its work. | The next publication of a pool's membership, about every heartbeat. A step that fails for an hour is an incident. | As for a move |
| A fork whose attach is claimed | Every control process (`recover_attaches`) | Two scans, every 5 seconds each. After an hour an incident. | `rtdb.multi/database-under-way` |
| A birth or a prepared fork | The `Unbound`, `LateBirth`, `Fork`, `ForkStaging` and `ForkEdge` due items, each armed before the act | The section above | The section above |
| A Restore | The `Restore` due item, armed before the head is hidden, and every wake | With that item | The database is stopped. |
| A Drop that ended the head | The `Dispose` due item, armed before the End | With that item | None: the database is gone. |
| An erase whose record landed and that no descendant was told of | The `HeldCopies` due item, armed before the record of every erase. It has the database's writer write the ledger entry, raise the masking mark and arm the items of the next row. It stays while the record can still land. The next open of the database does the same. | With that item, or at the next open | The database itself hides the rows. A fork still shows them. The caller has no answer. |
| An erase that its descendants were told of | The `Erasure`, `AfterErase` and `ScopeJob` due items | With that item | None: the rows are already hidden. |
| A Publish, or the root of a flush | Nobody has to, so no due item is armed. What stands in the log is taken up by the next writer, and what does not is uploaded objects that no root names. The collection of the database removes them. | At the next open or collection | None. A caller of the Publish repeats it and gets the decision that stands. |
| A Drop that was judged and did not end the head | The `Dispose` due item, armed before the Drop is judged. It tells an operator (`rtdb_drop_unfinished_total`), who looks at the legal holds again and repeats the Drop or resumes the database. | After 30 minutes, and again about every minute | The database stays stopped, as [below](#receipts-of-a-suspension). |
| A fence rebuild that is not published | An operator, by the same rebuild identity. Every control process reports the identity as an incident (`report_open_rebuilds`). | After 30 minutes, which one call can take, and again after each 30 minutes | The fences of that one lineage are refused. |
| A terminal revocation that the published grant roots lack | Every control process (`run_revocation_carry`), and each start of one | A minute. After three minutes of failures an incident. | Reactions to the events of the revoked writer go on ([What a revocation stops](trust.md#what-a-revocation-stops)). |
| A member of a rebuild census whose disposal began | An operator, who reads it in the census | No bound | A frozen member is stopped. |

### What stands still while Control or a pool is away

The marks above are found, but some only by a process that can be away itself.
Every mark lies in a register or a log, so none is lost: the work goes on when the process is back.

Without any control replica, reads, sessions and commits without a retry key go on, and so do wakes, parks, failovers, moves between the nodes of one pool, erases and the timers of every pool.
These stand still:

| What | What users see |
| --- | --- |
| A commit under a client's retry key, and the question how such a commit ended (`BindReceiptBirth`, `ReadReceiptBirth`) | A commit that landed already, sent again by the same caller with the same content, gets its receipt from the log of the database, and so does the question. Every other one is refused as unavailable, with `prior use unknown`. Nothing is written. The caller repeats it under the same key. |
| The first start of a node in a pool, and the first one with a wider clock policy (`RegisterReceiptPolicy`) | The node ends with an error before it serves, and is started again until Control answers. Every other node starts without Control: it reads in `pool-clock-statement` that Control already waits for its policy. |
| A new database and the attach of a fork (`CreatePlaced`, `ClaimRoute`, `AttachPlaced`) | The call is refused or its outcome stays unknown. The caller repeats it. |
| A move to another pool, and the balance between the pools of a class | A database that is under way stays stopped, with `rtdb.multi/move-in-flight`. |
| The route of the successor of a declared loss (`SucceedRoute`) | The declaration does not finish. The caller repeats it. |
| The operator's own calls | No connection. |
| The last registers of a dropped database, and expired key births | Nothing. `RtdbDueOverdue` (`dispose`) and `RtdbKeyBirthsLate` tell an operator after an hour. |
| The reports of an unfinished rebuild, attach or balance | Nobody is told. |

Why both are safe, and what could still be done for new keys, is told in [a page of its own](control-outage-proposal.md).

`RtdbPoolSilent` tells an operator when no control replica sends metrics, so an hour without Control does not pass unseen.

A pool without a live node serves nothing, and the due items of its databases wait: erases, drops, restores and births under way.
Nobody else takes them, and no due item of that pool reports itself, so the only alert is `RtdbPoolSilent`, which ends an hour after the last sample.
A move or a fork attach that needs that pool waits as well. Control reports the attach after an hour.
The legal deadline of an erase runs on meanwhile.

### How long a process may take to stop

A container that has not stopped at its limit is killed, whatever it does then.
Each part of a stop has its own time, and together they fit the limit.

| Part | Node | Follower | Worker, Control | Edge |
| --- | --- | --- | --- | --- |
| The drain | 80 s (`DRAIN_WITHIN`) | 20 s (`FOLLOWER_DRAIN_WITHIN`) | none | none |
| The components stop and are joined | 8 s (`STOP_WITHIN`) | 8 s | 8 s | 8 s and `shutdown_grace_secs`, 0 by default |
| The cleanup | 1 s | 1 s | 1 s | 1 s |
| Together | 89 s | 29 s | 9 s | 9 s |
| The limit of the container | 90 s | 30 s | 30 s | 30 s |

A component that has not stopped by then is aborted, and the process ends without it.
The log names it under `rtdb.incident` by the line that added it to the process, and the process ends as failed.
A node's drain starts 20 moves a second (`drain_per_second`), up to four at once to each node (`MOVES_PER_NODE`), and one move has 30 s.
The node that takes them admits each by its own memory and open slots.
One that hangs therefore holds up only the databases that go to it, each for 10 s, and then the next node is asked.
Two nodes that drain at once may choose the same target. It admits up to four from each, and the rest wait in its queue or are refused.
The drain makes two passes over what is held, and beside the first it waits up to 20 s for the acts that run on the node.
The parts of a drain have no shares of the 80 s.

A move first fences the database at this node and then asks a target to take it. What an interruption leaves depends on where it comes:

| When | State of the database | Who takes it over |
| --- | --- | --- |
| Before the fence | still served here | the drain tries no second time; at the end of the process it is as after the death of a node |
| After the fence, and the target refuses, drains itself or has died | served by nobody, every acknowledged write is in the log | the drain asks the next node of the rank in the rest of the 30 s (`hand_over_to`) |
| After the fence, and the target does not answer | served by nobody, or by the target if it seals late | the drain asks the next node after 10 s (`TARGET_WITHIN`); both would seal over the one handed version, so one takes it |
| After the fence, and the target died after it sealed the head | the head names the dead target | the first request once the target's member record is gone, at most 30 s |
| No node confirmed it before the drain ended | the head still names this node and its segment is fenced, unless a node that did not answer sealed it late | the first request once this node's member record is gone, which the end of the drain removes |
| The 80 s end with databases that were never moved | the head names this node, its segment is open | the first request once the member record is gone and the keepers have not heard this node for `q` |
| The process is killed before the member record goes | as above | the same, but the record first runs out after at most 30 s |

Every row ends in the ordinary takeover: the next writer opens from the head, fences what is not fenced and replays the log. No state needs an operator.
A request or a due starts it. The `awake` timer does not, because nothing arms it for a database whose node has gone; only a takeover of an erase hold does.
A database that nobody asks for and that owes nothing stays as it is until somebody asks.

When the time is short, the drain gives way first: its future is dropped at 80 s, and the moves under way with it.
The stop (8 s) and the cleanup (1 s) keep their own time and never start later for it.
A target that already has the request goes on and takes the database, because it runs a handoff to its end.
The second left of the 90 s is for the runtime. If a component uses it up, the container is killed, and that costs at most the 30 s of the member record.
The metric exporter gives up its last export after 5 s, so an outage of the metric service does not look like a component that hangs.

### Regional import admission

Control stores the original route reservation in `BornReplacement`.
`PublishBirth` uses that nonce as the route incarnation, whereas a fresh claim or a second reservation in the same pool has a different identity.
The designated peer checks its Cell generation on both sides of wake and returns the held scope only after the ordered writer grant and the observed Hot segment agree.
Control compares the scope to the birth and publishes through the route journal under that reservation.
A failed final source observation can withhold the reply even after publication.
An exact retry reopens the durable evidence.
The request does not keep a writer lease through route publication or give a later caller permission to skip normal scope admission.

Restore compares the signed opening with the original pool and the recorded source time.
The route incarnation survives a legitimate move, while a forgotten and reclaimed route cannot stand for this birth.
The writer independently opens the committed birth object before selecting the imported restore floor.

### The route journal and feed

The adapter passes typed database identities to the directory for Route, ServingScope and ConfirmScopes.
A caller that knew an earlier writer epoch asks `WriterContinuation` whether it may go on under the writer that serves now.
[`continuation`](../../rust/crates/history/src/continuation.rs) decides it from one observation of the head: the epoch, the epochs it retired and the restore that opened its incarnation belong together.
The history contract is shared with embedded stores, whose observations name their own restore log positions.
A wake or a failover continues the earlier writer.
A resume or another in-place restore breaks continuity, even when an awake restore keeps the epoch.
A restore of a suspended database also retires its epoch, and the answer names the restore.
ConfirmScopes retains request order while checking each database's authority and current scope.
It then asks whether the region of the cell still answers (`PoolLog::require_region`), because its caller goes on sending rows that it already holds on this answer. ServingScope does not ask.
The floor evidence routes receive typed databases, and the census route receives a typed database and positive expected head version for each query.
RetainedFootprint decodes each database separately and carries malformed identities only to their corresponding refusal entries.
It judges first whether the caller may read footprints at all, so a request without a database tells a caller whether it still has that right.
The adapter passes a typed pool and page limit to RouteChanges and RouteSnapshot.
RouteChanges also receives the decoded position and bounded wait, and RouteSnapshot verifies its continuation after checking Read on the whole cell.
Each pool has its own permanent CAS at `route-journal-bounds/<cell>/<pool>/bounds` and immutable pages at `route-journal/<cell>/<pool>/<last-position>`.
A single bounds CAS commits up to 32 entries at consecutive positions and holds their projection data until the page is archived.
The live control members rank by rendezvous on the pool ID.
Control replicas renew their leases in one conditional roster for the reserved control pool.
A renewal replaces only its own observed registration and retires expired entries in the same update.
The appender election ranks every live incarnation from one observation of the roster.
The first member's process incarnation holds the pool's lifecycle tenure in the bounds.
A new owner compares against the old bounds tag to acquire tenure before settling or committing another page.
The owner groups ready intents for the same pool, confirms each pending nonce exactly once, and acknowledges the group after the bounds write has settled.
Retirement is ordered between groups and compares its empty scan against the same fenced bounds.
A claim, same-pool rebind, or disposal writes only its own pool's journal.
A cell-wide route slot at `route/<cell>/<db>` carries one durable write intent with a fresh identity.
Control settles the selected partition's previous page, rechecks each exact database intent, then compares against the same partition tag when appending.
Every entry settles its database route or closure projection before the page is archived, and a repeated settlement cannot overwrite a later intent.
The optional name binding uses `route-name/<cell>/<hash-prefix>/<name>`.
The binding reserves a name across pools and gives each newly bound database a strictly increasing birth generation.
Disposal removes the binding's database identity and retains its numeric high-water mark.
Pool moves preserve the name's birth generation, and a retried reservation uses the generation it already reserved.
An authorized Heads query for the current name and database combines the name's birth generation and the latest signed restore marker version in its head observation as an unsigned 128-bit number.
Its high 64 bits come from the name binding, and its low 64 bits are zero before the first in-place restore.
The read confirms that the same name generation still binds the database before releasing the head and its writer epoch.
A prepared fork holds its signed birth and reservation without a route.
Fork and DiscardFork share a decoder for the reserved child, exact parent evidence, filter, feed key and retry key.
Both peers use `rtdb_history::fence_evidence::DiscardOrder` to bind the authenticated cell and reservation pool, parent database, exact position and optional timestamp, filter presence, child, requested feed and original retry key.
The v2 reservation length-prefixes the cell and pool and distinguishes no timestamp from a zero timestamp. It forgets the filter contents and their digest.
The v2 decision commits to this reservation. A hosted unborn answer must open the corresponding Logkeeper receipt. A local vacancy is established by its family directory and carries no simulated receipt bytes.
On replay the reservation pool still names the order even if the parent moved.
A reader of the parent asks `Cell.Route` with the child id, exact parent cut and feed key.
RTDB checks the parent audience and birth key, then reads the matching child's immutable reservation pool.
The reply echoes the query and names the pool only within the reader's pool ceiling.
It carries no route generation and changes no serving route.
Without a matching reservation, Route answers the ordinary parent lookup. That answer alone settles nothing.
The caller sends replay or discard under separate parent authority in the selected pool.
If a reservation appeared in another pool meanwhile, RTDB answers Unavailable before consulting the wrong receipt or accepting a discard. The caller asks Route again.
The verifier checks both digests and the named reservation in the reply and in any unborn retirement. For an ended head the caller also checks the end and any sealed birth against the requested cut.
A discard keeps only whether the fork has a filter, never the filter or a digest of it: its record and the terminal envelope of the child outlive the fork, and no erase reaches them.
The preparation records the reservation digest and filter presence in the immutable birth record before writing the child image.
Any authorized principal can supply the original fork retry key, even if a different principal prepared the child.
The desk checks that digest, parent, cut, feed key and filter presence before admitting the discard receipt.
Under the child turn the act checks the winning record again before claiming `Discarding`, so a conflicting order leaves Attach and expiry available.
A discard that wins the birth record before preparation can fence the unborn child.
A filtered fork requires a filter on discard, but its contents may differ.
Before the child seals its birth, discard checks the registered birth image against its head and opens the image's inherited version.
An `EndedBeforeBirthSeal` fence certifies that the child's checked drop ended at the physical position of that registered birth image.
A birth with one deadline source projects wakeup checkpoints at the version selected in its registered fold.
If the parent's restorable floor has passed that version meanwhile, the checkpoint can be trimmed and the birth is refused with `CUT_RETIRED`.
The adapter admits one parent proof and checks the signed child birth before answering Fork.
For an unplaced cut, Cell checks the Exact seal at the physical position obtained from the parent's version map.
A retired certified parent cut is refused before fork dispatch.
The Home composition port authenticates the judging Mark in the parent log, checks the current incarnation and every owner's floor, and resolves the time at that version.
The child's birth binds the parent database, version, time and the certificate for the same incarnation.
`Forked.at` names that certified version, and `Forked.birth.parent_certificate` carries its proof.
Attach repeats the exact parent database, position, time and child feed key from Fork.
An empty feed key means the child database id.
Control checks those coordinates against the prepared birth before choosing a placement or returning a receipt, independently of any route discovery.
The receipt fingerprint binds those coordinates, and the desk checks the birth before claiming or following a publication.
Attach claims that reservation for its original principal and retry key, then publishes one route for the child.
Attach installs a name binding only if the caller supplied a name.
The adapter passes a typed child, fork retry key, optional name and grants to the placement path, and checks that the returned signed fork birth identifies the same child.
A capability authorizes an unnamed database by its ID and immutable birth feed key.
A call under a capability, a data call too, can give the ID in its text form where a name stands.
A data call of a configured account gives the name, because its grants are entries by name.
RTDB never reads that form as a name, so no name can stand for another database's ID.

A hosted pool publishes the placement class from its deployment declaration.
A client Create supplies that pool class and its planned database ID.
Control chooses among Open pools of the class using weighted rendezvous on the ID.
Placement admits fresh pool views with at least fifteen percent of their eligible node capacity free and uses the free capacity as the weight.
Control chooses only among the pools that the pool ceiling of the caller's chain covers (`placed_step::may_bear`), so a chain of one pool gets that pool or nothing.
If no covered pool can take the database, the answer is `rtdb.multi/no-birth-pool` (`NoBirthPool`, NOT_APPLIED), which names no pool and no cause. Control's own log says that it happened.
The ceiling is no part of the request, so a repeat can bring another one.
A finished birth is answered whatever the ceiling.
A reserved birth goes on only where the ceiling covers its pool (`placed_step::goes_on`), and is otherwise refused `rtdb.multi/birth-pool-uncovered` (`BirthPoolUncovered`, MAY_HAVE_APPLIED). The caller then repeats the request with a chain over the pool of its earlier attempt.
An attach needs a ceiling over the preparation pool of the fork, where the fork stays if its placement closes.
A filtered fork whose preparation pool is the only covered one is attached there without headroom: its data is there, and its range takes no writes before it serves.
RTDB cannot prove at the attach that the parent is closed to writes, because the terminal seal that names the split children comes after it.
The hosted `rtdb.cell.v1.Cell/Create` RPC admits a TLS-key-bound assignment capability with Recover access over the cell, or over the one database to be born.
A grant over one database names its id and its birth feed key, so the holder of the grant chooses neither.
Its name begins with that id and a dot, as every name that such a grant binds.
The node sends the decoded placement request and retry identity to the control lifecycle desk, which chooses an Open pool of the requested class.
The ingress pool can belong to a different class from the chosen pool.
The assignment leaf's subject key scopes retries regardless of accompanying account credentials.
The same capability admission serves Fork, DiscardFork and Attach with Shape or Recover.
Suspend, ReadSuspension, Resume, Restore, Drop and the range split of SealTerminal are acts on one database, and each needs its own access bit in a grant over exactly that database.
RTDB does not compare what the children of a split hold with what the parent held. The caller of the split answers for that, and the parent's history stays readable for its retention.
Attach uses the original fork reservation and publishes the child by database ID, with a name binding when requested.
An account credential carries no authority for the public cell lifecycle RPCs.
Control pins the selected pool in the database's birth reservation before dispatch, so a replay uses the same pool.
The cell-wide name reservation precedes the birth and keeps concurrent Creates from starting conflicting named databases.
A pool can close incoming admission with BeginDrain while retaining the ability to move databases out and dispose of old routes.
The initial closure and empty-pool retirement each compare against the same journal bounds as incoming admissions.
The feed reports PoolDraining for the initial closure and PoolClosed once the last reference has drained.
The feed can read the last committed page from the bounds and resume at any entry within a page.
The snapshot uses the position before that page until it is archived.
Retention drops a page after its last position falls below the committed floor.
A pool-local reference index tracks live routes and admitted moves.
References use admission-specific identities so delayed cleanup cannot remove a later route's reference.
Pool nodes forward route claims and loss succession to control over the cell peer protocol, which derives the source pool from the live node's certificate.
The route slots, journal, bounds, closures and reference index are control-written cell-admin families with read access for serving nodes.
Pool readers can discover control replicas through a read grant on the reserved control pool's pool-mutable `control-members/roster` register.

At cell genesis, the control process commissions the deployment's declared databases under its certified control tenure.
The Terraform cell module keeps one UUID per declared role and pool class in its state and receives each class's name, initial pool and database namespace from the caller.
Each name pins its exact deployment-supplied UUID, initial data pool, creator access and initial stale-work bound in a permanent cell-admin declaration.
An authorized operator Create records the requested bound, or an explicit absence, in its exact founder birth reservation before dispatch.
The pool's Admin `CreateDatabase` uses the same Control dispatcher as genesis and tenant Create.
The peer certificate selects the pool and the original Admin admission supplies the creator and receipt key.
The birth writer opens the exact founder entry for that pool before writing its first root or keeper head, including on resumed birth claims.
The founder entry and the linked anchor history use Control-only conditional writes, with read access for pool members.
After commissioning, the trust register supplies the anchors for both fresh signing and historical openings.
The recorded rotation governs the next fresh signing check immediately, including while process configuration still carries a different anchor set.
The signature envelope carries the exact certificate chain checked for that signing operation.
An anchor rotation commits the new anchor set under the previous recorded set, preserving historical verification for each signed body and original accepted raise.
An existing keeper head with an absent founder entry is a pre-rule birth and receives the typed undeclared refusal.
A founder-only operation targeting a known fork or declared-loss successor receives the definite NotAFounder refusal.
Pool nodes receive the control-only create through the lifecycle peer protocol, write an empty mutable database at that UUID with the default history window, and bind it through the ordinary route journal.
An ordinary create and genesis both record the creator access in the immutable birth binding before the pool name and route publish.
For delegated key-only Create, this is the stable key named by the first verified delegation.
A fresh read leaf in the destination pool can prove a different connection key under that same stable member and still read the birth.
The control listener and membership run while commissioning waits for independently deployed pools to join, and control reports ready after commissioning succeeds.
A restart recognizes an exact existing binding without dispatching another create.
Completion survives receipt expiry and register disposal, so a dropped database is never recreated by genesis.
A name, id or declaration conflict fails startup with a typed refusal.

Claimed starts a route at generation 1.
Publication, cancellation and abort consume the selected generation, and Gone ends the route.
Dropped routes stay until disposal forgets them.
Name reuse leaves the prior ID's route in the journal until disposal.
Loss succession publishes Gone and then Claimed, with an admitted reference held across both decisions.
A lifecycle pool move publishes MoveReserved in the source partition while reads still route to the source.
It then publishes MoveAdmitted in the destination partition before dispatching the source seal.
If the destination has closed, the source publishes MoveCancelled and a later operation can use the new source generation.
The source seals the database's Home head, fencing new writer work and stopping the source runner from dispatching its dues.
Pool adoption retains the source's checked cut time and frame digest from the same head observation.
It checks the signed inherited version against the ancestry folded at that head and bounds the birth frame by the recorded LSN.
An in-flight due keeps its claim until it returns or the claim expires.
The destination first adopts the single Home head, and only then arms what that head and its catalog owe and records its pending fires: the set of the newest root, the row deadlines, the wakeup conversions and the leases of staged indexes.
It reads no queue of the source, because a node may list only its own pool's.
The adoption arms before the route names the destination, so its reports do not go through the route: it writes no cover, and its exact report writes only the record of its own pool.
A move that is given up before the adoption therefore leaves no deadline in the destination.
The head's selected move names both pools until the source's copies are gone, so without one only the head's pool holds timers and fired entries (`RTDB.Erase.MovedCopies`).
A stager checks its move again after its last write, against the head that must still select it.
When the move is over, the stager clears from its pool what the head does not name.
A finisher reads a source copy, checks that the head still selects the move, and removes only the write it read.
The call that ends a move empties the source first, and only then takes the move off the head.
The source accepts dues until the route names the destination, and its queue alone holds the follow-ups of erases.
So that call has the destination arm each due that it finds before it removes it (`retire_move`): arm, check the move, remove the generation that was read.
A copy of what the head names is only removed.
No due that the source accepted is absent from both pools (`RTDB.Erase.MovedCopies.Handover.every_accepted_due_is_kept`).
A due that follows its database is armed only through `DueStore::arm_database_dues`, by callers in any pool: a fork arms the erase of its ancestor, which can be in another pool.
It arms the due in the pool that the database's route names, or without a route in the pool that holds its head, reads the route again, and reports the due as armed only when the route is the same.
So a due that was reported as armed is in the pool that holds the database, or in the source of a move that still carries it there (`RTDB.Erase.MovedCopies.Followed.an_armed_due_reaches_its_database`).
Each arm costs two reads of the route.
A process that stops between its write and the second read can leave a due in a pool that does not hold the database.
The runner of that pool hands it over when it is due: it arms the due where the head is, and removes its own copy after that (`DueRunner::hand_over`).
Until then a row deadline left in this way stays in that pool, and no review of an erase finds it.
A fired entry left in this way has no time and no runner. A reader of that pool forgets it once the route names another pool.
Neither names a row. A timer and a fired entry carry the table, the purpose, the time and a `TimerId`.
That id is a digest of the row, the role and the event under a key of the database, so nobody without the key can check a guess of the row with it (`RTDB.Erase.SealedCopies.Names`).
The event id would not do, because it is a digest without a key.
Only the index at the head resolves the id, and a timer whose id the head does not name ends without a fire.
The pages of the index hold row keys, and so do their inner nodes. Each is sealed by another key of the database, for the one name under which it is stored.
Both keys come from one random secret of the database (`rtdb_keys::database_secret`), which generation 1 of the database's key series wraps.
The secret is created once by a conditional write. A record that cannot be read or opened is an error, so the work stays due, and nothing takes it for a database without deadlines.
A process holds an opened secret for at most 30 seconds from the start of the read, like every other key.
Only the disposal of the database destroys generation 1: no rotation, no retirement of another generation and no declared loss does.
After it no page of the database opens, also one that a stopped process stores later.
The disposal destroys keys only where key retirement is configured. Elsewhere the listing alone removes the pages.
While the database lives, the erase of one row destroys no key. So the review still deletes the pages that hold the row, and the erase waits for it.
Until the review took them, the table, the purpose and the time of an erased row's timer stay readable, and its row does not.
A fork and the successor of a lost database each have their own secret and stage their own index from what they inherit.
They read the parent's index only until their head stands, so the disposal of the parent keeps the index and the secret while a birth from it has no head (`Collector::clear_unread_deadlines`).
A restore in place and a pool move keep the database's id, and with it the index and the secret.
A node may write only its own pool's queue on AWS, so it asks a node of the pool that holds the database (`PoolDues`, peer request `ArmDues`).
The request names the database, the database it is made for and the work, from a closed list: the erase, a collection, a maintenance pass, a follow-up of an erase at its position, and the close of a hold.
It carries no time, no payload, no permission and no result, so nothing that it says is taken on trust.
The node that is asked never asks a third pool, and it decides from its own records in this order.

1. The certificate names the asking node, its pool and its key, and the membership that this pool published must hold the node as live. A node may not read the member records of another pool, so a pool that never published its membership is refused and waits.
2. One pool may have 16,384 works armed in a minute by one node. The count is taken before anything about the database is read.
3. The asker must be one of four: a pool that the database left by a published move, or that prepared the fork which another pool attached; any pool for a database that ended here and has no route; and a pool that holds the head of a relative in the same fork family. The last one covers the writer of a fork, the issuer of a hold, and the birth of a fork, which asks as the parent because the child has no head yet.
4. What is owed, and when, comes from this pool's ledger, hold fence and progress records.

Until the third step passed, every refusal is the same one, whatever this pool knows or could not read.
An `Ok` with nothing armed has three grounds, all of them records of this pool: the ledger retired the entry, the family's hold slot has no instance of the issuer, or the database ended here and its disposal took its birth record.
An entry that is not written, and a member that this pool cannot place, are errors, and the asker keeps its due.
So a pool with wrong or stolen credentials can at worst cause runs that find nothing to do.
A wrong node of the pool that holds the database can still answer that all is armed; it could as well drop the due from its own queue.
A repeated request arms the item that stands.
A request that a move of the database overtook arms the due where the database is, or is refused, and its old answer takes nothing that the asker armed since, because the asker removes by the generation that it read before it asked (`RTDB.Erase.AskedDues`).
A refusal is an error: the caller still owes the due, and a hand-over that fails backs off and is told after an hour, whatever the kind of the due, because the alerts of an erase come only from its runs.
A node that another pool refuses for an hour without one success between logs an incident under `rtdb.incident`, and once an hour while it lasts.
The operator checks that the pool runs, that it published its membership, and why its log refuses the request.

These are the objects that a node of either side of a move touches, with what the node role grants (`rust/crates/deploy/src/iam.rs`).
A read of a missing key in another pool answers 403, because a node may list only its own pool, so a step may read another pool's key only where a refusal is safe.
A change to a move that needs another row changes the test `a_node_may_do_all_that_a_pool_move_asks_of_it` in the same commit.

| Object | Class | The source's node | The destination's node | Grant to a node |
| --- | --- | --- | --- | --- |
| Head, in Logkeeper's bucket | domain | reads; fences, parks; takes the finished move off | reads; adopts | read, create and swap in the domain |
| RTDB's registers about the log (`registers/rtdb/keepers/<domain>/<database>/`) | domain | reads and writes | reads and writes | read and write in the domain; evidence is create-only, and only Control deletes it |
| Route, route journal | cell admin | reads | reads | read; Control writes |
| Name index | cell create-only | none | creates | read and create in the cell |
| Name | pool | writes its own (`mark_name_moved`) | writes its own (`bind_adopted_name`) | read every pool, write its own |
| Fork disposition | pool | writes its own | reads the source's, only in a move of a prepared fork, when it exists | read every pool, write its own |
| Pool segment hold | pool | writes its own | none | read every pool, write its own |
| Due queue, due report, fired entries | pool | lists and clears its own; asks for the rest (`ArmDues`) | writes its own from the head | read every pool, write and list its own |
| Membership summary, view and log | pool | reads the destination's, to ask | reads the source's, to check who asks | read every pool, write its own |
| Member record | self-owned | its own only | its own only | own pool only |

This table comes from reading the code beside the policy. No move ran on AWS with these roles.
A timer that is armed again keeps its generation, so a removal by generation is safe because of that order.
The whole index and the timers of a dropped or lost database go only after the last write of its fenced writer can have landed: the end of its leases, and then `REQUEST_IN_FLIGHT`.
The row-deadline index belongs to the cell and the database, not to a pool, so a move copies and deletes no page.
Timers and fired entries stay by pool: a pool finds its work by listing its own queue, and a node may list and write only its own pool.
A process that was suspended before it stored a page can store it after the last listing of an ended database, and no later pass lists it.
It opens nowhere once the disposal destroyed the key that sealed it (`RTDB.Erase.SealedCopies.Ends`).
Pool-local admission, seat and cleanup invitations keep their original owners.
The destination runner holds the routed database's invitations until publication, and until the head selects no move.
The desk reopens the existing move identity for an authorized keyless retry while the intent is selected.
A keyed loser records a route conflict before replying and can recover that decision from a different selected intent or the superseded source generation.
After adoption, the desk records the outcome under the source pool's lifecycle retry key and publishes Moved in the destination.
It then retires the source copies, marks the source name moved, and releases the source reference.
After a crash, the same retry helps any accepted journal entry and the saved outcome resumes unfinished publication or source cleanup.
No database waits for that retry: every control process scans the routes, and finishes a lifecycle move that two scans in a row find.
It acts under the order, principal and request that the receipt records, through the steps of the client's own retry.
The same scan ends a balance move that the work of its pool class does not name (`move_claim::left_move`): it finishes the move, or gives the database back if the source refuses it.
An order hears that it lost only where the route generation that it names is used up or another move is using it up (`move_claim::claim`, `RTDB.System.Multi.MoveClaim`).
Such an order can never be selected later, so its refusal is recorded and the work of a class is dropped.
An order for a generation that the route has not reached, because the earlier move of the database is not released yet, hears `rtdb.multi/lifecycle-conflict`: nothing is recorded, and the client or the class asks again.
The attach of a prepared fork has no route to be found by before it is published, so the same process lists the fork dispositions of each pool, and no pool waits for another's.
The claim `ForkPublication` names the placement, and `complete_attach` finishes the attach from the claim alone (`RTDB.System.Multi.ForkPlacement`).
It takes the name first (`name_attach`): until then the attach is only `Claimed`, the fork's expiry ends it, and a name of another database or a draining preparation pool withdraws it.
A withdrawn claim leaves no finished receipt, so the same reservation can ask again under another name (`free_attach_receipt`).
`fork_step::attach_start` decides what an attach finds. A fork that its expiry or a discard took was never attached, so the refusal `ForkDiscardSelected` is `NOT_APPLIED` on every repeat.
A fork that ended under an attach is told by the same reason, and a repeat leaves the effect open. A fork that is not prepared yet is told as unavailable until its timer decides.
An attach that holds its name goes on in a draining pool, which does not retire before it ends.
The fork's disposal, and a loss declared before the attach ended, first write `Ended` over it and then give up its pool and name (`end_fork_attach`).
Every process reads the attach again after it reserved something for it, and gives that back if the attach is over.
The recovery writes into the `Ended` record when it first saw it. An hour after that time it deletes the record and gives up once more what a process that stopped in between had reserved. Until then the record, which holds the fork's name and audience, outlives the fork, and the pool does not retire.
No move is reserved for a fork whose attach is open (`require_no_open_attach`), because its head selects the attach's own move until the source is marked.
An attach that fails for an hour is an incident. The control process logs it under `rtdb.incident` and counts the line in `rtdb_incident_lines_total`, on which `RtdbIncidentLogged` alerts where the cell has a metrics workspace. Then an operator has to bring a node to a preparation pool that has none.
A failed move releases its admission only after the source refuses it.
An ended source refuses at once.
A quarantined source first writes the move's keeper id into its standing (`retired_move`), because an operator can clear the quarantine and another desk may still carry the move.
Every fence reads the standing, then the route, then replaces the head at the version it read, so it finds the mark or loses to it.
Nobody serves a database while its move is fenced. So the source also refuses over a fence that the destination has not adopted: one write takes the fence off and marks the move, and it replaces the version that the adoption would replace.
An adopted head is never taken back. The desk that asked hears of a refusal only after that write.
The balancer asks for this after any failed adoption, and so does the recovery of a move that its control process left. A client's own call asks only after a failure that excludes the move.
The recovery takes up a move that two scans in a row found, about five seconds apart. So a client's Move whose adoption is slower than that can be refused by the recovery, and the client then hears of a refused Move.
A balance move that was given back waits before it is ordered again, from one minute up to an hour. From the third time in a row on each one is an incident with the database and both pools. A move that stays unfinished for an hour is an incident too.
So no head selects a move that the route released, and a released route names the pool that holds the head (`RTDB.System.Multi.MoveStates`).
A pool cannot close under a moving head: the route names an admitted move's destination until the move is published or its source refuses it, and a pool closes only once no route names it.
A selected move keeps its receipt through completion even when the public receipt cutoff has passed.
An exact authorized Move returns the recorded outcome after any remaining publication and cleanup.
An expired Move with no available outcome leaves prior use indeterminate.

`rtdb.operator.v1.Operator/RetirePool` runs on Control for any data pool in the cell.
Both `RetireIfEmpty` and `BeginDrain` require a TLS-key-bound, cell-wide capability expressly granting `retire-pool`.
A capability that grants nothing else orders no lifecycle verb of a database.
An assignment-root chain also requires Recover access.
The listener refuses a supplied writer epoch in either mode.
Control verifies the chain under current cell roots against the operator’s TLS key and rechecks the operator permit before dispatch.
The operator names the target pool directly.
The requested pool names the journal and receipt scope.
The operator’s stable revocation digest owns the retry across changes of TLS key.
The successful reply is kept in the target pool's lifecycle receipts and reports the pool-local closure position.
A route or outstanding admission naming the pool causes `PoolNotEmpty` and no closure.
Control checks just that pool's reference prefix and uses the same bounds CAS as admissions into that pool.
Once closed, a pool name is permanently unavailable to new claims and moves in, which return `PoolClosed`.

`RouteChanges(pool, after, limit)` pages consecutive feed positions after an exclusive pool-local cursor.
It returns `RouteCursorExpired { pool, floor }` below retention and `InvalidRequest` past the tip.
Each journal retains the newest 2^20 entries and advances its floor before trimming.
Its latest accepted entry can be read from its bounds if control stopped before publishing it.
`RouteSnapshot(pool)` starts at a settled pool-local position, lists routes placed there, and returns the permanent closure on the first page when present.
A continuation is bound to the cell, pool and starting position.
To maintain a cell-wide hint table, observe the pool roster and combine the snapshot and feed for each pool.
Merge by database identity and route generation, and compare journal positions only within their pool.
Only Claimed, Moved and Gone change placement.
A terminal Gone for a generation supersedes its earlier placement even if it arrives on a different partition during an operator rebind.
Discard existing cell-wide cursors at the cutover and take fresh scoped snapshots.

Both reads require Read on the whole cell.
A nonzero `RouteChangesRequest.wait_millis` holds a caught-up request until the node's route view advances or the deadline passes.
The node caps the wait at 30 seconds and admits up to 256 concurrent holders.
One supervised journal reader feeds the in-memory view for the partitions with held interest.
A request establishes its initial page or caught-up cursor once, then shares the in-memory page while parked.
The node checks the capability again before answering.

The ingress routes an authorized HTTP/2 RPC to a member of its requested pool.
The pgwire splice passes TLS to the pool named in SNI.
Native writes and status carry the authenticated principal's receipt namespace.
The receiver requires a live member of its own pool and calls `NodeShards::admit_forwarded` before reaching its writer.
The operation checks the running writer's epoch again when entering its queue.
Under a missing hint, home reads its committed placement and can return `Moved { placement }` before dispatch.
Ingress follows one definite placement redirect.

The hosted wake takes a hold on the serving seat before admission returns and transfers it to the operation.
The shard front acquires the hold through the node's demand wake when home is parked and admits the peer only after the writer opens the endpoint.
An admitted shard connection retains the hold until it ends.
The final release makes a writer eligible to park immediately.
When an append leaves a serving writer needing reseal, the operation's release makes its writer tick due immediately even while other operations retain the seat.
The tick uses the existing lifecycle roll and settles the reseal before an idle park.

## Suspension, row deadlines and pool feed

ArmedDeadlines and FiredDeadlines decode the pool, table selection, purpose and paging inputs before dispatch.
The authorized route applies the existing continuation digest to the decoded selection.
The due time-index selector classifies recognized retired erase and scope keys separately from live invitations and malformed keys.
On acquisition the shard runner enters its ordinary selection loop immediately with a rebuild page due.
Each turn repairs up to 128 announcements and scans up to 128 time-index keys, yielding to ready batches of at most 64 between pages.
An already due page wins after at most one competing batch, revision or notice, then yields to ready dispatch.
The tenure keeps separate exclusive time-index keys for announcement repair and ready dispatch.
Each scans the suffix then wraps, so rediscovered failures cannot continually take the same first slots.
A subject fence conflict leaves the announcement durable and yields to later names.
A failed announcement or retired-key cleanup retries after the scan with review backoff.
Stale notifications may be skipped under load because the durable index supplies discovery and the subject register decides each claim.
Restart loses the positions and starts a fresh acquisition.
Discovery takes one unordered provider page directly, tracking opaque continuations until the provider ends the scan.
A page can add cached nominations, while removal for absence waits for the full unchanged pass.
A change during a scan requests a new pass after the current one so a revision stream cannot repeatedly reset the cursor before later work.
A new tenure starts from the first page.
The deadline map still grows with the queue, the summary is read whole and contention can retry conditional writes.
Bucket rebuild conditionally deletes each retired time-index entry at its exact observed storage version and reports the successful retirement as an unsupported extension.
Bucket repair and armed deadline scans skip any remaining retired keys without claiming them or changing their subject registers.
After dispatch the runner schedules the same incremental repair, preserving any earlier scheduled page and any live continuation.
Removing a listed minimum can leave the summary early without changing its revision.
A batch during a scan therefore requests another pass even on an unchanged revision.
Only a complete revision-guarded listing can move the minimum later, and malformed keys still stop the scan.
Explicit move and cleanup operations can still require an ordered listing.

Suspended databases hold no idle seat; an erasure-only seat is transient, the parked head advances only by ordered erase (mandatory `expected_head` CAS), admitted floor raise, or same-domain pool move preserving `SuspensionId`, and `Resume` requires `expected_head` CAS.
A suspension keeps the exact seal of the batch holding its fence with the frame there, taken before the head parks, and the first answer, `ReadSuspension`, a retry and `Resume` all carry that one.
The frame states the version of the fence, and the seal only log positions. The frame is a header and hashes, so it holds no record and no key of a row.
A fence above position zero without an exact seal and its frame refuses the suspension before it takes effect.
Serving ingress propagates the typed suspended refusal while an erase holds the transient seat.
A read of the head that names no writer epoch is the exception, because it commits nothing.
Its placement asks the writer first, and on the refusal `Suspended` the node reads the parked head itself (`PoolReads::suspended_read`).
A quorum confirms that head in a fresh round, so the answer holds every commit up to the fence and each erase acknowledged before the read.
The caller is admitted as for a serving database, the cut of the page is a version, and a suspension that was lifted meanwhile refuses the read.
A read that needs the writer's own view (a definition, or a series over every place) stays refused, and so does every read at a node that is no pool node.
The adapter decodes `Suspend`, `ReadSuspension` and `Resume` into typed scope and cut values at the verb boundary.
The hosted lifecycle desk receives those values and the adapter checks receipts against the caller's original scope and cut.

### Which number a cut names

A database has two numbers for one record: its place in the log and its version.
They differ by a distance that the signed birth fixes for good.
It is zero except for a database that was imported from another region and for the forks of one.
Callers name and hear the version. A log position goes out only as `LogCut`, or in a field that says so, where it is evidence about the log itself.
The two are never compared with each other, and a version is never searched for by the nearest record: the one way between them is the line that the birth, or a signed frame, states (`FrameCoordinates`).

| Field | Number |
| --- | --- |
| `SuspensionReceipt.fence_cut`, `ResumptionReceipt.resumed_cut`, `ResumeRequest.expected_head`, `RestoreRequest.fence_cut`, `Suspended.fence_cut`, `fence_version` in `DropStatement.Family` and in `FrozenFenceMember` | version |
| `RestoreRequest.to`, `RestoreDone`, `Undone`, every `cap`, `RestorableFloor`, `RaisedFloor`, `RetainedFloor`, the parent's cut of a fork, the source of a split, a subscription, row changes, reads, fences, erases, pins, `LogRegressed`, `CursorExpired`, `Rescope.surviving_prefix`, `RecoveryCertifiedHead.cut` | version |
| `LogicalCensus.cut`, `HeadChanged` | version, with `log_cut` beside it for a parked head |
| `HeadMoved.head`, `SealTerminal.expected_head`, `TerminalSealed.final` | version |
| `HeadEvidence.cut`, `PoolWatchHead.cut`, `PoolWatchChange.committed`, `PoolWatchDatabaseCursor.committed`, `LastRestoreEvidence.marker`, `SealsAfterRequest.through`, `RetainedFootprint.cut`, `CutRetired` of a retired head | log position |
| `ParkedHead.through`, `GenesisStart.position`, `RestoredRecordOpening.marker_position`, `Incarnation.restored_at`, `Retirement.marker`, `WriterContinuation.restored_at`, `covered_position`, the position in a signed end of a database, `RestoreCutEvidence.source_through` | log position |
| `marker_version`, `previous_marker`, `from_marker`, `next_marker`, `covered_version`, the cut of a fork list, `RaiseFloor.floor`, `collected_before` | version |

Inside the cell a stored suspension keeps both numbers (`SuspensionCut`), and `SuspensionFence` hands both to the writer: the history floor and the reads of a park use the log position, and a refusal tells the version.

### What a suspension does not stop

This is a proposal for the owner. Nothing in it is built.

The contract of `Suspend` in `rust/proto/cell/lifecycle.proto` says: "Reads, changes and holds that name no writer epoch are served: they commit nothing."
So the reader of a pool replica (`checked_reader`), the analytical reader and the family reader are right to ask only for a quarantine.
An operator who wants no caller to read one database has no command for it. A lost erase ledger is a case where that is needed ([erasure](erasure.md)).

- **Leave it.** Nothing breaks. An operator has to end the grants of the callers, and those expire later or cover other databases too.
- **Let a suspension refuse every read.** It breaks a promise of a published call. A service that suspends before a Drop or a Restore reads the holds, the last changes and an export under the suspension, and so do the views of deadlines and holds. A replica of a customer stops while a drop is only considered.
- **Add an order that withholds reads.** It is a field of the standing beside the quarantine. `require_unquarantined` is asked in each of the three readers already, so it would be the one place that refuses. Views of holds, deadlines and erasure ask the head and not a reader, so they go on. It costs a new command, a refusal kind and a field that older servers refuse to decode.
- **Let the readers of a descendant refuse by themselves** while `lineage/<ancestor>/lost-mark` holds an unsettled silent loss. The refusal needs no command and no person; its end after a repair needs both. It waits for the real build that shows that no healthy database can have such a record.

Recommended: keep the promise. Build the last point once the build has shown its condition, because it acts within one read. Add the order only if an operator needs it for another reason.

**How a descendant would refuse by itself.** This is read in the code; none of it is built.
It has two parts, and the first is of no use without the second.

*A refusal that binds readers only.*

- **Where it is asked.** Beside `require_unquarantined` in the three places that open a reader: `checked_reader`, `open_push_replica` (only tests call it) and the family reader. The check that an open reader repeats (`StandingScope`) asks it too, or a reader that is open already goes on.
- **Where it is not asked.** `ErasureReader::refresh`. A writer of the descendant opens through it and reads its masks through it, so a refusal there would stop the one writer that can repeat the erase.
- **What it reads.** The mark of each ancestor. Where that mark reads as never erased, also `lineage/<ancestor>/lost-mark`, and it asks `LostMark::unsettled_silence` for this descendant.
- **Who is hit.** Only a descendant whose line leaves the ancestor below the lost erase, so the birth cut is compared with the position in the record. The ancestor and the descendants born later go on.
- **What it says.** `rtdb.erasure/masking-mark-missing`, as for a lost mark. It names the ancestor and the erase.
- **What it costs.** One more read of a small object for each ancestor that never erased. That is the usual case, so the answer is kept for the lease of the mark (`L_KEY`), and a refusal can come that much later.
- **What the writer still does.** It answers the reads that come to its own seat, and its flushes copy the rows into new files. A suspension ends both and still takes an erase, so the descendant stays suspended until its erase is repeated. Without a suspension, the reads at the seat have to ask the same question where they are served.

*An outcome that names the repaired descendants.*

- **What it holds.** Beside `silent`, the record lists each descendant in which the erase was repeated, with the version of the erase there. `unsettled_silence` answers nothing for a listed descendant.
- **Who writes it.** The writer of the descendant, after its own erase has its entry and its mark. A stop between the two leaves the refusal in force, which is safe, and the step can be repeated.
- **Who says that it was the same erase.** A person. The entry that named the rows is lost, so no writer can compare the two. The erase in the descendant has to name the ancestor and the lost erase, and that is a new field of a published call.
- **What the next writer of the ancestor does.** Its ledger still holds no entry, so it finds the same loss again. `LostMark::record` compares whole records, and the new writer epoch alone makes it store a fresh one. It must keep the list where `silent` is the same erase, and start an empty list where it is another one.
- **Two writers.** The record then has writers in several databases. Each must replace the version that it read, or one of them drops the entry of the other.
- **Forks.** A fork that a descendant made after its repair reads the ledger of that descendant and needs nothing. One made before needs its own repair and its own place in the list.
- **How the alert ends.** `raise_silent_ledger` raises it until each living descendant that was born below the erase is listed. The entry that is put back, or the disposal of the ancestor, ends it as today.
- **Old servers.** The record refuses unknown fields, so a server of an older build cannot read a record with a list. The list needs a new record format, and every server has to read it before one writes it.

*What stays open.*

- **What it misses.** Nothing is on record until a writer of the ancestor opens. Until then the descendants show the rows, as today.
- **What a real build must show first.** A database that an older build left with an erase and no entry does not open. Otherwise every early descendant of a healthy database stops.

### Receipts of a suspension

A receipt says that the order applied, and only ReadSuspension says whether the suspension still stands.
These three verbs serve a Drop, a Restore or the return to service, so a hosted caller needs a grant for exactly this act and a place in the database's audience for each.
A grant for an act covers exactly one database, which is compared by the id and the birth key, never by a name.
Both are checked before anything of the database is read, for these verbs and for Drop, Restore, Fork, DiscardFork and a Split.

| Verb | Grant over the cell | Grant over one database |
| --- | --- | --- |
| Suspend, ReadSuspension, ListForks, Resume, Restore, Drop, Split | never | the access bit of that act, and for ListForks the one of ReadSuspension |
| Fork, DiscardFork, Attach | Shape or Recover | Recover, and only for a child of that database |
| Fork and DiscardFork for a copy | Shape or Recover | also Read, Shape and Export, with the Export right at the source |
| Attach with a fresh audience | Read, Shape and Export, with the Export right at the source | the same |
| Create | Recover | Recover, and only of the id and the birth key in the grant |

The children of a split can be forks of an ancestor of the split database. The caller then also needs a place in the audience of that ancestor.

A grant for a Resume permits no Drop. So a worker that wakes databases ends none, and one that forks them neither stops nor ends any.
A grant that only copies carries neither Recover nor the bit of an act.
An Attach that inherits its audience needs no Read: the audience stays within the source's one, and the answer names no row.

Names belong to the whole cell.
Under a grant over one database, the name of an Attach and the name of the fork that a Restore keeps must be `<database id>.<rest>`, with the id as 32 lowercase hex digits and a rest that is not empty (`AdmittedCapability::binds_name`).
Any other name is `Forbidden`, before anything is read, so such a grant takes no name that another tenant could want.
An Attach without a name is always allowed, and a grant over the cell binds any free name.

| Call | Answer |
| --- | --- |
| without the bit of the act, or for a database that the grant does not cover | `Forbidden`, which tells of the grant alone and says nothing about an earlier attempt |
| outside the audience, or for an unattached, unknown or disposed database | the receipt of the caller's own order; else `KeyExpired` once the pool's watermark has passed the key; else `Forbidden`, and the order did nothing under this key in this pool |
| an exact repeat of Suspend or Resume, also after a lost answer | the first receipt while the key is kept, also after a later resume or the disposal; then `KeyExpired` |
| Suspend of a database that another order froze, or another caller under the same key | `Suspended` with the epoch and fence that stand |
| Suspend under a retired epoch, or one above the head's | `Gone`, or `Fenced` |
| Resume by the epoch and key of the caller's own suspension | the receipt with the successor epoch |
| Resume whose caller left before its answer | the next wake, due, Suspend, Resume, Restore or Drop finishes it, and a repeat reads the same receipt |
| Resume that a later Suspend or Drop could not finish before its writer was seated | that order withdraws it, and its receipt stays open. A Suspend under another key takes the suspension over in the same write, so a copy of the old Resume is answered Gone and lifts nothing. After a Drop that was refused, the suspension stands under its own name and a repeat of the Resume lifts it. A repeat of the Suspend that began the suspension withdraws nothing, because it can be older than the Resume |
| Resume of the same suspension at the same cut under a new key, after another order resumed it and before a later suspension or restore | the receipt of that Resume, with the new key |
| Resume of the caller's own suspension after a Drop was ordered over it, or once a fence rebuild relies on it | `Suspended` with the epoch and fence that stand |
| Resume of a freeze that another order, another caller, an operator or Control began, or of an epoch that nothing retired | `Suspended` with the epoch and fence that stand |
| Resume of a retired epoch while a later suspension stands | `Gone` |
| ReadSuspension or ListForks for a retired epoch below the suspended one | `Gone` with the suspended epoch |
| ReadSuspension or ListForks for any later epoch than the suspended one, also the one of an erase under the suspension | `Suspended` with the epoch and fence that stand |
| ReadSuspension or ListForks for a retired epoch after the resume or the restore | `Gone` with the serving epoch |
| Resume while nothing is suspended, or of a quarantined database | `NoDecision`, or `WriterQuarantined` |

`SuspensionId.began_by` keeps the lifecycle principal that began a suspension, because the receipt of the order expires after a day and the suspension does not.
The principal is made from the first delegated key and the account, so a renewed chain or another process of the same workload is the same caller.
[`admit_resume`](../../rust/crates/cell-records/src/records/restore_step.rs) compares it with the principal of the Resume, together with the epoch and the retry key (`ResumeRequest.suspension_retry_key`).
The epoch and the key alone would not do, because ReadSuspension tells them to every member of the audience.
The configured operator presents no capability and lifts any suspension that it names.
[`resume_answers`](../../rust/crates/cell-records/src/records/restore_step.rs) decides whether a finished Resume answers an order under another key.
So a caller whose key expired before it learned the outcome orders again under a new one and changes nothing.
The expired key itself stays refused.
The embedded `rtdb_typed::suspension::Standing` stores exactly one serving, suspended or resumed state.
An authorized replay compares the writer, suspension key and exact resumed cut before rejecting a retired epoch.
A later suspension or a restored writer forgets that replay.
The host supplies authenticated receipts and administrative authority, including admission of the caller.
[`admit_restore`](../../rust/crates/cell-records/src/records/restore_step.rs) asks a hosted `Restore` only for the kind of the beginner: a hosted caller, and not the operator or Control.

No Resume and no Restore of a hosted caller ends a suspension on which a Drop or a fence rebuild relies (`Service::Suspended.relied_on`).
A freeze alone relies on none. The caller reads the legal holds after it, and gives the database back if one stands.
A Drop is judged first, against the head, the writer epoch and the fence of its statement, and only then marks the suspension (`PoolHeads::rely_for_drop`), before it parks or ends anything.
So a Drop that is refused leaves the caller able to resume, and one that was judged is not outrun by a Resume.
Control's own freeze carries the mark from the start, and Control marks a suspension that it finds.
A freeze that another workload left behind is resumed only by that workload or by the configured operator, who names the epoch and the retry key that `ReadSuspension` answers.
If the caller of a judged Drop never repeats it, the database stays stopped until any Drop ends it or the operator resumes it.
The alert names the database and the suspended epoch, not the caller: until the End is sealed, the caller label and the retry identity of the Drop are stored nowhere.
RTDB does not end it by itself, because a legal hold can have come since the Drop was ordered.
Its `Dispose` due item was armed before it was judged, so a node of the pool finds it without a writer and tells an operator from 30 minutes on (`NodeDueExecutor::look_at_unended`).
The incident names the database and the writer epoch of the suspension. It does not name the order of the Drop, because the mark does not keep it.
After the same time the item of a refused Drop ends, so nobody is told to repeat a Drop over a database that was kept.
`RTDB.Cell.HostedSuspension` states these rules.

`ListForks` tells the one who deletes a database which copies of it live, because a fork that a Restore removed from the caller's own catalog is recorded nowhere else.
It reads the lineage register, which names every direct child whatever restore came later, and each attempt that may still bear one.
A child that is lost comes with its successor, and one whose disposal finished is not on the list.
For forks of forks the caller asks for the fork in turn, and suspends it first if it lives.
A fork that ended or was lost can have living forks of its own.
It needs no Suspend, answers under any writer epoch, and keeps its records until the last fork of it is gone, because its disposal waits for them.

`ReadSuspension` and `ListForks` hold `DeskReads` and `RecordReads`, which offer no order, so none of them can carry out a change that its caller ordered.
The node that answers `ReadSuspension` or `ListForks` may still finish or take back a restore that another caller left pending, because it hides the head.
`Forbidden` never says that no fork is left: a hosted caller also gets it once the disposal removed the birth record.
A replacement that another Cell imported after the loss of a region is not on the list.
A caller sees the forks of its own audience and those that nobody was given yet, and only the number of the others.

| `ForksPage.more` | A fork that the pages do not name |
| --- | --- |
| `suspended` | begins only after this suspension is lifted, which retires the epoch, so a later page is then refused |
| `never` | never begins: the database was dropped, declared lost or closed for its disposal |
| `open` | can begin at any time, also from the retained cut of a sealed or split database |

A fork opens its edge in the register before it is judged by the parent's standing for the last time, and the list reads the standing before the register, so one of the two sees the other (`RTDB.Cell.ForkList`).
One birth follows a paused list all the same: the fork that a Restore keeps under that suspension.
Once the parent is dropped, that fork is refused too (`Seats::fork_root`), and so is the successor of a loss that was not yet recorded (`Seats::loss_successor_root`).
So the caller reads the list once more after the Drop, and that answer is final.
SealTerminal with a single successor stays refused for everybody: it ends a database without a decision about its legal holds, and a Drop carries one.

Drop receives the admitted scope and records its writer epoch with the original caller label.
An operator's `Drop` and `DeleteDatabase` name the writer epoch too (`writer_epoch`), and an order without one is refused (`rtdb.cell/drop-writer`).
The operator suspends the database with `rtdb.cell.v1` `Suspend`, looks at its legal holds, and then orders the drop with the epoch in the suspension receipt.
A database that was resumed or replaced in between refuses the drop, and the operator starts again ([erasure](erasure.md)).
That refusal is `WriterEpochStale` with the scope that is suspended, or the scope of the head if nothing suspends it, and the same order is refused again.
A quarantined database cannot be suspended, and `read_quarantine` answers the epoch that its drop names.
It also answers the digest of the incident, from the head itself, so an unreadable evidence record does not withhold it.
Only an operator's `Drop` ends such a database, and it names that digest (`holds_read_after_quarantine`, `DropScope::ordered`).
An order without the digest or with another one is refused (`rtdb.cell/drop-quarantine`), and so is one that names a digest where no quarantine stands.
Over a head that ended, the order is a repetition and gets the answer of the first one.
The digest shows that the order was written after the quarantine. That the holds were read after it is the operator's word, a premise.
Two other heads take an order without a fence, because nothing can suspend them either, and there the whole order of events is a premise.
One has no head version left for a park. The other lost an erase entry, and its drop is refused if anything was committed under the epoch that it names.
An ordered drop is refused while the database owes owner counters (`rtdb.multi/terminal-counters-pending`). Their receiver adds up a total over many databases, and nothing would tell it that a part is missing.
The question comes before the suspension is marked, so the caller can order the drop again, and state that the counters are given up. No request of the wire settles one.
A counter that the caller parks or retires is no longer owed.
Owed counters are reported, and they never decide over a deletion for good. The order can say that they are given up (`owed_counters_abandoned`, kept as `DropRecord.counters.abandoned`), and then nothing about them refuses it.
Without that statement a drop is refused only if the counters were read and one is owed, or if the read failed in any way that does not say that the history is lost or damaged. An order can always be repeated with the statement, and the refusal names it.
A key home that is damaged says neither, because an operator can repair it. If nobody can, the statement ends the database.
That holds also where the only entry of its erase ledger cannot be read under a mark at no position. No writer opens such a database, so nobody can park it, and the drop ends its head at the end that the keepers fence. A damaged entry needs no statement for it.
The statement ends the database and not its disposal: its files wait until that entry can be read or an operator removes it ([erasure](erasure.md#a-first-entry-that-cannot-be-read)).
The statement counts in the same way under a restore that hides the head. If the entry or the restore's receipt cannot be read, nobody can finish the restore now, and maybe nobody ever can. The drop then ends the parked base below it, and takes the restore with it. Without the statement the drop is refused, and the refusal names it.
Any other failed read goes on with a warning. So does a database that no writer can open, parked or not, that is quarantined, or whose suspension carries the mark already.
The answer tells how many were lost (`Dropped.owner_counters_lost`), and leaves the number out where nobody could count them. The disposal of a fence rebuild always gives them up.
A retry of a counter waits at most one hour. After a change of the writer a counter that was tried can be retired or parked at once.
Every order that drops a database carries a `rtdb.disposal.v1.DropStatement`, what the owner of the database states, and `DropRecord.basis` keeps it; an order without one is refused.
The statement says what the end covers, and RTDB asks for no reason.
`Family` covers the database and what was forked from it, and names the owner's own record by 32 opaque bytes. `EndedBranch` covers one branch whose end its parent recorded. `TargetOnly` covers the database alone.
What the owner read before it decided, and whether legal holds were part of that, stays with the owner. So RTDB no longer checks how far such a read went: that it reached the fence of the suspension is the owner's duty.
`DiscardFork` is the one order that ends a database without a statement, and it ends only a fork that was never attached. It says nothing about holds, so it excuses no wait of the disposal for them.
The statement names the database it allows to drop (`dropped_database_id`), and an order that drops another one is refused (`rtdb.cell/drop-statement`).
The issuer states that id where it decides, because an id copied from the order proves nothing.
It also names the database that its own records list (`listed_database_id`), such as the original of the family, a branch or a custody ledger.
The head is ended only if the dropped database is that one or continues it, and the order is refused with the same code otherwise (`LifecycleActs::require_listed`).
A database continues another one only if the signed birth of each successor, from the last back to the listed one, says that it succeeds the declared loss of the one before it. A birth that cannot be read shows nothing, so the order is refused and the end stays owed.
An issuer learns the successor of a lost database from an answer of RTDB, and without this comparison a wrong answer would end a living database of another owner under a statement that was never about it.
A restore that nobody can finish hides the head, and a drop ends the database below it. The restore undoes the commits above its cut, and the lift of a hold is a commit. So a hold that was lifted there stands again, and the head below the restore does not show it.
The statement therefore names that restore by the digest of its order (`hidden_restore_id`), which says that the owner looked at the holds as the restore leaves them. An owner that cannot tell where the cut lies counts every hold as standing that it ever placed, unless a release knew of this restore.
Without that name the drop is refused with `rtdb.cell/drop-restore`, and the remedy `HOLDS_OVER_RESTORE` tells the id (`DropBasis::require_restore`). Nobody can suspend such a head or read its suspension, so a refusal under a restore also says which writer epoch and which fence the order names. An order that names a restore is refused in the same way, without an id, once no restore hides the head: it was finished or given up, and the holds are looked at again.
The mark that hides the head keeps the id and the head below it in one object. If it cannot be read, RTDB knows no head that it could end, and the drop is refused whatever the order states.
No signature covers a statement. It rests on the authenticated channel, on the capability of the caller, on the whole statement kept in the drop plan, which no retry replaces, and on the comparison with the signed births.
So whoever holds the capability of the owner can still end a wrong database: an order that names it as listed and as dropped passes this comparison. Only the scope of the capability bounds which databases that can be.
After two losses in a row the birth of the middle database is needed. Once disposal took its log, that birth cannot be read any more, the drop of the last database is refused for good, and its end stays owed.
The owner avoids this: after each declared loss it checks the signed birth of the successor, writes the successor into its own record, and lists that one from then on. This has to be done before the lost database is disposed of.
The digest is compared in one place: the drop of an original settles its branch only if both orders carry the same one.
A drop carries one `rtdb_history::disposal::Statement` with the owner's listed id, the exact target and the hidden restore, if any.
The issuer alone judges whether the database is exempt from holds.
A `TargetOnly` statement requires standalone custody and cannot settle a relative or clear an unreadable range.
The same native deadline rule as an erase applies to each new drop, including an unbound end.
It rounds the configured bound up to whole microseconds and refuses overflow before sealing.
The order for a branch says that the branch's parent recorded its end (`EndedBranch`), and it is refused if it names another parent than the birth record.
For the successor of a declared loss it names the successor and the parent of the branch that was lost.
`rtdb.admin.v1.Admin` is the whole lifecycle of a named database for a configured account: `CreateDatabase`, `ForkDatabase`, `SuspendDatabase`, `RestoreDatabase`, `ResumeDatabase` and `DeleteDatabase`.
The package has a second service, `RegionAdmin`, with the one call `FailoverRegion`. It ends the writers of a whole cell, so Control alone serves it, to operators, on its operator listener ([storage.md](storage.md)).
An administrator needs `rtdb.cell.v1` for none of it. `SuspendDatabase` answers the suspension that the restore, the resume and the statement of the delete are ordered over.
`ForkDatabase` is the desk's fork in one step, which binds the name and keeps the parent's audience. A filtered fork, a fork for another audience and one that takes its parent's place stay orders of `rtdb.cell.v1` under a capability.
`rtdb.admin.v1.Admin/DeleteDatabase` returns the database name, the encoded `rtdb.cell.v1.Dropped` reply and the unreadability deadline copied from that reply.
With `cascade_forks` it ends the database and every database that descends from it (`lifecycle/family.rs`). It is built and unverified.
The decision is one write: the End of the root selects a drop record that says so (`DropOrigin::cascade_forks`), so the whole tree is decided or nothing is. What follows carries it out.
Before that write the pool asks for every member of the tree. If it cannot answer for one, because another pool serves it, the order is refused with `rtdb.cell/family-elsewhere` and nothing has ended.
After it the call drops each descendant, a parent before its forks. A dropped database admits no fork, so none escapes the walk. Each descendant's record names the root and its statement (`DropBasis::Family`), so nobody decides about it again.
The call answers once every descendant has ended. A caller whose call stopped repeats it. If nobody does, the timer that disposes of the root goes on, because the root cannot be disposed of while a fork of it lives.
So a caller lists no forks, follows no `DatabaseEnd` and waits out no fork that is hidden while its birth is under way.
A repeat may not widen the order: over a root that was dropped alone it is refused with `rtdb.cell/dropped-alone`. The order says nothing about the unpaid counters of the forks, and they are given up with them.
Two things keep the answer and the disposal of the root waiting: a member that moved to another pool after the decision, and a quarantined one, which only an operator's order ends.
Row deadlines run in store-microseconds, rewind on in-place restore with a new event id derived from the restore marker, defer without dropping while suspended, fire once after `Resume`, and fire destination-only after a pool move.
The slot index binds each rekeyed event to its original arming and the restore marker that rekeyed it.
A later restore preserves a rekeyed event when its marker survives at the cap, and preserves a pending fire when its fire time is also at or below the cap.
`rtdb.cell.v1` `ArmedDeadlines` answers a pool-wide question from the due queue alone: one page of the pool's armed row deadlines by due time, table, row-key prefix and purpose (`HeadAccess::armed_row_deadlines` over `DueRegisters::armed_row_deadlines`), paging the shards' time indexes in name order with at most 1024 examined entries, listing an entry only while its subject indexes that generation at that shard, and only for databases whose feed the capability reads (`AccessTarget::FeedOf`) and whose audience admits the caller (`ArmedDueGate`, asked before an entry takes a place on the page or gives its key to the continuation); a fired deadline leaves it, its pending slot read per database by `PendingRowDues`, so a reader watching many databases' deadlines pays per due shard, never per database.
The fired index is keyed by row (table, then row key) and then firing, so `pending_row_dues` reads only the fired range of the rows its selection names and pages in that order.
The adapter passes a typed database and half-open selection into this read, preserving the selection bytes used to bind continuations.
The pool's fired index (`rtdb_cell_due::fired_dues::FiredDues`, register family `row-due-fired`) projects every database's fired, unclaimed row deadlines pool-wide, under `row/<table digest>/<purpose>/<db>.<timer>` and `db/<db>/<timer>`.
During a pool move, fired-deadline discovery hides the fenced source and admitted destination entries while retaining both projections until the destination route is published.
It is a superset of the heads' pending fired slots, never a subset, ordered around the head CAS that is the only commit: a fire records its entry before the CAS that publishes it, a write that claims, re-arms or moves a fired slot or deletes its row forgets the entry after its append settled (`DueReporter::row_deadlines_ended`), a restore or pool move re-indexes the database's pending fires (`FiredDues::reconcile`), and register disposal forgets a disposed database's entries.
`NoDeadlineOutlivesItsRow` binds both deadline roots to the append removing a row, including a table drop and the fork-family resolution of an erase by unit.
A parked restore arms its timers, its wakeup conversions and its first row expiry after its receipt is stored and before its head is public (`stage_restored_row_deadlines`).
A declared loss gives up only a restore without a receipt, so none of them outlives a restore that was given up.
Every repeat of a restore that was given up is refused `RestoreGivenUp` (`rtdb/restore-given-up`). The refusal is final for that retry key: the restore undid nothing, and only an order under a new key can restore the database.
A restore under a suspension that is refused for good is given up in the same way: its target lies past the head or is the head that it would stamp, the history has no such cut, or its order is about another database (`restore_step::refused_for_good`).
The node stores the word in the place of the receipt before it answers, so a repeat after a crash or a lost reply hears that nothing was undone, and an attempt that still runs shows nothing.
A refusal that can pass is not stored, nor one of an order that keeps the undone head.
What the restore undid is withdrawn after that. A restore that stops in between leaves timers whose fire finds no slot, and fired entries, which the pool's list may show beyond what the heads hold.
The writer folds deadline changes over preceding changes within a keeper append, reserves both roots against the append's exact authenticated commitments, and arms the surviving timers before sending.
A write can cancel an arming made earlier in the same append, and the pool clears ended invitations and fired entries once the append settles.
An append that confirms only a prefix of a writer group exposes the roots of the keeper packets actually committed.
An ordered lineage-mask advance uses the same reservation for the slot rows whose census version the inherited mask removes.
The reservation binds the replacement roots to the mask append's position and commitment.
The slot root retains the original event of each arming ended by an irreversible mask in a separate key range.
Rewind carries those entries forward with the root and excludes the named armings, including after a row with the same key is recreated.

### Durable wakeups (R63)

A wakeup lives at a place that its caller chooses, in a database member that remains admitted when the source member closes.
The caller supplies the custody member, the opaque place and a fresh opaque UUID that contains no source data.
The two ids are the raw UUID prefixed by `0x00` for the wake and `0x01` for the payload.
`rtdb_typed::wakeup` declares a table keyed by logical place and constructs a guarded enrollment with two ordinary puts and one `RowDeadlineEdit` with purpose `wakeup`, all in one selected arm.
`rtdb_adapter_api::typed::wakeup` encodes that enrollment for `Data.Submit` and decodes the wake address from `RowDueEvent`.
The payload is an opaque `Binary` column named `payload` and carries a nonempty set of the applicable source erasure units.
The wake has no body, erasure units or row expiry, and the slot belongs only to it.
An erase admitted through the custody member's family closure masks every payload version carrying the erased unit, even on a read of an earlier retained cut, and queues the ordinary physical purge.
A row-scoped erase clears its selected source rows; the family unit erase covers copies in the wakeup table.
A collector may therefore get a live wake and no payload row.
A read refused by family admission must be retried before treating the payload as absent.
If the payload is outside the source's erase family, the source's erase has no authority there and the placement is unsuitable for protected wakeup data.

`Cell.FiredDeadlines` selects the wakeup table, purpose `wakeup`, and the prefix of the two-byte big-endian place length, the place bytes and `0x00`.
The event's scope supplies the custody database, and its address supplies the exact place and id used to read both rows.
After reading the wake, a collector adds the returned unchanged guard and deletes both rows in the submit recording its durable effects.
The wake delete consumes the fired slot in that append, and the guard rejects another completion based on the same wake image.
Any durable effect that depends on the protected payload also uses the read's answer guard.
Each enrollment has a fresh id and one schedule, and completion takes place in the database that owns the wakeup.
Selective forks from a custody member can exclude the wakeup table to keep a copied member from inheriting the custody rows.

The custody database's deadline root holds the slot addressed by table and wake key.
`DueTarget` records the arming owner, including `Unsharded` when home owned every place.
The invitation and R7 index keep the custody member's home as their database.
Fire and fired-index verification resolve the slot holder from the seated home writer or by replaying the witnessed home head.
If the holder changes during a fire, the invitation retries at the newly resolved holder.
A fired-index read with unresolved or changing ownership keeps the entry unlisted.
Pending and selected-row reads consult the custody database's fired root.
For unrestricted readers, `Data.PendingRowDues` checks the winning HOME row for liveness under the captured erasure mask without looking up its visibility declaration.
The page tells an unrestricted reader the newest restore of the database (`last_restore`) and the newest one of an ancestor (`inherited_restore`), which a fork, a range split, a loss successor and a regional replacement carry from their birth.
Only when both are absent does a missing row say that no restore undid it.
The inherited one counts from a birth cut at or after its cap, because a cut below the cap was taken from a line that the restore left as it was.
For an unrestricted due held by a shard, the selected custodian's pending slot supplies the due without an owner row image.
The receiving owner must carry both rows and the slot, including its fired generation, while the family erase resolution reaches only the protected payload row.
This composes `SubmitRequest.guards = 4`, `.mutations = 5` and `.rows = 10`, `Mutation.put = 3`, `.delete = 4`, `.row_deadline = 8`, `RowDeadlineEdit.set_at_micros = 5`, and the current `Cell.FiredDeadlines` and `Data.PendingRowDues` replies.
Readers verify each admitted entry against its database's head (`HeadAccess::fired_row_deadlines`): listed while the slot holds that event fired, kept while it holds it armed or the destination head is not adopted yet, and otherwise forgotten, then recorded back if a head CAS made it pending meanwhile.

`rtdb.cell.v1` `FiredDeadlines` pages the pool index by table, purpose and row-key prefix, listing dues only for feeds the caller can read.
A typed table-name prefix seeks the family projection under purpose, schema and table-name prefix, and uses one cursor ordered by table name, row-key head, database and event.
A request with `one_per_database` names no table and no purpose, and lists the first fired, unclaimed deadline of each database that has one, in database order (`HeadAccess::fired_databases`).
It reads the names under `db/<database>/<event>` once for a page and leaves a database at its first pending deadline, so its cost follows the databases that owe work and a large backlog takes one place.
A process that serves many databases repeats this walk to find a fire that no feed delivered to it.
The walk rests on the write order of the index, which `rtdb_cell_due::fired_dues` states for a fire, a claim, a restore, a fork, a pool move and an erase.
A listed due that an inherited erase withholds ends the page at that event, and the next page reads the next event of that database.
A fork past the page's bound of opened forks starts the next page, so this form refuses no limit for its forks.
A database whose slots cannot be decoded is passed with a warning, because its deadlines cannot be claimed either.
Every form applies the same feed authorization to each due before counting it, verifying it or using its position in a continuation.
An unreadable match contributes no table name, page boundary or continuation position.
Fired-deadline pages are a discovery surface over the caller's readable feeds.
An index page counts at most 1024 authorized entries and returns at most 128 dues.
The due runner populates the family projection from existing exact-table fired index entries in bounded pages before prefix reads open.
New fires, settles and restores maintain the family projection alongside the exact-table index.
The pool watch reads the fired index by database for each change that advanced a fired root.
The pending-dues continuation and watermark byte bounds use the fired-key codec on the maximum escaped address and account for each protobuf envelope's metadata (R83).
Every fired-deadline event carries the verified slot owner's shard id and the logical database's immutable fork-family id, including explicit owner zero at home (R82).
Pending pages retain the owner of each contributing index as they merge by fired key, and take the lineage from the captured home head.
Pool discovery checks which custodian holds the event and reads the logical database's birth lineage once per database on the page.
`PoolFeed` maintains an opaque `FeedPosition` over LKVIEW-v1 range cursors: ranges close only on terminal `Successors`, merge successors wait until every intersecting predecessor is drained, and `keeper_floor` repair replays losslessly or surfaces explicit `Reset { reason: Gap }`.
New feed positions encode the live and pending merge cursor lists using compact v2 binary framing with raw keeper cursor bytes.
The decoder also accepts v1 JSON positions.
The feed classifies ended heads for lifecycle notifications and carries the keeper's head details, including the split child filter digests.
Cell lifecycle replay reads and verifies the selected terminal evidence record.
Cell.FeedPosition passes a decoded pool and interval selection to the feed and returns the same intervals in request order after checking feed authority.
Unary PoolWatch and streaming Watch use the same decoded pool, selected intervals, starting position and database evidence.
`ParkedHead` (fields 8 and 9) and `PoolWatchEnded` (fields 12 and 13) carry `opaque_root_digest` and `proof` from the head register, and no root, basis or masking position. The numbers and names of those three are reserved.
`PoolWatchEnded.Split.last_segment` holds the seal evidence of a log that was awake at its split, as in `Terminal`.
A client verifies them offline with the evidence, and the server reads no root object to answer.
The source reads the head of an ended database and classifies its end from the annex (`rtdb_log::ended::head_end`). A read that failed is an error, and the page does not pass that change.
Even on the first observation, Logkeeper authenticates the retained genesis and its predecessor evidence.
For a roll this includes the prior writer's final packet or the empty segment's initial chain, the fence at that exact end and any checkpoint.
The feed checks the address and selection and compares the result with any head and seal it already holds.
A keeper `NotInScope` from routes, tail discovery, a feed read, replay, a replay cursor lookup or a held wait is a final permission denial.
The subscriber ends immediately and the adapter uses the existing `rtdb.data.v1.Refusal.forbidden` response.
Expiry repair requires the replay vector for a nonzero floor and propagates a refusal of that lookup.
A keeper replay continuation resumes against its original encoded ceiling, checked before keeper routing.
The ceiling must be an ordinary keeper position whose source vector covers the replay start.
A retained keeper coordinate supplies the original range, source position and database but cannot certify its historical head and seal by itself.
If the exact opening is unavailable for any selected coordinate, the range reports a gap at its last proved cursor.
Cell delivers any already proved prefix first, then reports only the intersection of the gap's range with the admitted replay interval.
Excluded coordinates consume the examination budget and carry no projected changes.
A keeper position that advanced over excluded changes can settle an empty replay page before a later gap.
An unchanged position with only a sampled watermark reports the gap immediately.
A continuing keeper page that examines entries and reuses its cursor ends as a malformed page before settlement.
An integrity failure ends the feed as `rtdb.data.v1.Refusal.incomplete_history`.
An owner-feed `Malformed` ends a poll or subscription immediately as `rtdb.data.v1.Refusal.internal`.
`Unreachable` consumes the subscription's bounded retry budget for either the page or held wait.
Subscription cancellation releases an in-flight keeper page read, including expiry repair, before it can settle a new position.
The answer of a held wait only paces a subscriber, which reads a page after every wait, including one that elapsed.
Every `HEAD_READ_PERIOD` (30 s) a database subscription, and a streaming pool feed for each database it follows, also reads the database's head register and its segment's last committed batch from a keeper quorum.
No range owner takes part in that read.
A head ahead of the cursor is delivered from the log through the same continuity checks, and one still undelivered at the next read ends the stream with `incomplete_history`.
While those reads succeed, an owner can therefore delay an advance by at most one period and hide it from the reader's knowledge for at most two.
A pool feed tells an advance only of a database whose audience admits the reader, at a cost of one birth-register read per database and feed, and leaves another out without a word.
A streaming pool feed follows the databases it was resumed with, those a page has named and at most 1024 that its request asks for by id (`PoolWatchRequest.follow`), at a cost of one register read and one keeper round per database and period, 16 at a time.
A database asked for by id is read at once, after the feed's position, and its present head is delivered also when it is idle.
Its reader needs what the head answers and a database subscription need, and the page names every other one in `not_covered`, without a reason.
A database that no page ever named and no request asked for stays the range owner's word, and unary `PoolWatch` reads no heads because its caller sets the pace.
A subscription starts at a version and reports versions, while the feed, the head register and seals name positions of the log.
On a database restored from another region these are different numbers, and the subscription learns the distance once, from the birth that the head names, from the first frame, or from the root the database was born on (`HeadAccess::version_line`).
`PoolWatchChange` tells both: `committed` for seals, and `committed_version` for reads.
A change found this way can precede the writer's own signature over its commit, so `SubscriptionChanged.sealed` may be absent.
A database subscription retains the applied cursor for the next page and the keeper wait, while its resume envelope carries that same position on the wire.
A database subscription without a sampled position opens at the feed's tail and then reads the committed end in a fresh round.
It reports that end when it lies past the client's exclusive starting cut, and reports a database that already ended as ended.
A streaming pool feed without a starting position samples one first, so a split first page names a position the client can resume from.
`PoolWatchPage.from_feed_position` names where a page starts: the position of the page before it, the request's, or the sampled tail.
`PoolWatchPage.seal` is the pool signer's [answer statement](read.md#where-an-answer-comes-from) over the registered intervals and the whole page.
`rtdb_adapter_api::evidence::cut::pool_page` accepts a page only where the reader stands and for every interval it registered, so accepted pages join without a gap.
The statement costs one signature per delivered page.
It does not prove that the page left nothing out: a keeper range's list of advances is its owner's word, and no quorum signs it.
A pool that has no signer yet sends pages without a statement, and one whose signer is not open on the node ends the feed as unavailable, to resume from the last position.
Database subscription cursors fit the encoded Subscribe frame even with maximum credentials and cut fields.
A first watch change may exceed the change page byte target and settle alone.
A later change that cannot fit remains beyond the settled prefix.
If the page needs a narrower source read, it keeps the original keeper starting sample.
If a change itself exceeds the transport ceiling, a definite page-byte refusal names the database, head version and keeper source position of the admitted transition.
Route snapshots and armed and fired deadline discovery size continuations from their register positions and protobuf metadata.
Keyed row feeds open the database's wakeup layout independently and a replaced layout generation gives `LayoutGenerationStale` so the consumer can re-sample.
R48 gives pool watch pages a horizon vector keyed by keeper range interval and birth view.
The feed samples only ranges intersecting the union of the requested intervals and uses a keeper's inclusive acceptance-time watermark once the delivered cursor has drained that range.
A selection is complete through the minimum of the certified timestamps across its intersecting ranges.
An uncovered part of the selection or a relevant range with no timestamp leaves completeness unknown.
A pending successor has no timestamp until the reader drains its intersecting predecessors and reads the successor.
A page split at the protocol byte limit carries the old position until all changes for the new position are delivered.
An idle subscription can publish a new watermark without any head change.

### Wakeup slot transitions (R73)

The slot tree indexes each enrollment by id and by source table.
The authenticated enroller spends one stock entry until withdrawal, with separate bounds of 32 per principal and 256 per database.
The ordered enrollment stages both keys and both stock counts in the same root.
An idempotent retry leaves the original selection, stock charge and start version in place.
A wakeup extends the R63 slot with the greatest matching commit position observed while its wake is owed.
Later matching commits raise that position without replacing the armed or fired event.
A cursor advance consumes the exact pending generation and schedules a fresh, immediately eligible event if any observed change remains past the cursor.
The row-deadline index projects the firing to the pool from the database root.
The owner's `WakeupDecision` gives the deadline append at most one observation and one guarded cursor advance per custody key at its deciding frame.
When both occur, staging includes the frame's changes before consuming the old firing.
The writer reserves the resulting roots against the same keeper group that ordered the changes or cursor.
The owner's passive matcher groups the decided typed row effects by table and logical place.
At one owner, the append authority opens the bounded enrollment view for a writer burst.
Each transaction's resolved effects enter the matcher while the authority is preparing the exact append.
The embedded owner uses the same enrollment decision, matching index and slot transitions with its own resolved writes.
The embedded database publishes its enrollment view and slots in the same versioned snapshot as its rows.
Its forks share the parent's lineage IID key and use child-scoped firing generations.
Retry answers never reach that path.
Wakeup edits belong to the successful branch of an ordered transaction under the authenticated principal.
The owner applies the selected enrollments and withdrawals to its matching view before considering that frame's resolved row effects.
An enrollment observes changes at its applied version and later matching commits.
A withdrawal ends its pending or armed slots and returns its stock in the same root.
A cursor advance names its member and pending event id and settles alongside the handler's guarded writes.
A stale event refuses the append before any of those writes can land.
A keyed lane uses the ordered version of its last cursor edit as a guard.
Clients use `ReactionEdit.enroll_keyed` to select the key and `ReactionEdit.lane` to edit the partition.
The signed Submit arm retains the generation, lane revision, exact firing and consumed writer cursor of an advance.
The hosted append stages the selected arm's lane edits with the handler's signed receipts and row-deadline effects.
The embedded writer applies the same lane decision to the passive transaction snapshot before publishing it.
Embedded cursors resolve the original receipt to its ordinal, and a fork opens the inherited lanes under its birth version. A lane with a pending wake keeps its cursor, and any other starts at the birth.
The Data capability `typed.keyed-reactions` advertises live enrollment, delivery and atomic cursor settlement for base history.
The `typed.reaction-lane-lookup` capability exposes `LookupReactionLane` to an enroller with unrestricted database read authority.
Under `typed.reaction-member-start` the same call takes the cursor of a host whose wakeup has no key and says where that host can start to read.
The `typed.keyed-reactions-fixed-fanout` capability requires an explicit validated enrollment count and a generation-bearing exact firing.
`LookupReactionLayout` returns the layout and its common-guard witness to the enroller before any place needs to materialize progress.
The Cell due runner drains superseded fired entries in bounded pages under the current enrollment and converts exact old-generation wakes by deadline-root CAS.
The `typed.reaction-debt` capability exposes the per-enrollment, exact-place `Data.ReactionDebt` read under the `PendingRowDues` database admission.
The read requires unrestricted row visibility and uses the database's deadline root.
The slot-root fold maintains per-table, per-enrollment, exact-place armed and fired counts and an ordered armed due index, covering the ordinary address and all keyed generations.
Each slot change updates the projection in the same root, and hosted and embedded build the observation using the same count and due rules.
The read takes one count lookup and at most one first-due seek.
The hosted reply carries the holder's cut and slot-tree root, so a firing or conversion can change the observed debt at the same holder cut.
Zero counts certify that the tuple has no slots at the observed root.
Terminal fired-only reads cannot certify this projection.
A legacy root with an active enrollment but no projection refuses the read until the writer stages the projection during writer open or a wakeup slot transition.

The passive lookup uses the delivered slot address for a point read, verifies that its exact UUID is pending, and opens the enrollment and partition from that same deadline root.
It returns the enrollment's key selector, the lane's full current range, revision and exclusive receipt frontier for each constituent window.
The host can recover a bound Changes registration from this reply.
Registration checks the exact range and selector, and registration and lane edits recheck the relevant revisions.
An R60 restore reopens the partition and its constituent cursors from the checkpoint at the cap in the same reservation as the rewound slots.
The marker gives the reopened guards fresh revisions.
A fork preserves the selected count, seeds keyed cursors at the child's birth, and scopes inherited ordinary wakes to the child.
Both forms of wakeup due use the `wakeup-lane` purpose.
The keyed due's row address contains the `0xfffd` prefix, the wakeup id, the eight-byte big-endian layout generation, the four-byte big-endian lane start and the member place.
The unkeyed due retains the `0xffff` prefix followed by the wakeup id and member place.
A standalone declared-key interest can start at a retained cursor covered by an active enrollment of that table's key.
The serving path checks that original lower cut before and after each page and lapses the interest if coverage ends.
The selected arm of a Submit orders a lane count change by Repartition.
The published version is the new generation, each hash retains its exclusive frontier, and that frame's postings use the new layout.
A deployment with the same count validates its common layout witness at the ordered predecessor.
An advance checks the exact pending firing alongside the lane revision and retires it in that same decision.
An owner supplies the latest unconsumed receipt for each successor, including matching changes in the deciding frame.
Only a successor with work beyond its constituent frontier arms a fresh R73 generation.
For an ordinary hosted write, the writer matches its signed coordinates under keyed enrollments and resolves each hash at the reservation's current lane partition.
Each matched lane contributes one coalesced observation to the same R73 deadline root reserved with the write.
The owner's radix index can seek the greatest receipt in each constituent window directly from the end of each covered prefix.
The ordered append reserves a deadline root containing the staged cursor partition, every replacement slot and the corresponding fired index.
An owner checkpoint names that root at the edit's version, and a rewind restores the partition from the same checkpoint that supplies its slots.
An active declared-column enrollment supplies its bound column through the ordered predecessor view.
The typed judge compares each put with every predecessor valid-time slice and remembers the first accepted key in the arm.
An earlier delete in that arm cannot bypass the check.
The lineage coordinate uses the canonical typed value with separate table and column domains.
HotKeySerialHandlerBound is one committing handler per wakeup, logical place and key, because one key always lies wholly in one lane.
The ordered enrollment's key selector and explicit lane count survive canonical request replay and the deadline checkpoint.
Hosted Submit admits a keyed enrollment under the signed receipt history and the keeper deadline register.
The selected arm's enrollment binds the key in time to sign its own row receipts and contribute its first lane due.
An active declared-column enrollment also prevents changes to the column declaration and removal of its table.
The authenticated deadline read derives the initial lane's cursor from the commit before enrollment and uses enrollment itself as the first revision.
The hosted serving attachment opens one guard under the active writer's keeper deadline root, using the authenticated enroller.
A generation change makes predecessor guards stale even when the new layout retains a lane's hash start.
Lane edits reopen the same binding and pass its selector into the successor receipt seek.
The embedded ordered predecessor binds distinct declared columns from its active wakeup registry and the table declaration at that cut.
The hosted writer captures the same protected column set from the committed deadline root and supplies it to the typed predecessor.
Enrollment decisions are append barriers, so ordinary speculative writes use the captured registry until the predecessor advances.
The last withdrawal for a column releases its guard for later submissions.
There is no handler order across lanes.
A wakeup decision records its immutable slot root at its exact version as part of the same append reservation.
Pool moves carry the roots those checkpoints name, copying shared pages once.
Restore seeks the last wakeup checkpoint through the selected version and reinstalls its enrollments, stock and outstanding wakes.
A firing that survives the target cut stays pending, and a wake undone above the cut is eligible again under the restore-derived event id.
A retained terminal head keeps the inactive slot-root reference for forks.
A fork opens the last parent checkpoint through the inherited version of its registered birth.
Its projection carries the registry, the ordinary wakes, and the keyed wakes with the start of each lane of their places, checks that each projected slot contains only the wakeup purpose and targets an empty slot, and records one child checkpoint.
Each inherited wake has a child-specific generation, and the Cold birth CAS installs its slots before the pool reconciles their invitations.

An enrolled member selector uses explicit places or a place family.
An optional half-open hash range uses the typed storage key's existing, lineage-keyed placement coordinate.
The matcher sweeps sorted changed hashes and enrolled range starts, visiting each candidate interest once per affected place and emitting at most one observation.

## Due queue

Each node's `DueRunner` fires only the due-queue shards it ranks first for, and fires each invitation under a claim: one CAS of the item's subject index retires the fired generation and indexes a successor one escalation ceiling ahead (`ClaimDueInvitation`).
Acquiring a due range reconciles that range alone.
When the pool directory reports a changed revision for that range, the tenure preserves its current continuation and requests a fresh pass.
The firing module renews and settles the claim, while the due-report register applies the ordered per-database report after its invitations are armed.
The source checks the move fence before claiming, before dispatch, and before settlement so staging can still find the invitation when a move overtakes a fire.
An item is one chain across its generations: an arm finds the item under its own key or under the key a claim or back-off re-timed it to (same kind, same armed deadline), and re-enqueues it as it stands, so reports never add a second chain or re-time a backing-off one (`ArmJoinsTheItemsChain`).
A collection or a maintenance pass that is armed for now brings forward the later time that an earlier act of its kind asked for, so what an erase owes does not wait for a day-old schedule.
An arm that meets a claim marks it `rearmed`; the claim's settle then re-times the item to fire again instead of retiring it, so a report the act may have read before is never lost.
Row-deadline reconciliation clears a deadline only by its id and armed deadline, never a claimed or backed-off successor.
`DueRunner::run_claimed` schedules renewal every quarter of the escalation ceiling (`Attempt::Renew`).
Retirement or exhaustion of the measured lease window can stop local polling without establishing a remote outcome.
The act of a due runs under the limits of `due_runner/limits.rs`.
After five minutes it is asked to stop at its next step, and its due is taken up again at once.
After an hour it is dropped, and its due fails under `rtdb.cell/due-stopped`, so a claim is renewed for at most an hour and stands one escalation ceiling longer.
That module says why every write and delete of a dropped act may land late.
Three waits have limits of their own, so that an act that hangs does not hold up its neighbours: 30 seconds for the turn of a database, one escalation ceiling for a wake permit, and one for the standby of the shard.
The due then goes back as one whose time has not come, and the shard goes on.
While a standby hangs, a second slow act of the same shard is dropped each time it would need that place.
A maintenance pass that a peer runs for a due goes on without its asker.
The peer answers `StillRunning` after 15 seconds and to every further question about that work, which keeps the due, and it begins no second pass beside the first.
A pass that then fails tells the next asker.
A shard tenure checks rank before every fire, stops admitting on rank loss and drains already started work.

The node agent joins `DueRunner::run` for its pool.
Concurrent calls on that runner queue at one director permit, also retained by its workers.
Across all runners in the process, `direct` uses separate FIFO semaphores for 64 directory cycles, 64 scanner slots and 64 promoted fires.
The worker budget accommodates four unsplit 16-root inventories, with larger inventories sharing turns.
These limits leave the standard sixteen wake permits per runner unchanged.
`Director` (`due_runner/director.rs`) decides which shards are read, waited for, served and revoked, `DirectorDesk` carries that out, and `rtdb_effects::actor::drive` is their loop.
One outstanding directory future reads revisions then topology, independently of local parks, worker joins and one persistent worker acquisition.
A review that falls due during a read starts one more read after it.
A slow cycle cannot indefinitely overtake a ready join or consume a worker slot.
It can prevent discovery of new work, including re-entry of a worker that yielded.
A failed topology read leaves the previous queue intact.

A directory read answers the observed map filtered by rank, and `review` names the changed grants to cancel and removes every held prefix before updating pending work.
A worker that returned but was not joined when a review was taken up still holds its prefix, which then waits for the next review.
A draining parent and two admitted children therefore cost three slots even if the parent later merges them.
A grant is single-use.
Review cannot renew a draining worker in place, even when rank returns before join.
Re-entry needs a successful review after join and a fresh FIFO admission.
Surviving pending prefixes keep FIFO order and the latest split bit.
A new or returning prefix appends behind them.
With b surviving predecessors, b + 1 local worker deliveries suffice to pop the target, counting stale pops.
If at most q other deliveries intervene before each local delivery, (b + 1)(q + 1) deliveries suffice globally under uninterrupted queueing.
Rank must still hold at pop and dispatch.
A queued acquisition survives unrelated review and join events, but cancellation and an empty pending queue withdraw it.

`Tenure` (`due_runner/tenure.rs`) decides what a tenure of a shard does next, `ShardDesk` carries it out, and `rtdb_effects::actor::drive_exclusive` is their loop.
One wait for pressure in `run_bucket` spans the tenure including the initial summary, page continuations, splits and merges.
The first budget is five seconds.
Each scanner registers one waiter before sampling both pools.
A delivery that observes zero remaining scanner or promotion permits broadcasts to current registrations, including on a stale scanner pop.
An initial zero or a broadcast survives release until the first serviced pressure poll after the budget expires.
Once the budget expires, a broadcast can also wake a scanner between periodic samples.
A reservation may precede delivery, so the scanner samples again at expiry and every five seconds while waiting.
A burst that disappears before any observation is invisible.
Compare two tenures with free capacity at both periodic samples, only one of which saw the last promotion delivered and released in between.
Only that tenure freezes on account of the burst.
The signal neither accumulates a backlog nor crosses reacquisition.
The process keeps at most 64 registrations and broadcasts to at most 64 waiters, with no extra tasks or permits.
The biased selects prefer cancellation and pressure over more page work, even under continuous notices.
Cancellation drops pending reconciliation immediately on the next serviced poll.
Pressure drops it and freezes the cache, preserving an already selected batch across a split timeout.
Interrupted split follows the unsplit path with the ordinary generation checks.
An interrupted empty merge can return immediately.
A sent mutation may still win, including the merging mark, child fence, summary repair or final map CAS.
Fresh review reads the map and acquisition rereads the summary and index, resuming a marked merge through the same fences.
Neither an unfinished listing nor a failed conditional update proves emptiness.

The sweep admits no further page, notice, split or merge and removes each selected key once.
With K cached keys including any selected batch it makes at most K offers and K nonempty batches, even across wall-clock changes.
No ready key ends the sweep.
An already started fire still needs a return or promotion.
A child parked at return retains its charge independently.
At a pending first summary with no cached work there are zero batches.
A single joined worker then suffices for the oldest process scanner waiter even if the other 63 reads and all 64 promoted fires never return.
This requires yielding future polls and drops, advancing timers, continued scheduling of worker and director and FIFO semaphore service.
A timeout alone frees nothing.

Restarting every five seconds could permanently exclude a six-second listing.
Each pressure sweep before the first completed pass adds one interval to the next tenure of that prefix, capped at 4294967295 total intervals.
Completion resets the next budget.
With retained hints, repeated admission and a stable pass taking strictly less than m intervals including scheduling and competing foreground work, the mth fresh attempt has enough time for m within the cap.
The first m budgets sum to at most m(m+1)/2 intervals before sampling, excluding waits, sweeps and scheduling delays.
Individual returning calls alone imply no uniform pass bound.
Repeated replacement, unbounded pagination, permanent failure or a delay that always exceeds the growing budget can prevent discovery within this prefix.
A join carries forward the last selected fire and announcement keys so rotating past a failing prefix need not restart there.
These are hints until rank or topology loss, never authority to skip listing or claim validation.

`serve_bucket` returns the exact standby with the scanner result.
`Parked` keeps it by prefix until join or gives it to the next scanner for that prefix.
Rank loss and pruning hints never prune live children.
`Parked::reap_through` polls at most 64 parked handles, independently of directory reads.
After five seconds with empty standby the same unfinished foreground races a queued promotion acquisition.
A foreground return withdraws the acquisition.
With an occupied standby the foreground races its join followed by a fresh FIFO acquisition.
Joining drops the prior charge before queueing, so a busy prefix cannot recycle that charge past older waiters.
A foreground return during the new wait withdraws it and leaves the joined child gone.
The worker suppresses that exact time-index key through reacquisition and repairs after return.
An arm during a subscription gap needs fresh acquisition from page one.
An overlapping node or a successor in a different bucket still needs the indexed generation CAS.
`fire_work` samples the successor deadline after move lookup, inside the measured claim interval.
Otherwise a lookup lasting a ceiling would leave an immediately due successor even with aligned clocks and a prompt CAS.
A return can mean stale selection, refusal or failed settlement.
Neither release nor a keeper wake acknowledges collection.

One foreground per scanner plus one child per promotion gives at most 128 unfinished local fires across all directors.
The future that joins a worker, the worker and its successful result share the scanner charge.
The promoted future retains the director and shares a separate charge with its handle through join, including completed unjoined tasks.
Normal shutdown stops admission, cancels grants and joins workers and parked children alongside outstanding directory I/O without a deadline.
A forced task drop aborts local children asynchronously.
Their own references retain capacity through teardown, and dropping the subscription removes its receiver under the notice lock and reaps only the last channel.
A process crash loses local timers, cursors and queue positions.
Recovery needs the durable invitation or its successor, another successful review and the ordinary claim checks.
An unobserved remote request may still apply after local cancellation.
In particular `run_claimed` can drop the local act on lost authority, releasing its wake permit while `Mover::maintain` has already sent a peer request.
Neither provider work nor retries over time have a bound from these semaphores.

For N the larger of the preceding and current prefix counts, review takes O(N log(N + 1)) ordered-map work plus rank lookups and processing at most 64 held entries.
Per director retain O(N + 64) prefix entries and two cursor keys and one saturating counter per remembered prefix, plus the range revisions, local parks and reseats.
Each worker has a 256-entry notice channel at most, a 64-item batch, 128-entry pages and caches proportional to listed keys and continuations.
The number of runner objects and callers waiting to enter remains external.
One inherited stall allows a finite ready suffix given polling, timer service, continued rank, returning shard I/O and returning foreground predecessors.
Two stuck fires, an unserviced poll, infinite insertions ahead or repeated loss before dispatch defeat that conclusion.
Previously 64 permanent standbys excluded shard 65 despite returning foregrounds.
Now a single scanner finishing its sweep and joined under pressure can pass capacity to the next queued director while all 64 promotions remain charged.
If all 64 foregrounds also stall, no such handoff follows.
A new nonreturning predecessor needs a delivered promotion permit even after a child join.
A failed subject-index CAS in `clear_generation` rereads the generation and rearm bit.
Replacement defeats stale settlement and rearm requests retiming.
A lost reply can hide a committed removal, and cleanup can fail after removal.
Only matching authoritative evidence can distinguish those outcomes, independently of local service.

A maintenance permit wait yields at the escalation ceiling and loses its place, so repeated saturation need not admit the writer.
Once admitted, failover still needs the ordinary wake basis or a certified predecessor, a successful seal and an accepted serving hold.
The current writer flushes and replans under tenure, while pool-level Collect can follow an existing key decision without any writer slot.

For one registered segment, `Repair.CollectionWindow.scan` starts with the pre-review deque and the returned directory, rank and held set.
A directory acquisition, each scanner acquisition and each required promotion separately need at least max(0, n − 63) distinct older departures out of n earlier charges and waits, plus FIFO service.
Directory room alone supplies no read, and a successful review alone supplies no page.
After b + 1 eligible local deliveries and a sufficient listing tenure, a batch with p earlier calls and h inherited calls needs max(0, p + h − 1) matching releases plus any required promotion, continuing rank and serviced polls.
A matching claim CAS and continued lease can then admit `NodePoolDueWork::collect`.
The keeper wake and regional follow are independent, including when the wake is refused.
Only an actual follow poll enters the provider budget in `joint_retirement_progress`.
After a primary installation at P, each disjoint serviced interval that still leaves lag must either spend a loss or strictly increase the secondary revision.
More intervals than losses plus `Run.lagLimit P` minus the initial lagging revision force closure under the provider and healing premises.
A caller still needs a clean matching read pair after the required barrier, then the ordinary lease and generation checks.
An answer lost after the final CAS need not become visible.

The independent orphan route in `Repair.interrupted_orphan_delivery` never substitutes for writer authority.
For Logkeeper's eight I/O permits a surviving ticket with n predecessors needs max(0, n − 7) distinct older departures and a repoll.
After cursor and raw listing time, a yielding inspection gets half the remaining 30-second budget rounded down to nanoseconds, capped at 15 seconds.
A timely authenticated answer fits when twice the overhead is strictly below that remainder.
For H reachable identities, d saved links and at most m misses, H − d − 1 + m scoped link cuts leave one identity by `ProtectionPath.finite_interference`.
Count a landed link once even on reply loss.
Repeated loss before installation, scope changes or a never-returning final poll can defeat completion.
The last suffix, full protection check, current installed head, dispatch and provider evaluation are separate from that count.
Neither scanner pressure nor a cursor grants a delete.

A hosted residual sweep registers each name then awaits Collect admission before the destructive call.
An arm racing a live claim sets its re-arm bit.
A missing reporter refuses that send.
A crash after registration can leave the queue empty, just as if registration had never happened.
`CollectionRecords::update_key_leases` reads the empty lease tag, conditionally publishes a fresh 16-byte `WriteId` at `collection/segment-demand/<db>`, then compares the lease tag.
A marker conflict retries from the lease read and a failed marker write stops the attempt.
A crash before the lease CAS can leave an extra marker.
While pending is nonempty, additions, retries and rotations reuse that marker.
The marker contains no route, segment array, deadline or permission.
Only the ordinary lease CAS following confirmation and keeper time removes a registered identity.

`Agent::run` joins demand discovery independently of writer residency, keeper time and shard rank.
`segment_collection_due` reads the tagged lease, so a nonempty row needs no second GET before route lookup.
The current pool (also a node observing no remaining route) can nominate Collect.
A foreign route waits for its own pool and a late arm still faces move, claim and generation checks.
For an empty row the cleaner captures the marker tag, fences the sampled lease by rewriting it under a fresh register envelope (create on absence), then deletes only that marker tag.
A permanent seal already fences all registrations.
A registration that advertised before the fence either wins the lease CAS first, blocking that fence, or loses its old lease tag.
A registration reading after the fence replaces the marker identity, blocking any delayed delete.
Without fresh identities, a content-tagged store could accept a late empty-row CAS or remove a recreated marker.
A failed fence or delete can cost another visit, never a lost hold under the register contract.

Each non-draining node reads the pool's `DueBuckets/segment-demand` position and lists at most 16 demand names per five-second review.
It joins their attempts concurrently, then conditionally publishes the next opaque token or wraps under the original tag.
A sibling advance, even around a full cycle, invalidates a delayed write.
A single-page cycle writes no cursor.
LIST failure keeps the position for one retry, then wraps to recover from expired tokens.
A lost cursor reply counts only if the write landed.
A crash before publication repeats work and a crash after publication resumes on the next page.
LIST and each nomination have five-second cooperative timeouts within a fifteen-second pass including cursor I/O.
Cancellation ends local waiting and does not bound outstanding remote work.

With 9,999 inactive leases before one pending row and full pages, the old walk needed 625 ticks (3,120 seconds from the immediate first tick to the last at ideal cadence), plus any overruns from sequential waits.
Repeated one-page tenures could miss forever.
Once stale hints drain, the new case takes one LIST and one lease GET plus cursor read, route and arm per node.
An empty cycle costs a cursor read and LIST.
For A pending and S stale names, a full packed traversal takes ceil((A+S)/16) nonempty pages and at most one cursor CAS per page.
Cleanup adds a marker GET, at most one lease CAS and a tagged delete per stale row.
First registration adds a marker GET and conditional write per attempt.
Retained state is one marker per advertised database, one token per pool, and up to 16 concurrent visits per node, in addition to the authoritative rows and provider versions.
With 10,000 active or stale names the packed cost is still 625 pages.
The actual bound counts returned pages including short, duplicate and empty pages.
Progress requires a shared provider namespace with resumable finite coverage of stable names, successful cursor turns through the target and a serviced fresh route and arm.
Arrivals behind the cursor need wrap.
Repeated loss before advance, repeated token expiry, omission, unbounded arrivals ahead or unavailable stores defeat progress.
Neither advancement nor timeout proves a poll of every downstream service, settlement or visible acknowledgement.
On restart the range directory and announcement repair recover published demand without a writer notification.
The native keeper wake is volatile and must be offered again after restart.
Collect reads the post-pass pending array once more and retains its invitation even if the extent journal is empty.
On NotFound, collection reopens residual names before `collect_after_head`.
A refused head or move check can still defer the whole act.
For remaining work at a Hot or Cold head with a writer route, at most 64 fresh probes seek a Live key and the first requests ordinary Maintenance.
That invitation must acquire its own permit and tenure.
Neither the nomination nor the Live observation grants a deletion.
An ordinary maintenance pass also transfers observed debt to Collect before routing to the writer.
Neither discovery nor an empty pass proves regional settlement, deadline expiry or delivery.

Only a failed act counts toward escalation (`OnlyAFailedActCountsTowardEscalation`): an act that names its next time (`FireOutcome::Later`, disposal while storage remains) re-fires then, a not-yet or deferred item is re-checked at the escalation ceiling, and a control replica's `REGISTER_DISPOSAL_NOT_OWNER`, a `ForbiddenKind::NotOwner` refusal read by its leaf across the peer protocol (`Disposal::NotOwner`), re-routes the item one shard review ahead; an admitted drop whose head never seals answers `Failed` and escalates.
A disposed database's cell-scope registers are deleted by the control process for the node holding the `register_disposal` claim (`DisposeRegistersOnlyForTheClaimingShardOwner`); since the claim is the node's own write, the control process also reads the database's head from the claim pool's head register (`HeadRegisters`) and disposes only a database whose head proves its drop (`LogEnded::read`), and only the registers of that pool and of pools the database has left.

### Fork-family resolution due (deleted)

SHARD-v2 R53 deleted the family wake due and the internal `ResolveFamily` peer request: the hosted purge receipt settles over the family window from durable records alone, and read admission uses the issuer's marked family prefix directly.
No publisher arms a family resolution due.
`resolve_family` stays a reserved due kind: an item armed before the cutover still parses, and its fire drops it; a due report naming the reserved `ResolveFamily` purpose decodes with that entry dropped.

## Network planes

A process's network surface is organized by audience, not by protocol.
Each plane is one sealed listener type with its own authentication contract, and the code, never configuration, decides which services a plane serves.
Authority checked on each call stays in force on every plane; the plane is the outer boundary, not a replacement for it.
This section records the endgame and the cutover that reaches it; each stage lands as a hard cutover that updates this section, `spec/control-plane.allium` and `spec/trust.allium` in the same commit.

| Plane | Who connects | Authentication | Serves |
| --- | --- | --- | --- |
| Client | applications, tools, the edge's pgwire splice | TLS under the node's own identity, SNI names the pool; credentials, capability chains or a possession-only client key per call | pgwire (ALPN `postgresql`), and on ALPN `h2`: `rtdb.v1`, `rtdb.data.v1`, `rtdb.cell.v1`, `rtdb.admin.v1` and Flight SQL |
| Peer | same-cell nodes, workers, followers, control and the ingress | mutual TLS under cell-issued process identities; the ALPN names the protocol and the certificate's cell, pool and role decide admission | framed `rtdb.peer.cell.v2` (between data pools: only requests for dues, recovery images and their refresh), pool relay, routed ingress, idle owner, membership gossip, peer cache, `rtdb.maintenance.v1` and jobs |
| Operator | operators and their automation | mutual TLS under an operator identity (see [trust](trust.md)) | `rtdb.operator.v1` and `rtdb.admin.v1.RegionAdmin`, served only by control |
| Probe | load balancers and orchestrators | none; it carries no data | `/healthz/started`, `/healthz/alive`, `/healthz/ready` |

### Operator dispatch

Control binds separate `process.control.peer` and `process.control.operator` sockets.
The AWS module exposes TCP 3006 to operator security groups and keeps peer TCP 3001 on trusted ranges.
The local readiness receipt uses format 3 and publishes the operator endpoint separately from peer addresses.
Each named operator authenticates on the operator listener and each RPC requires a live, unrevoked permit for its target, effect and request digest.
The operator JSON command runs through `Operator.Admin` and retains its possession-backed creator and explicit tenant audience.
Client lifecycle calls retain their own configured account or tenant capability checks.
The client swap decoder rejects the retired `force` and `namespace` fields before decoding can reduce a forced request to an ordinary swap.

For `Move`, `Drain` and `FinishBlock`, the target is a pool and a canonical node UUID.
Control selects the live registration, verifies the dialed peer and rechecks the permit before sending the work.
The node accepts `rtdb.maintenance.v1.Maintenance/Apply` only from a live Control member on peer ALPN `rtdb-maintenance/1`.
The operator cannot choose a network address.

The operator JSON request `members` lists the Cell's pools, or reads one pool's population.
`rtdb members` follows both and prints one JSON object.
A member states the RTDB commit compiled into its process, and a build without `RTDB_REVISION` states none.
The population comes from the members' own records, because the published summary drops a member whose lease expired.
Such a process may still serve, so it is listed as `lapsed`. Only a clean stop removes a data member's record.
A crashed process never stops cleanly, so an operator states its end with the JSON request `settle_member`.
It names the pool, the node, the exact instance and how the end is known (`because`), and Control adds the authenticated operator and the time.
`MemberStanding::settle_ended` writes that evidence into the member's own record under the tag it read.
That one write is both the end and the closure: the process holds the tag of its last renewal, so its next write conflicts, `MembershipAgent` finds an ended record where it would adopt its own, and it is displaced.
A deleted record would instead let the process register again.
The first statement stays, and a repeated request answers with it.
A record that names another instance, or none, refuses `rtdb.cell/member-instance`: absence shows no end.
A current lease refuses `rtdb.cell/member-current`, because a process that renews has not ended.
An expired lease admits a statement and is never one.
The member is then listed as `ended` with its evidence, and its node name is not used again.
The lease, role and writer key stay as the process left them, so placement, writer lookup and recovery treat an ended member exactly as an expired one.
The statement gives no authority: a process that was wrongly stated as ended can still finish work it already admitted until its own fences stop it.
Control's role may put a member record only under an observed tag. It can neither create nor delete one.
A build from before this field cannot read an ended record.
The processes of the pool read its member records, and so does every ingress and every control replica of the cell, for every pool.
All of them therefore run a build that has the field before the first statement in the cell, and none returns to an older build after it.
Nothing enforces this order, and `settle_member` cannot check it: no record lists the ingress replicas, the control roster forgets lapsed ones, and store admission binds only nodes that write.
An older build fails closed: its census of the pool stays incomplete, and it answers `Unknown` for that writer, so it cannot take the fence recovery that needs the writer's settled absence.
A pool's `membership` is its log version when that stood before and after the read, and 0 otherwise.
The control roster drops expired replicas at its next write, so the control pool always answers 0, and a control replica has no record to settle.
A member that is missing is not known to have stopped, and a later one can still join.
An answer can therefore name a process on an old build, and never decides whether that build may still act.
The population lists no keeper: the Logkeeper commit linked into RTDB is not the one a keeper runs.

The operator JSON request `read_pool_kek` answers the newest key-encryption key (KEK) generation of one pool, and `rotate_pool_kek` replaces it.
The KEK wraps the data keys of the pool's log segments, and [storage](storage.md) says what a rotation protects.
A rotation names the pool and the generation that it replaces (`replaces`), which `read_pool_kek` answered.
Control refuses a pool without a storage domain binding (`rtdb.directory/pool-domain`) and a reserved pool.
It asks a live node of that pool for the newest generation, and refuses `rtdb.cell/pool-kek-generation` when `replaces` is neither that one nor the one before it.
Then it rechecks the permit and writes the order into its own register family `pool-kek-order`: the pool, both generations, the authenticated operator and the time.
Only after that does it ask a node over the peer channel (`Request::PoolKek`), because the key bucket lets a data node create a KEK and Control none.
A node takes the request only from Control and only for its own pool.
If a node gives no answer, Control asks the next live one, at most three in all, since every node finds or finishes the same successor.
The answer settles the order with the operator and the time of the request that was answered.
A node can end after it created the KEK, and Control can end before it settled the order.
The order then stands unsettled and already names who asked, and nodes already seal under the new KEK.
Repeating the request, by any operator, answers the same generation, creates nothing and settles the order.
The first order of a generation stays, so a repeat never replaces who asked first.
A repeat that comes after a later rotation is refused with the newest generation, and settles the older order.
If that later rotation comes after Control recorded the order, the refusal also says that the outcome is unknown, because a node that gave no answer can have run the order.
A late, lost or contradictory answer leaves the order unsettled with an unknown outcome, and a definite refusal of the key home ends the request at the first node.
Drain acknowledges acceptance by the node supervisor, which owns graceful shutdown and its deadline.
For a flush Control passes the configured account credential and the operator's observed source address to the node.
The node checks the configured account and database Control grant before resolving the name in its pool.
It looks up the current attachment by database UUID and revalidates authority and tenant membership before flushing.
Reservation limits use the dedicated database's immutable birth ceiling and an expected revision.

### Plane invariants

- A node's only client entry is its client front; the engine binds no socket of its own, and tests reach the pgwire and gRPC servers through `serve_connection` over memory streams.
- One process binds one peer listener; every mutual TLS protocol between cell processes is an ALPN on it, so no protocol has a dedicated port.
- No gRPC service is served by more than one plane, so a service's full method set answers on its plane and no listener answers a partial subset with `UNIMPLEMENTED`.
- Operator-only RPCs live in `rtdb.operator.v1`, except for the takeover of a lost region, which is the service `rtdb.admin.v1.RegionAdmin`: the cell accounts, fence actor resolution and fence register rebuild, recovery reads, the forced `SwapFenceLineage`, grant-root administration, `RevokePrincipal`, `RetirePool`, `Move`, `Drain`, reservation limits, store admission and `finish-block`.
- Tenant lifecycle authorized by the tenant's own capability or configured account stays on the client plane: `Create`, `Drop`, `Fork`, `DiscardFork`, `Attach`, `Restore`, `SealTerminal`, `Suspend`, `Resume`, and the six calls of `rtdb.admin.v1.Admin`.
- A capability that covers the whole cell orders a `Drop`, `Restore`, `Suspend`, `ReadSuspension` or `Resume` only for a database whose audience holds its assigned key or account. Another tenant's database and an unknown one get the same `Forbidden`. A repeat of the caller's own admitted order is answered from its receipt after disposal deleted the birth record.
- Read-only access is authorization only: a principal whose grant or capability lacks write is refused writes with `rtdb.auth/read-only-grant` on every protocol, and no listener carries a read-only mode.
- Metrics leave the process only through its push exporters; the probe plane serves no metrics and no action.
- A member record advertises its client address beside its peer address, so the edge dials what the node bound rather than a port both sides configure.
- `Deployment::Local` alone carries `LocalListener`, a loopback-only plaintext pgwire and gRPC listener for development; no other deployment or role can express it.

### Edge

The ingress process binds one client-facing TLS socket at `process.ingress.listen`.
The cell module publishes `cell_endpoint.port` as TCP 5432, preserving the pgwire port through the NLB, its IPv6 target group and the task.
One `Listening` loop holds a connection permit from accept to close and gives each client an independent handshake deadline.
`rtdb_net::tls::PendingTls` parses the ClientHello once with rustls and retains the original first flight until dispatch.
The edge requires exactly one ALPN, either `postgresql` or `h2`, and closes missing, unknown or mixed offers before any server handshake bytes.
With `postgresql` the edge selects the pool by the first SNI label and offers the unchanged bytes to ranked members at their advertised client addresses.
The selected node terminates TLS with its own pool identity.
With `h2` the edge continues the handshake with the cell client wildcard and requires a client certificate under `clientCaPem` (the cell CA by default).
`rtdb_adapter_server::ingress::RoutedIngress` serves that session, authorizes each RPC's pool target against the certificate and forwards it over the peer plane under `rtdb-pool-http2/1`.
Flight SQL clients use the same host and port and supply the database or the pool target on every RPC.
The TLS identity and client trust are mandatory even for deployments whose clients currently use only pgwire.
The `flightListen` key, the Terraform Flight toggle and the separate listener are gone.

### Configuration

Process configuration owns every socket: `process.node.{peer, clientPort}`, `process.worker.peer`, `process.follower.peer`, `process.control.{peer, operator}`, `process.ingress.listen` and an optional `probe` per process.
A `Deployment::Local` node names its developer listener in `process.node.local: {pgwire, grpc}`, loopback addresses only, and announces what it bound as `localPgwire` and `localGrpc` in its ready receipt.
Engine configuration owns service settings only: `pgwire: {maxConnections}`, `flightSql: {…timeouts}` (absent mounts Flight SQL with its default timeouts, null unmounts it), `paging: {pageTokenTtl}`, `typedReadTimeout`.
The engine binds no socket: its pgwire and gRPC services take connections from the client front, the peer relay, the cell ingress and the local listener.
The retired engine keys include `server`, `grpc`, `healthz` and the listener fields `host`, `port`, `readOnlyPort` and `ssl`.

### Metric export

The node (including the node in a combined local process), read follower and worker each use the registry of their own process.
Control and ingress have no registry.
A worker constructs one only when a metric destination is configured.
Each `!Otlp` module binds a full metrics URI and its own trust settings to the process network.
The engine accepts a prefix before `/v1/metrics` so Prometheus can receive requests at `/api/v1/otlp/v1/metrics`.
The service name is `rtdb` and the certified member ID supplies `service.instance.id`.
The registry node ID, assembled role, certificate cell and pool supply `rtdb.node.id`, `rtdb.role`, `rtdb.cell` and `rtdb.pool`.
Prometheus promotes those attributes and translates metric names with underscore escaping and unit and counter suffixes.

The metrics owner joins independent OTLP publication futures with the existing CloudWatch step driver.
Each OTLP destination samples the cumulative view immediately and then on its monotonic interval (default fifteen seconds).
The interval must fit signed nanoseconds and be at least one millisecond, the receiver's timestamp precision.
Missed ticks skip ahead and shutdown cancels outstanding OTLP samples and sends.
CloudWatch alone consumes completed sixty-second steps and the final partial step.
OTLP keeps one snapshot per destination and encodes up to 256 points per request under the registry budget.
Sampling and all requests share ten seconds, with at most five attempts per request and no retry of partial success.
The registry counts accepted points, failed points including the unsent remainder, and publication errors by module index.

Each counter is a cumulative monotonic sum with a fixed start timestamp.
Gauges preserve their values and native units.
Each timer records disjoint lifetime buckets alongside its rolling percentile windows.
OTLP exports cumulative explicit histograms in seconds with bounds at both alert thresholds.
Rolling percentiles cannot reconstruct a cumulative distribution, so the dashboard and alerts estimate p99 from five-minute bucket rates.
Distribution summaries carry cumulative count and sum with the observed p50, p95 and p99.

### Probe listener

Each process may name one IPv6 socket address in `probe` under its process section.
Omission leaves the process without a probe socket.
A combined local process names `process.local.probe` once and its node hosts the listener on loopback.
Nested control and node probe addresses are refused.
Assembly binds the socket before starting the role and the host driver starts serving probes when the role serves.
The ready receipt reports the bound address in `probe`, or null.
The driver shuts the listener down at the start of drain.
The sealed `Probe` routes return fixed HTTP responses and have no access to the catalog or metrics.

### Cutover

| Stage | Change | Status |
| --- | --- | --- |
| 1 | Remove the engine sockets and the read-only port; engine keys become service settings; `LocalListener` for `Deployment::Local`; tests serve over memory streams | done |
| 2 | Member records advertise the client address; the edge's `nodeClientPort` goes | done |
| 3 | Peer cache and jobs become peer-listener ALPNs; `peerCachePort` and the worker job port go | done |
| 4 | One edge port; `flightListen` goes | done |
| 5 | Operator identity class and the `rtdb.operator.v1` package; operator RPCs leave `rtdb.cell.v1`, `rtdb.admin.v1`, `rtdb.data.v1` and the framed peer protocol | done |
| 6 | Process-owned probe listener and removal of `/metrics`. | done |

## Deployment roots

A cell deploys as one Terraform module, `aws/terraform/rtdb-cell`, the only one that a deployer applies for it.
It holds the shared identity (cell CA and issuance function), the registers bucket and its control role, the storage domain, the keepers (Logkeeper's `logkeeper-cluster`, composed and placed by zone) and the edge, and it runs every pool as an instance of the internal module `aws/terraform/rtdb-pool`.
`pools` names the pools in the home account and `member_accounts` those in each member account, with the account's network and its provider slot.
`capacity_tier` sizes the control, ingress and keeper services, and a pool's class sizes the pool.
What a pool takes from the cell is `local.pool_contract`, which no output carries.
A pool leaves the deployment when its entry moves to `retired_pools` with the position of its `PoolRetired` receipt.
Two resources that Terraform may not destroy keep each pool name and each receipt, so a plan fails where an entry goes without a receipt or a retired name comes back.
The module takes the receipt from the caller and does not check it against the pool's journal.
Before starting a pool, the home control role records its `PoolDomain` binding with `rtdb bind-pool-domain`.
The binding names the storage domain, and one record of the domain names its object store and both key stores for all of its pools.
Every node, worker and follower compares both with its own document before it opens any of them.
A process does no work, and accepts no call, before it advertised itself and then read the binding once more. While the registers do not answer it waits and asks again, advertised as draining so that no peer sends it work.
After five minutes, or at once where the binding differs or its access is refused, it tells an incident, withdraws its record and ends with an error.
Its exporters and the watches over its certificate and its cell's store admission run while it waits.
Only `rtdb move-domain-media` replaces the domain's record, after every process of every pool bound to the domain is observed to have ended.
The issuer reads the binding on each issuance or renewal and requires the cell's configured storage domain.
The cell and pool modules both render head and annex access from that one domain.
The home bucket matches a member task role to its pool tag, account, organization and cell OU.
Nodes and followers can read the heads and annexes in the cell's storage domain and the cell's keeper hints.
A node's head and annex grants require `If-None-Match: *` for creation or `If-Match` for replacement.
Changing the pool set leaves the cell policy and existing pool role policies unchanged.
`rtdb_deploy::iam::Root` renders the home register bucket's member grants and the pool roles from the same register declarations.
Its concrete and Terraform renderers share the storage owners' register prefix, scope, class and family parts.
The deployment compiler chooses the action and reach, including which statements name an exact register or list operand and which cover descendants.
The home issuer's point reads use the same physical register mount as these grants.
Member-side role policies and home-side resource policies both apply to cross-account use.
Control opens cell accounts in one cell-specific Organizations OU as quota headroom requires, in the serving region and regime.
The home cell shares the regional Transit Gateway set and the Cell-managed trusted IPv6 prefix list with the exact OU.
Each member account retains its private VPC, IPv6-enabled attachment to its own selected regional gateway, private IPv6-enabled subnets by physical Availability Zone ID, and node, worker and follower security groups before placing pools there.
The cell creates those security groups, the routes to the gateway and an ECS cluster in the account, and every member pool runs on them in the cell region.
RTDB's AWS listeners use IPv6-only wildcard sockets for nodes, workers, followers, control and ingress.
Advertised RTDB task addresses use the private subnet's IPv6 assignment.
Member endpoints, including peer-cache endpoints, must use native IPv6 under the address contract shared with Logkeeper.
Publication and membership reads refuse IPv4 literals and IPv4-mapped IPv6 with the typed `MemberIpv4` error.
Member DNS lookups refuse a result containing an IPv4 address before dialing any address.
Incoming peer TLS checks the address family before admitting the certificate.
The cell module passes the trusted IPv6 prefix list and private IPv6-enabled subnets in the serving VPC to Logkeeper.
Each keeper zone supplies its own subnet.
Each hosted keeper listens on `[::]:5448` and publishes its IPv6 endpoint in its signed hint.
AWS requires dual-stack subnets for the IPv6-capable NLB.
The NLB admits direct TCP 5432 only from the serving VPC's `store_client` group and forwards over IPv6 to tasks that admit only the NLB group.
The NLB subnets and Fargate task subnets are supplied separately.
The home VPC serves bootstrap ingress before the Cell enables member transit.
A member-enabled Cell places the NLB, its ingress tasks, its Cell-owned data pools and its Logkeeper groups in the trusted member serving VPC.
The member shares these subnets to the Cell account, which owns the existing ingress and keeper identities.
The serving VPC's Store wildcard AAAA alias targets the NLB.
In each remote client VPC the same wildcard targets a local IPv6 interface endpoint for the NLB's PrivateLink service.
The cell accepts only endpoints that enforce the [Store client group boundary](trust.md#store-network-admission).
The member network's transit listeners on TCP 6432 and 3001 serve the edge's downstream connections to pool nodes.
The control tasks stay in the home VPC.
The gateways use static routes to peer IPv6 aggregates over regional peering.
The network owner installs static IPv6 routes to local VPC attachments with propagation disabled.
Member subnet admission checks only the IPv6 ranges, so each VPC can use the same local-only IPv4 block.
The only IPv4 rule on RTDB task groups is TCP 443 egress for AWS HTTPS endpoints through local NAT.
Home and member ingress rules reference the trusted IPv6 list once per transit-reachable role and TCP port.
The Cell validates that the list contains exactly the gateway ranges, including the Home ranges on the home gateway.
Jobs, follower reads and peer cache use same-VPC role groups.
The cache roster keeps the ranked disk lifetime separate from its current process, address and optional writer key.
Cache checkout and reply admission use that exact current route, including when a replacement process retains the disk and binds the same address.
Peer operations still use their existing cell, pool and role authentication, and gossip authenticates the serving node whose published membership it reads.
Customer code runs in each member's separate sandbox VPC, from an address pool absent from the trusted list and transit.
The process deployment still names the home cell's registers, storage domain, issuer and keepers.
The launcher translates the task's local Availability Zone name to the home cell's name for the same physical zone.
Control records account openings and closures through `rtdb.operator.v1.Operator/SetCellAccount` on its same-cell mTLS operator listener.
The lifecycle desk reserves the home account and writes one conditional register per cell account under `rtdb/cell/<cell>/cell-admin/rtdb-identity/member-account/<account-id>`.
A revision of zero asserts absence.
Open and Closed records carry positive revisions, and a close leaves a tombstone so any earlier open retry is fenced.
Control recovers a lost reply through `rtdb.operator.v1.Operator/GetCellAccount` on the same operator listener, using the current durable revision and state to reconcile the edit.
`rtdb.operator.v1.Operator/ListCellAccounts` pages through Open and Closed records in ascending account-id order on that listener, with an exclusive account-id continuation.
Each returned state and revision comes from its own live register read, with no shared snapshot across entries or pages.
The issuer's IAM-authenticated function URL delegates to the organization, and the issuer restricts signing to an Open account and that account's `m-<account>-` pool namespace.
The issuer follows the account register on demand for each eligible member request, including renewal, by a fresh account-key read from home storage.
Each issue or renewal of a data-pool certificate also reads that pool's create-only `PoolDomain` in home storage.
The [trust subsystem](trust.md) defines the signed domain name and the refusal on disagreement with the deployment.
Membership performs constant work for each account edit or issuance and has no whole-cell materialization or restart dependency.
An unreadable member record fails admission closed.
The issuer never infers a record's absence: a storage 403 on its point read is the typed `rtdb.storage/permission-denied` denial, never retried, which the function URL answers 403 with that code instead of a retryable 503.
Absence is decided only by Control's create-only writes of the records it provisions; the issuer's role holds `s3:GetObject` on those families and no `s3:ListBucket`, so an unprovisioned record refuses as a denial.
The cell CA and issuer, the control identity and the KMS administration authority stay in home.

## Reservation limits

Control accepts a reservation policy for a routed database born with dedicated FIFO ordering.
Control records the attempt lease, live count and aggregate lease-time limits by database identity and revision in the cell-admin `reservation-limits` family.
The birth provision supplies the initial values and permanent ceilings.
An edit cannot turn shared ordering into dedicated ordering.
Single-log serving nodes read the policy when admitting a new grant, so an open writer uses a new limit without reseating.
Clearing the policy disables new grants and leaves already admitted leases and their charges in place until the turns end.

## Store admission

Control records which RTDB commits may write in the cell, in the cell-admin `store-admission` family (`StoreAdmissionRecord`).
A cell without a record is at generation 0, which admits every build.
`SetStoreAdmission` records exactly the next generation by compare-and-set, answers a repeat of the recorded edit with its record, and refuses an edit that names an older generation.
A rollback is a later generation that lists the earlier commit again.
A build that states no commit is never listed.
This record is the only authority over which build writes: what a call requires says only what its caller can talk to, and never reaches it.

`rtdb_cell::store_admission::StoreAdmission` is every writing node's `CellWriteFence`, and holds the region-loss enrollment beside its own judgement where a cell has one.
One loop observes the record once a second for all databases of the node, and one observation serves checks for at most 15 seconds.
A seat consults the fence before each keeper send, before it releases the acknowledgement, and before a roll, a Hot seal or a live resumption.
A call that was relayed, queued or admitted under an older generation therefore meets the current one at its append.
An exclusion found before the send is definite, and one found after it withholds the acknowledgement, so the outcome is unknown under the same key.
Reads and answers from an existing receipt append nothing and are not refused.
An excluded node drains, hands its databases to admitted nodes, withdraws its member record and exits, and an excluded build does not start.
A region loss fences the writer without that drain, and refuses every read ([What a region recovery promises](storage.md#what-a-region-recovery-promises)).

An observation takes a keeper round first and reads the record second.
Each append made under it carries the round's lower bound plus a 20 second term as its keeper ceiling, and a keeper refuses the append once its own clock is past that ceiling.
A process that pauses after its last check can therefore not append later than the term.
An observation that excludes the build gives no ceiling, whatever an earlier one allowed.

`floor` is the generation below which no observation can still carry an append to a keeper.
Control fixes the closing instant from a keeper round begun after the generation was recorded: its upper bound, the term, and the keepers' largest lag.
It moves the floor to the generation once a later round's lower bound is strictly past that instant.
Repeating `SetStoreAdmission` takes these steps, and a cell whose pools give no keeper time keeps its old floor.

The floor bounds new appends of processes that have this fence.
A build that predates it ignores the record.
A batch that a keeper accepted before the floor can still be completed by a later recovery of its segment, which an admitted writer performs.
Object uploads and deletions of background jobs, head parks and terminal seals, and a node's own served log are outside the append ceiling.
While a node cannot read the record or reach keeper time for 15 seconds, it stops writing.

## Tenure fences

A fence lineage is identified by the cell, the authenticated actor and a stable lineage name the caller chooses (1 to 64 bytes of `[0-9A-Za-z._-]`, compared as exact bytes).
The actor is the authenticated stable actor, not the receipt principal: `rtdb_principal::Principal::fence_actor` is the `rtdb.fence/actor/v1` purpose of `rtdb_trust::actor::digest` over `Principal::stable_actor`, the one proved-`TenantSelector` derivation that `Principal::capability_actor` (permit provenance) also uses.
A key-only capability chain names `CapabilityKey { cell, first-delegated key }`, the selector its tenant member and permit provenance use, so one service's ledger and data grants, and a rotated process key under the same first-delegated key, share one fence actor.
A proved local or OIDC account names its issuer-qualified identity, and a named but unproved account, a pool-signed ticket or a chain of another cell has no fence actor and is refused.
`NodeHeads::fence_actor` qualifies the derivation with the node's cell, and lineage swaps, enrollment listings and the submit session all take their actor from it.
`rtdb_typed::fence::FenceNamespace::of_lineage` derives the lineage namespace as a domain-separated SHA-256 of the `FenceActor` and the length-prefixed name.
Requests carry only the name, so the actor half always comes from authentication.
A fence-writing submit binds its actor through `AdapterSubmitOptions::fence_actor` into `GuardedWrite::with_fence_actor`, and the canonical request carries it beside the name under the `\xffrtdb.fence-lineage.v2\0` prefix, so ordered judgment, replay and the home register check all read `GuardedWrite::fence_namespace`.
One actor therefore holds many independent lineages, and every register, installation record, rebuild admission, directory entry, Home drain counter, ledger stamp mark and folded fence authority below is keyed by one lineage namespace.
Native Submit names the lineage in `SubmitRequest.fence_lineage` exactly when a branch carries a fence write.
The cell keeps a conditional enrollment directory keyed by lineage namespace, ledger identity and database identity.
`Data.ListFenceEnrollments` names one lineage and lists the authenticated actor's enrollments for it.
The cursor resumes after the last returned ledger and database pair, with the current name and drop evidence obtained from cell registers.
Home enrolls before admitting a first fence mutation, and a fork or loss birth enrolls the ledger scopes it inherits before adopting its cold head.
Terminal disposal removes the database's entries after checking that no other pool still owns it.
An enrolled database stays in its cell when moved.
The cell lineage register admits swaps by compare-and-set over the observed edition and keeps superseded ledger identities sealed.
`Data.SwapFenceLineage` binds ordinary requests to the authenticated actor's named lineage and the proposed ledger's write authority.
The operator mTLS listener admits a forced sibling switch for an explicit fence actor digest and lineage name, and the switch touches only that lineage.
The reply carries the lineage namespace that fence ids and `Data.ReadFences` use, and `fence_actor`, the 32-byte digest that owns the lineage.
`rtdb_principal::fence_actor_digest` is the one fence actor derivation; `Principal::fence_actor` passes its own `stable_actor`, and a lint forbids the fence digest purpose anywhere else.
Clients learn the digest without re-deriving it: `Data.ListFenceEnrollments` and the swap reply carry it, and `Data.ReadFenceActor` (an empty request) returns the caller's own digest from `BoundHeads::fence_actor`, or `rtdb.auth/no-stable-actor`.
That code is its own kind, `ForbiddenKind::NoStableActor` (`ERROR_KIND_FORBIDDEN_NO_STABLE_ACTOR`, Data `Refusal.no_stable_actor`), so it crosses every process boundary and decodes to the same native code; a fence-writing Submit from a principal without a stable actor is refused with it before ordering.
A read call of the operator service holds `OperatorReads` and never the control plane, so it can give no order.
On the operator mTLS listener, `Operator.ResolveFenceActor` takes one `CapabilityKey` and returns its digest in the control plane's own cell through `rtdb_principal::named_stable_actor` (exactly as a principal proving that key would derive it) and the same `fence_actor_digest`.
The Cell service and the operator service name an identity by its capability key alone. `CapabilityAudience.keys` lists each admitted key once, with the Erase and Export that the birth adds to it.
An account that a host proves at its own login (the configured user list or OIDC) is a member only of a standalone host's databases: the creator, `tenantGrants` of a genesis database, and `tenant_grants` of `admin create` may still name one, and `rtdb_domain::tenant::TenantSelector` keeps those kinds for them.
These reads grant nothing; only the forced swap and `Operator.RebuildFenceRegisters` accept a named digest, on the operator listener.
The installation record outside the lineage key distinguishes a new namespace from one whose lineage register has disappeared.
The reply gives the winning store edition and sealed sets to stamp before a sweep continues.
The writer records a ledger stamp in its own history and marks its head annex so cell recovery can find ledger databases.
### Declared register loss: rebuild, frozen census and disposal receipts

The operator declares register loss with `Operator.RebuildFenceRegisters` on the same-Cell HTTP/2 operator listener, beside `Operator.ResolveFenceActor` and the forced swap, naming the fence actor digest, the lineage name and a stable rebuild UUID.
The framed peer protocol carries no operator requests.
The operator listener supplies the certified `OperatorActor` to every RPC over the admitted connection.
`ControlPlane::{rebuild_fence_lineage, read_fence_rebuild, dispose_fence_rebuild_member}` authorize that actor with `rtdb_trust::operator::authorize` for `OperatorTarget::FenceLineage` of the bound lineage, under the Cell's terminal principal revocations, and advance the same permit before releasing an answer.

`rtdb_cell_records::fences::census::FenceCensus` is a passive directory in the cell-admin `fence-rebuild` register family, keyed by rebuild UUID.
Its head binds the UUID to one `FenceRebuildIdentity { rebuild, actor, lineage }` before any rebuild effect; a UUID bound to another lineage is refused `rtdb/fence-rebuild-conflict` (`Conflict(FenceRebuildConflict)`).
Before that, `FenceRebuilder::rebuild_declared_loss` asks the ledgers once. A lineage that neither the Cell nor a ledger knows is refused `rtdb/fence-rebuild-unknown`, and one whose highest issuer has no stamp in any ledger `rtdb/fence-registers-unavailable`, because the mark of such a rebuild would never go away.
After the binding it writes the drain admission, drains live writers, seals positively absent ones, and recovers the stamp.
Control enumerates physical heads and relays drains to the writer key named by each routed hot home.
Only a same-pool member with a fresh positive Absent observation can seal that writer's epoch.
The pool reads marked ledger folds at or beyond the drained physical positions and pages each complete stamp at one edition.

Under the drain admission the rebuild takes the census at one cut: the union of every disposal-index entry of the lineage (`FenceEnrollments::indexed_enrollments`, which a namespace rebuild never clears) and the directory of every observed born, unended head, routed or not.
Completeness rests on one ordering over the linearizable register store.
`FenceEnrollments::create` writes the disposal entry and namespace entry and then reads the lineage's rebuild admission, refusing an ordinary enrollment while it drains; Home's first fence write and every fork or loss birth inheriting the lineage enroll through it before taking effect.
The rebuild writes the drain admission before its census reads the index, so either the enrollment observes the drain and never takes effect, or the census observes its disposal entry.
No member can join after the freeze and be missed.
An observed head whose directory cannot be read refuses `rtdb/fence-census-unsettled` (`Busy(FenceCensusUnsettled)`), leaving the lineage frozen for a retry, where recovery used to omit it.
Each member records its standing at the cut: `Routed` or `Unrouted` with pool and writer epoch, `Unborn` (enrolled, no born head), `Ended` with pool, or `Damaged` with the pool that its head names.

A damaged head contradicts itself (`rtdb/head-damaged`), and no act ends it, so a rebuild that waited for it would never close.
The rebuild sets such a database aside by name (`fences/set_aside.rs`): it is not drained, sealed or read, the census lists it as `Damaged` even where no enrollment names it, an incident tells the operator, and `DisposeFenceRebuildMember` refuses it with `rtdb/head-damaged` and records nothing.
A head that gave no answer, or that does not decode at all, is not set aside. It keeps the rebuild open.
One lineage does wait for a damaged head: the one that may have a ledger there.
A home marks the lineage in its annex before its first append as a ledger, and enrolls before that. So the database is no ledger only if its annex can be read and has no mark, and no enrollment names it as one.
Otherwise the lineage that is published could be behind the one that this ledger recorded, and the rebuild is refused `rtdb/head-damaged` with the database, before it marks anything if the head was damaged by then. Other lineages go on.
If the ledger's head is damaged after the rebuild began, the lineage stays in draining and refuses every enrollment. If the annex of a damaged head cannot be read, every lineage waits. No act of an operator ends either state today.
The census freezes before the namespace directory is restored from it and before the lineage is published; a frozen census never takes again, and each take writes its members under its own take number so a losing or interrupted take cannot overwrite the take that froze.

`Operator.ReadFenceRebuild` pages a census and its receipts by rebuild UUID in ascending database order, and an unknown UUID is refused `rtdb/fence-rebuild-unknown` (`NotFound(FenceRebuildUnknown)`).
`Operator.DisposeFenceRebuildMember` disposes one frozen member: its first call binds the caller label (`Disposing`), suspends a born member at the epoch its head has then and records it `Frozen` with that epoch.
The owner of the legal holds reads them after that, because the live writer could commit one before.
The second call carries the decision and the frozen epoch, and every retry replays the scoped lifecycle Drop under the receipt key fixed by the rebuild, the database and the issuance of that order.
A frozen member waits for its decision alone and `ReadFenceRebuild` shows it; the other members go on.
If somebody resumes the member, the Drop is refused `WriterEpochStale`, and both calls are made again.
The first call starts a deletion, so it is never made for a database that shall go on serving: it stops the writer, and the disposal has no call that wakes it.
A member that keeps a hold stays suspended, and is dropped once the hold has ended and the second call is made.
An operator sees the wait in `ReadFenceRebuild`: `frozen` names the epoch and since when the member waits for a decision about its holds.
A routed, unrouted or since-born member is dropped at its frozen writer epoch in the pool that routes it; an ended member records `AlreadyEnded`, also after a Drop refused as gone, but only when its head is ended; a reservation retired before birth records `RetiredUnborn`; an unborn member whose birth has not settled is refused unsettled.
The receipt of an ended member also says how it had ended (`MemberEnd`), read from the head by the same decision as every other answer about an end. That also holds for a member that had ended at the cut.
The kind is absent where the head does not say, and in a receipt from before it was kept. Nobody may read an absent kind as a drop.
A Control process from before this field cannot read a member record that carries it. It refuses the page of the census with that member, and a repeat of its disposal, until it is upgraded. It changes nothing meanwhile. So upgrade every Control process before you dispose of ended members.
The first receipt (`Disposed`) is retained with the census for the life of the Cell, and terminal disposal of the database removes only its directory entries.
A retry with another caller label is refused rebuild-conflict, and a database outside the census is refused rebuild-unknown.
The census includes every enrolled database of the lineage, including a client's serving original; a client that keeps its original excludes it itself.

### Open operator decision: a declared loss that no stamp can repair

Status: a design, not built. The owner decides.

A rebuild recovers the lineage from the ledgers' own histories.
`recover_lineage` (`rtdb-cell/src/fence_rebuild.rs`) needs the complete stamp of the greatest edition that any drained ledger shows.
Where no ledger recorded the lineage, the rebuild ends with the lineage that stands.
Where none stands either, and where the greatest edition has no complete stamp, the rebuild is refused before it marks anything.

One case is left: the ledgers could answer that first question, and a greater edition without its stamp is recorded before the drain.
A swap answers its winner so that the winner stamps before it acts, so this takes a ledger that stamped the edition and is lost in between, or a client that acts before it stamps.
By then `begin_rebuild` has written the drain admission, and nothing closes it.
While it stands, the cell refuses every read of the lineage, every swap, every new enrollment, every first installation, and a rebuild under another UUID.
The same UUID repeats the same scan and the same refusal.
Databases outside this identity are not affected.

What the cell knows at that point:

- Every live writer drained, and every absent writer was sealed. Unknown presence refuses earlier, so this scan is complete over the observed heads.
- Every enrolled database, from the disposal index and the scanned directories.
- The greatest edition and the sealed sets that the scanned ledgers show, possibly none. They are a lower bound.
- A swap answers its winner so that the winner stamps before it acts. Without any stamp, no surviving ledger acted under the lost lineage. A ledger that is gone may have.

Before anybody states anything, the cell reads the lineage register again:

- A lineage stands at the greatest edition that the scan shows, or at a later one. Then nothing is lost: the register is itself the missing stamp, and the rebuild ends with it. No operator is needed.
- A lineage stands at an earlier edition, or none stands. Only a statement of the operator ends the rebuild. The cell never takes the last complete stamp instead: it would forget what the later editions sealed.

What the operator must state, on the operator listener, with the UUID of the open rebuild:

1. The lineage that serves from now on: the ledger's database id with its restore marker and epoch.
2. Every ledger that must stay sealed, and the marker and epoch below which the serving ledger is sealed.
3. That each ledger that is gone will not come back. The cell cannot check this.

What the cell checks before it accepts the statement:

- The rebuild with this UUID is still draining, and a scan in the same call finds no complete stamp. A stamp always wins over a statement.
- The serving ledger exists, and the statement does not seal it.
- The statement contains every sealed set that the scan shows, and its edition passes every edition that the scan shows.
- Every other scanned ledger with a record of this identity is in the sealed set, or the refusal names it.
- The statement is published by the exchange that ends every rebuild, under the drain mark that this call read. A later edition that stands then still stays.

What the cell proposes to the operator: the serving ledger of the greatest edition, sealed below its last stamped place, or below its first place where no stamp names that ledger.
A place that is too low only refuses a later clean-up. One that is too high would seal keys that are in use.

What may be lost:

- A seal that only the lost register and a lost ledger knew. If the operator leaves that ledger out and it returns, it can win a later swap and act beside the serving ledger.
- The order of editions. A lost ledger can hold a stamp of an edition that the cell never saw. The published lineage takes the next store epoch after the greatest known one, and that can equal a lost one after an earlier rebuild. The drain record therefore has to keep the lineage of the rebuild that it replaces, which `start_rebuild` overwrites today.
- No row and no acknowledged write is lost. The decision is only about who may write fences next.

How the drain closes: the stated lineage goes through the ordinary publication (`FenceRebuildDrain::publish`) under the same UUID.
The census freezes first, and a crash resumes with the same statement.
The census head records the statement and the operator, because it is a claim and not evidence.
A second, different statement under the same UUID is refused.

Two alternatives were set aside:

- Withdraw the drain and make the identity new again. Any ledger could then install itself, including a sealed one, and nobody would have stated that this is safe.
- Take the lineage from the enrollment directory. The directory says which ledgers ever enrolled, and not which one won.

Recommendation: build the statement. Until then this case needs an engineer, and the identity's fences stay refused.

## Database runtime services

The ordinary hosted build keeps the common peer services and due operations, including the fork-family hold-fence firing.

The writer peer serves `/rtdb.peer.v1.PeerPort/Mark` on the `rtdb-shard/1` ALPN.
The Cell listener authenticates the peer and verifies its cell and pool before admitting Mark against the named Home database.
The service is available without a follower attachment.
Its request reserves a Beacon through the seated writer only when an idle page needs a witnessed time bound.
Opening a retired owner or issuing a retired request returns a typed refusal.

### Receipt claim retirement

The private principal receipt register records the original log position, namespace, anchor and immutable horizon in format 3.
A routed data node reports the original birth's quorum position and witnessed lower time through the private retirement request.
Control checks the peer, actor and exact row before deleting under its observed tag.
The ensuing read selects any concurrent winner.
An omitted horizon never retires.

## Disaggregated analytical readers and cold-tier configuration

Host engine configuration (`rtdb-host::config`) accepts optional `domainStorage.coldTier` settings (`enabled`, `warmWindowDays`, `indexedRowGroupRows`, `archiveRowGroupRows`, `maxPatchRatioBps`) and validates them at startup, refusing zero Row Group counts or patch ratios above 10,000 bps with `rtdb.host/invalid-node-config`.
`rtdb-host::maintenance` constructs `rtdb_maintenance::ColdTierPolicy` and `rtdb_maintenance::MergeConfig` from that configuration for `DomainJobs` on nodes and workers.
Host engine configuration also accepts optional `analytical` Flight SQL reader settings (`mode: read_write | stateless_reader`, `analyticalMemoryBytes`, `parallelSlices`, `analyticalEndpoints`), refusing zero analytical memory budgets, zero slice counts, invalid endpoint URIs, `stateless_reader` mode when Flight SQL is disabled, and a setting that the mode does not read: `analyticalMemoryBytes` in `read_write` mode, and `parallelSlices` or `analyticalEndpoints` in `stateless_reader` mode.
When `analytical.mode` is `stateless_reader`, `rtdb-host` opens `rtdb_session::Node` in `ServingRole::StatelessAnalytical`, configures `FlightTransport` in `AnalyticalMode::StatelessReader` over an isolated analytical `MemoryBudget` and `rtdb-read-tiers` `DiskCache`, opens storage read-only through `CutViews` without writer tenures, Logkeeper write seats, or compaction and reclaim loops, refuses writable database attachment and writes, and advertises `MemberRole::AnalyticalReader` through `MembershipAgent` with `StatelessDrain`.
When `analytical.mode` is `read_write`, `rtdb-host` instantiates the `rtdb_cell::analytical_pool::AnalyticalReaderDirectory` Monitor Object, keeps it synchronized from the live `MemberRole::AnalyticalReader` advertisements of `PoolView` membership updates, and wires eligible live reader endpoints together with statically configured `analyticalEndpoints` and `parallelSlices` into `FlightTransport` so `GetFlightInfo` emits parallel `PartitionSlice` `FlightEndpoint` tickets across the live stateless reader pool.

### Stateless analytical readers

A stateless analytical reader is a pool member, not a read follower (`spec/control-plane.allium` `AnalyticalReaderRole`).
It is assembled from a node section, and `rtdb-host::assemble::certified_as` requires a `PoolRole::AnalyticalReader` certificate for it, and starts nothing else under one.
The issuance function names that role from the task role `rtdb.<cell>.<pool>.analytical`, and the certificate carries `urn:rtdb:role:analytical-reader`.
Like a follower's certificate, it sends no cell act (`peer::admits`) and passes no member-only peer check.
The reader advertises `MemberRole::AnalyticalReader`.
Before the split, a reader advertised `Follower` under its `Member` certificate.
Nodes then ranked it among relay followers (`PoolView::followers`, `Membership::resolve_followers`, `Mover::has_read_followers`), and every relay to it failed `FollowerPeer::authenticates`.
The directory also published real followers as Flight endpoints.
Now `PoolView` keeps readers only in `analytical_readers`.
The schemas that a reader advertises are read by `PoolView::schema_eligible` alone, which only tests call (see the [schema admission proposal](schema-admission-proposal.md)).
They have no ring position, relay rank, cache zone or follower count.
`AnalyticalReaderDirectory::sync_from_pool_view` projects only `AnalyticalReader` records.
The reader's peer end is `rtdb_cell::peer::node::AnalyticalReaderHandler`, which admits no adapter relay and refuses every peer request.
It publishes metrics under the `analytical_reader` role, and its drain only advertises its record draining.

A reader serves each Flight SQL ticket at the exact cut the ticket pins (`spec/control-plane.allium` `HostedAnalyticalExactCut`).
`PoolStatelessAnalyticalPort::open_read` admits the database under the current binding, principal and capability.
`CutViews::open_at_basis` then opens a cut view (`spec/read.allium` `CutView`) for that one read: a read-only seat replayed once to the log head its head-register observation names, with no task following the log.
A pinned cut above that head refuses `rtdb/basis-ahead` at once; nothing waits for a replica to catch up.
The opener masks the head with the live erasure admission, admits the exact cut over the reader's isolated `rtdb-read-tiers` files, and drops the view when the read ends.
A typed data read that reaches the reader's client listener is admitted through `PoolReads::admit` and served from `CutViews::open_cut_view` with `HeadSelector::Latest`, a cut view opened for that read alone, never a follower replica.
The reader's `PoolReads` follows no database, so no `Followers` residency is held for it.
`rtdb_cell::cut_views::CutViews` counts every open view against one semaphore of `agent.admission.max_open` permits, shared across its clones.
Each open takes a permit with `try_acquire_owned`, and refuses `rtdb.analytical/views-full` (Busy) when none is free, rather than queueing.
A Flight statement holds its permit until its last batch: `OpenedStatelessRead.view` rides in the DoGet stream's `Redemption` and drops with it.
A typed read carries it in `ReaderTarget::Replica.hold` until its reply stream is delivered.
Cold runs need nothing reader-specific.
The cut's head carries each table's cold archive index, which `attach_cold_archives` installs on the snapshot's `TrieCatalog`, and the reader resolves the offloaded manifests through the same admission, cache and analytical memory budget as hot and warm runs.
The cell-wide `domainStorage.coldTier` decides only what nodes and workers graduate and offload.
A reader runs no cold-tier job and carries no cold-tier setting of its own.

## Quarantine recovery

The standing digest selects one immutable incident, including its genesis, held seal and conflicting send.
The operator submits the recorded held seal, and keeper chain reads corroborate it.
The verification revision pins the Hot roll, whose own fence selects a matching quorum before any repair.
A lost reply leaves quarantine in force until a fresh observation authenticates the direct successor.
Clearance spends only the checked successor revision with unchanged standing.
A second replacement, even with identical standing, invalidates that decision.
Drop has its own selected envelope over a parked predecessor.
An incident can record no held seal, because no keeper returned one.
Such an incident cannot be cleared, and it can be dropped.
`disputed_tails` fences the segment. The Drop then asks Logkeeper to end it empty or at a batch that a fenced quorum holds as its last.
Logkeeper counts those keepers itself, so a wrong guess is refused before the head changes.
No record is opened and no root is built from the disputed history.
If no batch has that quorum the Drop is refused and can be retried.
A rootless Hot end authorizes disposal only through a `HeldDrop` or `HotDrop` envelope that matches it.
Incident records remain until storage disposal and are enumerated once under the database prefix before deletion.

## Drop at the last head versions

Every head CAS leaves a Hot head two versions, one to park and one to end.
At that reserve no roll, wake or takeover fits.
If the segment has expired, or the writer is gone, no Park can run and none ever will.
No larger reserve helps, because the segment installed by the last admitted roll can expire too.
Drop therefore ends that head directly.
`NodeHeads` tries the Park first, so a head that can park still ends with its root.
`PoolHeads::drop_selected` then fences the segment, reads the batch that ends at the recovered cut and selects a `HotDrop` envelope in the same End CAS.
For an undisputed database, only a head version that admits no Hot install allows this.
A writer that this node still holds keeps the head for another Park, unless its Park was refused `rtdb/log-exhausted` because the roll it needs does not fit.
A writer on another node keeps the head too, even an idle one that the keepers no longer hear.
The Drop refuses `rtdb/database-not-held`, and `PoolActs::dispatch` forwards it to that writer's node, which parks and ends with a root.
Only an exact read of that writer's own advertisement that proves it gone lets this node end the head.
A read that cannot decide refuses in the same way.
A Park cuts its root before it seals the head, and at that reserve no later writer could cut it again.
`Seats::park_for` therefore repeats a seal that failed for a moment, with the same root, a few times before it releases the writer.
It stops at once when the head left the writer's tenure or the refusal is final.
A Park that still fails, or that fails between its fence and its root, releases its writer and leaves no writer that could be seated again, so the same Drop then ends the head directly.
A segment without a fence quorum still needs a declared loss.
Disposal certifies only the last segment from the selected batch.
Earlier generations that no root or archive covers keep the disposal open and paged, until they can be [given up](erasure.md#a-dropped-database-with-an-unread-range).

An [erase ledger that lost an entry](erasure.md#an-erase-ledger-that-lost-an-entry) leaves a Hot head without a Park in the same way, because no writer opens.
`LedgerReads::lost_entry` compares the count in the masking mark with the listed entries, so it opens no entry and replays no log.
`PoolHeads::drop_selected` runs it on the head that the End compares, and any error of that read refuses the Drop.
Such a head cannot be suspended, so its order names the head's own epoch, with no fence in the statement.
The Drop takes that order only if nothing was committed under the epoch.
Otherwise `Seats::seal_unopened` installs an empty segment and drops its writer, and the Drop is refused with the new epoch (`writer-epoch-stale`).
Read the holds again and order the drop with that epoch.
A suspension that already stands keeps its own rules: the order names the suspended epoch and its fence.

A committed restore that is not finished hides the parked head, and a lost entry keeps every writer from finishing it.
`PoolHeads::under_lost_restore` reads the parked base under the restore (`DatabaseLog::hidden_base`) and runs the same ledger check on it.
`PoolHeads::drop_under_restore` judges the order over that base and seals the End through the log that `hidden_base` gave, which replaces only the object that was read.
If the restore moved in the meantime, the Drop is refused and changes nothing.
The envelope says `over_restore`, because the restore may have stored its pack or its root one position past the end, and the disposal accepts evidence there.
