# Adversarial review of embedded RTDB on WriterCore

**Verdict — UNSOUND as a cutover plan.**

One passive owner pipeline over volatile media is a viable direction.
The proposed order cannot land with the existing crate boundaries and phase dependencies, and the proposed acceptance criteria allow observable regressions in erasure, lifecycle, and write admission.

Reviewed [the design](NOTE.md) (blob `b90d1b544c996d2a5dbcdfa09bd5230cf1e1fc3c`) against RTDB `5d972ed932c853b9aa477b34cccffbc404297d95`, Bijection `73cd2a52ee59ac35fef67a7a422260476f3c91bc`, and the adopted `design-n1/NOTE-final.md`.
RTDB paths below are relative to its repository root.
Counterexamples are source traces.

## 1. HIGH — Erase completion loses Bijection’s synchronous family settlement

NOTE.md:75,101,123 and 127 describe the issuer’s synchronous purge and a caller-pumped descendant purge, then leave synchronous completion open.
At the RTDB API, submit publishes and settles the issuer before returning, descendants are masked immediately, and each descendant’s explicit purge consumes the inherited debt and publishes an ordered resolution.
At the Store API, Bijection already pumps **every linked descendant** before returning a successful erase and records each descendant’s new control cut.
Its directory lock covers the whole group.
The hosted path determines physical settlement from regional custody evidence and may report `Pending` after the write lands.

Sources `rust/crates/embedded/src/memory.rs:603–624`, `rust/crates/embedded/src/memory/purge.rs:263–292,295–318,339–343`, Bijection `bijection/crates/store_embedded/src/lifecycle.rs:307–335`, `rust/crates/database/src/adapter.rs:214–261`.

**Counterexample.** Fork a child that retains the subject, erase the subject through the parent Store port, then immediately inspect the child’s control history and the erase status without pumping again.
A parent-only inline purge returns success with the child still owing physical purge and its linked-purge cut absent.
A failure after the parent append also leaves debt that an exact retry must drain before returning successful Store settlement.
Make issuer settlement, immediate family visibility, explicit member pumping at the RTDB API, and automatic family draining at the Store API separate completion obligations of the same operations.
Charge log frames, roots, keys and held-result objects to the same custody obligation, and keep the debt resumable across post-acknowledgement errors.

## 2. HIGH — The FINAL RULE must bind physical selection as well as capture

NOTE.md:74 and 116 cover locating held images and retaining their original attachments.
They leave the physical collector’s selector implicit.
The shared judge stores the hold unit plus exact, still-open generation attachments, while the encoded image preserves the entire source row, including its subject unit.
Every emitted held put checks its attachments, and the embedded mask and purge select on the stored row’s units.
The spec requires that subject erasure cannot mask, purge or refuse a held copy, that hold erasure and lift reach it by the hold unit, and that generation attachments select it only for exact generation purge.

Sources `rust/crates/typed/src/judge.rs:579–619,740–753,951–985,1005–1012`, `rust/crates/embedded/src/memory.rs:1086–1088,1671–1704,1924–1938`, `rust/crates/embedded/src/memory/purge.rs:369–408`, `spec/erasure.allium:292–309`.

**Counterexample.** Copy a row carrying subject S and generation G1 into hold H and fork it.
If RAM frame retirement inventories the source units found inside the image, erasing S destroys the held copy despite the judge’s correct H attachment.
If the collector indexes only H for held rows, purging G1 leaves the existing copy decryptable.
A sibling copy attached to G2 must survive the G1 purge.
Specify the selector for each medium and keep the original image as data for its authorized reader.
Exercise direct, conditional and captured held writes alongside subject, hold/lift and exact-generation erasure across retained reads, forks, replay and physical retirement.

## 3. HIGH — The retained-family capture depends on steps scheduled after it

NOTE.md:74 requires an admitted family inventory and exact retained predecessor for each member.
NOTE.md:85 schedules that capture and physical settlement before wiring retained-cut, pin/floor and fork/restore/seal/drop custody.
The current implementation holds the family lock across decision and publication, walks live membership and admitted retained histories, and deduplicates inherited source versions.
Fork joins under the same lock, restore removes undone sources, and reclamation drops old sources.
The hosted predecessor’s `family_hold_versions` returns an empty vector.

Sources `rust/crates/embedded/src/memory.rs:274–305,309–338,549–562,603–624`, `rust/crates/embedded/src/memory/purge.rs:151–187`, `rust/crates/embedded/src/memory/retention.rs:307–325`, `rust/crates/tx/src/transact/adapter_resolve.rs:630`, `spec/erasure.allium:292–296`.

**Counterexample.** Create a filtered child at an admitted cut, write a second subject version in that child, and drop the issuer’s source table while its previous generation remains retained.
Head-only capture loses the dropped generation and the child-only version.
Even a complete inventory can omit the child-only version if the child publishes it between the last check and the durable erase claim.
Land exact retained reads, membership and a family fence covering every dependent mutation through the claim before switching hold capture or settlement.
A failed capture must be distinguishable from a successful empty capture before any source is masked.

## 4. HIGH — The shared read entry point currently needs a writer task

NOTE.md:33,46 and 99 promise caller-driven progress and allow the Bijection shell to poll once.
The current database serving entry invokes live read admission for both head and exact reads, and admission requests masks through the writer handle’s control path.
The handle sends over a mailbox and awaits a one-shot reply.
This remains true on RAM and with every requested page already resident.
Bijection’s read uses one poll while holding its lifecycle admission lock and turns `Pending` into an error.

Sources `rust/crates/database/src/serving.rs:680–702`, `rust/crates/database/src/read.rs:133–146`, `rust/crates/writer/src/pipeline/writer/ports.rs:862–865`, `rust/crates/writer/src/pipeline/writer.rs:1219–1223`, Bijection `bijection/crates/store_embedded/src/read.rs:248–266`.

**Counterexample.** Open a ready database with no Tokio runtime and read a fully resident retained row.
Calling the hosted method reaches the mailbox even though no medium needs to wait.
With no separate consumer, the first poll cannot supply the mask.
Require the passive capture and admission seam in step 1, including scope, floor, current family mask, and delivery inheritance.
Drive the common read from the capture through that seam, and qualify first-poll readiness through the real Store calls, including census, held-answer and indexed registration.

## 5. HIGH — Exact lifecycle operations need an explicit coordinate and time contract

NOTE.md:54–55,76 and 125 leave the cut projection open and suggest the current lifecycle bodies can follow RAM root establishment.
Embedded starts at cut 0 with no recorded time, forks even a filtered child at the exact requested position, and restores an admitted cap with an explicit timestamp by publishing a new marker, including at the current head.
The canonical created genesis is at LSN/version 1 and the hosted fork encoding only allows a birth-position offset for unfiltered births.
Hosted online restore identifies a cap by time and can return `Undo::Nothing` after publishing a root, without a restore marker.
Embedded submit also refuses requested time equal to its predecessor, whereas observed-time assignment can advance to predecessor plus one.
Store takes its head directly from the engine’s position and records its restore envelope alongside the native cut.

Sources `rust/crates/embedded/src/memory.rs:203–243,257–305,309–338,557–561,627–631`, `rust/crates/tx/src/log_entry.rs:96–127`, `rust/crates/tx/src/time.rs:38–52`, `rust/crates/writer/src/pipeline/restore.rs:100–142,198–210`, Bijection `bijection/crates/store_embedded/src/lib.rs:232–260` and `bijection/crates/store_embedded/src/lifecycle.rs:790–821`.

**Counterexample.** Fork a filtered child at dirty parent cut 17, then restore the child to its current cut with a later explicit time.
The old birth and floor are at 17 and the restore publishes marker 18, while the proposed direct version mapping and time-based restore can report a different birth and skip the marker.
On the original parent, submitting an otherwise valid second batch at the same requested time can change from a typed refusal to an append.
Decide the coordinate contract before implementing reads and receipts, and supply exact-position restore with the embedded marker behavior and distinct requested versus observed time.
The acceptance trace must include zero-head reads, filtered and unfiltered dirty births, cursor event ordinals, retained and undone intervals, and explicit key and incarnation binding for live witnesses.
Existing witnesses and held replies use the supplied key and generation zero, and hosted reads open them through the keyring.
Resolve redemption and versioning across the cutover explicitly.

Sources `rust/crates/embedded/src/memory.rs:408–427,709–756,806–820`, `rust/crates/database/src/read_tokens.rs:70–101`.

## 6. HIGH — The crate graph and N = 1 sequence currently bar the assembly

NOTE.md:14–16,35–39 and 83 assume embedded can instantiate the common serving and writer pipeline and adopt solitary Home later.
The current policy admits only Foundation dependencies from embedded, even though it shares Database serving’s band.
The checker enforces the restriction explicitly and also rejects upward dev edges by default.
The existing opener defaults to `NoPlane`, which refuses starting a runtime.
Today the writer’s local reservation authority holds its own `Book`, and `ShardPlane::turns` selects that book when no runtime exists.
The adopted design schedules real solitary Home at B6, inline lock-free ownership at B1b, then C9’s one Home book and D’s removal of production `NoPlane`.

Sources `dev/architecture/README.md:172–199,260–272`, `tools/crate-graph/ideal.py:25–39,126–146`, `rust/crates/embedded/Cargo.toml:9–21`, `rust/crates/writer/src/opener.rs:329–339`, `rust/crates/writer/src/multi/plane.rs:391–394`, `rust/crates/writer/src/pipeline.rs:321–326`, `rust/crates/writer/src/pipeline/turns.rs:107–131,285–298`, `rust/crates/shard/src/plane.rs:293–298`, adopted N = 1 note:147–149,169–183,195–196,215–223.

**Counterexample.** Add `embedded -> database` and `embedded -> writer` for step 1.
The graph rejects both.
A writer-local embedded fixture also introduces an upward dev edge.
If the assembly temporarily reserves through the old writer-local authority while deciding with the new Home book, a live ticket can become unknown at check or finish, or be lost at restore.
Land an explicit graph decision for the final downward and same-band edges, keep the composition tests at an allowed caller, and name B6/B1b as prerequisites for the production constructor.
Use the C9 authority for reserve, check, finish and restore fencing together.
Keep the hosted `Registration::Never` byte and operation-count oracle through the shared extractions.

## 7. HIGH — The receipt lifetime changes exactly-once retries

NOTE.md:54,58 and 71 require the same receipt and matching refusal classifications, but the inversion replaces an instance-lifetime receipt map with the hosted receipt path.
Embedded looks up the original fingerprint and receipt directly, and reclaim drops snapshots and held answers without evicting receipts.
The hosted predecessor can classify a present receipt as expired when the folded witnessed lower bound reaches its configured retention, bounded by the history window.
The shared judge turns that state into `KeyExpired` before assigning time.

Sources `rust/crates/embedded/src/memory/predecessor.rs:126–132`, `rust/crates/embedded/src/memory.rs:502–510,567–569,619–624`, `rust/crates/embedded/src/memory/retention.rs:307–325`, `rust/crates/tx/src/transact/adapter_resolve.rs:70–83,249–263`, `rust/crates/typed/src/judge.rs:1248–1279`, Bijection `bijection/crates/store_embedded/src/append.rs:421–437,509–549`.

**Counterexample.** Commit an increment under key K, advance witnessed time past the hosted receipt lifetime, reclaim the original cut and retry the identical write in the same live instance.
The old engine replays the original increment receipt.
Hosted expiration changes that answer to `KeyExpired`, and dropping the remaining key identity would allow the increment twice.
Define the retry lifetime and its space budget at the shared receipt boundary before deletion.
If the public lifetime changes, require explicit approval and a typed contract for replay, mismatch, exhaustion and post-reclaim retries.

## 8. HIGH — One canonical frame imposes a new wide-batch limit

NOTE.md:31 and 96 retain canonical append bounds and the Store port but leave the wide in-process write contract unresolved.
Bijection’s embedded lowering deliberately applies its mutation and guard cap only to batches carrying erasure.
The embedded engine judges and publishes one in-memory decision, and the hosted planner emits one frame per append decision.
SegmentLog can split groups between frames and refuses a single record larger than 4 MiB after packing.

Sources Bijection `bijection/crates/store_embedded/src/append.rs:439–448,511–517`, `rust/crates/embedded/src/memory.rs:557–582,619–624`, `rust/crates/writer/src/pipeline/writer.rs:3723–3745`, `rust/crates/writer/src/pipeline/writer/append.rs:93–117`, `rust/crates/log/src/segment_log.rs:132–135,849–869,1001–1013`.

**Counterexample.** Submit one ordinary write batch with individually admissible rows whose incompressible aggregate record exceeds 4 MiB, under a single retry key.
The current embedded engine can commit one cut.
The proposed log rejects the frame, while splitting it into independent commits exposes a partial decision to readers and changes retry and receipt identity.
Choose a bounded, atomic shared representation with a single ordered terminal decision or obtain approval for a smaller embedded write envelope.
Exercise the actual Store entry at the boundary, including refusal and retry.

## 9. MEDIUM — The current effects port leaves public commitments nondeterministic

NOTE.md:49–50 proposes seeded semantic comparison and excludes ciphertext and nonce bytes.
The public plaintext-frame commitment also depends on a salt that `RecordPayload::new` takes directly from system randomness, including the payload used for a staged fork filter.
The derived restore commitment depends on that salt too.
Wiring writer wall and witness effects alone leaves those sources outside the replay fixture.

Sources `rust/crates/unit-store/src/record_payload.rs:14–31,38–72,403–405`, `rust/crates/writer/src/record_protection.rs:113–155`, `rust/crates/history/src/frame_header.rs:640–645`.

**Counterexample.** Repeat the same scripted write and filtered birth twice, with the same keys and supplied seed.
Reusing the current record protection unchanged produces different frame commitments and filter digests even when comparing decoded proof fields with encryption nonces removed.
Inject record and filter salts through the same shared effects boundary, and assert equality of the promised public evidence and decisions under the same seed.
Keep real entropy and private salts for production.

## 10. MEDIUM — The expiry planner lacks the fixed-cut continuation contract

NOTE.md:73 and 101 provide explicit expiry pumping but do not give the new owner a retained nomination range and continuation.
Embedded `expired_keys` pages an exact retained cut at a fixed witnessed cutoff, with an exclusive `(expiry, table, key)` continuation.
Bijection keeps that captured cut while ordering each page.
The hosted sweep checks current owner time, reads current seat roots, and gets the basis from the current head for every invocation.
It has no input for the prior retained capture or continuation.

Sources `rust/crates/embedded/src/memory.rs:766–777`, `rust/crates/writer/src/pipeline/expiry/owner.rs:128–176`, Bijection `bijection/crates/store_embedded/src/append.rs:774–818`, adopted N = 1 note:185–196.

**Counterexample.** Read the first page of a retained expiry cut with two pages of due rows, then replace a row from the second page and add a new early-sorting expiry on the current head.
The retained planner must continue the original enumeration, leaving the ordered sweep to reject the stale nomination.
A fresh-root planner can select the new row and lose the old member of that exact page.
Expose fixed-cut nomination in the surviving owner planner before deleting the embedded index, and preserve the separate ordered recheck.

## 11. MEDIUM — The numerical cost rule can pass a moved-cost regression

NOTE.md:61–65 specifies a warm instruction ratio and separate open/fork/restore reporting.
The old constructor initializes the three logical tables, identity and in-memory custody in place.
The replacement’s opener opens lineage and database keys, and canonical birth seals a genesis.
Hosted append also pays for due proof-pack archival after installing the committed head.
There is no numeric open/lifecycle limit or specified cycle past the first due archive/trim boundary.
A bound expressed solely as retention plus configured budget gives no criterion for eventual steady-state growth while receipts and erasure status still outlive their cuts.

Sources `rust/crates/embedded/src/memory.rs:203–235,619–624`, `rust/crates/embedded/src/memory/retention.rs:307–325`, `rust/crates/writer/src/opener.rs:320–344`, `rust/crates/tx/src/log_entry.rs:96–127`, `rust/crates/writer/src/pipeline/writer.rs:3081–3094`, adopted N = 1 note:265–283.

**Counterexample.** Precompute and allocate at open, then finish a warm benchmark before the first full pack falls due.
The warm ratio and per-transaction allocation count can pass while a create-plus-one-write caller pays the moved work and retained media grows.
Freeze fixtures and numeric bounds for cold create plus first write, dirty fork/restore, and a sustained fixed-retention cycle through witness, flush, roll/pack, trim and collection.
Use the same completed operation counts and outcomes on both sides, charge each workload’s tail obligations, and specify a byte ceiling after reclaim with held data and receipts accounted for.
Keep the companion design’s hosted append, in-flight, open/wake/reseat and follower budgets independently.

## 12. MEDIUM — The R79 embedded read verdict needs an explicit disposition

NOTE.md:50 and 102–103 distinguish local custody from hosted attestations, but the new public read evidence contract is missing.
The current RTDB read returns `CutEvidence::Embedded` and its verifier returns `Verdict::Embedded` without changing the verifier state.
The enum documents the absence of a log frame.
The proposed instance has real RAM frames, and the hosted read can produce an exact-seal path when asked.

Sources `rust/crates/embedded/src/memory.rs:70–78,1707–1719`, `rust/crates/history/src/certificate.rs:310–351`, `rust/crates/database/src/serving.rs:717–728`.

**Counterexample.** Read the first committed embedded row and judge its evidence through the public R79 verifier.
Substituting the hosted single-log evidence changes the verdict and relies on an Exact seal that the existing embedded client never needed.
Keeping the current enum is viable if the local verdict is defined by the trust and custody boundary and accepted only at the local entry point.
Define the behavior before switching the public type and rebind the R79 regression at that entry point.

## Landing order required by the findings

Resolve the crate edges and define the observable Store and embedded contracts first.
Land the shared passive capture and owner operations, exact retained cuts and family claim fence, and an admitted inline Logkeeper provider while the legacy engine still serves.
Keep all RTDB consumers compiling as the legacy owner state is deleted.
In particular, move conformance and test consumers at or before the deletion in step 4, since the current conformance runner constructs and stores the concrete old engine and step 5 otherwise still depends on it.
Bijection’s git revision pin permits an RTDB release followed by a Bijection repin, with the repin tested against that actual release.
The production cutover requires the real solitary Home and a single reservation authority.
Token, floor, receipt, erasure and evidence law bindings belong with their replacement operations.

Sources `rust/crates/conformance/src/memory.rs:20–38,42–62,79–91`, `rust/crates/adapter-api/src/typed/purge.rs:198–209`, Bijection `Cargo.toml:90–100`, NOTE.md:83–90,105–119.
