# Second adversarial review of embedded RTDB on WriterCore

**Verdict: UNSOUND as a cutover plan.**

The single pipeline is viable in principle.
Revision 2 specifies passive reads, the outer-attachment selector and an atomic wide decision, but its activation order still assumes capabilities scheduled later.
The proposed cutover also leaves three correctness gaps in the small-frame retirement path, the Store's published cut and fork birth admission.

This review covers the requested `implementation/designs/embedded-one-pipeline/NOTE-rev2.md` at SHA-256 `292672821af9ae1dc50e94a525c8662c64b3b666339940381dabfe6fc3a785f0`.
The RTDB copy has the same line numbering and differs only in the relocated reservation citation on line 294.
RTDB source citations refer to `c1445738a8407f30acb9f8f0f56bc3d71d60518f`.
Bijection citations refer to `21bceb8d94e426dddd894b2351d7911bf7cc6048`.
N = 1 refers to the adopted `~/.claude/jobs/45919ade/tmp/design-n1/NOTE-final.md`.
“Fixed” below means that the revised design answers the original finding, subject to the design's stated owner decisions.
It is a judgment on the design, with runtime behavior and cost still unverified.

## Round 1 findings

| REVIEW-1 finding | Status | Evidence in NOTE-rev2 and the code |
| --- | --- | --- |
| 1 HIGH · synchronous family settlement | Fixed | Lines 115–143 restore the raw issuer barrier, linked-member pumps, Store's family-wide success barrier, sealed-member custody, and exact retry after parent or child acknowledgement. Those are the distinct completion points in `rust/crates/embedded/src/memory/purge.rs:263–318,339–343` and Bijection `bijection/crates/store_embedded/src/lifecycle.rs:287–339`. See new findings A and B for the dependencies of the promised barrier. |
| 2 HIGH · FINAL RULE physical selection | Partly fixed | Lines 97–113 select outer attachments on rows, feeds, answers, frames, parts and keys, matching `rust/crates/typed/src/judge.rs:600–620,959–978` and `spec/erasure.allium:292–311`. Lines 109 and 180 leave the retirement of an already accepted small mixed frame unresolved. See A. |
| 3 HIGH · retained-family prerequisites | Partly fixed | Lines 77–95 and 285 put retained reads, floor/pins, lifecycle and the family fence before capture, with failure distinct from empty. This covers the lock and retained member walk at `rust/crates/embedded/src/memory.rs:549–562` and `rust/crates/embedded/src/memory/purge.rs:151–187`. Phase 3's recovery and enablement still depend on Phase 4. See B. |
| 4 HIGH · first-poll reads | Fixed | Lines 46–63 and 284 put passive capture and delivery below the serving handle and make first-poll completion an end-to-end Store condition, including token and held-answer paths. This removes the dependency on the mask mailbox at `rust/crates/database/src/read.rs:133–174` and `rust/crates/writer/src/pipeline/writer/ports.rs:862–865` from the local path. |
| 5 HIGH · exact lifecycle coordinates and time | Partly fixed | Lines 67–73 and 210–229 specify signed birth, exact restore and undo, version versus LSN, R55 time versus explicit raw time, and token scope. They also distinguish Store's unchanged head restore from the raw marker. The signed floor implementation itself can advance the public head, unlike embedded reclaim at `rust/crates/embedded/src/memory/retention.rs:307–325`. Birth needs current admission metadata even when the data root is older. See C and D. |
| 6 HIGH · graph and N = 1 order | Partly fixed | Lines 24–44 and 283–284 name the `embedded -> database, shard, writer` amendment, legal fixtures, B6/B1b/C9, and the hosted oracle, matching the band constraints and N = 1 lines 169–196. The proposed edge list still has no owner for the inline reclaim adapter now assembled in Cell. See E. |
| 7 HIGH · retry lifetime | Fixed | Lines 149–171 and 223–231 commit to a generation ledger, pre-funded receipt-only replay and exact post-restore classification. That preserves the lifetime requirement of `rust/crates/embedded/src/memory.rs:502–515` and `rust/crates/embedded/src/memory/predecessor.rs:126–132`. The finite admission limit remains an explicit decision. See B for its placement in the sequence. |
| 8 HIGH · atomic wide batches | Fixed | Lines 173–197 choose staged, subject-protected parts and one terminal append, cut, receipt and ordinal stream. Parts stay invisible before acknowledgement and unaccounted loss is corruption. This answers the single-record limit at `rust/crates/log/src/segment_log.rs:849–869,1004–1017`. The supported maximum still needs owner approval. |
| 9 MEDIUM · salted commitments | Fixed | Lines 233–244 require seeded salts at record and staged-filter producers and equality of the promised public commitments across new-engine runs. These are the direct entropy paths at `rust/crates/unit-store/src/record_payload.rs:19–72,403–405`. Public fields that depend on ciphertext require an explicit oracle decision. |
| 10 MEDIUM · fixed-cut expiry continuation | Fixed | Line 205 pins version, witnessed cutoff and the exclusive `(expiry, table, key)` continuation, with a separate ordered version check. This preserves the local behavior at `rust/crates/embedded/src/memory.rs:766–777` and Bijection `bijection/crates/store_embedded/src/append.rs:774–825`. The shared C7 ownership rule is an additional obligation. See G. |
| 11 MEDIUM · moved and unbounded cost | Fixed | Lines 246–270 add separate numeric cold, dirty lifecycle and sustained costs, require a completed archive/trim cycle, and cap retained working custody and the generation ledger. This catches the work that follows head installation at `rust/crates/writer/src/pipeline/writer.rs:3081–3094`. Two new workloads still lack limits. See H. |
| 12 MEDIUM · local R79 verdict | Fixed | Lines 73 and 314 preserve the verified local verdict and unchanged verifier state through typed local provenance, with a remote downgrade mutant. This answers the distinction in `rust/crates/history/src/certificate.rs:310–357`. The structural log-absence rule remains subject to the required law table. |

The earlier conformance-order objection is fixed by lines 287–292, which require redirecting all concrete consumers before removing old calls.
The current conformance harness still constructs both the parent and child through the embedded type at `rust/crates/conformance/src/memory.rs:20–38,42–62,79–91`.
The new findings below identify remaining gaps after that change.

## New findings

### A. HIGH — Small frames can prevent synchronous selective retirement

NOTE-rev2 lines 109 and 119–125 require exact physical retirement by the success reply.
Line 180 keeps the existing small encoding, while lines 181–190 introduce retirement-aware parts only for a decision that would otherwise exceed the frame limit.
The current small-frame path packs and encrypts the entire record at one address, and `RecordKeys` assigns and punctures one key for that record.
The existing covered-drop path visits the rolled tail under a checkpoint, and its puncture is whole-frame.

**Counterexample.**
Commit a small transaction that writes a subject row, a direct held image of that row under H, and an unrelated row.
Keep its exact cut pinned while the segment is open, then erase the subject.
The source bytes remain recoverable in the old frame if its key stays open.
Puncturing the whole frame before an admitted replacement covers the cut also removes the only replay body for the H image and unrelated row.
The old engine discards selected payloads without sacrificing those retained views.
The same problem arises for exact G1 purge with a surviving G2 image in a small frame.

Specify the small-frame rule and its landing prerequisite.
For per-attachment protection, bind the protected units and lawful replay projection to the original evidence at creation.
For a roll/checkpoint replacement, specify how the caller forces coverage and key retirement before success, retains the original exact evidence and surviving effects, and resumes after interruption.
Include previously leased key/plaintext holders in the completion condition.
Keep the hosted `Registration::Never` plaintext and store-unit golden, or obtain the separate behavior approval and re-capture required by the adopted N = 1 note before changing those artifacts.

Evidence in `rust/crates/log/src/segment_log.rs:520–544,551–574,595–610,619–626`, `rust/crates/writer/src/record_protection.rs:113–125`, `rust/crates/unit-store/src/record_payload.rs:396–400,445–465`, `rust/crates/writer/src/pipeline/flush.rs:739–766`, `rust/crates/writer/src/pipeline/cut_evidence.rs:282–304`, `rust/crates/keys/src/keyrings.rs:108–167`, and `rust/crates/embedded/src/memory/purge.rs:339–343,369–408`.
N = 1 lines 127–132 and 245–258 define the byte rule and drift procedure.

### B. HIGH — Phase 3 enables settlement before Phase 4 supplies its acknowledgement contract

NOTE-rev2 line 285 enables synchronous issuer settlement, linked pumps and acknowledged-failure recovery, including Store auto-draining.
Lines 134–142 make the original Store envelope, receipt and unfinished member identities recoverable from the acknowledged fact.
Lines 155–169 make their credit a condition of admission, and line 286 puts the shared lifetime receipt policy, budget and wide terminal representation in Phase 4.
The old Store records its retry envelope after the native order call, while the shared writer can already have an acknowledged prefix and still fail before it installs the fold or finalizes its receipt.
The captured held puts are additions to the judged decision, so bounding the number of input erase mutations does not bound its encoded output to one small frame.

**Counterexample.**
At Phase 3, erase a subject with a large retained image set under key K.
Even a one-mutation erase can require held writes over the small-frame limit.
If only the smaller instances are enabled, lose the reply after a parent acknowledgement and a child resolution acknowledgement.
Phase 3 must recover K's exact Store envelope and original per-member boundaries and reuse its prefunded obligations, which Phase 4 owns.
Re-running the judge against the newly closed family fails to reconstruct the original decision.

Land the lifetime receipt/envelope/debt contract and its funding before enabling recoverable family settlement.
Make protected small-frame retirement and any wide representation needed for accepted hold expansion prerequisites of the same activation.
The lifecycle and capture-only pieces of Phase 3 can land independently while the legacy public engine serves.

Evidence in Bijection `bijection/crates/store_embedded/src/append.rs:439–448,485–495` and `bijection/crates/store_embedded/src/lifecycle.rs:287–339`, plus `rust/crates/writer/src/pipeline/writer.rs:3031–3082,3095–3123` and `rust/crates/typed/src/judge.rs:959–978`.

### C. HIGH — The shared signed floor raise changes the Store's current-head observation

NOTE-rev2 lines 69–70, 206 and 213–217 derive Store positions from published database versions and use common floor/restore/pin machinery.
Bijection calls `advance_floor` after an applied submit and derives its current head from the native engine.
Embedded reclaim changes only the floor and retained custody.
WriterCore's floor raise appends a `HistoryFloorRaised` control record at a reserved stream version before finishing collection.
The sealed-member control-cut exception on lines 126–127 does not settle what happens on this ordinary path.

**Counterexample.**
Use a short history window and commit a write at version V that pushes an earlier cut past the window.
The Store currently returns V and an immediate head read sees V after synchronous reclaim.
A literal use of the WriterCore operation can return V's receipt and leave V+1 as the native head before the call completes.
A subsequent exact read or fork using the newly observed head can now target a maintenance record, and a Store head-match operation can distinguish the extra transition.
Reinstalling or changing the first version does not settle this within-generation behavior.

Define which signed controls advance the public Store cut and how native cuts are used for readback, feed advancement, exact fork/restore, and expected-head checks.
If floor controls become publicly visible, record the owner decision explicitly and test it through the real Store using a write that actually advances the floor.
If they are hidden, specify the common authenticated projection and its exact-cut and restore behavior before deleting the old boundary.

Evidence in `rust/crates/embedded/src/memory/retention.rs:307–325`, `rust/crates/writer/src/pipeline/floor_raise.rs:14–19,39–64` and `rust/crates/writer/src/pipeline/writer.rs:3512–3517,3589–3604`.
Store evidence is in Bijection `bijection/crates/store_embedded/src/lib.rs:245–257,372–395`, `bijection/crates/store_embedded/src/append.rs:485–495` and `bijection/crates/store_embedded/src/lifecycle.rs:752–770`.

### D. HIGH — An exact fork needs the live generation floor in addition to the retained data cut

NOTE-rev2 line 69 authenticates the parent selection and allows materializing or pinning through the requested cut.
Line 70 explicitly preserves current generation floors for restore.
The existing embedded fork also copies the live parent's generation floor before sharing or filtering the old data.
The hosted fork may reuse any retained root covering the requested cut, without reaching the present head.
The shared child helper inherits the floor from the metadata it is given, and the root opener gets that metadata from the selected root.
An old root can therefore carry a valid data cut and a stale admission floor at the same time.

**Counterexample.**
Publish a root through V, append a standalone raise for protection P to generation 7, and fork at V before publishing a new root.
There is no exact-generation erase whose family mask could make this case fail closed.
If birth uses only the signed retained root, the child can admit a normal put at generation 6.
The old embedded test deliberately forks from before that raise and requires `GenerationBelowFloor`.

Join the current parent admission floor under the same family/owner fence used to admit birth, independently of the older data selected by a shared or filtered fork.
Commit and reopen that birth state, with a case where an older existing root still covers the cap and the newer floor exists only in the live suffix.
Keep this rule on the C10 birth path.

Evidence in `rust/crates/embedded/src/memory.rs:274–304,1877–1890,1908–1914`, `rust/crates/writer/src/pipeline/fork.rs:314–320,684–706`, `rust/crates/fold-persisted/src/catalog/roots.rs:184–215`, `rust/crates/fold-persisted/src/history/fork_child.rs:104–119,186–194` and `rust/crates/typed/src/judge.rs:1006–1011`.

### E. MEDIUM — The proposed graph leaves inline reclaim without a composition owner

NOTE-rev2 lines 29–36 name permitted new downward edges and say to keep existing operations in their owners.
The passive executor lives in `rtdb-erasure`, but today's concrete provider of the writer's `DomainReclaim` port is Cell's `DomainCollection`.
The provider also binds parked-floor, terminal-retention and successor lookups.
The proposed graph expressly keeps Embedded independent of Cell/Host, omits a direct Embedded-to-Erasure exception, and keeps Database serving focused on captured reads and tokens.

**Counterexample.**
Run the first local reclaim that must actually collect an old object, or the first Store erase that waits for physical retirement.
Constructing the existing `DomainCollection` at Embedded would require a prohibited upward edge.
Constructing the executor directly there also fails the proposed Embedded allowlist.
Making WriterCore assemble it would add a disallowed same-band edge; returning a default provider cannot certify disposal or inline erase completion.

Name a legal owner for composing `DomainReclaim` and its local floor/terminal/successor ports in Phase 1, before the Phase 2 fixture.
One choice is an explicit `embedded -> erasure` edge with construction from narrow passive services and the existing writer port.
Keep the collector in its existing crate and cross-owner authority in SHARD.

Evidence in `dev/architecture/README.md:189–200,260–272,274–289`, `tools/crate-graph/ideal.py:126–147`, `rust/crates/writer/src/reclaim.rs:53–83,86–123`, `rust/crates/writer/src/opener.rs:451–479` and `rust/crates/cell/src/erasure_bridge.rs:81–102,156–173,194–210`.

### F. MEDIUM — LatestRows coalescing has no owner in the deletion sequence

NOTE-rev2 lines 203 and 286–287 cover indexed changes and partial feeds.
The raw public `MemoryDatabase::latest_rows` operation also rejects valid-time tables and coalesces only inside the prefix already chosen by the ordinary change-page limits.
The hosted equivalent is an Adapter Server projection over its bounded page.
It is outside the proposed common Database serving entry and cannot be called from Embedded under the named graph.

**Counterexample.**
Write A and B at cut 2, replace A at 3, and delete A at 4.
With a two-group limit, the first LatestRows page must preserve B at 2 and the replacement at 3, and the next page must return the delete at 4.
Serving raw change images repeats the first A image.
Coalescing the entire requested interval before bounding the page lets the delete suppress an image outside its own covered prefix and changes the resume contract.

Reuse the shared `retain_latest_rows` operation after page bounding at the surviving typed feed boundary.
Keep the valid-time refusal, independent coalescing per interest, and partial-commit cursor.
Name that case before removing the old feed surface, or obtain approval to retire the direct capability.

Evidence in `rust/crates/embedded/src/memory.rs:658–684,3542–3569`, `rust/crates/typed/src/changes.rs:139–176` and `rust/crates/adapter-protocol/src/pages.rs:88–97,231–264`.

### G. MEDIUM — C7 must bind ownership at the captured cut

NOTE-rev2 line 205 ports the fixed-cut planner to every owner and binds the continuation to a capture and scope.
It rechecks row version, expiry and mask at order.
It omits C7's ownership-at-the-cut predicate and the distinction between stale data and a moved owner.
The current SHARD implementation already tests cell ownership and defers a skipped row to the receiver, while the single-owner body simply consumes the due page.

**Counterexample.**
Start a page for owner A before a cell handoff.
By page two the cell and its still-due row belong to B, with the same row version and expiry.
A continuation keyed only by scope and retained index content can return A's old row without showing why A cannot submit or retire it.
Reopening the current cut to check ownership can also change the page's membership.
A wrong-owner rejection at append alone leaves no owner-specific progress rule for the captured page.

Bind the captured placement and cell ownership to nomination, and require a current owner fence before applying or retiring that nomination.
Keep the receiver's obligation through handoff.
Use the C7 port for both assemblies and exercise a cell handoff between pages and between nomination and ordered recheck.

Evidence in `rust/crates/shard/src/owner/writer/row_expiry.rs:213–247,253–271` and `rust/crates/writer/src/pipeline/expiry/owner.rs:135–159,185–195`.
The N = 1 note at lines 185–196 names ownership at the cut.

### H. MEDIUM — Wide and family-erase costs have measurements without acceptance limits

NOTE-rev2 lines 256–263 give useful numeric acceptance gates for the old ordinary point and lifecycle workloads.
Lines 267–268 require measuring and reporting the wide and family-erase workloads, but specify no instruction, allocation, peak residency or work-per-call acceptance limit for either.
The current embedded erase searches retained family inputs and settles the issuer's snapshots, and the wide format introduces publication, authentication, decode and retirement work on the caller's task.

**Counterexample.**
An implementation can reconstruct the whole retained family twice for a sparse single-unit erase and hold a second decoded copy of every wide part until the Store responds.
It can meet every numeric limit in the note on small writes and the fixed held-image fixture, then report an arbitrarily large synchronous family stall or wide allocation peak without failing an acceptance criterion.
A tail drain can also hide which individual operation bore that cost.

Freeze cases with sparse and dense selection, a sealed/pinned descendant, and just-over-frame plus maximum-size wide decisions.
Give each a numerical completion-work and peak-owned-byte budget, including linked settlement, exact retry, and post-reclaim residue.
Within the no-runtime contract, measure the largest single caller-driven operation separately from amortized totals.

Evidence in `rust/crates/embedded/src/memory/purge.rs:151–187,295–325,339–343`, `rust/crates/writer/src/pipeline/writer/publication.rs:69–88,115–161` and `rust/crates/log/src/segment_log.rs:1004–1017`.

## Cutover conditions

Land the legal composition and published-cut contract first.
Land the shared receipt, reservation and debt boundary and one proven small/wide retirement route before enabling recoverable settlement.
Put current-floor fork admission and captured owner-cell expiry into C10 and C7 respectively, with linked-family and retained-cut cases.
Keep the old entry through complete typed feed coverage, and approve numerical wide/family limits before the repin.
The log provider, shared WriterCore and no-background-task direction can proceed as dormant extractions under the adopted N = 1 order.
