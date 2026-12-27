# Fresh and kept evidence under Logkeeper's two verifiers

The pin moved to Logkeeper `cd05225f8` with this split, and the call sites follow the table below.
**`retiredTrust` must still be empty.** The refusal goes away only after the table was reviewed once more against the code and the rollout has the step that the section on the list asks for.
[The proposal](logkeeper-retired-ca-proposal.md) says why the split exists, and [Which evidence still needs a former CA](ca-census-proposal.md) says what rests on an old CA.

## What changes

`IdentityVerifier` stays for what is asked for now.
The new `EvidenceVerifier` judges what was kept, and may accept a retired CA for a signature that states a time up to its retirement.
`EvidenceVerifier::now()` gives the fresh judge, and no way leads back.
`Log::new`, `ServedLog::open` and the checks of kept evidence take the new trait, so a build against the older form breaks.
`SegmentReads::read_sealed` and `SignKind::Tenure` are new too and break exhaustive implementations and matches.

- `TrustedCas` in `deploy/src/providers/evidence.rs` implements both traits. As an `IdentityVerifier`, which is what its `now()` gives, it asks the live anchors alone.
- No method of Logkeeper's `EvidenceVerifier` has a default, and `CaIdentityVerifier` does not implement it. A wrapper that forgets the list does not compile.
- `IdentityVerifier::snapshot()` is new and has no default. See "One set of anchors for one check".
- `PoolLog`, `DatabaseLog`, `LogkeeperLogs`, `ParentRoots`, `KeeperTenures`, `Revocations` and the provider ports hold `Arc<dyn EvidenceVerifier>`.
- `verifier.replication()` becomes `verifier.now().replication()`. It judges no signature.

**Two mistakes are possible, and they are not alike.**
Fresh evidence under the full verifier lets a retired CA act today, and nothing refuses it.
Kept evidence under `now()` refuses an honest database after a CA is retired, which is loud.
A verifier of the live anchors does not fit a kept form, so the compiler finds the second mistake there.
It does not find the first: the full verifier with a `_kept` form also compiles for fresh evidence.
**So the table below is the guard.** The functions behind it say "Fresh evidence" or "Kept evidence" in their comments.
The shell rule `kept-evidence` lists the functions that may call a form of kept evidence, and refuses every other call. It covers:

- the names that end in `_kept`: `offline_bounds_kept`, `append_lower_bound_kept`, `verify_round_members_kept`, `check_kept`, `verifies_kept`, `verify_kept`, `admits_kept`;
- the kept forms without that ending: `Checkpoint::verify_evidence`, `request`, `verify` and `boundary`, `TenureEvidence::verify`, `FenceCertificate::check_for` and `admits_for`;
- our own `kept_fenced_end`, `kept_end`, `checked_idle_witness` and `RoundJudge::Kept`.

The rule reads the text of a call. It knows a kept `verify`, `request` or `boundary` only by a first argument that is named `verifier`, `identities`, `trust` or `keepers`.

## Call sites

Paths are below `rust/crates`.
**Look** marks a place where the answer is not obvious.

| File | What is judged | Kind |
|---|---|---|
| `log/src/time.rs` (`fresh_stamps`, `witness_settle_round`) | A measured reply to Logkeeper’s challenge (`Stamps::verify_stamp_reply`) | FRESH |
| `log/src/segment_log.rs` (`sample_idle_time`, `project_idle_beacon`, `frame_idle_beacon`, `seal_plain`) | The rounds of an idle beacon that is being sealed | FRESH |
| `log/src/segment_log.rs` (`open_verified`) | The same rounds in a frame that is read back | KEPT. **Look** 1 |
| `history/src/frame_header.rs`, `frame_header/idle.rs` (`derive_idle_witness`) | Logkeeper verifies quorum and membership for both bounds and split-history evidence | both. **Look** 1 |
| `history/src/certificate.rs` (`judge`, `verify_single_log_owner_cut`), `writer/src/pipeline/cut_evidence/home_archive.rs` | The idle rounds of a stored frame | KEPT. **Look** 1 |
| `log/src/seat.rs` (`send_on`), `writer/src/pipeline/restore.rs` (`land`) | `Appended::verify` and `resolve_verified`: the binding of the standing segment, and the votes of this reply | both, and Logkeeper separates them: pass the full verifier |
| `log/src/seat.rs` (`install_settled`, `settlement_agrees`) | Installed cuts and the settlement of an append | KEPT |
| `log/src/database_scope.rs` (`fenced_end`, `kept_fenced_end`) | A fence that was just asked for, and one that is carried | FRESH, and KEPT. **Look** 2 |
| `log/src/database_scope.rs` (`restore_end`), `log/src/parked_root.rs` (`RecoveredEnd::of`), `writer/src/pipeline/adapter_submit.rs` (`adapter_handoff`), `writer/src/pipeline/park.rs`, `cell/src/lifecycle/pool_heads.rs` (`fenced_tail`, `disputed_tails`) | The fence that we asked for one line earlier, through `fenced_end` | FRESH. The binding of the segment is KEPT |
| `log/src/recovery_history/segments.rs` (`ship_predecessor`), called from `writer/src/pipeline/writer.rs` | The fence that the installed successor carries, through Logkeeper’s `KeeperInspection::ciphertext` | KEPT. **Look** 2 |
| `log/src/database_scope.rs` (`checked_quorum_fence`) | The binding of the segment, then the fence that keepers just answered | KEPT, then FRESH. **Look** 2 |
| `log/src/parked_root.rs` (`keep_end`) | The fence of this restore, inside a checkpoint | FRESH. **Look** 3 |
| `log/src/parked_root.rs` (`kept_end`), Logkeeper `Heads::park_from_fence` | The end that a restore's receipt keeps | KEPT. **Look** 3 |
| `log/src/given_up.rs`, `log/src/database_scope.rs` (`hidden_restore`) | A loss certificate over the replies of this round | FRESH. **Look** 4 |
| `cell/src/decide.rs` (`certified_loss`), `cell/src/lifecycle/seats/loss.rs` | The certificate of the loss that this call just declared | FRESH. **Look** 4 |
| `log/src/lost_end.rs` (`checked_segment`), `log/src/database_scope.rs` (`loss_record`) | A loss that the head records | KEPT. **Look** 4 |
| `log/src/database_scope/keeper_release.rs` (`KeeperInspection::absence`, `released_by`) | A keeper's signed statement that it stores nothing | FRESH. **Look** 5 |
| `keys/src/family_head/recovery/witness/tenure.rs` (`record`) | The tenure of our own open segment, with stamps of this moment | FRESH. **Look** 6 |
| `keys/src/family_head/recovery/witness/tenure.rs` (`tenure`, and `keeps` in `record`) | Recorded tenure evidence | KEPT. **Look** 6 |
| `cell-membership/src/membership.rs` (`HotWriter::bound`) | The binding of the writer that a `Hot` head names | KEPT. **Look** 7 |
| `adapter-api/src/evidence/reply.rs`, `cut.rs`, `history/src/writer_evidence.rs`, `history/src/certificate.rs` (`CertifiedSegment::decode`, `verify_writer`) | The writer binding behind a reply to a client | KEPT. **Look** 8 |
| `history/src/commit_proof.rs`, `writer/src/pipeline/cut_evidence.rs` (`held_votes`) | Votes that were kept, and the binding of a successor | KEPT. In a client, **Look** 8 |
| `log/src/database_scope.rs` (`check_head`, `sealed_read_basis`, `probe_parked_retirement`, `retirement_after_description`, `complete_walk`, `name_checkpoint`, `authorize_pre_barrier_retirement`) | Heads, carried checkpoints, walks and key retirement | KEPT |
| `log/src/database_scope/terminal_segments.rs`, `reclaim-ledger/src/collection.rs` (`admit_drop`) | Admission of ended keys and of a drop, from heads and carried ends | KEPT |
| `log/src/ended_node.rs` (`settle`) | Heads and claims of a node that ended | KEPT |
| `log/src/scoped_head/own_log.rs`, `log/src/ended_node/covered_end.rs`, `host/src/logkeeper_logs/{give_up,settling,settle_node}.rs` | Nothing: they decide over positions, versions and claims that were judged before | none |
| `log/src/segment_continuity.rs`, `log/src/segment_log/commitment.rs`, `log/src/fence_backed.rs` | Links, bindings and fences of standing segments | KEPT |
| `cell-records/src/seal_history.rs`, `pool-feed/src/lib.rs`, `fold-persisted/src/durable_roots/fetch.rs` | Walks and heads as read | KEPT |
| `writer/src/recovery.rs`, `writer/src/pipeline/writer/recovery.rs`, `flush.rs` (`advance`, `boundary_checkpoint`), `fork/boundary.rs` | Replay base, predecessors, boundaries | KEPT |
| `cell/src/head_access.rs`, `head_evidence.rs`, `lifecycle/incident.rs`, `lifecycle/seats/quarantine.rs`, `lifecycle/seats/wake.rs` | Births, parked ends, disputes and heads as read | KEPT |
| `erasure/src/passes/collection.rs` (`ship_recovery_checkpoint`), `collection/history_floor.rs` | The checkpoint of the registered root, a head | KEPT |
| `history/src/audit.rs`, `adapter-server/src/protocol/seal_evidence.rs` (`verify_parked_fence`) | Receipts and parked ends, judged offline | KEPT |
| `log/src/served.rs`, `log/src/ended_node.rs`, `log/src/keeper/tier.rs`, `host/src/{logkeeper_logs,providers,process,follower}.rs`, `deploy/src/providers.rs`, `deploy/src/providers/{keepers,recovery}.rs` | Nothing: they build or pass the verifier | full verifier |

`LocalSingleKeeperVerifier::new` in `log/src/keeper/tier.rs` stays, because one local keeper has no retired CA.
Test verifiers in `log/src/memory.rs`, `history/src/certificate.rs`, `reclaim-ledger/src/collection.rs`, `adapter-server/src/verbs/lifecycle.rs`, `adapter-server/src/protocol/seal_evidence/tests.rs` and `deploy/src/providers/registers/iam_parity.rs` need a `NoneRetired` around them.

## Where it is not obvious

1. **Idle rounds.** One function derives the time when a beacon is sealed and when its frame is read years later. `derive_idle_witness` takes a `RoundJudge`, which is `Fresh` or `Kept`. `frame_idle_beacon` and `seal_plain` pass the fresh one, and `checked_idle_witness` the kept one. With the fresh form everywhere, a frame with an idle witness of a retired CA does not open, and replay refuses it as `Corrupted`.
2. **`fenced_end`.** It has two functions. `fenced_end` judges the fence by `check` under `now()`, and `kept_fenced_end` by `check_kept`. The binding of an open segment is kept even in the fresh one, because the segment can be older than the retirement.
3. **`keep_end`.** It admits the fresh fence with `ParkCheckpoint::verify_now`.
   `kept_end` reopens a saved fence with `ParkCheckpoint::verify_kept`.
   Both require the signed writer tip and a quorum holding the exact cut before `KeptEnd::of` compares the restore packet.
   Logkeeper checks the evidence again when the private head is parked.
4. **Declared loss.** `LossCertificate::verify` is fresh and `verify_kept` is kept. `certified_loss` reads a head, which looks kept, but the round was made by this call. `checked_segment` calls `verify_kept`.
5. **Signed drops.** A drop settles a duty to a keeper and deletes evidence of it. It is always asked for, even if the segment is years old.
6. **Tenures.** A tenure names the key whose signature certifies a recovery family. `record` must call `TenureEvidence::verify_now`, or a retired CA makes a signer of today. `tenure`, and `keeps` in `record`, call `verify`. The writer binding can be older than the retirement: then `record` refuses until the segment rolls, so roll the open segments before the CA leaves the bundle. See "What tenure evidence does not show".
7. **The writer of a `Hot` head.** The binding is old evidence, but it decides whose advertisement a node believes now. It must be kept, or a writer with a long segment is lost at the retirement. The head names the writer's key and node and no certificate, and `Membership::exact_writer_standing` compares that key with the one that the node advertises now. So a segment outlives a change of the CA only if its node keeps its key pair in the new certificate. Otherwise the writer rolls first, or the node counts as absent. The advertisement itself is judged as it stands now. The write access to the head register protects the binding.
8. **A client that checks a reply.** The segment can be old, so the binding is kept. But here the evidence comes from the node that is under suspicion, not from a register. Whoever holds the leaked key of a retired CA and a node can show a client a whole invented segment. A client should have no list unless it reads history of that age, and it must get one apart from the replies.

## What tenure evidence does not show

Nothing in a `TenureEvidence` says when it was made, and `verify` compares no nonce.
`record` cannot tell old evidence from new.
**That is no defect today, with no retired CA:**

- The evidence comes from the writer's own stamp round. `Writer::stamps` draws a nonce and drops every reply that does not sign it, so what `ResidentTenures::signer` and `capture_park` pass is of this moment.
- What `record` concludes stays true: a writer with this key held the segment, and a quorum signed that it holds the cut. Older evidence proves it as well as newer, which is why recorded evidence may stand.
- Whether the writer still holds the database is decided elsewhere. `ResidentTenures::signer` looks at its seat again after the record. `WriterImageSource::capture` compares the head before and after the export. A park fences the segment before it seals.
- The evidence does not name the writer epoch either. `record` files it under the epoch that its caller gives, and that caller has checked its own seat for it.

So `record` needs no nonce of its own. With a retired CA the nonce would not help, because whoever holds the leaked key can answer any nonce. `verify_now` is what protects there.

## One set of anchors for one check

`IdentityVerifier::snapshot()` answers the verifier as it judges now, and `EvidenceVerifier::unchanging()` does the same for kept evidence.
Logkeeper asks once for each check, so a reload in the middle of a check cannot mix two sets of trust anchors.
`None` says that the verifier always judges alike.
The type does not stop a verifier that can reload from answering `None`, and then the mixture is silent.

We have seven implementers of `IdentityVerifier`, and six are test code with fixed keys: `None` is right for them.
**The seventh is `TrustedCas` in `deploy/src/providers/evidence.rs`.**
Today it builds its anchors once, at the start of the process, and nothing replaces them, so `None` is right.
Whoever lets it reload changes both answers in the same commit:

- `unchanging()` returns `Some` of a verifier that holds the live anchors and the retired list of one load, and never reloads.
- `snapshot()` on what `now()` gives returns `Some` of the live anchors of one load.
- Live anchors and list are swapped as one value. Two swaps would let a CA be in both, or in neither, for a moment.

The set of issuers already named in the process log is no part of what it judges, and a snapshot may share it.

## Where the list comes from

The list is `deployment.cloud.retiredTrust`, each entry with `caPem` and `retiredAt`, and `recoveryPartner.sourceRetiredTrust` for the evidence of a source cell.
Terraform writes them from `retired_ca_pem` (`aws/terraform/rtdb-cell`).
Both must be empty today, and the process refuses to start otherwise (`no_retired_ca` in `deploy/src/deployment.rs`).
Whoever may apply the cell's deployment may change the list, the same people who may change the trust bundle.
No verb, no operator right and no Control order changes it, and none should: an entry widens what counts as proof.
Each process reads it at its start.
Keepers have their own list in their own configuration, so both sides change in one rollout.

Logkeeper refuses at the start a list that names one CA twice, or one whose key is still live.
A CA is its key there: a renewed certificate over the same key is the same CA.
`TrustedCas::open` hands both sets to Logkeeper's `CaEvidenceVerifier`, so the same checks run here, with the one that a CA is not retired before its own certificate begins.
**Our Terraform checks neither before a deployment.**
It refuses every entry today, so no node can fail for this now.
Once entries are allowed, a wrong list would be found only by the processes that do not start.
Terraform can compare the PEM texts of the list with each other and with `identity.ca_trust_pem`, but it cannot read a key, so it would miss two certificates over one key.
Before the refusal goes away, `retired_ca_pem` therefore needs the text comparison as a validation, and the rollout needs a step that opens the rendered deployment with the new image before any running node is replaced.
The refusal goes away only after the whole table above is moved.

## The limit

No signature binds the time that it states.
Whoever holds the leaked key of a retired CA can state any time up to the retirement, and the list then accepts it.
The write access to the registers and buckets protects kept evidence, and not the list.
If the key of a CA leaked, do not put that CA on the list as if it had only aged.
