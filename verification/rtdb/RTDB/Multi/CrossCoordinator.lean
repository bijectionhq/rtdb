import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §6 (§6.2, §6.3 steps 1 to 6, §6.6, V1, V5, V9, O-M2): the coordinator, its reads at v − 1 and its shares.

(a) A decision at `v` reads every shard other than its own exactly at `v − 1` (`peer_context`): only once that shard is
complete through `v − 1` (V5, `completeness`), from its writer's published head plus the frames home forwards above
that head, read under the same head (a moved head is read again, so the read is never torn), folded through `v − 1`
at each frame's `folds_at`, and read by MVCC at `v − 1` where the head lies above it
(`a_peer_read_is_its_stream_exactly_at_the_version_below`). A single-shard decision with peers reads the same way.
(b) The shares partition the decision's writing effects by the shard owning their places, the coordinator always keeps
one, and the receipt row folds only on the shard owning the anchor, decided by the folding shard's own placement at
every fold (`share_for`); admission puts the anchor on the coordinator.
(c) A share for a shard outside the grant's participants never commits: the coordinator's decision is then a miss,
which settles refused with no share, and home admits a committed `Settle` only with shares for participants only.
(d) A `Settle` commits only a decision that writes, once `slot_durable` answered; every other decision of the attempt
settles refused with no share.
(e) An unknown `Settle` outcome is resolved by the coordinator's own fence, its installed end: the slot then ends
committed iff the committed `Settle` landed before it; a committed attempt whose slot was voided answers a definite
`Stale`, and the resolution never contradicts the `Settle` the coordinator sent.
(f) A coordinator never waits on a participant writer's grant: `state_at` waits on home's `completeness` and the
writer's published head only. This is bound in the shell, not modelled.

Production correspondence (`shells/cross-coordinator.json`):
- `shard/src/owner/reads/peers.rs`: `PeerContext::state_at`, `peer_context`.
- `shard/src/owner/writer/cross.rs`: `resolve_across`,
  `ShardWriter::{admit_cross, cross_attempt, decide_cross, fold_own_ending}`.
- `shard/src/owner/writer.rs`: `run` (a write on several shards runs alone through `transact_cross`) and the
  granted decision's `peer_context` and `resolve_across`.
- `shard/src/owner/reads/exact.rs`: `fold_exact`, `folds_at`; `tx/src/replay.rs`: the `Apply` fold;
  `tx/src/log_entry.rs`: `share_for`; `shard/src/multi/xacts.rs`: `SlotLedger::admit`;
  `shard/src/multi/lane.rs`: `Routes` as `PeerReads`.
-/

namespace RTDB.Multi.CrossCoordinator

/-! ## (a) A peer read at v − 1 -/

/-- `peer_context`: a decision at `v` reads every other shard at `v − 1`. -/
def peerBefore (v : Nat) : Nat := v - 1

theorem a_decision_reads_its_peers_at_the_version_below (v : Nat) (granted : 0 < v) : peerBefore v + 1 = v := by
  unfold peerBefore
  omega

/-- A frame of a shard's stream: the version it landed at and the version it folds at (`folds_at`: an `Apply`'s
slot, every other frame's own version). -/
structure Frame where
  version : Nat
  foldsAt : Nat
  deriving DecidableEq

/-- MVCC at a cut position: the frames folded at or below it. -/
def visible (folded : List Frame) (cut : Nat) : List Frame :=
  folded.filter fun f => decide (f.foldsAt ≤ cut)

/-- `fold_exact` over a peer's forwarded frames: those folding through `before` and above the head's cut. -/
def foldExact (head before : Nat) (forwarded : List Frame) : List Frame :=
  forwarded.filter fun f => decide (f.foldsAt ≤ before) && decide (head < f.foldsAt)

/-- `state_at`: the head's folded frames plus the forwarded frames folded exactly, read by MVCC at `before`. Where the
head lies at or below `before`, the read is the state itself (`a_head_at_or_below_reads_its_state_whole`). -/
def peerRead (headFolded : List Frame) (head before : Nat) (forwarded : List Frame) : List Frame :=
  visible (headFolded ++ foldExact head before forwarded) before

/-- A peer's stream as one read attempt finds it, under one published head. -/
structure Peer where
  /-- Every frame of the stream that has landed when the read runs. -/
  landed : List Frame
  /-- Every frame the stream will ever hold. -/
  final : List Frame
  /-- The cut position of the writer's published head. -/
  head : Nat
  /-- The frames that head folded. -/
  headFolded : List Frame
  /-- What home forwards above that head. -/
  forwarded : List Frame

/-- The premises of a peer read, each from the production rule cited. -/
structure Peer.Sound (p : Peer) (before : Nat) : Prop where
  /-- A landed frame stays in its stream. -/
  landedFinal : ∀ f ∈ p.landed, f ∈ p.final
  /-- V5, `completeness(shard, before)` awaited first: every frame folding at or below `before` has landed. -/
  complete : ∀ f ∈ p.final, f.foldsAt ≤ before → f ∈ p.landed
  /-- The published head is the fold of its stream's frames folding at or below its cut (§13 A2: a participant takes
  no version above an open slot, so a share folds at its slot before any later frame of its stream). -/
  headExact : ∀ f, f ∈ p.headFolded ↔ f ∈ p.landed ∧ f.foldsAt ≤ p.head
  /-- `forwarded(shard, after, MAX)` read under an unchanged head: every landed frame above the head. -/
  forwardedAbove : ∀ f, f ∈ p.forwarded ↔ f ∈ p.landed ∧ p.head < f.version
  /-- An `Apply` lands after its slot; every other frame folds at its own version. -/
  foldsNoLater : ∀ f ∈ p.final, f.foldsAt ≤ f.version

/-- (a) A peer read holds exactly the frames of the peer's stream that fold at or below `v − 1`, whichever side of it
the published head lies. -/
theorem a_peer_read_is_its_stream_exactly_at_the_version_below (p : Peer) (before : Nat) (sound : p.Sound before)
    (f : Frame) : f ∈ peerRead p.headFolded p.head before p.forwarded ↔ f ∈ p.final ∧ f.foldsAt ≤ before := by
  simp only [peerRead, visible, foldExact, List.mem_filter, List.mem_append, Bool.and_eq_true, decide_eq_true_eq]
  constructor
  · rintro ⟨member, folded⟩
    refine ⟨?_, folded⟩
    rcases member with fromHead | ⟨forwarded, _, _⟩
    · exact sound.landedFinal f ((sound.headExact f).mp fromHead).1
    · exact sound.landedFinal f ((sound.forwardedAbove f).mp forwarded).1
  · rintro ⟨final, folded⟩
    refine ⟨?_, folded⟩
    have landed := sound.complete f final folded
    by_cases inHead : f.foldsAt ≤ p.head
    · exact Or.inl ((sound.headExact f).mpr ⟨landed, inHead⟩)
    · have above : p.head < f.foldsAt := Nat.lt_of_not_le inHead
      have later : p.head < f.version := Nat.lt_of_lt_of_le above (sound.foldsNoLater f final)
      exact Or.inr ⟨(sound.forwardedAbove f).mpr ⟨landed, later⟩, folded, above⟩

/-- A frame the head folded is never folded again from the forwarded frames: the read folds each frame once. -/
theorem the_head_and_the_forwarded_fold_are_disjoint (p : Peer) (before : Nat) (sound : p.Sound before) (f : Frame)
    (fromHead : f ∈ p.headFolded) : f ∉ foldExact p.head before p.forwarded := by
  intro forwarded
  simp only [foldExact, List.mem_filter, Bool.and_eq_true, decide_eq_true_eq] at forwarded
  obtain ⟨_, _, above⟩ := forwarded
  exact Nat.not_lt.mpr ((sound.headExact f).mp fromHead).2 above

/-- Where the head lies at or below `v − 1`, every frame the read folds folds at or below it, so the read at the
state's own cut is the MVCC read at `v − 1`. -/
theorem a_head_at_or_below_reads_its_state_whole (p : Peer) (before : Nat) (sound : p.Sound before)
    (below : p.head ≤ before) :
    peerRead p.headFolded p.head before p.forwarded = p.headFolded ++ foldExact p.head before p.forwarded := by
  unfold peerRead visible
  apply List.filter_eq_self.mpr
  intro f member
  simp only [decide_eq_true_eq]
  rcases List.mem_append.mp member with fromHead | forwarded
  · exact Nat.le_trans ((sound.headExact f).mp fromHead).2 below
  · simp only [foldExact, List.mem_filter, Bool.and_eq_true, decide_eq_true_eq] at forwarded
    exact forwarded.2.1

/-! ## (b) The shares and the receipt row -/

/-- An effect of the decision: the shard owning its place (`placement.owner(place).shard`) and whether it writes
(every effect but `Meta` and `Place`). -/
structure Effect where
  owner : Nat
  writes : Bool
  deriving DecidableEq

/-- `retaining_places`: the effects at places `shard` owns. -/
def shareOf (effects : List Effect) (shard : Nat) : List Effect :=
  effects.filter fun e => decide (e.owner = shard)

/-- Whether `decide_cross` keeps `shard`'s share: it writes, or it is the coordinator's own. -/
def kept (effects : List Effect) (own shard : Nat) : Bool :=
  (shareOf effects shard).any (fun e => e.writes) || decide (shard = own)

/-- The shards missed (§6.3 step 4): a kept share for a shard outside the participants. -/
def missedShards (effects : List Effect) (own : Nat) (participants every : List Nat) : List Nat :=
  every.filter fun s => kept effects own s && !decide (s ∈ participants)

/-- The shares: each kept participant's, with its effects. -/
def shares (effects : List Effect) (own : Nat) (participants every : List Nat) : List (Nat × List Effect) :=
  (every.filter fun s => kept effects own s && decide (s ∈ participants)).map fun s => (s, shareOf effects s)

/-- What `decide_cross` comes to for a decision that appends. -/
inductive Decided where
  | writes (shares : List (Nat × List Effect))
  | missed (shards : List Nat)

def decideCross (effects : List Effect) (own : Nat) (participants every : List Nat) : Decided :=
  if (missedShards effects own participants every).isEmpty then .writes (shares effects own participants every)
  else .missed (missedShards effects own participants every)

theorem decide_cross_writes {effects : List Effect} {own : Nat} {participants every : List Nat}
    {written : List (Nat × List Effect)} (h : decideCross effects own participants every = .writes written) :
    missedShards effects own participants every = [] ∧ written = shares effects own participants every := by
  unfold decideCross at h
  by_cases nothingMissed : (missedShards effects own participants every).isEmpty = true
  · rw [ite_eq_left nothingMissed] at h
    cases h
    exact ⟨by simpa using nothingMissed, rfl⟩
  · rw [ite_eq_right nothingMissed] at h
    cases h

/-- A kept shard is a participant once nothing was missed. -/
theorem a_kept_shard_is_a_participant {effects : List Effect} {own : Nat} {participants every : List Nat} {s : Nat}
    (nothingMissed : missedShards effects own participants every = []) (listed : s ∈ every)
    (keeps : kept effects own s = true) : s ∈ participants := by
  by_cases named : s ∈ participants
  · exact named
  · have missing : s ∈ missedShards effects own participants every := by
      simp [missedShards, listed, keeps, named]
    rw [nothingMissed] at missing
    simp at missing

/-- (b) Each share holds only effects at places its shard owns. -/
theorem each_share_holds_only_its_owner_s_effects {effects : List Effect} {own : Nat} {participants every : List Nat}
    {share : Nat × List Effect} (member : share ∈ shares effects own participants every) :
    ∀ e ∈ share.2, e.owner = share.1 := by
  simp only [shares, List.mem_map] at member
  obtain ⟨s, _, rfl⟩ := member
  intro e inShare
  simp only [shareOf, List.mem_filter, decide_eq_true_eq] at inShare
  exact inShare.2

/-- (b) Every writing effect of a decision that writes lies in the share of the shard owning its place. -/
theorem every_writing_effect_lies_in_its_owner_s_share {effects : List Effect} {own : Nat}
    {participants every : List Nat} {written : List (Nat × List Effect)}
    (h : decideCross effects own participants every = .writes written) {e : Effect} (effect : e ∈ effects)
    (writing : e.writes = true) (listed : e.owner ∈ every) : ∃ share ∈ written, share.1 = e.owner ∧ e ∈ share.2 := by
  obtain ⟨nothingMissed, rfl⟩ := decide_cross_writes h
  have inShare : e ∈ shareOf effects e.owner := List.mem_filter.mpr ⟨effect, by simp⟩
  have keeps : kept effects own e.owner = true := by
    simp only [kept, Bool.or_eq_true, List.any_eq_true]
    exact Or.inl ⟨e, inShare, writing⟩
  have named := a_kept_shard_is_a_participant nothingMissed listed keeps
  refine ⟨(e.owner, shareOf effects e.owner), ?_, rfl, inShare⟩
  simp only [shares, List.mem_map, List.mem_filter, Bool.and_eq_true, decide_eq_true_eq]
  exact ⟨e.owner, ⟨listed, keeps, named⟩, rfl⟩

/-- (b) The coordinator always keeps a share in a decision that writes. -/
theorem the_coordinator_always_keeps_a_share {effects : List Effect} {own : Nat} {participants every : List Nat}
    {written : List (Nat × List Effect)} (h : decideCross effects own participants every = .writes written)
    (listed : own ∈ every) : ∃ share ∈ written, share.1 = own := by
  obtain ⟨nothingMissed, rfl⟩ := decide_cross_writes h
  have keeps : kept effects own own = true := by
    simp [kept]
  have named := a_kept_shard_is_a_participant nothingMissed listed keeps
  refine ⟨(own, shareOf effects own), ?_, rfl⟩
  simp only [shares, List.mem_map, List.mem_filter, Bool.and_eq_true, decide_eq_true_eq]
  exact ⟨own, ⟨listed, keeps, named⟩, rfl⟩

/-- `share_for`: a folding shard keeps the receipt row only where its own placement, at the fold, puts the anchor. -/
def keepsReceipt (ownerAt : Nat → Nat) (anchor folding : Nat) : Bool :=
  decide (ownerAt anchor = folding)

/-- (b) Exactly the shard owning the anchor, by the folding head's placement, keeps the receipt row. -/
theorem only_the_anchor_s_owner_keeps_the_receipt (ownerAt : Nat → Nat) (anchor folding : Nat) :
    keepsReceipt ownerAt anchor folding = true ↔ ownerAt anchor = folding := by
  simp [keepsReceipt]

/-- (b) `admit_cross` admits a transaction only on its anchor's owner, so at the decision the coordinator's share
keeps the receipt row. -/
theorem the_coordinator_s_share_keeps_the_receipt (ownerAt : Nat → Nat) (anchor own : Nat)
    (admitted : ownerAt anchor = own) : keepsReceipt ownerAt anchor own = true :=
  (only_the_anchor_s_owner_keeps_the_receipt ownerAt anchor own).mpr admitted

/-! ## (c), (d) The Settle -/

/-- What a cross-shard attempt's decision came to. -/
inductive CrossDecision where
  | writes (shares : List (Nat × List Effect))
  | answered
  | missed (shards : List Nat)
  | failed

inductive Outcome where
  | committed
  | refused
  deriving DecidableEq

/-- `cross_attempt`'s `Settle`: committed with the shares only for a decision that writes once `slot_durable`
answered; refused with no share otherwise. -/
def settle : CrossDecision → Bool → Outcome × List (Nat × List Effect)
  | .writes written, durable => if durable then (.committed, written) else (.refused, [])
  | .answered, _ => (.refused, [])
  | .missed _, _ => (.refused, [])
  | .failed, _ => (.refused, [])

/-- (d) A committed `Settle` follows `slot_durable` and carries the decision's shares; every other `Settle` is refused
with no share. -/
theorem a_settle_commits_only_a_writing_decision_after_slot_durable (decided : CrossDecision) (durable : Bool) :
    ((settle decided durable).1 = .committed →
        durable = true ∧ ∃ written, decided = .writes written ∧ (settle decided durable).2 = written) ∧
      ((settle decided durable).1 = .refused → (settle decided durable).2 = []) := by
  cases decided <;> cases durable <;> simp [settle]

/-- `SlotLedger::admit` for a committed `Settle`: no participant's `Slot` failed, as many slotted as held (both sets
of the slot's participants), and every share names a distinct participant. -/
def admitCommitted (holds slotted : List Nat) (failed : Bool) (shareShards : List Nat) : Bool :=
  !failed && decide (slotted.length = holds.length) && shareShards.all (fun s => decide (s ∈ holds)) &&
    decide shareShards.Nodup

/-- (c) A share for a shard outside the participants never commits: the coordinator settles a miss refused with no
share, a committed `Settle` it sends carries participants' shares only, and home admits a committed `Settle` only with
shares for participants only. -/
theorem a_share_outside_the_participants_never_commits {effects : List Effect} {own : Nat}
    {participants every holds slotted : List Nat} {failed : Bool} :
    (∀ missed, decideCross effects own participants every = .missed missed →
        ∀ durable, settle (.missed missed) durable = (.refused, [])) ∧
      (∀ written, decideCross effects own participants every = .writes written → ∀ share ∈ written,
        share.1 ∈ participants) ∧
      (∀ shareShards, admitCommitted holds slotted failed shareShards = true → ∀ s ∈ shareShards, s ∈ holds) := by
  refine ⟨fun _ _ durable => rfl, ?_, ?_⟩
  · intro written h share member
    obtain ⟨_, rfl⟩ := decide_cross_writes h
    simp only [shares, List.mem_map, List.mem_filter, Bool.and_eq_true, decide_eq_true_eq] at member
    obtain ⟨s, ⟨_, _, named⟩, rfl⟩ := member
    exact named
  · intro shareShards admitted s member
    simp only [admitCommitted, Bool.and_eq_true, List.all_eq_true, decide_eq_true_eq] at admitted
    exact admitted.1.2 s member

/-! ## (e) An unknown Settle outcome -/

inductive SlotEnd where
  | committed
  | voided
  deriving DecidableEq

/-- How an attempt stood when its `Settle`'s outcome was lost: `Ok(Committed)`, `Ok(Answered)`, `Ok(Missed)` or an
error. -/
inductive Attempted where
  | committed
  | answered
  | missed
  | failed
  deriving DecidableEq

inductive Answer where
  | committed
  | answered
  | missed
  | failed
  | stale
  | fault
  deriving DecidableEq

/-- The `Settle` outcome an attempt sends: committed exactly for a committed attempt. -/
def sent : Attempted → Outcome
  | .committed => .committed
  | _ => .refused

/-- The slot's end once the coordinator's fence, its installed end, is in the log (`SlotLedger::installed`): committed
iff its committed `Settle` landed before the fence; every other undecided slot is voided. -/
def endAfterFence (landed : Bool) (outcome : Outcome) : SlotEnd :=
  if landed && outcome == .committed then .committed else .voided

def Attempted.answer : Attempted → Answer
  | .committed => .committed
  | .answered => .answered
  | .missed => .missed
  | .failed => .failed

/-- `cross_attempt`'s resolution of an unknown outcome by `slot_end` after `reopen_lost`. -/
def resolveUnknown : SlotEnd → Attempted → Answer
  | .committed, .committed => .committed
  | .committed, _ => .fault
  | .voided, .committed => .stale
  | .voided, attempted => attempted.answer

/-- (e) Resolved by the fence: the answer is committed iff the committed `Settle` landed before it; a committed attempt
whose slot was voided answers a definite `Stale`; and the resolution never contradicts the `Settle` sent. -/
theorem an_unknown_settle_is_resolved_by_the_coordinator_s_fence (attempted : Attempted) (landed : Bool) :
    (resolveUnknown (endAfterFence landed (sent attempted)) attempted = .committed ↔
        landed = true ∧ attempted = .committed) ∧
      (landed = false → attempted = .committed →
        resolveUnknown (endAfterFence landed (sent attempted)) attempted = .stale) ∧
      resolveUnknown (endAfterFence landed (sent attempted)) attempted ≠ .fault := by
  cases attempted <;> cases landed <;> decide

/-! ## Controls -/

namespace Controls

/-- Mutation: a peer read at its head without the MVCC cut. The head at 5 folded a frame at 4, above `v − 1 = 3`. -/
theorem reading_a_peer_at_its_head_shows_a_later_frame :
    (⟨4, 4⟩ : Frame) ∈ visible ([⟨2, 2⟩, ⟨4, 4⟩] ++ foldExact 5 3 []) 5 ∧
      (⟨4, 4⟩ : Frame) ∉ peerRead [⟨2, 2⟩, ⟨4, 4⟩] 5 3 [] := by
  decide

/-- Mutation: forwarded frames read above a head that moved (from 3 to 5) after the head was read: the frame at 4 is
in neither, so the read at 6 misses it. -/
theorem a_torn_head_misses_a_frame :
    (⟨4, 4⟩ : Frame) ∉ peerRead [⟨2, 2⟩] 3 6 [⟨6, 6⟩] ∧ (⟨4, 4⟩ : Frame) ∈ peerRead [⟨2, 2⟩] 3 6 [⟨4, 4⟩, ⟨6, 6⟩] := by
  decide

/-- Mutation: the receipt row written in every share. Two participants then fold the receipt row of one
transaction. -/
def keepsReceiptEverywhere (ownerAt : Nat → Nat) (anchor folding : Nat) : Bool := true

theorem a_receipt_in_every_share_folds_twice :
    keepsReceiptEverywhere id 1 1 = true ∧ keepsReceiptEverywhere id 1 2 = true ∧ keepsReceipt id 1 2 = false := by
  decide

/-- Mutation: a `Settle` committed before `slot_durable` answered. -/
def settleEagerly : CrossDecision → Bool → Outcome
  | .writes _, _ => .committed
  | _, _ => .refused

theorem committing_before_slot_durable_commits_without_every_slot :
    settleEagerly (.writes []) false = .committed ∧ (settle (.writes []) false).1 = .refused := by
  decide

/-- Mutation: a voided slot answered committed. The fence voided the slot, so the transaction did not commit. -/
def resolveVoidedAsCommitted : SlotEnd → Attempted → Answer
  | _, .committed => .committed
  | end_, attempted => resolveUnknown end_ attempted

theorem answering_a_voided_slot_committed_contradicts_its_end :
    resolveVoidedAsCommitted (endAfterFence false .committed) .committed = .committed ∧
      endAfterFence false .committed = .voided := by
  decide

/-- Mutation: a miss not detected; a share outside the participants is kept and the decision writes. -/
theorem an_undetected_miss_ships_a_share_outside_the_participants :
    shares [⟨2, true⟩] 1 [1] [1, 2] = [(1, [])] ∧
      ((([1, 2].filter fun s => kept [⟨2, true⟩] 1 s).map fun s => (s, shareOf [⟨2, true⟩] s)).map Prod.fst) = [1, 2] := by
  decide

end Controls

end RTDB.Multi.CrossCoordinator
