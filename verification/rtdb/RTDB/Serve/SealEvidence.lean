import Logkeeper.Fold
import Std
import RTDB.Serve.Terminal

namespace RTDB.Serve.SealEvidence

inductive Kind where
  | covering | exact
  deriving DecidableEq

structure Evidence where
  kind : Kind
  hasGenesis : Bool
  span : Option (Nat × Nat)
  genesisEnd : Nat
  genesisDatabase : Nat

def bindsCut (evidence : Evidence) (cut : Nat) : Prop :=
  match evidence.kind, evidence.span with
  | .exact, some (previousLast, last) => previousLast < cut ∧ cut ≤ last
  | .exact, none => False
  | .covering, some (_, last) => cut ≤ last
  | .covering, none => cut ≤ evidence.genesisEnd

def answersKind (asked : Kind) (evidence : Option Evidence) : Prop :=
  match asked, evidence with
  | .exact, some «seal» => «seal».kind = .exact ∧ «seal».hasGenesis = true
  | .exact, none => False
  | .covering, some «seal» => «seal».kind = .covering
  | .covering, none => True

theorem an_exact_reply_inlines_genesis_and_binds_the_cut
    {evidence : Evidence} {cut : Nat}
    (kind : answersKind .exact (some evidence)) (bound : bindsCut evidence cut) :
    evidence.hasGenesis = true ∧ ∃ previousLast last,
      evidence.span = some (previousLast, last) ∧ previousLast < cut ∧ cut ≤ last := by
  obtain ⟨exactKind, genesis⟩ := kind
  cases span : evidence.span with
  | none => simp [bindsCut, exactKind, span] at bound
  | some ends =>
      obtain ⟨previousLast, last⟩ := ends
      refine ⟨genesis, previousLast, last, ?_, ?_⟩
      · rfl
      · simpa [bindsCut, exactKind, span] using bound

theorem exact_rejects_an_absent_or_covering_seal (covering : Evidence)
    (kind : covering.kind = .covering) :
    ¬ answersKind .exact none ∧ ¬ answersKind .exact (some covering) := by
  simp [answersKind, kind]

def custodyAdmitted (verifiedUnderGenesis : Evidence → Prop) (cut : Nat) : Option Evidence → Prop
  | none => True
  | some «seal» => answersKind .exact (some «seal») ∧ verifiedUnderGenesis «seal» ∧ bindsCut «seal» cut

theorem custody_evidence_is_self_contained_and_authenticates_the_cut
    (verifiedUnderGenesis : Evidence → Prop) {evidence : Evidence} {cut : Nat}
    (admitted : custodyAdmitted verifiedUnderGenesis cut (some evidence)) :
    evidence.hasGenesis = true ∧ verifiedUnderGenesis evidence ∧ ∃ previousLast last,
      evidence.span = some (previousLast, last) ∧ previousLast < cut ∧ cut ≤ last := by
  obtain ⟨kind, verified, bound⟩ := admitted
  obtain ⟨genesis, span⟩ := an_exact_reply_inlines_genesis_and_binds_the_cut kind bound
  exact ⟨genesis, verified, span⟩

theorem a_custody_seal_with_a_bad_signature_is_refused
    (verifiedUnderGenesis : Evidence → Prop) (evidence : Evidence) (cut : Nat)
    (bad : ¬ verifiedUnderGenesis evidence) :
    ¬ custodyAdmitted verifiedUnderGenesis cut (some evidence) :=
  fun admitted => bad admitted.2.1

theorem a_covering_batch_seal_is_at_or_above_its_cut {evidence : Evidence} {cut previousLast last : Nat}
    (kind : evidence.kind = .covering) (batch : evidence.span = some (previousLast, last))
    (covered : bindsCut evidence cut) : cut ≤ last := by
  simpa [bindsCut, kind, batch] using covered

theorem an_empty_covering_segment_uses_its_genesis_end {evidence : Evidence} {cut : Nat}
    (kind : evidence.kind = .covering) (empty : evidence.span = none)
    (covered : bindsCut evidence cut) : cut ≤ evidence.genesisEnd := by
  simpa [bindsCut, kind, empty] using covered

structure BatchEnd (Digest : Type) where
  segment : Nat
  last : Nat
  chain : Digest
  deriving DecidableEq

structure SignedSpan (Digest : Type) where
  before : BatchEnd Digest
  after : BatchEnd Digest
  deriving DecidableEq

def genesisEnd (chainBase : Nat → Digest) (segment predecessorEnd : Nat) : BatchEnd Digest :=
  ⟨segment, predecessorEnd, chainBase segment⟩

inductive Traversal (link : Digest → Leaf → Digest) : BatchEnd Digest → BatchEnd Digest → Prop where
  | nil (start : BatchEnd Digest) : Traversal link start start
  | extend {«from» current : BatchEnd Digest} {«seal» : SignedSpan Digest}
      (path : Traversal link «from» current) (startsAt : «seal».before = current)
      (sameSegment : «seal».after.segment = current.segment) (advances : current.last < «seal».after.last)
      (honest : ∃ leaves : List Leaf, «seal».after.chain = leaves.foldl link current.chain) :
      Traversal link «from» «seal».after

theorem a_linked_path_extends_the_starting_history {link : Digest → Leaf → Digest}
    {«from» target : BatchEnd Digest} (path : Traversal link «from» target) :
    target.segment = «from».segment ∧ «from».last ≤ target.last ∧
      ∃ leaves : List Leaf, leaves.foldl link «from».chain = target.chain := by
  induction path with
  | nil => exact ⟨rfl, Nat.le_refl _, [], rfl⟩
  | extend _ _ sameSegment advances honest ih =>
      obtain ⟨same, monotone, «prefix», digest⟩ := ih
      obtain ⟨batch, extension⟩ := honest
      exact ⟨sameSegment.trans same, Nat.le_trans monotone (Nat.le_of_lt advances), «prefix» ++ batch,
        by rw [Logkeeper.Fold.machine_checkpoint, digest, ← extension]⟩

theorem a_linked_path_extends_a_genesis_history {link : Digest → Leaf → Digest}
    {«from» target : BatchEnd Digest} (path : Traversal link «from» target)
    (chainBase : Nat → Digest) (history : List Leaf)
    (known : history.foldl link (chainBase «from».segment) = «from».chain) :
    ∃ suffix : List Leaf,
      (history ++ suffix).foldl link (chainBase target.segment) = target.chain := by
  obtain ⟨segment, _, suffix, finalDigest⟩ := a_linked_path_extends_the_starting_history path
  exact ⟨suffix, by rw [segment, Logkeeper.Fold.machine_checkpoint, known, finalDigest]⟩

def equivocation [DecidableEq Digest] (a b : SignedSpan Digest) : Prop :=
  a.after.segment = b.after.segment ∧
    (if a.after.last = b.after.last then a ≠ b
     else if b.before.last = a.after.last then b.before.chain ≠ a.after.chain
     else if a.before.last = b.after.last then a.before.chain ≠ b.after.chain
     else max a.before.last b.before.last < min a.after.last b.after.last)

theorem different_spans_starting_at_one_end_equivocate [DecidableEq Digest]
    {a b : SignedSpan Digest} (sameStart : a.before = b.before)
    (segment : a.after.segment = b.after.segment) (different : a ≠ b)
    (aAdvances : a.before.last < a.after.last) (bAdvances : b.before.last < b.after.last) :
    equivocation a b := by
  have starts : a.before.last = b.before.last := congrArg BatchEnd.last sameStart
  have afterA : b.before.last ≠ a.after.last := by omega
  have afterB : a.before.last ≠ b.after.last := by omega
  by_cases sameEnd : a.after.last = b.after.last
  · simp [equivocation, segment, sameEnd, different]
  · unfold equivocation
    refine ⟨segment, ?_⟩
    rw [ite_eq_right sameEnd, ite_eq_right afterA, ite_eq_right afterB, starts, Nat.max_self]
    exact Nat.lt_min.mpr ⟨by omega, bAdvances⟩

theorem a_reseal_that_changes_its_signed_span_equivocates [DecidableEq Digest]
    {a b : SignedSpan Digest} (segment : a.after.segment = b.after.segment)
    (endPosition : a.after.last = b.after.last) (different : a ≠ b) : equivocation a b := by
  simp [equivocation, segment, endPosition, different]

inductive Linked : BatchEnd Digest → List (SignedSpan Digest) → Prop where
  | nil (start : BatchEnd Digest) : Linked start []
  | cons {start : BatchEnd Digest} {«seal» : SignedSpan Digest} {tail : List (SignedSpan Digest)}
      (begins : «seal».before = start) (segment : «seal».after.segment = start.segment)
      (advances : start.last < «seal».after.last) (rest : Linked «seal».after tail) :
      Linked start («seal» :: tail)

def sharePath : List (SignedSpan Digest) → List (SignedSpan Digest) → Prop
  | [], _ => True
  | _, [] => True
  | a :: left, b :: right => a = b ∧ sharePath left right

theorem divergent_paths_exhibit_equivocation [DecidableEq Digest]
    {start : BatchEnd Digest} {left right : List (SignedSpan Digest)}
    (leftPath : Linked start left) (rightPath : Linked start right)
    (diverges : ¬ sharePath left right) :
    ∃ a ∈ left, ∃ b ∈ right, equivocation a b := by
  induction left generalizing start right with
  | nil => exact False.elim (diverges trivial)
  | cons a leftTail ih =>
    cases right with
    | nil => exact False.elim (diverges trivial)
    | cons b rightTail =>
      cases leftPath with
      | cons aStarts aSegment aAdvances aRest =>
        cases rightPath with
        | cons bStarts bSegment bAdvances bRest =>
          by_cases same : a = b
          · subst b
            have later : ¬ sharePath leftTail rightTail := fun both => diverges ⟨rfl, both⟩
            obtain ⟨first, leftIn, second, rightIn, conflicts⟩ := ih aRest bRest later
            exact ⟨first, List.mem_cons_of_mem _ leftIn, second, List.mem_cons_of_mem _ rightIn, conflicts⟩
          · exact ⟨a, by simp, b, by simp, different_spans_starting_at_one_end_equivocate
              (aStarts.trans bStarts.symm) (aSegment.trans bSegment.symm) same
              (by simpa [aStarts] using aAdvances) (by simpa [bStarts] using bAdvances)⟩

private theorem a_span_starts_at_or_after_its_path_origin
    {start : BatchEnd Digest} {spans : List (SignedSpan Digest)} (path : Linked start spans)
    {«seal» : SignedSpan Digest} (member : «seal» ∈ spans) :
    start.last ≤ «seal».before.last ∧ («seal».before.last = start.last → «seal».before = start) := by
  induction path with
  | nil => simp at member
  | cons begins _ advances _ ih =>
    rcases List.mem_cons.mp member with rfl | later
    · rw [begins]
      exact ⟨Nat.le_refl _, fun _ => rfl⟩
    · have following := (ih later).1
      exact ⟨by omega, fun same => by omega⟩

private theorem a_span_in_a_path_advances {start : BatchEnd Digest} {spans : List (SignedSpan Digest)}
    (path : Linked start spans) {«seal» : SignedSpan Digest} (member : «seal» ∈ spans) :
    «seal».before.last < «seal».after.last := by
  induction path with
  | nil => simp at member
  | cons begins _ advances _ ih =>
    rcases List.mem_cons.mp member with rfl | later
    · simpa [begins] using advances
    · exact ih later

theorem spans_on_one_path_do_not_equivocate [DecidableEq Digest]
    {start : BatchEnd Digest} {spans : List (SignedSpan Digest)} (path : Linked start spans) :
    spans.Pairwise (fun a b => ¬ equivocation a b) := by
  induction path with
  | nil => exact List.Pairwise.nil
  | @cons start first rest begins _ advances tail ih =>
    apply List.pairwise_cons.mpr
    refine ⟨?_, ih⟩
    intro later member conflicts
    have ⟨ordered, adjacent⟩ := a_span_starts_at_or_after_its_path_origin tail member
    have firstAdvances : first.before.last < first.after.last := by simpa [begins] using advances
    have laterAdvances := a_span_in_a_path_advances tail member
    have differentEnds : first.after.last ≠ later.after.last := by omega
    have startsBefore : first.before.last ≠ later.after.last := by omega
    by_cases next : later.before.last = first.after.last
    · have digest := congrArg BatchEnd.chain (adjacent next)
      simp [equivocation, differentEnds, next, digest] at conflicts
    · have disjoint : ¬ max first.before.last later.before.last < min first.after.last later.after.last := by omega
      simp [equivocation, differentEnds, next, startsBefore, disjoint] at conflicts

def continues [DecidableEq Digest] (base : Nat) (claimed genesis : BatchEnd Digest)
    (verifiedFinal : Option (BatchEnd Digest)) : Option (BatchEnd Digest) :=
  let actual := verifiedFinal.getD genesis
  if base = claimed.last + 1 ∧ actual = claimed then some actual else none

theorem a_roll_continues_the_verified_final_seal_or_the_genesis [DecidableEq Digest]
    {base : Nat} {claimed genesis actual : BatchEnd Digest} {verifiedFinal : Option (BatchEnd Digest)}
    (linked : continues base claimed genesis verifiedFinal = some actual) :
    base = actual.last + 1 ∧ (verifiedFinal = some actual ∨ verifiedFinal = none ∧ actual = genesis) := by
  unfold continues at linked
  by_cases compatible : base = claimed.last + 1 ∧ verifiedFinal.getD genesis = claimed
  · have selected : verifiedFinal.getD genesis = actual := by simpa [compatible] using linked
    have same := selected.symm.trans compatible.2
    refine ⟨by simpa [same] using compatible.1, ?_⟩
    cases verifiedFinal with
    | none => exact Or.inr ⟨rfl, selected.symm⟩
    | some batch => exact Or.inl (congrArg some selected)
  · simp [compatible] at linked

structure SegmentOrigin where
  database : Nat
  feed : Nat
  segment : Nat
  base : Nat
  members : List Nat

structure FinalBatch (Digest : Type) where
  span : SignedSpan Digest
  plainRoot : Digest

def holdsFinal (verified : FinalBatch Digest → Prop) (held carried : Option (FinalBatch Digest))
    (endPoint : BatchEnd Digest) : Prop :=
  match held with
  | none => True
  | some batch => verified batch ∧ batch.span.after = endPoint ∧
      ∀ final, carried = some final → final = batch

structure RollAdmission [DecidableEq Digest] (verified : FinalBatch Digest → Prop)
    (quorumEnd : SegmentOrigin → BatchEnd Digest → Prop) (prior named : SegmentOrigin)
    (base : Nat) (genesis endPoint : BatchEnd Digest) (carried held : Option (FinalBatch Digest)) : Prop where
  namedPredecessor : named = prior
  segment : endPoint.segment = prior.segment
  finalVerified : ∀ batch, carried = some batch → verified batch ∧ prior.base ≤ batch.span.after.last
  endpoint : continues base endPoint genesis (carried.map fun batch => batch.span.after) = some endPoint
  quorum : quorumEnd prior endPoint
  heldFinal : holdsFinal verified held carried endPoint

theorem a_segment_roll_binds_the_named_predecessor_quorum_and_held_batch [DecidableEq Digest]
    {verified : FinalBatch Digest → Prop} {quorumEnd : SegmentOrigin → BatchEnd Digest → Prop}
    {prior named : SegmentOrigin} {base : Nat} {genesis endPoint : BatchEnd Digest}
    {carried held : Option (FinalBatch Digest)}
    (admission : RollAdmission verified quorumEnd prior named base genesis endPoint carried held) :
    named = prior ∧ endPoint.segment = prior.segment ∧ base = endPoint.last + 1 ∧
      quorumEnd prior endPoint ∧ holdsFinal verified held carried endPoint ∧
      ((carried = none ∧ endPoint = genesis) ∨ ∃ batch, carried = some batch ∧
        verified batch ∧ prior.base ≤ batch.span.after.last ∧ batch.span.after = endPoint) := by
  obtain ⟨baseAtEnd, endpoint⟩ := a_roll_continues_the_verified_final_seal_or_the_genesis admission.endpoint
  refine ⟨admission.namedPredecessor, admission.segment, baseAtEnd, admission.quorum, admission.heldFinal, ?_⟩
  cases carried with
  | none => exact Or.inl ⟨rfl, (endpoint.resolve_left (by simp)).2⟩
  | some batch =>
    have finalEnd : some batch.span.after = some endPoint := endpoint.resolve_right (by simp)
    obtain ⟨signed, inSegment⟩ := admission.finalVerified batch rfl
    exact Or.inr ⟨batch, rfl, signed, inSegment, Option.some.inj finalEnd⟩

theorem a_segment_roll_cannot_advance_past_a_held_batch [DecidableEq Digest]
    {verified : FinalBatch Digest → Prop} {quorumEnd : SegmentOrigin → BatchEnd Digest → Prop}
    {prior named : SegmentOrigin} {base : Nat} {genesis endPoint : BatchEnd Digest}
    {carried : Option (FinalBatch Digest)} {held : FinalBatch Digest}
    (behind : held.span.after.last < endPoint.last) :
    ¬ RollAdmission verified quorumEnd prior named base genesis endPoint carried (some held) := by
  intro admission
  have same := congrArg BatchEnd.last admission.heldFinal.2.1
  exact (Nat.ne_of_lt behind) same

def parkedContinuation (verified : FinalBatch Digest → Prop)
    (sealedCheckpoint : Nat → BatchEnd Digest → Prop) (priorHeader checkpointHeader base masking checkpointMasking : Nat)
    (endPoint : BatchEnd Digest) (held : Option (FinalBatch Digest)) : Prop :=
  checkpointHeader = priorHeader ∧ base = endPoint.last + 1 ∧
    sealedCheckpoint priorHeader endPoint ∧ checkpointMasking = masking ∧ holdsFinal verified held none endPoint

theorem a_parked_continuation_agrees_with_the_held_end_under_its_sealed_checkpoint
    {verified : FinalBatch Digest → Prop} {sealedCheckpoint : Nat → BatchEnd Digest → Prop}
    {priorHeader checkpointHeader base masking checkpointMasking : Nat} {endPoint : BatchEnd Digest}
    {held : FinalBatch Digest}
    (admission : parkedContinuation verified sealedCheckpoint priorHeader checkpointHeader base masking
      checkpointMasking endPoint (some held)) :
    checkpointHeader = priorHeader ∧ base = endPoint.last + 1 ∧ sealedCheckpoint priorHeader endPoint ∧
      checkpointMasking = masking ∧ verified held ∧ held.span.after = endPoint := by
  unfold parkedContinuation holdsFinal at admission
  obtain ⟨header, nextBase, sealed, mask, signed, same, _⟩ := admission
  exact ⟨header, nextBase, sealed, mask, signed, same⟩

def receiptSeal (position : Nat) (keeper pack : Nat → Option Evidence) : Option Evidence :=
  (keeper position).or (pack position)

theorem a_receipt_uses_its_original_seal_from_the_keeper_or_pack (position : Nat)
    (keeper pack : Nat → Option Evidence) (original : Evidence)
    (live : keeper position = none ∨ keeper position = some original)
    (kept : pack position = some original) : receiptSeal position keeper pack = some original := by
  rcases live with absent | present
  · simp [receiptSeal, absent, kept]
  · simp [receiptSeal, present]

structure FenceReply where
  keeper : Nat
  accepted : Nat
  chain : Nat
  deriving DecidableEq

structure FenceCheckpoint where
  database : Nat
  headerDatabase : Nat
  segment : Nat
  base : Nat
  baseChain : Nat
  through : Nat
  chain : Nat
  members : List Nat
  replies : List FenceReply
  sealed : Bool
  deriving DecidableEq

structure FenceCut where
  database : Nat
  epoch : Nat
  through : Nat
  chain : Nat
  deriving DecidableEq

structure ParkedFence where
  epoch : Nat
  checkpoint : FenceCheckpoint
  deriving DecidableEq

def fenceBound (cut : FenceCut) (parked : ParkedFence) : Prop :=
  cut.epoch ≠ 0 ∧ parked.epoch = cut.epoch ∧
  parked.checkpoint.database = cut.database ∧ parked.checkpoint.headerDatabase = parked.checkpoint.database ∧
  parked.checkpoint.through = cut.through ∧ parked.checkpoint.chain = cut.chain ∧
  parked.checkpoint.sealed = true

def fenceQuorum (trusted : Nat → FenceReply → Prop) (quorum : Nat) (cp : FenceCheckpoint) : Prop :=
  (cp.replies.map FenceReply.keeper).Nodup ∧ quorum ≤ cp.replies.length ∧
  cp.base - 1 ≤ cp.through ∧
  (cp.through = cp.base - 1 → cp.chain = cp.baseChain) ∧
  (cp.base - 1 < cp.through → ∃ reply ∈ cp.replies, reply.accepted = cp.through) ∧
  ∀ reply ∈ cp.replies, reply.keeper ∈ cp.members ∧ trusted cp.segment reply ∧
    cp.base - 1 ≤ reply.accepted ∧ reply.accepted ≤ cp.through ∧
    (reply.accepted = cp.base - 1 → reply.chain = cp.baseChain) ∧
    (reply.accepted = cp.through → reply.chain = cp.chain)

theorem an_empty_fence_has_distinct_trusted_members_at_the_certified_end
    {trusted : Nat → FenceReply → Prop} {quorum : Nat} {cp : FenceCheckpoint}
    (checked : fenceQuorum trusted quorum cp) (empty : cp.through < cp.base) :
    (cp.replies.map FenceReply.keeper).Nodup ∧ quorum ≤ cp.replies.length ∧
    cp.through = cp.base - 1 ∧ cp.chain = cp.baseChain ∧
    ∀ reply ∈ cp.replies, reply.keeper ∈ cp.members ∧ trusted cp.segment reply ∧
      reply.accepted = cp.through ∧ reply.chain = cp.chain := by
  obtain ⟨distinct, enough, floor, baseChain, _, replies⟩ := checked
  have atBase : cp.through = cp.base - 1 := by omega
  refine ⟨distinct, enough, atBase, baseChain atBase, ?_⟩
  intro reply member
  obtain ⟨belongs, signature, above, below, _, endChain⟩ := replies reply member
  have atEnd : reply.accepted = cp.through := by omega
  exact ⟨belongs, signature, atEnd, endChain atEnd⟩

inductive TerminalEvidence where
  | exact («seal» : Evidence)
  | fenceBacked (parked : ParkedFence)

def terminalFenceAdmitted (trusted : Nat → FenceReply → Prop) (quorum : Nat)
    (cut : FenceCut) (parked : ParkedFence) : Prop :=
  fenceBound cut parked ∧ 0 < cut.through ∧ cut.through < parked.checkpoint.base ∧
    fenceQuorum trusted quorum parked.checkpoint

def terminalEvidenceAdmitted (verifiedUnderGenesis : Evidence → Prop)
    (trusted : Nat → FenceReply → Prop) (quorum : Nat)
    (cut : FenceCut) (settledCheckpoint : Option FenceCheckpoint) : Option TerminalEvidence → Prop
  | none => False
  | some (.exact «seal») => custodyAdmitted verifiedUnderGenesis cut.through (some «seal»)
  | some (.fenceBacked parked) =>
      settledCheckpoint = some parked.checkpoint ∧ terminalFenceAdmitted trusted quorum cut parked

def keepTerminalEvidence (stored : Option TerminalEvidence) (parked : Option ParkedFence)
    (exactSeal : Option Evidence) : Option TerminalEvidence :=
  stored.or ((exactSeal.map TerminalEvidence.exact).or (parked.map TerminalEvidence.fenceBacked))

theorem a_new_terminal_fence_uses_the_parked_register
    (parked : Option ParkedFence) (exactSeal : Option Evidence) (kept : ParkedFence)
    (winner : keepTerminalEvidence none parked exactSeal = some (.fenceBacked kept)) :
    parked = some kept := by
  cases exactSeal with
  | some «seal» => simp [keepTerminalEvidence] at winner
  | none =>
    cases parked with
    | none => simp [keepTerminalEvidence] at winner
    | some registered =>
      have same : registered = kept := by simpa [keepTerminalEvidence] using winner
      exact congrArg some same

inductive TerminalRecovery where
  | deciding
  | sealed
  deriving DecidableEq

open Classical in
noncomputable def recoverTerminal (verifiedUnderGenesis : Evidence → Prop)
    (trusted : Nat → FenceReply → Prop) (quorum : Nat) (cut : FenceCut)
    (replayedEnd : Option Nat) (kept : Option TerminalEvidence)
    (settledCheckpoint : Option FenceCheckpoint) : TerminalRecovery :=
  if replayedEnd = some cut.through ∧
    (cut.through = 0 ∨ terminalEvidenceAdmitted verifiedUnderGenesis trusted quorum cut settledCheckpoint kept)
  then .sealed else .deciding

theorem terminal_recovery_requires_the_original_end_and_kept_evidence_at_a_positive_cut
    (verifiedUnderGenesis : Evidence → Prop) (trusted : Nat → FenceReply → Prop)
    (quorum : Nat) (cut : FenceCut) (replayedEnd : Option Nat)
    (kept : Option TerminalEvidence) (settledCheckpoint : Option FenceCheckpoint) :
    recoverTerminal verifiedUnderGenesis trusted quorum cut replayedEnd kept settledCheckpoint = .sealed ↔
      replayedEnd = some cut.through ∧
        (cut.through = 0 ∨ terminalEvidenceAdmitted verifiedUnderGenesis trusted quorum cut settledCheckpoint kept) := by
  classical
  by_cases ready : replayedEnd = some cut.through ∧
    (cut.through = 0 ∨ terminalEvidenceAdmitted verifiedUnderGenesis trusted quorum cut settledCheckpoint kept) <;>
    simp [recoverTerminal, ready]

theorem terminal_recovery_of_an_empty_log_needs_no_batch
    (verifiedUnderGenesis : Evidence → Prop) (trusted : Nat → FenceReply → Prop)
    (quorum : Nat) (cut : FenceCut) (empty : cut.through = 0) :
    recoverTerminal verifiedUnderGenesis trusted quorum cut (some cut.through) none none = .sealed := by
  simp [recoverTerminal, empty]

theorem terminal_recovery_without_kept_evidence_retries_a_positive_cut
    (verifiedUnderGenesis : Evidence → Prop) (trusted : Nat → FenceReply → Prop)
    (quorum : Nat) (cut : FenceCut) (positive : cut.through ≠ 0) (settled : Option FenceCheckpoint) :
    recoverTerminal verifiedUnderGenesis trusted quorum cut (some cut.through) none settled = .deciding := by
  simp [recoverTerminal, positive, terminalEvidenceAdmitted]

theorem terminal_recovery_with_a_kept_fence_verifies_the_settled_checkpoint
    {verifiedUnderGenesis : Evidence → Prop} {trusted : Nat → FenceReply → Prop}
    {quorum : Nat} {cut : FenceCut} {endAt : Option Nat} {parked : ParkedFence}
    {settled : Option FenceCheckpoint}
    (positive : cut.through ≠ 0)
    (sealed : recoverTerminal verifiedUnderGenesis trusted quorum cut endAt
      (some (.fenceBacked parked)) settled = .sealed) :
    endAt = some cut.through ∧ settled = some parked.checkpoint ∧
      terminalFenceAdmitted trusted quorum cut parked := by
  obtain ⟨checkedEnd, ready⟩ :=
    (terminal_recovery_requires_the_original_end_and_kept_evidence_at_a_positive_cut
      verifiedUnderGenesis trusted quorum cut endAt _ settled).mp sealed
  exact ⟨checkedEnd, ready.resolve_left positive⟩

theorem a_new_terminal_fence_settles_with_its_registered_quorum
    {verifiedUnderGenesis : Evidence → Prop} {trusted : Nat → FenceReply → Prop}
    {quorum : Nat} {cut : FenceCut} {endAt : Option Nat} {parked : ParkedFence}
    {settled : Option FenceCheckpoint} {registered : Option ParkedFence} {exactSeal : Option Evidence}
    (positive : cut.through ≠ 0)
    (kept : keepTerminalEvidence none registered exactSeal = some (.fenceBacked parked))
    (sealed : recoverTerminal verifiedUnderGenesis trusted quorum cut endAt
      (keepTerminalEvidence none registered exactSeal) settled = .sealed) :
    registered = some parked ∧ settled = some parked.checkpoint ∧ fenceBound cut parked ∧
      (parked.checkpoint.replies.map FenceReply.keeper).Nodup ∧ quorum ≤ parked.checkpoint.replies.length ∧
      ∀ reply ∈ parked.checkpoint.replies, reply.keeper ∈ parked.checkpoint.members ∧
        trusted parked.checkpoint.segment reply ∧ reply.accepted = cut.through ∧ reply.chain = cut.chain := by
  rw [kept] at sealed
  obtain ⟨_, same, bound, _, empty, checked⟩ :=
    terminal_recovery_with_a_kept_fence_verifies_the_settled_checkpoint positive sealed
  have ⟨_, _, _, _, through, chain, _⟩ := bound
  obtain ⟨distinct, enough, _, _, replies⟩ :=
    an_empty_fence_has_distinct_trusted_members_at_the_certified_end checked
      (by simpa only [through] using empty)
  refine ⟨a_new_terminal_fence_uses_the_parked_register registered exactSeal parked kept,
    same, bound, distinct, enough, ?_⟩
  intro reply member
  obtain ⟨belongs, signature, atEnd, endChain⟩ := replies reply member
  exact ⟨belongs, signature, atEnd.trans through, endChain.trans chain⟩

theorem terminal_recovery_at_another_end_stays_deciding
    (verifiedUnderGenesis : Evidence → Prop) (trusted : Nat → FenceReply → Prop)
    (quorum : Nat) (cut : FenceCut) (other : Nat) (kept : Option TerminalEvidence)
    (settled : Option FenceCheckpoint) (differentEnd : other ≠ cut.through) :
    recoverTerminal verifiedUnderGenesis trusted quorum cut (some other) kept settled = .deciding := by
  simp [recoverTerminal, differentEnd]

theorem terminal_recovery_with_a_bad_batch_signature_stays_deciding
    (verifiedUnderGenesis : Evidence → Prop) (trusted : Nat → FenceReply → Prop)
    (quorum : Nat) (cut : FenceCut) («seal» : Evidence)
    (positive : cut.through ≠ 0) (bad : ¬ verifiedUnderGenesis «seal») :
    recoverTerminal verifiedUnderGenesis trusted quorum cut (some cut.through)
      (some (.exact «seal»)) none = .deciding := by
  have unfit := a_custody_seal_with_a_bad_signature_is_refused verifiedUnderGenesis «seal» cut.through bad
  simp [recoverTerminal, positive, terminalEvidenceAdmitted, unfit]

def writerBatch : TerminalEvidence → Option Evidence
  | .exact «seal» => some «seal»
  | .fenceBacked _ => none

theorem a_fence_checkpoint_cannot_supply_a_writer_batch (parked : ParkedFence) :
    writerBatch (.fenceBacked parked) = none := rfl

theorem an_offline_terminal_fence_binds_the_receipt_to_its_certified_cut
    {trusted : Nat → FenceReply → Prop} {quorum cutDatabase : Nat}
    {decision : FenceCut} {parked : ParkedFence}
    (receiptDatabase : cutDatabase = decision.database)
    (accepted : terminalFenceAdmitted trusted quorum decision parked) :
    parked.checkpoint.database = cutDatabase ∧ parked.checkpoint.headerDatabase = cutDatabase ∧
      parked.epoch = decision.epoch ∧ parked.checkpoint.through = decision.through ∧
      parked.checkpoint.chain = decision.chain ∧ fenceQuorum trusted quorum parked.checkpoint := by
  obtain ⟨bound, _, _, certificate⟩ := accepted
  obtain ⟨_, epoch, database, header, through, chain, _⟩ := bound
  have scope := database.trans receiptDatabase.symm
  exact ⟨scope, header.trans scope, epoch, through, chain, certificate⟩

def parkedFenceAdmitted (trusted : Nat → FenceReply → Prop) (quorum version cutDatabase : Nat)
    (observed : FenceCut) (basis : Option FenceCheckpoint) (namesRoot : FenceCheckpoint → Prop)
    (parked : ParkedFence) : Prop :=
  cutDatabase = observed.database ∧ observed.epoch ≤ version ∧ fenceBound observed parked ∧
    basis = some parked.checkpoint ∧ namesRoot parked.checkpoint ∧ fenceQuorum trusted quorum parked.checkpoint

theorem an_offline_parked_fence_matches_its_observed_scope_cut_chain_and_basis
    {trusted : Nat → FenceReply → Prop} {quorum version cutDatabase : Nat}
    {observed : FenceCut} {basis : Option FenceCheckpoint} {namesRoot : FenceCheckpoint → Prop}
    {parked : ParkedFence} (accepted : parkedFenceAdmitted trusted quorum version cutDatabase
      observed basis namesRoot parked) :
    parked.checkpoint.database = cutDatabase ∧ parked.checkpoint.headerDatabase = cutDatabase ∧
      parked.epoch = observed.epoch ∧ parked.epoch ≤ version ∧ parked.checkpoint.through = observed.through ∧
      parked.checkpoint.chain = observed.chain ∧ basis = some parked.checkpoint ∧
      namesRoot parked.checkpoint ∧ writerBatch (.fenceBacked parked) = none := by
  obtain ⟨cutDb, withinVersion, bound, checkpoint, root, _⟩ := accepted
  obtain ⟨_, epoch, database, header, through, chain, _⟩ := bound
  have scope := database.trans cutDb.symm
  exact ⟨scope, header.trans scope, epoch, epoch.symm ▸ withinVersion, through, chain, checkpoint, root, rfl⟩

def terminalFenceAtVersion (trusted : Nat → FenceReply → Prop) (quorum version : Nat)
    (decision : FenceCut) (settled : Option FenceCheckpoint) (parked : ParkedFence) : Prop :=
  parked.epoch < version ∧ settled = some parked.checkpoint ∧ terminalFenceAdmitted trusted quorum decision parked

theorem an_ended_head_keeps_the_checkpoint_with_its_earlier_parked_epoch
    {trusted : Nat → FenceReply → Prop} {quorum version : Nat} {decision : FenceCut}
    {settled : Option FenceCheckpoint} {parked : ParkedFence}
    (accepted : terminalFenceAtVersion trusted quorum version decision settled parked) :
    parked.epoch ≠ 0 ∧ parked.epoch < version ∧ settled = some parked.checkpoint ∧
      parked.checkpoint.database = decision.database ∧ parked.checkpoint.through = decision.through ∧
      parked.checkpoint.chain = decision.chain := by
  obtain ⟨earlier, checkpoint, admitted⟩ := accepted
  obtain ⟨bound, _, _, _⟩ := admitted
  obtain ⟨nonzero, epoch, database, _, through, chain, _⟩ := bound
  exact ⟨epoch.symm ▸ nonzero, earlier, checkpoint, database, through, chain⟩

def replayKept (record : RTDB.Serve.Terminal.Record) (kept : Option TerminalEvidence) :
    Option (RTDB.Serve.Terminal.Decision × TerminalEvidence) :=
  (RTDB.Serve.Terminal.replay record).bind fun decision => kept.map fun evidence => (decision, evidence)

theorem a_terminal_register_replays_the_same_kept_evidence_after_drop
    (decision : RTDB.Serve.Terminal.Decision) (first : TerminalEvidence)
    (parked : Option ParkedFence) (otherSeal : Option Evidence) :
    replayKept (.dropped decision) (keepTerminalEvidence (some first) parked otherSeal) =
      replayKept (.sealed decision) (some first) := rfl

open RTDB.Serve.Terminal in
def scopedReceipt (authorized : String → Bool) (database : Nat) (asked : Decision)
    (register : Nat → Option ScopedRecord) (kept : Nat → Option TerminalEvidence) :
    Option (Decision × TerminalEvidence) := do
  let saved ← register database
  if authorized saved.scope.pool then
    (replayKept saved.state (kept database)).filter fun entry => decide (entry.1 = asked)
  else none

open RTDB.Serve.Terminal in
theorem a_matching_public_replay_after_drop_returns_the_original_evidence
    (scope : Scope) (decision : Decision) (authorized : String → Bool) (database : Nat)
    (beforeDrop afterDrop : Nat → Option ScopedRecord) (kept : Nat → Option TerminalEvidence)
    (evidence : TerminalEvidence)
    (sealed : beforeDrop database = some ⟨scope, .sealed decision⟩)
    (dropped : afterDrop database = some ⟨scope, .dropped decision⟩)
    (retained : kept database = some evidence) (allowed : authorized scope.pool = true) :
    scopedReceipt authorized database decision beforeDrop kept = some (decision, evidence) ∧
      scopedReceipt authorized database decision afterDrop kept = some (decision, evidence) := by
  simp [scopedReceipt, replayKept, sealed, dropped, retained, allowed, RTDB.Serve.Terminal.replay, Option.filter]

open RTDB.Serve.Terminal in
theorem replay_cannot_return_a_receipt_for_another_decision
    (scope : Scope) (decision asked : Decision) (authorized : String → Bool) (database : Nat)
    (register : Nat → Option ScopedRecord) (kept : Nat → Option TerminalEvidence)
    (recorded : register database = some ⟨scope, .dropped decision⟩) (other : decision ≠ asked) :
    scopedReceipt authorized database asked register kept = none := by
  cases currentEvidence : kept database <;>
    cases permitted : authorized scope.pool <;>
    simp [scopedReceipt, replayKept, recorded, RTDB.Serve.Terminal.replay, currentEvidence, permitted, other, Option.filter]

open RTDB.Serve.Terminal in
noncomputable def recoverSplit (verifiedUnderGenesis : Evidence → Prop)
    (trusted : Nat → FenceReply → Prop) (quorum : Nat) (cut : FenceCut)
    (decision : Decision) (head : Head) (kept : Option TerminalEvidence)
    (settledCheckpoint : Option FenceCheckpoint) : TerminalRecovery :=
  match decision.cause with
  | .successor _ => .deciding
  | .split _ _ =>
    if 0 < cut.through ∧ decision.position = cut.through ∧ decision.systemTime.isSome = true then
      recoverTerminal (fun «seal» => verifiedUnderGenesis «seal» ∧ «seal».genesisDatabase = cut.database)
        trusted quorum cut (matchedEnd decision head) kept settledCheckpoint
    else .deciding

open RTDB.Serve.Terminal in
theorem split_recovery_requires_a_matching_timed_end_and_verified_evidence
    {verifiedUnderGenesis : Evidence → Prop} {trusted : Nat → FenceReply → Prop}
    {quorum : Nat} {cut : FenceCut} {decision : Decision} {head : Head}
    {kept : Option TerminalEvidence} {settledCheckpoint : Option FenceCheckpoint}
    (sealed : recoverSplit verifiedUnderGenesis trusted quorum cut decision head kept settledCheckpoint = .sealed) :
    (∃ children digest, decision.cause = .split children digest) ∧
      0 < cut.through ∧ decision.position = cut.through ∧ decision.systemTime.isSome = true ∧
      matchedEnd decision head = some cut.through ∧
      terminalEvidenceAdmitted (fun «seal» => verifiedUnderGenesis «seal» ∧ «seal».genesisDatabase = cut.database)
        trusted quorum cut settledCheckpoint kept := by
  cases cause : decision.cause with
  | successor memo => simp [recoverSplit, cause] at sealed
  | split children digest =>
    by_cases timed : 0 < cut.through ∧ decision.position = cut.through ∧ decision.systemTime.isSome = true
    · have recovered : recoverTerminal
          (fun «seal» => verifiedUnderGenesis «seal» ∧ «seal».genesisDatabase = cut.database)
          trusted quorum cut (matchedEnd decision head) kept settledCheckpoint = .sealed := by
        simpa [recoverSplit, cause, timed] using sealed
      obtain ⟨bound, ready⟩ := (terminal_recovery_requires_the_original_end_and_kept_evidence_at_a_positive_cut
        _ trusted quorum cut _ kept settledCheckpoint).mp recovered
      exact ⟨⟨children, digest, rfl⟩, timed.1, timed.2.1, timed.2.2, bound,
        ready.resolve_left (Nat.ne_of_gt timed.1)⟩
    · simp [recoverSplit, cause, timed] at sealed

open RTDB.Serve.Terminal in
theorem a_split_receipt_replays_the_same_verified_positive_cut
    {verifiedUnderGenesis : Evidence → Prop} {trusted : Nat → FenceReply → Prop}
    {quorum : Nat} {cut : FenceCut} {decision : Decision} {head : Head}
    {kept : Option TerminalEvidence} {settledCheckpoint : Option FenceCheckpoint}
    (sealed : recoverSplit verifiedUnderGenesis trusted quorum cut decision head kept settledCheckpoint = .sealed) :
    ∃ evidence, kept = some evidence ∧
      replayKept (.sealed decision) kept = some (decision, evidence) ∧
      replayKept (.dropped decision) kept = some (decision, evidence) ∧
      match evidence with
      | .exact «seal» => «seal».genesisDatabase = cut.database ∧
          custodyAdmitted verifiedUnderGenesis cut.through (some «seal»)
      | .fenceBacked parked => settledCheckpoint = some parked.checkpoint ∧
          terminalFenceAdmitted trusted quorum cut parked := by
  obtain ⟨_, _, _, _, _, checked⟩ := split_recovery_requires_a_matching_timed_end_and_verified_evidence sealed
  cases kept with
  | none => exact False.elim checked
  | some evidence =>
    refine ⟨evidence, rfl, rfl, rfl, ?_⟩
    cases evidence with
    | exact «seal» =>
      obtain ⟨kind, ⟨signature, database⟩, span⟩ := checked
      exact ⟨database, kind, signature, span⟩
    | fenceBacked parked => exact checked

def hourMicros : Nat := 3600000000

theorem sweeping_a_complete_hour_only_removes_expired_receipts (hour stamp expiresBefore : Nat)
    (included : hour < expiresBefore / hourMicros) (inHour : stamp < (hour + 1) * hourMicros) :
    stamp < expiresBefore := by
  unfold hourMicros at *
  omega

theorem the_hour_containing_the_expiry_cut_is_not_swept (expiresBefore : Nat) :
    ¬ expiresBefore / hourMicros < expiresBefore / hourMicros := Nat.lt_irrefl _

end RTDB.Serve.SealEvidence
