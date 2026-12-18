import RTDB.Log.Port
import Logkeeper.Composition
import Logkeeper.Ideal.Theorems

set_option autoImplicit false
set_option warningAsError true

namespace RTDB.Log.Logkeeper

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Ideal.Export (WriterFaithfulTenure)
open _root_.Logkeeper.Composition (AppendOp OperationAckBinding)

variable {K W R D X : Type} {H : D → R → D} {d0 : D} {s : Sys K W R X}

/-- The ideal system numbers committed records from one. -/
def view (s : Sys K W R X) (through floor : Nat) (retained : floor ≤ through) : View R :=
  ⟨List.ofFn (fun i : Fin through => history s (i.val + 1)), floor, by simpa⟩

@[simp] theorem view_head (through floor : Nat) (retained : floor ≤ through) :
    (view s through floor retained).head = through := by
  simp [view, View.head]

theorem view_grows {first last firstFloor lastFloor : Nat}
    (firstRetained : firstFloor ≤ first) (lastRetained : lastFloor ≤ last)
    (cuts : first ≤ last) (floors : firstFloor ≤ lastFloor) :
    (view s first firstFloor firstRetained).Grows (view s last lastFloor lastRetained) := by
  refine ⟨List.prefix_iff_getElem.mpr ⟨by simpa [view] using cuts, ?_⟩, floors⟩
  intro i hi
  simp [view]

/-- Successful reads observed in real-time order, with the log's retained floor at each read. -/
structure Reads (s : Sys K W R X) (last : Nat) where
  id : Fin (last + 1) → Nat
  invoked : Fin (last + 1) → Nat
  returned : Fin (last + 1) → Nat
  cut : Fin (last + 1) → Nat
  floor : Fin (last + 1) → Nat
  starts : ∀ i, s.inv (id i) = some (invoked i)
  answers : ∀ i, s.ans (id i) = some (cut i, returned i)
  ordered : ∀ {i j}, i < j → returned i < invoked j
  retained : ∀ i, floor i ≤ cut i
  floorMonotone : ∀ {i j}, i ≤ j → floor i ≤ floor j

private def observation (last i : Nat) : Fin (last + 1) :=
  ⟨min last i, Nat.lt_succ_of_le (Nat.min_le_left _ _)⟩

/-- After the final observation, the port keeps its final view. -/
def port [DecidableEq K] (injective : ChainInjective H) (reachable : Reachable H d0 s)
    {last : Nat} (reads : Reads s last) : Port R where
  view := fun i =>
    let seen := observation last i
    view s (reads.cut seen) (reads.floor seen) (reads.retained seen)
  grows := by
    intro i j ordered
    let first := observation last i
    let next := observation last j
    have order : first ≤ next := by
      change min last i ≤ min last j
      omega
    refine view_grows _ _ ?_ (reads.floorMonotone order)
    change reads.cut first ≤ reads.cut next
    rcases Nat.eq_or_lt_of_le (show first.val ≤ next.val from order) with equal | before
    · exact Nat.le_of_eq (congrArg reads.cut (Fin.ext equal))
    · exact t2iii_fresh_reads_monotone injective reachable
        (reads.answers first) (reads.answers next) (reads.starts next) (reads.ordered before)

def AckedBefore (s : Sys K W R X) (invoked position : Nat) : Prop :=
  ∃ segment atTime, AckedAt s segment position atTime ∧ atTime < invoked

def linearizableHead [DecidableEq K] (injective : ChainInjective H) (reachable : Reachable H d0 s)
    {read cut invoked returned floor : Nat} (started : s.inv read = some invoked)
    (answered : s.ans read = some (cut, returned)) (retained : floor ≤ cut) :
    RTDB.Log.Head R (AckedBefore s invoked) where
  view := view s cut floor retained
  covers := by
    rintro position ⟨segment, atTime, acked, before⟩
    rw [view_head]
    exact t2i_fresh_read_covers_acks injective reachable answered started acked before

/-- A page response carries a proof walk for every returned position up to its checkpoint. -/
structure VerifiedPage (H : D → R → D) (d0 : D) (s : Sys K W R X) where
  checkpoint : Checkpoint D R
  verified : checkpoint.Verified H d0 s
  after : Nat
  records : List R
  available : after + records.length ≤ checkpoint.through
  proofAt : ∀ (i : Nat) (inRange : i < records.length),
    ∃ (previous : D) (extension : Nat → R),
      extend H (H previous records[i]) extension (after + i + 1)
        (checkpoint.through - (after + i + 1)) = checkpoint.chain

def VerifiedPage.view (response : VerifiedPage H d0 s) (floor : Nat)
    (retained : floor ≤ response.after) : View R :=
  Logkeeper.view s response.checkpoint.through floor
    (Nat.le_trans retained (Nat.le_trans (Nat.le_add_right _ _) response.available))

def VerifiedPage.page (response : VerifiedPage H d0 s) {floor : Nat}
    (retained : floor ≤ response.after) : Page (response.view floor retained) where
  after := response.after
  through := response.after + response.records.length
  retained := retained
  ordered := Nat.le_add_right _ _
  available := by simpa [VerifiedPage.view] using response.available

theorem page_record_committed [DecidableEq K]
    (injective : ChainInjective H) (reachable : Reachable H d0 s)
    (response : VerifiedPage H d0 s) (i : Nat) (inRange : i < response.records.length) :
    history s (response.after + i + 1) = response.records[i] ∧
      (response.after + i + 1 ≤ s.frontier ∨
        ∃ segment, s.head = .hot segment ∧ Committed s segment (response.after + i + 1)) := by
  obtain ⟨previous, extension, walk⟩ := response.proofAt i inRange
  have available := response.available
  exact p1_proof_walk_sound injective reachable response.verified (by omega) (by omega)
    previous response.records[i] extension walk

theorem page_records [DecidableEq K]
    (injective : ChainInjective H) (reachable : Reachable H d0 s)
    (response : VerifiedPage H d0 s) {floor : Nat} (retained : floor ≤ response.after) :
    (response.page retained).records = response.records := by
  refine List.ext_getElem (by simp [page_length, VerifiedPage.page]) ?_
  intro i leftBound rightBound
  simpa [Page.records, VerifiedPage.page, VerifiedPage.view, view] using
    (page_record_committed injective reachable response i rightBound).1

/-- A single writer fact at the end of a group covers interior records of
that segment. Each member that accepted the end accepted those positions
too. The lower bound excludes positions belonging to an earlier segment. -/
theorem acknowledged_range_survives
    (injective : ChainInjective H) {before later : Sys Nat W R X}
    {tenure : WriterFaithfulTenure before} {op : AppendOp D}
    {syncTime : AppendOp D → Nat → Option Nat} {stepTime : Nat → Int} {fact : Fact Nat}
    (ack : OperationAckBinding H d0 before tenure op syncTime stepTime fact)
    {sent : Nat → R} (digest : chainTo H d0 sent op.pos = op.chainDigest)
    (run : Steps H d0 before later) (unlost : later.lost op.seg = none)
    {p : Nat} (localSlot : ack.gen.base ≤ p) (covered : p ≤ op.pos) :
    history later p = sent p := by
  obtain ⟨_, installed⟩ := ack.installed injective
  obtain ⟨gen, present, votes, quorum, accepted⟩ := ack.committed injective
  have committed : Committed before op.seg p :=
    ⟨gen, present, votes, quorum, fun k member vote =>
      Nat.le_trans covered (accepted k member vote)⟩
  have positive : 0 < p := Nat.le_trans
    (_root_.Logkeeper.Ideal.Export.gen_base_pos ack.trace.reachable ack.hasGen) localSlot
  have kept := effective_is_history injective ack.trace.reachable installed committed positive run unlost
  exact kept.trans (ack.content_unique injective digest p positive covered).symm

/-- A retained successor page can overlap only part of the acknowledged group.
The offset is relative to that page, even after the writer changes. -/
theorem acknowledged_range_on_successor_page
    (injective : ChainInjective H) {before later : Sys Nat W R X}
    {tenure : WriterFaithfulTenure before} {op : AppendOp D}
    {syncTime : AppendOp D → Nat → Option Nat} {stepTime : Nat → Int} {fact : Fact Nat}
    (ack : OperationAckBinding H d0 before tenure op syncTime stepTime fact)
    {sent : Nat → R} (digest : chainTo H d0 sent op.pos = op.chainDigest)
    (run : Steps H d0 before later) (unlost : later.lost op.seg = none)
    (response : VerifiedPage H d0 later) {floor : Nat} (retained : floor ≤ response.after)
    (i : Nat) (inside : i < response.records.length)
    (localSlot : ack.gen.base ≤ response.after + i + 1)
    (covered : response.after + i + 1 ≤ op.pos) :
    (response.page retained).records[i]? = some (sent (response.after + i + 1)) := by
  have reached := run.reachable ack.trace.reachable
  have kept := acknowledged_range_survives injective ack digest run unlost localSlot covered
  have returned := (page_record_committed injective reached response i inside).1
  rw [page_records injective reached response retained, List.getElem?_eq_getElem inside]
  exact congrArg some (returned.symm.trans kept)

/-- A later verified page covering an acknowledged operation returns the record
from the submitted prefix, even if a different writer now owns the head.
The operation fixes the digest and the original segment. A declared loss of
that segment is outside this guarantee. -/
theorem acknowledged_record_on_successor_page
    (injective : ChainInjective H) {before later : Sys Nat W R X}
    {tenure : WriterFaithfulTenure before} {op : AppendOp D}
    {syncTime : AppendOp D → Nat → Option Nat} {stepTime : Nat → Int} {fact : Fact Nat}
    (ack : OperationAckBinding H d0 before tenure op syncTime stepTime fact)
    {sent : Nat → R} (digest : chainTo H d0 sent op.pos = op.chainDigest)
    (run : Steps H d0 before later) (unlost : later.lost op.seg = none)
    (response : VerifiedPage H d0 later) {floor : Nat} (retained : floor ≤ response.after)
    (i : Nat) (inside : i < response.records.length) (slot : response.after + i + 1 = op.pos) :
    (response.page retained).records[i]? = some (sent op.pos) := by
  have readback := acknowledged_range_on_successor_page injective ack digest run unlost
    response retained i inside (by rw [slot]; exact ack.inRange) (Nat.le_of_eq slot)
  rw [slot] at readback
  exact readback

open _root_.Logkeeper.DurableTime (Answer ClockBounds DurableAt OnlineBounds holds)
open _root_.Logkeeper.Composition (FreshPostSyncRound effective_append_durable_round)
open _root_.Logkeeper.Ideal.Export (export_ideal_faithful)

/-- The *same* instant works for the entire acknowledged interval. The clock
round can come from the successor. The storage quorum and the operation
digest at every position still come from the original segment. -/
theorem acknowledged_range_before_cutoff
    (injective : ChainInjective H) {before : Sys Nat W R X}
    {tenure : WriterFaithfulTenure before} {op : AppendOp D}
    {syncTime : AppendOp D → Nat → Option Nat} {stepTime : Nat → Int} {fact : Fact Nat}
    (ack : OperationAckBinding H d0 before tenure op syncTime stepTime fact)
    {sent : Nat → R} (digest : chainTo H d0 sent op.pos = op.chainDigest)
    {members : List Nat} {answers : List Answer} {nonce f elapsed : Nat}
    {signedAt : Answer → Int} {bad : Nat → Bool} {policy : ClockBounds}
    {origin finished cutoff : Int} {bounds : OnlineBounds}
    (round : FreshPostSyncRound (stepTime fact.time) members answers nonce f elapsed
      signedAt bad policy origin finished bounds)
    (early : bounds.latestBeginUs < cutoff) (segOf : Nat → Nat) :
    ack.gen.members.Nodup ∧
    (∃ w, w < cutoff ∧ ∀ p, ack.gen.base ≤ p → p ≤ op.pos →
      DurableAt ack.gen.members (ack.opSyncedAt ⟨op.seg, p, chainTo H d0 sent p⟩)
        (ack.gen.members.length / 2 + 1) w) ∧
    (∀ later, Steps H d0 before later → later.lost op.seg = none →
      ∀ p, ack.gen.base ≤ p → p ≤ op.pos → history later p = sent p) ∧
    (∀ other, chainTo H d0 other op.pos = op.chainDigest → Agree other sent op.pos) ∧
    (export_ideal_faithful injective ack.trace.reachable tenure segOf).effective
      (tenure.writerKey ack.gen.writer) ack.tenure op.pos ∧
    bounds.policyFloor = policy ∧ bounds.bounds.Covers policy ∧
    (∀ a ∈ answers, bounds.bounds.Covers a.bounds) := by
  obtain ⟨distinct, ⟨w, lt, durable⟩, _, unique, effective, floorEq, covers, signed⟩ :=
    effective_append_durable_round injective ack round early segOf
  have same := unique sent digest
  refine ⟨distinct, ⟨w, lt, ?_⟩,
    fun _ run unlost _ lower upper =>
      acknowledged_range_survives injective ack digest run unlost lower upper,
    fun other eq => (unique other eq).trans same.symm, effective, floorEq, covers, signed⟩
  intro p lower upper
  rw [chainTo_congr H d0 (same.mono upper)]
  refine Nat.le_trans durable (List.countP_mono_left ?_)
  intro k _ held
  unfold holds at held ⊢
  cases last : ack.opSyncedAt op k with
  | none => simp [last] at held
  | some t =>
    have byTime : t ≤ w := by simpa [last] using held
    have lastSync : ack.opSyncedAt ⟨op.seg, op.pos, chainTo H d0 (before.log op.seg) op.pos⟩ k =
        some t := by
      rw [← ack.digestMatches]
      exact last
    obtain ⟨u, synced, earlier⟩ := ack.sync_monotone injective lower upper lastSync
    simp [synced, Int.le_trans earlier byTime]

theorem dropped_segment_covered [DecidableEq K]
    (injective : ChainInjective H) (reachable : Reachable H d0 s)
    {next : Sys K W R X} (step : Step H d0 s next) {segment : Nat}
    (kept : s.dropped segment = false) (dropped : next.dropped segment = true) :
    ∃ checkpoint : Checkpoint D R, checkpoint.Verified H d0 s ∧
      ∀ position, 0 < position → Committed s segment position →
        position ≤ checkpoint.through ∧ checkpoint.root position = s.log segment position := by
  obtain ⟨checkpoint, record, sealed, verified, covers⟩ := drop_requires_cover step kept dropped
  exact ⟨checkpoint, verified, fun _ positive committed =>
    drop_safe injective reachable sealed verified covers committed positive⟩

theorem logkeeper_view_sound [DecidableEq K]
    (injective : ChainInjective H) (reachable : Reachable H d0 s)
    (response : VerifiedPage H d0 s) {pageFloor : Nat} (pageRetained : pageFloor ≤ response.after)
    {read cut invoked returned headFloor : Nat} (started : s.inv read = some invoked)
    (answered : s.ans read = some (cut, returned)) (headRetained : headFloor ≤ cut) :
    (response.page pageRetained).records = response.records ∧
      ∀ position, AckedBefore s invoked position →
        position ≤ (linearizableHead injective reachable started answered headRetained).view.head :=
  ⟨page_records injective reachable response pageRetained,
    (linearizableHead injective reachable started answered headRetained).covers⟩

end RTDB.Log.Logkeeper
