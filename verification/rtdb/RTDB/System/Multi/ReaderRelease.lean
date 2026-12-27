import RTDB.Log.ReplayOrder
import RTDB.Reclaim.Native
import RTDB.Reclaim.ReaderDuty
import RTDB.System.Multi.ReaderCensus
import RTDB.System.Multi.RecoveredImage

set_option autoImplicit false

namespace RTDB.System.Multi.ReaderRelease

open RTDB.Log.ReplayOrder (afterTrim)

/-- The guarded subtraction in replay_order::after_trim is reached only for
a positive floor. An anchor at any other position requires a fresh open. -/
theorem checkpoint_decision (requested : Nat) (verify : Option Nat) (target floor : Nat) :
    afterTrim requested verify target floor =
      if floor ≤ requested then .unavailable
      else if target < floor - 1 then .unavailable
      else if requested = floor - 1 ∧ verify = some (floor - 1) then .retainPrefix
      else .restart := by
  by_cases stale : floor ≤ requested
  · have ne : floor ≠ requested + 1 := by omega
    simp [afterTrim, stale, ne, Nat.not_lt_of_ge stale]
  have progress : requested < floor := by omega
  by_cases short : target < floor - 1
  · have impossible : ¬ (requested ≤ target ∧ floor = requested + 1) := by omega
    simp [afterTrim, stale, short, impossible, Nat.not_le_of_lt short]
  have enough : floor - 1 ≤ target := by omega
  by_cases same : requested = floor - 1
  · have next : floor = requested + 1 := by omega
    have fits : requested ≤ target := by omega
    unfold afterTrim
    rw [ite_eq_right stale, ite_eq_right short, ite_eq_left (show requested < floor ∧ floor - 1 ≤ target from ⟨progress, enough⟩)]
    rw [← same]
    simp [fits, next]
  · have ne : floor ≠ requested + 1 := by omega
    simp [afterTrim, stale, short, same, ne, progress, enough]


open RTDB.Reclaim RTDB.Reclaim.Replacement
open _root_.Logkeeper.Ideal _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootRef)
open RecoveredImage

noncomputable section

variable {prior cut head : Nat}

/-- A release races a replica close. Remove exactly the observed ID in each
census, retaining all other reachability, including indirect dependencies. -/
theorem eligible_iff {s : Reclaim.State} {owner : Core.Incarnation} {id : Nat}
    (valid : s.inv) (held : ReaderDuty.Due s id owner prior) (within : cut ≤ s.head)
    (replica : ReplicaTrimAdmission.State Nat) (slot : Nat) :
    let t := { s with released := put id (some .released) s.released }
    let closed := ReplicaTrimAdmission.setHold replica slot none
    Reclaim.apply s none (.release id .released) = .ok t ∧
    ReplicaTrimAdmission.Step replica closed ∧
    ((cut ≤ trimBound t ∧ ReplicaTrimAdmission.mayAuthorize closed cut) ↔
      (∀ p, 0 < p → p ≤ cut → ¬ Reach s.edges (ReaderDuty.remaining s id) (.pos p)) ∧
      ∀ j n, j ≠ slot → replica.held j = some n → cut ≤ n) := by
  intro t closed
  have leave := ReaderDuty.discharge valid held
  refine ⟨leave, .release _ _, and_congr (ReaderDuty.residual held leave within) ?_⟩
  constructor
  · intro ok j n other live
    exact ok j n (by simpa [closed, ReplicaTrimAdmission.setHold, other] using live)
  · intro ok j n live
    by_cases same : j = slot
    · simp [closed, ReplicaTrimAdmission.setHold, same] at live
    · exact ok j n same (by simpa [closed, ReplicaTrimAdmission.setHold, same] using live)

/-- No administrative event drains the outstanding IO. The final drop
consumes the closed slot but leaves its ID spent. -/
def Drained (row : Native.LocalObservation) : Prop :=
    let slot := row.slot.sequence
    let pending := [Native.LocalEdit.event slot row.edit, .beginIO slot, .closeLocal slot]
    let done := pending ++ [.drainIO slot, .dropLocal slot]
    Reclaim.Exec.Observations.replay (pending ++ [.dropLocal slot]) = none ∧
    Reclaim.Exec.Observations.replay (pending ++ [.beginIO slot]) = none ∧
    Reclaim.Exec.Observations.replay done = some { usedSlots := [1] } ∧
    Reclaim.Exec.Observations.replay (done ++ [.admitLocal slot]) = none ∧
    Reclaim.Exec.Observations.replay (done ++ [.admitLocal 2]) =
      some { slots := [⟨2, 0, false⟩], usedSlots := [2, 1] }

theorem local_drain (owner : Core.Incarnation) (prior : Nat) :
    Drained (Native.ReaderSession.admission owner prior) :=
  ⟨rfl, rfl, rfl, rfl, rfl⟩

variable {W B D X V A : Type} {H : ChainHash D B} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X}
  {line : Log.Logkeeper.Timeline H d0 key states} {src : Source B V A}
  {store : Store A D} {i : Nat} {s : Image A} {ref : RootRef Nat D}

/-- Single-image projection. The placement owner supplies the naming map.
The publication and opening are indices, so a receipt for a different
catalog cannot be passed to the consumer at the same numerical cut. -/
structure Released (pub : Published line src store i cut s ref) (read : Opened store ref)
    (name : Nat → Nat → D → Core.ObjectName) (prior head : Nat) : Prop where
  advance : prior < cut
  applied : cut ≤ head
  won : (store.register src.db cut).winner = some read.fetched.bytes.catalog
  pages : read.pages = writePages s
  lineage : Native.ReaderSession.Lineage (name src.db cut read.fetched.bytes.catalog).incarnation
    prior cut head
  drainedIO : Drained (Native.ReaderSession.admission
    (name src.db cut read.fetched.bytes.catalog).incarnation prior)
  handoff : Handoff (name src.db cut read.fetched.bytes.catalog) prior cut head
  clear :
    let before := pinned (name src.db cut read.fetched.bytes.catalog) prior cut head
    (∀ p, 0 < p → p ≤ cut → ¬ Reach before.edges (ReaderDuty.remaining before 1) (.pos p)) ∧
    ∀ j n, j ≠ 1 → (waiting prior cut).held j = some n → cut ≤ n

theorem winner (pub : Published line src store i cut s ref) (binding : Binding store)
    (read : Opened store ref) (name : Nat → Nat → D → Core.ObjectName)
    (advance : prior < cut) (applied : cut ≤ head) : Released pub read name prior head := by
  let image := name src.db cut read.fetched.bytes.catalog
  have path := Replacement.handoff image prior cut head advance applied
  have due : ReaderDuty.Due (pinned image prior cut head) 1 image.incarnation prior :=
    ⟨rfl, rfl, rfl⟩
  have gate := eligible_iff (apply_sound path.retain).1 due (cut := cut) applied
    (waiting prior cut) 1
  refine ⟨advance, applied, pub.winner binding read, (pub.toProtected.selected binding read).2.1,
    Native.ReaderSession.lineage _ advance applied, local_drain _ _, path,
    gate.2.2.mp ⟨Nat.le_of_eq path.releasedBound.symm, ?_⟩⟩
  intro j n live
  by_cases same : j = 1 <;>
    simp [waiting, ReplicaTrimAdmission.setHold, predecessor, same] at live

variable {pub : Published line src store i cut s ref} {read : Opened store ref}
  {name : Nat → Nat → D → Core.ObjectName}

/-- The writer can fail before or after either release. A graph receipt
alone leaves the replica veto intact, and a replica close alone leaves the
graph veto intact. Both offsets are inclusive. -/
theorem Released.windows (receipt : Released pub read name prior head) :
    let image := name src.db cut read.fetched.bytes.catalog
    let before := pinned image prior cut head
    let after := drained image prior cut head
    let permits := fun (g : Reclaim.State) (r : ReplicaTrimAdmission.State Nat) (k : Nat) =>
      k ≤ trimBound g ∧ ReplicaTrimAdmission.mayAuthorize r k
    Reclaim.apply before none (.install 2) = .ok (ReaderDuty.seat before 2) ∧
    ReaderDuty.Due (ReaderDuty.seat before 2) 1 image.incarnation prior ∧
    Reclaim.apply (ReaderDuty.seat before 2) none (.release 1 .released) =
      .ok (ReaderDuty.seat after 2) ∧
    Reclaim.apply after none (.install 2) = .ok (ReaderDuty.seat after 2) ∧
    (∀ k, permits before (unpinned prior cut) k ↔ k ≤ prior) ∧
    (∀ k, permits after (waiting prior cut) k ↔ k ≤ prior) ∧
    (∀ k, permits after (unpinned prior cut) k ↔ k ≤ cut) ∧
    (authorized prior cut).floor = prior ∧
    ¬ ReplicaTrimAdmission.mayAcquire (authorized prior cut) prior ∧
    (finished prior cut).floor = cut := by
  intro image before after permits
  have path := receipt.handoff
  have due : ReaderDuty.Due before 1 image.incarnation prior := ⟨rfl, rfl, rfl⟩
  obtain ⟨move, kept, leave, moved, _⟩ :=
    ReaderDuty.turnover (old := 1) (next := 2) (apply_sound path.retain).1 due rfl (by decide)
  have empty : ∀ k, ReplicaTrimAdmission.mayAuthorize (unpinned prior cut) k := by
    intro k j n live
    by_cases same : j = 1 <;>
      simp [unpinned, waiting, ReplicaTrimAdmission.setHold, predecessor, same] at live
  have safe := ReplicaTrimAdmission.reachable_admission_is_safe path.waitingReach
  refine ⟨move, kept, leave, moved, ?_, ?_, ?_, rfl, Nat.not_le_of_lt receipt.advance, path.floor⟩
  · intro k
    exact ⟨fun h => Nat.le_trans h.1 (Nat.le_of_eq path.heldBound),
      fun h => ⟨Nat.le_trans h (Nat.le_of_eq path.heldBound.symm), empty k⟩⟩
  · intro k
    exact ⟨fun h => h.2 1 prior rfl, fun h =>
      ⟨Nat.le_trans (Nat.le_of_lt (Nat.lt_of_le_of_lt h receipt.advance))
          (Nat.le_of_eq path.releasedBound.symm),
        fun j n live => Nat.le_trans h (safe.2.2 j n live)⟩⟩
  · intro k
    exact ⟨fun h => Nat.le_trans h.1 (Nat.le_of_eq path.releasedBound),
      fun h => ⟨Nat.le_trans h (Nat.le_of_eq path.releasedBound.symm), empty k⟩⟩

/-- An independent reservation acquired before release survives on the same
image. Its next record must still be readable. -/
theorem Released.delayed (receipt : Released pub read name prior head) :
    let image := name src.db cut read.fetched.bytes.catalog
    ∃ both after, Reclaim.apply (pinned image prior cut head) (some 1)
        (.retain (.hold 3) 3 (replayTarget prior)) = .ok both ∧
      Reclaim.apply both none (.release 1 .released) = .ok after ∧
      after.live 3 ⟨.hold 3, replayTarget prior⟩ ∧ ¬ cut ≤ trimBound after := by
  intro image
  obtain ⟨both, after, take, leave, _, live, bound⟩ :=
    overlapping_hold receipt.handoff receipt.advance receipt.applied
  exact ⟨both, after, take, leave, live,
    fun h => Nat.not_le_of_lt receipt.advance (Nat.le_trans h (Nat.le_of_eq bound))⟩

/-- After completion the old offset refuses. A different session can open
the winner and exactly its suffix. An unverified anchor forces restart
even at the cut where a verified anchor can retain the prefix. -/
theorem Released.reacquire (receipt : Released pub read name prior head)
    (fresh : Core.Incarnation)
    (distinct : fresh ≠ (name src.db cut read.fetched.bytes.catalog).incarnation) :
    let image := name src.db cut read.fetched.bytes.catalog
    let base := installed image prior cut head
    Reclaim.apply base none (.retain (.session fresh) 2 (replayTarget prior)) = .error .belowFloor ∧
    afterTrim prior (some prior) head (cut + 1) = .restart ∧
    afterTrim cut none head (cut + 1) = .restart ∧
    afterTrim cut (some cut) head (cut + 1) = .retainPrefix ∧
    ∃ next, Reclaim.apply base none (.retain (.session fresh) 2 (replayTarget cut)) = .ok next ∧
      ReaderDuty.Due next 2 fresh cut ∧ ¬ ReaderDuty.Due next 2 image.incarnation cut ∧
      next.reach (.obj image) ∧ (∀ p, cut < p → p ≤ head → next.reach (.pos p)) ∧
      ∀ p, 0 < p → p ≤ cut → ¬ next.reach (.pos p) := by
  intro image base
  obtain ⟨_, _, _, _, stale, next, take, _, _, floor, live, obj, _, tail⟩ :=
    receipt.handoff.successor receipt.advance fresh
  refine ⟨stale, ?_, ?_, ?_, next, take, live, fun other =>
    distinct (ReaderDuty.identity (show ReaderDuty.Due next 2 fresh cut from live) other).1, obj, tail, ?_⟩
  · rw [checkpoint_decision, ite_eq_right (Nat.not_le_of_lt (Nat.lt_succ_of_lt receipt.advance))]
    have applied := receipt.applied
    have advance := receipt.advance
    rw [ite_eq_right (by omega), ite_eq_right (fun h => by have eq := h.1; omega)]
  · simp [afterTrim, receipt.applied]
  · simp [afterTrim, receipt.applied]
  · intro p pos hi
    exact (apply_sound take).1.2.1 p pos (Nat.le_trans hi (Nat.le_of_eq floor.symm))

/-- The complete reader census on the winner's own image: the old reader at
the predecessor, a writer hold from `mid` and a fresh session at the cut. `old`
retained the checkpoint and `writer` succeeded it. A receipt fixes neither. -/
def Released.shape (receipt : Released pub read name prior head) (fresh : Core.Incarnation)
    (mid : Nat) (early : prior ≤ mid) (late : mid < cut) (old writer : Reclaim.Epoch)
    (succeeds : old < writer) : ReaderCensus.Shape :=
  ⟨name src.db cut read.fetched.bytes.catalog, fresh, prior, mid, cut, head, old, writer, early,
    late, receipt.applied, succeeds⟩

/-- Handover on the published winner. The census starts from exactly the
handoff this receipt carries, at the epochs of the two writers. Its
bounds move from the predecessor through `mid` to the cut, the hold-first order
moves nothing, and the successor census keeps only the recovery basis and the
fresh reader at floor `cut`. Past the cut only a further rotation lifts the veto. -/
theorem Released.census (receipt : Released pub read name prior head) (fresh : Core.Incarnation)
    (mid : Nat) (early : prior ≤ mid) (late : mid < cut)
    (old writer : Reclaim.Epoch) (succeeds : old < writer) :
    let c := receipt.shape fresh mid early late old writer succeeds
    let image := name src.db cut read.fetched.bytes.catalog
    ReaderCensus.heldGraph c = ReaderDuty.seat (pinned image prior cut head) writer ∧
    Reclaim.apply (ReaderDuty.seat (pinned image prior cut head) old) none (.install writer) =
      .ok (ReaderCensus.heldGraph c) ∧
    Reclaim.apply (ReaderCensus.heldGraph c) (some old) (.retain (.hold 3) 3 (replayTarget mid)) =
      .error .notInstalled ∧
    Reclaim.apply (ReaderCensus.heldGraph c) (some writer) (.retain (.hold 3) 3 (replayTarget mid)) =
      .ok (ReaderCensus.withHold c) ∧
    Reclaim.apply (ReaderCensus.withHold c) none (.retain (.session fresh) 4 (replayTarget cut)) =
      .ok (ReaderCensus.census c) ∧
    trimBound (ReaderCensus.census c) = prior ∧
    trimBound (ReaderCensus.holdLeft c) = prior ∧
    trimBound (ReaderCensus.oldLeft c) = mid ∧
    trimBound (ReaderCensus.vacated c) = cut ∧
    (∀ j r, (ReaderCensus.successor c).live j r ↔
      (j = 0 ∧ r = recoveryRoot image cut) ∨ (j = 4 ∧ r = ⟨.session fresh, replayTarget cut⟩)) ∧
    (ReaderCensus.successor c).floor = cut ∧
    (cut < head → ¬ TrimSafe (ReaderCensus.successor c) (cut + 1)) := by
  intro c image
  exact ⟨rfl, (ReaderCensus.path c).transfer, ReaderCensus.stale_grant c,
    ReaderCensus.enter_hold c, ReaderCensus.enter_new c, ReaderCensus.census_bound c,
    ReaderCensus.hold_left_bound c, ReaderCensus.old_left_bound c, ReaderCensus.vacated_bound c,
    ReaderCensus.successor_live_iff c, rfl, ReaderCensus.further c⟩

end
end RTDB.System.Multi.ReaderRelease
