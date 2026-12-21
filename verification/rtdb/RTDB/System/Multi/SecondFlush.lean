import RTDB.System.Multi.FlushSettlement
import RTDB.System.Multi.FrozenPredecessor
import RTDB.System.Multi.RootPublication
import RTDB.System.Multi.SuccessorRun

set_option autoImplicit false

namespace RTDB.System.Multi.SecondFlush

open RootPublication
open _root_.RTDB.Writer.RootLife (acceptsCoverage)
open _root_.Logkeeper.Ideal (BatchSeal Evidence)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

/-- Replay the retained opening, including its initial untimed control.
Unlike the illustrative RootPublication.two_cuts, six positions contain five timed batches.
The beacon projects the occupancy of coverage only. RootLife checks its reference. -/
def opening := FrozenPredecessor.installed.rs
def afterB := FrozenPredecessor.writer.rs
def afterTable := Schedule.absorb afterB (.file .batches)
def predecessor : Schedule.Root := ⟨opening.lsn, 0, opening.stamp, 0⟩
def afterRoot := Schedule.absorb afterTable (.publish predecessor)
def tip := Schedule.absorb afterRoot .beacon
def frozen := Schedule.absorb tip .cut
def successor : Schedule.Root := ⟨tip.lsn, 0, tip.stamp, 0⟩
def finished := Schedule.absorb
  (Schedule.absorb (Schedule.absorb frozen (.file .batches)) (.publish successor)) .beacon

theorem replay :
    Schedule.replay Schedule.verify opening
      [.boundary, .tx (.at .sibling 222), .file .batches, .publish predecessor, .beacon] =
        some tip ∧
    afterTable.cut = some ⟨6, opening.stamp, true⟩ ∧ afterRoot.cut = none ∧
    tip.stamp = ⟨6, 8, 222⟩ ∧ frozen.cut = some ⟨11, tip.stamp, false⟩ ∧
    Schedule.replay Schedule.verify tip [.cut, .file .batches, .publish successor, .beacon] =
      some finished ∧ finished = ⟨15, tip.stamp, 0, 0, none, some successor, false, false⟩ :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- Park bypasses the policy thresholds, but cannot create a completed live transaction.
In this timed singleton projection every dirty suffix has one completed timed row.
The result selects only a *new* Own, excluding resumption of an existing upload. -/
def beginCut (s : Schedule.RS) : Option Nat :=
  if s.cut.isNone && s.dirty then some (s.stamp.row + 40) else none

theorem active (s : Schedule.RS) (c : Schedule.Cut) (pending : s.cut = some c) :
    beginCut s = none := by simp [beginCut, pending]

theorem no_completion :
    beginCut afterB = none ∧ beginCut afterTable = none ∧
    beginCut tip = some 48 ∧ finished.stamp = tip.stamp ∧ beginCut finished = none :=
  ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- The append uses the held writer itself. The replay projection must agree at the lock,
and the old reservation no longer suffices after the append. -/
theorem locked (r : Reservation 2 11) (same : r.writer.rs = tip) :
    Schedule.Appends r.writer .cut ∧
    (Schedule.advance r.writer .cut).rs = frozen ∧
    ¬ Schedule.HeldPrefix (Schedule.advance r.writer .cut) r.window 2 2 r.appliedEpoch 11 (some 2) := by
  have allowed : Schedule.canAppend Schedule.fixed r.writer :=
    ⟨Schedule.seatPhase_serving r.held.1, Or.inl (by rw [same] <;> rfl)⟩
  have emits : Schedule.advance r.writer .cut = r.writer.emit .cut := by
    change Schedule.W.onFlush Schedule.fixed r.writer = _
    have guard : Schedule.canAppend Schedule.fixed r.writer ∧ r.writer.rs.cut = none ∧
        r.writer.rs.dirty = true := ⟨allowed, by rw [same] <;> rfl, by rw [same] <;> rfl⟩
    rw [Schedule.W.onFlush, ite_eq_left guard]
  have state : (Schedule.advance r.writer .cut).rs = frozen := by
    rw [emits]
    change Schedule.absorb r.writer.rs .cut = frozen
    rw [same] <;> rfl
  refine ⟨?_, state, ?_⟩
  · unfold Schedule.Appends
    rw [emits]
    exact ⟨rfl, rfl⟩
  · intro stale
    have atTip := stale.2.2.2.1
    rw [state] at atTip
    exact (by decide : (11 : Nat) ≠ 12) atTip

/-- RootCovered occupies a beacon in the recorder, without invoking the unrelated park handler.
Promotion is the successful observation branch. It consumes no additional position. -/
def published := Schedule.step Schedule.fixed
  (Schedule.step Schedule.fixed FrozenPredecessor.writer (.file .batches)) (.publish false)
def promoted := Schedule.step Schedule.fixed (published.emit .beacon) (.promote predecessor)
def reservation : Reservation 2 11 := FlushSettlement.reserve promoted 3 rfl rfl

theorem continuation :
    published.rs = afterRoot ∧ promoted.rs = tip ∧ promoted.register = predecessor :: published.register ∧
    Schedule.Appends promoted .cut ∧ (Schedule.advance promoted .cut).rs = frozen ∧
    ¬ Schedule.HeldPrefix (Schedule.advance promoted .cut) reservation.window 2 2 2 11 (some 2) :=
  ⟨rfl, rfl, rfl, locked reservation rfl⟩

/-- Last completed batch after the first file absorbed the predecessor.
The next three notes occupy the table, root and coverage positions. -/
def live := (((FrozenPredecessor.afterB.absorb 46).note 49).note 50).note 51

theorem completed :
    live.live = [(48, 222)] ∧ FrozenPredecessor.completed live = beginCut tip ∧
    FrozenPredecessor.frozen live ⟨tip.lsn, beginCut tip⟩ = [(48, 222)] ∧
    FrozenPredecessor.completed (live.absorb 48) = none :=
  ⟨rfl, rfl, rfl, rfl⟩

variable {R : Type} (row : Nat → R) (first data : R) (suffix : Nat → R)

def payload : Nat × BatchSeal (List R) :=
  (tip.stamp.row + 40, SuccessorRun.attested11 row first data suffix)

theorem frame :
    (tip.frame 2 11 .cut).map (Schedule.Frame.shift 40) =
      some ⟨2, 12, 52, .cut (payload row first data suffix).2.last
        (payload row first data suffix).1, 48, 222, 51, 222, 12⟩ := rfl

theorem seal_tip :
    let «seal» := (payload row first data suffix).2
    SuccessorRun.liveGen.base ≤ tip.lsn ∧ «seal».last = tip.lsn ∧
    (Evidence.committed 2 «seal»).Installed HistoryA.hash []
      (SuccessorRun.through11 row first data suffix) tip.lsn «seal».chain :=
  ⟨show 7 ≤ 11 by decide, rfl, SuccessorRun.installed11 row first data suffix⟩

/-- The signer attests a singleton after ten. A different predecessor can preserve
the physical end while changing the payload. This is a producer constraint only. -/
theorem singleton :
    let «seal» := (payload row first data suffix).2
    «seal».previousLast = 10 ∧ «seal».plainRoot = [suffix 11] ∧
    «seal».previous = suffix 10 :: suffix 9 :: (SuccessorRun.batchB row first data).chain ∧
    ({ «seal» with previousLast := 9 }).last = «seal».last ∧
    ({ «seal» with previousLast := 9 }) ≠ «seal» := by
  intro «seal»
  refine ⟨rfl, rfl, rfl, rfl, ?_⟩
  intro h
  exact (by decide : (9 : Nat) ≠ 10) (congrArg BatchSeal.previousLast h)

def book (a : Nat) (old : List R) (c : Checks) :=
  (boundary a).finish old ⟨0, NativePublication.empty (List R)⟩ c

/-- A returned register image or a fresh read of that image. No observation means
that this schedule cannot proceed. Rust clears the pending cut at RootPublish. -/
def observed (a ref : Nat) (read : Option (NativePublication.Tagged (List R))) :
    Option (List R × (Nat × BatchSeal (List R))) :=
  if acceptsCoverage ⟨6, a⟩ 10 11 ⟨6, a⟩ ref then
    read.bind fun image => ((image.value.roots 6).winner).bind fun winner =>
      (beginCut tip).map fun tx => (winner, tx, SuccessorRun.attested11 row first data suffix)
  else none

private theorem selectedSlot {D : Type} (p : Plan) (catalog : D) (prior image : NativePublication.Tagged D)
    (checks : Checks) (position : Nat) (accepted : checks.accepts = true)
    (made : image = p.finish catalog prior checks) (slot : p.id.through = position)
    (fresh : prior.value.epoch ≤ p.epoch) (free : (prior.value.roots p.id.through).winner = none)
    (ready : p.unrooted = none) (ordered : p.id.through ≤ p.start) :
    (image.value.roots position).winner = some catalog := by
  rw [made, ← slot, Plan.finish, ite_eq_left accepted]
  exact winner fresh free ready ordered

private theorem observedWinner (a : Nat) (old : List R) (image : NativePublication.Tagged (List R))
    (won : (image.value.roots 6).winner = some old) :
    observed row first data suffix a 10 (some image) = some (old, payload row first data suffix) := by
  have linked : acceptsCoverage ⟨6, a⟩ 10 11 ⟨6, a⟩ 10 = true := by
    simp [acceptsCoverage, RTDB.Writer.RootLife.precedes]
  rw [observed, ite_eq_left linked]
  simp only [Option.bind_some, won] <;> rfl

theorem selected (a : Nat) (old : List R) (c : Checks) (ok : c.accepts = true)
    (r : Reservation 2 11) :
    observed row first data suffix a 10 (some (book a old c)) =
      some (old, payload row first data suffix) ∧
    r.window.position = 12 ∧ ((book a old c).value.roots 6).winner = some old := by
  have won := selectedSlot (boundary a) old ⟨0, NativePublication.empty (List R)⟩
    (book a old c) c 6 ok rfl rfl (Nat.zero_le 2) rfl rfl (show 6 ≤ 8 by decide)
  exact ⟨observedWinner row first data suffix a old (book a old c) won, r.next, won⟩

theorem wrong_cover (a : Nat) (read : Option (NativePublication.Tagged (List R))) :
    observed row first data suffix a 9 read = none := by
  simp [observed, acceptsCoverage]

theorem lost_reply (a : Nat) (old : List R) (c : Checks) (ok : c.accepts = true)
    (r : Reservation 2 11) :
    observed row first data suffix a 10 none = none ∧
    ((book a old c).value.roots 6).winner = some old ∧
    observed row first data suffix a 10 (some (book a old c)) =
      some (old, payload row first data suffix) := by
  obtain ⟨read, _, won⟩ := selected row first data suffix a old c ok r
  exact ⟨by simp [observed], won, read⟩

end
end RTDB.System.Multi.SecondFlush
