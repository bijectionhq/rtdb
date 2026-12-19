import RTDB.System.Multi.Schedule
import RTDB.System.Multi.Restart

set_option autoImplicit false
set_option maxRecDepth 8192

/-!
# The chosen histories are schedules

`NativeHistory`, `NativePublication` and `Restart` follow two chosen histories through Logkeeper's ideal system: the
primary one (`NativeHistory.frames`: import, two decisions, a successor writer's nonempty boundary, six files and its
root publication, four later decisions) and the alternate one (`NativeHistory.alternate`: a successor publication whose
reply is lost, a takeover that replaces it, later decisions). Each is one run of `RTDB.System.Multi.Schedule` under
`Schedule.fixed`, so every `Schedule` law holds of it, and the ideal-system evidence those modules carry is evidence
about the same positions.

The embedding (`Primary.embedding`, `Alternate.embedding`) places every log entry of the run on the native frame at
the same index of `places`, in order, with the same kind; the native frames left unplaced are exactly the file and
sketch controls (`Kind.shape = none`) that `Schedule` does not model. A root's covered position maps through `places`
to the covered position of its native `rootPublish` frame (`Primary.covers`, `Alternate.covers`). `evidence` binds the
Logkeeper ideal system to the placed positions: the final ideal state is `Reachable`, each placed position holds the
record of its frame in the frame's segment, and the positions are `Committed`.

Phase 16's theorems keep their statements and proofs; this module adds the `Schedule` reading of them. Abstractions:
the import is a transaction; a successor writer (Logkeeper writers 2 and 3) is a `Schedule` claim of the image at its
boundary's cut (X-1: equal images are equal roots), all wall clocks are 0, and the takeover's opened image is the lost
publication's replayed image (`Alternate.taken_over`).
-/

namespace RTDB.System.Multi.Chosen

open Schedule (Entry Event Root W RS fixed exec init verify replay opened)
open NativeHistory (Frame Kind link seed)

/-- What `Schedule` keeps of an entry. -/
inductive Shape where
  | tx
  | cut
  | genesis
  | boundary
  | publish
  deriving DecidableEq, Repr

def shape : Entry → Shape
  | .tx => .tx
  | .cut => .cut
  | .genesis => .genesis
  | .boundary => .boundary
  | .publish _ => .publish

/-- The `Schedule` entry a native frame is, if `Schedule` models it: the import and every decision are transactions;
    file publications and dropped sketches are controls `Schedule` abstracts. -/
def kindShape : Kind → Option Shape
  | .imported | .authorization | .sibling | .terminal | .claim | .mark => some .tx
  | .boundary .. => some .boundary
  | .publish .. | .sketchesDropped => none
  | .rootPublish .. => some .publish

/-- The placed frames of a native history: position and `Schedule` shape, in log order. -/
def placed (frames : List Frame) : List (Nat × Shape) :=
  frames.filterMap fun f => (kindShape f.kind).map fun s => (f.lsn, s)

/-- The native position of the `Schedule` position `p` under `places` (position 0 is the empty prefix). -/
def place (places : List Nat) (p : Nat) : Option Nat :=
  if p = 0 then some 0 else places[p - 1]?

namespace Primary

/-- The image at 3 that the successor writer (Logkeeper writer 2) opens. -/
def opening : Root := ⟨3, 0, 3, 0⟩

/-- The predecessor's import and two decisions on segment 1. -/
def oldEvents : List Event := [.tx, .tx, .tx]

/-- The successor: claim, boundary cut at 4, root publication at 11, promotion, decisions at 12 to 15. -/
def liveEvents : List Event :=
  [.claim opening 0, .boundaryCut, .publish false, .promote opening, .tx, .tx, .tx, .tx]

def old : W := exec fixed init oldEvents
def live : W := exec fixed old liveEvents

/-- Native positions of `Schedule` positions 1 to 9. -/
def places : List Nat := [1, 2, 3, 4, 11, 12, 13, 14, 15]

theorem runs : Schedule.Reachable fixed live :=
  ⟨oldEvents ++ liveEvents, Schedule.exec_append fixed init oldEvents liveEvents⟩

/-- The embedding: the native frames `Schedule` models are exactly the entries of the run, in order, at `places`. -/
theorem embedding :
    placed NativeHistory.frames = places.zip ((old.log ++ live.log).map shape) ∧
      live.base = opened opening 0 true ∧ old.base = init.base := by
  refine ⟨rfl, rfl, rfl⟩

/-- The native frames left unplaced are the six file publications of the successor's boundary cut. -/
theorem elided :
    (NativeHistory.frames.filter fun f => !places.contains f.lsn).map (fun f => (f.lsn, kindShape f.kind)) =
      [(5, none), (6, none), (7, none), (8, none), (9, none), (10, none)] :=
  rfl

/-- The published root covers 3, the position its native `rootPublish` frame covers. -/
theorem covers :
    live.retained = [opening] ∧ place places opening.through = some 3 ∧
      (NativeHistory.atLsn 11).map Frame.kind = some (.rootPublish 3 43) :=
  ⟨rfl, rfl, rfl⟩

/-- Logkeeper ideal-system evidence at the placed positions: the final state is reachable, every placed position
    holds its frame's record in the frame's segment, and the run is committed through its last position. -/
theorem evidence {R : Type} (row : Nat → R) :
    _root_.Logkeeper.Ideal.Reachable link seed (NativeHistory.finalState row) ∧
      (places.filterMap NativeHistory.atLsn).map (fun f => (NativeHistory.finalState row).log f.segment f.lsn) =
        places.map row ∧
      _root_.Logkeeper.Ideal.Committed (NativeHistory.published row) 2 11 ∧
      _root_.Logkeeper.Ideal.Committed (NativeHistory.finalState row) 2 15 :=
  ⟨(NativeHistory.extension row).reachable (NativeHistory.reachable row), rfl,
    NativeHistory.published_committed row, (NativeHistory.dispatch row).2.1⟩

/-- `Schedule.replay_total` and `Schedule.opens_with_boundary` at both incarnations of the primary history. -/
theorem replays :
    replay verify old.base old.log = some old.rs ∧ replay verify live.base live.log = some live.rs ∧
      Schedule.opens live.base.owed live.log = true :=
  ⟨Schedule.replay_total ⟨oldEvents, rfl⟩, Schedule.replay_total runs, Schedule.opens_with_boundary runs⟩

/-- `NativePublication.won` at the `Schedule` level: the promoted root is registered, and no basis candidate is
    withheld or unregistered. -/
theorem published :
    opening ∈ live.register ∧ live.withheld = [] ∧
      ∀ x, x ∈ Schedule.Candidates live → x ∈ live.register :=
  ⟨(by decide), rfl, fun x hx => Schedule.basis_published runs hx (by
    have empty : live.withheld = [] := rfl
    simp [empty])⟩

/-- `Restart.reopened` at the `Schedule` level: a reader opening the published root at the same clock replays the
    successor's log to the successor's own fold. -/
theorem reopened : replay verify (opened opening 0 false) live.log = some live.rs :=
  rfl

end Primary

namespace Alternate

/-- The image at 2 that the first successor (Logkeeper writer 2) opens; its root publication at 11 names it. -/
def middle : Root := ⟨2, 0, 2, 0⟩

/-- The image at 11 that the takeover (Logkeeper writer 3) opens and replaces at 15. -/
def taken : Root := ⟨5, 0, 3, 0⟩

def firstEvents : List Event := [.tx, .tx]

/-- Claim, boundary cut at 3, a decision at 4, and the root publication at 11 whose reply is lost. -/
def middleEvents : List Event := [.claim middle 0, .boundaryCut, .tx, .lost false]

/-- Takeover, boundary cut at 12, root publication at 15, promotion, decisions at 16 to 19. -/
def liveEvents : List Event :=
  [.claim taken 0, .boundaryCut, .publish false, .promote taken, .tx, .tx, .tx, .tx]

def first : W := exec fixed init firstEvents
def lost : W := exec fixed first middleEvents
def live : W := exec fixed lost liveEvents

/-- Native positions of `Schedule` positions 1 to 11. -/
def places : List Nat := [1, 2, 3, 4, 11, 12, 15, 16, 17, 18, 19]

theorem lost_runs : Schedule.Reachable fixed lost :=
  ⟨firstEvents ++ middleEvents, Schedule.exec_append fixed init firstEvents middleEvents⟩

theorem runs : Schedule.Reachable fixed live :=
  ⟨firstEvents ++ middleEvents ++ liveEvents, by
    rw [Schedule.exec_append, Schedule.exec_append] <;> rfl⟩

theorem embedding :
    placed NativeHistory.alternate = places.zip ((first.log ++ lost.log ++ live.log).map shape) ∧
      lost.base = opened middle 0 true ∧ live.base = opened taken 0 true := by
  refine ⟨rfl, rfl, rfl⟩

/-- The unplaced native frames: six file publications of the first boundary cut and two of the takeover's. -/
theorem elided :
    (NativeHistory.alternate.filter fun f => !places.contains f.lsn).map (fun f => (f.lsn, kindShape f.kind)) =
      [(5, none), (6, none), (7, none), (8, none), (9, none), (10, none), (13, none), (14, none)] :=
  rfl

/-- Both roots cover the positions their native `rootPublish` frames cover: 2, and the lost publication at 11. -/
theorem covers :
    live.retained = [middle, taken] ∧ place places middle.through = some 2 ∧ place places taken.through = some 11 ∧
      (NativeHistory.alternateAt 11).map Frame.kind = some (.rootPublish 2 42) ∧
      (NativeHistory.alternateAt 15).map Frame.kind = some (.rootPublish 11 51) :=
  ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- Logkeeper evidence: the lost publication at 11 was committed (so it is `.lost`, not `.fault`), the takeover's
    replacement at 15 and the run through 19 are committed, and the final state is reachable. -/
theorem evidence {R : Type} (row : Nat → R) :
    _root_.Logkeeper.Ideal.Reachable link seed (NativeHistory.Alt.finalState row) ∧
      (places.filterMap NativeHistory.alternateAt).map
          (fun f => (NativeHistory.Alt.finalState row).log f.segment f.lsn) = places.map row ∧
      _root_.Logkeeper.Ideal.Committed (NativeHistory.Alt.published row) 2 11 ∧
      _root_.Logkeeper.Ideal.Committed (NativeHistory.Alt.applied row) 3 15 ∧
      _root_.Logkeeper.Ideal.Committed (NativeHistory.Alt.finalState row) 3 19 :=
  ⟨(NativeHistory.Alt.extension row).reachable (NativeHistory.Alt.reachable row), rfl,
    NativeHistory.Alt.published_committed row, NativeHistory.Alt.applied_committed row,
    (NativeHistory.Alt.dispatch row).2.1⟩

theorem replays :
    replay verify first.base first.log = some first.rs ∧ replay verify lost.base lost.log = some lost.rs ∧
      replay verify live.base live.log = some live.rs ∧
      Schedule.opens lost.base.owed lost.log = true ∧ Schedule.opens live.base.owed live.log = true :=
  ⟨Schedule.replay_total ⟨firstEvents, rfl⟩, Schedule.replay_total lost_runs, Schedule.replay_total runs,
    Schedule.opens_with_boundary lost_runs, Schedule.opens_with_boundary runs⟩

/-- The lost reply leaves the first successor recovering with its retry armed, its publication landed. -/
theorem recovering :
    lost.phase = .recovering ∧ lost.armed = true ∧ lost.retained = [middle] ∧ lost.rs.stored = some middle :=
  ⟨rfl, Schedule.recovering_armed lost_runs rfl, rfl, rfl⟩

/-- `Restart.alternate_reopened` and `Restart.interleaved` at the `Schedule` level: replaying the first successor's
    log from the lost publication's root reaches the image the takeover opens. -/
theorem taken_over :
    (replay verify (opened middle 0 false) lost.log).map RS.current = some taken :=
  rfl

/-- `NativePublication.takeover` at the `Schedule` level: the takeover withholds the lost publication's root with its
    own opening, promotion publishes only the replacement, and the lost root stays withheld, never registered. -/
theorem withheld :
    (exec fixed lost [.claim taken 0]).withheld = [taken, middle] ∧
      taken ∈ live.register ∧ middle ∉ live.register ∧ middle ∈ live.withheld ∧
      ∀ x, x ∈ Schedule.Candidates live → x ∈ live.register ∨ x ∈ live.withheld :=
  ⟨rfl, (by decide), (by decide), (by decide), fun _ hx => (Schedule.settled runs).withheld _ hx⟩

/-- `Restart.alternate_warm` at the `Schedule` level: a reader opening the replacement root replays the takeover's
    log to the takeover's own fold. -/
theorem reopened : replay verify (opened taken 0 false) live.log = some live.rs :=
  rfl

end Alternate

end RTDB.System.Multi.Chosen
