import RTDB.System.Multi.NativeHistory

set_option autoImplicit false

namespace RTDB.System.Multi.RootPublication

open _root_.RTDB.Writer.RootLife
open NativePublication (Tagged Proposal write cas)
open RecoveredImage

noncomputable section

/-- One database, a fresh cut and a contiguous table group.
The writer can serve after a boundary cut, so start need not equal through + 1.
The table and puncture lists are in append order. -/
structure Plan where
  id : RootId
  epoch : Nat
  start : Nat
  tables : List Nat
  punctures : List Nat
  unrooted : Option Nat

def Plan.publishAt (p : Plan) := p.start + p.tables.length + 1

def Plan.endAt (p : Plan) :=
  p.publishAt + p.punctures.length + (if p.unrooted.isNone then 1 else 0)

/-- RootLife projection only. Other sections still occupy physical positions. -/
def Plan.observations (p : Plan) : List Observation :=
  .publish p.id p.publishAt ::
    (if p.unrooted.isNone then [.cover p.id p.publishAt p.endAt] else [])

def Plan.closed (p : Plan) := project (replay p.id {} p.observations)

theorem covered_iff (p : Plan) (ordered : p.id.through ≤ p.start) :
    p.closed = true ↔ p.unrooted = none := by
  have before : p.id.through < p.publishAt := by unfold Plan.publishAt; omega
  have first : observe p.id {} (.publish p.id p.publishAt) =
      ⟨some p.publishAt, none, none⟩ := by simp [observe, before]
  cases h : p.unrooted with
  | none =>
    have later : p.publishAt < p.endAt := by
      unfold Plan.endAt
      rw [h]
      change p.publishAt < p.publishAt + p.punctures.length + 1
      omega
    have accepted := (coverage_exact p.id p.id p.publishAt p.publishAt p.endAt).2
      ⟨before, rfl, rfl, later⟩
    simp [Plan.closed, replay, Plan.observations, h, first, accepted]
  | some mark =>
    simp [Plan.closed, replay, Plan.observations, h, first, project, observe, before]

variable {D : Type}

/-- Retain birth and the sealed predecessor at six in this history.
Only the target slot is used below. No seal has installed a winner there. -/
def Plan.pending (p : Plan) (catalog : D) (prior : Tagged D) : Tagged D :=
  write prior p.epoch (.hot [0, 6, p.id.through] .absent (some (p.id.through, catalog)))

def Plan.registered (p : Plan) (catalog : D) (prior : Tagged D) : Tagged D :=
  let point := (p.id.through, catalog)
  let proposal := if p.closed then Proposal.covered point else .withheld point
  write (p.pending catalog prior) p.epoch (.hot [0, 6, p.id.through] proposal none)

variable {p : Plan} {catalog : D} {prior : Tagged D}

theorem staged (fresh : prior.value.epoch ≤ p.epoch) :
    let slot := ((p.pending catalog prior).value.roots p.id.through)
    slot.protects catalog ∧ slot.winner = (prior.value.roots p.id.through).winner := by
  simp [Plan.pending, write, cas, Nat.not_lt.mpr fresh, NativePublication.Inventory.edit,
    NativePublication.Inventory.hot, NativePublication.Inventory.stage,
    NativePublication.Inventory.propose, NativePublication.Inventory.add,
    NativePublication.Inventory.select, Register.add, Register.protects]

theorem projection (fresh : prior.value.epoch ≤ p.epoch) :
    ((p.registered catalog prior).value.roots p.id.through).winner =
      (if p.closed then (prior.value.roots p.id.through).winner.orElse (fun _ => some catalog)
       else (prior.value.roots p.id.through).winner) := by
  have epoch : (p.pending catalog prior).value.epoch = p.epoch := by
    simp [Plan.pending, write, cas, Nat.not_lt.mpr fresh, NativePublication.Inventory.edit]
  have pendingWinner := (staged (catalog := catalog) fresh).2
  cases h : p.closed <;>
    simp [Plan.registered, h, write, cas, epoch, NativePublication.Inventory.edit,
      NativePublication.Inventory.hot, NativePublication.Inventory.stage,
      NativePublication.Inventory.propose, NativePublication.Inventory.add,
      NativePublication.Inventory.select, Register.add, pendingWinner]

theorem winner (fresh : prior.value.epoch ≤ p.epoch)
    (free : (prior.value.roots p.id.through).winner = none)
    (ready : p.unrooted = none) (ordered : p.id.through ≤ p.start) :
    ((p.registered catalog prior).value.roots p.id.through).winner = some catalog := by
  rw [projection fresh, (covered_iff p ordered).2 ready, free]
  rfl

theorem withheld (fresh : prior.value.epoch ≤ p.epoch)
    (owed : p.unrooted ≠ none) (ordered : p.id.through ≤ p.start) :
    ((p.registered catalog prior).value.roots p.id.through).winner =
      (prior.value.roots p.id.through).winner := by
  rw [projection fresh, if_neg (mt (covered_iff p ordered).1 owed)]

theorem incumbent (fresh : prior.value.epoch ≤ p.epoch) {other : D}
    (won : (prior.value.roots p.id.through).winner = some other) :
    ((p.registered catalog prior).value.roots p.id.through).winner = some other := by
  rw [projection fresh, won]
  cases p.closed <;> rfl

/-- One-table projection. The boundary at seven remains open across B at eight.
Its own coverage is the tip sealed by the next cut. -/
def boundary (digest : Nat) : Plan := ⟨⟨6, digest⟩, 2, 8, [1], [], none⟩

def single (digest : Nat) : Plan := ⟨⟨11, digest⟩, 2, 12, [1], [], none⟩

def quiet (digest table : Nat) : Plan :=
  ⟨⟨13, digest⟩, 2, 14, [0, 1, table], [], none⟩

/-- Both edits run in the same inventory. Losing the second response cannot
erase the predecessor slot that the retirement scan will have to reread. -/
def pair (a b : Nat) (old current : D) : Tagged D :=
  (single b).registered current
    ((boundary a).registered old ⟨0, NativePublication.empty D⟩)

theorem both_slots (a b : Nat) (old current : D) :
    ((pair a b old current).value.roots 6).winner = some old ∧
    ((pair a b old current).value.roots 11).winner = some current ∧
    (pair a b old current).tag = 4 := by
  have first : (boundary a).closed = true := (covered_iff (boundary a) (by decide : 6 ≤ 8)).2 rfl
  have second : (single b).closed = true := (covered_iff (single b) (by decide : 11 ≤ 12)).2 rfl
  unfold pair Plan.registered
  rw [first, second]
  exact ⟨rfl, rfl, rfl⟩

theorem positions (a b : Nat) :
    (boundary a).publishAt = 10 ∧ (boundary a).endAt = (single b).id.through ∧
    (single b).start = (boundary a).endAt + 1 ∧
    (single b).publishAt = 14 ∧ (single b).endAt = 15 := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- Same table projection in the maintained writer replay.
The second control of each pair is a beacon in Schedule and a referenced
coverage in RootLife. The transaction stamp stays at B across both pairs. -/
theorem two_cuts :
    let old : Schedule.Stamp := ⟨6, 6, 220⟩
    let next : Schedule.Stamp := ⟨7, 8, 260⟩
    let opening : Schedule.RS := ⟨6, old, 0, 0, none, none, true, true⟩
    let first : Schedule.Root := ⟨6, 0, old, 0⟩
    let second : Schedule.Root := ⟨11, 0, next, 0⟩
    Schedule.replay Schedule.verify opening
      [.boundary, .tx (.at .terminal 260), .file .material, .publish first, .beacon,
       .cut, .file .material, .publish second, .beacon] =
      some ⟨15, next, 0, 0, none, some second, false, false⟩ := by
  rfl

end

end RTDB.System.Multi.RootPublication
