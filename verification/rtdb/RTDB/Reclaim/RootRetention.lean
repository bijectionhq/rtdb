import Std

/-!
Checkpoint and failover root retention: the model of `rtdb_reclaim::rank_root_objects`.

The listing is indexed in `(through, epoch, key)` order.
`Window` is `kernel_step::PublishedRoots` and `Latest` is Verus `latest_anchor`, whose proof
`restore_anchor` discharges in the Rust kernel.
`ladder` transcribes the decision ladder, merging the four external references
(registered, fork edge, child birth reference, pinned root) and the three above-floor reasons
(scoped hold, pin, restorable floor), which share one verdict.
-/

namespace RTDB.Reclaim.RootRetention

/-- One listed root object as the ranking sees it. -/
structure Entry where
  /-- In the register's published set or the checked head of this database. -/
  published : Bool
  /-- A live upload tag. -/
  claimed : Bool
  /-- A registered live root, fork edge, fork child birth reference or pinned root names it. -/
  external : Bool
  /-- A birth or empty object, a restore basis without coordinates. -/
  basis : Bool
  /-- `below_restorable`: at or below the logical floor and every live time bound. -/
  covered : Bool
  /-- Strictly before the checked pruned recovery basis, or its materialized birth. -/
  replaced : Bool
deriving DecidableEq, Repr

/-- `PublishedRoots`: first and last publication and the failover window start. -/
structure Window where
  oldest : Nat
  newest : Nat
  previous : Option Nat
deriving DecidableEq, Repr

structure Listing where
  entry : Nat → Entry
  window : Option Window
  anchor : Option Nat
  /-- Final retirement together with a checked ending naming this database. -/
  withheld : Bool

inductive Reason where
  | newest
  | previous
  | aboveNewest
  | external
  | claim
  | restoreAnchor
  | aboveFloor
deriving DecidableEq, Repr

def inFailover (w : Window) (i : Nat) : Bool :=
  match w.previous with
  | some p => decide (p ≤ i) && decide (i < w.newest)
  | none => false

def isNewest (L : Listing) (i : Nat) : Bool :=
  match L.window with
  | some w => decide (i = w.newest)
  | none => false

def inPrevious (L : Listing) (i : Nat) : Bool :=
  match L.window with
  | some w => inFailover w i
  | none => false

/-- With no publication every listed object stands above the newest. -/
def aboveNewest (L : Listing) (i : Nat) : Bool :=
  match L.window with
  | some w => decide (w.newest < i)
  | none => true

def isAnchor (L : Listing) (i : Nat) : Bool :=
  match L.anchor with
  | some a => decide (i = a)
  | none => false

/-- The ladder of `rank_root_objects`, in its order. -/
def ladder (withheld newest previous above external claimed replaced anchor covered : Bool) :
    Option Reason :=
  if !withheld && newest then some .newest
  else if !withheld && !replaced && previous then some .previous
  else if !withheld && above then some .aboveNewest
  else if external then some .external
  else if claimed then some .claim
  else if !withheld && !replaced && anchor then some .restoreAnchor
  else if !withheld && !replaced && !covered then some .aboveFloor
  else none

/-- The order-free release criterion. -/
def releasable (withheld newest previous above external claimed replaced anchor covered : Bool) :
    Bool :=
  !external && !claimed &&
    (withheld || (!newest && !(!replaced && previous) && !above &&
      !(!replaced && anchor) && (replaced || covered)))

def reason (L : Listing) (i : Nat) : Option Reason :=
  ladder L.withheld (isNewest L i) (inPrevious L i) (aboveNewest L i)
    (L.entry i).external (L.entry i).claimed (L.entry i).replaced (isAnchor L i) (L.entry i).covered

def released (L : Listing) (i : Nat) : Bool := (reason L i).isNone

theorem ladder_releases (w n p a x c r an cv : Bool) :
    (ladder w n p a x c r an cv).isNone = releasable w n p a x c r an cv := by
  cases w <;> cases n <;> cases p <;> cases a <;> cases x <;> cases c <;> cases r <;> cases an <;>
    cases cv <;> rfl

theorem released_eq (L : Listing) (i : Nat) :
    released L i = releasable L.withheld (isNewest L i) (inPrevious L i) (aboveNewest L i)
      (L.entry i).external (L.entry i).claimed (L.entry i).replaced (isAnchor L i)
      (L.entry i).covered :=
  ladder_releases _ _ _ _ _ _ _ _ _

/-- A replacement lifts exactly the predecessor and restore vetoes. -/
theorem releasable_replaced (w n p a x c an cv : Bool) :
    releasable w n p a x c true an cv = (!x && !c && (w || (!n && !a))) := by
  cases w <;> cases n <;> cases p <;> cases a <;> cases x <;> cases c <;> cases an <;> cases cv <;> rfl

theorem releasable_newest (p a x c r an cv : Bool) :
    releasable false true p a x c r an cv = false := by
  cases p <;> cases a <;> cases x <;> cases c <;> cases r <;> cases an <;> cases cv <;> rfl

theorem releasable_previous (n a x c an cv : Bool) :
    releasable false n true a x c false an cv = false := by
  cases n <;> cases a <;> cases x <;> cases c <;> cases an <;> cases cv <;> rfl

theorem releasable_above (n p x c r an cv : Bool) :
    releasable false n p true x c r an cv = false := by
  cases n <;> cases p <;> cases x <;> cases c <;> cases r <;> cases an <;> cases cv <;> rfl

theorem releasable_external (w n p a c r an cv : Bool) :
    releasable w n p a true c r an cv = false := by
  cases w <;> cases n <;> cases p <;> cases a <;> cases c <;> cases r <;> cases an <;> cases cv <;> rfl

theorem releasable_claimed (w n p a x r an cv : Bool) :
    releasable w n p a x true r an cv = false := by
  cases w <;> cases n <;> cases p <;> cases a <;> cases x <;> cases r <;> cases an <;> cases cv <;> rfl

theorem releasable_anchor (n p a x c cv : Bool) :
    releasable false n p a x c false true cv = false := by
  cases n <;> cases p <;> cases a <;> cases x <;> cases c <;> cases cv <;> rfl

theorem releasable_uncovered (n p a x c an : Bool) :
    releasable false n p a x c false an false = false := by
  cases n <;> cases p <;> cases a <;> cases x <;> cases c <;> cases an <;> rfl

section Kept

variable (L : Listing) (i : Nat)

theorem kept_newest (hk : L.withheld = false) (h : isNewest L i = true) : released L i = false := by
  rw [released_eq, hk, h]
  exact releasable_newest _ _ _ _ _ _ _

theorem kept_previous (hk : L.withheld = false) (hr : (L.entry i).replaced = false)
    (h : inPrevious L i = true) : released L i = false := by
  rw [released_eq, hk, hr, h]
  exact releasable_previous _ _ _ _ _ _

theorem kept_above (hk : L.withheld = false) (h : aboveNewest L i = true) : released L i = false := by
  rw [released_eq, hk, h]
  exact releasable_above _ _ _ _ _ _ _

theorem kept_external (h : (L.entry i).external = true) : released L i = false := by
  rw [released_eq, h]
  exact releasable_external _ _ _ _ _ _ _ _

theorem kept_claimed (h : (L.entry i).claimed = true) : released L i = false := by
  rw [released_eq, h]
  exact releasable_claimed _ _ _ _ _ _ _ _

theorem kept_anchor (hk : L.withheld = false) (hr : (L.entry i).replaced = false)
    (h : isAnchor L i = true) : released L i = false := by
  rw [released_eq, hk, hr, h]
  exact releasable_anchor _ _ _ _ _ _

theorem kept_uncovered (hk : L.withheld = false) (hr : (L.entry i).replaced = false)
    (h : (L.entry i).covered = false) : released L i = false := by
  rw [released_eq, hk, hr, h]
  exact releasable_uncovered _ _ _ _ _ _

theorem replaced_release (h : (L.entry i).replaced = true) :
    released L i = (!(L.entry i).external && !(L.entry i).claimed &&
      (L.withheld || (!isNewest L i && !aboveNewest L i))) := by
  rw [released_eq, h]
  exact releasable_replaced _ _ _ _ _ _ _ _

end Kept

/-- A restore basis the ranking may select: Verus `candidate`. -/
def Candidate (L : Listing) (w : Window) (i : Nat) : Prop :=
  i ≤ w.newest ∧ (L.entry i).covered = true ∧
    ((L.entry i).basis = true ∨ (L.entry i).published = true ∨
      (i < w.oldest ∧ (L.entry i).claimed = false))

/-- The anchor is the last candidate: Verus `latest_anchor`. -/
def Latest (L : Listing) (w : Window) : Prop :=
  (∀ a, L.anchor = some a → Candidate L w a) ∧
    ∀ i, Candidate L w i → ∃ a, L.anchor = some a ∧ i ≤ a

/-- Failover: the newest, its predecessor window and every object above the newest survive. -/
theorem failover_window_kept (L : Listing) (w : Window) (hw : L.window = some w)
    (hk : L.withheld = false) (i : Nat)
    (hi : i = w.newest ∨
      ((L.entry i).replaced = false ∧ ∃ p, w.previous = some p ∧ p ≤ i ∧ i < w.newest) ∨
      w.newest < i) :
    released L i = false := by
  rcases hi with h | ⟨hr, p, hp, hle, hlt⟩ | h
  · exact kept_newest L i hk (by simp [isNewest, hw, h])
  · exact kept_previous L i hk hr (by simp [inPrevious, inFailover, hw, hp, hle, hlt])
  · exact kept_above L i hk (by simp [aboveNewest, hw, h])

/-- Restore: every restore basis under all four floors is dominated by a surviving one,
unless the checked pruned recovery basis replaced it. -/
theorem restore_basis_survives (L : Listing) (w : Window) (latest : Latest L w)
    (hk : L.withheld = false) (i : Nat) (hc : Candidate L w i) :
    ∃ a, L.anchor = some a ∧ i ≤ a ∧ Candidate L w a ∧
      ((L.entry a).replaced = true ∨ released L a = false) := by
  obtain ⟨a, ha, hle⟩ := latest.2 i hc
  refine ⟨a, ha, hle, latest.1 a ha, ?_⟩
  cases hr : (L.entry a).replaced
  · exact Or.inr (kept_anchor L a hk hr (by simp [isAnchor, ha]))
  · exact Or.inl rfl

/-- The minimal separator: an unreplaced published checkpoint is released only when it is
unreferenced and unclaimed, the failover window has moved strictly past it, and a strictly
later restore basis exists under all four floors. -/
theorem release_requires_rotation_and_later_basis (L : Listing) (w : Window)
    (hw : L.window = some w) (latest : Latest L w) (hk : L.withheld = false) (i : Nat)
    (hr : (L.entry i).replaced = false) (hp : (L.entry i).published = true)
    (rel : released L i = true) :
    (L.entry i).external = false ∧ (L.entry i).claimed = false ∧ i < w.newest ∧
      (∀ p, w.previous = some p → i < p) ∧ ∃ a, L.anchor = some a ∧ i < a := by
  have hx : (L.entry i).external = false := by
    cases h : (L.entry i).external
    · rfl
    · rw [kept_external L i h] at rel
      cases rel
  have hcl : (L.entry i).claimed = false := by
    cases h : (L.entry i).claimed
    · rfl
    · rw [kept_claimed L i h] at rel
      cases rel
  have hcov : (L.entry i).covered = true := by
    cases h : (L.entry i).covered
    · rw [kept_uncovered L i hk hr h] at rel
      cases rel
    · rfl
  have hlt : i < w.newest := by
    rcases Nat.lt_trichotomy i w.newest with h | h | h
    · exact h
    · rw [kept_newest L i hk (by simp [isNewest, hw, h])] at rel
      cases rel
    · rw [kept_above L i hk (by simp [aboveNewest, hw, h])] at rel
      cases rel
  have hprev : ∀ p, w.previous = some p → i < p := by
    intro p hpw
    rcases Nat.lt_or_ge i p with h | h
    · exact h
    · have hle : p ≤ i := h
      rw [kept_previous L i hk hr (by simp [inPrevious, inFailover, hw, hpw, hle, hlt])] at rel
      cases rel
  have hcand : Candidate L w i := ⟨Nat.le_of_lt hlt, hcov, Or.inr (Or.inl hp)⟩
  obtain ⟨a, ha, hle⟩ := latest.2 i hcand
  refine ⟨hx, hcl, hlt, hprev, a, ha, ?_⟩
  rcases Nat.lt_or_ge i a with h | h
  · exact h
  · have same : i = a := Nat.le_antisymm hle h
    rw [kept_anchor L i hk hr (by simp [isAnchor, ha, same])] at rel
    cases rel

/-! Separating histories over one database's checkpoints `c0 < c1 < c2`. -/

def checkpoint (covered : Bool) : Entry :=
  { published := true, claimed := false, external := false, basis := false, covered,
    replaced := false }

/-- First rotation: `c0` and `c1` published, the floor above both. -/
def oneRotation : Listing where
  entry := fun _ => checkpoint true
  window := some { oldest := 0, newest := 1, previous := some 0 }
  anchor := some 1
  withheld := false

/-- Second rotation: `c2` published as well. -/
def twoRotations : Listing where
  entry := fun _ => checkpoint true
  window := some { oldest := 0, newest := 2, previous := some 1 }
  anchor := some 2
  withheld := false

/-- Second rotation with a floor (version, time, pin or hold) between `c0` and `c1`. -/
def twoRotationsLowFloor : Listing where
  entry := fun i => checkpoint (decide (i = 0))
  window := some { oldest := 0, newest := 2, previous := some 1 }
  anchor := some 0
  withheld := false

/-- Second rotation where a fork edge or child birth reference names `c0`. -/
def twoRotationsForked : Listing where
  entry := fun i => { checkpoint true with external := decide (i = 0) }
  window := some { oldest := 0, newest := 2, previous := some 1 }
  anchor := some 2
  withheld := false

/-- First rotation after `c1` became the checked pruned recovery basis with its seal archived. -/
def oneRotationReplaced : Listing where
  entry := fun i => { checkpoint true with replaced := decide (i < 1) }
  window := some { oldest := 0, newest := 1, previous := some 0 }
  anchor := some 1
  withheld := false

theorem two_rotations_anchor : Latest twoRotations ⟨0, 2, some 1⟩ := by
  refine ⟨?_, ?_⟩
  · intro a ha
    have h : a = 2 := (Option.some.inj ha).symm
    subst h
    exact ⟨Nat.le_refl 2, rfl, Or.inr (Or.inl rfl)⟩
  · intro i hi
    exact ⟨2, rfl, hi.1⟩

theorem low_floor_anchor : Latest twoRotationsLowFloor ⟨0, 2, some 1⟩ := by
  refine ⟨?_, ?_⟩
  · intro a ha
    have h : a = 0 := (Option.some.inj ha).symm
    subst h
    exact ⟨Nat.zero_le 2, rfl, Or.inr (Or.inl rfl)⟩
  · intro i hi
    have covered : decide (i = 0) = true := hi.2.1
    have zero : i = 0 := of_decide_eq_true covered
    exact ⟨0, rfl, Nat.le_of_eq zero⟩

theorem one_rotation_keeps_the_predecessor : released oneRotation 0 = false := by decide

theorem two_rotations_release_the_first : released twoRotations 0 = true := by decide

theorem a_low_floor_keeps_the_first_as_anchor :
    released twoRotationsLowFloor 0 = false ∧ reason twoRotationsLowFloor 0 = some .restoreAnchor := by
  decide

theorem a_fork_reference_keeps_the_first : released twoRotationsForked 0 = false := by decide

theorem replacement_releases_the_predecessor :
    released oneRotationReplaced 0 = true ∧ released oneRotationReplaced 1 = false := by decide

/-- Lookup of the newest root never reads `c0` in either history, and `c0` is the same entry,
yet only the extra rotation releases it. -/
theorem rotation_separates_identical_checkpoints :
    oneRotation.entry 0 = twoRotations.entry 0 ∧
      released oneRotation 0 = false ∧ released twoRotations 0 = true := by
  decide

#print axioms ladder_releases
#print axioms released_eq
#print axioms replaced_release
#print axioms failover_window_kept
#print axioms restore_basis_survives
#print axioms release_requires_rotation_and_later_basis
#print axioms two_rotations_anchor
#print axioms low_floor_anchor
#print axioms rotation_separates_identical_checkpoints
#print axioms a_low_floor_keeps_the_first_as_anchor
#print axioms a_fork_reference_keeps_the_first
#print axioms replacement_releases_the_predecessor

end RTDB.Reclaim.RootRetention
