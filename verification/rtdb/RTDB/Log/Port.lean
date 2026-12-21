import Std

set_option autoImplicit false
set_option warningAsError true

namespace RTDB.Log

/-- The complete logical history still names positions below the physical trim floor. -/
structure View (Slot : Type) where
  history : List Slot
  floor : Nat
  floor_le_head : floor ≤ history.length

def View.head {Slot : Type} (view : View Slot) : Nat := view.history.length

def View.Grows {Slot : Type} (first last : View Slot) : Prop :=
  first.history <+: last.history ∧ first.floor ≤ last.floor

structure Page {Slot : Type} (view : View Slot) where
  after : Nat
  through : Nat
  retained : view.floor ≤ after
  ordered : after ≤ through
  available : through ≤ view.head

def Page.records {Slot : Type} {view : View Slot} (page : Page view) : List Slot :=
  (view.history.drop page.after).take (page.through - page.after)

theorem page_length {Slot : Type} {view : View Slot} (page : Page view) :
    page.records.length = page.through - page.after := by
  have available := page.available
  unfold View.head at available
  simp only [Page.records, List.length_take, List.length_drop]
  omega

theorem page_stable {Slot : Type} {first last : View Slot}
    (growth : first.Grows last) (page : Page first) :
    (last.history.drop page.after).take (page.through - page.after) = page.records := by
  obtain ⟨suffix, same⟩ := growth.1
  have within := page.available
  unfold View.head at within
  rw [← same, List.drop_append_of_le_length (Nat.le_trans page.ordered within),
    List.take_append_of_le_length]
  · rfl
  · rw [List.length_drop]
    omega

namespace Page

variable {Slot : Type} {first last : View Slot} {p : Nat}

inductive Start where
  | read
  | probeEnd
  | trimmed
  | gap
  | corrupted
  deriving DecidableEq, Repr

/-- The native floor is the first retained position. A page may carry no
records even though a previous quorum evidenced the next position. -/
def start (floor head expected : Nat) (probe empty : Bool) : Start :=
  if floor = 0 ∨ head < floor - 1 then .corrupted
  else if expected < floor then .trimmed
  else if empty then
    if probe ∧ head < expected then .probeEnd else .gap
  else .read

theorem probe_end_iff (floor head expected : Nat) (probe empty : Bool) :
    start floor head expected probe empty = .probeEnd ↔
      0 < floor ∧ floor - 1 ≤ head ∧ floor ≤ expected ∧
      empty = true ∧ probe = true ∧ head < expected := by
  cases empty <;> cases probe <;> simp [start] <;>
    split <;> (try split) <;> (try split) <;> simp_all <;> omega

theorem promised_empty (floor head expected : Nat) (positive : 0 < floor)
    (wellFormed : floor - 1 ≤ head) (retained : floor ≤ expected) :
    start floor head expected false true = .gap := by
  simp [start, Nat.ne_of_gt positive, Nat.not_lt.mpr wellFormed, Nat.not_lt.mpr retained]

theorem start_read (page : Page first) (nonempty : page.after < page.through) (probe : Bool) :
    start (first.floor + 1) first.head (page.after + 1) probe page.records.isEmpty = .read := by
  have available := page.available
  have retained := page.retained
  have populated : page.records.isEmpty = false := by
    rw [List.isEmpty_eq_false_iff]
    intro empty
    have size := page_length page
    rw [empty, List.length_nil] at size
    omega
  simp [start, populated, Nat.not_lt.mpr (show first.floor ≤ first.head by omega),
    Nat.not_lt.mpr retained]

def observedHead (previous : Option Nat) (head : Nat) : Nat :=
  max (previous.getD 0) head

/-- The last quorum may report a lower committed head. The carried promise
is the least bound of all pages that supplied a record in this scan. -/
theorem observed_bound (heads : List Nat) (prior : Option Nat) (bound : Nat) :
    (heads.foldl (fun saved h => some (observedHead saved h)) prior).getD 0 ≤ bound ↔
      prior.getD 0 ≤ bound ∧ ∀ h ∈ heads, h ≤ bound := by
  induction heads generalizing prior with
  | nil => simp
  | cons h heads ih =>
    rw [List.foldl_cons, ih]
    simp [observedHead, Nat.max_le, and_assoc]

theorem lower_evidence_cannot_erase_a_promise :
    start 1 4 5 true true = .probeEnd ∧ start 1 4 5 false true = .gap ∧
      observedHead (some 6) 4 = 6 := by decide

theorem at_position (page : Page first) (lo : page.after < p) (hi : p ≤ page.through) :
    page.records[p - page.after - 1]? = first.history[p - 1]? := by
  unfold records
  have index : p - page.after - 1 < page.through - page.after := by omega
  rw [List.getElem?_take_of_lt index, List.getElem?_drop,
    show page.after + (p - page.after - 1) = p - 1 by omega]

/-- Logical restriction remains available even when the new floor excludes a read. -/
theorem shared_prefix (growth : first.Grows last) (bound : p ≤ first.head) :
    first.history.take p = last.history.take p := by
  obtain ⟨suffix, same⟩ := growth.1
  unfold View.head at bound
  rw [← same, List.take_append_of_le_length bound]

/-- Only agreement through the occurrence is needed. The two tails may diverge. -/
theorem overlap_of_prefix (a : Page first) (b : Page last)
    (alo : a.after < p) (ahi : p ≤ a.through) (blo : b.after < p) (bhi : p ≤ b.through)
    (same : first.history.take p = last.history.take p) :
    a.records[p - a.after - 1]? = b.records[p - b.after - 1]? := by
  rw [a.at_position alo ahi, b.at_position blo bhi]
  have lt : p - 1 < p := by omega
  simpa only [List.getElem?_take_of_lt lt] using
    congrArg (fun xs : List Slot => xs[p - 1]?) same

theorem overlap (growth : first.Grows last) (a : Page first) (b : Page last)
    (alo : a.after < p) (ahi : p ≤ a.through) (blo : b.after < p) (bhi : p ≤ b.through) :
    a.records[p - a.after - 1]? = b.records[p - b.after - 1]? :=
  a.overlap_of_prefix b alo ahi blo bhi (shared_prefix growth (Nat.le_trans ahi a.available))

end Page

/-- A completed linearizable head call covers all positions acknowledged at invocation. -/
structure Head (Slot : Type) (acknowledged : Nat → Prop) where
  view : View Slot
  covers : ∀ position, acknowledged position → position ≤ view.head

/-- Substrates interpret physical reads and head calls as observations of one history. -/
structure Port (Slot : Type) where
  view : Nat → View Slot
  grows : ∀ {earlier later}, earlier ≤ later → (view earlier).Grows (view later)

def Port.Read {Slot : Type} (port : Port Slot) (observation : Nat) :=
  Page (port.view observation)

end RTDB.Log
