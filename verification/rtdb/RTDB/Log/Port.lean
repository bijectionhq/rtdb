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
