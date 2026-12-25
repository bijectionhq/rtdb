import Init

set_option autoImplicit false

/-!
A deletion rests on lists that do not name the object. It closes the object's name by a comparison with the admission
that its probe saw. These laws say why an absence read after the probe still holds at that comparison, and that an
absence read before it does not.

`rtdb_blob::Dated` and `rtdb_blob::Listing` carry the place of a reading, and `RetirementProbe::close_after` compares it.
-/

namespace RTDB.Reclaim.ProbedReading

/-- One name over time: whether something protects it, and the revision of its admission. -/
structure Name where
  held : Nat → Prop
  revision : Nat → Nat

/-- What the writers owe. The admission never goes back, and whoever protects an unprotected name moves it first
(`UnitStore::admit_object`, and the send that `store_announced` counts). -/
structure Guarded (name : Name) : Prop where
  grows : ∀ a b, a ≤ b → name.revision a ≤ name.revision b
  moved : ∀ a b, a ≤ b → ¬ name.held a → name.held b → name.revision a < name.revision b

/-- A whole listing between `since` and `answered` that did not name the object. An entry that stood throughout would
have been listed, so at some time in between nothing protected it. -/
structure Unnamed (name : Name) (since answered : Nat) where
  time : Nat
  after : since ≤ time
  before : time ≤ answered
  free : ¬ name.held time

/-- A reading that began after the probe, and a comparison that found the probed admission, leave the name free. -/
theorem free_at_close {name : Name} (writers : Guarded name) {probe since answered close : Nat}
    (reading : Unnamed name since answered) (follows : probe < since) (ordered : answered ≤ close)
    (unmoved : name.revision close = name.revision probe) : ¬ name.held close := by
  intro taken
  have later : reading.time ≤ close := Nat.le_trans reading.before ordered
  have grew := writers.moved _ _ later reading.free taken
  have base := writers.grows probe reading.time (Nat.le_trans (Nat.le_of_lt follows) reading.after)
  omega

/-- A decision over several readings holds from the earliest of them. -/
theorem all_free_at_close {names : List Name} {probe since answered close : Nat}
    (writers : ∀ name ∈ names, Guarded name)
    (readings : ∀ name ∈ names, ∃ own, since ≤ own ∧ Nonempty (Unnamed name own answered))
    (follows : probe < since) (ordered : answered ≤ close)
    (unmoved : ∀ name ∈ names, name.revision close = name.revision probe) :
    ∀ name ∈ names, ¬ name.held close := by
  intro name member
  obtain ⟨own, late, ⟨reading⟩⟩ := readings name member
  exact free_at_close (writers name member) reading (Nat.lt_of_lt_of_le follows late) ordered (unmoved name member)

/-- A protection may pass from one register to another without moving the admission, as a birth takes over a root.
The taker holds before the giver lets go. -/
structure Handed (giver taker : Nat → Prop) : Prop where
  covered : ∀ a b, a ≤ b → ¬ giver a → taker b → taker a

/-- With the giver read first, an absence in both lists means that nothing was handed over in between. -/
theorem handed_is_seen {giver taker : Nat → Prop} (order : Handed giver taker) {first second later : Nat}
    (ordered : first ≤ second) (after : second ≤ later) (gone : ¬ giver first) (standing : taker later)
    (kept : ∀ a b, a ≤ b → taker a → b ≤ later → taker b) : taker second := by
  have early := order.covered first later (Nat.le_trans ordered after) gone standing
  exact kept first second ordered early after

/-! ### Controls -/

/-- A claim taken at time two, which moves the admission. -/
def claimed : Name := ⟨fun t => 2 ≤ t, fun t => if 2 ≤ t then 1 else 0⟩

theorem claimed_guarded : Guarded claimed where
  grows := by intro a b h; simp only [claimed]; split <;> split <;> omega
  moved := by intro a b _ free held; simp only [claimed] at *; rw [ite_eq_right free, ite_eq_left held]; omega

/-- A listing older than the probe: it names nothing, the comparison succeeds, and the name is held. -/
theorem older_listing_deletes_a_held_name :
    ∃ reading : Unnamed claimed 0 1, reading.time < 3 ∧
      claimed.revision 4 = claimed.revision 3 ∧ claimed.held 4 :=
  ⟨⟨0, by omega, by omega, by simp [claimed]⟩, by decide, by simp [claimed], by simp [claimed]⟩

/-- With the taker read first, both lists miss a protection that was handed over between them. -/
theorem taker_first_misses_the_handover :
    ∃ giver taker : Nat → Prop, Handed giver taker ∧ (∀ t, giver t ∨ taker t) ∧ ¬ taker 0 ∧ ¬ giver 2 := by
  refine ⟨fun t => t ≤ 1, fun t => 1 ≤ t, ⟨?_⟩, ?_, ?_, ?_⟩
  · intro a b _ gone _
    have gone : ¬ a ≤ 1 := gone
    show 1 ≤ a
    omega
  · intro t
    show t ≤ 1 ∨ 1 ≤ t
    omega
  · show ¬ 1 ≤ 0
    omega
  · show ¬ 2 ≤ 1
    omega

end RTDB.Reclaim.ProbedReading
