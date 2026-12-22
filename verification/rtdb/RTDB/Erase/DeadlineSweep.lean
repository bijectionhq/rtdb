import Std

/-!
# A moved head fences the superseded deadline index

An erased row's key stays in the pages of the deadline index that the head no longer names. Deleting such a page is safe
only if no publication can name it afterwards. `clear_ended_copies` lists the stored objects, reads the head, and moves it
by one compare and swap. It then deletes what it listed and the moved head does not reach.

Two facts of the code are premises here. Every publisher stages new objects over the roots of one head version, and
publishes them by a compare and swap of that version. An object listed before the head was read was staged over that
version or an older one, because its stager read the head first. A page name is never allocated twice.
-/

namespace RTDB.Erase.DeadlineSweep

structure Head where
  version : Nat
  reaches : Nat → Prop

/-- A staged transition: the version it was staged over, and the objects it wrote. -/
structure Publication where
  base : Nat
  adds : Nat → Prop

/-- One compare and swap: only a publication of the current version lands, and it reaches nothing the head it replaces
did not reach except what it wrote. -/
structure Lands (before after : Head) (p : Publication) : Prop where
  current : p.base = before.version
  advances : after.version = before.version + 1
  sources : ∀ object, after.reaches object → before.reaches object ∨ p.adds object

/-- The heads after a fence, where every publication that wrote a listed object was staged below the fence. -/
inductive Run (listed : Nat → Prop) (fence : Nat) (first : Head) : Head → Prop where
  | here : Run listed fence first first
  | next {before after : Head} {p : Publication} (rest : Run listed fence first before)
      (lands : Lands before after p) (staged : ∀ object, listed object → p.adds object → p.base < fence) :
      Run listed fence first after

theorem a_listed_unreached_object_is_never_reached {listed : Nat → Prop} {moved later : Head} {object : Nat}
    (run : Run listed moved.version moved later) (known : listed object) (unreached : ¬ moved.reaches object) :
    moved.version ≤ later.version ∧ ¬ later.reaches object := by
  induction run with
  | here => exact ⟨Nat.le_refl _, unreached⟩
  | next _ lands staged ih =>
      obtain ⟨ordered, absent⟩ := ih
      refine ⟨by rw [lands.advances]; omega, fun reached => ?_⟩
      rcases lands.sources object reached with held | added
      · exact absent held
      · have below := staged object known added
        have equal := lands.current
        omega

/-- `fences_publication`: without the move, a transition staged over the head that was read still lands, and reaches an
object the sweep would have deleted. -/
theorem an_unmoved_head_fences_nothing :
    ∃ (head after : Head) (p : Publication), p.base ≤ head.version ∧ ¬ head.reaches 7 ∧ Lands head after p ∧ after.reaches 7 := by
  refine ⟨⟨4, fun _ => False⟩, ⟨5, fun object => object = 7⟩, ⟨4, fun object => object = 7⟩, Nat.le_refl _, id, ⟨rfl, rfl, ?_⟩, rfl⟩
  intro object reached
  exact Or.inr reached

end RTDB.Erase.DeadlineSweep
