import RTDB.Link.Generated
import RTDB.Transaction.GuardAnswers

/-! The premises of an admitted `unchanged` guard. `only_images_moved` is what the area `change_images` concludes of
`rtdb_index::derive::moves::moved`, and `saw_nothing` what `Observed::first_conflict` ensures when it finds no conflict. -/

namespace RTDB.Link.unchanged_guard

open RTDB.Transaction

theorem link_only_images_moved {S : Type} [Nonempty S] (before after image : S → Bool) :
    only_images_moved before after image ↔
      UnchangedAnswer.OnlyImagesMoved (fun s => before s = true) (fun s => after s = true) (fun s => image s = true) :=
  ⟨fun all => ⟨fun s held gone => all.1 s ⟨held, gone⟩, fun s held gone => all.2 s ⟨held, gone⟩⟩,
    fun all => ⟨fun s both => all.1 s both.1 both.2, fun s both => all.2 s both.1 both.2⟩⟩

theorem link_none_after (change : Option Nat) (since : Nat) :
    none_after change since ↔ UnchangedAnswer.NoneAfter change since := by
  cases change <;> simp [none_after, UnchangedAnswer.NoneAfter]

theorem link_saw_nothing (registry wholesale redacted image : Option Nat) (expired moved : Bool) (since : Nat) :
    saw_nothing registry wholesale redacted image expired moved since ↔
      UnchangedAnswer.SawNothing registry wholesale redacted image expired moved since := by
  have whole := link_none_after wholesale since
  have erased := link_none_after redacted since
  cases registry <;> cases image <;> cases expired <;> cases moved <;>
    simp [saw_nothing, UnchangedAnswer.SawNothing, whole, erased]

#print axioms link_only_images_moved
#print axioms link_none_after
#print axioms link_saw_nothing

end RTDB.Link.unchanged_guard
