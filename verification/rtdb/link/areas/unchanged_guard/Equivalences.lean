import RTDB.Link.Generated
import RTDB.Transaction.GuardAnswers

/-! The premises of an admitted `unchanged` guard. `only_images_moved` is what the area `change_images` concludes of
`rtdb_index::derive::moves::moved`, and `saw_nothing` what `judge_step::unchanged_conflict` ensures when it finds no conflict. -/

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

theorem link_none_picked {R : Type} [Nonempty R] (rows picked : R → Bool) :
    none_picked rows picked ↔ GuardAnswers.NonePicked (fun r => rows r = true) (fun r => picked r = true) := by
  constructor
  · intro all r held hit
    have miss := all r held
    simp [hit] at miss
  · intro all r held
    have miss := all r held
    simpa using miss

theorem link_shown (lo : Int) (hi : Option Int) (at_ : Int) : shown lo hi at_ ↔ GuardAnswers.shown lo hi at_ := by
  cases hi <;> simp [shown, GuardAnswers.shown]

theorem link_meets (lo : Int) (hi : Option Int) (since : Int) (until_ : Option Int) :
    meets lo hi since until_ ↔ GuardAnswers.meets lo hi since until_ := by
  cases hi <;> cases until_ <;> simp [meets, GuardAnswers.meets]

theorem link_reaches (until_ : Option Int) (commit : Int) :
    reaches until_ commit ↔ GuardAnswers.reaches until_ commit := by
  cases until_ <;> simp [reaches, GuardAnswers.reaches]

theorem link_crossed (lo : Int) (hi : Option Int) (present commit : Int) :
    crossed lo hi present commit ↔ GuardAnswers.crossed lo hi present commit := by
  have first := link_shown lo hi present
  have second := link_shown lo hi commit
  simp [crossed, GuardAnswers.crossed, first, second]

#print axioms link_none_picked
#print axioms link_shown
#print axioms link_meets
#print axioms link_reaches
#print axioms link_crossed
#print axioms link_only_images_moved
#print axioms link_none_after
#print axioms link_saw_nothing

end RTDB.Link.unchanged_guard
