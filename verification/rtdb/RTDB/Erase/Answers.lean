import RTDB.Query.WitnessCustody
import Std

/-!
# Recorded answers under an erase

A read keeps a recorded answer: a digest of what it returned, with the units and versions it derives from. An erase must
leave none that derives from what it closes.

`late_answer_is_clean` covers an answer recorded while the erase is in flight. The pass takes its positions from the
published mark, so the mark precedes the walk's fence. A read admitted at or after the fence opens a fresh mask, which
already holds the erase, and `bind_answers` refuses what that mask closes. `fresh_mask` supplies this as the premise
`freshMask` of `RTDB.Read.WitnessCustody.no_surviving_fill`, which covers the earlier answers and their delayed fills.
`settled_scope_holds_no_answer` composes both over every home of the erase's scope.

Both halves rest on the answer naming everything it derives from. `an_omitted_unit_survives` is the history without it.
-/

namespace RTDB.Erase.Answers

open RTDB.Read

/-- A recorded answer: when its generation was sampled, when its mask was opened, what it derives from and what it
names (`AnswerErasure`). -/
structure Answer where
  admitted : Nat
  opened : Nat
  reads : List Nat
  recorded : List Nat

/-- `RecordedAnswer::record` names every unit and version the answer derives from. -/
def Answer.Complete (a : Answer) : Prop := ∀ s ∈ a.reads, s ∈ a.recorded

/-- `typed_read_with_versions` samples the generation before it opens the mask, and `bind_answers` refuses an answer that
names something the mask closes. -/
def Answer.Bound (mask : Nat → List Nat) (a : Answer) : Prop :=
  a.admitted ≤ a.opened ∧ ∀ s ∈ a.recorded, s ∉ mask a.opened

/-- The answer derives from something the erase closes. -/
def Touches (closed : List Nat) (a : Answer) : Prop := ∃ s ∈ a.reads, s ∈ closed

/-- **An answer admitted after the mark derives from nothing the erase closes.** -/
theorem late_answer_is_clean {mask : Nat → List Nat} {closed : List Nat} {marked : Nat} {a : Answer}
    (grows : ∀ i j, i ≤ j → ∀ s ∈ mask i, s ∈ mask j) (published : ∀ s ∈ closed, s ∈ mask marked)
    (complete : a.Complete) (bound : a.Bound mask) (late : marked ≤ a.admitted) : ¬ Touches closed a := by
  rintro ⟨s, read, erased⟩
  exact bound.2 s (complete s read) (grows marked a.opened (Nat.le_trans late bound.1) s (published s erased))

/-- The premise `freshMask` of `WitnessCustody.no_surviving_fill`, for the attempts in `real`. -/
theorem fresh_mask {mask : Nat → List Nat} {closed : List Nat} {marked advance : Nat}
    (real : WitnessCustody.Attempt → Prop) (answer : WitnessCustody.Attempt → Answer)
    (grows : ∀ i j, i ≤ j → ∀ s ∈ mask i, s ∈ mask j) (published : ∀ s ∈ closed, s ∈ mask marked)
    (ordered : marked ≤ advance)
    (sampled : ∀ a, real a → (answer a).admitted = a.sample)
    (touches : ∀ a, real a → a.touches → Touches closed (answer a))
    (complete : ∀ a, real a → (answer a).Complete) (bound : ∀ a, real a → (answer a).Bound mask) :
    ∀ a, real a → advance ≤ a.sample → ¬ a.touches := by
  intro a isReal late touched
  refine late_answer_is_clean grows published (complete a isReal) (bound a isReal) ?_ (touches a isReal touched)
  rw [sampled a isReal]
  exact Nat.le_trans ordered late

/-- A home whose database has an image judges each answer. One without an image keeps none. -/
inductive Home where
  | imaged
  | unimaged

/-- Whether `close_scope`'s walk keeps an answer. -/
def kept (closed : List Nat) : Home → Answer → Bool
  | .imaged, a => a.recorded.all fun s => !closed.contains s
  | .unimaged, _ => false

theorem kept_is_clean {closed : List Nat} {home : Home} {a : Answer} (complete : a.Complete)
    (survives : kept closed home a = true) : ¬ Touches closed a := by
  rintro ⟨s, read, erased⟩
  cases home with
  | unimaged => exact Bool.noConfusion survives
  | imaged =>
    have all : (a.recorded.all fun s => !closed.contains s) = true := survives
    have clean := List.all_eq_true.mp all s (complete s read)
    simp [erased] at clean

/-- **Once the pass settles, no home in the scope holds an answer deriving from what the erase closes.** `walked` is what
`WitnessCustody.no_surviving_fill` leaves: an answer still held was admitted after the home's fence, or the walk judged
it and kept it. A home whose disposal settled holds nothing. -/
theorem settled_scope_holds_no_answer {Db : Type} (scope : List Db) (home : Db → Home) (held : Db → List Answer)
    (fence : Db → Nat) {mask : Nat → List Nat} {closed : List Nat} {marked : Nat}
    (grows : ∀ i j, i ≤ j → ∀ s ∈ mask i, s ∈ mask j) (published : ∀ s ∈ closed, s ∈ mask marked)
    (ordered : ∀ db ∈ scope, marked ≤ fence db)
    (complete : ∀ db ∈ scope, ∀ a ∈ held db, a.Complete) (bound : ∀ db ∈ scope, ∀ a ∈ held db, a.Bound mask)
    (walked : ∀ db ∈ scope, ∀ a ∈ held db, fence db ≤ a.admitted ∨ kept closed (home db) a = true) :
    ∀ db ∈ scope, ∀ a ∈ held db, ¬ Touches closed a := by
  intro db inScope a present
  rcases walked db inScope a present with late | survives
  · exact late_answer_is_clean grows published (complete db inScope a present) (bound db inScope a present)
      (Nat.le_trans (ordered db inScope) late)
  · exact kept_is_clean (complete db inScope a present) survives

/-- **An answer that omits a unit it read outlives the walk.** A batch read that pruned the rows behind an answer's
dependencies recorded such answers. -/
theorem an_omitted_unit_survives :
    kept [7] .imaged ⟨0, 0, [7], []⟩ = true ∧ Touches [7] ⟨0, 0, [7], []⟩ :=
  ⟨rfl, 7, by simp, by simp⟩

/-- **A walk of the members alone leaves a lost predecessor's answers.** Database 1 is in the scope but has no image, so
it is no member. -/
theorem a_walk_of_the_members_misses_a_lost_home :
    ∃ held : Nat → List Answer, (∀ db ∈ [0], ∀ a ∈ held db, ¬ Touches [7] a) ∧
      ∃ db ∈ [0, 1], ∃ a ∈ held db, Touches [7] a :=
  ⟨fun db => if db = 0 then [] else [⟨0, 0, [7], [7]⟩], by simp, 1, by simp, ⟨0, 0, [7], [7]⟩, by simp,
    7, by simp, by simp⟩

end RTDB.Erase.Answers
