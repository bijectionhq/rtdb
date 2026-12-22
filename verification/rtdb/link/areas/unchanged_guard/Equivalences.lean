import RTDB.Link.Generated
import RTDB.Transaction.RowHistory

/-! The premises of an admitted `unchanged` guard. `only_images_moved` is what the area `change_images` concludes of
`rtdb_index::derive::row_changes::row_changes`, and `saw_nothing` and `none_picked` what `judge::unchanged::unchanged_conflict`
ensures when it finds no conflict. `a_guard_that_production_passed_keeps_its_answer` joins the two contracts. What it still
takes is `RowHistory.Sources`. -/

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

/-! ### The judge's questions (`judge/unchanged.rs`) -/

theorem link_dead (expires : Option Int) (at_ : Int) : dead expires at_ ↔ GuardAnswers.ended expires at_ := by
  cases expires <;> simp [dead, GuardAnswers.ended]

theorem link_asked (present until_ : Option Int) (admitted : Bool) (lo : Int) (hi : Option Int) :
    asked present until_ admitted lo hi ↔ GuardAnswers.wanted present until_ (admitted = true) lo hi := by
  cases present with
  | none => simp [asked, GuardAnswers.wanted]
  | some instant => simpa [asked, GuardAnswers.wanted] using link_meets lo hi instant until_

theorem link_moves (present : Option Int) (commit lo : Int) (hi expires : Option Int) :
    moves present commit lo hi expires ↔ GuardAnswers.crosses present commit lo hi expires := by
  cases present with
  | none => simp [moves, GuardAnswers.crosses]
  | some instant => simp [moves, GuardAnswers.crosses, link_dead, link_crossed]

open Classical in
/-- `GuardAnswers.Judged` from what `unchanged_conflict` ensures where it answers that there is no conflict. `chosen` and
`admitted` are its caller's two answers about a version. -/
theorem judged_from_the_contract {R : Type} [Nonempty R] {reading : GuardAnswers.Reading R} {select : GuardAnswers.Select R}
    {until_ : Option Int} {commit : Int} {since : Nat} {registry wholesale redacted : Option Nat} {images : Nat × R → Bool}
    {expiring stored admitted chosen : R → Bool} (same : ∀ row, reading.chosen row ↔ chosen row = true)
    (fits : ∀ admits, select = .fixed admits → ∀ row, admits row → admitted row = true)
    (image : none_picked (fun image : Nat × R => decide (images image = true ∧ since < image.1)) fun image =>
      decide (asked select.instant until_ (admitted image.2) (reading.lo image.2) (reading.hi image.2) ∧
        chosen image.2 = true))
    (expiry : none_picked expiring fun row =>
      decide ((asked select.instant until_ (admitted row) (reading.lo row) (reading.hi row) ∧
        dead (reading.expires row) commit) ∧ chosen row = true))
    (movement : none_picked stored fun row =>
      decide ((asked select.instant until_ (admitted row) (reading.lo row) (reading.hi row) ∧
        moves select.instant commit (reading.lo row) (reading.hi row) (reading.expires row)) ∧ chosen row = true))
    (nothing : saw_nothing registry wholesale redacted none false false since) :
    GuardAnswers.Judged reading select until_ commit since registry wholesale redacted (fun image => images image = true)
      (fun row => expiring row = true) (fun row => stored row = true) := by
  refine GuardAnswers.Judged.of_contract (admitted := fun row => admitted row = true) fits ?_ ?_ ?_
    ((link_saw_nothing _ _ _ _ _ _ _).mp nothing)
  · intro found held ⟨within, selected⟩
    exact (link_none_picked _ _).mp image found (decide_eq_true held)
      (decide_eq_true ⟨(link_asked _ _ _ _ _).mpr within, (same _).mp selected⟩)
  · intro row held ⟨⟨within, gone⟩, selected⟩
    exact (link_none_picked _ _).mp expiry row held
      (decide_eq_true ⟨⟨(link_asked _ _ _ _ _).mpr within, (link_dead _ _).mpr gone⟩, (same _).mp selected⟩)
  · intro row held ⟨⟨within, crossed_⟩, selected⟩
    exact (link_none_picked _ _).mp movement row held
      (decide_eq_true ⟨⟨(link_asked _ _ _ _ _).mpr within, (link_moves _ _ _ _ _).mpr crossed_⟩, (same _).mp selected⟩)

/-! ### The history of one row (`derive/row_changes.rs`) -/

def leftOf : Left → RowHistory.Left
  | .Whole => .whole
  | .Empty => .empty
  | .Nothing => .nothing

def pastOf (past : Past) : RowHistory.Past := ⟨past.lo, past.hi, past.shows, past.erases, leftOf past.left⟩

def sliceOf (span : Span) : RowHistory.Slice := ⟨span.lo, span.hi, span.version⟩

theorem link_defines (past : Past) (at_ : Int) : defines past at_ ↔ RowHistory.Defines (pastOf past) at_ := by
  simp [defines, RowHistory.Defines, pastOf]

theorem link_puts (past : Past) : puts past ↔ RowHistory.Puts (pastOf past) := by
  simp [puts, RowHistory.Puts, pastOf]

private theorem whole_iff (past : Past) : past.left = Left.Whole ↔ (pastOf past).left = .whole := by
  cases left : past.left <;> simp [pastOf, leftOf, left]

private theorem nothing_iff (past : Past) : past.left = Left.Nothing ↔ (pastOf past).left = .nothing := by
  cases left : past.left <;> simp [pastOf, leftOf, left]

private theorem past_at (history : List Past) (version : Nat) (inside : version < history.length) :
    (history.map pastOf)[version]? = some (pastOf (seqIndex history (version : Int))) := by
  have held : history[version]? = some (seqIndex history (version : Int)) := by
    rw [seqIndex, ite_eq_left (by omega : (0 : Int) ≤ (version : Int)), Int.toNat_natCast,
      List.getElem?_eq_getElem inside]
    rfl
  rw [List.getElem?_map, held]
  rfl

theorem link_on_top (history : List Past) (count version : Nat) (at_ : Int) :
    on_top history count version at_ ↔ RowHistory.OnTop (history.map pastOf) count version at_ := by
  constructor
  · intro all
    simp only [on_top, and_assoc] at all
    obtain ⟨_, below, within, shows_, defined, newest⟩ := all
    refine ⟨by omega, by rw [List.length_map]; omega,
      ⟨_, past_at history version (by omega), (link_puts _).mp shows_, (link_defines _ _).mp defined⟩,
      fun newer past above upto found defined_ => ?_⟩
    obtain rfl := Option.some.inj (found.symm.trans (past_at history newer (by omega)))
    exact newest (newer : Int) ⟨by omega, by omega⟩ ((link_defines _ _).mpr defined_)
  · rintro ⟨below, within, ⟨past, found, shows_, defined⟩, newest⟩
    rw [List.length_map] at within
    obtain rfl := Option.some.inj (found.symm.trans (past_at history version (by omega)))
    simp only [on_top, and_assoc]
    refine ⟨by omega, by omega, by omega, (link_puts _).mpr shows_, (link_defines _ _).mpr defined, fun newer range defined_ => ?_⟩
    obtain ⟨n, rfl⟩ := Int.eq_ofNat_of_zero_le (by omega : 0 ≤ newer)
    exact newest n _ (by omega) (by omega) (past_at history n (by omega)) ((link_defines _ _).mp defined_)

theorem link_stands (history : List Past) (version : Nat) (at_ : Int) :
    stands history version at_ ↔ RowHistory.Stands (history.map pastOf) version at_ := by
  constructor
  · intro all
    simp only [stands, and_assoc] at all
    obtain ⟨_, within, shows_, whole, defined, newest⟩ := all
    refine ⟨⟨_, past_at history version (by omega), (link_puts _).mp shows_, (whole_iff _).mp whole,
      (link_defines _ _).mp defined⟩, fun newer past above found stays defined_ => ?_⟩
    obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp found
    rw [List.length_map] at inside
    obtain rfl := Option.some.inj (found.symm.trans (past_at history newer inside))
    exact newest (newer : Int) ⟨by omega, by omega, fun gone => stays ((nothing_iff _).mp gone)⟩ ((link_defines _ _).mpr defined_)
  · rintro ⟨⟨past, found, shows_, whole, defined⟩, newest⟩
    obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp found
    rw [List.length_map] at inside
    obtain rfl := Option.some.inj (found.symm.trans (past_at history version inside))
    simp only [stands, and_assoc]
    refine ⟨by omega, by omega, (link_puts _).mpr shows_, (whole_iff _).mpr whole, (link_defines _ _).mpr defined,
      fun newer range defined_ => ?_⟩
    obtain ⟨above, upto, stays⟩ := range
    obtain ⟨n, rfl⟩ := Int.eq_ofNat_of_zero_le (by omega : 0 ≤ newer)
    exact newest n _ (by omega) (past_at history n (by omega)) (fun gone => stays ((nothing_iff _).mpr gone))
      ((link_defines _ _).mp defined_)

theorem link_at_basis (history : List Past) (basis : Nat) (span : Span) :
    at_basis history basis span ↔ RowHistory.AtBasis (history.map pastOf) basis (sliceOf span) := by
  simp only [at_basis, and_assoc]
  constructor
  · rintro ⟨some_, inside, start, stop⟩
    exact ⟨some_, fun t low high => (link_on_top _ _ _ _).mp (inside t ⟨low, high⟩),
      fun held => start ((link_on_top _ _ _ _).mpr held), fun held => stop ((link_on_top _ _ _ _).mpr held)⟩
  · rintro ⟨some_, inside, start, stop⟩
    exact ⟨some_, fun t range => (link_on_top _ _ _ _).mpr (inside t range.1 range.2),
      fun held => start ((link_on_top _ _ _ _).mp held), fun held => stop ((link_on_top _ _ _ _).mp held)⟩

theorem link_at_head (history : List Past) (span : Span) :
    at_head history span ↔ RowHistory.AtHead (history.map pastOf) (sliceOf span) := by
  simp only [at_head, and_assoc]
  constructor
  · rintro ⟨some_, inside, start, stop⟩
    exact ⟨some_, fun t low high => (link_stands _ _ _).mp (inside t ⟨low, high⟩),
      fun held => start ((link_stands _ _ _).mpr held), fun held => stop ((link_stands _ _ _).mpr held)⟩
  · rintro ⟨some_, inside, start, stop⟩
    exact ⟨some_, fun t range => (link_stands _ _ _).mpr (inside t range.1 range.2),
      fun held => start ((link_stands _ _ _).mp held), fun held => stop ((link_stands _ _ _).mp held)⟩

/-- An image of `row_changes` over the slices of the model. -/
def Pictured (images : List Image) (since : Nat) (slice : RowHistory.Slice) : Prop :=
  pictured images since ⟨slice.lo, slice.hi, slice.version⟩

open Classical in
/-- The step that `RowHistory.evidence` takes for each named key, from what the area `change_images` concludes of
`row_changes` (`a_rows_images_are_all_that_its_history_changed`). -/
theorem steps_from_the_contract {history : List Past} {basis since : Nat} {images : List Image}
    (contract : only_images_moved (fun span : Span => decide (at_basis history basis span))
      (fun span => decide (at_head history span)) fun span => decide (pictured images since span)) :
    UnchangedAnswer.OnlyImagesMoved (RowHistory.AtBasis (history.map pastOf) basis)
      (RowHistory.AtHead (history.map pastOf)) (Pictured images since) := by
  have found := (link_only_images_moved _ _ _).mp contract
  refine ⟨fun slice was gone => ?_, fun slice stands_ fresh => ?_⟩
  · exact of_decide_eq_true (found.1 ⟨slice.lo, slice.hi, slice.version⟩ (decide_eq_true ((link_at_basis _ _ _).mpr was))
      fun stays => gone ((link_at_head _ _).mp (of_decide_eq_true stays)))
  · exact of_decide_eq_true (found.2 ⟨slice.lo, slice.hi, slice.version⟩ (decide_eq_true ((link_at_head _ _).mpr stands_))
      fun was => fresh ((link_at_basis _ _ _).mp (of_decide_eq_true was)))

open Classical in
/-- **An `unchanged` guard that production passed keeps its answer.** `judged` is `judged_from_the_contract`, `contract` is
the conclusion about `row_changes` for each key that the change index names, and `at_` is what `Question::at` ensures.
`aged` is the order of the log's times. `sources` is open, and `RowHistory.Sources` says why for each of its fields. -/
theorem a_guard_that_production_passed_keeps_its_answer {K : Type} {reading : GuardAnswers.Reading (K × RowHistory.Slice)}
    {select : GuardAnswers.Select (K × RowHistory.Slice)} {until_ : Option Int} {read clock commit : Int} {since : Nat}
    {registry wholesale redacted : Option Nat} {history : K → List Past} {basis : K → Nat} {named : K → Prop}
    {out : K → List Image} {images : Nat × (K × RowHistory.Slice) → Prop} {expiring stored : K × RowHistory.Slice → Prop}
    (judged : GuardAnswers.Judged reading select until_ commit since registry wholesale redacted images expiring stored)
    (contract : ∀ key, named key → only_images_moved (fun span : Span => decide (at_basis (history key) (basis key) span))
      (fun span => decide (at_head (history key) span)) fun span => decide (pictured (out key) since span))
    (sources : RowHistory.Sources reading select read clock commit since wholesale redacted
      (fun key => (history key).map pastOf) basis named (fun key => Pictured (out key) since) images expiring stored)
    (at_ : ∀ instant, select = .present instant → read = instant ∧ instant ≤ commit ∧ reaches until_ commit)
    (aged : clock ≤ commit) (row : K × RowHistory.Slice) :
    UnchangedAnswer.answer (RowHistory.before (fun key => (history key).map pastOf) basis) (reading.holds select)
        reading.dead read clock row ↔
      UnchangedAnswer.answer (RowHistory.after fun key => (history key).map pastOf) (reading.holds select)
        reading.dead commit commit row :=
  GuardAnswers.a_passed_unchanged_guard_keeps_its_answer judged
    (RowHistory.evidence (fun key found => steps_from_the_contract (contract key found)) sources)
    (fun instant is => have ⟨same, ordered, past⟩ := at_ instant is
      ⟨same, ordered, (link_reaches _ _).mp past⟩) aged row

#print axioms link_none_picked
#print axioms link_shown
#print axioms link_meets
#print axioms link_reaches
#print axioms link_crossed
#print axioms link_only_images_moved
#print axioms link_none_after
#print axioms link_saw_nothing
#print axioms link_dead
#print axioms link_asked
#print axioms link_moves
#print axioms judged_from_the_contract
#print axioms link_on_top
#print axioms link_stands
#print axioms link_at_basis
#print axioms link_at_head
#print axioms steps_from_the_contract
#print axioms a_guard_that_production_passed_keeps_its_answer

end RTDB.Link.unchanged_guard
