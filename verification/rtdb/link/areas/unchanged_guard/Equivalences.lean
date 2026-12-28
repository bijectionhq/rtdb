import RTDB.Link.Generated
import RTDB.System.Compose.StoredHistory
import RTDB.Transaction.GuardAnswers

/-! The premises of an admitted `unchanged` guard. `only_images_moved` is what the area `change_images` concludes of
`rtdb_typed_engine::judge::row_history::changed_slices`, and `saw_nothing` and `none_picked` what `judge::unchanged::unchanged_conflict`
ensures when it finds no conflict. `a_guard_that_production_passed_keeps_its_answer` joins the two contracts. `StoredHistory`
builds its evidence from the log. -/

namespace RTDB.Link.unchanged_guard

open RTDB.Transaction RTDB.System.Compose

theorem link_recorded_boundary (total rows : Option (Option Int)) :
    recorded_boundary total rows = GuardAnswers.recordedBoundary total rows := by
  cases total <;> rfl

theorem link_asked_until (isGuard : Bool) (now : Int) :
    asked_until isGuard now = GuardAnswers.guardLimit isGuard now := by
  cases isGuard <;> simp [asked_until, GuardAnswers.guardLimit]

theorem link_within_walk (expiry : Int) (limit : Option Int) :
    within_walk expiry limit ↔ GuardAnswers.expiryInWalk expiry limit := by
  cases limit <;> simp [within_walk, GuardAnswers.expiryInWalk]

theorem link_witness_boundary_invalidated (boundary : Option Int) (now : Int) :
    witness_boundary_invalidated boundary now ↔ GuardAnswers.boundaryReached boundary now := by
  cases boundary <;> simp [witness_boundary_invalidated, GuardAnswers.boundaryReached]

#print axioms link_recorded_boundary
#print axioms link_asked_until
#print axioms link_within_walk
#print axioms link_witness_boundary_invalidated
#print axioms GuardAnswers.recorded_no_end
#print axioms GuardAnswers.guard_expiry_prefix

theorem link_generation_holds_spec (current : Option Nat) (expected : Nat) :
    generation_holds_spec current expected ↔ UnchangedAnswer.GenerationHolds current expected := by
  rfl

#print axioms link_generation_holds_spec
#print axioms UnchangedAnswer.missing_generation_refuses

def claimOf : UnchangedAnswer.GuardClaim → Claim
  | .absent => .Absent
  | .unchanged since => .Unchanged since

theorem link_registry_at_spec (claim : UnchangedAnswer.GuardClaim) :
    registry_at_spec (claimOf claim) = UnchangedAnswer.registryBasis claim := by
  cases claim <;> rfl

#print axioms link_registry_at_spec
#print axioms UnchangedAnswer.registry_names_only_the_claimed_cut

theorem link_is_of_window_spec (since through : Nat) (registry wholesale redacted : Option Nat) :
    is_of_window_spec since through registry wholesale redacted ↔
      UnchangedAnswer.EvidenceWindow since through registry wholesale redacted := by
  cases registry <;> cases wholesale <;> cases redacted <;>
    simp [is_of_window_spec, held_by, UnchangedAnswer.EvidenceWindow, UnchangedAnswer.NoneAfter]

theorem link_tells_of_an_erase_spec (since : Nat) (redacted : Option Nat) :
    tells_of_an_erase_spec since redacted ↔ UnchangedAnswer.DisclosesErase since redacted := by
  cases redacted <;>
    simp [tells_of_an_erase_spec, held_by, UnchangedAnswer.DisclosesErase, UnchangedAnswer.NoneAfter]

#print axioms link_is_of_window_spec
#print axioms link_tells_of_an_erase_spec
#print axioms UnchangedAnswer.disclosed_erase_is_in_the_suffix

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
  simp only [at_basis]
  constructor
  · rintro ⟨some_, inside, start, stop⟩
    exact ⟨some_, fun t low high => (link_on_top _ _ _ _).mp (inside t ⟨low, high⟩),
      fun held => start ((link_on_top _ _ _ _).mpr held), fun held => stop ((link_on_top _ _ _ _).mpr held)⟩
  · rintro ⟨some_, inside, start, stop⟩
    exact ⟨some_, fun t range => (link_on_top _ _ _ _).mpr (inside t range.1 range.2),
      fun held => start ((link_on_top _ _ _ _).mp held), fun held => stop ((link_on_top _ _ _ _).mp held)⟩

theorem link_at_head (history : List Past) (span : Span) :
    at_head history span ↔ RowHistory.AtHead (history.map pastOf) (sliceOf span) := by
  simp only [at_head]
  constructor
  · rintro ⟨some_, inside, start, stop⟩
    exact ⟨some_, fun t low high => (link_stands _ _ _).mp (inside t ⟨low, high⟩),
      fun held => start ((link_stands _ _ _).mpr held), fun held => stop ((link_stands _ _ _).mpr held)⟩
  · rintro ⟨some_, inside, start, stop⟩
    exact ⟨some_, fun t range => (link_stands _ _ _).mpr (inside t range.1 range.2),
      fun held => start ((link_stands _ _ _).mp held), fun held => stop ((link_stands _ _ _).mp held)⟩

open Classical in
/-- The step that `RowHistory.evidence` takes for each named key, from what the area `change_images` concludes of
`changed_slices` (`the_slices_handed_over_are_all_that_changed`). -/
theorem steps_from_the_contract {history : List Past} {basis : Nat} {image : Span → Bool}
    (contract : only_images_moved (fun span : Span => decide (at_basis history basis span))
      (fun span => decide (at_head history span)) image) :
    UnchangedAnswer.OnlyImagesMoved (RowHistory.AtBasis (history.map pastOf) basis)
      (RowHistory.AtHead (history.map pastOf)) (fun slice => image ⟨slice.lo, slice.hi, slice.version⟩ = true) := by
  have found := (link_only_images_moved _ _ _).mp contract
  refine ⟨fun slice was gone => ?_, fun slice stands_ fresh => ?_⟩
  · exact found.1 ⟨slice.lo, slice.hi, slice.version⟩ (decide_eq_true ((link_at_basis _ _ _).mpr was))
      fun stays => gone ((link_at_head _ _).mp (of_decide_eq_true stays))
  · exact found.2 ⟨slice.lo, slice.hi, slice.version⟩ (decide_eq_true ((link_at_head _ _).mpr stands_))
      fun was => fresh ((link_at_basis _ _ _).mp (of_decide_eq_true was))

/-! ### One stored version (`judge/row_history.rs`) -/

def kindOf : Kind → StoredHistory.Kind
  | .Put expires => .put expires
  | .Blank => .blank
  | .Erase => .erase

def masksOf (masks : Masks) : StoredHistory.Masks :=
  ⟨leftOf masks.basis, masks.later.map fun hidden => ⟨leftOf hidden.left, hidden.«at»⟩, leftOf masks.now⟩

def storedOf {W : Type} (stored : Stored W) : StoredHistory.Stored :=
  ⟨stored.lo, stored.hi, kindOf stored.kind, masksOf stored.masks, stored.«at»⟩

private theorem left_of_is_injective {a b : Left} (same : leftOf a = leftOf b) : a = b := by
  cases a <;> cases b <;> simp_all [leftOf]

theorem link_joined (first second : Left) :
    leftOf (joined first second) = StoredHistory.joined (leftOf first) (leftOf second) := by
  cases first <;> cases second <;> simp [joined, StoredHistory.joined, leftOf]

theorem link_left_later (masks : Masks) : leftOf (left_later masks) = StoredHistory.leftLater (masksOf masks) := by
  obtain ⟨basis, later, now⟩ := masks
  cases later <;> simp [left_later, StoredHistory.leftLater, masksOf, leftOf]

theorem link_explained {W : Type} (stored : Stored W) :
    explained stored.kind stored.masks ↔ StoredHistory.Explained (storedOf stored) := by
  obtain ⟨lo, hi, kind, masks, at_, written⟩ := stored
  cases kind with
  | Put expires =>
    have told : StoredHistory.Explained (storedOf ⟨lo, hi, .Put expires, masks, at_, written⟩) ↔
        leftOf masks.now = StoredHistory.joined (leftOf masks.basis) (StoredHistory.leftLater (masksOf masks)) :=
      ⟨fun all => all ⟨expires, rfl⟩, fun same _ => same⟩
    rw [told, ← link_left_later, ← link_joined]
    simp only [explained, is_put, forall_const]
    exact ⟨fun same => congrArg leftOf same, left_of_is_injective⟩
  | Blank => simp [explained, is_put, StoredHistory.Explained, storedOf, kindOf]
  | Erase => simp [explained, is_put, StoredHistory.Explained, storedOf, kindOf]

theorem link_gone {W : Type} (stored : Stored W) :
    gone stored.kind stored.masks ↔ StoredHistory.gone (storedOf stored) = true := by
  obtain ⟨lo, hi, kind, ⟨basis, later, now⟩, at_, written⟩ := stored
  cases kind <;> cases basis <;> cases now <;>
    simp [gone, ends_row, StoredHistory.gone, storedOf, kindOf, masksOf, leftOf]

theorem link_live (expires : Option Int) (at_ : Int) : live expires at_ ↔ StoredHistory.live expires at_ = true := by
  cases expires <;> simp [live, StoredHistory.live]

theorem link_witness_held_spec (instant : Option Int) (expiry : Int) :
    witness_held_spec instant expiry ↔ StoredHistory.witnessHeld instant expiry := by
  cases instant <;> simp [witness_held_spec, StoredHistory.witnessHeld, StoredHistory.live]

#print axioms link_witness_held_spec
#print axioms StoredHistory.withdrawal_disappears_iff
#print axioms StoredHistory.expired_at_read

theorem link_past_of {W : Type} (stored : Stored W) (clock : Int) :
    pastOf (past_of stored.lo stored.hi stored.kind stored.masks clock) = StoredHistory.past clock (storedOf stored) := by
  obtain ⟨lo, hi, kind, ⟨basis, later, now⟩, at_, written⟩ := stored
  cases kind <;> cases basis <;>
    simp [past_of, pastOf, ends_row, link_live, StoredHistory.past, StoredHistory.shows, storedOf, kindOf, masksOf, leftOf]

private theorem first_is {T : Type} [Nonempty T] (first : T) (rest : List T) : seqIndex (first :: rest) 0 = first := by
  simp [seqIndex]

theorem link_pasts {W : Type} [Nonempty W] (clock : Int) : ∀ stored : List (Stored W),
    (pasts stored clock).map pastOf = StoredHistory.pasts clock (stored.map storedOf)
  | [] => by rw [pasts]; simp [StoredHistory.pasts]
  | first :: rest => by
    have later := link_pasts clock rest
    rw [pasts]
    by_cases taken : gone first.kind first.masks
    · have same := (link_gone first).mp taken
      simp [first_is, taken, StoredHistory.pasts, same, later]
    · have same := Bool.eq_false_of_ne_true fun both => taken ((link_gone first).mpr both)
      simp [first_is, taken, StoredHistory.pasts, same, later, link_past_of]

theorem link_settled {W : Type} [Nonempty W] : ∀ stored : List (Stored W),
    settled stored = StoredHistory.settled (stored.map storedOf)
  | [] => by rw [settled]; simp [StoredHistory.settled]
  | first :: rest => by
    have later := link_settled rest
    have placed : optionSome first.«at» ↔ (storedOf first).at_.isSome = true := by
      show first.«at» ≠ none ↔ first.«at».isSome = true
      cases first.«at» <;> simp
    rw [settled]
    by_cases taken : gone first.kind first.masks
    · have same := (link_gone first).mp taken
      simp [first_is, taken, StoredHistory.settled, same, later]
    · have same := Bool.eq_false_of_ne_true fun both => taken ((link_gone first).mpr both)
      simp [first_is, taken, StoredHistory.settled, same, later, placed]

open Classical in
/-- **An `unchanged` guard that production passed keeps its answer.** `judged` is `judged_from_the_contract`. `contract` is
what `changed_slices` ensures of the versions `told` that were read of each row which the change index names, with `handed` as
its Verus statement has it, and `given` reads its payload and position there. `at_` is what `Question::at` ensures, and `aged`
the order of the log's times. `StoredHistory.sources` builds the sources of the evidence. What stays with the caller is
`decoded`, that the versions are those of the log, and what `reads` and `seeks` say of the predecessor's reads. -/
theorem a_guard_that_production_passed_keeps_its_answer {W Rec K V R : Type} [Nonempty W] [DecidableEq K]
    {means : StoredHistory.Meaning Rec K V} {place : R → K} {entry : R → Nat → K} {f : Nat → Rec} {since m mark : Nat}
    {old : K → RTDB.Read.VisibleWindow.Version V → RowHistory.Left} {held : K → List (RTDB.Read.VisibleWindow.Version V)}
    {floor through : K → Nat} {sought listed : K → Prop} {expiries looked : R → Prop}
    {reading : GuardAnswers.Reading (R × RowHistory.Slice)} {select : GuardAnswers.Select (R × RowHistory.Slice)}
    {until_ : Option Int} {read clock commit : Int} {registry wholesale redacted : Option Nat}
    {told : R → List (Stored W)} {handed : R → Span → Bool} {images : Nat × (R × RowHistory.Slice) → Prop}
    (decoded : ∀ r, (told r).map storedOf = StoredHistory.events means place f since m old held r)
    (reads : UnchangedAnswer.NoneAfter wholesale since →
      StoredHistory.Reads means place entry f since m mark old held floor through sought listed)
    (seeks : StoredHistory.Seeks means place f since m old held expiries looked reading select read clock commit)
    (contract : ∀ r, StoredHistory.Named entry since m listed r →
      only_images_moved (fun span : Span => decide (at_basis (pasts (told r) clock) (settled (told r)) span))
        (fun span => decide (at_head (pasts (told r) clock) span)) (handed r))
    (given : ∀ r span, handed r span = true → ∃ at_, images (at_, (r, sliceOf span)) ∧ since < at_)
    (judged : GuardAnswers.Judged reading select until_ commit since registry wholesale redacted images
      (fun row => expiries row.1 ∧
        RowHistory.AtHead (StoredHistory.pasts clock (StoredHistory.events means place f since m old held row.1)) row.2 ∧
        reading.expires row ≠ none ∧ ¬ reading.dead clock row)
      (fun row => looked row.1 ∧
        RowHistory.AtHead (StoredHistory.pasts clock (StoredHistory.events means place f since m old held row.1)) row.2))
    (at_ : ∀ instant, select = .present instant → read = instant ∧ instant ≤ commit ∧ reaches until_ commit)
    (aged : clock ≤ commit) (row : R × RowHistory.Slice) :
    UnchangedAnswer.answer
        (RowHistory.before (fun r => StoredHistory.pasts clock (StoredHistory.events means place f since m old held r))
          fun r => StoredHistory.settled (StoredHistory.events means place f since m old held r))
        (reading.holds select) reading.dead read clock row ↔
      UnchangedAnswer.answer
        (RowHistory.after fun r => StoredHistory.pasts clock (StoredHistory.events means place f since m old held r))
        (reading.holds select) reading.dead commit commit row := by
  have steps : ∀ r, StoredHistory.Named entry since m listed r →
      UnchangedAnswer.OnlyImagesMoved
        (RowHistory.AtBasis (StoredHistory.pasts clock (StoredHistory.events means place f since m old held r))
          (StoredHistory.settled (StoredHistory.events means place f since m old held r)))
        (RowHistory.AtHead (StoredHistory.pasts clock (StoredHistory.events means place f since m old held r)))
        (fun slice => handed r ⟨slice.lo, slice.hi, slice.version⟩ = true) := by
    intro r named
    have step := steps_from_the_contract (contract r named)
    rw [link_pasts, link_settled, decoded] at step
    exact step
  exact GuardAnswers.a_passed_unchanged_guard_keeps_its_answer judged
    (RowHistory.evidence steps (StoredHistory.sources means reads seeks
      fun r slice _ pictured => given r ⟨slice.lo, slice.hi, slice.version⟩ pictured))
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
#print axioms link_joined
#print axioms link_left_later
#print axioms link_explained
#print axioms link_gone
#print axioms link_live
#print axioms link_past_of
#print axioms link_pasts
#print axioms link_settled
#print axioms a_guard_that_production_passed_keeps_its_answer

end RTDB.Link.unchanged_guard
