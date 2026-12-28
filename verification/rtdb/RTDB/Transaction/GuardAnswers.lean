import RTDB.Transaction.UnchangedAnswer

set_option autoImplicit false

/-!
# RTDB.Transaction.GuardAnswers

What each guard of an admitted commit says. A commit is admitted only when no guard finds a conflict (Verus
`an_admitted_batch_left_no_guard_in_conflict`), and then:

* `unchanged`: the predicate selects at the commit what it selected at the read
  (`a_passed_unchanged_guard_keeps_its_answer`, from the contract of `unchanged_conflict` and from
  `Evidence`, which `RowHistory.evidence` builds).
* `absent`: the predicate selects no row at the commit (`an_absent_guard_finds_none`). It names no read.
* `witnessed`: the answer of the read stands, as it was asked (`a_witnessed_guard_keeps_its_answer`). A read at an
  instant `t` keeps its answer at `t`. If the caller needs the present of the commit, it adds an `unchanged` guard over a
  present selection.
  The expiry that a witness names is the first instant at which time alone can change its answer
  (`a_witness_stands_until_its_first_expiry`). A guard on an answer asks at the clock of the answer, which stays at the
  frame of a total that has a fixed one (`RecordedAnswer::clock_at_ordering`).
* `answer`: the recorded answer is the answer at the commit, whether or not a row under it changed
  (`an_answer_guard_keeps_its_answer`).
* `global`: the record has the value it had at the read, and no version between the two wrote it
  (`a_global_guard_keeps_its_value`, `a_global_guard_saw_no_change`).

A place set that a registry selects is resolved once, at the guard's basis, over a fixed valid window. A registry with
valid time can select other places at the commit without a write, and no guard judges that. The definition of such a
registry has no row expiry (`membership_columns`). A caller whose registry has valid time must cover that case itself.

Rust: `rtdb_typed_engine::judge::guard_conflict`, `rtdb_tx` `adapter_resolve::{witness, predecessor}` and
`DbHead::global_generation_at`. Positions are versions.
-/

namespace RTDB.Transaction.GuardAnswers

open UnchangedAnswer

/-! ## `unchanged` -/

section Rows

variable {R : Type}

/-- What each input of the judge says when it reports nothing (Verus
`unchanged_conflict`). A change of the whole table or an erase after the basis would
leave images out, so the images are whole only without one. -/
structure Asked (before after changed : R → Prop) (holds dead : Int → R → Prop) (read clock commit : Int)
    (since : Nat) (wholesale redacted image : Option Nat) (expired moved : Bool) : Prop where
  whole : NoneAfter wholesale since → NoneAfter redacted since → OnlyImagesMoved before after changed
  images : image = none → ∀ row, changed row → ¬ holds read row ∧ ¬ holds commit row
  expiry : expired = false → ∀ row, before row → after row → holds read row → ¬ dead clock row → ¬ dead commit row
  moves : moved = false → ∀ row, after row → ¬ dead commit row → (holds read row ↔ holds commit row)

theorem an_admitted_unchanged_guard_keeps_its_answer {before after changed : R → Prop} {holds dead : Int → R → Prop}
    {read clock commit : Int} {since : Nat} {registry wholesale redacted image : Option Nat} {expired moved : Bool}
    (asked : Asked before after changed holds dead read clock commit since wholesale redacted image expired moved)
    (nothing : SawNothing registry wholesale redacted image expired moved since)
    (expiry : ∀ row, dead clock row → dead commit row) (row : R) :
    answer before holds dead read clock row ↔ answer after holds dead commit commit row := by
  obtain ⟨_, noImage, noWhole, noErase, noExpiry, noMove⟩ := nothing
  have only := asked.whole noWhole noErase
  exact an_unchanged_guard_keeps_its_answer
    ⟨only.1, only.2, asked.images noImage, asked.expiry noExpiry, asked.moves noMove⟩ expiry row

/-! ### What the predecessor shows, judged

`Asked` above is what the judge's verdict means. `Judged.asked` builds it from the contract of the one function that
gives the verdict (Verus `unchanged_conflict`) and from what the predecessor has to show it (`Evidence`).
-/

/-- `[lo, hi)` holds `t`, and an open end holds for ever (link `link_shown`). -/
def shown (lo : Int) (hi : Option Int) (t : Int) : Prop := lo ≤ t ∧ ∀ e, hi = some e → t < e

/-- Each of `[lo, hi)` and `[since, until_)` starts before the other ends (link `link_meets`). -/
def meets (lo : Int) (hi : Option Int) (since : Int) (until_ : Option Int) : Prop :=
  (∀ e, hi = some e → since < e) ∧ ∀ e, until_ = some e → lo < e

/-- The window ends past the commit (link `link_reaches`, ensured by `instants::through`). -/
def reaches (until_ : Option Int) (commit : Int) : Prop := ∀ e, until_ = some e → commit < e

/-- The version holds at only one of the two instants (link `link_crossed`). -/
def crossed (lo : Int) (hi : Option Int) (present commit : Int) : Prop :=
  (shown lo hi present ∧ ¬ shown lo hi commit) ∨ (¬ shown lo hi present ∧ shown lo hi commit)

theorem held_versions_meet {lo : Int} {hi until_ : Option Int} {present commit : Int} (ordered : present ≤ commit)
    (past : reaches until_ commit) (held : shown lo hi present ∨ shown lo hi commit) : meets lo hi present until_ := by
  constructor
  · intro e ends
    rcases held with now | later
    · exact now.2 e ends
    · exact Int.lt_of_le_of_lt ordered (later.2 e ends)
  · intro e ends
    have after := past e ends
    rcases held with now | later
    · exact Int.lt_of_le_of_lt (Int.le_trans now.1 ordered) after
    · exact Int.lt_of_le_of_lt later.1 after

/-- The version expired by `t` (link `link_dead`). -/
def ended (expires : Option Int) (t : Int) : Prop := ∃ e, expires = some e ∧ e ≤ t

/-- The guard's valid time can select the version at the read or at the commit: a guard of the present by the window
that ends at `until_`, and one of a fixed time where that time admits it (link `link_asked`). -/
def wanted (present until_ : Option Int) (admitted : Prop) (lo : Int) (hi : Option Int) : Prop :=
  match present with
  | some instant => meets lo hi instant until_
  | none => admitted

/-- Time alone took the version into the present or out of it (link `link_moves`). -/
def crosses (present : Option Int) (commit lo : Int) (hi expires : Option Int) : Prop :=
  match present with
  | some instant => ¬ ended expires commit ∧ crossed lo hi instant commit
  | none => False

/-- None of `rows` is `picked` (link `link_none_picked`). -/
def NonePicked {T : Type} (rows picked : T → Prop) : Prop := ∀ row, rows row → ¬ picked row

/-- The valid times a predicate selects: a fixed set, or the present of an instant, which moves on to the commit. -/
inductive Select (R : Type) where
  | fixed (admits : R → Prop)
  | present (instant : Int)

def Select.instant : Select R → Option Int
  | .fixed _ => none
  | .present instant => some instant

/-- How the judge reads a version. `chosen` is its identity, its place and the filter. -/
structure Reading (R : Type) where
  lo : R → Int
  hi : R → Option Int
  expires : R → Option Int
  chosen : R → Prop

namespace Reading

variable (reading : Reading R)

def holds : Select R → Int → R → Prop
  | .fixed admits, _, row => admits row ∧ reading.chosen row
  | .present _, t, row => shown (reading.lo row) (reading.hi row) t ∧ reading.chosen row

/-- The version expired by `t` (`Row::live_at`). -/
def dead (t : Int) (row : R) : Prop := ended (reading.expires row) t

/-- The predicate that the judge asks a changed version (`Ask::Changed`). -/
def asked (until_ : Option Int) : Select R → R → Prop
  | .fixed admits, row => admits row ∧ reading.chosen row
  | .present instant, row => meets (reading.lo row) (reading.hi row) instant until_ ∧ reading.chosen row

/-- The question that the judge asks a stored version (`Ask::Moved`). -/
def moves (until_ : Option Int) (commit : Int) : Select R → R → Prop
  | .fixed _, _ => False
  | .present instant, row => ¬ reading.dead commit row ∧
      crossed (reading.lo row) (reading.hi row) instant commit ∧ reading.asked until_ (.present instant) row

end Reading

/-- The contract of `unchanged_conflict` where it answers that there is no conflict. -/
structure Judged (reading : Reading R) (select : Select R) (until_ : Option Int) (commit : Int) (since : Nat)
    (registry wholesale redacted : Option Nat) (images : Nat × R → Prop) (expiring stored : R → Prop) : Prop where
  image : NonePicked (fun image => images image ∧ since < image.1) (fun image => reading.asked until_ select image.2)
  expiry : NonePicked expiring (fun row => reading.dead commit row ∧ reading.asked until_ select row)
  movement : NonePicked stored (reading.moves until_ commit select)
  nothing : SawNothing registry wholesale redacted none false false since

/-- `Judged` from the shape in which `unchanged_conflict` ensures it. The judge asks each version itself (`Question::asks`),
and its caller only says what the version holds, whether a fixed time admits it, and whether the filter selects it. -/
theorem Judged.of_contract {reading : Reading R} {select : Select R} {until_ : Option Int} {commit : Int} {since : Nat}
    {registry wholesale redacted : Option Nat} {images : Nat × R → Prop} {expiring stored : R → Prop} {admitted : R → Prop}
    (fits : ∀ admits, select = .fixed admits → ∀ row, admits row → admitted row)
    (image : NonePicked (fun image => images image ∧ since < image.1) fun image =>
      wanted select.instant until_ (admitted image.2) (reading.lo image.2) (reading.hi image.2) ∧ reading.chosen image.2)
    (expiry : NonePicked expiring fun row => (wanted select.instant until_ (admitted row) (reading.lo row) (reading.hi row) ∧
      ended (reading.expires row) commit) ∧ reading.chosen row)
    (movement : NonePicked stored fun row => (wanted select.instant until_ (admitted row) (reading.lo row) (reading.hi row) ∧
      crosses select.instant commit (reading.lo row) (reading.hi row) (reading.expires row)) ∧ reading.chosen row)
    (nothing : SawNothing registry wholesale redacted none false false since) :
    Judged reading select until_ commit since registry wholesale redacted images expiring stored := by
  have asks : ∀ row, reading.asked until_ select row →
      wanted select.instant until_ (admitted row) (reading.lo row) (reading.hi row) ∧ reading.chosen row := by
    intro row asked
    cases select with
    | fixed admits => exact ⟨fits admits rfl row asked.1, asked.2⟩
    | present instant => exact asked
  refine ⟨fun picked held asked => image picked held (asks picked.2 asked), fun row held both => ?_, fun row held moved => ?_,
    nothing⟩
  · have ⟨within, selected⟩ := asks row both.2
    exact expiry row held ⟨⟨within, both.1⟩, selected⟩
  · cases select with
    | fixed admits => exact moved
    | present instant => exact movement row held ⟨⟨moved.2.2.1, moved.1, moved.2.1⟩, moved.2.2.2⟩

/-- What the predecessor has to show. `RowHistory.evidence` builds it from the contract of `row_changes`. -/
structure Evidence (reading : Reading R) (select : Select R) (read clock commit : Int) (since : Nat)
    (wholesale redacted : Option Nat) (before after : R → Prop) (images : Nat × R → Prop) (expiring stored : R → Prop) :
    Prop where
  everyImage : NoneAfter wholesale since → NoneAfter redacted since →
    OnlyImagesMoved before after (fun row => ∃ at_, images (at_, row) ∧ since < at_)
  everyExpiring : ∀ row, before row → after row → reading.holds select read row → ¬ reading.dead clock row →
    reading.dead commit row → expiring row
  everyStored : ∀ instant, select = .present instant → ∀ row, after row → ¬ reading.dead commit row →
    reading.holds select read row ∨ reading.holds select commit row → stored row

theorem Judged.asked {reading : Reading R} {select : Select R} {until_ : Option Int} {read clock commit : Int} {since : Nat}
    {registry wholesale redacted : Option Nat} {before after : R → Prop} {images : Nat × R → Prop}
    {expiring stored : R → Prop}
    (judged : Judged reading select until_ commit since registry wholesale redacted images expiring stored)
    (evidence : Evidence reading select read clock commit since wholesale redacted before after images expiring stored)
    (at_ : ∀ instant, select = .present instant → read = instant ∧ instant ≤ commit ∧ reaches until_ commit) :
    Asked before after (fun row => ∃ at_, images (at_, row) ∧ since < at_) (reading.holds select) reading.dead read clock
      commit since wholesale redacted none false false := by
  have wide : ∀ row, reading.holds select read row ∨ reading.holds select commit row → reading.asked until_ select row := by
    intro row held
    cases select with
    | fixed admits => exact held.elim id id
    | present instant =>
      have ⟨same, ordered, past⟩ := at_ instant rfl
      subst same
      rcases held with now | later
      · exact ⟨held_versions_meet ordered past (Or.inl now.1), now.2⟩
      · exact ⟨held_versions_meet ordered past (Or.inr later.1), later.2⟩
  refine ⟨evidence.everyImage, ?_, ?_, ?_⟩
  · intro _ row ⟨position, image, later⟩
    have quiet := judged.image (position, row) ⟨image, later⟩
    exact ⟨fun now => quiet (wide row (Or.inl now)), fun then_ => quiet (wide row (Or.inr then_))⟩
  · intro _ row was stays selected live gone
    exact judged.expiry row (evidence.everyExpiring row was stays selected live gone) ⟨gone, wide row (Or.inl selected)⟩
  · intro _ row stands live
    cases select with
    | fixed admits => exact Iff.rfl
    | present instant =>
      have ⟨same, _, _⟩ := at_ instant rfl
      subst same
      have quiet := fun held => judged.movement row (evidence.everyStored _ rfl row stands live held)
      constructor
      · intro now
        refine Classical.byContradiction fun gone => quiet (Or.inl now) ⟨live, Or.inl ⟨now.1, ?_⟩, wide row (Or.inl now)⟩
        exact fun still => gone ⟨still, now.2⟩
      · intro then_
        refine Classical.byContradiction fun fresh => quiet (Or.inr then_) ⟨live, Or.inr ⟨?_, then_.1⟩, wide row (Or.inr then_)⟩
        exact fun held => fresh ⟨held, then_.2⟩

/-- **A guard that the judge passed keeps its answer.** The verdict is that of the shipped function. A read of the
present is not after the commit, and nor is the cut that it read (`Question::at`, the order of the log's times). -/
theorem a_passed_unchanged_guard_keeps_its_answer {reading : Reading R} {select : Select R} {until_ : Option Int}
    {read clock commit : Int} {since : Nat} {registry wholesale redacted : Option Nat} {before after : R → Prop}
    {images : Nat × R → Prop} {expiring stored : R → Prop}
    (judged : Judged reading select until_ commit since registry wholesale redacted images expiring stored)
    (evidence : Evidence reading select read clock commit since wholesale redacted before after images expiring stored)
    (at_ : ∀ instant, select = .present instant → read = instant ∧ instant ≤ commit ∧ reaches until_ commit)
    (aged : clock ≤ commit) (row : R) :
    answer before (reading.holds select) reading.dead read clock row ↔
      answer after (reading.holds select) reading.dead commit commit row :=
  an_admitted_unchanged_guard_keeps_its_answer (judged.asked evidence at_) judged.nothing
    (fun _ ⟨e, ends, gone⟩ => ⟨e, ends, Int.le_trans gone aged⟩) row

/-- Control: a window that ends at the commit itself lets a version pass that starts there. -/
theorem a_window_short_of_the_commit_misses_a_start :
    ¬ meets 9 none 5 (some 9) ∧ shown 9 none 9 ∧ ¬ shown 9 none 5 :=
  ⟨fun met => absurd (met.2 9 rfl) (by decide), ⟨by decide, by simp⟩, fun held => absurd held.1 (by decide)⟩

/-! ## `absent` -/

/-- `candidates` are the versions the predecessor sought for the predicate (`Predecessor::visible`). It must hold every
stored version the predicate can select (Verus `change_reach` and `primary_walk` for the ranges it seeks). -/
theorem an_absent_guard_finds_none {stored : R → Prop} {holds dead : Int → R → Prop} {commit : Int}
    {candidates : List R} (sought : ∀ row, stored row → holds commit row → row ∈ candidates)
    (none_ : ∀ row, row ∈ candidates → ¬ (¬ dead commit row ∧ holds commit row)) (row : R) :
    ¬ answer stored holds dead commit commit row := fun ⟨shown, selected, live⟩ =>
  none_ row (sought row shown selected) ⟨live, selected⟩

/-- Control: a seek that misses a row admits a guard on its absence. -/
theorem a_missed_row_passes_as_absent :
    (∀ row, row ∈ ([] : List Nat) → ¬ (¬ False ∧ row = 1)) ∧
      answer (fun row : Nat => row = 1) (fun _ row => row = 1) (fun _ _ => False) 0 0 1 :=
  ⟨fun _ member => absurd member List.not_mem_nil, rfl, rfl, id⟩

end Rows

/-! ## `witnessed` -/

section Witnessed

variable {E A : Type}

/-- One commit over the index entries: those it ends and those it adds. -/
structure Commit (E : Type) where
  ends : E → Prop
  adds : E → Prop

def Commit.step (commit : Commit E) (held : E → Prop) : E → Prop := fun e => (held e ∧ ¬ commit.ends e) ∨ commit.adds e

def replay : List (Commit E) → (E → Prop) → E → Prop
  | [], held => held
  | commit :: rest, held => replay rest (commit.step held)

/-- A commit that the matcher passes leaves each entry of the footprint as it was. It may end one and add it again. -/
def Passed (inside : E → Prop) (commit : Commit E) : Prop := ∀ held e, inside e → (commit.step held e ↔ held e)

theorem passed_commits_leave_the_footprint {inside : E → Prop} : ∀ (commits : List (Commit E)) (held : E → Prop),
    (∀ commit, commit ∈ commits → Passed inside commit) → ∀ e, inside e → (replay commits held e ↔ held e)
  | [], _, _, _, _ => Iff.rfl
  | commit :: rest, held, passed, e, within =>
    (passed_commits_leave_the_footprint rest (commit.step held)
      (fun other member => passed other (List.mem_cons_of_mem _ member)) e within).trans
      (passed commit List.mem_cons_self held e within)

/-- The answer of the read stands. `read` answers from the live entries of the footprint alone (`determined`), which
`RTDB.Query.RangeObservation` states for an ordered page. `lasting` is the expiry the witness carries: no entry it
answered from has expired by the commit. -/
theorem a_witnessed_guard_keeps_its_answer {inside dead : E → Prop} {deadThen : E → Prop} {read : (E → Prop) → A}
    {commits : List (Commit E)} {held : E → Prop}
    (determined : ∀ s s' : E → Prop, (∀ e, inside e → (s e ↔ s' e)) → read s = read s')
    (passed : ∀ commit, commit ∈ commits → Passed inside commit)
    (lasting : ∀ e, inside e → held e → ¬ dead e → ¬ deadThen e) (expiry : ∀ e, dead e → deadThen e) :
    read (fun e => replay commits held e ∧ ¬ deadThen e) = read (fun e => held e ∧ ¬ dead e) := by
  refine determined _ _ fun e within => ?_
  have same := passed_commits_leave_the_footprint commits held passed e within
  constructor
  · intro ⟨stands, live⟩
    exact ⟨same.mp stands, fun gone => live (expiry e gone)⟩
  · intro ⟨stood, live⟩
    exact ⟨same.mpr stood, lasting e within stood live⟩

end Witnessed

/-! ## The first expiry of a witness

`witness_part_at` lists the admitted rows of the judged head that end after the read, sorts them by their ends, and asks one
matcher for each in turn. The first that the matcher does not pass gives the expiry. A row that had ended at the instant of
the read is not asked for.
The rows are those of the head and not of the read: a row put since can end first, and a commit that the matcher passed can
have put it. -/

section FirstExpiry

variable {R A : Type}

/-- The outer option records whether the footprint itself answers the boundary question.
The inner option says when, if ever, that answer ends. -/
def recordedBoundary (total rows : Option (Option Int)) : Option (Option Int) :=
  match total with
  | some expiry => some expiry
  | none => rows

def guardLimit (isGuard : Bool) (now : Int) : Option Int :=
  if isGuard then some now else none

def expiryInWalk (expiry : Int) (limit : Option Int) : Prop :=
  ∀ last, limit = some last → expiry ≤ last

def boundaryReached (boundary : Option Int) (now : Int) : Prop :=
  ∃ expiry, boundary = some expiry ∧ expiry ≤ now

/-- Even a recorded absence of an end is conclusive.
The first expiry of an unrelated row cannot override it. -/
theorem recorded_no_end (total rows : Option (Option Int)) (walk : Option Int) (now : Int)
    (known : total = some none ∨ (total = none ∧ rows = some none)) :
    ¬ boundaryReached ((recordedBoundary total rows).getD walk) now := by
  rcases known with rfl | ⟨rfl, rfl⟩ <;> simp [recordedBoundary, boundaryReached]

/-- The end of the first row that the matcher does not pass, after those in `done` (`find_map` over `ends_answer`). -/
def firstEnd (passes : List R → Bool) (ends : R → Int) : List R → List R → Option Int
  | _, [] => none
  | done, row :: rest => if passes (done ++ [row]) then firstEnd passes ends (done ++ [row]) rest else some (ends row)

theorem none_ended_before_the_first {ends : R → Int} {row : R} {rest : List R} {t : Int}
    (rising : (row :: rest).Pairwise fun a b => ends a ≤ ends b) (before : t < ends row) :
    (row :: rest).filter (fun r => decide (ends r ≤ t)) = [] := by
  refine List.filter_eq_nil_iff.mpr fun other member ended => ?_
  have by_ : ends other ≤ t := of_decide_eq_true ended
  rcases List.mem_cons.mp member with same | later
  · subst same
    omega
  · have next := (List.pairwise_cons.mp rising).1 other later
    omega

/-- Before the first end that the matcher does not pass, it has passed all that ended. -/
theorem all_that_ended_passed {passes : List R → Bool} {ends : R → Int} {t : Int} : ∀ (rest done : List R),
    rest.Pairwise (fun a b => ends a ≤ ends b) → passes done = true →
    (∀ e, firstEnd passes ends done rest = some e → t < e) →
    passes (done ++ rest.filter fun r => decide (ends r ≤ t)) = true
  | [], done, _, quiet, _ => by simpa using quiet
  | row :: rest, done, rising, quiet, before => by
    by_cases ended : ends row ≤ t
    · by_cases passed : passes (done ++ [row]) = true
      · have next : firstEnd passes ends done (row :: rest) = firstEnd passes ends (done ++ [row]) rest := by
          simp [firstEnd, passed]
        rw [next] at before
        have later := all_that_ended_passed rest (done ++ [row]) (List.pairwise_cons.mp rising).2 passed before
        simpa [ended] using later
      · have first := before (ends row) (by simp [firstEnd, passed])
        omega
    · rw [none_ended_before_the_first rising (by omega), List.append_nil]
      exact quiet

/-- The row ended by `t`. -/
def endedBy (expires : R → Option Int) (t : Int) (row : R) : Prop := ∃ e, expires row = some e ∧ e ≤ t

/-- At a clock from the read on. -/
theorem a_witness_stands_from_its_read_on {answer : (R → Prop) → A} {recorded : A} {head admitted : R → Prop}
    {expires : R → Option Int} {ends : R → Int} {passes : List R → Bool} {rows : List R} {clock t : Int}
    (sound : ∀ gone, passes gone = true → answer (fun r => (head r ∧ ¬ endedBy expires clock r) ∧ r ∉ gone) = recorded)
    (apart : ∀ s s' : R → Prop, (∀ r, admitted r → (s r ↔ s' r)) → answer s = answer s')
    (listed : ∀ r, head r → admitted r → ∀ e, expires r = some e → clock < e → r ∈ rows)
    (own : ∀ r, r ∈ rows → expires r = some (ends r))
    (rising : rows.Pairwise fun a b => ends a ≤ ends b) (stood : passes [] = true)
    (since : clock ≤ t) (before : ∀ e, firstEnd passes ends [] rows = some e → t < e) :
    answer (fun r => head r ∧ ¬ endedBy expires t r) = recorded := by
  have passed := all_that_ended_passed rows [] rising stood before
  rw [List.nil_append] at passed
  refine (apart _ _ fun r admits => ?_).trans (sound _ passed)
  constructor
  · intro ⟨stands, live⟩
    refine ⟨⟨stands, fun ⟨e, is, gone⟩ => live ⟨e, is, by omega⟩⟩, fun member => ?_⟩
    have ⟨inside, ended⟩ := List.mem_filter.mp member
    exact live ⟨ends r, own r inside, of_decide_eq_true ended⟩
  · intro ⟨⟨stands, lived⟩, kept⟩
    refine ⟨stands, fun ⟨e, is, gone⟩ => kept ?_⟩
    have after : clock < e := by
      refine Int.lt_of_not_ge fun early => lived ⟨e, is, early⟩
    have inside := listed r stands admits e is after
    have same : ends r = e := Option.some.inj ((own r inside).symm.trans is)
    exact List.mem_filter.mpr ⟨inside, decide_eq_true (by omega)⟩

/-- The first end is that of a row in the list. -/
theorem the_first_end_is_of_a_row {passes : List R → Bool} {ends : R → Int} {e : Int} : ∀ (rest done : List R),
    firstEnd passes ends done rest = some e → ∃ r, r ∈ rest ∧ ends r = e
  | [], _, named => by simp [firstEnd] at named
  | row :: rest, done, named => by
    by_cases passed : passes (done ++ [row]) = true
    · have next : firstEnd passes ends (done ++ [row]) rest = some e := by simpa [firstEnd, passed] using named
      have ⟨r, inside, same⟩ := the_first_end_is_of_a_row rest _ next
      exact ⟨r, List.mem_cons_of_mem _ inside, same⟩
    · exact ⟨row, List.mem_cons_self, by simpa [firstEnd, passed] using named⟩

/-- A guard can stop at the first expiry strictly after its clock.
Even across ties, the prefix and the full walk give the same invalidation verdict. -/
theorem guard_expiry_prefix (passes : List R → Bool) (ends : R → Int) (now : Int) (take : R → Bool)
    (cut : ∀ row, take row = true ↔ expiryInWalk (ends row) (guardLimit true now))
    (rows done : List R) (rising : rows.Pairwise fun a b => ends a ≤ ends b) :
    boundaryReached (firstEnd passes ends done (rows.takeWhile take)) now ↔
      boundaryReached (firstEnd passes ends done rows) now := by
  induction rows generalizing done with
  | nil => simp
  | cons row rest ih =>
    have ordered := List.pairwise_cons.mp rising
    by_cases kept : take row = true
    · by_cases passed : passes (done ++ [row]) = true
      · simpa [List.takeWhile, kept, firstEnd, passed] using ih (done ++ [row]) ordered.2
      · simp [List.takeWhile, kept, firstEnd, passed]
    · have late : now < ends row := by
        have outside := mt (cut row).mpr kept
        simpa [expiryInWalk, guardLimit] using outside
      have quiet : ¬ boundaryReached (firstEnd passes ends done (row :: rest)) now := by
        rintro ⟨expiry, named, reached⟩
        obtain ⟨other, member, same⟩ := the_first_end_is_of_a_row _ _ named
        have lower : ends row ≤ ends other := by
          rcases List.mem_cons.mp member with rfl | later
          · exact Int.le_refl _
          · exact ordered.1 other later
        omega
      refine iff_of_false ?_ quiet
      simp [List.takeWhile, kept, firstEnd, boundaryReached]

/-- **A witness stands until the expiry that it names.** `answer` is what the query answers over the rows that it is shown,
with the statistics of its corpus. `clock` is the instant at which the read judged expiry: the time of its cut, or that of a live
filter which lies later (`Predicate::expiry_instant`). At each time before the first expiry the head answers as the read did.
The clock `t` that judges can lie behind the read. The filter then still hides what had ended at `clock`.

* `sound`: a matcher that passed the commits since the read, and then the ends of `gone`, leaves the answer as it was. For
  `Use::Unchanged` it follows from each step (`quiet_ends_leave_the_answer`).
* `apart`: the answer takes only admitted rows, those that the reader and the read let in.
* `listed`, `own`, `later`: the rows are those of the head that end after the read, each with its own end. -/
theorem a_witness_stands_until_its_first_expiry {answer : (R → Prop) → A} {recorded : A} {head admitted : R → Prop}
    {expires : R → Option Int} {ends : R → Int} {passes : List R → Bool} {rows : List R} {clock t : Int}
    (sound : ∀ gone, passes gone = true → answer (fun r => (head r ∧ ¬ endedBy expires clock r) ∧ r ∉ gone) = recorded)
    (apart : ∀ s s' : R → Prop, (∀ r, admitted r → (s r ↔ s' r)) → answer s = answer s')
    (listed : ∀ r, head r → admitted r → ∀ e, expires r = some e → clock < e → r ∈ rows)
    (own : ∀ r, r ∈ rows → expires r = some (ends r)) (later : ∀ r, r ∈ rows → clock < ends r)
    (rising : rows.Pairwise fun a b => ends a ≤ ends b) (stood : passes [] = true)
    (before : ∀ e, firstEnd passes ends [] rows = some e → t < e) :
    answer (fun r => head r ∧ ¬ endedBy expires (max clock t) r) = recorded := by
  refine a_witness_stands_from_its_read_on sound apart listed own rising stood (Int.le_max_left clock t) fun e named => ?_
  have ⟨r, inside, same⟩ := the_first_end_is_of_a_row rows [] named
  have after := later r inside
  have sooner := before e named
  omega

/-- `sound` for a matcher that passes a row only where its end leaves each answer as it was. -/
theorem quiet_ends_leave_the_answer {answer : (R → Prop) → A} : ∀ (gone : List R) (held : R → Prop),
    (∀ s s' : R → Prop, (∀ r, s r ↔ s' r) → answer s = answer s') →
    (∀ r, r ∈ gone → ∀ s : R → Prop, answer (fun other => s other ∧ other ≠ r) = answer s) →
    answer (fun r => held r ∧ r ∉ gone) = answer held
  | [], held, same, _ => same _ _ fun r => ⟨fun both => both.1, fun stands => ⟨stands, List.not_mem_nil⟩⟩
  | row :: rest, held, same, quiet => by
    have first := quiet row List.mem_cons_self held
    have later := quiet_ends_leave_the_answer rest (fun other => held other ∧ other ≠ row) same
      fun r member => quiet r (List.mem_cons_of_mem _ member)
    refine (same _ _ fun r => ?_).trans (later.trans first)
    simp only [List.mem_cons, not_or, and_assoc, ne_eq]

/-- Control: the rows of the read do not give the first expiry. The read saw no row that ends. One put since ends at 50, the
list of the read names no instant, and at 60 the row is gone. -/
theorem the_rows_of_the_read_miss_an_end :
    firstEnd (fun gone : List Nat => gone.isEmpty) (fun _ => 50) [] [] = none ∧
      firstEnd (fun gone : List Nat => gone.isEmpty) (fun _ => 50) [] [2] = some 50 ∧
      ¬ endedBy (fun _ : Nat => some 50) 45 2 ∧ endedBy (fun _ : Nat => some 50) 60 2 := by
  refine ⟨rfl, by simp [firstEnd], ?_, ⟨50, rfl, by decide⟩⟩
  rintro ⟨e, is, gone⟩
  cases is
  exact absurd gone (by decide)

end FirstExpiry

/-! ## `answer` -/

/-- The guard passes when its witness stands, or when the query answers the recorded digest again at the commit. -/
theorem an_answer_guard_keeps_its_answer {A D : Type} {digest : A → D} {recorded now : A}
    (distinct : digest now = digest recorded → now = recorded)
    (passed : now = recorded ∨ digest now = digest recorded) : now = recorded :=
  passed.elim id distinct

/-! ## `global` -/

/-- The version that wrote a record last, at a cut. `history` holds the versions that wrote it. -/
def generation (history : List Nat) (cut : Nat) : Option Nat := (history.filter fun v => decide (v ≤ cut)).getLast?

theorem last_is_greatest : ∀ (l : List Nat) (g : Nat), l.Pairwise (· < ·) → l.getLast? = some g → ∀ v, v ∈ l → v ≤ g
  | [], _, _, found, _, _ => by simp at found
  | [a], g, _, found, v, member => by
    have last : a = g := by simpa using found
    have own : v = a := by simpa using member
    omega
  | a :: b :: rest, g, rising, found, v, member => by
    obtain ⟨first, later⟩ := List.pairwise_cons.mp rising
    have tail : (b :: rest).getLast? = some g := by simpa [List.getLast?_cons_cons] using found
    rcases List.mem_cons.mp member with own | inside
    · have next := first b List.mem_cons_self
      have bound := last_is_greatest (b :: rest) g later tail b List.mem_cons_self
      omega
    · exact last_is_greatest (b :: rest) g later tail v inside

/-- No version after the read and through the predecessor wrote the record. -/
theorem a_global_guard_saw_no_change {history : List Nat} {read predecessor g : Nat} (rising : history.Pairwise (· < ·))
    (seen : g ≤ read) (same : generation history predecessor = some g) (v : Nat) (wrote : v ∈ history)
    (later : read < v) : ¬ v ≤ predecessor := by
  intro through
  have bound := last_is_greatest _ g (rising.filter _) same v (List.mem_filter.mpr ⟨wrote, decide_eq_true through⟩)
  omega

/-- The value is that of the read. A restore between the two may have undone a write and brought the generation back.
Versions are never used twice, so the value came back with it: `value` is one function for both histories. -/
theorem a_global_guard_keeps_its_value {V : Type} {before after : List Nat} {read predecessor g : Nat} (value : Nat → V)
    (saw : generation before read = some g) (same : generation after predecessor = some g) :
    (generation after predecessor).map value = (generation before read).map value := by rw [saw, same]

#print axioms an_admitted_unchanged_guard_keeps_its_answer
#print axioms a_passed_unchanged_guard_keeps_its_answer
#print axioms an_absent_guard_finds_none
#print axioms a_witnessed_guard_keeps_its_answer
#print axioms a_witness_stands_until_its_first_expiry
#print axioms recorded_no_end
#print axioms guard_expiry_prefix
#print axioms quiet_ends_leave_the_answer
#print axioms a_global_guard_saw_no_change

end RTDB.Transaction.GuardAnswers
