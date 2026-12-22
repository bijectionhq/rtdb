import Std

/-!
# The deadline index is sealed by a secret of its database, and its timers name no row

A database has one random secret, wrapped by generation 1 of its own key series (`rtdb_keys::database_secret`). One key of it
seals the pages of the deadline index, which hold row keys. Another one makes the names that the timers and the fired
entries of a pool carry in place of a row and an event (`TimerNames`).

* `Ends`: only the disposal of a database destroys generation 1. From then on no page of the database opens, also one that a
  stopped process stores later. While the database lives, the erase of one row destroys no key, so it has to delete the pages
  that hold the row and must not rely on the seal.
* `Births`: a birth reads the index of its parent until its head stands. The parent's index and secret are cleared only when
  the parent takes no new birth and none is under way (`Collector::clear_unread_deadlines`).
* `Names`: a name that anybody can compute from a row confirms a guess of the row. A keyed one does not, and two databases
  share no name.
* `Secret`: the record of the secret is created and never replaced.

Premises: the cipher and the MAC are ideal, so a page opens only under its own key at the place it was sealed for, and two
secrets give one slot two names. A key that was opened lives in memory for at most 30 s (`L_KEY`) from the start of its read,
except in a process that is suspended. A process that read the index before the erase of a row, stopped, and then stores a page
of the living database is not covered here: `Ends.Step.store` needs a row that is not erased.

What stays after the erase of one row in a living database, until the review takes it: the table, the purpose and the time of
a timer or a fired entry, and its name. The table, the purpose and the time are not sealed.
-/

namespace RTDB.Erase.SealedCopies

namespace Ends

structure Rules where
  /-- The index is sealed by the key of its database, and not by one that its family shares. -/
  own : Bool
  /-- An erase ends only after the pages that hold the row are deleted. -/
  sweeps : Bool

structure Page where
  database : Nat
  row : Nat
  place : Nat
  /-- The key and the place that the page was sealed for. -/
  key : Nat
  sealedFor : Nat

/-- The key of a database. Family 0 shares key 0. -/
def keyOf (rules : Rules) (database : Nat) : Nat := if rules.own then database else 0

structure State where
  stored : Page → Prop
  destroyed : Nat → Prop
  /-- The rows, each of its database, whose erase ended. -/
  erased : Nat → Nat → Prop

inductive Step (rules : Rules) : State → State → Prop where
  /-- A writer stores a page. It can be one that the end of its database cut off long ago. -/
  | store {s : State} (database row place : Nat) (stands : ¬ s.erased database row) :
      Step rules s { s with stored := fun p => p = ⟨database, row, place, keyOf rules database, place⟩ ∨ s.stored p }
  | sweep {s : State} (gone : Page → Prop) : Step rules s { s with stored := fun p => s.stored p ∧ ¬ gone p }
  /-- The disposal of a database destroys the key of that database. A shared key stays for the family. -/
  | dispose {s : State} (database : Nat) :
      Step rules s { s with destroyed := fun k => (rules.own = true ∧ k = database) ∨ s.destroyed k }
  | erase {s : State} (database row : Nat)
      (swept : rules.sweeps = true → ∀ p, s.stored p → ¬ (p.database = database ∧ p.row = row)) :
      Step rules s { s with erased := fun d r => (d = database ∧ r = row) ∨ s.erased d r }

inductive Run (rules : Rules) : State → Prop where
  | start : Run rules ⟨fun _ => False, fun _ => False, fun _ _ => False⟩
  | next {before after : State} (rest : Run rules before) (step : Step rules before after) : Run rules after

/-- Somebody who holds every key that is left can read the row of `p`. -/
def Readable (s : State) (p : Page) : Prop := s.stored p ∧ ¬ s.destroyed p.key ∧ p.place = p.sealedFor

theorem every_page_is_sealed_by_its_database {rules : Rules} (own : rules.own = true) {s : State} (run : Run rules s) :
    ∀ p, s.stored p → p.key = p.database := by
  induction run with
  | start => exact fun _ absent => False.elim absent
  | next _ step known =>
    cases step with
    | store database row place _ =>
      intro p stored
      rcases stored with same | before
      · subst same
        simp [keyOf, own]
      · exact known p before
    | sweep gone => exact fun p stored => known p (And.left stored)
    | dispose database => exact known
    | erase database row _ => exact known

/-- **After the disposal of a database no page of it can be read**, whoever stores one later and whether or not a listing
finds it. -/
theorem a_disposed_database_has_no_readable_page {rules : Rules} (own : rules.own = true) {s : State} (run : Run rules s)
    (p : Page) (gone : s.destroyed p.database) : ¬ Readable s p := by
  intro readable
  apply readable.2.1
  rw [every_page_is_sealed_by_its_database own run p readable.1]
  exact gone

/-- **After the erase of a row in a living database no page holds the row.** -/
theorem an_ended_erase_leaves_no_page {rules : Rules} (sweeps : rules.sweeps = true) {s : State} (run : Run rules s) :
    ∀ p, s.stored p → ¬ s.erased p.database p.row := by
  induction run with
  | start => exact fun _ absent => False.elim absent
  | next _ step known =>
    cases step with
    | store database row place stands =>
      intro p stored
      rcases stored with same | before
      · subst same
        exact stands
      · exact known p before
    | sweep gone => exact fun p stored => known p (And.left stored)
    | dispose database => exact known
    | erase database row swept =>
      intro p stored erased
      rcases erased with now | before
      · exact swept sweeps p stored now
      · exact known p stored before

/-- A page opens at no place but its own. -/
theorem a_page_opens_at_its_own_place_only (s : State) (p : Page) (moved : p.place ≠ p.sealedFor) : ¬ Readable s p :=
  fun readable => moved readable.2.2

/-- **An erase relies on the seal.** The key of the living database stays, so the page that nobody deleted can be read. -/
theorem an_erase_that_relies_on_the_seal_leaves_a_readable_page :
    ∃ s, Run ⟨true, false⟩ s ∧ s.erased 1 7 ∧ Readable s ⟨1, 7, 0, 1, 0⟩ := by
  refine ⟨_, .next (.next .start (.store 1 7 0 (fun absent => absent))) (.erase 1 7 (fun off => Bool.noConfusion off)), ?_, ?_⟩
  · exact Or.inl ⟨rfl, rfl⟩
  · exact ⟨Or.inl rfl, fun absent => absent, rfl⟩

/-- **The family shares the key.** The disposal of one member leaves it, and a page that lands afterwards can be read. -/
theorem a_key_of_the_family_leaves_a_late_page_readable :
    ∃ s, Run ⟨false, true⟩ s ∧ Readable s ⟨1, 7, 0, 0, 0⟩ := by
  refine ⟨_, .next (.next .start (.dispose 1)) (.store 1 7 0 (fun absent => absent)), ?_⟩
  refine ⟨Or.inl rfl, ?_, rfl⟩
  intro destroyed
  rcases destroyed with ⟨own, _⟩ | absent
  · exact Bool.noConfusion own
  · exact absent

end Ends

namespace Births

/-- One parent. `cleared` says that its index and its secret are gone. -/
structure State where
  closed : Bool
  open_ : Nat → Prop
  cleared : Bool

inductive Step (waits : Bool) : State → State → Prop where
  | open_ {s : State} (child : Nat) (admits : s.closed = false) : Step waits s { s with open_ := fun c => c = child ∨ s.open_ c }
  /-- The head of the child stands, or its id is spent. -/
  | settle {s : State} (child : Nat) : Step waits s { s with open_ := fun c => s.open_ c ∧ c ≠ child }
  | close {s : State} : Step waits s { s with closed := true }
  | clear {s : State} (closed : s.closed = true) (absent : waits = true → ∀ c, ¬ s.open_ c) : Step waits s { s with cleared := true }

inductive Run (waits : Bool) : State → Prop where
  | start : Run waits ⟨false, fun _ => False, false⟩
  | next {before after : State} (rest : Run waits before) (step : Step waits before after) : Run waits after

theorem cleared_is_settled {s : State} (run : Run true s) : s.cleared = true → s.closed = true ∧ ∀ c, ¬ s.open_ c := by
  induction run with
  | start => exact fun off => Bool.noConfusion off
  | next _ step known =>
    cases step with
    | open_ child admits =>
      intro cleared
      have closed := (known cleared).1
      rw [admits] at closed
      exact Bool.noConfusion closed
    | settle child => exact fun cleared => ⟨(known cleared).1, fun c opened => (known cleared).2 c (And.left opened)⟩
    | close => exact fun cleared => ⟨rfl, (known cleared).2⟩
    | clear closed absent => exact fun _ => ⟨closed, absent rfl⟩

/-- **A birth that is under way finds the index of its parent, and the secret that opens it.** -/
theorem a_birth_opens_the_pages_it_reads {s : State} (run : Run true s) (child : Nat) (opened : s.open_ child) :
    s.cleared = false := by
  cases found : s.cleared with
  | false => rfl
  | true => exact absurd opened ((cleared_is_settled run found).2 child)

/-- **The disposal does not look for births.** The birth can never read what it needs, and it keeps the files of the parent. -/
theorem a_disposal_that_does_not_wait_strands_a_birth : ∃ s, Run false s ∧ s.open_ 1 ∧ s.cleared = true :=
  ⟨_, .next (.next (.next .start (.open_ 1 rfl)) .close) (.clear rfl (fun off => Bool.noConfusion off)), Or.inl rfl, rfl⟩

end Births

namespace Names

/-- A name confirms a row if whoever guesses the row can compute the name without the secret. -/
def Confirms (name : Nat → Nat → Nat) (row : Nat) : Prop := ∃ guess, ∀ secret, name secret row = guess

/-- **A keyed name confirms no row.** -/
theorem a_keyed_name_confirms_no_row {name : Nat → Nat → Nat} (keyed : ∀ a b row, name a row = name b row → a = b) (row : Nat) :
    ¬ Confirms name row := by
  intro confirms
  obtain ⟨guess, all⟩ := confirms
  exact absurd (keyed 0 1 row ((all 0).trans (all 1).symm)) (by decide)

/-- **Two databases share no name**, also not for the same row and event, because their secrets differ. -/
theorem two_databases_share_no_name {name : Nat → Nat → Nat} (keyed : ∀ a b row, name a row = name b row → a = b)
    {a b : Nat} (secrets : a ≠ b) (row : Nat) : name a row ≠ name b row :=
  fun same => secrets (keyed a b row same)

/-- **The name is a digest without a key**, such as the event id of a deadline. A guess of the row can be checked. -/
theorem an_unkeyed_digest_confirms_the_row (digest : Nat → Nat) (row : Nat) : Confirms (fun _ => digest) row :=
  ⟨digest row, fun _ => rfl⟩

end Names

namespace Secret

/-- What the record holds after a first writer proposed `secret`. -/
def create (once : Bool) (held : Option Nat) (secret : Nat) : Option Nat :=
  if once then some (held.getD secret) else some secret

/-- **A secret that stands is never replaced**, so what it sealed opens for as long as the database lives. -/
theorem one_secret_stands (held secret : Nat) : create true (some held) secret = some held := rfl

/-- **A second secret is written beside the first.** What the first one sealed does not open any more. -/
theorem a_second_secret_loses_the_index : create false (some 1) 2 ≠ some 1 := by decide

end Secret

end RTDB.Erase.SealedCopies
