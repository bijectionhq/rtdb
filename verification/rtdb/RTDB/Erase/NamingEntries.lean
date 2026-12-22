import Std

/-!
# The entries of the whole chain name every row an erase by unit ended

An erase by unit is issued in one database and also ends the rows with its units in the history of every fork below it. Each
fork records the versions in its own resolution. A resolution leaves out what an entry of its chain hides already, so a row
that a fork inherited from another fork is often named by that one alone.

A review compares a reaction's wake and a census group with the rows that were ended. `Collector::naming_entries` gives it
the issuer's entry, the resolution of the member and the resolution of every ancestor that has one. A database resolves an
erase once, and a journal below is any order of resolutions. `between` is that an ancestor lies on the member's chain.

* `every_ended_row_is_named`: once the member has resolved the erase, those entries name every version that it ended in the
  member's history, except one that another erase had ended before. That one is named by the entry of the other erase.
* `the_members_own_entry_misses_an_inherited_row`: the issuer's entry and the member's own are not enough.

The premise is that a resolution leaves out nothing else: `apply_resolution` reads the versions that carry a unit and that
the masks of the chain do not hide.
-/

namespace RTDB.Erase.NamingEntries

variable {Database Version : Type}

/-- One resolution: who recorded it, and the versions it names. -/
abbrev Entry (Database Version : Type) := Database × (Version → Prop)

/-- What `member` records after `journal`. `ended` are the versions that the erase reaches in a database's history, `issued`
those its issuer named, and `other` those that another erase had ended by then. -/
def resolution (between : Database → Database → Prop) (ended : Database → Version → Prop) (issued other : Version → Prop)
    (journal : List (Entry Database Version)) (member : Database) : Entry Database Version :=
  (member, fun v => ended member v ∧ ¬ issued v ∧ ¬ other v ∧ ¬ ∃ entry ∈ journal, between entry.1 member ∧ entry.2 v)

inductive Journal (between : Database → Database → Prop) (ended : Database → Version → Prop) (issued elsewhere : Version → Prop) :
    List (Entry Database Version) → Prop where
  | start : Journal between ended issued elsewhere []
  | resolve {journal : List (Entry Database Version)} (rest : Journal between ended issued elsewhere journal)
      (member : Database) (other : Version → Prop) (known : ∀ v, other v → elsewhere v) :
      Journal between ended issued elsewhere (resolution between ended issued other journal member :: journal)

theorem every_ended_row_is_named {between : Database → Database → Prop} {ended : Database → Version → Prop}
    {issued elsewhere : Version → Prop} {journal : List (Entry Database Version)} {member : Database} {v : Version}
    (run : Journal between ended issued elsewhere journal) (resolved : ∃ entry ∈ journal, entry.1 = member)
    (reached : ended member v) :
    issued v ∨ elsewhere v ∨ ∃ entry ∈ journal, (entry.1 = member ∨ between entry.1 member) ∧ entry.2 v := by
  induction run with
  | start =>
    obtain ⟨_, listed, _⟩ := resolved
    exact nomatch listed
  | @resolve journal rest by_ other known ih =>
    have older : (∃ entry ∈ journal, (entry.1 = member ∨ between entry.1 member) ∧ entry.2 v) →
        ∃ entry ∈ resolution between ended issued other journal by_ :: journal,
          (entry.1 = member ∨ between entry.1 member) ∧ entry.2 v :=
      fun ⟨entry, listed, named⟩ => ⟨entry, List.mem_cons.mpr (Or.inr listed), named⟩
    obtain ⟨entry, listed, own⟩ := resolved
    rcases List.mem_cons.mp listed with here | before
    · have same : by_ = member := by rw [here] at own; exact own
      subst same
      by_cases first : issued v
      · exact Or.inl first
      by_cases second : other v
      · exact Or.inr (Or.inl (known v second))
      by_cases third : ∃ entry ∈ journal, between entry.1 by_ ∧ entry.2 v
      · obtain ⟨hides, inside, above, named⟩ := third
        exact Or.inr (Or.inr (older ⟨hides, inside, Or.inr above, named⟩))
      · exact Or.inr (Or.inr ⟨resolution between ended issued other journal by_, List.mem_cons.mpr (Or.inl rfl), Or.inl rfl,
          show _ ∧ _ from ⟨reached, first, second, third⟩⟩)
    · rcases ih ⟨entry, before, own⟩ with first | second | third
      · exact Or.inl first
      · exact Or.inr (Or.inl second)
      · exact Or.inr (Or.inr (older third))

/-- Fork 1 wrote a row, fork 2 was taken from it, and fork 1 resolved the erase first. -/
theorem the_members_own_entry_misses_an_inherited_row :
    ∃ journal : List (Entry Nat Unit),
      Journal (fun a b => a < b) (fun _ _ => True) (fun _ => False) (fun _ => False) journal ∧
      (∃ entry ∈ journal, entry.1 = 2) ∧ ¬ ∃ entry ∈ journal, entry.1 = 2 ∧ entry.2 () := by
  let above : Entry Nat Unit := resolution (fun a b => a < b) (fun _ _ => True) (fun _ => False) (fun _ => False) [] 1
  let below : Entry Nat Unit := resolution (fun a b => a < b) (fun _ _ => True) (fun _ => False) (fun _ => False) [above] 2
  have first : above.2 () := show _ ∧ _ from ⟨trivial, id, id, by rintro ⟨_, none, _⟩; cases none⟩
  refine ⟨[below, above], .resolve (.resolve .start 1 (fun _ => False) fun _ h => h) 2 (fun _ => False) fun _ h => h,
    ⟨below, List.mem_cons.mpr (Or.inl rfl), rfl⟩, ?_⟩
  rintro ⟨entry, listed, own, named⟩
  rcases List.mem_cons.mp listed with here | before
  · rw [here] at named
    have hidden : ¬ ∃ entry ∈ [above], entry.1 < 2 ∧ entry.2 () := (show _ ∧ _ ∧ _ ∧ _ from named).2.2.2
    exact hidden ⟨above, List.mem_singleton.mpr rfl, Nat.lt_succ_self 1, first⟩
  · rw [List.mem_singleton.mp before] at own
    exact absurd (show (1 : Nat) = 2 from own) (by decide)

end RTDB.Erase.NamingEntries
