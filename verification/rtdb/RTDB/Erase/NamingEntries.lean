import Std

/-!
# The entries of the whole chain name every row an erase by unit ended

An erase by unit is issued in one database and also ends the rows with its units in the history of every fork below it. Each
fork records the versions in its own resolution. A resolution leaves out what an entry of its chain hides already, so a row
that a fork inherited from another fork is often named by that one alone.

A review compares an interest's wake and a census group with the rows that were ended. `Collector::naming_entries` gives it
the issuer's entry, the resolution of the member and the resolution of every ancestor that has one. A database resolves an
erase once, and a journal below is any order of resolutions. `between` is that an ancestor lies on the member's chain.

* `every_ended_row_is_named`: once the member has resolved the erase, those entries name every version that it ended in the
  member's history, except one that another erase had ended before. That one is named by the entry of the other erase.
* `the_members_own_entry_misses_an_inherited_row`: the issuer's entry and the member's own are not enough.

The second part is why a resolution leaves out nothing else. It finds a row through the posting of the unit, and an entry that
ended versions of the row erased that posting as well.

* `a_resolution_leaves_out_only_what_an_entry_names`: it names each version that carries the unit and that no entry named, as
  long as an erased posting hides no version that its entry did not end (`whole`).
* `an_erased_posting_over_an_own_version_loses_it`: the erase of a shared posting, taken by its time, also hides the posting
  that a fork wrote later with the same key. Then the resolution names nothing.
* `a_posting_bounded_by_the_cut_loses_what_a_restore_undid`: bounded by the last shared version it is not enough either. A
  restore in place took a version back in the issuer, so its entry does not name it, and the fork's history keeps it.
* `without_erased_postings_nothing_is_lost`: what production does. The erase of another database hides no posting.

* `every_unit_is_posted`: each unit that a record from `first` on carries has its posting. `first` is the first record that a
  build with the check appended. `before_the_check_a_unit_can_have_no_posting` is a record below it.

Premises, read in the source: a put and a delete of a table with a unit index post each unit they carry at their own version
(`posts`: `seek::put_row` and `seek::remove_row`, over the postings of Verus `change_reach`). No record is appended with a unit in
another table (`checked`: `units_are_posted` in `Appendable::after`, without which no append can be made; `posts_units` is Verus
`client_write`). So no client and no write of the engine has to be trusted here, but a row that an earlier build took from a
native write with a unit has no posting, and no entry names it. `whole`
holds for another database's erase because `for_family_resolution_reads` lets it hide no posting. It holds for the member's own
erase because that record names each version of the row that carries the unit. That the posting is still stored when the member
resolves holds because a pass takes the postings only after every living member resolved (Verus `resolved_posting`). A version
that a pass emptied before counts as carrying the unit (`carried_step::takes`, same area). A dropped table and an earlier generation count: a drop removes
no posting, and `carrying_versions` reads every generation. Outside this law: a version that a restore in place undid, which no
entry names and which the purge finds in the files (`UndoneRows`).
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

/-! ## What a resolution finds -/

/-- The posting of a version shows: no erase of the row's posting reaches it. An erase is the last version it reaches. -/
def Shows (erased : List Nat) (v : Nat) : Prop := ∀ through ∈ erased, through < v

/-- What the resolution names of one row. `carries` are its versions with the unit, and `named` those that an entry of the
chain names already. The row is read only where one of its postings shows. -/
def Named (carries named : Nat → Prop) (erased : List Nat) (v : Nat) : Prop :=
  (∃ found, carries found ∧ Shows erased found) ∧ carries v ∧ ¬ named v

theorem a_resolution_leaves_out_only_what_an_entry_names {carries named : Nat → Prop} {erased : List Nat} {v : Nat}
    (whole : ∀ through ∈ erased, ∀ w, carries w → w ≤ through → named w) (carried : carries v)
    (left : ¬ Named carries named erased v) : named v := by
  apply Classical.byContradiction
  intro unnamed
  refine left ⟨⟨v, carried, fun through listed => ?_⟩, carried, unnamed⟩
  exact Nat.lt_of_not_le fun below => unnamed (whole through listed v carried below)

/-- The row was written at 1 and the fork wrote it again at 3. The issuer's entry names 1. Taken by its time, its erase of the
posting reaches 3. Bounded by the shared version 2, it does not. -/
theorem an_erased_posting_over_an_own_version_loses_it :
    let carries := fun v => v = 1 ∨ v = 3
    (∀ v, ¬ Named carries (fun v => v = 1) [4] v) ∧ Named carries (fun v => v = 1) [2] 3 := by
  refine ⟨?_, ⟨3, Or.inr rfl, ?_⟩, Or.inr rfl, by decide⟩
  · rintro v ⟨⟨found, either, shows⟩, _⟩
    have above : 4 < found := shows 4 (List.mem_singleton.mpr rfl)
    rcases either with first | second <;> omega
  · intro through listed
    rw [List.mem_singleton.mp listed]
    decide

/-- The issuer and the fork share the row's versions 3 and 7, and the fork was taken at 8. A restore in place took the issuer
back to 5, so its entry names 3 alone. Bounded by the shared version 8, its erase of the posting hides 7 as well. -/
theorem a_posting_bounded_by_the_cut_loses_what_a_restore_undid :
    let carries := fun v => v = 3 ∨ v = 7
    (∀ v, ¬ Named carries (fun v => v = 3) [8] v) ∧ Named carries (fun v => v = 3) [] 7 := by
  refine ⟨?_, ⟨3, Or.inl rfl, fun _ listed => nomatch listed⟩, Or.inr rfl, by decide⟩
  rintro v ⟨⟨found, either, shows⟩, _⟩
  have above : 8 < found := shows 8 (List.mem_singleton.mpr rfl)
  rcases either with first | second <;> omega

theorem without_erased_postings_nothing_is_lost {carries named : Nat → Prop} {v : Nat} (carried : carries v)
    (left : ¬ Named carries named [] v) : named v :=
  a_resolution_leaves_out_only_what_an_entry_names (fun _ listed => (List.not_mem_nil listed).elim) carried left

/-! ## Every unit is posted -/

/-- A put or a delete of one record: its table and the units that it carries. -/
abbrev Change (Table Unit : Type) := Table × List Unit

/-- **Every unit is posted**, from the first record on that was checked before its append. -/
theorem every_unit_is_posted {Table Unit : Type} {indexed : Table → Prop} {log : Nat → List (Change Table Unit)}
    {posting : Table → Unit → Nat → Prop} {first : Nat}
    (checked : ∀ v, first ≤ v → ∀ c ∈ log v, c.2 ≠ [] → indexed c.1)
    (posts : ∀ v, ∀ c ∈ log v, indexed c.1 → ∀ u ∈ c.2, posting c.1 u v)
    {v : Nat} (recent : first ≤ v) {c : Change Table Unit} (listed : c ∈ log v) {u : Unit} (carried : u ∈ c.2) :
    posting c.1 u v :=
  posts v c listed (checked v recent c listed (List.ne_nil_of_mem carried)) u carried

/-- Table 0 has a unit index and table 1 has none. The record at 1 puts a row with a unit into table 1. -/
theorem before_the_check_a_unit_can_have_no_posting :
    ∃ (log : Nat → List (Change Nat Nat)) (posting : Nat → Nat → Nat → Prop),
      (∀ v, ∀ c ∈ log v, c.1 = 0 → ∀ u ∈ c.2, posting c.1 u v) ∧ (1, [7]) ∈ log 1 ∧ ¬ posting 1 7 1 :=
  ⟨fun _ => [(1, [7])], fun _ _ _ => False,
    fun _ c listed zero _ _ => by rw [List.mem_singleton.mp listed] at zero; exact absurd zero (by decide),
    List.mem_singleton.mpr rfl, id⟩

end RTDB.Erase.NamingEntries
