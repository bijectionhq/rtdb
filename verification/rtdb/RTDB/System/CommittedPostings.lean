import RTDB.Read.SectionHistory
import RTDB.System.CommittedRead

set_option autoImplicit false

/-!
# A committed row stands in its index

`CommittedRead` says which rows a read at a cut shows, and `OrderedPostings` that a served seek finds each row that stands
in the table of its index. This file joins them. A row that a read at the cut shows stands in the index
(`a_committed_row_stands_in_its_index`), so a seek finds it (`a_seek_finds_each_committed_row`). The other way round, a row
that stands in the index and that no erase hides is a row that the read shows (`a_standing_posting_is_a_committed_row`).

All is said at one instant `t` of valid time. A `Row` is a version of a key that held `t` when it was written, with the
later edits of its key that cover `t`. `Derived` is the life of the index. It names what each step writes, and no step
mentions what a read shows:

| Step | What production does | What binds it |
| --- | --- | --- |
| `record` | `derive_event` for each event of a write (`derive_write`), also in a replay | `post` is one call of it: `an_edit_writes_its_entry` over `RunDerivation.write`, and Verus `ended_slices` for the slices that end |
| `restored` | `cap_run` and `capped`: the marker of a restore leaves the entries through its cap | Verus `restore_spans` for the premises `kept` and `below` |
| `cleared` | A purge, a merge that carries sections under a mask, a repair without the versions that an erase hides | Verus `line_versions` and `unseen_entry` for what a purge takes, `SectionHistory.a_carry_keeps_each_count`, `PairedEntries.a_merge_keeps_every_count` |
| `rebuilt` | `derive_events` over the rows that the store holds: a backfill, a merge that prunes, the birth of a filtered fork | `RunDerivation`: a run derived again holds what the writes derived. `CommittedRead.Store` is what the store holds |
| `forked` | `capped` with the valid time of the fork: entries after it go, and a slice that straddles it is cut | Verus `decided_once`, `ForkCap::left` |

Five kinds of index entries that production once lost or kept wrongly are premises here:

* A purge takes a version only where the reader hides it (`all` in `cleared`). A version number of another line is no such
  reason (`a_purge_of_a_shown_version_loses_it`).
* A restore goes back to no cut below the horizon of the merges (`kept` in `restored`,
  `a_restore_below_the_horizon_loses_a_row`).
* An entry of a version of which the store has no row may stay or go: `cleared` allows both, for a version that the reader
  hides or that ended below each cut that is still read.
* A fork at a valid time cuts the rows and the entries alike (`inherits` and `handed`).
* The value that a backfilled column gives a row is part of the key of its entry and not of `Row`, so it changes no step.

What stays assumed, by reading:

* `image` holds of the versions that the index posts: a put whose image the projection takes, written in the generation of
  the table (`predates_generation`). The drop of its table hides an older generation, which `committed` does not say.
* A projection writes for each posted version exactly the entries of its slices. One that carries no slice
  (`carries_valid_slices`) keeps an entry until the whole version ended, so it loses no row, but the reverse does not hold
  of it. A total that folds expiry at the instant of the write is outside this file.
* `rows` and `masks` are what `CommittedRead` says of them.
* Where some runs are derived again and the others keep their entries, the whole is `rebuilt` or `cleared`, by
  `RunDerivation`. A row of which an archived run holds an older event keeps its whole history (`keep_rows_held_outside`).
* `through ≤ mark` is what the check of a read gives (`a_checked_read_reaches_what_its_index_applied`): the masks of the read
  hold the erase of each patch that it reads its files through (`Snapshot::check_patches_held`). That the walk of the
  successors names each of these erases, and that masks which hold an erase hold each earlier one of its ledger, is by reading.
  A chain that a pass folded names only its last erase.
* The child of a fork reads the parent's records through its cut, each under the valid time of the fork (`inherits`).
* That the runs of a table hold the entries of its rows, each version once, is `OrderedPostings.Table`.

Lean was not run on this file.
-/

namespace RTDB.System.CommittedPostings

open CommittedRead
open RTDB.Query.Relational (Comparison admits compared)
open RTDB.Read.VisibleWindow (Version show_)
open RTDB.Read.KeyLog (Write recordLog)
open RTDB.Read.SignedCount (Entry Life)
open RTDB.Read.PairedEntries (Edit derived ended an_ended_version_writes_no_more)
open RTDB.Read.OrderedPostings (Run Table finds window a_seek_loses_no_row)

variable {Rec K V : Type}

/-- A version of a key that held the instant, when it was written, and the later edits of its key that cover the instant. -/
abbrev Row (K V : Type) := RTDB.Read.OrderedPostings.History (K × Version V)

/-! ## One row -/

/-- The row was written at or below the cut, and no edit at or below the cut ended it. -/
def Stands (row : Row K V) (cut : Nat) : Prop := row.born ≤ cut ∧ ∀ edit ∈ row.edits, cut < edit.written

/-- The version `v` of `k` stands in the index at the cut. -/
def Found (table : List (Row K V)) (k : K) (cut : Nat) (v : Version V) : Prop :=
  ∃ row ∈ table, row.version = (k, v) ∧ Stands row cut

theorem an_end_is_an_edit : ∀ (edits : List Edit) (gone : Nat), ended edits = some gone →
    ∃ edit ∈ edits, edit.written = gone
  | [], _, ends => by simp [ended] at ends
  | edit :: rest, gone, ends => by
    by_cases covers : edit.covers = true
    · have is : edit.written = gone := by simpa [ended, covers] using ends
      exact ⟨edit, List.mem_cons_self .., is⟩
    · have later : ended rest = some gone := by simpa [ended, covers] using ends
      obtain ⟨other, held, is⟩ := an_end_is_an_edit rest gone later
      exact ⟨other, List.mem_cons_of_mem edit held, is⟩

theorem a_row_that_stands_lives (row : Row K V) {cut : Nat} (stands : Stands row cut) : row.life.stands cut = true := by
  unfold RTDB.Read.OrderedPostings.History.life Life.stands
  cases ends : ended row.edits with
  | none => simp [stands.1]
  | some gone =>
    obtain ⟨edit, held, is⟩ := an_end_is_an_edit row.edits gone ends
    have later : cut < gone := by
      rw [← is]
      exact stands.2 edit held
    simp [stands.1, later]

/-! ## One event -/

/-- What an edit of `k` that covers the instant adds to a row. -/
def edited [DecidableEq K] (k : K) (at_ : Nat) (row : Row K V) : Row K V :=
  if row.version.1 = k then ⟨row.version, row.born, row.edits ++ [⟨at_, true⟩]⟩ else row

/-- What a put that the index posts asserts. -/
def asserted (image : Version V → Bool) (k : K) (v : Version V) : List (Row K V) :=
  if (!v.erases && image v) = true then [⟨(k, v), v.at_, []⟩] else []

/-- `derive_event` at the instant `t` for a new version of `k`: it ends what the key's older versions hold of the slice, and
a put asserts its own slice. An event that does not cover the instant writes nothing there. -/
def post [DecidableEq K] (image : Version V → Bool) (t : Int) (k : K) (v : Version V) (table : List (Row K V)) :
    List (Row K V) :=
  if v.defines t = true then asserted image k v ++ table.map (edited k v.at_) else table

/-- The entry that an edit writes is the one that `RunDerivation.write` says of `derive_event`: a retraction where no older
edit ended the version, and nothing otherwise. -/
theorem an_edit_writes_its_entry {Named : Type} (version : Named) (at_ : Nat) : ∀ edits : List Edit,
    derived version true (edits ++ [⟨at_, true⟩]) =
      derived version true edits ++ (RTDB.Read.RunDerivation.write version (some (ended edits).isNone) ⟨at_, true⟩).2
  | [] => by simp [derived, ended, RTDB.Read.RunDerivation.write]
  | edit :: rest => by
    have later := an_edit_writes_its_entry version at_ rest
    cases covers : edit.covers with
    | true => simp [derived, ended, RTDB.Read.RunDerivation.write, covers, an_ended_version_writes_no_more]
    | false => simpa [derived, ended, covers] using later

theorem post_covering [DecidableEq K] {image : Version V → Bool} {t : Int} {k : K} {v : Version V}
    (covers : v.defines t = true) (table : List (Row K V)) :
    post image t k v table = asserted image k v ++ table.map (edited k v.at_) := by
  unfold post
  exact ite_eq_left covers

theorem post_elsewhere [DecidableEq K] {image : Version V → Bool} {t : Int} {k : K} {v : Version V}
    (covers : ¬ v.defines t = true) (table : List (Row K V)) : post image t k v table = table := by
  unfold post
  exact ite_eq_right covers

theorem an_edit_of_its_key [DecidableEq K] {k : K} {at_ : Nat} {row : Row K V} (here : row.version.1 = k) :
    edited k at_ row = ⟨row.version, row.born, row.edits ++ [⟨at_, true⟩]⟩ := by
  unfold edited
  exact ite_eq_left here

theorem an_edit_of_another_key [DecidableEq K] {k : K} {at_ : Nat} {row : Row K V} (other : row.version.1 ≠ k) :
    edited k at_ row = row := by
  unfold edited
  exact ite_eq_right other

theorem an_edit_keeps_the_version [DecidableEq K] (k : K) (at_ : Nat) (row : Row K V) :
    (edited k at_ row).version = row.version := by
  by_cases here : row.version.1 = k
  · rw [an_edit_of_its_key here]
  · rw [an_edit_of_another_key here]

theorem the_edited_row_has_the_version [DecidableEq K] {k : K} {at_ : Nat} {before row : Row K V} {named : K × Version V}
    (same : edited k at_ before = row) (is : row.version = named) : before.version = named := by
  rw [← is, ← same, an_edit_keeps_the_version]

/-- An edit above the cut ends nothing there. -/
theorem a_later_edit_ends_nothing [DecidableEq K] {k : K} {at_ cut : Nat} (late : cut < at_) (row : Row K V) :
    Stands (edited k at_ row) cut ↔ Stands row cut := by
  by_cases here : row.version.1 = k
  · rw [an_edit_of_its_key here]
    constructor
    · exact fun stands => ⟨stands.1, fun edit held => stands.2 edit (List.mem_append.mpr (Or.inl held))⟩
    · intro stands
      refine ⟨stands.1, fun edit held => ?_⟩
      rcases List.mem_append.mp held with old | new
      · exact stands.2 edit old
      · obtain rfl := List.mem_singleton.mp new
        exact late
  · rw [an_edit_of_another_key here]

/-- An edit at or below the cut ends each older version of its key. -/
theorem an_earlier_edit_ends_the_row [DecidableEq K] {k : K} {at_ cut : Nat} (reached : at_ ≤ cut) {row : Row K V}
    (here : row.version.1 = k) : ¬ Stands (edited k at_ row) cut := by
  rw [an_edit_of_its_key here]
  intro stands
  have late : cut < at_ := stands.2 ⟨at_, true⟩ (List.mem_append.mpr (Or.inr (List.mem_singleton.mpr rfl)))
  exact Nat.lt_irrefl cut (Nat.lt_of_lt_of_le late reached)

theorem asserted_row {image : Version V → Bool} {k : K} {v : Version V} {row : Row K V} (new : row ∈ asserted image k v) :
    row = ⟨(k, v), v.at_, []⟩ ∧ (!v.erases && image v) = true := by
  unfold asserted at new
  by_cases posts : (!v.erases && image v) = true
  · rw [ite_eq_left posts] at new
    exact ⟨List.mem_singleton.mp new, posts⟩
  · rw [ite_eq_right posts] at new
    exact absurd new List.not_mem_nil

/-- An event of another key changes nothing for this one. -/
theorem another_key_is_untouched [DecidableEq K] {image : Version V → Bool} {t : Int} {j k : K} {v : Version V}
    (apart : j ≠ k) (table : List (Row K V)) (cut : Nat) (w : Version V) :
    Found (post image t j v table) k cut w ↔ Found table k cut w := by
  by_cases covers : v.defines t = true
  · rw [post_covering covers]
    constructor
    · rintro ⟨row, held, named, stands⟩
      rcases List.mem_append.mp held with new | old
      · rw [(asserted_row new).1] at named
        exact absurd (show j = k from congrArg Prod.fst named) apart
      · obtain ⟨before, among, same⟩ := List.mem_map.mp old
        have version : before.version = (k, w) := the_edited_row_has_the_version same named
        have other : before.version.1 ≠ j := by
          rw [version]
          exact fun is => apart is.symm
        rw [← same, an_edit_of_another_key other] at stands
        exact ⟨before, among, version, stands⟩
    · rintro ⟨row, held, named, stands⟩
      have other : row.version.1 ≠ j := by
        rw [named]
        exact fun is => apart is.symm
      exact ⟨row, List.mem_append.mpr (Or.inr (List.mem_map.mpr ⟨row, held, an_edit_of_another_key other⟩)), named, stands⟩
  · rw [post_elsewhere covers]

/-- An event above the cut changes nothing there. -/
theorem an_event_above_the_cut_is_unseen [DecidableEq K] {image : Version V → Bool} {t : Int} {j k : K} {v : Version V}
    {cut : Nat} (late : cut < v.at_) (table : List (Row K V)) (w : Version V) :
    Found (post image t j v table) k cut w ↔ Found table k cut w := by
  by_cases covers : v.defines t = true
  · rw [post_covering covers]
    constructor
    · rintro ⟨row, held, named, stands⟩
      rcases List.mem_append.mp held with new | old
      · rw [(asserted_row new).1] at stands
        have low : v.at_ ≤ cut := stands.1
        exact absurd low (Nat.not_le.mpr late)
      · obtain ⟨before, among, same⟩ := List.mem_map.mp old
        have version : before.version = (k, w) := the_edited_row_has_the_version same named
        rw [← same] at stands
        exact ⟨before, among, version, (a_later_edit_ends_nothing late before).mp stands⟩
    · rintro ⟨row, held, named, stands⟩
      exact ⟨edited j v.at_ row, List.mem_append.mpr (Or.inr (List.mem_map.mpr ⟨row, held, rfl⟩)),
        (an_edit_keeps_the_version j v.at_ row).trans named, (a_later_edit_ends_nothing late row).mpr stands⟩
  · rw [post_elsewhere covers]

/-- From its position on, an event that covers the instant is all that stands there of its key. -/
theorem an_event_takes_the_instant [DecidableEq K] {image : Version V → Bool} {t : Int} {k : K} {v : Version V} {cut : Nat}
    (covers : v.defines t = true) (reached : v.at_ ≤ cut) (table : List (Row K V)) (w : Version V) :
    Found (post image t k v table) k cut w ↔ w = v ∧ (!v.erases && image v) = true := by
  rw [post_covering covers]
  constructor
  · rintro ⟨row, held, named, stands⟩
    rcases List.mem_append.mp held with new | old
    · obtain ⟨same, posts⟩ := asserted_row new
      rw [same] at named
      exact ⟨(show v = w from congrArg Prod.snd named).symm, posts⟩
    · obtain ⟨before, _, same⟩ := List.mem_map.mp old
      have version : before.version = (k, w) := the_edited_row_has_the_version same named
      have here : before.version.1 = k := congrArg Prod.fst version
      rw [← same] at stands
      exact absurd stands (an_earlier_edit_ends_the_row reached here)
  · rintro ⟨same, posts⟩
    have new : (⟨(k, v), v.at_, []⟩ : Row K V) ∈ asserted image k v := by
      unfold asserted
      rw [ite_eq_left posts]
      exact List.mem_singleton.mpr rfl
    have stands : Stands (⟨(k, v), v.at_, []⟩ : Row K V) cut :=
      ⟨reached, fun edit held => absurd held List.not_mem_nil⟩
    exact ⟨_, List.mem_append.mpr (Or.inl new), congrArg (Prod.mk k) same.symm, stands⟩

/-! ## The index beside the history of a key -/

theorem show_covering {t : Int} {v : Version V} (covers : v.defines t = true) (rest : List (Version V)) :
    show_ (v :: rest) t = some v := by
  show (if v.defines t = true then some v else show_ rest t) = some v
  exact ite_eq_left covers

theorem show_elsewhere {t : Int} {v : Version V} (covers : ¬ v.defines t = true) (rest : List (Version V)) :
    show_ (v :: rest) t = show_ rest t := by
  show (if v.defines t = true then some v else show_ rest t) = show_ rest t
  exact ite_eq_right covers

theorem a_verdict_is_open {hide : Version V → Bool} {found : Option (Version V)} {v : Version V} :
    judge hide found = some v ↔ found = some v ∧ v.erases = false ∧ hide v = false := by
  cases found with
  | none =>
    constructor
    · intro is
      have nothing : (none : Option (Version V)) = some v := is
      cases nothing
    · rintro ⟨is, _⟩
      cases is
  | some w =>
    constructor
    · intro is
      have verdict : (if (w.erases || hide w) = true then none else some w) = some v := is
      by_cases taken : (w.erases || hide w) = true
      · rw [ite_eq_left taken] at verdict
        cases verdict
      · rw [ite_eq_right taken] at verdict
        have same : w = v := Option.some.inj verdict
        have both := Bool.or_eq_false_iff.mp (Bool.eq_false_of_ne_true taken)
        rw [← same]
        exact ⟨rfl, both.1, both.2⟩
    · rintro ⟨is, plain, seen⟩
      have same : w = v := Option.some.inj is
      rw [same]
      have open_ : ¬ (v.erases || hide v) = true := by simp [plain, seen]
      show (if (v.erases || hide v) = true then none else some v) = some v
      exact ite_eq_right open_

/-- At the cut the index has the row of `k` that `log` shows, and no other that a reader does not hide. -/
def Agrees (image : Version V → Bool) (t : Int) (hide : Version V → Bool) (cut : Nat) (table : List (Row K V)) (k : K)
    (log : List (Version V)) : Prop :=
  ∀ v, (Found table k cut v ∧ hide v = false) ↔ (shown hide cut log t = some v ∧ image v = true)

theorem upto_low {cut : Nat} {v : Version V} (low : v.at_ ≤ cut) (rest : List (Version V)) :
    upto cut (v :: rest) = v :: upto cut rest := by
  unfold upto
  exact List.filter_cons_of_pos (p := fun v : Version V => decide (v.at_ ≤ cut)) (decide_eq_true low)

theorem upto_high {cut : Nat} {v : Version V} (high : ¬ v.at_ ≤ cut) (rest : List (Version V)) :
    upto cut (v :: rest) = upto cut rest := by
  unfold upto
  exact List.filter_cons_of_neg (p := fun v : Version V => decide (v.at_ ≤ cut)) fun held => high (of_decide_eq_true held)

/-- One event keeps the index and the history of its key together. -/
theorem an_event_agrees [DecidableEq K] {image : Version V → Bool} {t : Int} {hide : Version V → Bool} {cut : Nat}
    {table : List (Row K V)} {k : K} {log : List (Version V)} (agrees : Agrees image t hide cut table k log)
    (v : Version V) : Agrees image t hide cut (post image t k v table) k (v :: log) := by
  intro w
  by_cases reached : v.at_ ≤ cut
  · by_cases covers : v.defines t = true
    · have top : show_ (upto cut (v :: log)) t = some v := by
        rw [upto_low reached]
        exact show_covering covers _
      rw [an_event_takes_the_instant covers reached]
      unfold shown
      rw [top, a_verdict_is_open]
      constructor
      · rintro ⟨⟨same, posts⟩, seen⟩
        rw [same] at seen ⊢
        have both := Bool.and_eq_true_iff.mp posts
        exact ⟨⟨rfl, by simpa using both.1, seen⟩, both.2⟩
      · rintro ⟨⟨is, plain, seen⟩, kept⟩
        have same : v = w := Option.some.inj is
        rw [same]
        exact ⟨⟨rfl, by simp [plain, kept]⟩, seen⟩
    · have under : show_ (upto cut (v :: log)) t = show_ (upto cut log) t := by
        rw [upto_low reached]
        exact show_elsewhere covers _
      have before := agrees w
      unfold shown at before ⊢
      rw [post_elsewhere covers, under]
      exact before
  · rw [an_event_above_the_cut_is_unseen (Nat.lt_of_not_le reached)]
    have before := agrees w
    unfold shown at before ⊢
    rw [upto_high reached]
    exact before

theorem another_event_agrees [DecidableEq K] {image : Version V → Bool} {t : Int} {hide : Version V → Bool} {cut : Nat}
    {table : List (Row K V)} {j k : K} {log : List (Version V)} (apart : j ≠ k)
    (agrees : Agrees image t hide cut table k log) (v : Version V) : Agrees image t hide cut (post image t j v table) k log := by
  intro w
  rw [another_key_is_untouched apart]
  exact agrees w

/-! ## One record -/

/-- What the writes of a record at one position do to the index, in their order. -/
def appended [DecidableEq K] (image : Version V → Bool) (t : Int) (at_ : Nat) :
    List (Write K V) → List (Row K V) → List (Row K V)
  | [], table => table
  | write :: rest, table => appended image t at_ rest (post image t write.key (write.version at_) table)

theorem record_of_the_key [DecidableEq K] {at_ : Nat} {write : Write K V} {k : K} (here : write.key = k)
    (rest : List (Write K V)) : recordLog at_ (write :: rest) k = recordLog at_ rest k ++ [write.version at_] := by
  unfold recordLog
  rw [List.filter_cons_of_pos (p := fun write : Write K V => decide (write.key = k)) (decide_eq_true here), List.map_cons,
    List.reverse_cons]

theorem record_of_another_key [DecidableEq K] {at_ : Nat} {write : Write K V} {k : K} (apart : write.key ≠ k)
    (rest : List (Write K V)) : recordLog at_ (write :: rest) k = recordLog at_ rest k := by
  unfold recordLog
  rw [List.filter_cons_of_neg (p := fun write : Write K V => decide (write.key = k))
    fun held => apart (of_decide_eq_true held)]

theorem a_record_agrees [DecidableEq K] {image : Version V → Bool} {t : Int} {hide : Version V → Bool} {cut : Nat} {k : K}
    (at_ : Nat) : ∀ (writes : List (Write K V)) (table : List (Row K V)) (log : List (Version V)),
      Agrees image t hide cut table k log →
        Agrees image t hide cut (appended image t at_ writes table) k (recordLog at_ writes k ++ log)
  | [], _, _, agrees => by
    have nothing : recordLog at_ ([] : List (Write K V)) k = [] := rfl
    rw [nothing, List.nil_append]
    exact agrees
  | write :: rest, table, log, agrees => by
    show Agrees image t hide cut (appended image t at_ rest (post image t write.key (write.version at_) table)) k
      (recordLog at_ (write :: rest) k ++ log)
    by_cases here : write.key = k
    · rw [record_of_the_key here, List.append_assoc, here]
      exact a_record_agrees at_ rest _ _ (an_event_agrees agrees (write.version at_))
    · rw [record_of_another_key here]
      exact a_record_agrees at_ rest _ _ (another_event_agrees here agrees (write.version at_))

/-! ## A replay of retained rows -/

/-- The index of one key, from its rows, newest first. -/
def replay [DecidableEq K] (image : Version V → Bool) (t : Int) (k : K) : List (Version V) → List (Row K V)
  | [] => []
  | v :: older => post image t k v (replay image t k older)

/-- The index of the keys, each from its own rows. -/
def replayed [DecidableEq K] (image : Version V → Bool) (t : Int) (keys : List K) (held : K → List (Version V)) :
    List (Row K V) :=
  keys.flatMap fun k => replay image t k (held k)

theorem a_replay_agrees [DecidableEq K] {image : Version V → Bool} {t : Int} {hide : Version V → Bool} {cut : Nat} {k : K} :
    ∀ held : List (Version V), Agrees image t hide cut (replay image t k held) k held
  | [] => by
    intro w
    constructor
    · rintro ⟨⟨row, held, _⟩, _⟩
      have nothing : row ∈ ([] : List (Row K V)) := held
      exact absurd nothing List.not_mem_nil
    · rintro ⟨is, _⟩
      have nothing : (none : Option (Version V)) = some w := is
      cases nothing
  | v :: older => an_event_agrees (a_replay_agrees older) v

theorem a_replay_is_of_its_key [DecidableEq K] {image : Version V → Bool} {t : Int} {k : K} : ∀ held : List (Version V),
    ∀ row ∈ replay image t k held, row.version.1 = k
  | [], row, among => by
    have nothing : row ∈ ([] : List (Row K V)) := among
    exact absurd nothing List.not_mem_nil
  | v :: older, row, among => by
    have before := a_replay_is_of_its_key (image := image) (t := t) (k := k) older
    have inside : row ∈ post image t k v (replay image t k older) := among
    by_cases covers : v.defines t = true
    · rw [post_covering covers] at inside
      rcases List.mem_append.mp inside with new | old
      · obtain ⟨same, _⟩ := asserted_row new
        subst same
        rfl
      · obtain ⟨one, held, same⟩ := List.mem_map.mp old
        have version : one.version = row.version := the_edited_row_has_the_version same rfl
        rw [← version]
        exact before one held
    · rw [post_elsewhere covers] at inside
      exact before row inside

/-- In the index of many keys, a key has what its own replay gives. -/
theorem each_key_has_its_replay [DecidableEq K] {image : Version V → Bool} {t : Int} {keys : List K}
    {held : K → List (Version V)} (listed : ∀ k, held k ≠ [] → k ∈ keys) (k : K) (cut : Nat) (v : Version V) :
    Found (replayed image t keys held) k cut v ↔ Found (replay image t k (held k)) k cut v := by
  constructor
  · rintro ⟨row, among, named, stands⟩
    obtain ⟨j, _, inside⟩ := List.mem_flatMap.mp among
    have own : j = k := (a_replay_is_of_its_key (held j) row inside).symm.trans (congrArg Prod.fst named)
    subst own
    exact ⟨row, inside, named, stands⟩
  · rintro ⟨row, inside, named, stands⟩
    have some_ : held k ≠ [] := by
      intro none_
      rw [none_] at inside
      have nothing : row ∈ ([] : List (Row K V)) := inside
      exact absurd nothing List.not_mem_nil
    exact ⟨row, List.mem_flatMap.mpr ⟨k, listed k some_, inside⟩, named, stands⟩

/-- A store shows what the history shows at each cut from its horizon on, also above the last record. -/
theorem a_store_reads_at_every_cut [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)}
    {masks : Rec → K → Version V → Bool} {old : Version V → Bool} {f : Nat → Rec} {k : K} {n floor through : Nat}
    {held : List (Version V)} (store : Store undo rows masks old f k n floor through held) {cut : Nat} (above : floor ≤ cut)
    {mark : Nat} (reached : through ≤ mark) (t : Int) :
    shown (hidden old masks f k mark) cut held t = shown (hidden old masks f k mark) cut (committed undo rows f k n) t := by
  obtain ⟨low, below, same⟩ := store.reads
  by_cases inside : cut ≤ n
  · exact same cut above inside mark reached t
  · have past : n ≤ cut := Nat.le_of_lt (Nat.lt_of_not_le inside)
    have whole := same n low (Nat.le_refl n) mark reached t
    have all : ∀ v, v ∈ held → v.at_ ≤ cut := fun v member => Nat.le_trans (below v member) past
    unfold shown at whole ⊢
    rw [upto_all below, upto_committed (Nat.le_refl n)] at whole
    rw [upto_all all, upto_committed past]
    exact whole

/-! ## A cap -/

/-- What a cap leaves of a row: `capped` drops each entry above it. -/
def capRow (cap : Nat) (row : Row K V) : Row K V :=
  ⟨row.version, row.born, row.edits.filter fun edit => decide (edit.written ≤ cap)⟩

def capped (cap : Nat) (table : List (Row K V)) : List (Row K V) :=
  (table.filter fun row => decide (row.born ≤ cap)).map (capRow cap)

/-- Under a cap, a cut finds what the lower of the two found before. -/
theorem a_cap_is_a_lower_cut (cap cut : Nat) (table : List (Row K V)) (k : K) (v : Version V) :
    Found (capped cap table) k cut v ↔ Found table k (min cut cap) v := by
  constructor
  · rintro ⟨row, among, named, stands⟩
    obtain ⟨before, held, same⟩ := List.mem_map.mp among
    obtain ⟨inside, low⟩ := List.mem_filter.mp held
    have born : before.born ≤ cap := of_decide_eq_true low
    rw [← same] at named stands
    have early : before.born ≤ cut := stands.1
    refine ⟨before, inside, named, Nat.le_min.mpr ⟨early, born⟩, fun edit among => ?_⟩
    by_cases under : edit.written ≤ cap
    · have late : cut < edit.written := stands.2 edit (List.mem_filter.mpr ⟨among, decide_eq_true under⟩)
      exact Nat.lt_of_le_of_lt (Nat.min_le_left cut cap) late
    · exact Nat.lt_of_le_of_lt (Nat.min_le_right cut cap) (Nat.lt_of_not_le under)
  · rintro ⟨row, inside, named, low, edits⟩
    have both := Nat.le_min.mp low
    refine ⟨capRow cap row, List.mem_map.mpr ⟨row, List.mem_filter.mpr ⟨inside, decide_eq_true both.2⟩, rfl⟩, named,
      both.1, fun edit among => ?_⟩
    obtain ⟨held, under⟩ := List.mem_filter.mp among
    have below : edit.written ≤ cap := of_decide_eq_true under
    have late : min cut cap < edit.written := edits edit held
    omega

/-! ## A cap on valid time -/

/-- Whether the instant lies at or before the valid time of a fork. -/
def reaches (limit : Option Int) (t : Int) : Bool :=
  match limit with
  | none => true
  | some last => decide (t ≤ last)

/-- A version under the valid time of a fork. An erase keeps its span. Rust `ForkCap::left` and `clipped`. -/
def clipped (limit : Option Int) (v : Version V) : Version V :=
  match limit with
  | none => v
  | some last => ⟨v.lo, if v.erases = true then v.hi else min v.hi (last + 1), v.erases, v.at_, v.value⟩

/-- What a fork at a valid time leaves of a version. -/
def left (limit : Option Int) (v : Version V) : Option (Version V) :=
  if v.erases = true ∨ (clipped limit v).lo < (clipped limit v).hi ∨ limit = none then some (clipped limit v) else none

theorem clipped_at (limit : Option Int) (v : Version V) : (clipped limit v).at_ = v.at_ := by cases limit <;> rfl

theorem clipped_erases (limit : Option Int) (v : Version V) : (clipped limit v).erases = v.erases := by cases limit <;> rfl

theorem what_is_left {limit : Option Int} {v u : Version V} (is : left limit v = some u) : u = clipped limit v := by
  unfold left at is
  by_cases some_ : v.erases = true ∨ (clipped limit v).lo < (clipped limit v).hi ∨ limit = none
  · rw [ite_eq_left some_] at is
    exact (Option.some.inj is).symm
  · rw [ite_eq_right some_] at is
    cases is

/-- Up to its valid time a fork defines the instants that its parent's version defines. -/
theorem clipped_defines {limit : Option Int} {t : Int} (near : reaches limit t = true) (v : Version V) :
    (clipped limit v).defines t = v.defines t := by
  cases limit with
  | none => rfl
  | some last =>
    have early : t ≤ last := of_decide_eq_true near
    have upper : (t < if v.erases = true then v.hi else min v.hi (last + 1)) ↔ t < v.hi := by
      by_cases erases : v.erases = true
      · rw [ite_eq_left erases]
      · rw [ite_eq_right erases, Int.lt_min]
        exact ⟨fun both => both.1, fun low => ⟨low, by omega⟩⟩
    show (v.erases || (decide (v.lo ≤ t) && decide (t < if v.erases = true then v.hi else min v.hi (last + 1)))) =
      (v.erases || (decide (v.lo ≤ t) && decide (t < v.hi)))
    rw [decide_eq_decide.mpr upper]

theorem a_version_of_the_instant_is_left {limit : Option Int} {t : Int} (near : reaches limit t = true) {v : Version V}
    (covers : v.defines t = true) : left limit v = some (clipped limit v) := by
  have over : (clipped limit v).defines t = true := (clipped_defines near v).trans covers
  have stays : v.erases = true ∨ (clipped limit v).lo < (clipped limit v).hi ∨ limit = none := by
    by_cases erases : v.erases = true
    · exact Or.inl erases
    · have plain : (clipped limit v).erases = false := (clipped_erases limit v).trans (Bool.eq_false_of_ne_true erases)
      unfold Version.defines at over
      rw [plain, Bool.false_or] at over
      have both := Bool.and_eq_true_iff.mp over
      have low : (clipped limit v).lo ≤ t := of_decide_eq_true both.1
      have high : t < (clipped limit v).hi := of_decide_eq_true both.2
      exact Or.inr (Or.inl (Int.lt_of_le_of_lt low high))
  unfold left
  exact ite_eq_left stays

/-- Up to its valid time a fork shows what its parent shows. -/
theorem a_fork_shows_its_parent {limit : Option Int} {t : Int} (near : reaches limit t = true) : ∀ log : List (Version V),
    show_ (log.filterMap (left limit)) t = (show_ log t).map (clipped limit)
  | [] => rfl
  | v :: rest => by
    have later := a_fork_shows_its_parent near rest
    by_cases covers : v.defines t = true
    · have over : (clipped limit v).defines t = true := (clipped_defines near v).trans covers
      rw [List.filterMap_cons_some (a_version_of_the_instant_is_left near covers), show_covering covers]
      exact show_covering over _
    · rw [show_elsewhere covers, ← later]
      cases is : left limit v with
      | none => rw [List.filterMap_cons_none is]
      | some u =>
        have not_ : ¬ u.defines t = true := by
          rw [what_is_left is, clipped_defines near v]
          exact covers
        rw [List.filterMap_cons_some is]
        exact show_elsewhere not_ _

/-- After its valid time a fork has no version of its parent but an erase. -/
theorem a_version_ends_at_the_valid_time {limit : Option Int} {t : Int} (far : reaches limit t = false) {v u : Version V}
    (is : left limit v = some u) (covers : u.defines t = true) : u.erases = true := by
  have shape := what_is_left is
  subst shape
  by_cases erases : v.erases = true
  · exact (clipped_erases limit v).trans erases
  · exfalso
    have plain : (clipped limit v).erases = false := (clipped_erases limit v).trans (Bool.eq_false_of_ne_true erases)
    unfold Version.defines at covers
    rw [plain, Bool.false_or] at covers
    have high : t < (clipped limit v).hi := of_decide_eq_true (Bool.and_eq_true_iff.mp covers).2
    cases limit with
    | none =>
      have impossible : true = false := far
      cases impossible
    | some last =>
      have late : ¬ t ≤ last := of_decide_eq_false far
      have end_ : (clipped (some last) v).hi = min v.hi (last + 1) := by
        show (if v.erases = true then v.hi else min v.hi (last + 1)) = min v.hi (last + 1)
        exact ite_eq_right erases
      rw [end_, Int.lt_min] at high
      omega

theorem a_fork_ends_at_its_valid_time {limit : Option Int} {t : Int} (far : reaches limit t = false) :
    ∀ (log : List (Version V)) (w : Version V), show_ (log.filterMap (left limit)) t = some w → w.erases = true
  | [], w, is => by
    have nothing : (none : Option (Version V)) = some w := is
    cases nothing
  | v :: rest, w, is => by
    have later := a_fork_ends_at_its_valid_time far rest w
    cases kept : left limit v with
    | none =>
      rw [List.filterMap_cons_none kept] at is
      exact later is
    | some u =>
      rw [List.filterMap_cons_some kept] at is
      by_cases covers : u.defines t = true
      · rw [show_covering covers] at is
        have same : u = w := Option.some.inj is
        rw [← same]
        exact a_version_ends_at_the_valid_time far kept covers
      · rw [show_elsewhere covers] at is
        exact later is

theorem upto_left (limit : Option Int) (cut : Nat) : ∀ log : List (Version V),
    upto cut (log.filterMap (left limit)) = (upto cut log).filterMap (left limit)
  | [] => rfl
  | v :: rest => by
    have later := upto_left limit cut rest
    cases is : left limit v with
    | none =>
      rw [List.filterMap_cons_none is]
      by_cases low : v.at_ ≤ cut
      · rw [upto_low low, List.filterMap_cons_none is, later]
      · rw [upto_high low, later]
    | some u =>
      have same : u.at_ = v.at_ := by rw [what_is_left is, clipped_at]
      rw [List.filterMap_cons_some is]
      by_cases low : v.at_ ≤ cut
      · have too : u.at_ ≤ cut := by
          rw [same]
          exact low
        rw [upto_low low, upto_low too, List.filterMap_cons_some is, later]
      · have too : ¬ u.at_ ≤ cut := by
          rw [same]
          exact low
        rw [upto_high low, upto_high too, later]

/-- The child's records through its cut are the parent's, each under the valid time of the fork. -/
def Inherits [DecidableEq K] (undo : Rec → Option Nat) (rows : Rec → List (Write K V)) (limit : Option Int) (cap : Nat)
    (g f : Nat → Rec) : Prop :=
  ∀ p, 0 < p → p ≤ cap → undo (f p) = undo (g p) ∧
    ∀ k, recordLog p (rows (f p)) k = (recordLog p (rows (g p)) k).filterMap (left limit)

theorem a_fork_commits_its_parent [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)}
    {limit : Option Int} {cap : Nat} {g f : Nat → Rec} (inherits : Inherits undo rows limit cap g f) (k : K) : ∀ n, n ≤ cap →
      committed undo rows f k n = (committed undo rows g k n).filterMap (left limit)
  | 0, _ => rfl
  | n + 1, within => by
    obtain ⟨marks, writes⟩ := inherits (n + 1) (Nat.succ_pos n) within
    have before := a_fork_commits_its_parent inherits k n (Nat.le_of_succ_le within)
    cases marker : undo (g (n + 1)) with
    | none =>
      rw [committed_record marker, committed_record (marks.trans marker), writes k, before, List.filterMap_append]
    | some lower =>
      rw [committed_restore marker, committed_restore (marks.trans marker), before, upto_left]

/-- A row under the valid time of a fork. -/
def under (limit : Option Int) (row : Row K V) : Row K V :=
  ⟨(row.version.1, clipped limit row.version.2), row.born, row.edits⟩

/-- What a fork takes of its parent's index: `capped` at the cut and at the valid time. -/
def handed (limit : Option Int) (t : Int) (cap : Nat) (table : List (Row K V)) : List (Row K V) :=
  if reaches limit t = true then (capped cap table).map (under limit) else []

theorem handed_near {limit : Option Int} {t : Int} (near : reaches limit t = true) (cap : Nat) (table : List (Row K V)) :
    handed limit t cap table = (capped cap table).map (under limit) := by
  unfold handed
  exact ite_eq_left near

theorem handed_far {limit : Option Int} {t : Int} (far : ¬ reaches limit t = true) (cap : Nat) (table : List (Row K V)) :
    handed limit t cap table = [] := by
  unfold handed
  exact ite_eq_right far

/-! ## The life of an index -/

/-- The index of a table at the instant `t` after `n` records of `f`. As in `CommittedRead.Store`, the merges kept every cut
from `horizon` on, and the newest erase that a step applied is at or below `through`. -/
inductive Derived [DecidableEq K] (undo : Rec → Option Nat) (rows : Rec → List (Write K V))
    (masks : Rec → K → Version V → Bool) (image : Version V → Bool) (t : Int) :
    (K → Version V → Bool) → (Nat → Rec) → Nat → Nat → Nat → List (Row K V) → Prop
  /-- A database is born empty. -/
  | empty {old : K → Version V → Bool} {f : Nat → Rec} : Derived undo rows masks image t old f 0 0 0 []
  /-- A record writes the entries of its events. -/
  | record {old : K → Version V → Bool} {f : Nat → Rec} {n horizon through : Nat} {table : List (Row K V)}
      (before : Derived undo rows masks image t old f n horizon through table) (plain : undo (f (n + 1)) = none) :
      Derived undo rows masks image t old f (n + 1) horizon through (appended image t (n + 1) (rows (f (n + 1))) table)
  /-- The marker of a restore leaves the entries through its cap. -/
  | restored {old : K → Version V → Bool} {f : Nat → Rec} {n horizon through cap : Nat} {table : List (Row K V)}
      (before : Derived undo rows masks image t old f n horizon through table) (marker : undo (f (n + 1)) = some cap)
      (kept : horizon ≤ cap) (below : cap ≤ n) :
      Derived undo rows masks image t old f (n + 1) horizon through (capped cap table)
  /-- Entries go of versions that the reader hides, or that stand at no cut that is still read. Of a hidden version any
  entries may be left. -/
  | cleared {old : K → Version V → Bool} {f : Nat → Rec} {n horizon through raised mark : Nat} {table new : List (Row K V)}
      (before : Derived undo rows masks image t old f n horizon through table) (above : horizon ≤ raised)
      (risen : through ≤ mark)
      (least : ∀ row ∈ new, hidden (old row.version.1) masks f row.version.1 mark row.version.2 = false → row ∈ table)
      (all : ∀ row ∈ table, hidden (old row.version.1) masks f row.version.1 mark row.version.2 = false →
        ∀ cut, raised ≤ cut → Stands row cut → row ∈ new) :
      Derived undo rows masks image t old f n raised mark new
  /-- The entries are derived again from the rows that the store holds, each key's in the order of the commits. -/
  | rebuilt {old : K → Version V → Bool} {f : Nat → Rec} {n horizon through : Nat} {keys : List K}
      {held : K → List (Version V)} (store : ∀ k, Store undo rows masks (old k) f k n horizon through (held k))
      (listed : ∀ k, held k ≠ [] → k ∈ keys) (sorted : ∀ k, (held k).Pairwise fun newer older => older.at_ ≤ newer.at_) :
      Derived undo rows masks image t old f n horizon through (replayed image t keys held)
  /-- A fork at the cut `cap`, and perhaps at a valid time, takes its parent's entries under both. Its readers hide what the
  parent's erases took, through a mark that had reached those that the parent's index applied. -/
  | forked {old more : K → Version V → Bool} {g f : Nat → Rec} {n horizon through cap mark : Nat} {limit : Option Int}
      {table : List (Row K V)} (before : Derived undo rows masks image t old g n horizon through table)
      (kept : horizon ≤ cap) (below : cap ≤ n) (reached : through ≤ mark)
      (stands : ∀ p lower, cap < p → p ≤ n → undo (g p) = some lower → cap ≤ lower)
      (inherits : Inherits undo rows limit cap g f) (still : ∀ v, image (clipped limit v) = image v)
      (hides : ∀ k v, hidden (old k) masks g k mark v = true → more k (clipped limit v) = true) :
      Derived undo rows masks image t more f cap horizon 0 (handed limit t cap table)

/-- What `Derived` keeps of each key, at each cut from the horizon on and for each reader whose mark reached what the index
applied. -/
def Posts [DecidableEq K] (undo : Rec → Option Nat) (rows : Rec → List (Write K V)) (masks : Rec → K → Version V → Bool)
    (image : Version V → Bool) (t : Int) (old : K → Version V → Bool) (f : Nat → Rec) (n horizon through : Nat)
    (table : List (Row K V)) : Prop :=
  ∀ k mark, through ≤ mark → ∀ cut, horizon ≤ cut →
    Agrees image t (hidden (old k) masks f k mark) cut table k (committed undo rows f k n)

theorem a_later_mark_sees_no_more {masks : Rec → K → Version V → Bool} {f : Nat → Rec} {hide : Version V → Bool} {k : K}
    {mark later : Nat} (within : mark ≤ later) {v : Version V} (seen : hidden hide masks f k later v = false) :
    hidden hide masks f k mark v = false := by
  cases taken : hidden hide masks f k mark v with
  | false => rfl
  | true =>
    have too : hidden hide masks f k later v = true := hidden_mono (fun _ taken => taken) within v taken
    rw [seen] at too
    cases too

/-- What a fork's reader sees, the reader of its parent sees. -/
theorem a_fork_sees_no_more {masks : Rec → K → Version V → Bool} {f g : Nat → Rec} {hide more : Version V → Bool} {k : K}
    {limit : Option Int} {mark own : Nat} {v : Version V}
    (hides : hidden hide masks g k mark v = true → more (clipped limit v) = true)
    (seen : hidden more masks f k own (clipped limit v) = false) : hidden hide masks g k mark v = false := by
  cases taken : hidden hide masks g k mark v with
  | false => rfl
  | true =>
    have both := Bool.or_eq_false_iff.mp seen
    have too := hides taken
    rw [both.1] at too
    cases too

section
variable [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)} {masks : Rec → K → Version V → Bool}
  {image : Version V → Bool} {t : Int} {old : K → Version V → Bool} {f : Nat → Rec} {n horizon through : Nat}
  {table : List (Row K V)}

theorem an_empty_index_posts : Posts undo rows masks image t old f 0 0 0 [] := by
  exact fun k _ _ _ _ => a_replay_agrees (k := k) []

theorem a_record_posts (before : Posts undo rows masks image t old f n horizon through table)
    (plain : undo (f (n + 1)) = none) :
    Posts undo rows masks image t old f (n + 1) horizon through (appended image t (n + 1) (rows (f (n + 1))) table) := by
  intro k mark reached cut above
  rw [committed_record plain]
  exact a_record_agrees (n + 1) _ _ _ (before k mark reached cut above)

theorem a_restore_posts {cap : Nat} (before : Posts undo rows masks image t old f n horizon through table)
    (marker : undo (f (n + 1)) = some cap) (kept : horizon ≤ cap) :
    Posts undo rows masks image t old f (n + 1) horizon through (capped cap table) := by
  intro k mark reached cut above v
  have lower := before k mark reached (min cut cap) (Nat.le_min.mpr ⟨above, kept⟩) v
  rw [committed_restore marker, a_cap_is_a_lower_cut]
  unfold shown at lower ⊢
  rw [upto_upto]
  exact lower

theorem a_cleared_index_posts {raised mark : Nat} {new : List (Row K V)}
    (before : Posts undo rows masks image t old f n horizon through table) (above : horizon ≤ raised) (risen : through ≤ mark)
    (least : ∀ row ∈ new, hidden (old row.version.1) masks f row.version.1 mark row.version.2 = false → row ∈ table)
    (all : ∀ row ∈ table, hidden (old row.version.1) masks f row.version.1 mark row.version.2 = false →
      ∀ cut, raised ≤ cut → Stands row cut → row ∈ new) :
    Posts undo rows masks image t old f n raised mark new := by
  intro k later reached cut over v
  refine Iff.trans ?_ (before k later (Nat.le_trans risen reached) cut (Nat.le_trans above over) v)
  constructor
  · rintro ⟨⟨row, among, named, stands⟩, seen⟩
    have open_ : hidden (old row.version.1) masks f row.version.1 mark row.version.2 = false := by
      rw [named]
      exact a_later_mark_sees_no_more reached seen
    exact ⟨⟨row, least row among open_, named, stands⟩, seen⟩
  · rintro ⟨⟨row, among, named, stands⟩, seen⟩
    have open_ : hidden (old row.version.1) masks f row.version.1 mark row.version.2 = false := by
      rw [named]
      exact a_later_mark_sees_no_more reached seen
    exact ⟨⟨row, all row among open_ cut over stands, named, stands⟩, seen⟩

theorem a_rebuilt_index_posts {keys : List K} {held : K → List (Version V)}
    (store : ∀ k, Store undo rows masks (old k) f k n horizon through (held k)) (listed : ∀ k, held k ≠ [] → k ∈ keys) :
    Posts undo rows masks image t old f n horizon through (replayed image t keys held) := by
  intro k mark reached cut above v
  rw [each_key_has_its_replay listed, ← a_store_reads_at_every_cut (store k) above reached t]
  exact a_replay_agrees (held k) v

theorem a_handed_index_posts {more : K → Version V → Bool} {g : Nat → Rec} {cap mark : Nat} {limit : Option Int}
    (before : Posts undo rows masks image t old g n horizon through table) (kept : horizon ≤ cap) (below : cap ≤ n)
    (reached : through ≤ mark) (stands : ∀ p lower, cap < p → p ≤ n → undo (g p) = some lower → cap ≤ lower)
    (inherits : Inherits undo rows limit cap g f) (still : ∀ v, image (clipped limit v) = image v)
    (hides : ∀ k v, hidden (old k) masks g k mark v = true → more k (clipped limit v) = true) :
    Posts undo rows masks image t more f cap horizon 0 (handed limit t cap table) := by
  intro k own _ cut above w
  have there : upto cap (committed undo rows g k n) = committed undo rows g k cap := by
    obtain ⟨rest, size⟩ := Nat.exists_eq_add_of_le below
    rw [size]
    exact later_history_keeps_a_cut rest fun p lower late early => stands p lower late (by omega)
  have narrow : upto cut (committed undo rows f k cap) =
      (upto (min cut cap) (committed undo rows g k n)).filterMap (left limit) := by
    rw [a_fork_commits_its_parent inherits k cap (Nat.le_refl cap), ← there, upto_left, upto_upto]
  have parent := before k mark reached (min cut cap) (Nat.le_min.mpr ⟨above, kept⟩)
  unfold Agrees shown at parent
  unfold shown
  rw [narrow, a_verdict_is_open]
  by_cases near : reaches limit t = true
  · rw [handed_near near, a_fork_shows_its_parent near]
    constructor
    · rintro ⟨⟨row, among, named, holds⟩, seen⟩
      obtain ⟨one, inside, same⟩ := List.mem_map.mp among
      rw [← same] at named holds
      have key : one.version.1 = k := congrArg Prod.fst named
      have cut_ : clipped limit one.version.2 = w := congrArg Prod.snd named
      rw [← cut_] at seen ⊢
      have found : Found table k (min cut cap) one.version.2 :=
        (a_cap_is_a_lower_cut cap cut table k one.version.2).mp ⟨one, inside, Prod.ext key rfl, holds⟩
      have verdict := (parent one.version.2).mp ⟨found, a_fork_sees_no_more (hides k _) seen⟩
      have shows := a_verdict_is_open.mp verdict.1
      exact ⟨⟨congrArg (Option.map (clipped limit)) shows.1, (clipped_erases limit _).trans shows.2.1, seen⟩,
        (still _).trans verdict.2⟩
    · rintro ⟨⟨is, plain, seen⟩, posts⟩
      obtain ⟨v, shows, cut_⟩ := Option.map_eq_some_iff.mp is
      rw [← cut_] at plain seen posts ⊢
      have verdict := (parent v).mpr ⟨a_verdict_is_open.mpr ⟨shows, (clipped_erases limit v).symm.trans plain,
        a_fork_sees_no_more (hides k v) seen⟩, (still v).symm.trans posts⟩
      obtain ⟨one, inside, named, holds⟩ := (a_cap_is_a_lower_cut cap cut table k v).mpr verdict.1
      have names : (under limit one).version = (k, clipped limit v) :=
        congrArg (fun version : K × Version V => (version.1, clipped limit version.2)) named
      exact ⟨⟨under limit one, List.mem_map.mpr ⟨one, inside, rfl⟩, names, holds⟩, seen⟩
  · rw [handed_far near]
    constructor
    · rintro ⟨⟨row, among, _⟩, _⟩
      exact absurd among List.not_mem_nil
    · rintro ⟨⟨is, plain, _⟩, _⟩
      have erases := a_fork_ends_at_its_valid_time (Bool.eq_false_of_ne_true near) _ w is
      rw [plain] at erases
      cases erases

/-- Each step of an index keeps it beside the history. -/
theorem Derived.posts (derived : Derived undo rows masks image t old f n horizon through table) :
    Posts undo rows masks image t old f n horizon through table := by
  induction derived with
  | empty => exact an_empty_index_posts
  | record _ plain ih => exact a_record_posts ih plain
  | restored _ marker kept _ ih => exact a_restore_posts ih marker kept
  | cleared _ above risen least all ih => exact a_cleared_index_posts ih above risen least all
  | rebuilt store listed _ => exact a_rebuilt_index_posts store listed
  | forked _ kept below reached stands inherits still hides ih =>
    exact a_handed_index_posts ih kept below reached stands inherits still hides

/-! ## The theorem -/

/-- What the history of a cut is, seen from a later record. -/
theorem the_cut_is_still_there {k : K} {cut : Nat} (within : cut ≤ n)
    (stands : ∀ p cap, cut < p → p ≤ n → undo (f p) = some cap → cut ≤ cap) :
    upto cut (committed undo rows f k n) = committed undo rows f k cut := by
  obtain ⟨more, size⟩ := Nat.exists_eq_add_of_le within
  rw [size]
  exact later_history_keeps_a_cut more fun p cap late early => stands p cap late (by omega)

/-- **A committed row stands in its index.** The index was derived through record `n`. Its merges kept the cut, no later
restore took the cut back, and the reader's mark reached each erase that the index applied. Then the version that a read at
the cut shows of `k` stands in the index there, where it is one that the index posts (`image`). -/
theorem a_committed_row_stands_in_its_index (derived : Derived undo rows masks image t old f n horizon through table)
    {k : K} {cut mark : Nat} (kept : horizon ≤ cut) (within : cut ≤ n) (reached : through ≤ mark)
    (stands : ∀ p cap, cut < p → p ≤ n → undo (f p) = some cap → cut ≤ cap) {v : Version V} (posts : image v = true)
    (shows : judge (hidden (old k) masks f k mark) (show_ (committed undo rows f k cut) t) = some v) :
    ∃ row ∈ table, row.version = (k, v) ∧ row.life.stands cut = true := by
  have verdict : shown (hidden (old k) masks f k mark) cut (committed undo rows f k n) t = some v := by
    unfold shown
    rw [the_cut_is_still_there within stands]
    exact shows
  obtain ⟨row, held, named, holds⟩ := ((derived.posts k mark reached cut kept v).mpr ⟨verdict, posts⟩).1
  exact ⟨row, held, named, a_row_that_stands_lives row holds⟩

/-- **A seek finds each committed row that its filter selects**, in a read that no missing section refuses. -/
theorem a_seek_finds_each_committed_row [DecidableEq (K × Version V)] {κ : Type} (cmp : κ → κ → Ordering)
    (terms : List (Comparison × κ)) (value : K × Version V → Option κ)
    (derived : Derived undo rows masks image t old f n horizon through table) {generation : Nat}
    {runs : List (Run (K × Version V))} (whole : Table generation table runs) {served : List (Entry (K × Version V))}
    (answer : RTDB.Read.OrderedPostings.read generation runs = some served) {k : K} {cut mark : Nat} (kept : horizon ≤ cut)
    (within : cut ≤ n) (reached : through ≤ mark)
    (stands : ∀ p cap, cut < p → p ≤ n → undo (f p) = some cap → cut ≤ cap) {v : Version V} (posts : image v = true)
    (shows : judge (hidden (old k) masks f k mark) (show_ (committed undo rows f k cut) t) = some v)
    (selected : ∀ term ∈ terms, admits (compared cmp term.1 (value (k, v)) (some term.2)) = true) :
    finds (fun version => window cmp terms (value version)) cut served (k, v) = true := by
  obtain ⟨row, held, named, lives⟩ := a_committed_row_stands_in_its_index derived kept within reached stands posts shows
  rw [← named] at selected ⊢
  exact a_seek_loses_no_row cmp terms value whole answer cut row held lives selected

end

/-! ## What the check of a read gives -/

/-- What a read asks before it uses its files: its masks hold the erase of each patch that it reads them through. -/
def PatchesHeld (mark : Nat) (patches : List Nat) : Prop := ∀ erase ∈ patches, erase ≤ mark

/-- The newest erase that the index applied reached a file as a patch, or the index applied none. So the mark of a read that
the check let through reached it. -/
theorem a_checked_read_reaches_what_its_index_applied {through mark : Nat} {patches : List Nat}
    (newest : through = 0 ∨ through ∈ patches) (held : PatchesHeld mark patches) : through ≤ mark := by
  rcases newest with none_ | among
  · rw [none_]
    exact Nat.zero_le mark
  · exact held through among

section
variable [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)} {masks : Rec → K → Version V → Bool}
  {image : Version V → Bool} {t : Int} {old : K → Version V → Bool} {f : Nat → Rec} {n horizon through : Nat}
  {table : List (Row K V)}

/-- **A read that the check lets through finds each committed row in the index**, also where an erase patched some of its
files and not the others. -/
theorem a_checked_read_finds_each_committed_row (derived : Derived undo rows masks image t old f n horizon through table)
    {patches : List Nat} (newest : through = 0 ∨ through ∈ patches) {k : K} {cut mark : Nat} (held : PatchesHeld mark patches)
    (kept : horizon ≤ cut) (within : cut ≤ n) (stands : ∀ p cap, cut < p → p ≤ n → undo (f p) = some cap → cut ≤ cap)
    {v : Version V} (posts : image v = true)
    (shows : judge (hidden (old k) masks f k mark) (show_ (committed undo rows f k cut) t) = some v) :
    ∃ row ∈ table, row.version = (k, v) ∧ row.life.stands cut = true :=
  a_committed_row_stands_in_its_index derived kept within (a_checked_read_reaches_what_its_index_applied newest held) stands
    posts shows

end

/-! ## The other way round -/

/-- The edits of a row cover the instant and lie in the order of the commits, none of them after `n`. -/
def Ordered (n : Nat) (row : Row K V) : Prop :=
  (∀ edit ∈ row.edits, edit.covers = true ∧ edit.written ≤ n) ∧ row.edits.Pairwise fun older newer => older.written ≤ newer.written

theorem Ordered.later {row : Row K V} {n more : Nat} (ordered : Ordered n row) (within : n ≤ more) : Ordered more row :=
  ⟨fun edit held => ⟨(ordered.1 edit held).1, Nat.le_trans (ordered.1 edit held).2 within⟩, ordered.2⟩

/-- A cap leaves the edits at or below it, in their order. -/
theorem Ordered.under_a_cap {row : Row K V} {n : Nat} (ordered : Ordered n row) (cap : Nat) : Ordered cap (capRow cap row) :=
  ⟨fun edit held => ⟨(ordered.1 edit (List.mem_filter.mp held).1).1, of_decide_eq_true (List.mem_filter.mp held).2⟩,
    List.Pairwise.sublist List.filter_sublist ordered.2⟩

/-- Where the edits are in order, the first one decides, so a row that lives at a cut stands there. -/
theorem a_row_that_lives_stands {row : Row K V} {n cut : Nat} (ordered : Ordered n row) (lives : row.life.stands cut = true) :
    Stands row cut := by
  obtain ⟨_, _, edits⟩ := row
  unfold RTDB.Read.OrderedPostings.History.life Life.stands at lives
  have both := Bool.and_eq_true_iff.mp lives
  refine ⟨of_decide_eq_true both.1, ?_⟩
  cases edits with
  | nil => exact fun edit held => absurd held List.not_mem_nil
  | cons first rest =>
    have covers : first.covers = true := (ordered.1 first (List.mem_cons_self ..)).1
    have ends : ended (first :: rest) = some first.written := by simp [ended, covers]
    have late : cut < first.written := by simpa [ends] using both.2
    intro edit held
    rcases List.mem_cons.mp held with here | later
    · rw [here]
      exact late
    · exact Nat.lt_of_lt_of_le late ((List.pairwise_cons.mp ordered.2).1 edit later)

theorem an_edit_keeps_the_order [DecidableEq K] {k : K} {at_ : Nat} {row : Row K V} (ordered : Ordered at_ row) :
    Ordered at_ (edited k at_ row) := by
  by_cases here : row.version.1 = k
  · rw [an_edit_of_its_key here]
    constructor
    · intro edit held
      rcases List.mem_append.mp held with old | new
      · exact ordered.1 edit old
      · obtain rfl := List.mem_singleton.mp new
        exact ⟨rfl, Nat.le_refl _⟩
    · refine List.pairwise_append.mpr ⟨ordered.2, List.pairwise_singleton .., fun older held newer new => ?_⟩
      obtain rfl := List.mem_singleton.mp new
      exact (ordered.1 older held).2
  · rw [an_edit_of_another_key here]
    exact ordered

/-- An event keeps the order of the rows that `Open` admits, where the older ones that it admits are in order. -/
theorem an_event_keeps_the_order [DecidableEq K] {image : Version V → Bool} {t : Int} {Open : K × Version V → Prop} {k : K}
    {v : Version V} {table : List (Row K V)} (before : ∀ row ∈ table, Open row.version → Ordered v.at_ row) :
    ∀ row ∈ post image t k v table, Open row.version → Ordered v.at_ row := by
  intro row among seen
  by_cases covers : v.defines t = true
  · rw [post_covering covers] at among
    rcases List.mem_append.mp among with new | old
    · rw [(asserted_row new).1]
      exact ⟨fun edit held => absurd held List.not_mem_nil, List.Pairwise.nil⟩
    · obtain ⟨one, held, same⟩ := List.mem_map.mp old
      have version : one.version = row.version := the_edited_row_has_the_version same rfl
      rw [← version] at seen
      rw [← same]
      exact an_edit_keeps_the_order (before one held seen)
  · rw [post_elsewhere covers] at among
    exact before row among seen

theorem a_record_keeps_the_order [DecidableEq K] {image : Version V → Bool} {t : Int} {Open : K × Version V → Prop}
    (at_ : Nat) : ∀ (writes : List (Write K V)) (table : List (Row K V)),
      (∀ row ∈ table, Open row.version → Ordered at_ row) →
        ∀ row ∈ appended image t at_ writes table, Open row.version → Ordered at_ row
  | [], _, before => before
  | write :: rest, _, before => a_record_keeps_the_order at_ rest _
      (an_event_keeps_the_order (k := write.key) (v := write.version at_) before)

theorem a_replay_is_in_order [DecidableEq K] {image : Version V → Bool} {t : Int} {k : K} :
    ∀ (held : List (Version V)) (last : Nat), (∀ v, v ∈ held → v.at_ ≤ last) →
      (held.Pairwise fun newer older => older.at_ ≤ newer.at_) → ∀ row ∈ replay image t k held, Ordered last row
  | [], _, _, _, row, among => by
    have nothing : row ∈ ([] : List (Row K V)) := among
    exact absurd nothing List.not_mem_nil
  | v :: older, last, below, sorted, row, among => by
    obtain ⟨first, rest⟩ := List.pairwise_cons.mp sorted
    have before := a_replay_is_in_order (image := image) (t := t) (k := k) older v.at_ first rest
    have here : Ordered v.at_ row := an_event_keeps_the_order (image := image) (t := t) (Open := fun _ => True) (k := k)
      (v := v) (fun row held _ => before row held) row among trivial
    exact here.later (below v (List.mem_cons_self ..))

section
variable [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)} {masks : Rec → K → Version V → Bool}
  {image : Version V → Bool} {t : Int} {old : K → Version V → Bool} {f : Nat → Rec} {n horizon through : Nat}
  {table : List (Row K V)}

/-- Each row that a reader does not hide has its edits in order. -/
theorem Derived.in_order (derived : Derived undo rows masks image t old f n horizon through table) :
    ∀ row ∈ table, ∀ mark, through ≤ mark →
      hidden (old row.version.1) masks f row.version.1 mark row.version.2 = false → Ordered n row := by
  induction derived with
  | empty => exact fun row among => absurd among List.not_mem_nil
  | @record old f n _ _ _ _ _ ih =>
    intro row among mark reached seen
    exact a_record_keeps_the_order (Open := fun named => hidden (old named.1) masks f named.1 mark named.2 = false) (n + 1) _ _
      (fun one held open_ => (ih one held mark reached open_).later (Nat.le_succ n)) row among seen
  | @restored _ _ n _ _ cap _ _ _ _ below ih =>
    intro row among mark reached seen
    obtain ⟨one, held, same⟩ := List.mem_map.mp among
    rw [← same] at seen ⊢
    have ordered := ih one (List.mem_filter.mp held).1 mark reached seen
    exact (ordered.under_a_cap cap).later (Nat.le_succ_of_le below)
  | cleared _ _ risen least _ ih =>
    intro row among mark reached seen
    exact ih row (least row among (a_later_mark_sees_no_more reached seen)) mark (Nat.le_trans risen reached) seen
  | rebuilt store _ sorted =>
    intro row among _ _ _
    obtain ⟨k, _, inside⟩ := List.mem_flatMap.mp among
    exact a_replay_is_in_order _ _ (store k).reads.2.1 (sorted k) row inside
  | @forked _ _ _ _ _ _ _ cap mark limit table _ _ _ reached _ _ _ hides ih =>
    intro row among own _ seen
    by_cases near : reaches limit t = true
    · rw [handed_near near] at among
      obtain ⟨cut_, held, same⟩ := List.mem_map.mp among
      obtain ⟨one, kept, was⟩ := List.mem_map.mp held
      rw [← same, ← was] at seen ⊢
      have ordered := ih one (List.mem_filter.mp kept).1 mark reached (a_fork_sees_no_more (hides one.version.1 one.version.2) seen)
      exact ordered.under_a_cap cap
    · rw [handed_far near] at among
      exact absurd among List.not_mem_nil

/-- **A row that stands in the index is a committed row that shows**, unless the reader hides it. So an index gives no wrong
row: the reader asks of each posting only whether an erase took its version. -/
theorem a_standing_posting_is_a_committed_row (derived : Derived undo rows masks image t old f n horizon through table)
    {cut mark : Nat} (kept : horizon ≤ cut) (within : cut ≤ n) (reached : through ≤ mark)
    (stands : ∀ p cap, cut < p → p ≤ n → undo (f p) = some cap → cut ≤ cap) {k : K} {v : Version V} {row : Row K V}
    (held : row ∈ table) (named : row.version = (k, v)) (lives : row.life.stands cut = true)
    (seen : hidden (old k) masks f k mark v = false) :
    judge (hidden (old k) masks f k mark) (show_ (committed undo rows f k cut) t) = some v := by
  have open_ : hidden (old row.version.1) masks f row.version.1 mark row.version.2 = false := by
    rw [named]
    exact seen
  have holds := a_row_that_lives_stands (derived.in_order row held mark reached open_) lives
  have verdict := ((derived.posts k mark reached cut kept v).mp ⟨⟨row, held, named, holds⟩, seen⟩).1
  unfold shown at verdict
  rw [the_cut_is_still_there within stands] at verdict
  exact verdict

end

/-! ## Controls -/

/-- A merge dropped the version that ended at 2, and a restore then goes back to 1. The history shows the version and the
index has nothing. -/
theorem a_restore_below_the_horizon_loses_a_row :
    let old : Version Nat := ⟨0, 10, false, 1, 7⟩
    let new : Version Nat := ⟨0, 10, false, 2, 8⟩
    (shown (fun _ => false) 1 [new, old] 5).map Version.value = some 7 ∧
      (capped 1 (post (fun _ => true) 5 0 new ([] : List (Row Nat Nat)))).length = 0 ∧
      (capped 1 (post (fun _ => true) 5 0 new (post (fun _ => true) 5 0 old ([] : List (Row Nat Nat))))).length = 1 := by
  decide

/-- A purge that knows a version by its number alone takes the entry of the version that another line gave that number. -/
theorem a_purge_of_a_shown_version_loses_it :
    let row : Version Nat := ⟨0, 10, false, 4, 7⟩
    (shown (fun _ => false) 4 [row] 5).map Version.value = some 7 ∧
      ((post (fun _ => true) 5 0 row ([] : List (Row Nat Nat))).filter fun posted =>
        !decide (posted.version.2.at_ = 4)).length = 0 := by
  decide

/-- An index that posts a row and does not end the older one finds both. -/
theorem an_event_that_ends_nothing_finds_two_rows :
    let old : Version Nat := ⟨0, 10, false, 1, 7⟩
    let new : Version Nat := ⟨0, 10, false, 2, 8⟩
    (([⟨(0, new), 2, []⟩, ⟨(0, old), 1, []⟩] : List (Row Nat Nat)).filter fun row => row.life.stands 2).length = 2 ∧
      ((post (fun _ => true) 5 0 new (post (fun _ => true) 5 0 old ([] : List (Row Nat Nat)))).filter fun row =>
        row.life.stands 2).length = 1 := by
  decide

/-- An erase took both versions of a row, and its patch reached only the file of the newer one. Without the check, a read whose
masks miss the erase finds the older version, which had ended. -/
theorem half_an_erase_finds_a_row_that_ended :
    let old : Version Nat := ⟨0, 10, false, 1, 7⟩
    let new : Version Nat := ⟨0, 10, false, 2, 8⟩
    (shown (fun _ => false) 2 [new, old] 5).map Version.value = some 8 ∧
      (([⟨(0, old), 1, []⟩] : List (Row Nat Nat)).filter fun row => row.life.stands 2).map (fun row =>
        row.version.2.value) = [7] := by
  decide

#print axioms an_edit_writes_its_entry
#print axioms Derived.posts
#print axioms a_committed_row_stands_in_its_index
#print axioms a_seek_finds_each_committed_row
#print axioms a_checked_read_finds_each_committed_row
#print axioms Derived.in_order
#print axioms a_standing_posting_is_a_committed_row

end RTDB.System.CommittedPostings
