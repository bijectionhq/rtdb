import RTDB.Read.OrderedPostings

set_option autoImplicit false

/-!
# A run derived again holds what the writes derived

A section reaches a run in two ways. A write takes the state that the older events of its row left and derives the
entries of the new event. A flush, a merge or a repair derives a run's section from retained history: it replays every
event of each row in commit order and keeps the entries of the events that the run owns. Both call
`rtdb_index::derive::derive_event`, so both are one fold.

* `a_rebuild_is_the_write`: replay from the start, with the older events owned by other runs, emits what a write from the
  state after them emits.
* `the_runs_share_out_the_entries`: where each event belongs to one run, the runs together emit what the fold emits.
* `a_table_of_replayed_runs`: so the premise `Table.whole` of `OrderedPostings.a_seek_loses_no_row` holds of runs whose
  sections are derived in either way.

* `an_unrefused_rebuild_owns_each_event_once`: a rebuild that `derive_file` does not refuse owns the events that the run
  holds, each as often as the run holds it.

The step here is one version at one valid instant, as in `PairedEntries`. Read and not proved here: a piece (row version and
valid start) tells two retained events apart, a fingerprint tells two contents of one event apart, `derive_events` asks
once about each event of the history, `derive_file` refuses a run that still holds an unclaimed event at the end, and both
paths give `derive_event` the image of the same put. The history is the retained one. A merge that drops versions
replays what it keeps (`PairedEntries.a_merge_keeps_every_count`).
-/

namespace RTDB.Read.RunDerivation

open RTDB.Read.SignedCount
open RTDB.Read.PairedEntries
open RTDB.Read.OrderedPostings

/-! ## One fold -/

/-- The entries that a replay of the events keeps: those of the events that are owned. -/
def emitted {State Event Out : Type} (step : State → Event → State × List Out) (owns : Event → Bool) :
    State → List Event → List Out
  | _, [] => []
  | state, event :: rest =>
    (if owns event then (step state event).2 else []) ++ emitted step owns (step state event).1 rest

/-- The state that the events leave. -/
def after {State Event Out : Type} (step : State → Event → State × List Out) : State → List Event → State
  | state, [] => state
  | state, event :: rest => after step (step state event).1 rest

/-- A replay from the start that owns none of the older events emits what a write from the state after them emits. -/
theorem a_rebuild_is_the_write {State Event Out : Type} (step : State → Event → State × List Out)
    (owns : Event → Bool) : ∀ (older : List Event) (state : State) (own : List Event),
      (∀ event ∈ older, owns event = false) →
        emitted step owns state (older ++ own) = emitted step owns (after step state older) own
  | [], _, _, _ => rfl
  | event :: rest, state, own, others => by
    have first := others event (List.mem_cons_self ..)
    have skipped : emitted step owns state (event :: (rest ++ own)) =
        emitted step owns (step state event).1 (rest ++ own) := by
      simp [emitted, first]
    exact skipped.trans (a_rebuild_is_the_write step owns rest (step state event).1 own
      fun other held => others other (List.mem_cons_of_mem event held))

/-! ## The runs together -/

theorem two_parts {α β : Type} (first second : α → List β) :
    ∀ items : List α, (items.flatMap fun item => first item ++ second item).Perm
      (items.flatMap first ++ items.flatMap second)
  | [] => List.Perm.refl []
  | item :: rest => by
    have later := two_parts first second rest
    simp only [List.flatMap_cons, List.append_assoc]
    refine List.Perm.append_left (first item) ?_
    refine (List.Perm.append_left (second item) later).trans ?_
    rw [← List.append_assoc, ← List.append_assoc]
    exact List.Perm.append_right _ List.perm_append_comm

theorem one_run_owns_it {Out : Type} (own : Nat) (entries : List Out) :
    ∀ runs : List Nat, runs.Nodup → own ∈ runs →
      runs.flatMap (fun run => if decide (own = run) then entries else []) = entries
  | [], _, held => nomatch held
  | run :: rest, once, held => by
    have apart := List.nodup_cons.mp once
    rw [List.flatMap_cons]
    by_cases here : own = run
    · have none : rest.flatMap (fun run => if decide (own = run) then entries else []) = [] := by
        apply List.flatMap_eq_nil_iff.mpr
        intro other among
        have differs : own ≠ other := by
          intro same
          apply apart.1
          rw [← here, same]
          exact among
        exact ite_eq_right (fun h => absurd (of_decide_eq_true h) differs)
      rw [none, List.append_nil]
      exact by simp [here]
    · have later : own ∈ rest := (List.mem_cons.mp held).resolve_left here
      rw [one_run_owns_it own entries rest apart.2 later]
      have absent : (if decide (own = run) then entries else []) = [] :=
        ite_eq_right (fun h => absurd (of_decide_eq_true h) here)
      exact (congrArg (· ++ entries) absent).trans (List.nil_append entries)

/-- Where each event belongs to one of the runs, the runs together emit what the whole fold emits. -/
theorem the_runs_share_out_the_entries {State Event Out : Type} (step : State → Event → State × List Out)
    (owner : Event → Nat) (runs : List Nat) (once : runs.Nodup) :
    ∀ (events : List Event) (state : State), (∀ event ∈ events, owner event ∈ runs) →
      (runs.flatMap fun run => emitted step (fun event => decide (owner event = run)) state events).Perm
        (emitted step (fun _ => true) state events)
  | [], state, _ => by
    have none : (runs.flatMap fun run => emitted step (fun event => decide (owner event = run)) state []) = [] :=
      List.flatMap_eq_nil_iff.mpr fun _ _ => rfl
    rw [none]
    exact List.Perm.refl []
  | event :: rest, state, owned => by
    have parts := two_parts (fun run => if decide (owner event = run) then (step state event).2 else [])
      (fun run => emitted step (fun event => decide (owner event = run)) (step state event).1 rest) runs
    rw [one_run_owns_it (owner event) (step state event).2 runs once (owned event (List.mem_cons_self ..))] at parts
    have later := the_runs_share_out_the_entries step owner runs once rest (step state event).1
      fun other held => owned other (List.mem_cons_of_mem event held)
    have whole : emitted step (fun _ => true) state (event :: rest) =
        (step state event).2 ++ emitted step (fun _ => true) (step state event).1 rest := by
      simp [emitted]
    rw [whole]
    exact parts.trans (List.Perm.append_left _ later)

/-! ## The events that a rebuild owns -/

/-- What a rebuild does with one event of the history. -/
inductive Claim where
  | owned
  | elsewhere
  | refused
deriving DecidableEq

/-- Rust `derive::claim::claims`, by link area `run_claim`. -/
def claims (held unclaimed same : Bool) : Claim :=
  if held then if unclaimed && same then .owned else .refused else .elsewhere

/-- The events of the run that a walk over the history leaves unclaimed, or nothing where the walk is refused. `derive_file`
starts with all events of the run. -/
def unclaimed {Event Piece : Type} [DecidableEq Event] [DecidableEq Piece] (piece : Event → Piece) (run : List Event) :
    List Event → List Event → Option (List Event)
  | waits, [] => some waits
  | waits, event :: rest =>
    match claims (decide (piece event ∈ run.map piece)) (decide (piece event ∈ waits.map piece)) (decide (event ∈ waits)) with
    | .owned => unclaimed piece run (waits.erase event) rest
    | .elsewhere => unclaimed piece run waits rest
    | .refused => none

theorem an_owned_event_waited {held waited same : Bool} (is : claims held waited same = .owned) : same = true := by
  revert is
  cases held <;> cases waited <;> cases same <;> decide

theorem an_event_elsewhere_is_not_held {held waited same : Bool} (is : claims held waited same = .elsewhere) :
    held = false := by
  revert is
  cases held <;> cases waited <;> cases same <;> decide

theorem the_owned_and_the_waiting_are_the_run {Event Piece : Type} [DecidableEq Event] [DecidableEq Piece]
    (piece : Event → Piece) (run : List Event) : ∀ (history waits left : List Event), (∀ event ∈ waits, event ∈ run) →
      unclaimed piece run waits history = some left →
        ((history.filter fun event => decide (event ∈ run)) ++ left).Perm waits
  | [], waits, left, _, ends => by
    have is : waits = left := Option.some.inj ends
    rw [is]
    exact List.Perm.refl left
  | event :: rest, waits, left, within, ends => by
    unfold unclaimed at ends
    cases claim : claims (decide (piece event ∈ run.map piece)) (decide (piece event ∈ waits.map piece))
        (decide (event ∈ waits)) with
    | refused => simp only [claim] at ends; cases ends
    | elsewhere =>
      simp only [claim] at ends
      have out : event ∉ run := fun held =>
        of_decide_eq_false (an_event_elsewhere_is_not_held claim) (List.mem_map_of_mem held)
      rw [List.filter_cons_of_neg (by simpa using out)]
      exact the_owned_and_the_waiting_are_the_run piece run rest waits left within ends
    | owned =>
      simp only [claim] at ends
      have here : event ∈ waits := of_decide_eq_true (an_owned_event_waited claim)
      have later := the_owned_and_the_waiting_are_the_run piece run rest (waits.erase event) left
        (fun other held => within other (List.mem_of_mem_erase held)) ends
      rw [List.filter_cons_of_pos (by simpa using within event here), List.cons_append]
      exact (List.Perm.cons event later).trans (List.perm_cons_erase here).symm

/-- A rebuild that is not refused owns exactly the events that the run holds, each as often as the run holds it. So `owns`
in `emitted` is membership in the run. -/
theorem an_unrefused_rebuild_owns_each_event_once {Event Piece : Type} [DecidableEq Event] [DecidableEq Piece]
    (piece : Event → Piece) (run history : List Event) (whole : unclaimed piece run run history = some []) :
    (history.filter fun event => decide (event ∈ run)).Perm run := by
  have all := the_owned_and_the_waiting_are_the_run piece run history run [] (fun _ held => held) whole
  rwa [List.append_nil] at all

/-! ## The entries of a table -/

variable {Version : Type}

/-- What `derive_event` does to one version at one instant. The state is whether the version is written and holds the
instant. Its put asserts it, and a later edit retracts it where it covers an instant that the version still holds. -/
def write (version : Version) : Option Bool → Edit → Option Bool × List (Entry Version)
  | none, put => (some true, [⟨version, put.written, true⟩])
  | some held, edit =>
    (some (held && !edit.covers), if held && edit.covers then [⟨version, edit.written, false⟩] else [])

/-- The put of a version and the later edits of its row. -/
def events (row : History Version) : List Edit := ⟨row.born, true⟩ :: row.edits

theorem later_edits_emit_the_derived (version : Version) :
    ∀ (edits : List Edit) (held : Bool),
      emitted (write version) (fun _ => true) (some held) edits = derived version held edits
  | [], held => by cases held <;> rfl
  | edit :: rest, held => by
    have later := later_edits_emit_the_derived version rest
    cases held <;> cases covers : edit.covers <;> simp [emitted, write, derived, covers, later]

theorem a_row_emits_its_entries (row : History Version) :
    emitted (write row.version) (fun _ => true) none (events row) = row.entries := by
  have later := later_edits_emit_the_derived row.version row.edits true
  simp [events, History.entries, emitted, write, later]

/-- What a run derives of the rows' histories, where `owner` gives the run of the event that one position wrote. -/
def replayed (owner : Version → Nat → Nat) (rows : List (History Version)) (run : Nat) : List (Entry Version) :=
  rows.flatMap fun row =>
    emitted (write row.version) (fun edit => decide (owner row.version edit.written = run)) none (events row)

theorem the_runs_derive_every_entry (owner : Version → Nat → Nat) (runs : List Nat) (once : runs.Nodup) :
    ∀ rows : List (History Version),
      (∀ row ∈ rows, ∀ edit ∈ events row, owner row.version edit.written ∈ runs) →
        (runs.flatMap (replayed owner rows)).Perm (rows.flatMap History.entries)
  | [], _ => by
    have none : runs.flatMap (replayed owner ([] : List (History Version))) = [] :=
      List.flatMap_eq_nil_iff.mpr fun _ _ => rfl
    rw [none]
    exact List.Perm.refl []
  | row :: rest, owned => by
    have parts := two_parts
      (fun run => emitted (write row.version) (fun edit => decide (owner row.version edit.written = run)) none (events row))
      (replayed owner rest) runs
    have mine := the_runs_share_out_the_entries (write row.version) (fun edit => owner row.version edit.written) runs once
      (events row) none (owned row (List.mem_cons_self ..))
    rw [a_row_emits_its_entries] at mine
    have later := the_runs_derive_every_entry owner runs once rest
      fun other held => owned other (List.mem_cons_of_mem row held)
    rw [List.flatMap_cons]
    exact parts.trans (mine.append later)

theorem described_runs_derive (describe : Nat → Run Version) (derives : Nat → List (Entry Version))
    (is : ∀ run, (describe run).derives = derives run) :
    ∀ runs : List Nat, (runs.map describe).flatMap Run.derives = runs.flatMap derives
  | [] => rfl
  | run :: rest => by
    rw [List.map_cons, List.flatMap_cons, List.flatMap_cons, is run, described_runs_derive describe derives is rest]

/-- Runs that derive their sections by replay, and whose descriptors keep what `Run.Kept` says, are a table in which a
seek loses no row. -/
theorem a_table_of_replayed_runs [DecidableEq Version] {generation : Nat} (rows : List (History Version))
    (owner : Version → Nat → Nat) (runs : List Nat) (describe : Nat → Run Version)
    (versions : (rows.map History.version).Nodup) (once : runs.Nodup)
    (later : ∀ row ∈ rows, ∀ edit ∈ row.edits, row.born < edit.written)
    (owned : ∀ row ∈ rows, ∀ edit ∈ events row, owner row.version edit.written ∈ runs)
    (derives : ∀ run, (describe run).derives = replayed owner rows run)
    (kept : ∀ run ∈ runs, (describe run).Kept generation) :
    Table generation rows (runs.map describe) where
  once := versions
  later := later
  kept := by
    intro described held
    obtain ⟨run, among, is⟩ := List.mem_map.mp held
    rw [← is]
    exact kept run among
  whole := by
    rw [described_runs_derive describe (replayed owner rows) derives runs]
    exact the_runs_derive_every_entry owner runs once rows owned

/-! ## Controls -/

/-- A run that replays its own event without the older ones asserts a version that it must retract, so the ended version
counts twice. -/
theorem a_rebuild_without_the_older_events_revives_a_version :
    emitted (write 1) (fun edit => decide (edit.written = 2)) none [⟨1, true⟩, ⟨2, true⟩]
        = [(⟨1, 2, false⟩ : Entry Nat)] ∧
      emitted (write 1) (fun edit => decide (edit.written = 2)) none [⟨2, true⟩] = [(⟨1, 2, true⟩ : Entry Nat)] := by
  constructor <;> rfl

/-- Without the last check a run keeps an event that the history lacks, and its entry is missing. -/
theorem an_unclaimed_event_is_lost : unclaimed (fun event : Nat => event) [1, 2] [1, 2] [2, 3] = some [1] := by decide

#print axioms a_rebuild_is_the_write
#print axioms an_unrefused_rebuild_owns_each_event_once
#print axioms the_runs_share_out_the_entries
#print axioms a_table_of_replayed_runs

end RTDB.Read.RunDerivation
