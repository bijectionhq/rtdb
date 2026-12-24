import RTDB.Core.History
import RTDB.Log.StreamBasis
import RTDB.Read.VersionLog
import RTDB.System.CommittedRead

set_option autoImplicit false

/-!
# RTDB.System.RecordEffect

What one record does to every answer: the rows that it writes, the versions that it takes back, and the versions that it
erases.

`CommittedRead` reads a history through three functions of a record, `undo`, `rows` and `masks`, and says nothing of how
they go together. `Record` gives the three from one value. A commit writes rows and can erase; it takes nothing back. A
restore takes back what came after its cap; it writes no row and erases nothing.

* `one_record`: the three effects at once, for each row, instant and cut.
  An earlier cut that the record does not take back loses what the record erases, and nothing else changes there.
  At the new head the record's own rows come first.
  After a restore each cut from the cap on answers what the cap answers.
* `what_stands`: the fold over the records is the log of the records that no restore took back (`VersionLog.standing`). So
  what a server holds after folding, and what the undone intervals of the head say, are the same history.
* `a_restore_takes_back_no_erase`: a version that an erase took stays hidden, also where the restore took back the cut of
  the erase. The control `an_erase_that_a_restore_took_back_would_show_the_row` drops that and shows the row again.
* `restore_cap_iff`, `a_birth_is_no_restore`: a `.lineage` entry is a restore when it names the incarnation of the log that
  it lies in. One that names another incarnation is the birth of this database.
* `undone_positions`: its cap is a version. In a log whose versions run ahead of its positions, a cap that is read as a
  position takes back other records (`a_cap_read_as_a_position_undoes_nothing`, offset 10).

## The premises

| Premise | What supplies it |
| --- | --- |
| `Record.writes` | The rows that `stage_record` writes, each at its key: `JournalFacts.a_slot_holds_the_rows_of_its_commit`, Verus `decided_once` (`stages_each_row`) and `live_install`. |
| `Record.undoes` | The cap and the marker of a `Restored` record: Verus `restore_spans`. A reader takes a version for undone exactly inside `(cap, marker)`: `basis::interval::covers`. |
| `Record.takes` | The versions that the entry of the erase names: Verus `masked_row` and `temporal`. |
| A restore writes no row and carries no erase | Read in the source: a `Restored` record holds the marker and a census, and no decision. |
| `hidden` with every erase of the log | A read takes the mark of its log afresh: `Erase.Lifetime`. |

Lean was not run on this file.
-/

namespace RTDB.System.RecordEffect

open RTDB.Read.VisibleWindow (Version show_ show_append)
open RTDB.Read.KeyLog (Write recordLog)
open RTDB.Read.VersionLog
open CommittedRead (committed committed_record committed_restore erased hidden judge shown upto upto_append
  upto_committed upto_upto)

variable {K V : Type}

/-! ## A record -/

/-- What a record of the log says of the rows. `takes` names the versions that it erases. -/
inductive Record (K V : Type) where
  | commit (rows : List (Write K V)) (takes : K → Version V → Bool)
  | restore (cap : Nat)

def Record.undoes : Record K V → Option Nat
  | .commit _ _ => none
  | .restore cap => some cap

def Record.writes : Record K V → List (Write K V)
  | .commit rows _ => rows
  | .restore _ => []

def Record.takes : Record K V → K → Version V → Bool
  | .commit _ takes => takes
  | .restore _ => fun _ _ => false

theorem a_restore_writes_nothing {record : Record K V} {cap : Nat} (marker : record.undoes = some cap) :
    record.writes = [] := by
  cases record with
  | commit rows takes => simp [Record.undoes] at marker
  | restore _ => rfl

theorem a_restore_erases_nothing {record : Record K V} {cap : Nat} (marker : record.undoes = some cap) :
    record.takes = fun _ _ => false := by
  cases record with
  | commit rows takes => simp [Record.undoes] at marker
  | restore _ => rfl

/-- The versions of `k` after `n` records, newest first. -/
def held [DecidableEq K] (f : Nat → Record K V) (k : K) (n : Nat) : List (Version V) :=
  committed Record.undoes Record.writes f k n

/-- What `k` shows at a cut and an instant once `n` records are in the log. The reader hides what the databases before this
one erased (`old`) and what these records erased. -/
def answer [DecidableEq K] (old : Version V → Bool) (f : Nat → Record K V) (k : K) (n cut : Nat) (t : Int) :
    Option (Version V) :=
  shown (hidden old Record.takes f k n) cut (held f k n) t

/-! ## Its effect on an answer -/

theorem judge_twice (first second : Version V → Bool) : ∀ found : Option (Version V),
    judge second (judge first found) = judge (fun v => first v || second v) found
  | none => rfl
  | some v => by
    cases gone : v.erases <;> cases one : first v <;> cases two : second v <;> simp [judge, gone, one, two]

theorem hidden_step (old : Version V → Bool) (f : Nat → Record K V) (k : K) (n : Nat) :
    hidden old Record.takes f k (n + 1) = fun v => hidden old Record.takes f k n v || (f (n + 1)).takes k v := by
  funext v
  show (old v || ((f (n + 1)).takes k v || erased Record.takes f k n v)) =
    ((old v || erased Record.takes f k n v) || (f (n + 1)).takes k v)
  generalize old v = before
  generalize (f (n + 1)).takes k v = now
  generalize erased Record.takes f k n v = own
  cases before <;> cases now <;> cases own <;> rfl

/-- A record that does not take a cut back changes no version there. -/
theorem same_rows [DecidableEq K] {f : Nat → Record K V} {k : K} {n cut : Nat} (within : cut ≤ n)
    (stands : ∀ cap, (f (n + 1)).undoes = some cap → cut ≤ cap) :
    upto cut (held f k (n + 1)) = upto cut (held f k n) := by
  unfold held
  cases marker : (f (n + 1)).undoes with
  | none =>
    have late : upto cut (recordLog (n + 1) (f (n + 1)).writes k) = [] :=
      List.filter_eq_nil_iff.mpr fun v member low => by
        have early := of_decide_eq_true low
        rw [record_at member] at early
        omega
    rw [committed_record marker, upto_append, late, List.nil_append]
  | some cap => rw [committed_restore marker, upto_upto, Nat.min_eq_left (stands cap marker)]

/-- An earlier cut loses what the record erases. Nothing else changes there. -/
theorem an_earlier_cut_loses_what_is_erased [DecidableEq K] (old : Version V → Bool) {f : Nat → Record K V} {k : K}
    {n cut : Nat} (within : cut ≤ n) (stands : ∀ cap, (f (n + 1)).undoes = some cap → cut ≤ cap) (t : Int) :
    answer old f k (n + 1) cut t = judge ((f (n + 1)).takes k) (answer old f k n cut t) := by
  unfold answer shown
  rw [same_rows within stands, judge_twice, hidden_step]

/-- At the new head the rows of the record come before the older ones. -/
theorem a_commit_shows_its_rows_first [DecidableEq K] (old : Version V → Bool) {f : Nat → Record K V} {k : K} {n : Nat}
    (plain : (f (n + 1)).undoes = none) (t : Int) :
    answer old f k (n + 1) (n + 1) t = judge (hidden old Record.takes f k (n + 1))
      ((show_ (recordLog (n + 1) (f (n + 1)).writes k) t).or (show_ (held f k n) t)) := by
  unfold answer shown held
  rw [upto_committed (Nat.le_refl (n + 1)), committed_record plain, show_append]
  rfl

/-- An instant that the record does not write shows at the new head what it showed before, less what the record erases. -/
theorem an_unwritten_instant_loses_what_is_erased [DecidableEq K] (old : Version V → Bool) {f : Nat → Record K V} {k : K}
    {n : Nat} (plain : (f (n + 1)).undoes = none) {t : Int}
    (unwritten : show_ (recordLog (n + 1) (f (n + 1)).writes k) t = none) :
    answer old f k (n + 1) (n + 1) t = judge ((f (n + 1)).takes k) (answer old f k n n t) := by
  rw [a_commit_shows_its_rows_first old plain, unwritten, Option.none_or]
  unfold answer shown held
  rw [upto_committed (Nat.le_refl n), judge_twice, hidden_step]

/-- A restore gives no erased version back. -/
theorem a_restore_takes_back_no_erase (old : Version V → Bool) {f : Nat → Record K V} (k : K) {n cap : Nat}
    (marker : (f (n + 1)).undoes = some cap) :
    hidden old Record.takes f k (n + 1) = hidden old Record.takes f k n := by
  rw [hidden_step, a_restore_erases_nothing marker]
  funext v
  exact Bool.or_false _

/-- After a restore each cut from the cap on answers what the cap answers. -/
theorem a_restore_answers_its_cap [DecidableEq K] (old : Version V → Bool) {f : Nat → Record K V} {k : K} {n cap cut : Nat}
    (marker : (f (n + 1)).undoes = some cap) (above : cap ≤ cut) (t : Int) :
    answer old f k (n + 1) cut t = answer old f k n cap t := by
  unfold answer shown held
  rw [a_restore_takes_back_no_erase old k marker, committed_restore marker, upto_upto, Nat.min_eq_right above]

/-- **What one record writes, takes back and erases**, for each row, instant and cut. -/
theorem one_record [DecidableEq K] (old : Version V → Bool) (f : Nat → Record K V) (k : K) (n : Nat) (t : Int) :
    (∀ cut, cut ≤ n → (∀ cap, (f (n + 1)).undoes = some cap → cut ≤ cap) →
      answer old f k (n + 1) cut t = judge ((f (n + 1)).takes k) (answer old f k n cut t)) ∧
    ((f (n + 1)).undoes = none →
      answer old f k (n + 1) (n + 1) t = judge (hidden old Record.takes f k (n + 1))
        ((show_ (recordLog (n + 1) (f (n + 1)).writes k) t).or (show_ (held f k n) t))) ∧
    ∀ cap, (f (n + 1)).undoes = some cap → ∀ cut, cap ≤ cut →
      answer old f k (n + 1) cut t = answer old f k n cap t :=
  ⟨fun _ within stands => an_earlier_cut_loses_what_is_erased old within stands t,
    fun plain => a_commit_shows_its_rows_first old plain t,
    fun _ marker _ above => a_restore_answers_its_cap old marker above t⟩

/-! ## The whole log -/

/-- The records of the log, each with its version. -/
def records (f : Nat → Record K V) : Nat → List (Nat × List (Write K V))
  | 0 => []
  | n + 1 => records f n ++ [(n + 1, (f (n + 1)).writes)]

/-- The undone intervals of the head after `n` records, the newest first: the cap of each restore and its marker. -/
def markers (f : Nat → Record K V) : Nat → List (Nat × Nat)
  | 0 => []
  | n + 1 => match (f (n + 1)).undoes with
    | some cap => (cap, n + 1) :: markers f n
    | none => markers f n

theorem markers_commit {f : Nat → Record K V} {n : Nat} (plain : (f (n + 1)).undoes = none) :
    markers f (n + 1) = markers f n := by
  simp only [markers, plain]

theorem markers_restore {f : Nat → Record K V} {n cap : Nat} (marker : (f (n + 1)).undoes = some cap) :
    markers f (n + 1) = (cap, n + 1) :: markers f n := by
  simp only [markers, marker]

theorem record_below {f : Nat → Record K V} {record : Nat × List (Write K V)} : ∀ {n : Nat},
    record ∈ records f n → record.1 ≤ n
  | 0, member => absurd member List.not_mem_nil
  | n + 1, member => by
    rcases List.mem_append.mp member with older | own
    · exact Nat.le_succ_of_le (record_below older)
    · rw [List.mem_singleton.mp own]
      exact Nat.le_refl _

theorem marker_below {f : Nat → Record K V} {span : Nat × Nat} : ∀ {n : Nat}, span ∈ markers f n → span.2 ≤ n
  | 0, member => absurd member List.not_mem_nil
  | n + 1, member => by
    cases marker : (f (n + 1)).undoes with
    | none =>
      rw [markers_commit marker] at member
      exact Nat.le_succ_of_le (marker_below member)
    | some cap =>
      rw [markers_restore marker] at member
      rcases List.mem_cons.mp member with own | older
      · rw [own]
        exact Nat.le_refl _
      · exact Nat.le_succ_of_le (marker_below older)

/-- No restore undoes a version at or above its marker. -/
theorem not_undone_from {spans : List (Nat × Nat)} {p : Nat} (above : ∀ span, span ∈ spans → span.2 ≤ p) :
    undone spans p = false := by
  cases found : undone spans p with
  | false => rfl
  | true =>
    obtain ⟨span, member, inside⟩ := List.any_eq_true.mp found
    have below := of_decide_eq_true (Bool.and_eq_true_iff.mp inside).2
    have limit := above span member
    omega

/-- The newest record stands, and its rows are the newest of the log. -/
theorem the_last_record_stands [DecidableEq K] {f : Nat → Record K V} (k : K) {n : Nat} {spans : List (Nat × Nat)}
    (above : ∀ span, span ∈ spans → span.2 ≤ n + 1) :
    stampedLog (standing spans (records f (n + 1))) k =
      recordLog (n + 1) (f (n + 1)).writes k ++ stampedLog (standing spans (records f n)) k := by
  have own : ([(n + 1, (f (n + 1)).writes)] : List (Nat × List (Write K V))).filter
      (fun record => !undone spans record.1) = [(n + 1, (f (n + 1)).writes)] :=
    List.filter_eq_self.mpr fun record member => by
      rw [List.mem_singleton.mp member]
      show (!undone spans (n + 1)) = true
      rw [not_undone_from above]
      rfl
  have single : stampedLog [(n + 1, (f (n + 1)).writes)] k = recordLog (n + 1) (f (n + 1)).writes k := rfl
  show stampedLog ((records f n ++ [(n + 1, (f (n + 1)).writes)]).filter fun record => !undone spans record.1) k = _
  rw [List.filter_append, own, a_fork_reads_its_parent_below, single]
  rfl

/-- **What the fold over the records holds is what no restore took back.** -/
theorem what_stands [DecidableEq K] (f : Nat → Record K V) (k : K) : ∀ n : Nat,
    held f k n = stampedLog (standing (markers f n) (records f n)) k
  | 0 => rfl
  | n + 1 => by
    have before : committed Record.undoes Record.writes f k n =
      stampedLog (standing (markers f n) (records f n)) k := what_stands f k n
    unfold held
    cases marker : (f (n + 1)).undoes with
    | none =>
      rw [committed_record marker, markers_commit marker, before,
        the_last_record_stands k fun span member => Nat.le_succ_of_le (marker_below member)]
    | some cap =>
      have above : ∀ span, span ∈ (cap, n + 1) :: markers f n → span.2 ≤ n + 1 := fun span member => by
        rcases List.mem_cons.mp member with own | older
        · rw [own]
          exact Nat.le_refl _
        · exact Nat.le_succ_of_le (marker_below older)
      have nothing : recordLog (n + 1) ([] : List (Write K V)) k = [] := rfl
      rw [committed_restore marker, markers_restore marker, before, the_last_record_stands k above,
        a_restore_writes_nothing marker, nothing, List.nil_append]
      unfold upto
      rw [cut_log]
      unfold standing
      rw [List.filter_filter]
      refine congrArg (fun kept => stampedLog kept k) (List.filter_congr fun record member => ?_)
      have low := record_below member
      show (decide (record.1 ≤ cap) && !undone (markers f n) record.1) =
        !undone ((cap, n + 1) :: markers f n) record.1
      rw [undone_cons]
      by_cases early : record.1 ≤ cap
      · rw [decide_eq_true early, decide_eq_false (show ¬ cap < record.1 by omega), Bool.false_and, Bool.false_or,
          Bool.true_and]
      · rw [decide_eq_false early, decide_eq_true (show cap < record.1 by omega),
          decide_eq_true (show record.1 < n + 1 by omega), Bool.true_and, Bool.true_or, Bool.not_true, Bool.false_and]

/-- No answer comes from a version that lies in an undone interval of the head. -/
theorem no_undone_version_is_held [DecidableEq K] {f : Nat → Record K V} {k : K} {n : Nat} {v : Version V}
    (member : v ∈ held f k n) : undone (markers f n) v.at_ = false := by
  rw [what_stands] at member
  exact no_undone_version member

/-! ## Which entry of a log is a restore -/

/-- The cap of the restore that an entry in the log of `self` marks. -/
def restoreCap {W : Type} (self : Core.Incarnation) : Core.Entry W → Option Nat
  | .lineage lineage => if lineage.predecessor.incarnation = self then some lineage.predecessor.through else none
  | _ => none

theorem restore_cap_iff {W : Type} {self : Core.Incarnation} {entry : Core.Entry W} {cap : Nat} :
    restoreCap self entry = some cap ↔ ∃ lineage, entry = .lineage lineage ∧ lineage.predecessor = ⟨self, cap⟩ := by
  constructor
  · intro found
    cases entry with
    | lineage lineage =>
      have found : (if lineage.predecessor.incarnation = self then some lineage.predecessor.through else none) =
        some cap := found
      by_cases own : lineage.predecessor.incarnation = self
      · rw [ite_eq_left own] at found
        refine ⟨lineage, rfl, ?_⟩
        show (⟨lineage.predecessor.incarnation, lineage.predecessor.through⟩ : Core.Cut) = ⟨self, cap⟩
        rw [own, Option.some.inj found]
      · rw [ite_eq_right own] at found
        cases found
    | _ => simp [restoreCap] at found
  · intro named
    obtain ⟨lineage, same, predecessor⟩ := named
    rw [same]
    show (if lineage.predecessor.incarnation = self then some lineage.predecessor.through else none) = some cap
    rw [predecessor]
    exact ite_eq_left rfl

/-- The entry that names the history a database was born from takes nothing back. -/
theorem a_birth_is_no_restore {W : Type} {self : Core.Incarnation} {lineage : Core.Lineage}
    (other : lineage.predecessor.incarnation ≠ self) : restoreCap self (.lineage lineage : Core.Entry W) = none :=
  ite_eq_right other

/-- The record that an entry is, given the rows and the erases of a commit. -/
def ofEntry {W : Type} (self : Core.Incarnation) (writes : Core.Entry W → List (Write K V))
    (takes : Core.Entry W → K → Version V → Bool) (entry : Core.Entry W) : Record K V :=
  match restoreCap self entry with
  | some cap => .restore cap
  | none => .commit (writes entry) (takes entry)

theorem an_entry_undoes_from_its_cap {W : Type} (self : Core.Incarnation) (writes : Core.Entry W → List (Write K V))
    (takes : Core.Entry W → K → Version V → Bool) (entry : Core.Entry W) :
    (ofEntry self writes takes entry).undoes = restoreCap self entry := by
  unfold ofEntry
  cases restoreCap self entry <;> rfl

/-- The cap of a restore is a version, so a log whose versions run ahead of its positions moves it by the offset. -/
theorem undone_positions (basis : StreamBasis) {p q version marker cap : Nat} (own : basis.version p = some version)
    (mark : basis.version q = some marker) :
    undone [(cap, marker)] version = (decide (cap < p + basis.offset) && decide (p < q)) := by
  have here := StreamBasis.version_eq own
  have there := StreamBasis.version_eq mark
  have order : decide (version < marker) = decide (p < q) := decide_eq_decide.mpr (by omega)
  show (decide (cap < version) && decide (version < marker) || false) = _
  rw [Bool.or_false, order, here]

/-! ## Controls -/

/-- Offset 10: the restore at position 5 goes back to version 12, which is position 2. It takes back positions 3 and 4. The
same cap read as a position lies above the marker and takes back nothing. -/
theorem a_cap_read_as_a_position_undoes_nothing :
    ([1, 2, 3, 4, 5].filter fun p => undone [(12, 5 + 10)] (p + 10)) = [3, 4] ∧
      ([1, 2, 3, 4, 5].filter fun p => undone [(12, 5)] p) = [] := by decide

/-- A row at 1, its erase at 2, and a restore at 3 back to 1. -/
def erasedThenRestored : Nat → Record Nat Nat
  | 1 => .commit [⟨0, 0, 9, false, 5⟩] fun _ _ => false
  | 2 => .commit [] fun _ _ => true
  | _ => .restore 1

/-- The restored head and the cap itself show no erased row. A reader that hid only the erases through the cap would show it. -/
theorem an_erase_that_a_restore_took_back_would_show_the_row :
    (answer (fun _ => false) erasedThenRestored 0 3 3 4).map Version.at_ = none ∧
      (answer (fun _ => false) erasedThenRestored 0 3 1 4).map Version.at_ = none ∧
      (shown (hidden (fun _ => false) Record.takes erasedThenRestored 0 1) 3 (held erasedThenRestored 0 3) 4).map
        Version.at_ = some 1 := by decide

#print axioms one_record
#print axioms what_stands
#print axioms restore_cap_iff
#print axioms undone_positions

end RTDB.System.RecordEffect
