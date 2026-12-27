import RTDB.Read.Removal
import RTDB.Read.VersionLog
import RTDB.System.CommitStep

set_option autoImplicit false

/-!
# A read at a cut shows the committed rows of that cut, minus the erased ones

`committed` is the specification. It reads the history alone: a record adds its rows, and the marker of a restore takes
back what came after its cap. `erased` collects the erases of the history. `shown` is what an instant of valid time shows:
the newest committed version that covers it, and nothing when that version deletes the row or an erase took it.

`Store` is what a server can hold for a key after `n` records. It follows the life of a store: a birth, a record that it
folds, the marker of a restore, and any replacement of its rows by a flush or a merge. A root is a store at the cut where
it was written, so a recovery opens an earlier store and folds the records after it. Every replay, crash and writer
replacement is therefore a chain of these steps on one history (`Store.on`, for the log of another segment).

* `Store.reads`: at each cut from the horizon of its merges on, a store shows what the history shows.
* `Store.own`: a store holds no version that the history does not have.
* `Store.fork`: a fork's store begins with its parent's rows through the cut of its birth, and its readers hide what the
  parent's erases took.
* `a_merge_keeps`: a merge that drops only what an erase hides, and keeps the newest version of each instant for every cut
  that may still be read, is such a replacement. It takes the law of `Read.Removal`.
* `a_page_shows_the_committed_rows`: the same for a served page.
* `an_erase_below_the_mark_is_hidden`: a page shows no version that an erase at or below its mark took. An erase is reported
  only once the mark reached it, so a reported erase is hidden. One that is committed and not yet marked can still show its
  rows at an earlier cut.
* `a_read_of_acknowledged_records`: along an execution, with the history of any later instant in place of the log that the
  server read. The rows that a page showed at an acknowledged cut are the rows of that cut from then on.

An erase needs no premise about what is behind it. The newest version is found first and judged after, so an erased version
never lets an older one through.

## The premises

| Premise | What supplies it |
| --- | --- |
| `Store.record` | `rowsOf` and `newest_row_first` in `Read.LiveFold`, Verus `live_install` and `trie_insert`. The records come in order without a gap: Verus `fold`. |
| `Store.restore`, fields `kept`, `below` | Verus `restore_spans`: a restore names a cap at or above the horizon of the merges and at or below the head. That a store drops the undone rows is read in the source. |
| `Store.replaced`, field `keeps` | `a_merge_keeps`, from Verus `compaction_step::a_merge_loses_only_what_an_erase_hides`. A flush keeps every row: Verus `rewrite_verdict` and `slices_kept`. |
| `masks` through `mark` | Verus `erase_mark` (`decision::counted`): a reader takes every erase through the mark that it read, and no other. |
| `reached` | A root is published only over erases that the mark had reached (Verus `erase_mark`, `told_through`), and the mark only rises. That a reader takes its mark after its store is read in the source. Where it does not (`protected_answer`, a follower), `a_page_under_an_earlier_mark` says what the page can lack. |
| `Store.fork`, fields `kept`, `same`, `old` | `StandingImage.a_child_carries_its_parent` gives the records: `f` is the line `StandingImage.continued`, and `continued_agrees` is `same`. That a fork's cut lies at or above the horizon of its parent's merges, and that a reader takes the marks of the whole chain (`read_masks`, `AncestorMarks::Fresh`), are read in the source (`restorable_range`). |
| `rows` | The rows that `stage_record` writes for a record: Verus `decided_once::stages_each_row`. |
| `Served` | `Read.PageLaws.served_by`, through the link area `served_page`. |
| `Acknowledged`, `Performed`, `Backed`, `kept` | As `CommitStep` says. |

`Store.fork` speaks of one key. The keys that the filter of a fork leaves out are not covered.

Lean was not run on this file.
-/

namespace RTDB.System.CommittedRead

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Built one_ideal_run)
open _root_.Logkeeper.NativeMoves (Backed)
open _root_.Logkeeper.ReplacedWriter (CallsAt Vote inRun)
open CommitStep (Acknowledged durable_in_run)
open LogCalls (Performed)
open WriterReplacement (Execution)
open RTDB.Read.VisibleWindow (Version show_ show_append)
open RTDB.Read.KeyLog (Write recordLog)
open RTDB.Read.VersionLog (record_at)
open RTDB.Read.ServedPage (Page Served)
open RTDB.Read.PageLaws (keep spanOf shown_member)
open RTDB.Read.Removal (KeepsShown only_what_was_meant_to_go)

/-! ## What a history says of a key -/

section
variable {Rec K V : Type}

/-- The part of a list of versions that a cut admits. -/
def upto (cut : Nat) (versions : List (Version V)) : List (Version V) :=
  versions.filter fun v => decide (v.at_ ≤ cut)

/-- The versions of `k` after `n` records, newest first. `undo` gives the cap of a restore marker, and `rows` what any other
record writes. -/
def committed [DecidableEq K] (undo : Rec → Option Nat) (rows : Rec → List (Write K V)) (f : Nat → Rec) (k : K) :
    Nat → List (Version V)
  | 0 => []
  | n + 1 => match undo (f (n + 1)) with
    | some cap => upto cap (committed undo rows f k n)
    | none => recordLog (n + 1) (rows (f (n + 1))) k ++ committed undo rows f k n

/-- Whether an erase among the first `n` records took the version `v` of `k`. -/
def erased (masks : Rec → K → Version V → Bool) (f : Nat → Rec) (k : K) : Nat → Version V → Bool
  | 0, _ => false
  | n + 1, v => masks (f (n + 1)) k v || erased masks f k n v

/-- The verdict on the newest version of an instant: a delete shows no row, and neither does a version that `hide` names. -/
def judge (hide : Version V → Bool) : Option (Version V) → Option (Version V)
  | none => none
  | some v => if (v.erases || hide v) = true then none else some v

/-- What `versions` show at a cut and an instant. -/
def shown (hide : Version V → Bool) (cut : Nat) (versions : List (Version V)) (t : Int) : Option (Version V) :=
  judge hide (show_ (upto cut versions) t)

theorem committed_record [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)} {f : Nat → Rec}
    {k : K} {n : Nat} (plain : undo (f (n + 1)) = none) :
    committed undo rows f k (n + 1) = recordLog (n + 1) (rows (f (n + 1))) k ++ committed undo rows f k n := by
  simp only [committed, plain]

theorem committed_restore [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)} {f : Nat → Rec}
    {k : K} {n cap : Nat} (marker : undo (f (n + 1)) = some cap) :
    committed undo rows f k (n + 1) = upto cap (committed undo rows f k n) := by
  simp only [committed, marker]

/-- The versions depend only on the records. -/
theorem committed_agrees [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)} {f g : Nat → Rec}
    {k : K} : ∀ {n : Nat}, Agree f g n → committed undo rows f k n = committed undo rows g k n
  | 0, _ => rfl
  | n + 1, same => by
    have here : f (n + 1) = g (n + 1) := same (n + 1) (Nat.succ_pos n) (Nat.le_refl _)
    have before := committed_agrees (undo := undo) (rows := rows) (k := k) (n := n)
      fun p pos within => same p pos (Nat.le_succ_of_le within)
    cases marker : undo (f (n + 1)) with
    | none =>
      have there : undo (g (n + 1)) = none := here ▸ marker
      rw [committed_record marker, committed_record there, here, before]
    | some cap =>
      have there : undo (g (n + 1)) = some cap := here ▸ marker
      rw [committed_restore marker, committed_restore there, before]

theorem erased_agrees {masks : Rec → K → Version V → Bool} {f g : Nat → Rec} {k : K} :
    ∀ {n : Nat}, Agree f g n → erased masks f k n = erased masks g k n
  | 0, _ => rfl
  | n + 1, same => by
    have here : f (n + 1) = g (n + 1) := same (n + 1) (Nat.succ_pos n) (Nat.le_refl _)
    have before := erased_agrees (masks := masks) (k := k) (n := n)
      fun p pos within => same p pos (Nat.le_succ_of_le within)
    funext v
    simp only [erased, here, before]

/-- A later mark hides what an earlier one hides. -/
theorem erased_mono {masks : Rec → K → Version V → Bool} {f : Nat → Rec} {k : K} {mark later : Nat}
    (within : mark ≤ later) (v : Version V) (hidden : erased masks f k mark v = true) :
    erased masks f k later v = true := by
  induction within with
  | refl => exact hidden
  | @step last _ ih =>
    show (masks (f (last + 1)) k v || erased masks f k last v) = true
    rw [ih, Bool.or_true]

/-- An erase at or below the mark hides what it names. -/
theorem erased_through {masks : Rec → K → Version V → Bool} {f : Nat → Rec} {k : K} {mark at_ : Nat} {v : Version V}
    (pos : 0 < at_) (within : at_ ≤ mark) (names : masks (f at_) k v = true) : erased masks f k mark v = true := by
  refine erased_mono within v ?_
  cases at_ with
  | zero => exact absurd pos (Nat.lt_irrefl 0)
  | succ last =>
    show (masks (f (last + 1)) k v || erased masks f k last v) = true
    rw [names, Bool.true_or]

/-- What a reader hides: what the erases of the databases before this one in its chain took (`old`), and what the erases of
its own log took through its mark. A database that was born empty has no database before it. -/
def hidden (old : Version V → Bool) (masks : Rec → K → Version V → Bool) (f : Nat → Rec) (k : K) (mark : Nat)
    (v : Version V) : Bool :=
  old v || erased masks f k mark v

theorem hidden_mono {old more : Version V → Bool} {masks : Rec → K → Version V → Bool} {f : Nat → Rec} {k : K}
    {mark later : Nat} (wider : ∀ v, old v = true → more v = true) (within : mark ≤ later) (v : Version V)
    (taken : hidden old masks f k mark v = true) : hidden more masks f k later v = true := by
  rcases Bool.or_eq_true_iff.mp taken with before | own
  · show (more v || erased masks f k later v) = true
    rw [wider v before, Bool.true_or]
  · show (more v || erased masks f k later v) = true
    rw [erased_mono within v own, Bool.or_true]

theorem admitted {cut : Nat} {versions : List (Version V)} {v : Version V} (member : v ∈ upto cut versions) :
    v ∈ versions ∧ v.at_ ≤ cut := by
  have both := List.mem_filter.mp member
  exact ⟨both.1, of_decide_eq_true both.2⟩

/-- Each version of a history was written by a record at its position. -/
theorem committed_member [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)} {f : Nat → Rec}
    {k : K} {v : Version V} : ∀ {n : Nat}, v ∈ committed undo rows f k n →
      ∃ p, 0 < p ∧ p ≤ n ∧ v ∈ recordLog p (rows (f p)) k ∧ v.at_ = p
  | 0, member => absurd member List.not_mem_nil
  | n + 1, member => by
    cases marker : undo (f (n + 1)) with
    | none =>
      rw [committed_record marker] at member
      rcases List.mem_append.mp member with own | older
      · exact ⟨n + 1, Nat.succ_pos n, Nat.le_refl _, own, record_at own⟩
      · obtain ⟨p, pos, within, inside, at_⟩ := committed_member older
        exact ⟨p, pos, Nat.le_succ_of_le within, inside, at_⟩
    | some cap =>
      rw [committed_restore marker] at member
      obtain ⟨p, pos, within, inside, at_⟩ := committed_member (admitted member).1
      exact ⟨p, pos, Nat.le_succ_of_le within, inside, at_⟩

theorem committed_below [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)} {f : Nat → Rec}
    {k : K} {n : Nat} {v : Version V} (member : v ∈ committed undo rows f k n) : v.at_ ≤ n := by
  obtain ⟨p, _, within, _, at_⟩ := committed_member member
  exact Nat.le_trans (Nat.le_of_eq at_) within

/-! ## Cuts -/

theorem upto_append (cut : Nat) (newer older : List (Version V)) :
    upto cut (newer ++ older) = upto cut newer ++ upto cut older := List.filter_append newer older

/-- A cut above every version admits all of them. -/
theorem upto_all {cut : Nat} {versions : List (Version V)} (below : ∀ v, v ∈ versions → v.at_ ≤ cut) :
    upto cut versions = versions :=
  List.filter_eq_self.mpr fun v member => decide_eq_true (below v member)

/-- Of two cuts the lower one decides. -/
theorem upto_upto (cut cap : Nat) (versions : List (Version V)) :
    upto cut (upto cap versions) = upto (min cut cap) versions := by
  unfold upto
  rw [List.filter_filter]
  refine List.filter_congr fun v _ => ?_
  show (decide (v.at_ ≤ cut) && decide (v.at_ ≤ cap)) = decide (v.at_ ≤ min cut cap)
  exact (Bool.decide_and (v.at_ ≤ cut) (v.at_ ≤ cap)).symm.trans (decide_eq_decide.mpr Nat.le_min.symm)

/-- A cut at or above the end of a history admits all of it. -/
theorem upto_committed [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)} {f : Nat → Rec} {k : K}
    {n cut : Nat} (past : n ≤ cut) : upto cut (committed undo rows f k n) = committed undo rows f k n :=
  upto_all fun _ member => Nat.le_trans (committed_below member) past

/-- The history at a cut is the later history read at that cut, unless a restore took that cut back. -/
theorem later_history_keeps_a_cut [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)}
    {f : Nat → Rec} {k : K} {cut : Nat} : ∀ (more : Nat),
    (∀ p cap, cut < p → p ≤ cut + more → undo (f p) = some cap → cut ≤ cap) →
      upto cut (committed undo rows f k (cut + more)) = committed undo rows f k cut
  | 0, _ => upto_committed (Nat.le_refl cut)
  | more + 1, stands => by
    have before := later_history_keeps_a_cut (rows := rows) (k := k) more
      fun p cap above within => stands p cap above (Nat.le_succ_of_le within)
    show upto cut (committed undo rows f k (cut + more + 1)) = _
    cases marker : undo (f (cut + more + 1)) with
    | none =>
      have late : upto cut (recordLog (cut + more + 1) (rows (f (cut + more + 1))) k) = [] :=
        List.filter_eq_nil_iff.mpr fun v member held => by
          have low := of_decide_eq_true held
          rw [record_at member] at low
          omega
      rw [committed_record marker, upto_append, late, List.nil_append, before]
    | some cap =>
      have reaches := stands (cut + more + 1) cap (by omega) (Nat.le_refl _) marker
      rw [committed_restore marker, upto_upto, Nat.min_eq_left reaches, before]

/-! ## The verdict -/

/-- An erase that hides more decides alone. -/
theorem judge_wider {hide more : Version V → Bool} (wider : ∀ v, hide v = true → more v = true) :
    ∀ found : Option (Version V), judge more (judge hide found) = judge more found
  | none => rfl
  | some v => by
    show judge more (if (v.erases || hide v) = true then none else some v) = judge more (some v)
    by_cases hidden : (v.erases || hide v) = true
    · have too : (v.erases || more v) = true := by
        rcases Bool.or_eq_true_iff.mp hidden with gone | taken
        · rw [gone, Bool.true_or]
        · rw [wider v taken, Bool.or_true]
      rw [ite_eq_left hidden]
      show none = if (v.erases || more v) = true then none else some v
      rw [ite_eq_left too]
    · rw [ite_eq_right hidden]

theorem same_when_wider {hide more : Version V → Bool} (wider : ∀ v, hide v = true → more v = true)
    {left right : Option (Version V)} (same : judge hide left = judge hide right) : judge more left = judge more right := by
  rw [← judge_wider wider left, ← judge_wider wider right, same]

theorem judge_hides {hide : Version V → Bool} {v : Version V} (hidden : hide v = true) : judge hide (some v) = none := by
  have taken : (v.erases || hide v) = true := by rw [hidden, Bool.or_true]
  exact ite_eq_left taken

theorem all_hidden {hide : Version V → Bool} {versions : List (Version V)} {t : Int}
    (hidden : ∀ v, v ∈ versions → hide v = true) : judge hide (show_ versions t) = none := by
  cases found : show_ versions t with
  | none => rfl
  | some v => exact judge_hides (hidden v (shown_member versions t v found))

/-- When the hidden versions are the older end of a list, to judge the newest version is to read the list without them. -/
theorem judge_is_removal {hide : Version V → Bool} (t : Int) : ∀ versions : List (Version V),
    versions.Pairwise (fun newer older => hide newer = true → hide older = true) →
      judge hide (show_ versions t) = judge hide (show_ (versions.filter fun v => !hide v) t)
  | [], _ => rfl
  | v :: rest, ordered => by
    obtain ⟨first, later⟩ := List.pairwise_cons.mp ordered
    by_cases hidden : hide v = true
    · have every : ∀ w, w ∈ v :: rest → hide w = true := by
        intro w member
        rcases List.mem_cons.mp member with same | inside
        · rw [same]
          exact hidden
        · exact first w inside hidden
      have empty : (v :: rest).filter (fun v => !hide v) = [] :=
        List.filter_eq_nil_iff.mpr fun w member => by simp [every w member]
      have nothing : judge hide (show_ ((v :: rest).filter fun v => !hide v) t) = none := by
        rw [empty]
        rfl
      exact (all_hidden every).trans nothing.symm
    · have stays : (fun v => !hide v) v = true := by simp [hidden]
      rw [List.filter_cons_of_pos (p := fun v => !hide v) stays]
      have deeper := judge_is_removal t rest later
      show judge hide (if v.defines t = true then some v else show_ rest t) =
        judge hide (if v.defines t = true then some v else show_ (rest.filter fun v => !hide v) t)
      by_cases covers : v.defines t = true
      · rw [ite_eq_left covers, ite_eq_left covers]
      · rw [ite_eq_right covers, ite_eq_right covers, deeper]

/-! ## What a server holds -/

/-- The rows `new` show what the rows `old` show, at every cut from `floor` to `n`. -/
def Keeps (hide : Version V → Bool) (floor n : Nat) (old new : List (Version V)) : Prop :=
  (∀ v, v ∈ new → v ∈ old) ∧ ∀ cut, floor ≤ cut → cut ≤ n → ∀ t, shown hide cut new t = shown hide cut old t

/-- What a server can hold of `k` after `n` records of `f`. Its merges have kept every cut from `floor` on, and the newest
erase that one of them applied is at or below `through`. A merge knows the erases through the mark that it read, which can
lie on either side of the last record that the store holds.

A store is born with the rows of `cap`, the cut of its birth. A database that is born empty has the cut 0 and no row. A fork
has what its parent's store held there (`Store.fork`), and `old` is what the parent's erases took. -/
inductive Store [DecidableEq K] (undo : Rec → Option Nat) (rows : Rec → List (Write K V))
    (masks : Rec → K → Version V → Bool) (old : Version V → Bool) (f : Nat → Rec) (k : K) :
    Nat → Nat → Nat → List (Version V) → Prop
  | birth {cap floor : Nat} {held : List (Version V)} (low : floor ≤ cap) (below : ∀ v, v ∈ held → v.at_ ≤ cap)
      (own : ∀ v, v ∈ held → v ∈ committed undo rows f k cap)
      (same : ∀ cut, floor ≤ cut → cut ≤ cap → ∀ t,
        shown old cut held t = shown old cut (committed undo rows f k cap) t) :
      Store undo rows masks old f k cap floor 0 held
  | record {n floor through : Nat} {held : List (Version V)} (before : Store undo rows masks old f k n floor through held)
      (plain : undo (f (n + 1)) = none) :
      Store undo rows masks old f k (n + 1) floor through (recordLog (n + 1) (rows (f (n + 1))) k ++ held)
  | restore {n floor through cap : Nat} {held : List (Version V)}
      (before : Store undo rows masks old f k n floor through held)
      (marker : undo (f (n + 1)) = some cap) (kept : floor ≤ cap) (below : cap ≤ n) :
      Store undo rows masks old f k (n + 1) floor through (upto cap held)
  | replaced {n floor through horizon mark : Nat} {held new : List (Version V)}
      (before : Store undo rows masks old f k n floor through held) (raised : floor ≤ horizon) (within : horizon ≤ n)
      (risen : through ≤ mark) (keeps : Keeps (hidden old masks f k mark) horizon n held new) :
      Store undo rows masks old f k n horizon mark new

/-- A store holds no version that the history does not have: a record adds its own rows, and a restore, a flush and a merge
add none. -/
theorem Store.own [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)}
    {masks : Rec → K → Version V → Bool} {old : Version V → Bool} {f : Nat → Rec} {k : K} {n floor through : Nat}
    {held : List (Version V)} (store : Store undo rows masks old f k n floor through held) :
    ∀ v, v ∈ held → v ∈ committed undo rows f k n := by
  induction store with
  | birth _ _ own _ => exact own
  | record _ plain ih =>
    intro v member
    rw [committed_record plain]
    rcases List.mem_append.mp member with new | older
    · exact List.mem_append.mpr (Or.inl new)
    · exact List.mem_append.mpr (Or.inr (ih v older))
  | restore _ marker _ _ ih =>
    intro v member
    obtain ⟨inside, low⟩ := admitted member
    rw [committed_restore marker]
    exact List.mem_filter.mpr ⟨ih v inside, decide_eq_true low⟩
  | replaced _ _ _ _ keeps ih => exact fun v member => ih v (keeps.1 v member)

/-- **A store shows what the history shows**, at each cut that it still keeps, to every reader whose mark has reached the
erases that the merges applied. -/
theorem Store.reads [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)}
    {masks : Rec → K → Version V → Bool} {old : Version V → Bool} {f : Nat → Rec} {k : K} {n floor through : Nat} {held : List (Version V)}
    (store : Store undo rows masks old f k n floor through held) :
    floor ≤ n ∧ (∀ v, v ∈ held → v.at_ ≤ n) ∧ ∀ cut, floor ≤ cut → cut ≤ n → ∀ mark, through ≤ mark → ∀ t,
      shown (hidden old masks f k mark) cut held t = shown (hidden old masks f k mark) cut (committed undo rows f k n) t := by
  induction store with
  | birth low below _ same =>
    exact ⟨low, below, fun cut above within mark _ t =>
      same_when_wider (fun v taken => Bool.or_eq_true_iff.mpr (Or.inl taken)) (same cut above within t)⟩
  | @record n floor through held _ plain ih =>
    obtain ⟨low, below, same⟩ := ih
    refine ⟨Nat.le_succ_of_le low, fun v member => ?_, fun cut above within mark reached t => ?_⟩
    · rcases List.mem_append.mp member with own | older
      · exact Nat.le_of_eq (record_at own)
      · exact Nat.le_succ_of_le (below v older)
    · have older : shown (hidden old masks f k mark) cut held t =
          shown (hidden old masks f k mark) cut (committed undo rows f k n) t := by
        by_cases inside : cut ≤ n
        · exact same cut above inside mark reached t
        · have past : n ≤ cut := Nat.le_of_lt (Nat.lt_of_not_le inside)
          have whole := same n low (Nat.le_refl n) mark reached t
          unfold shown at whole ⊢
          have all : ∀ v, v ∈ held → v.at_ ≤ cut := fun v member => Nat.le_trans (below v member) past
          rw [upto_all below, upto_committed (Nat.le_refl n)] at whole
          rw [upto_all all, upto_committed past]
          exact whole
      rw [committed_record plain]
      unfold shown
      rw [upto_append, upto_append, show_append, show_append]
      show judge _ ((show_ (upto cut (recordLog (n + 1) (rows (f (n + 1))) k)) t).or (show_ (upto cut held) t)) =
        judge _ ((show_ (upto cut (recordLog (n + 1) (rows (f (n + 1))) k)) t).or
          (show_ (upto cut (committed undo rows f k n)) t))
      cases show_ (upto cut (recordLog (n + 1) (rows (f (n + 1))) k)) t with
      | some v => rfl
      | none => exact older
  | @restore n floor through cap held _ marker kept low' ih =>
    obtain ⟨low, below, same⟩ := ih
    refine ⟨Nat.le_succ_of_le low, fun v member => Nat.le_succ_of_le (below v (admitted member).1),
      fun cut above _ mark reached t => ?_⟩
    have older := same (min cut cap) (Nat.le_min.mpr ⟨above, kept⟩) (Nat.le_trans (Nat.min_le_right cut cap) low')
      mark reached t
    rw [committed_restore marker]
    unfold shown at older ⊢
    rw [upto_upto, upto_upto]
    exact older
  | @replaced n floor through horizon applied held new _ raised within risen keeps ih =>
    obtain ⟨_, below, same⟩ := ih
    refine ⟨within, fun v member => below v (keeps.1 v member), fun cut above inside mark reached t => ?_⟩
    have merged : shown (hidden old masks f k mark) cut new t = shown (hidden old masks f k mark) cut held t :=
      same_when_wider (hidden_mono (fun _ taken => taken) reached) (keeps.2 cut above inside t)
    exact merged.trans (same cut (Nat.le_trans raised above) inside mark (Nat.le_trans risen reached) t)

/-- A store over one log is a store over every log with the same records. So a new writer goes on from the store of the
writer before it, once its log agrees through the records that the store holds and the erases that it applied. -/
theorem Store.on [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)}
    {masks : Rec → K → Version V → Bool} {old : Version V → Bool} {f g : Nat → Rec} {k : K} {n floor through last : Nat}
    {held : List (Version V)} (store : Store undo rows masks old f k n floor through held) (folded : n ≤ last)
    (applied : through ≤ last) (same : Agree f g last) : Store undo rows masks old g k n floor through held := by
  induction store with
  | birth low below own shows =>
    rw [committed_agrees fun p pos within => same p pos (Nat.le_trans within folded)] at own shows
    exact .birth low below own shows
  | @record n floor through held _ plain ih =>
    have here : f (n + 1) = g (n + 1) := same (n + 1) (Nat.succ_pos n) folded
    rw [here] at plain ⊢
    exact .record (ih (Nat.le_of_succ_le folded) applied) plain
  | @restore n floor through cap held _ marker kept below ih =>
    have here : f (n + 1) = g (n + 1) := same (n + 1) (Nat.succ_pos n) folded
    rw [here] at marker
    exact .restore (ih (Nat.le_of_succ_le folded) applied) marker kept below
  | @replaced n floor through horizon mark held new _ raised within risen keeps ih =>
    have reaches : Agree f g mark := fun p pos below => same p pos (Nat.le_trans below applied)
    have same_hidden : hidden old masks f k mark = hidden old masks g k mark :=
      congrArg (fun (own : Version V → Bool) v => old v || own v) (erased_agrees reaches)
    rw [same_hidden] at keeps
    exact .replaced (ih folded (Nat.le_trans risen applied)) raised within risen keeps

/-- A store stands when the databases before it in the chain erase more. -/
theorem Store.wider [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)}
    {masks : Rec → K → Version V → Bool} {old more : Version V → Bool} {f : Nat → Rec} {k : K} {n floor through : Nat}
    {held : List (Version V)} (store : Store undo rows masks old f k n floor through held)
    (wider : ∀ v, old v = true → more v = true) : Store undo rows masks more f k n floor through held := by
  induction store with
  | birth low below own same =>
    exact .birth low below own fun cut above within t => same_when_wider wider (same cut above within t)
  | record _ plain ih => exact .record ih plain
  | restore _ marker kept below ih => exact .restore ih marker kept below
  | replaced _ raised within risen keeps ih =>
    exact .replaced ih raised within risen ⟨keeps.1, fun cut above inside t =>
      same_when_wider (hidden_mono wider (Nat.le_refl _)) (keeps.2 cut above inside t)⟩

/-- **The store of a fork begins with its parent's rows.** The parent held `held` after `n` records of `g`. The fork takes the
cut `cap`, which the parent's merges still kept and no later restore of the parent took back. Its own log starts at zero, and
its line `f` has the parent's records through the cut (`StandingImage.continued`). Then the parent's rows through the cut are a store of the fork.
The fork's readers hide what the parent's erases took, through a mark that had reached those that its merges applied. -/
theorem Store.fork [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)}
    {masks : Rec → K → Version V → Bool} {old : Version V → Bool} {f g : Nat → Rec} {k : K}
    {n floor through cap mark : Nat} {held : List (Version V)} (store : Store undo rows masks old g k n floor through held)
    (kept : floor ≤ cap) (below : cap ≤ n) (reached : through ≤ mark)
    (stands : ∀ p limit, cap < p → p ≤ n → undo (g p) = some limit → cap ≤ limit) (same : Agree f g cap) :
    Store undo rows masks (hidden old masks g k mark) f k cap floor 0 (upto cap held) := by
  have there : upto cap (committed undo rows g k n) = committed undo rows g k cap := by
    obtain ⟨more, size⟩ := Nat.exists_eq_add_of_le below
    rw [size]
    exact later_history_keeps_a_cut more fun p limit late early => stands p limit late (by omega)
  have own : ∀ v, v ∈ upto cap held → v ∈ committed undo rows f k cap := fun v member => by
    obtain ⟨inside, low⟩ := admitted member
    rw [committed_agrees same, ← there]
    exact List.mem_filter.mpr ⟨store.own v inside, decide_eq_true low⟩
  refine .birth kept (fun v member => (admitted member).2) own fun cut above within t => ?_
  have parent := store.reads.2.2 cut above (Nat.le_trans within below) mark reached t
  have narrow : ∀ versions : List (Version V), upto cut (upto cap versions) = upto cut versions := fun versions => by
    rw [upto_upto, Nat.min_eq_left within]
  rw [committed_agrees same, ← there]
  unfold shown at parent ⊢
  rw [narrow, narrow]
  exact parent

/-! ## Merges -/

theorem keep_sublist (left : Nat → Bool) (cut : Nat) : ∀ (versions : List (Version V)) (n : Nat),
    (keep left cut n versions).Sublist versions
  | [], _ => .slnil
  | v :: rest, n => by
    have later := keep_sublist left cut rest (n + 1)
    by_cases taken : v.at_ ≤ cut ∧ left n = true
    · simp only [keep, ite_eq_left taken]
      exact .cons_cons v later
    · simp only [keep, ite_eq_right taken]
      exact .cons v later

/-- What a merge keeps does not depend on the cut of the reader. -/
theorem keep_cut (left : Nat → Bool) {cut last : Nat} (lower : cut ≤ last) : ∀ (versions : List (Version V)) (n : Nat),
    upto cut (keep left last n versions) = keep left cut n versions
  | [], _ => rfl
  | v :: rest, n => by
    have later := keep_cut left lower rest (n + 1)
    by_cases chosen : left n = true
    · by_cases early : v.at_ ≤ cut
      · have late : v.at_ ≤ last := Nat.le_trans early lower
        simp only [keep, ite_eq_left (And.intro late chosen), ite_eq_left (And.intro early chosen)]
        unfold upto at later ⊢
        rw [List.filter_cons_of_pos (p := fun v : Version V => decide (v.at_ ≤ cut)) (a := v)
          (decide_eq_true early), later]
      · have other : ¬ (v.at_ ≤ cut ∧ left n = true) := fun both => early both.1
        by_cases late : v.at_ ≤ last
        · simp only [keep, ite_eq_left (And.intro late chosen), ite_eq_right other]
          unfold upto at later ⊢
          rw [List.filter_cons_of_neg (p := fun v : Version V => decide (v.at_ ≤ cut)) (a := v)
            (fun held => early (of_decide_eq_true held)), later]
        · have neither : ¬ (v.at_ ≤ last ∧ left n = true) := fun both => late both.1
          simp only [keep, ite_eq_right neither, ite_eq_right other]
          exact later
    · have neither : ¬ (v.at_ ≤ last ∧ left n = true) := fun both => chosen both.2
      have other : ¬ (v.at_ ≤ cut ∧ left n = true) := fun both => chosen both.2
      simp only [keep, ite_eq_right neither, ite_eq_right other]
      exact later

/-- **A merge keeps what a store shows.** It drops the rows `gone`, which an erase hides, and keeps `left` of the rest. For
every cut that may still be read, `left` holds the newest version of each instant. -/
theorem a_merge_keeps {hide gone : Version V → Bool} {left : Nat → Bool} {held front back : List (Version V)}
    {floor n : Nat} (ordered : held.Pairwise fun newer older => hide newer = true → hide older = true)
    (meant : ∀ v, gone v = true → hide v = true) (met : held.filter (fun v => !gone v) = front ++ back)
    (stays : ∀ v, v ∈ front → hide v = false) (hidden : ∀ v, v ∈ back → hide v = true)
    (newest : ∀ cut, floor ≤ cut → cut ≤ n → ∀ from_ to_,
      KeepsShown ((front ++ back).map spanOf) cut front.length left from_ to_) :
    Keeps hide floor n held (keep left n 0 (held.filter fun v => !gone v)) := by
  have part := keep_sublist left n (held.filter fun v => !gone v) 0
  refine ⟨fun v member => (List.mem_filter.mp (part.subset member)).1, fun cut above within t => ?_⟩
  have fewer : ∀ {some_ : List (Version V)}, some_.Sublist held →
      judge hide (show_ some_ t) = judge hide (show_ (some_.filter fun v => !hide v) t) :=
    fun smaller => judge_is_removal t _ (ordered.sublist smaller)
  have law := only_what_was_meant_to_go (t := t) (from_ := t) (to_ := t + 1) meant met stays hidden
    (newest cut above within t (t + 1)) (Int.le_refl t) (by omega)
  have swapped : (held.filter fun v => !hide v).filter (fun v => decide (v.at_ ≤ cut)) =
      (upto cut held).filter fun v => !hide v := by
    unfold upto
    rw [List.filter_filter, List.filter_filter]
    exact List.filter_congr fun v _ => Bool.and_comm _ _
  unfold shown
  rw [keep_cut left within, fewer ((keep_sublist left cut _ 0).trans List.filter_sublist), law, swapped]
  have whole : (upto cut held).Sublist held := List.filter_sublist
  exact Eq.symm (fewer whole)

/-! ## A page -/

/-- What a client reads from a page. -/
def told [DecidableEq K] (page : Page K V) (hide : K → Version V → Bool) (k : K) (t : Int) : Option (Version V) :=
  if k ∈ page.keys then judge (hide k) (show_ (page.resolved k) t) else none

/-- **A page shows the committed rows of its cut, minus the erased ones.** The server had folded the records of `f` up to
`seen`, and `held` is what its store had of each key. It hides the erases through `mark`, which had reached every erase
that a merge of the store applied, and what the databases before this one in its chain erased (`old`). -/
theorem a_page_shows_the_committed_rows [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)}
    {masks : Rec → K → Version V → Bool} {old : K → Version V → Bool} {f : Nat → Rec}
    {seen mark : Nat} {floor through : K → Nat}
    {held : K → List (Version V)} (store : ∀ k, Store undo rows masks (old k) f k seen (floor k) (through k) (held k))
    {selected : K → Prop} {asked : Int → Prop}
    {page : Page K V} (served : Served held selected asked page) {k : K} {t : Int} (inside : selected k)
    (instant : asked t) (above : floor k ≤ page.cut) (within : page.cut ≤ seen) (reached : through k ≤ mark)
    (stands : ∀ p cap, page.cut < p → p ≤ seen → undo (f p) = some cap → page.cut ≤ cap) :
    told page (fun k => hidden (old k) masks f k mark) k t =
      judge (hidden (old k) masks f k mark) (show_ (committed undo rows f k page.cut) t) := by
  have holds := (store k).reads.2.2 page.cut above within mark reached t
  obtain ⟨more, size⟩ := Nat.exists_eq_add_of_le within
  have cut_ : upto page.cut (committed undo rows f k seen) = committed undo rows f k page.cut := by
    rw [size]
    exact later_history_keeps_a_cut more fun p cap late early => stands p cap late (by omega)
  unfold shown at holds
  rw [cut_] at holds
  unfold told
  by_cases reported : k ∈ page.keys
  · have resolved : show_ (page.resolved k) t = show_ (upto page.cut (held k)) t :=
      served.resolves k t reported instant
    rw [ite_eq_left reported, resolved]
    exact holds
  · have nothing : show_ (upto page.cut (held k)) t = none := by
      cases found : show_ (upto page.cut (held k)) t with
      | none => rfl
      | some v =>
        have some_ : (show_ (upto page.cut (held k)) t).isSome = true := by rw [found]; rfl
        exact absurd (served.misses_nothing k t inside instant some_) reported
    have empty : judge (hidden (old k) masks f k mark) (show_ (upto page.cut (held k)) t) = none := by
      rw [nothing]
      rfl
    rw [ite_eq_right reported]
    exact empty.symm.trans holds

/-- A read can take its mark before its store, and a merge of that store can apply a later erase. The page is then exact
once those later erases are taken from it too: it differs from its mark's answer only in rows that they took. -/
theorem a_page_under_an_earlier_mark [DecidableEq K] {masks : Rec → K → Version V → Bool} {old : K → Version V → Bool}
    {f : Nat → Rec} (page : Page K V) {mark later : Nat} (within : mark ≤ later) (k : K) (t : Int) :
    judge (hidden (old k) masks f k later) (told page (fun k => hidden (old k) masks f k mark) k t) =
      told page (fun k => hidden (old k) masks f k later) k t := by
  unfold told
  by_cases reported : k ∈ page.keys
  · rw [ite_eq_left reported, ite_eq_left reported]
    exact judge_wider (hidden_mono (fun _ taken => taken) within) _
  · rw [ite_eq_right reported, ite_eq_right reported]
    rfl

/-- **No page shows a version that an erase at or below its mark took.** -/
theorem an_erase_below_the_mark_is_hidden [DecidableEq K] {masks : Rec → K → Version V → Bool} {old : K → Version V → Bool}
    {f : Nat → Rec} {page : Page K V} {mark at_ : Nat} {k : K} {t : Int} {v : Version V} (pos : 0 < at_) (within : at_ ≤ mark)
    (names : masks (f at_) k v = true) : told page (fun k => hidden (old k) masks f k mark) k t ≠ some v := by
  intro found
  unfold told at found
  by_cases reported : k ∈ page.keys
  · rw [ite_eq_left reported] at found
    cases newest : show_ (page.resolved k) t with
    | none =>
      rw [newest] at found
      have impossible : (none : Option (Version V)) = some v := found
      cases impossible
    | some w =>
      rw [newest] at found
      have verdict : (if (w.erases || hidden (old k) masks f k mark w) = true then none else some w) = some v := found
      by_cases taken : (w.erases || hidden (old k) masks f k mark w) = true
      · rw [ite_eq_left taken] at verdict
        cases verdict
      · rw [ite_eq_right taken] at verdict
        have same : w = v := Option.some.inj verdict
        subst same
        have own : hidden (old k) masks f k mark w = true :=
          Bool.or_eq_true_iff.mpr (Or.inr (erased_through pos within names))
        exact taken (by rw [own, Bool.or_true])
  · rw [ite_eq_right reported] at found
    cases found

/-- Whatever a page shows was written by a committed record at or below its cut, and no erase that the server hides
took it. -/
theorem nothing_else_is_shown [DecidableEq K] {undo : Rec → Option Nat} {rows : Rec → List (Write K V)}
    {hide : Version V → Bool} {f : Nat → Rec} {cut : Nat} {k : K} {t : Int} {v : Version V}
    (found : judge hide (show_ (committed undo rows f k cut) t) = some v) :
    (∃ p, 0 < p ∧ p ≤ cut ∧ v ∈ recordLog p (rows (f p)) k ∧ v.at_ = p) ∧ v.erases = false ∧ hide v = false := by
  cases newest : show_ (committed undo rows f k cut) t with
  | none =>
    rw [newest] at found
    have impossible : (none : Option (Version V)) = some v := found
    cases impossible
  | some w =>
    rw [newest] at found
    have verdict : (if (w.erases || hide w) = true then none else some w) = some v := found
    by_cases taken : (w.erases || hide w) = true
    · rw [ite_eq_left taken] at verdict
      cases verdict
    · rw [ite_eq_right taken] at verdict
      have same : w = v := Option.some.inj verdict
      subst same
      have both := Bool.or_eq_false_iff.mp (Bool.eq_false_of_ne_true taken)
      exact ⟨committed_member (shown_member _ t _ newest), both.1, both.2⟩

end

/-! ## Along an execution -/

/-- **A read at an acknowledged cut.** At instant `n` the writer of `S` had the votes of a quorum up to `last`. A server that
folded the log of `S` served a page at a cut below that. At every later instant `m`, across crashes, writer replacements
and drops, the page is the committed rows of that cut in the history, minus the ones that the erases through the server's
mark took. -/
theorem a_read_of_acknowledged_records {W R D X K V : Type} {H : ChainHash D R} {d0 : D} [DecidableEq K]
    {policy : _root_.Logkeeper.QuorumMeet.Policy} {t : Execution W R X} {c : CallsAt Nat Nat W R D X}
    {Produces : LogCalls.Operation → Nat → Prop} {n m S last : Nat} (performed : Performed policy H d0 t c Produces)
    (back : Backed H d0 t c) (later : n ≤ m) (inside : m ≤ t.length) {g : Genesis Nat W} {votes : List (Vote Nat)}
    (ack : Acknowledged policy c n S g votes last) {undo : R → Option Nat} {rows : R → List (Write K V)}
    {masks : R → K → Version V → Bool} {old : K → Version V → Bool} {seen mark : Nat} {floor through : K → Nat} {held : K → List (Version V)}
    (store : ∀ k, Store undo rows masks (old k) ((t.state n).log S) k seen (floor k) (through k) (held k)) {selected : K → Prop}
    {asked : Int → Prop} {page : Page K V} (served : Served held selected asked page)
    (low : page.cut ≤ last) (kept : ∀ L, (t.state m).lost S = some L → page.cut ≤ L.through) {k : K} {at_ : Int}
    (key : selected k) (instant : asked at_) (above : floor k ≤ page.cut) (within : page.cut ≤ seen)
    (reached : through k ≤ mark)
    (stands : ∀ p cap, page.cut < p → p ≤ seen → undo ((t.state n).log S p) = some cap → page.cut ≤ cap) :
    told page (fun k => hidden (old k) masks ((t.state n).log S) k mark) k at_ =
      judge (hidden (old k) masks ((t.state n).log S) k mark)
        (show_ (committed undo rows (history (t.state m)) k page.cut) at_) := by
  have native := performed.native back
  obtain ⟨G, b⟩ := one_ideal_run native back.hash m inside
  have ground := back.grounds native b inside
  have same : Agree ((t.state n).log S) (history (t.state m)) page.cut := by
    intro p pos below
    obtain ⟨admitted, _, installed⟩ := ack.committed back ground later (Nat.le_trans below low)
    have durable := durable_in_run back.hash b later installed pos admitted
      fun L lost => Nat.le_trans below (kept L lost)
    have record : history (t.state m) p = (t.state n).log S p := durable.record
    exact record.symm
  rw [a_page_shows_the_committed_rows store served key instant above within reached stands,
    committed_agrees same]

/-! ## Controls -/

/-- An erased version does not let the older one through. To drop it before the read would. -/
theorem an_erased_version_does_not_reveal_an_older_one :
    let old : Version Nat := ⟨0, 10, false, 1, 7⟩
    let new : Version Nat := ⟨0, 10, false, 2, 8⟩
    let hide : Version Nat → Bool := fun v => decide (v.at_ = 2)
    (shown hide 2 [new, old] 5).map Version.value = none ∧
      (show_ ([new, old].filter fun v => !hide v) 5).map Version.value = some 7 := by decide

/-- A fork that forgets the parent's erases shows a version that they took. -/
theorem a_fork_without_the_parents_erases_shows_one :
    let row : Version Nat := ⟨0, 10, false, 1, 7⟩
    let old : Version Nat → Bool := fun v => decide (v.at_ = 1)
    (shown (fun _ => false) 1 [row] 5).map Version.value = some 7 ∧ (shown old 1 [row] 5).map Version.value = none := by
  decide

/-- A merge that forgets a cut which may still be read changes the read there. -/
theorem a_merge_past_the_horizon_loses_a_cut :
    let old : Version Nat := ⟨0, 10, false, 1, 7⟩
    let new : Version Nat := ⟨0, 10, false, 2, 8⟩
    (shown (fun _ => false) 1 [new] 5).map Version.value ≠ (shown (fun _ => false) 1 [new, old] 5).map Version.value := by
  decide

#print axioms Store.own
#print axioms Store.reads
#print axioms Store.on
#print axioms Store.wider
#print axioms Store.fork
#print axioms a_merge_keeps
#print axioms a_page_shows_the_committed_rows
#print axioms nothing_else_is_shown
#print axioms a_page_under_an_earlier_mark
#print axioms an_erase_below_the_mark_is_hidden
#print axioms a_read_of_acknowledged_records

end RTDB.System.CommittedRead
