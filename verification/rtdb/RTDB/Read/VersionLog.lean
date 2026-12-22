import RTDB.Read.KeyLog

set_option autoImplicit false

/-!
# RTDB.Read.VersionLog

A key's log by version, for a database that was forked or restored.

`KeyLog.keyLog 0` numbers the records of a journal from one. RTDB numbers them by version. The two agree only for a
database that was born empty and never restored:

* A fork starts above its parent's versions, and still reads the parent's records at or below its birth.
* A restore in place undoes the versions between its cap and its marker. Their records stay in the journal, and no
  later cut reads them.

`stampedLog` is the log of a key over records that carry their own versions, and `standing` drops the undone ones.
`served_page_is_the_fold` holds for any log, so a page of such a database is the fold of `stampedLog`.

* `offset_moves_every_position`: on a journal without a parent or a restore, a cut by version reads what the cut by
  position reads, with each position moved by the offset.
* `a_restore_keeps_earlier_cuts`: a cut at or below the cap reads what it read before the restore.
* `a_restored_head_reads_its_cap`: a read at the marker is a read at the cap.

Premise, by reading: the record of a restore marker writes no row (`quiet`).
-/

namespace RTDB.Read.VersionLog

open RTDB.Read.VisibleWindow RTDB.Read.KeyLog

variable {K V : Type}

/-! ## An offset -/

/-- A version whose position is moved by the offset of its log. -/
def moved (offset : Nat) (v : Version V) : Version V := ⟨v.lo, v.hi, v.erases, v.at_ + offset, v.value⟩

theorem moved_record [DecidableEq K] (offset p : Nat) (record : List (Write K V)) (k : K) :
    recordLog (p + offset) record k = (recordLog p record k).map (moved offset) := by
  unfold recordLog
  rw [List.map_reverse, List.map_map]
  rfl

theorem moved_log [DecidableEq K] (offset : Nat) (k : K) : ∀ (journal : List (List (Write K V))) (n : Nat),
    keyLog (n + offset) journal k = (keyLog n journal k).map (moved offset)
  | [], _ => rfl
  | record :: rest, n => by
    have next : n + offset + 1 = n + 1 + offset := by omega
    rw [keyLog_cons (n + offset), keyLog_cons n, next, List.map_append, moved_log offset k rest (n + 1), moved_record]

theorem show_moved (offset : Nat) (t : Int) : ∀ log : List (Version V),
    show_ (log.map (moved offset)) t = (show_ log t).map (moved offset)
  | [] => rfl
  | v :: rest => by
    have same : (moved offset v).defines t = v.defines t := rfl
    show (if (moved offset v).defines t then some (moved offset v) else show_ (rest.map (moved offset)) t) =
      (if v.defines t then some v else show_ rest t).map (moved offset)
    rw [same, show_moved offset t rest]
    cases v.defines t <;> rfl

theorem cut_moved (offset cut : Nat) (log : List (Version V)) :
    (log.map (moved offset)).filter (fun v => decide (v.at_ ≤ cut + offset)) =
      (log.filter fun v => decide (v.at_ ≤ cut)).map (moved offset) := by
  rw [List.filter_map]
  refine congrArg (List.map (moved offset)) (List.filter_congr fun v _ => ?_)
  show decide (v.at_ + offset ≤ cut + offset) = decide (v.at_ ≤ cut)
  exact decide_eq_decide.mpr Nat.add_le_add_iff_right

/-- A cut by version reads what the cut by position reads. -/
theorem offset_moves_every_position [DecidableEq K] (offset cut : Nat) (journal : List (List (Write K V))) (k : K)
    (t : Int) :
    show_ ((keyLog offset journal k).filter fun v => decide (v.at_ ≤ cut + offset)) t =
      (show_ ((keyLog 0 journal k).filter fun v => decide (v.at_ ≤ cut)) t).map (moved offset) := by
  have start := moved_log offset k journal 0
  rw [Nat.zero_add] at start
  rw [start, cut_moved, show_moved]

/-! ## Records that carry their versions -/

/-- The history of `k` over records in rising order of version, newest first. -/
def stampedLog [DecidableEq K] : List (Nat × List (Write K V)) → K → List (Version V)
  | [], _ => []
  | record :: rest, k => stampedLog rest k ++ recordLog record.1 record.2 k

/-- A journal whose first record has version `n + 1`. -/
def number {R : Type} : Nat → List R → List (Nat × R)
  | _, [] => []
  | n, record :: rest => (n + 1, record) :: number (n + 1) rest

theorem numbered_log [DecidableEq K] (k : K) : ∀ (journal : List (List (Write K V))) (n : Nat),
    stampedLog (number n journal) k = keyLog n journal k
  | [], _ => rfl
  | record :: rest, n => by
    show stampedLog (number (n + 1) rest) k ++ recordLog (n + 1) record k =
      keyLog (n + 1) rest k ++ recordLog (n + 1) record k
    rw [numbered_log k rest (n + 1)]

/-- A fork reads its own writes first, then those it inherited. -/
theorem a_fork_reads_its_parent_below [DecidableEq K] (k : K) (own : List (Nat × List (Write K V))) :
    ∀ inherited : List (Nat × List (Write K V)),
      stampedLog (inherited ++ own) k = stampedLog own k ++ stampedLog inherited k
  | [] => (List.append_nil _).symm
  | record :: rest => by
    show stampedLog (rest ++ own) k ++ recordLog record.1 record.2 k =
      stampedLog own k ++ (stampedLog rest k ++ recordLog record.1 record.2 k)
    rw [a_fork_reads_its_parent_below k own rest, List.append_assoc]

theorem record_at [DecidableEq K] {p : Nat} {record : List (Write K V)} {k : K} {v : Version V}
    (member : v ∈ recordLog p record k) : v.at_ = p := by
  obtain ⟨write, _, same⟩ := List.mem_map.mp (List.mem_reverse.mp member)
  rw [← same]
  rfl

theorem stamped_at [DecidableEq K] {k : K} {v : Version V} : ∀ records : List (Nat × List (Write K V)),
    v ∈ stampedLog records k → ∃ record, record ∈ records ∧ v.at_ = record.1
  | [], member => absurd member List.not_mem_nil
  | record :: rest, member => by
    rcases List.mem_append.mp member with later | own
    · obtain ⟨found, inside, same⟩ := stamped_at rest later
      exact ⟨found, List.mem_cons_of_mem _ inside, same⟩
    · exact ⟨record, List.mem_cons_self, record_at own⟩

/-- A cut of the log is the log of the records at or below it. -/
theorem cut_log [DecidableEq K] (cut : Nat) (k : K) : ∀ records : List (Nat × List (Write K V)),
    (stampedLog records k).filter (fun v => decide (v.at_ ≤ cut)) =
      stampedLog (records.filter fun record => decide (record.1 ≤ cut)) k
  | [] => rfl
  | record :: rest => by
    show (stampedLog rest k ++ recordLog record.1 record.2 k).filter (fun v => decide (v.at_ ≤ cut)) = _
    rw [List.filter_append, cut_log cut k rest]
    by_cases below : record.1 ≤ cut
    · have whole : (recordLog record.1 record.2 k).filter (fun v => decide (v.at_ ≤ cut)) =
          recordLog record.1 record.2 k :=
        List.filter_eq_self.mpr fun v member => decide_eq_true (by rw [record_at member]; exact below)
      rw [whole, List.filter_cons_of_pos (p := fun r : Nat × List (Write K V) => decide (r.1 ≤ cut))
        (decide_eq_true below)]
      rfl
    · have none_ : (recordLog record.1 record.2 k).filter (fun v => decide (v.at_ ≤ cut)) = [] :=
        List.filter_eq_nil_iff.mpr fun v member held => below (by
          have low := of_decide_eq_true held
          rw [record_at member] at low
          exact low)
      rw [none_, List.append_nil, List.filter_cons_of_neg (p := fun r : Nat × List (Write K V) => decide (r.1 ≤ cut))
        (fun held => below (of_decide_eq_true held))]

/-! ## Restores -/

/-- Whether a restore undid version `p`: it lies between the restore's cap and its marker. -/
def undone (spans : List (Nat × Nat)) (p : Nat) : Bool :=
  spans.any fun span => decide (span.1 < p) && decide (p < span.2)

def standing (spans : List (Nat × Nat)) (records : List (Nat × List (Write K V))) : List (Nat × List (Write K V)) :=
  records.filter fun record => !undone spans record.1

theorem no_undone_version [DecidableEq K] {spans : List (Nat × Nat)} {records : List (Nat × List (Write K V))} {k : K}
    {v : Version V} (member : v ∈ stampedLog (standing spans records) k) : undone spans v.at_ = false := by
  obtain ⟨record, inside, same⟩ := stamped_at _ member
  have kept := (List.mem_filter.mp inside).2
  rw [same]
  cases held : undone spans record.1 with
  | false => rfl
  | true => simp [held] at kept

/-- Records that write nothing change no log. -/
theorem quiet_records [DecidableEq K] (k : K) {p q : Nat × List (Write K V) → Bool} :
    ∀ records : List (Nat × List (Write K V)), (∀ record, record ∈ records → p record ≠ q record → record.2 = []) →
      stampedLog (records.filter p) k = stampedLog (records.filter q) k
  | [], _ => rfl
  | record :: rest, agree => by
    have later := quiet_records k (p := p) (q := q) rest fun other member =>
      agree other (List.mem_cons_of_mem _ member)
    have own := agree record List.mem_cons_self
    have empty : record.2 = [] → recordLog record.1 record.2 k = [] := fun none_ => by rw [none_]; rfl
    cases left : p record with
    | false =>
      rw [List.filter_cons_of_neg (by rw [left]; decide)]
      cases right : q record with
      | false => rw [List.filter_cons_of_neg (by rw [right]; decide), later]
      | true =>
        rw [List.filter_cons_of_pos right]
        show _ = stampedLog (rest.filter q) k ++ recordLog record.1 record.2 k
        rw [empty (own (by rw [left, right]; decide)), List.append_nil, later]
    | true =>
      rw [List.filter_cons_of_pos left]
      show stampedLog (rest.filter p) k ++ recordLog record.1 record.2 k = _
      cases right : q record with
      | false =>
        rw [List.filter_cons_of_neg (by rw [right]; decide), empty (own (by rw [left, right]; decide)),
          List.append_nil, later]
      | true =>
        rw [List.filter_cons_of_pos right]
        show _ = stampedLog (rest.filter q) k ++ recordLog record.1 record.2 k
        rw [later]

theorem undone_cons (cap marker p : Nat) (spans : List (Nat × Nat)) :
    undone ((cap, marker) :: spans) p = (decide (cap < p) && decide (p < marker) || undone spans p) := rfl

/-- A restore changes no answer at a cut at or below its cap. -/
theorem a_restore_keeps_earlier_cuts [DecidableEq K] {cap marker cut : Nat} (below : cut ≤ cap)
    (spans : List (Nat × Nat)) (records : List (Nat × List (Write K V))) (k : K) :
    (stampedLog (standing ((cap, marker) :: spans) records) k).filter (fun v => decide (v.at_ ≤ cut)) =
      (stampedLog (standing spans records) k).filter (fun v => decide (v.at_ ≤ cut)) := by
  rw [cut_log, cut_log]
  unfold standing
  rw [List.filter_filter, List.filter_filter]
  refine congrArg (fun kept => stampedLog kept k) (List.filter_congr fun record _ => ?_)
  show (decide (record.1 ≤ cut) && !undone ((cap, marker) :: spans) record.1) =
    (decide (record.1 ≤ cut) && !undone spans record.1)
  by_cases early : record.1 ≤ cut
  · have before : ¬ cap < record.1 := by omega
    rw [undone_cons, decide_eq_false before, Bool.false_and, Bool.false_or]
  · rw [decide_eq_false early, Bool.false_and, Bool.false_and]

/-- A read at a restore's marker is a read at its cap. -/
theorem a_restored_head_reads_its_cap [DecidableEq K] {cap marker : Nat} (ordered : cap ≤ marker)
    (spans : List (Nat × Nat)) (records : List (Nat × List (Write K V))) (k : K)
    (quiet : ∀ record, record ∈ records → record.1 = marker → record.2 = []) :
    (stampedLog (standing ((cap, marker) :: spans) records) k).filter (fun v => decide (v.at_ ≤ marker)) =
      (stampedLog (standing spans records) k).filter (fun v => decide (v.at_ ≤ cap)) := by
  rw [cut_log, cut_log]
  unfold standing
  rw [List.filter_filter, List.filter_filter]
  refine quiet_records k records fun record member differ => ?_
  by_cases mark : record.1 = marker
  · exact quiet record member mark
  · refine absurd ?_ differ
    show (decide (record.1 ≤ marker) && !undone ((cap, marker) :: spans) record.1) =
      (decide (record.1 ≤ cap) && !undone spans record.1)
    by_cases low : record.1 ≤ cap
    · have before : ¬ cap < record.1 := by omega
      have within : record.1 ≤ marker := by omega
      rw [undone_cons, decide_eq_false before, decide_eq_true low, decide_eq_true within, Bool.false_and,
        Bool.false_or]
    · rw [decide_eq_false low, Bool.false_and]
      by_cases within : record.1 ≤ marker
      · have after : cap < record.1 := by omega
        have inside : record.1 < marker := by omega
        rw [undone_cons, decide_eq_true after, decide_eq_true inside, Bool.true_and, Bool.true_or, Bool.not_true,
          Bool.and_false]
      · rw [decide_eq_false within, Bool.false_and]

/-- What a store holds for a key, when it is the standing writes of the key, is the key's log. -/
theorem sorted_versions_are_the_standing_log [DecidableEq K] {newer : Version V → Version V → Prop}
    (strict : ∀ a b, newer a b → ¬ newer b a) {spans : List (Nat × Nat)} {records : List (Nat × List (Write K V))}
    {k : K} {held : List (Version V)} (sorted : held.Pairwise newer)
    (ordered : (stampedLog (standing spans records) k).Pairwise newer)
    (same : ∀ v, v ∈ held ↔ v ∈ stampedLog (standing spans records) k) :
    held = stampedLog (standing spans records) k :=
  sorted_same strict held _ sorted ordered same

/-- Control: after a restore to version 1 whose marker is version 3, the journal's own log still shows the undone write
of version 2. -/
theorem the_whole_journal_shows_an_undone_write :
    ((stampedLog [(1, [(⟨0, 0, 9, false, 5⟩ : Write Nat Nat)]), (2, [⟨0, 0, 9, false, 6⟩]), (3, [])] 0).map
        Version.at_ = [2, 1]) ∧
      (stampedLog (standing [(1, 3)] [(1, [(⟨0, 0, 9, false, 5⟩ : Write Nat Nat)]), (2, [⟨0, 0, 9, false, 6⟩]), (3, [])])
        0).map Version.at_ = [1] := by decide

#print axioms offset_moves_every_position
#print axioms a_restore_keeps_earlier_cuts
#print axioms a_restored_head_reads_its_cap
#print axioms sorted_versions_are_the_standing_log

end RTDB.Read.VersionLog
