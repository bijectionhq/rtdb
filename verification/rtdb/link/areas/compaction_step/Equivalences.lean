import RTDB.Link.Generated
import RTDB.Read.CatalogHistory
import RTDB.Read.MaintenanceStep
import RTDB.Repr.Account
import RTDB.Repr.Exec.MergeStream
import RTDB.Repr.Merge

namespace RTDB.Link.compaction_step

theorem link_receipts_covered (required witnessed : Option Int) :
    receipts_covered required witnessed ↔ RTDB.Read.MaintenanceStep.receiptsCovered required witnessed := by
  cases required <;> cases witnessed <;> simp [receipts_covered, RTDB.Read.MaintenanceStep.receiptsCovered]

theorem link_drop_covered (claim dead : Option Nat) :
    drop_covered claim dead ↔ RTDB.Read.MaintenanceStep.dropCovered claim dead := by
  cases claim <;> cases dead <;> simp [drop_covered, RTDB.Read.MaintenanceStep.dropCovered]

#print axioms link_receipts_covered
#print axioms link_drop_covered

theorem link_earlier (oldTime : Int) (oldOrdinal : Nat) (newTime : Int) (newOrdinal : Nat) :
    earlier oldTime oldOrdinal newTime newOrdinal ↔
      (RTDB.Repr.Prec.mk oldTime oldOrdinal).before ⟨newTime, newOrdinal⟩ := by
  rfl

theorem link_below_erase_position (position bound : Nat) :
    below_erase_position position bound ↔ RTDB.Repr.Exec.MergeStream.belowErasePosition position bound := by
  rfl

theorem link_output_number (slot count : Nat) :
    output_number slot count = RTDB.Repr.Account.outputNumber slot count := by
  simp [output_number, RTDB.Repr.Account.outputNumber]

theorem link_last_prunable_spec (first : Option Int) :
    last_prunable_spec first = RTDB.Repr.Merge.lastPrunable first := by
  cases first <;> rfl

theorem link_cell_closed_by_horizon (lower upper systemTo horizon : Int) :
    cell_closed_by_horizon lower upper systemTo horizon ↔
      RTDB.Repr.Merge.closedByHorizon horizon ⟨⟨lower, upper⟩, systemTo⟩ := by
  rfl

theorem link_marker_may_elide (position bound : Nat) :
    marker_may_elide position bound ↔ RTDB.Repr.Merge.markerWithinFloor position bound := by
  rfl

theorem link_visible_cell (lower upper start finish : Int) : visible_cell lower upper start finish ↔
    RTDB.Repr.Merge.canReadCell (some start) ⟨⟨lower, upper⟩, finish⟩ := by
  rfl

theorem link_precedes (leftIid : Nat) (leftSystem : Int) (leftOrdinal : Nat) (leftValid : Int)
    (rightIid : Nat) (rightSystem : Int) (rightOrdinal : Nat) (rightValid : Int) :
    precedes leftIid leftSystem leftOrdinal leftValid rightIid rightSystem rightOrdinal rightValid ↔
      RTDB.Repr.keyFieldsBefore leftIid ⟨leftSystem, leftOrdinal⟩ leftValid
        rightIid ⟨rightSystem, rightOrdinal⟩ rightValid := by
  simp only [precedes, RTDB.Repr.keyFieldsBefore, RTDB.Repr.Prec.before, RTDB.Repr.Prec.mk.injEq,
    eq_comm (a := rightSystem), and_or_left, and_assoc, or_assoc] <;> rfl

/-- `account::balanced`, the count `Accounted::settle` checks, is `Account.balanced`. -/
theorem link_balanced (read split kept capped overwritten expired masked marked superseded dropped : Int) :
    balanced read split kept capped overwritten expired masked marked superseded dropped ↔
      RTDB.Repr.Account.balanced read split kept capped overwritten expired masked marked superseded dropped := by
  rfl

/-- `merge_order::in_merge_order`, which Verus concludes of the outputs of a merge, is `Account.inMergeOrder`. -/
theorem link_in_merge_order (written : List Nat) (kept : List Bool) (place : Nat) :
    in_merge_order written kept (place : Int) ↔ RTDB.Repr.Account.inMergeOrder written kept place := by
  induction kept generalizing written place with
  | nil =>
    rw [in_merge_order]
    simp [RTDB.Repr.Account.inMergeOrder]
  | cons first rest ih =>
    have head : seqIndex (first :: rest) 0 = first := by simp [seqIndex]
    have next : (place : Int) + 1 = ((place + 1 : Nat) : Int) := by omega
    rw [in_merge_order, ite_eq_right (by simp), head, next]
    cases written with
    | nil =>
      split
      · rename_i found
        exact absurd found.1 (by simp)
      · show in_merge_order [] rest ((place + 1 : Nat) : Int) ↔ _
        rw [ih]
        simp [RTDB.Repr.Account.inMergeOrder]
    | cons w others =>
      have top : seqIndex (w :: others) 0 = w := by simp [seqIndex]
      rw [top]
      split
      · rename_i found
        have same : w = place := by
          have equal := found.2
          omega
        show (first = true ∧ in_merge_order others rest ((place + 1 : Nat) : Int)) ↔ _
        rw [ih]
        simp [RTDB.Repr.Account.inMergeOrder, same]
      · rename_i missed
        have other : w ≠ place := by
          intro same
          apply missed
          constructor
          · simp only [List.length_cons]
            omega
          · omega
        show in_merge_order (w :: others) rest ((place + 1 : Nat) : Int) ↔ _
        rw [ih]
        simp [RTDB.Repr.Account.inMergeOrder, other]

/-- `merge_order::kept_count`, which Verus proves of the count in the record, is `Account.keptCount`. -/
theorem link_kept_count (kept : List Bool) : kept_count kept = (RTDB.Repr.Account.keptCount kept : Int) := by
  induction kept with
  | nil =>
    rw [kept_count]
    simp [RTDB.Repr.Account.keptCount]
  | cons first rest ih =>
    have head : seqIndex (first :: rest) 0 = first := by simp [seqIndex]
    rw [kept_count, ite_eq_right (by simp), head]
    show (if first = true then 1 + kept_count rest else kept_count rest) = _
    rw [ih]
    cases first <;> simp [RTDB.Repr.Account.keptCount] <;> omega

/-- **A rewrite loses nothing.** `nothing_lost` for what the Rust source says of a rewrite. The premises `order` and
`count` are conclusions of Verus `every_row_is_written_or_left_for_a_true_reason`, where `fates` are the fates that the
merge gave its rows in merge order. The check of a publication compares the rows the files record with the same count.
`grants` is what `Accounted::settle` checked before the record was made. -/
theorem a_rewrite_loses_nothing {fates : List RTDB.Repr.Account.Fate} {written : List Nat}
    {granted : RTDB.Repr.Account.Reason → Prop}
    (order : in_merge_order written (fates.map RTDB.Repr.Account.Fate.isKept) 0)
    (count : (written.length : Int) = kept_count (fates.map RTDB.Repr.Account.Fate.isKept))
    (grants : ∀ why, RTDB.Repr.Account.Fate.left why ∈ fates → granted why) :
    written = RTDB.Repr.Account.keptOf (RTDB.Repr.Account.placed 0 fates) ∧
      ∀ (place : Nat) (fate : RTDB.Repr.Account.Fate), fates[place]? = some fate →
        place ∈ written ∨ ∃ why, fate = .left why ∧ granted why := by
  refine RTDB.Repr.Account.every_place_is_written_or_left ((link_in_merge_order _ _ 0).mp order) ?_ grants
  rw [link_kept_count] at count
  omega

#print axioms link_in_merge_order
#print axioms link_kept_count
#print axioms a_rewrite_loses_nothing

/-- `publication_step::bounds_hold`, which `bounds` decides, is `MaintenanceStep.admits`. -/
theorem link_bounds_hold (horizon : Option Int) (kept : Int) (rewrites : Bool) (base : Nat) (restore : Option Nat) :
    bounds_hold horizon kept rewrites base restore ↔
      RTDB.Read.MaintenanceStep.admits horizon kept rewrites base restore = true := by
  cases horizon <;> cases rewrites <;> cases restore <;> simp [bounds_hold, RTDB.Read.MaintenanceStep.admits]

/-! ## The merge law

`RTDB.Read.CatalogHistory.Catalogued.merge` takes `law`, that the outputs of a merge stand for its inputs, and `pages`,
that a date passes every row under it. Both follow here from what the Verus laws of this area say of one entity.

* `tells` is the premise `cells_tell_ahead` of those laws: the walk gives each version the parts of its valid time, each
  with the time of the newer version that replaced it.
* `fates` is the conclusion of `a_merged_row_goes_only_where_no_read_finds_it` for a row that is not kept.
* `written` is the conclusion of `every_row_is_written_or_left_for_a_true_reason` for a row that is kept. -/

section MergeLaw
open RTDB.Read.FileReach RTDB.Read.CatalogHistory
open RTDB.Read.DatedFile (closing closing_le closing_le_top)
open RTDB.Read.PageBuilder (page)

/-- An event as the Verus laws read a version: its valid time, whether it erases, and its commit position. -/
def versionOf (erases : Event → Bool) (e : Event) : Int × Int × Bool × Nat := (e.lo, e.hi, erases e, e.order.position)

/-- What the merge does with the versions of entity `iid`. `run` are those among its inputs, newest first. -/
structure KeyMerge (erases : Event → Bool) (last : Option Int) (inputs outputs : List Event) (iid : Nat)
    (run : List Event) (cells : Int → List (Int × Int × Int)) (kept : Int → Prop) : Prop where
  members : ∀ x, x ∈ run ↔ x ∈ inputs ∧ x.iid = iid
  newestFirst : run.Pairwise fun newer older => older.order < newer.order
  tells : cells_tell_ahead (run.map (versionOf erases)) (run.map fun e => e.start) cells
  fates : ∀ i : Int, 0 ≤ i → i < (run.length : Int) → ¬ kept i →
    behind (run.map (versionOf erases)) i ∨
      ((¬ (seqIndex (run.map (versionOf erases)) i).2.2.1 = true) ∧ all_closed (cells i) last)
  written : ∀ (n : Nat) (inside : n < run.length), kept (n : Int) → run[n] ∈ outputs

theorem index_at {T : Type} [Nonempty T] (xs : List T) (n : Nat) (inside : n < xs.length) :
    seqIndex xs (n : Int) = xs[n] := by
  simp [seqIndex, inside]

theorem version_at (erases : Event → Bool) (run : List Event) {n : Nat} (inside : n < run.length) :
    seqIndex (run.map (versionOf erases)) (n : Int) = versionOf erases run[n] := by
  rw [index_at _ n (by simpa using inside), List.getElem_map]

theorem time_at (run : List Event) {n : Nat} (inside : n < run.length) :
    seqIndex (run.map fun e => e.start) (n : Int) = run[n].start := by
  rw [index_at _ n (by simpa using inside), List.getElem_map]

theorem end_is_the_first (cell : Int × Int × Int) : end_of cell = min cell.2.1 cell.2.2 := by
  unfold end_of
  split <;> omega

theorem newer_of_the_entity {erases : Event → Bool} {last : Option Int} {inputs outputs : List Event} {iid : Nat}
    {run : List Event} {cells : Int → List (Int × Int × Int)} {kept : Int → Prop}
    (merge : KeyMerge erases last inputs outputs iid run cells kept) {m n : Nat} (inside : n < run.length)
    (before : m < n) :
    run[m]'(Nat.lt_trans before inside) ∈ inputs ∧ (run[m]'(Nat.lt_trans before inside)).iid = run[n].iid ∧
      run[n].order < (run[m]'(Nat.lt_trans before inside)).order := by
  have first := (merge.members _).mp (List.getElem_mem (Nat.lt_trans before inside))
  have second := (merge.members _).mp (List.getElem_mem inside)
  exact ⟨first.1, first.2.trans second.2.symm,
    List.pairwise_iff_getElem.mp merge.newestFirst m n (Nat.lt_trans before inside) inside before⟩

theorem behind_is_erased {erases : Event → Bool} {last : Option Int} {inputs outputs : List Event} {iid : Nat}
    {run : List Event} {cells : Int → List (Int × Int × Int)} {kept : Int → Prop}
    (merge : KeyMerge erases last inputs outputs iid run cells kept) {n : Nat} (inside : n < run.length)
    (gone : behind (run.map (versionOf erases)) (n : Int)) : Erased erases inputs run[n] := by
  obtain ⟨newer, ⟨first, before⟩, marks⟩ := gone
  obtain ⟨m, rfl⟩ := Int.eq_ofNat_of_zero_le first
  have earlier : m < n := by omega
  obtain ⟨member, same, above⟩ := newer_of_the_entity merge inside earlier
  have found : (seqIndex (run.map (versionOf erases)) (m : Int)).2.2.1 = true := marks
  rw [version_at erases run (Nat.lt_trans earlier inside)] at found
  exact ⟨_, member, found, same, above⟩

/-- The cell that covers an instant of a version that no erase hides, and what closed it. -/
theorem cell_of_an_instant {erases : Event → Bool} {last : Option Int} {inputs outputs : List Event} {iid : Nat}
    {run : List Event} {cells : Int → List (Int × Int × Int)} {kept : Int → Prop}
    (merge : KeyMerge erases last inputs outputs iid run cells kept) {n : Nat} (inside : n < run.length)
    (shown : ¬ behind (run.map (versionOf erases)) (n : Int)) (live : erases run[n] = false) {v : Int}
    (low : run[n].lo ≤ v) (high : v < run[n].hi) :
    ∃ c : Int, 0 ≤ c ∧ c < ((cells (n : Int)).length : Int) ∧ (seqIndex (cells (n : Int)) c).1 ≤ v ∧
      v < (seqIndex (cells (n : Int)) c).2.1 ∧
      ((seqIndex (cells (n : Int)) c).2.2 < 9223372036854775807 →
        ∃ o ∈ inputs, o.iid = run[n].iid ∧ o.lo ≤ v ∧ v < o.hi ∧ run[n].order < o.order ∧
          o.start = (seqIndex (cells (n : Int)) c).2.2) := by
  have plain : ¬ (seqIndex (run.map (versionOf erases)) (n : Int)).2.2.1 = true := by
    rw [version_at erases run inside]
    intro marks
    have both : erases run[n] = true := marks
    rw [live] at both
    cases both
  have covers : defined_by (seqIndex (run.map (versionOf erases)) (n : Int)) v := by
    rw [version_at erases run inside]
    exact Or.inr ⟨low, high⟩
  have bound : (n : Int) < ((run.map (versionOf erases)).length : Int) := by
    rw [List.length_map]
    omega
  obtain ⟨c, ⟨⟨⟨least, most⟩, start⟩, stop⟩, replaced⟩ :=
    merge.tells (n : Int) v ⟨⟨⟨⟨Int.natCast_nonneg n, bound⟩, plain⟩, shown⟩, covers⟩
  refine ⟨c, least, most, start, stop, fun ends => ?_⟩
  obtain ⟨newer, ⟨⟨first, before⟩, defines⟩, closes⟩ := replaced ends
  obtain ⟨m, rfl⟩ := Int.eq_ofNat_of_zero_le first
  have earlier : m < n := by omega
  have present : m < run.length := Nat.lt_trans earlier inside
  obtain ⟨member, same, above⟩ := newer_of_the_entity merge inside earlier
  rw [version_at erases run present] at defines
  rw [time_at run present] at closes
  rcases defines with marks | ⟨from_, to_⟩
  · refine (shown ⟨(m : Int), ⟨first, before⟩, ?_⟩).elim
    rw [version_at erases run present]
    exact marks
  · exact ⟨run[m], member, same, from_, to_, above, closes⟩

/-- A version that the merge leaves out is erased, or was replaced at each instant before the first readable time. -/
theorem a_lost_version_is_accounted_for {erases : Event → Bool} {last : Option Int} {inputs outputs : List Event}
    {iid : Nat} {run : List Event} {cells : Int → List (Int × Int × Int)} {kept : Int → Prop}
    (merge : KeyMerge erases last inputs outputs iid run cells kept) {limit : Int}
    (readable : ∀ l, last = some l → l < limit) {n : Nat} (inside : n < run.length) (absent : ¬ kept (n : Int)) :
    Erased erases inputs run[n] ∨ (erases run[n] = false ∧ Replaced inputs limit run[n]) := by
  by_cases gone : behind (run.map (versionOf erases)) (n : Int)
  · exact Or.inl (behind_is_erased merge inside gone)
  · rcases merge.fates (n : Int) (Int.natCast_nonneg n) (by omega) absent with hidden | ⟨plain, shut⟩
    · exact (gone hidden).elim
    · rw [version_at erases run inside] at plain
      have live : erases run[n] = false := by
        cases marks : erases run[n] with
        | false => rfl
        | true => exact (plain marks).elim
      refine Or.inr ⟨live, fun v low high => ?_⟩
      obtain ⟨c, least, most, start, stop, replaced⟩ := cell_of_an_instant merge inside gone live low high
      cases bound : last with
      | none =>
        rw [bound] at shut
        exact False.elim shut
      | some l =>
        rw [bound] at shut
        have before := readable l bound
        rcases (link_cell_closed_by_horizon _ _ _ _).mp (shut c ⟨least, most⟩) with empty | ⟨finite, past⟩
        · have nothing : (seqIndex (cells (n : Int)) c).2.1 ≤ (seqIndex (cells (n : Int)) c).1 := empty
          omega
        · have ended : (seqIndex (cells (n : Int)) c).2.2 ≤ l := past
          obtain ⟨o, member, same, from_, to_, above, closes⟩ := replaced finite
          exact ⟨o, member, same, from_, to_, by omega, above⟩

/-- **The premise `law` of `Catalogued.merge`.** The outputs of a merge stand for its inputs from `limit` on. -/
theorem a_merge_stands_for_its_inputs {erases : Event → Bool} {last : Option Int} {inputs outputs : List Event}
    {limit : Int} (readable : ∀ l, last = some l → l < limit) (real : ∀ x ∈ outputs, x ∈ inputs)
    (keys : ∀ x ∈ inputs, ∃ run cells kept, KeyMerge erases last inputs outputs x.iid run cells kept) :
    Holds erases limit inputs outputs := by
  refine ⟨real, fun x read absent => ?_⟩
  obtain ⟨run, cells, kept, merge⟩ := keys x read
  obtain ⟨n, inside, same⟩ := List.getElem_of_mem ((merge.members x).mpr ⟨read, rfl⟩)
  rw [← same]
  refine a_lost_version_is_accounted_for merge readable inside fun stays => absent ?_
  rw [← same]
  exact merge.written n inside stays

/-- The first readable time supplied to the merge suffices for its strict pruning bound. -/
theorem a_merge_keeps_the_first_readable_instant {erases : Event → Bool} {first : Option Int}
    {inputs outputs : List Event} {limit : Int} (readable : ∀ t, first = some t → t ≤ limit)
    (real : ∀ x ∈ outputs, x ∈ inputs)
    (keys : ∀ x ∈ inputs, ∃ run cells kept,
      KeyMerge erases (last_prunable_spec first) inputs outputs x.iid run cells kept) :
    Holds erases limit inputs outputs := by
  refine a_merge_stands_for_its_inputs ?_ real keys
  rw [link_last_prunable_spec]
  exact fun _ pruned => RTDB.Repr.Merge.lastPrunable_before_read readable pruned

/-- A date that passes the end that the merge gave a version passes the last time at which the version is current. -/
theorem a_kept_end_bounds_the_version {erases : Event → Bool} {last : Option Int} {inputs outputs : List Event}
    {iid : Nat} {run : List Event} {cells : Int → List (Int × Int × Int)} {kept : Int → Prop}
    (merge : KeyMerge erases last inputs outputs iid run cells kept) {n : Nat} (inside : n < run.length)
    (shown : ¬ behind (run.map (versionOf erases)) (n : Int)) (live : erases run[n] = false) {until_ d : Int}
    (passed : passes until_ (cells (n : Int))) (within : until_ ≤ d) :
    ∀ v, run[n].lo ≤ v → v < run[n].hi →
      min (v + 1) (closing RTDB.Repr.Span.all.upper (closers inputs run[n] v)) ≤ d := by
  intro v low high
  obtain ⟨c, least, most, start, stop, replaced⟩ := cell_of_an_instant merge inside shown live low high
  have bound : end_of (seqIndex (cells (n : Int)) c) ≤ until_ := passed c ⟨least, most⟩
  rw [end_is_the_first] at bound
  have ends : closing RTDB.Repr.Span.all.upper (closers inputs run[n] v) ≤ (seqIndex (cells (n : Int)) c).2.2 := by
    by_cases finite : (seqIndex (cells (n : Int)) c).2.2 < 9223372036854775807
    · obtain ⟨o, member, same, from_, to_, above, closes⟩ := replaced finite
      exact closing_le (mem_closers.mpr ⟨o, ⟨member, same, from_, to_, above⟩, closes⟩)
    · have top := closing_le_top RTDB.Repr.Span.all.upper (closers inputs run[n] v)
      have last_ : RTDB.Repr.Span.all.upper = 9223372036854775807 := rfl
      omega
  omega

/-- **The premise `pages` of `Catalogued.merge`**, for a page that the merge dated by its own cells. `until_` is the time
that `a_merged_row_goes_only_where_no_read_finds_it` gives a kept row, and `date_holds` checks `within`. -/
theorem a_dated_page_bounds_its_rows {erases : Event → Bool} {last : Option Int} {inputs outputs rows : List Event}
    {sources : List File} {f : File} {date : Option Int} (built : page erases rows false date = some f)
    (dated : ∀ d, date = some d → ∀ e ∈ rows, ∃ run cells kept, ∃ n : Nat, ∃ inside : n < run.length, ∃ until_ : Int,
      KeyMerge erases last inputs outputs e.iid run cells kept ∧ run[n] = e ∧
        (¬ behind (run.map (versionOf erases)) (n : Int)) ∧ erases e = false ∧ passes until_ (cells (n : Int)) ∧
        until_ ≤ d) :
    MergedPage erases RTDB.Repr.Span.all.upper inputs sources f := by
  refine ⟨rows, date, built, fun d is e member => ?_⟩
  obtain ⟨run, cells, kept, n, inside, until_, merge, same, shown, live, passed, within⟩ := dated d is e member
  refine ⟨live, Or.inl ?_⟩
  rw [← same] at live ⊢
  exact a_kept_end_bounds_the_version merge inside shown live passed within

end MergeLaw

#print axioms a_merge_stands_for_its_inputs
#print axioms a_merge_keeps_the_first_readable_instant
#print axioms link_last_prunable_spec
#print axioms link_output_number
#print axioms a_dated_page_bounds_its_rows
#print axioms link_bounds_hold
#print axioms link_earlier
#print axioms link_balanced
#print axioms link_below_erase_position
#print axioms link_cell_closed_by_horizon
#print axioms link_marker_may_elide
#print axioms link_visible_cell
#print axioms link_precedes

end RTDB.Link.compaction_step
