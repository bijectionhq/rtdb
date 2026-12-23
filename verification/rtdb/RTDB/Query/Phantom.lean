import RTDB.Core.ChangePosting
import RTDB.Query.TypedRange
import RTDB.Read.EpochView
import RTDB.Query.RangeObservation

set_option autoImplicit false

namespace RTDB.Query.Phantom

open RTDB.Query.TypedRange
open RTDB.Core.Resolve.Retained
open RTDB.Read.EpochView (withEpochs commit_append_iff commit_predecessor)

/- One already declared whole domain at epoch one. Each applied arm
writes its signed key once to IID 1, with fixed payload, valid interval
and no expiry. Refusals write nothing. The suffix contains transactions
only, so neither restores nor changes of visibility are hidden in it.
The turn is downstream of route selection. No procedure acquires a
range argument here. -/
def puts (suffix : List (Tx Int)) :=
  replayMutations (fun key => [key]) (suffix.map Event.tx)

def snapshot (suffix : List (Tx Int)) (head : Predecessor) (scope : Nat) : GuardCut :=
  { initialCut with
    log := (puts suffix).map fun p => (1, ⟨p.1.pos, ⟨0, 1⟩, .put p.2⟩)
    systemAt := head.pos
    clock := head.time
    scope := scope }

inductive Coordinate where
  | schema
  | erased
  | domain

def intrinsic : List (Coordinate × Nat) := [(.schema, 1), (.erased, 0)]

def expected : List (Coordinate × Nat) := (.domain, 1) :: intrinsic

/-- StructuralMask::record_row for a whole domain advances once per writing record.
Schema and physical erasure stay fixed in this put-only projection.
The checked projection is unavailable from saturation onward. -/
def whole (suffix : List (Tx Int)) (head observed : Predecessor) (key : Coordinate) : Option Nat :=
  if observed = head then
    match key with
    | .schema => some 1
    | .erased => some 0
    | .domain =>
      let epoch := 1 + (puts suffix).length
      if epoch < 18446744073709551615 then some epoch else none
  else none

def checkedTurn (suffix : List (Tx Int)) (t : Turn Int) :=
  withEpochs t (whole suffix t.predecessor) expected

/-- Eliminate both an independent freshness claim and a per-key
noninterference premise. The state checked for receipt occupancy is
projected from precisely the records supplying the domain advances. -/
theorem epoch_append_iff (suffix : List (Tx Int)) (t : Turn Int) (tx : Tx Int) :
    judge (project (suffix.map Event.tx)) (checkedTurn suffix t) = .append tx ↔
      judge (project (suffix.map Event.tx)) t = .append tx ∧ puts suffix = [] := by
  unfold checkedTurn
  rw [commit_append_iff]
  constructor
  · rintro ⟨issued, hit⟩
    have domain := hit (.domain, 1) (by simp [expected])
    refine ⟨issued, ?_⟩
    simp only [whole, ite_true] at domain
    split at domain
    · have length : (puts suffix).length = 0 := by
        have eq := Option.some.inj domain
        omega
      exact List.length_eq_zero_iff.mp length
    · contradiction
  · rintro ⟨issued, quiet⟩
    refine ⟨issued, ?_⟩
    intro p mem
    simp only [expected, intrinsic, List.mem_cons, List.not_mem_nil, or_false] at mem
    rcases mem with rfl | rfl | rfl <;> simp [whole, quiet]

theorem epoch_append_sound (suffix : List (Tx Int)) (t : Turn Int) (tx : Tx Int)
    (made : judge (project (suffix.map Event.tx)) (checkedTurn suffix t) = .append tx)
    (q : OrderedGuard) (scope : Nat) :
    freshAt (project (suffix.map Event.tx)) tx.request.slot tx.admittedAt t.window ∧
    (validate q initialCut (snapshot suffix t.predecessor scope) = some true ↔
      initialCut.scope = scope) := by
  have quiet := ((epoch_append_iff suffix t tx).mp made).2
  refine ⟨(commit_predecessor _ t tx (whole suffix t.predecessor) expected made).1, ?_⟩
  rw [indexed_guard_iff]
  have same : page q initialCut (literal q initialCut) =
      page q (snapshot suffix t.predecessor scope) (literal q (snapshot suffix t.predecessor scope)) := by
    unfold snapshot
    rw [quiet]
    simp [page, literal, initialCut, RTDB.Recovery.OrderedIndex.scanRows,
      RTDB.Recovery.OrderedIndex.postings, RTDB.Recovery.OrderedIndex.nominations,
      RTDB.Repr.Layout.DistinctPage.distinctRuns]
  exact ⟨fun h => h.1, fun h => ⟨h, same⟩⟩

open RTDB.Recovery.OrderedIndex (Hit indexed_eq_scan indexed_empty eventsFor tableAt)
open RTDB.Core.ChangePosting (Summary seen)

/-- Exhaustion matters even at limit zero. No intermediate answer or
lookahead is needed for exact replay of an empty suffix. -/
theorem empty_path_iff (q : OrderedGuard) (old now : GuardCut) (cuts : List GuardCut)
    (empty : route q old = []) :
    validatePath q old now cuts = some true ↔ old.scope = now.scope ∧ route q now = [] := by
  have refines (c : GuardCut) : route q c = literal q c := indexed_eq_scan _ _ _ _ _ _ _
  rw [indexed_path_iff, ← refines old, ← refines now, empty]
  apply and_congr_right
  intro _
  cases rows : route q now with
  | nil => simp [page]
  | cons h rest =>
    cases size : q.limit <;> simp [page, RTDB.Repr.Layout.OrderedRead.observation, size]

theorem empty_validate_iff (q : OrderedGuard) (old now : GuardCut) (empty : route q old = []) :
    validate q old now = some true ↔ old.scope = now.scope ∧ route q now = [] :=
  empty_path_iff q old now [] empty

/-- One selected place, after the equality residual, with an order rank
for the complete logical key. A cursor would exclude possible rivals. -/
theorem byKey_empty_iff (q : OrderedGuard) (c : GuardCut) (key : Int)
    (lo : q.lower = key) (hi : q.upper = key + 1) (first : q.cursor = none) :
    route q c = [] ↔ ∀ id ∈ c.log.map Prod.fst,
      tableAt (eventsFor c.log id) c.systemAt c.validAt = some key → visible q c id key = false := by
  unfold route
  rw [indexed_empty, first]
  have hit : insideRun q key = true := by
    unfold insideRun
    apply decide_eq_true
    omega
  constructor
  · intro absent id mem found
    cases allowed : visible q c id key with
    | false => rfl
    | true => exact absent id mem key found hit allowed
  · intro absent id mem value found inside allowed
    simp only [insideRun, lo, hi, decide_eq_true_eq] at inside
    have eq : value = key := by omega
    subst value
    exact Bool.noConfusion (allowed.symm.trans (absent id mem found))

private theorem new_put (since through : Nat) (point key : Int) (ordered : since ≤ through)
    (es : List (RTDB.Recovery.OrderedIndex.Event Int))
    (found : tableAt es through point = some key) (missing : tableAt es since point ≠ some key) :
    ∃ e ∈ es, since < e.system ∧ e.system ≤ through ∧ e.valid.contains point ∧
      e.operation = .put key := by
  revert found missing
  rw [← List.reverse_reverse es]
  generalize es.reverse = xs
  induction xs with
  | nil => exact fun found missing => False.elim (missing found)
  | cons e xs ih =>
    rw [List.reverse_cons]
    intro found missing
    simp only [tableAt, List.foldl_append, List.foldl_cons, List.foldl_nil,
      RTDB.Recovery.OrderedIndex.step] at found missing
    by_cases active : e.system ≤ through ∧ e.valid.contains point
    · cases op : e.operation with
      | erase | delete => simp [op, active] at found
      | put k =>
        have same : k = key := by simpa [op, active] using found
        subst k
        have after : since < e.system := by
          apply Classical.byContradiction
          intro late
          have before : e.system ≤ since := by omega
          simp [op, before, active.2] at missing
        exact ⟨e, by simp, after, active.1, active.2, op⟩
    · have earlier : ¬ (e.system ≤ since ∧ e.valid.contains point) :=
        fun h => active ⟨Nat.le_trans h.1 ordered, h.2⟩
      cases op : e.operation with
      | erase => simp [op] at found
      | delete | put _ =>
        simp only [op, ite_eq_right active, ite_eq_right earlier] at found missing
        obtain ⟨w, mem, hit⟩ := ih found missing
        exact ⟨w, List.mem_append.mpr (.inl mem), hit⟩

/-- At a fixed valid point, use the same retained capture for both reads.
The put side of complete change evidence suffices for absence. A full
Unchanged judge also checks removals, clock, registry and wholesale changes.
The capture must still represent the held read after erasure admission. -/
theorem unchanged_absence {A : Type} (s : State A) (t : Turn A) (tx : Tx A)
    (made : judge s t = .append tx) (q : OrderedGuard) (capture : GuardCut) (key : Int)
    (lo : q.lower = key) (hi : q.upper = key + 1) (first : q.cursor = none)
    (since : Nat) (held : Int) (ordered : since ≤ t.predecessor.pos) (clock : held ≤ t.assigned)
    (empty : route q { capture with systemAt := since, clock := held } = [])
    {full kept : List (Nat × Hit)} (summary : Summary since full kept)
    (posted : ∀ id, ∀ e ∈ eventsFor capture.log id, since < e.system → e.system ≤ t.predecessor.pos →
      e.valid.contains capture.validAt → e.operation = .put key → (e.system, key, id) ∈ full)
    (quiet : ¬ seen since t.predecessor.pos (fun h => insideRun q h.1 = true ∧
      visible q { capture with clock := t.assigned } h.2 h.1 = true) kept) :
    ∃ r, t.reads = some r ∧ r.cut = t.predecessor ∧ r.slot = tx.request.slot ∧
      (∀ dep ∈ t.required, dep ∈ r.dependencies) ∧ r.cut.pos < tx.pos ∧
      route q { capture with systemAt := r.cut.pos, clock := tx.time } = [] := by
  obtain ⟨r, reads, cut, slot, deps, before⟩ := ordered_read s t tx made
  refine ⟨r, reads, cut, slot, deps, by rw [cut]; exact before, ?_⟩
  rw [cut, ← (judge_append s t tx made).2.2.2.2.1]
  let now := { capture with systemAt := t.predecessor.pos, clock := t.assigned }
  let old := { now with systemAt := since, clock := held }
  have absent := (byKey_empty_iff q old key lo hi first).mp empty
  change route q now = []
  apply (byKey_empty_iff q now key lo hi first).mpr
  intro id mem found
  cases allowed : visible q now id key with
  | false => rfl
  | true =>
    have earlier : visible q old id key = true := by
      simp only [visible, old, Bool.and_eq_true] at allowed ⊢
      refine ⟨allowed.1, ?_⟩
      have live := allowed.2
      cases expiry : now.expires id with
      | none => rfl
      | some stop =>
        rw [expiry] at live
        have liveNow : now.clock < stop := of_decide_eq_true live
        exact decide_eq_true (Int.lt_of_le_of_lt clock liveNow)
    have missing : tableAt (eventsFor now.log id) since now.validAt ≠ some key := by
      intro atBasis
      exact Bool.noConfusion (earlier.symm.trans (absent id mem atBasis))
    obtain ⟨e, present, after, before, valid, put⟩ :=
      new_put since now.systemAt now.validAt key ordered _ found missing
    apply False.elim
    apply quiet
    apply (summary.seen_iff _ _).mp
    refine ⟨e.system, (key, id), posted id e present after before valid put, after, before, ?_, allowed⟩
    unfold insideRun
    apply decide_eq_true
    omega

/-- Retain the actual prefetched predecessor and original receipt slot.
Scope agreement is still required even when the whole domain is quiet. -/
theorem epoch_append_absence (suffix : List (Tx Int)) (t : Turn Int) (tx : Tx Int)
    (made : judge (project (suffix.map Event.tx)) (checkedTurn suffix t) = .append tx)
    (q : OrderedGuard) (scope : Nat) (same : initialCut.scope = scope) :
    ∃ r, t.reads = some r ∧ r.slot = tx.request.slot ∧ r.cut = t.predecessor ∧
      route q (snapshot suffix r.cut scope) = [] := by
  obtain ⟨_, r, reads, slot, cut, _⟩ :=
    commit_predecessor _ t tx (whole suffix t.predecessor) expected made
  refine ⟨r, reads, slot, cut, ?_⟩
  rw [cut]
  have empty : route q initialCut = [] := by
    unfold route
    rw [indexed_empty]
    simp [initialCut]
  exact ((empty_validate_iff q initialCut _ empty).mp
    ((epoch_append_sound suffix t tx made q scope).2.mpr same)).2

#print axioms empty_path_iff
#print axioms empty_validate_iff
#print axioms byKey_empty_iff
#print axioms unchanged_absence
#print axioms epoch_append_absence

private def order (ticket : UInt8) (head : Predecessor) (key : Int) : Turn Int :=
  let request : Request :=
    ⟨⟨some 1, none, none, false, [ticket], some 10⟩, [ticket], none, none, none, [], none, none⟩
  ⟨request, head, some ⟨head, request.slot, [1]⟩, [1], [], head.time, 10, 10,
    head.pos + 1, head.time + 1, some (.applied key), []⟩

private def writer := order 10 ⟨1, 1, 1⟩ 10
private def putTen : Tx Int := ⟨writer.request, 2, 2, .applied 10, [], 1⟩
private def reader := order 11 ⟨1, putTen.pos, putTen.time⟩ 11
private def proposal : Tx Int := ⟨reader.request, 3, 3, .applied 11, [], 2⟩

/-- Fixed public place, one edit per writing record, no clock or schema
conflict. The last deletion is an ordered table edit outside the put-only
turn model. Its whole-domain epoch counts both records, even though no
posting survives. The signed images include the deletion's before-image. -/
theorem predicate_histories :
    let q := { threshold 10 with upper := 11 }
    let otherWriter := order 12 ⟨1, 1, 1⟩ 11
    let other : Tx Int := ⟨otherWriter.request, 2, 2, .applied 11, [], 1⟩
    let apart := snapshot [other] reader.predecessor initialCut.scope
    let removed := {
      inserted with
      log := inserted.log ++ [(1, ⟨3, ⟨0, 1⟩, .delete⟩)]
      systemAt := 3
      clock := 3
    }
    let selected := fun h : Hit => insideRun q h.1 = true ∧ visible q inserted h.2 h.1 = true
    let changes := fun (pos : Nat) (c : GuardCut) => (images q c).map fun h => (pos, h)
    judge (project []) (checkedTurn [] writer) = .append putTen ∧
    judge (project []) (checkedTurn [] otherWriter) = .append other ∧
    validate q initialCut inserted = some false ∧
    seen 1 2 selected (changes 2 inserted) ∧
    judge (project [Event.tx putTen]) (checkedTurn [putTen] reader) = .unrecorded ∧
    validate q initialCut apart = some true ∧
    ¬ seen 1 2 selected (changes 2 apart) ∧
    judge (project [Event.tx other]) (checkedTurn [other] reader) = .unrecorded ∧
    validatePath q initialCut removed [inserted] = some true ∧
    fired q none removed initialCut [inserted] = true ∧
    RTDB.Core.ChangePosting.firstMatch 1 2 selected (changes 3 inserted ++ changes 2 inserted) ∧
    RTDB.Read.CutView.epochSelect 1 (1 + removed.log.length) = .ahead := by
  intro q otherWriter other apart removed selected changes
  have hIns : changes 2 inserted = [(2, (10, 1))] := by
    dsimp only [changes, q]
    decide_cbv
  have hIns3 : changes 3 inserted = [(3, (10, 1))] := by
    dsimp only [changes, q]
    decide_cbv
  have hApart : changes 2 apart = [(2, (11, 1))] := by
    dsimp only [changes, apart, other, otherWriter, q]
    decide_cbv
  refine ⟨rfl, rfl, by decide_cbv, ?_, rfl, by decide_cbv, ?_, rfl, by decide_cbv,
    by decide_cbv, ?_, rfl⟩
  · rw [hIns]
    exact ⟨2, (10, 1), by simp, by decide, by decide, by dsimp only [selected, q]; decide_cbv⟩
  · rw [hApart]
    rintro ⟨p, h, mem, _, _, hit⟩
    have eq : h = (11, 1) := congrArg Prod.snd (List.mem_singleton.mp mem)
    subst h
    exact Bool.noConfusion (show false = true from hit.1)
  · rw [hIns3, hIns]
    refine ⟨⟨2, (10, 1), by simp, by decide, by decide, by dsimp only [selected, q]; decide_cbv⟩, ?_⟩
    rintro ⟨p, _, _, after, before, _⟩
    omega

#print axioms predicate_histories

/-- Sibling submissions after one intervening append. Omitting the
coordinate admits a fresh write despite the first phantom. Checking it
also withholds the second, unchanged observation. Neither result records
a guard refusal as a transaction. -/
theorem empty_submit_pair :
    let s := project [Event.tx putTen]
    let now := snapshot [putTen] reader.predecessor initialCut.scope
    let a := threshold 10
    let b := threshold 11
    judge (project []) (checkedTurn [] writer) = .append putTen ∧
    now = inserted ∧
    page a initialCut (route a initialCut) = ([], false) ∧
    page b initialCut (route b initialCut) = ([], false) ∧
    fired a none now initialCut [] = true ∧
    fired b none now initialCut [] = false ∧
    validate a initialCut now = some false ∧
    validate b initialCut now = some true ∧
    validate b initialCut { now with scope := 1 } = none ∧
    freshAt s reader.request.slot reader.sample reader.window ∧
    judge s (withEpochs reader (whole [putTen] reader.predecessor) intrinsic) = .append proposal ∧
    judge s (checkedTurn [putTen] reader) = .unrecorded := by
  intro s now a b
  obtain ⟨emptyA, emptyB, _, _, _, changed, stable, _, _⟩ := empty_thresholds_diverge
  refine ⟨?_, rfl, emptyA, emptyB, by decide_cbv, by decide_cbv, changed, stable, by decide_cbv, ?_, ?_, ?_⟩
  · rfl
  · exact (judge_append s reader proposal (by rfl)).2.2.2.2.2.2.2.2
  · rfl
  · rfl

/-- Even a successful checked submission cannot certify a new scope. -/
theorem scope_separates :
    judge (project []) (checkedTurn [] writer) = .append putTen ∧
    validate (threshold 10) initialCut (snapshot [] writer.predecessor 1) = none := by
  exact ⟨empty_submit_pair.1, rfl⟩

/-- A singleton integer key models equality after candidate filtering.
Both writers saw an empty logical key. Rechecking just the allocated
IID misses the rival in either order. The last cut is the counterfactual
result of accepting both, not a claim about a registered route. -/
theorem two_ids :
    let q := { threshold 10 with upper := 11 }
    let point := fun id : Nat => { q with allow := fun _ i _ => decide (i = id) }
    let rival := { inserted with log := [(2, ⟨2, ⟨0, 1⟩, .put 10⟩)] }
    let both := { inserted with log := inserted.log ++ [(2, ⟨3, ⟨0, 1⟩, .put 10⟩)], systemAt := 3, clock := 3 }
    route q initialCut = [] ∧
    validate (point 2) initialCut inserted = some true ∧
    validate (point 1) initialCut rival = some true ∧
    validate q initialCut inserted = some false ∧
    validate q initialCut rival = some false ∧
    route q both = [(10, 1), (10, 2)] := by decide_cbv

/-- Compare the opening with and without the ordered suffix at the
same predecessor coordinates. The opening can contain tied rows.
The checked turn supplies the absence of writes, even for later pages.
It supplies neither an earlier clock nor an authenticated opening. -/
theorem epoch_append_pages (suffix : List (Tx Int)) (t : Turn Int) (tx : Tx Int)
    (made : judge (project (suffix.map Event.tx)) (checkedTurn suffix t) = .append tx)
    (q : OrderedGuard) (seed : GuardCut) (cuts : List GuardCut) (n : Nat) :
    let base := { seed with systemAt := t.predecessor.pos, clock := t.predecessor.time }
    let now := { base with log := base.log ++ (snapshot suffix t.predecessor base.scope).log }
    protectedPages q base now cuts n := by
  intro base now
  apply (heldPages_validate_iff q base now cuts n).mp
  have quiet := ((epoch_append_iff suffix t tx).mp made).2
  simp [now, snapshot, quiet]

/-- The same successful checked turn can span an expiry without a put.
Only the second tied row expires, and another still follows it. -/
theorem epoch_clock_separates :
    let q := { threshold 10 with limit := 1 }
    let old := { initialCut with
      log := [1, 2, 3].map fun id => (id, ⟨1, ⟨0, 1⟩, .put 10⟩)
      expires := fun id => if id = 2 then some 2 else none }
    let turn := order 10 ⟨1, 1, 2⟩ 10
    let now := { old with clock := turn.predecessor.time }
    judge (project []) (checkedTurn [] turn) = .append ⟨turn.request, 2, 3, .applied 10, [], 2⟩ ∧
    validate q old now = some true ∧
    heldPages q old 2 ≠ heldPages q now 2 := by
  dsimp only
  exact ⟨rfl, by decide_cbv, by decide_cbv⟩

#print axioms epoch_append_pages
#print axioms epoch_clock_separates
#print axioms epoch_append_iff
#print axioms epoch_append_sound
#print axioms empty_submit_pair
#print axioms scope_separates
#print axioms two_ids

end RTDB.Query.Phantom
