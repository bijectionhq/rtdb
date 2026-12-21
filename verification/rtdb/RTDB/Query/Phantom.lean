import RTDB.Query.TypedRange
import RTDB.Read.EpochView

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

/-- DomainDecl::row_advance for Whole advances once per writing record.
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

private def order (ticket : UInt8) (head : Predecessor) (key : Int) : Turn Int :=
  let request : Request :=
    ⟨⟨some 1, none, none, false, [ticket], some 10⟩, [ticket], none, none, none, [], none, none⟩
  ⟨request, head, some ⟨head, request.slot, [1]⟩, [1], [], head.time, 10, 10,
    head.pos + 1, head.time + 1, some (.applied key), []⟩

private def writer := order 10 ⟨1, 1, 1⟩ 10
private def putTen : Tx Int := ⟨writer.request, 2, 2, .applied 10, [], 1⟩
private def reader := order 11 ⟨1, putTen.pos, putTen.time⟩ 11
private def proposal : Tx Int := ⟨reader.request, 3, 3, .applied 11, [], 2⟩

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

#print axioms epoch_append_iff
#print axioms epoch_append_sound
#print axioms empty_submit_pair
#print axioms scope_separates
#print axioms two_ids

end RTDB.Query.Phantom
