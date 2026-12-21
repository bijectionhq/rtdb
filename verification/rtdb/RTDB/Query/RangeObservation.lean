import RTDB.Query.TypedRange
import RTDB.Writer.SessionClaim

set_option autoImplicit false

namespace RTDB.Query.TypedRange

open RTDB.Recovery.OrderedIndex (Hit indexedRows admitted resume)
open RTDB.Writer.SessionClaim (Version validRange later disjoint_extension_iff)

/-- The old side of exact answer replay, for a fixed authenticated recipe.
This projection does not redeem a handle or retain a readable snapshot. -/
def retainedAnswer (q : OrderedGuard) (c : GuardCut) :=
  (c.scope, page q c (route q c))

def replayAnswer (q : OrderedGuard) (saved : Nat × List (Hit × Nat) × Bool) (now : GuardCut) :
    Option Bool :=
  if saved.1 ≠ now.scope then none
  else some (decide (saved.2 = page q now (route q now)))

/-- Intermediate alarms and the identity of the old lookahead can be
forgotten for the verdict if the current page is recomputed in full. -/
theorem validatePath_replay (q : OrderedGuard) (old now : GuardCut) (cuts : List GuardCut) :
    validatePath q old now cuts = replayAnswer q (retainedAnswer q old) now := by
  by_cases scope : old.scope = now.scope
  · cases alarm : fired q (route q old)[q.limit]? now old cuts with
    | true => simp [validatePath, replayAnswer, retainedAnswer, scope, alarm]
    | false =>
      have same := (indexed_path_iff q old now cuts).mp (by simp [validatePath, scope, alarm])
      have exactPage : page q old (route q old) = page q now (route q now) := by
        simpa only [route, RTDB.Recovery.OrderedIndex.indexed_eq_scan, literal] using same.2
      simp [validatePath, replayAnswer, retainedAnswer, scope, alarm, exactPage]
  · simp [validatePath, replayAnswer, retainedAnswer, scope]

/-- Necessity here quantifies over all model endpoints, including the
second old cut itself. Sufficiency also holds on any set of legal futures. -/
theorem retainedAnswer_iff (q : OrderedGuard) (a b : GuardCut) :
    retainedAnswer q a = retainedAnswer q b ↔
      ∀ now left right, validatePath q a now left = validatePath q b now right := by
  constructor
  · intro same now left right
    rw [validatePath_replay, validatePath_replay, same]
  · intro same
    have accepted : validatePath q a b [] = some true := by
      rw [same b [] []]
      exact (indexed_path_iff q b b []).mpr ⟨rfl, rfl⟩
    obtain ⟨scope, rows⟩ := (indexed_path_iff q a b []).mp accepted
    exact Prod.ext scope (by
      simpa only [retainedAnswer, route, RTDB.Recovery.OrderedIndex.indexed_eq_scan, literal] using rows)

/-- Consolidate the bounds and the incoming exclusive position into one
predicate on possible hits. Agreement on today's postings is too weak. -/
theorem suffix_route (q r : OrderedGuard) (c : GuardCut)
    (suffix : ∀ h, captured q none h = captured r none h)
    (permission : q.allow = r.allow) : route q c = route r c := by
  simp only [route, indexedRows, resume, List.filter_filter]
  congr 1
  funext h
  have same := suffix h
  have unbounded (row : Hit) : through none row = true := rfl
  simp only [captured, unbounded, Bool.and_true] at same
  have allowed : visible q c h.2 h.1 = visible r c h.2 h.1 := by
    simp only [visible, permission]
  cases permitted : visible r c h.2 h.1 with
  | false => simp [admitted, allowed, permitted]
  | true => simpa [admitted, allowed, permitted, Bool.and_comm] using same

theorem suffix_validation (q r : OrderedGuard) (old now : GuardCut) (cuts : List GuardCut)
    (suffix : ∀ h, captured q none h = captured r none h)
    (permission : q.allow = r.allow) (size : q.limit = r.limit) :
    validatePath q old now cuts = validatePath r old now cuts := by
  rw [validatePath_replay, validatePath_replay]
  simp only [replayAnswer, retainedAnswer, page, suffix_route q r old suffix permission,
    suffix_route q r now suffix permission, size]
  rfl

/-- For a row-limited forward page the outgoing position is derived.
No next request is issued on exhaustion or without a delivered row. -/
def nextGuard (q : OrderedGuard) (old : GuardCut) : Option OrderedGuard :=
  let answer := (retainedAnswer q old).2
  if answer.2 then answer.1.getLast?.map fun row => { q with cursor := some row.1 }
  else none

/-- The caller supplies the separately admitted cut, pinned or fresh. -/
theorem continuation_eq (q : OrderedGuard) (a b next : GuardCut)
    (same : retainedAnswer q a = retainedAnswer q b) :
    (nextGuard q a).map (fun r => retainedAnswer r next) =
      (nextGuard q b).map (fun r => retainedAnswer r next) := by
  simp only [nextGuard, same]

/-- At fixed valid time a pending conservative claim needs just historical
range membership per edited IID and the incoming keys, including keyless
edits to former members. Advancing time still needs boundary evidence. -/
theorem fixed_time_extension (q : OrderedGuard) {position : Nat} {cut start : Int}
    {edits : List (List Version × List Version)}
    (prior : cut ≤ start)
    (fresh : ∀ e ∈ edits, ∀ v ∈ e.1, later position cut v)
    (pending : validRange (some q.lower) (some q.upper) position cut start (edits.map Prod.snd)) :
    validRange (some q.lower) (some q.upper) position cut start
      (edits.map fun e => e.1 ++ e.2) ↔
    ∀ e ∈ edits, ¬ RTDB.Writer.SessionClaim.touches (some q.lower) (some q.upper) e.1 ∧
      (RTDB.Writer.SessionClaim.touches (some q.lower) (some q.upper) e.2 → e.1 = []) := by
  rw [disjoint_extension_iff prior (Int.le_refl start) fresh pending]
  have noBoundary (v : Version) : ¬ RTDB.Writer.SessionClaim.boundary start start v := by
    unfold RTDB.Writer.SessionClaim.boundary RTDB.Writer.SessionClaim.crosses
    omega
  simp [RTDB.Writer.SessionClaim.disjoint, noBoundary]

theorem empty_answer_needs_suffix :
    retainedAnswer (threshold 10) initialCut = retainedAnswer (threshold 11) initialCut ∧
    validate (threshold 10) initialCut inserted ≠ validate (threshold 11) initialCut inserted := by
  obtain ⟨left, right, _, _, _, rejected, accepted, _⟩ := empty_thresholds_diverge
  exact ⟨by rw [retainedAnswer, retainedAnswer, left, right],
    by rw [rejected, accepted]; decide⟩

private def appendTie (c : GuardCut) (id : Nat) : GuardCut :=
  { c with log := c.log ++ [(id, ⟨c.systemAt + 1, ⟨0, 1⟩, .put 10⟩)], systemAt := c.systemAt + 1, clock := c.clock + 1 }

-- In this example each IID has exactly one put and system ranks are positions.
private def singlePutHistories (c : GuardCut) : List (List Version) :=
  c.log.map fun entry =>
    let e := entry.2
    let key := match e.operation with
      | .put k => some k
      | .delete | .erase => none
    [⟨key, .inl e.system, e.valid.lower, e.valid.upper⟩]

/-- The same insertion changes the lookahead but preserves the first answer.
A pinned continuation still sees IID 3. Fresh positions after IID 1 and
IID 2 both name key 10 and yield different next pages on the same cut. -/
theorem tied_insertion :
    let q := { threshold 10 with limit := 1 }
    let old := appendTie inserted 3
    let now := appendTie old 2
    let pinned := { now with systemAt := old.systemAt, clock := old.clock }
    let first := nextGuard q old
    let second := first.bind fun r => nextGuard r now
    let readAt := fun (request : Option OrderedGuard) (c : GuardCut) =>
      request.map fun r => page r c (route r c)
    retainedAnswer q old = retainedAnswer q now ∧
    fired q (route q old)[q.limit]? now old [] = true ∧
    validate q old now = some true ∧
    first.bind OrderedGuard.cursor = some (10, 1) ∧
    second.bind OrderedGuard.cursor = some (10, 2) ∧
    readAt first pinned = some ([((10, 3), 7)], false) ∧
    readAt first now = some ([((10, 2), 7)], true) ∧
    readAt second now = some ([((10, 3), 7)], false) := by
  dsimp only
  exact ⟨by decide_cbv, by decide_cbv, by decide_cbv, by decide_cbv, by decide_cbv,
    by decide_cbv, by decide_cbv, by decide_cbv⟩

/-- The writer sees the new version even though replay accepts.
The history projection below is confined to the three distinct puts. -/
theorem conservative_tie_conflict :
    let q := { threshold 10 with limit := 1 }
    let old := appendTie inserted 3
    let now := appendTie old 2
    validate q old now = some true ∧
    validRange (some q.lower) (some q.upper) old.systemAt old.clock old.clock
      (singlePutHistories old) ∧
    ¬ validRange (some q.lower) (some q.upper) old.systemAt old.clock now.clock
      (singlePutHistories now) := by
  refine ⟨tied_insertion.2.2.1, ?_⟩
  simp [singlePutHistories, appendTie, inserted, initialCut, threshold, validRange,
    RTDB.Writer.SessionClaim.validHistory, RTDB.Writer.SessionClaim.touches,
    RTDB.Writer.SessionClaim.touchesRange, RTDB.Writer.SessionClaim.keyInRange,
    later, RTDB.Writer.SessionClaim.boundary, RTDB.Writer.SessionClaim.crosses]

#print axioms validatePath_replay
#print axioms retainedAnswer_iff
#print axioms suffix_route
#print axioms suffix_validation
#print axioms continuation_eq
#print axioms fixed_time_extension
#print axioms empty_answer_needs_suffix
#print axioms tied_insertion
#print axioms conservative_tie_conflict

end RTDB.Query.TypedRange
