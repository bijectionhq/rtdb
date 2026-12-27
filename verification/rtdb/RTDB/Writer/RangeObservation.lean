import RTDB.Query.RankCutoff
import RTDB.Query.TypedRange
import RTDB.Read.AlignedFrame
import RTDB.Repr.Layout.MemoryTrie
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

/-- Each cut is supplied only after admission. Unused offers are ignored
as soon as the last answer has no successor. -/
def admittedPages (q : OrderedGuard) : List GuardCut → List (Nat × List (Hit × Nat) × Bool)
  | [] => []
  | c :: cs => retainedAnswer q c :: match nextGuard q c with
    | none => []
    | some r => admittedPages r cs

/-- Substitution before any common sequence of fresh requests, including
immediate stop. The future need not agree with either opening. -/
theorem fresh_pages (q : OrderedGuard) (a b : GuardCut) (future : List GuardCut)
    (same : retainedAnswer q a = retainedAnswer q b) :
    admittedPages q (a :: future) = admittedPages q (b :: future) := by
  simp only [admittedPages, nextGuard, same]

def heldPages (q : OrderedGuard) (c : GuardCut) (requests : Nat) :=
  admittedPages q (List.replicate requests c)

/-- Check precisely the requests issued at the original cut. No validation
of a successor is owed after exhaustion or cancellation. -/
def protectedPages (q : OrderedGuard) (old now : GuardCut) (cuts : List GuardCut) : Nat → Prop
  | 0 => True
  | n + 1 => validatePath q old now cuts = some true ∧
      ∀ r, nextGuard q old = some r → protectedPages r old now cuts n

theorem validatePath_answer_iff (q : OrderedGuard) (old now : GuardCut) (cuts : List GuardCut) :
    validatePath q old now cuts = some true ↔ retainedAnswer q old = retainedAnswer q now := by
  rw [indexed_path_iff]
  simp only [retainedAnswer, Prod.mk.injEq, route, RTDB.Recovery.OrderedIndex.indexed_eq_scan, literal]

/-- Endpoints may have different lookaheads and different alarm paths.
For a held enumeration each reached page needs its own protection. -/
theorem heldPages_validate_iff (q : OrderedGuard) (old now : GuardCut) (cuts : List GuardCut)
    (n : Nat) : heldPages q old n = heldPages q now n ↔ protectedPages q old now cuts n := by
  induction n generalizing q with
  | zero => simp [heldPages, admittedPages, protectedPages]
  | succ n ih =>
    simp only [heldPages, List.replicate_succ, admittedPages, List.cons.injEq, protectedPages,
      validatePath_answer_iff]
    by_cases same : retainedAnswer q old = retainedAnswer q now
    · have step : nextGuard q old = nextGuard q now := by simp only [nextGuard, same]
      rw [← step]
      cases next : nextGuard q old with
      | none => simp [same]
      | some r => simpa [same, heldPages] using ih r
    · simp [same]

/-- The conservative writer reads histories. The correspondence needed
here is local to a changed visible image in either direction. A single
history containing its key must explain the change by a later write or
a crossed boundary, possibly on a different version of that IID. -/
theorem protected_history_pages (q : OrderedGuard) (old now : GuardCut)
    (histories : List (List Version)) (n : Nat)
    (scope : old.scope = now.scope)
    (valid : validRange (some q.lower) (some q.upper) old.systemAt old.clock now.clock histories)
    (explain : ∀ a b, (a = old ∧ b = now) ∨ (a = now ∧ b = old) →
      ∀ h ∈ images q a, insideRun q h.1 = true →
        (h ∉ images q b ∨ a.payload h.2 ≠ b.payload h.2) →
        ∃ history ∈ histories, h.1 ∈ history.filterMap Version.key ∧
          ∃ v ∈ history, later old.systemAt old.clock v ∨
            RTDB.Writer.SessionClaim.boundary old.clock now.clock v) :
    heldPages q old n = heldPages q now n := by
  apply (heldPages_validate_iff q old now [] n).mpr
  suffices all : ∀ cursor, protectedPages { q with cursor := cursor } old now [] n from
    all q.cursor
  induction n with
  | zero => intro cursor; exact True.intro
  | succ n ih =>
    intro cursor
    let r := { q with cursor := cursor }
    have quiet (a b : GuardCut) (ends : (a = old ∧ b = now) ∨ (a = now ∧ b = old)) :
        touches r (route r old)[r.limit]? a b = false := by
      cases alarm : touches r (route r old)[r.limit]? a b with
      | false => rfl
      | true =>
        simp only [touches, List.any_eq_true, Bool.and_eq_true, decide_eq_true_eq,
          captured] at alarm
        obtain ⟨h, image, ⟨⟨inside, _⟩, _⟩, changed⟩ := alarm
        obtain ⟨history, mem, key, v, seen, cause⟩ := explain a b ends h image inside changed
        have within : q.lower ≤ h.1 ∧ h.1 < q.upper := of_decide_eq_true inside
        have stable := valid history mem ⟨h.1, key, within⟩ v seen
        exact False.elim (cause.elim stable.1 stable.2)
    constructor
    · change validatePath r old now [] = some true
      simp [validatePath, scope, fired, quiet old now (.inl ⟨rfl, rfl⟩),
        quiet now old (.inr ⟨rfl, rfl⟩)]
    · intro s step
      change nextGuard r old = some s at step
      simp only [nextGuard] at step
      split at step
      · obtain ⟨row, _, eq⟩ := Option.map_eq_some_iff.mp step
        subst s
        exact ih (some row.1)
      · contradiction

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

/-- A common fresh suffix is interchangeable. Switching the held cut
instead separates on request two, even with no change to the more bit
of the opening answer. Reopening the old system and clock on the
extended log still enumerates the original two rows. -/
theorem tied_pages (future : List GuardCut) :
    let q := { threshold 10 with limit := 1 }
    let old := appendTie inserted 3
    let now := appendTie old 2
    let pinned := { now with systemAt := old.systemAt, clock := old.clock }
    admittedPages q (old :: future) = admittedPages q (now :: future) ∧
    heldPages q old 3 = heldPages q pinned 3 ∧
    heldPages q old 2 ≠ heldPages q now 2 ∧
    ¬ protectedPages q old now [] 2 := by
  dsimp only
  have different : heldPages { threshold 10 with limit := 1 } (appendTie inserted 3) 2 ≠
      heldPages { threshold 10 with limit := 1 } (appendTie (appendTie inserted 3) 2) 2 := by
    decide_cbv
  refine ⟨fresh_pages _ _ _ future tied_insertion.1, by decide_cbv, different, ?_⟩
  rw [← heldPages_validate_iff]
  exact different

/-- Even retaining the first extra hit and observing a quiet first
frontier misses an insertion strictly after that hit. The second page
also agrees, including its more bit. -/
theorem quiet_first_frontier :
    let q := { threshold 10 with limit := 1 }
    let old := appendTie (appendTie inserted 2) 4
    let now := appendTie old 3
    (route q old)[q.limit]? = some (10, 2) ∧
    (route q now)[q.limit]? = some (10, 2) ∧
    fired q (route q old)[q.limit]? now old [] = false ∧
    heldPages q old 2 = heldPages q now 2 ∧
    heldPages q old 3 ≠ heldPages q now 3 := by
  dsimp only
  exact ⟨by decide_cbv, by decide_cbv, by decide_cbv, by decide_cbv, by decide_cbv⟩

/-- The excluded upper endpoint can acquire a new IID while both
the writer claim and the complete two-page observation survive. -/
theorem disjoint_pages :
    let q := { threshold 10 with limit := 1 }
    let old := appendTie inserted 3
    let now := { old with
      log := old.log ++ [(2, ⟨4, ⟨0, 1⟩, .put 12⟩)]
      systemAt := 4
      clock := 4 }
    validRange (some q.lower) (some q.upper) old.systemAt old.clock now.clock
      (singlePutHistories now) ∧
    heldPages q old 3 = heldPages q now 3 := by
  dsimp only
  refine ⟨?_, by decide_cbv⟩
  simp [singlePutHistories, appendTie, inserted, initialCut, threshold, validRange,
    RTDB.Writer.SessionClaim.validHistory, RTDB.Writer.SessionClaim.touches,
    RTDB.Writer.SessionClaim.touchesRange, RTDB.Writer.SessionClaim.keyInRange,
    later, RTDB.Writer.SessionClaim.boundary, RTDB.Writer.SessionClaim.crosses]

open RTDB.Repr.Layout.MemoryTrie (Bucket inBucket contents rebuild rebuild_preserves_rows)
open RTDB.Recovery.OrderedIndex (Event eventsFor nominations nominations_perm postings)

abbrev IndexEntry := Nat × Event Int

private theorem bucket_history (hash : Nat → Nat → Bucket) (depth id : Nat)
    (bucket : Bucket) (rows : List IndexEntry) :
    eventsFor (inBucket (fun row => hash row.1) depth bucket rows) id =
      if hash id depth = bucket then eventsFor rows id else [] := by
  induction rows with
  | nil => simp [inBucket, eventsFor]
  | cons row rest ih =>
    unfold inBucket eventsFor at ih ⊢
    by_cases same : row.1 = id
    · by_cases here : hash id depth = bucket <;> simp [same, here, ih]
    · by_cases here : hash row.1 depth = bucket <;> simp [same, here, ih]

/-- Traversal can permute entries, but a permutation alone would allow
two operations of the same IID at the same system time to trade places. -/
theorem rebuild_history (hash : Nat → Nat → Bucket) (split : Nat → List IndexEntry → Bool)
    (depth fuel : Nat) (rows : List IndexEntry) (id : Nat) :
    eventsFor (contents (rebuild (fun row => hash row.1) split depth fuel rows)) id =
      eventsFor rows id := by
  have append (a b : List IndexEntry) :
      eventsFor (a ++ b) id = eventsFor a id ++ eventsFor b id := by
    simp only [eventsFor, List.filterMap_append]
  induction fuel generalizing depth rows with
  | zero => rfl
  | succ n ih =>
    by_cases branch : split depth rows
    · simp only [rebuild, branch, ↓reduceIte, contents, append, ih, bucket_history]
      cases hash id depth <;> simp
    · simp [rebuild, branch, contents]

/-- Only the physical enumeration changes. The caller supplies one
admitted place and allocation, including its scope and visibility clock. -/
def rebuildCut (hash : Nat → Nat → Bucket) (split : Nat → List IndexEntry → Bool)
    (fuel : Nat) (c : GuardCut) : GuardCut :=
  { c with log := contents (rebuild (fun row => hash row.1) split 0 fuel c.log) }

/-- Apply a common later batch in commit order. The metadata in c is
for the requested endpoint, which may still be pinned before the batch. -/
theorem rebuild_inputs (hash : Nat → Nat → Bucket) (split : Nat → List IndexEntry → Bool)
    (fuel : Nat) (c : GuardCut) (batch : List IndexEntry) :
    let rows := (rebuildCut hash split fuel c).log ++ batch
    nominations (rows.map Prod.fst) = nominations ((c.log ++ batch).map Prod.fst) ∧
      eventsFor rows = eventsFor (c.log ++ batch) := by
  constructor
  · have perm := rebuild_preserves_rows (fun row : IndexEntry => hash row.1) split 0 fuel c.log
    exact nominations_perm ((perm.append_right batch).map Prod.fst)
  · funext id
    have same := rebuild_history hash split 0 fuel c.log id
    unfold eventsFor at same
    simp only [rebuildCut, eventsFor, List.filterMap_append, same]

/-- Keep every version, including keyless changes to former members.
The history decoder supplies the writer's stamps and interval convention. -/
def claimHistories (decode : Nat → List (Event Int) → List Version) (rows : List IndexEntry) :=
  (nominations (rows.map Prod.fst)).map fun id => decode id (eventsFor rows id)

theorem rebuild_claim (hash : Nat → Nat → Bucket) (split : Nat → List IndexEntry → Bool)
    (fuel : Nat) (c : GuardCut) (batch : List IndexEntry)
    (decode : Nat → List (Event Int) → List Version) (q : OrderedGuard) (old : GuardCut) :
    validRange (some q.lower) (some q.upper) old.systemAt old.clock c.clock
      (claimHistories decode ((rebuildCut hash split fuel c).log ++ batch)) ↔
    validRange (some q.lower) (some q.upper) old.systemAt old.clock c.clock
      (claimHistories decode (c.log ++ batch)) := by
  obtain ⟨ids, histories⟩ := rebuild_inputs hash split fuel c batch
  simp only [claimHistories, ids, histories]

theorem rebuild_observations (hash : Nat → Nat → Bucket) (split : Nat → List IndexEntry → Bool)
    (fuel : Nat) (c : GuardCut) (batch : List IndexEntry) (q : OrderedGuard)
    (future : List GuardCut) (n : Nat) (endpoint : GuardCut) (left right : List GuardCut) :
    let a := { c with log := (rebuildCut hash split fuel c).log ++ batch }
    let b := { c with log := c.log ++ batch }
    admittedPages q (a :: future) = admittedPages q (b :: future) ∧
      heldPages q a n = heldPages q b n ∧
      validatePath q a endpoint left = validatePath q b endpoint right ∧
      validatePath q endpoint a left = validatePath q endpoint b right := by
  intro a b
  obtain ⟨ids, histories⟩ := rebuild_inputs hash split fuel c batch
  have routes (r : OrderedGuard) : route r a = route r b := by
    have hvis : visible r a = visible r b := by funext id key; rfl
    simp only [route, indexedRows, postings, hvis, a, b, ids, histories]
  have answers (r : OrderedGuard) : retainedAnswer r a = retainedAnswer r b := by
    unfold retainedAnswer
    rw [routes] <;> rfl
  refine ⟨fresh_pages q a b future (answers q), ?_,
    (retainedAnswer_iff q a b).mp (answers q) endpoint left right, ?_⟩
  · apply (heldPages_validate_iff q a b [] n).mpr
    induction n generalizing q with
    | zero => exact True.intro
    | succ n ih => exact ⟨(validatePath_answer_iff q a b []).mpr (answers q), fun r _ => ih r⟩
  · rw [validatePath_replay, validatePath_replay]
    unfold replayAnswer
    rw [routes] <;> rfl

open RTDB.Read.AlignedFrame

/-- Project one reached held page into a successful frame allocation.
The rebuilt page still needs a live share of that particular allocation
and current admission. A new allocation cannot inherit the old handle. -/
theorem rebuild_visit {Result : Type} (hash : Nat → Nat → Bucket)
    (split : Nat → List IndexEntry → Bool) (fuel : Nat) (c : GuardCut)
    (q : OrderedGuard) (n i : Nat) (project : List (Hit × Nat) → List Row)
    (answer : Nat × List (Hit × Nat) × Bool) (issued : (heldPages q c n)[i]? = some answer)
    (allocation admission base : Nat) (aligned : base % 8 = 0) (fits : Fits (project answer.2.1))
    (events : List (Nat × RTDB.Read.AlignedFrame.Lease.Event)) (handle : Nat × Nat)
    (permit : Option Nat) (visit : List Row → Option Result) :
    (heldPages q (rebuildCut hash split fuel c) n)[i]?.bind (fun page =>
      (Lease.access ⟨allocation, admission, base, encode (project page.2.1)⟩ events handle permit).bind visit) =
    if handle.1 = allocation ∧ handle.2 ∈ (Lease.run allocation Lease.initial events).live ∧
        permit = some admission then visit (project answer.2.1) else none := by
  have same : heldPages q (rebuildCut hash split fuel c) n = heldPages q c n := by
    simpa only [List.append_nil, rebuildCut] using
      (rebuild_observations hash split fuel c [] q [] n c [] []).2.1
  rw [same, issued, Option.bind_some]
  exact RTDB.Read.AlignedFrame.Lease.access_project _ _ _ _ _ _ _ _ aligned fits

/-- Equal multisets of raw operations are insufficient even at a fixed
cut, with the same IID, system position, valid interval and scope. -/
theorem same_stamp_swap :
    let put : IndexEntry := (1, ⟨2, ⟨0, 1⟩, .put 10⟩)
    let del : IndexEntry := (1, ⟨2, ⟨0, 1⟩, .delete⟩)
    let a := { inserted with log := [put, del] }
    let b := { inserted with log := [del, put] }
    a.log.Perm b.log ∧ validate (threshold 10) a b = some false := by
  dsimp only
  exact ⟨List.Perm.swap _ _ _, by decide_cbv⟩

/-- Traversal changes from 1,3 to 3,1. Appending IID 2 to both layouts
preserves the new held answer, while substituting the old cut fails. -/
theorem split_tie :
    let q := { threshold 10 with limit := 1 }
    let old := appendTie inserted 3
    let now := appendTie old 2
    let hash := fun (id _ : Nat) => if id = 3 then Bucket.zero else Bucket.one
    let swapped := rebuildCut hash (fun _ _ => true) 1 old
    (swapped.log.map Prod.fst = [3, 1] ∧ old.log.map Prod.fst = [1, 3]) ∧
      heldPages q (appendTie swapped 2) 2 = heldPages q now 2 ∧
      validate q old now = some true ∧ heldPages q old 2 ≠ heldPages q now 2 ∧
      ¬ validRange (some q.lower) (some q.upper) old.systemAt old.clock now.clock
        (singlePutHistories now) := by
  intro q old now hash swapped
  refine ⟨⟨rfl, rfl⟩, ?_, conservative_tie_conflict.1, (tied_pages []).2.2.1,
    conservative_tie_conflict.2.2⟩
  exact (rebuild_observations hash (fun _ _ => true) 1 { now with log := old.log }
    [(2, ⟨old.systemAt + 1, ⟨0, 1⟩, .put 10⟩)] q [] 2 now [] []).2.1

open RTDB.Repr.Layout.MemoryTrie (insertBatches batched_rows_match_history)
open RTDB.Repr.Layout.OrderedRead (Order)

/-- In contrast to raw operations in same_stamp_swap, these are complete
resolved positions at one admitted ranking generation. Rebuild once or
insert in batches under another partition. Neither implementation may
drop duplicate contenders before the boundary check. -/
theorem rebuild_ranked {α : Type} (order : Order α) (image cursor : α → Nat)
    (base side limit bytes : Nat) (after : Option α)
    (wire : List α × Option α → List UInt8) (cap : Nat)
    (first second : α → Nat → Bucket) (split other : Nat → List α → Bool)
    (depth height : Nat) (batches : List (List α)) :
    let built := rebuild first split 0 depth batches.flatten
    let updated := insertBatches second other height 0 (.leaf []) batches
    let deliver := fun tree => encodedPage wire cap (checkedRanked order image cursor
      base side limit bytes (afterPosition order after (contents tree)))
    deliver built = deliver updated := by
  intro built updated deliver
  have left : (contents built).Perm batches.flatten :=
    rebuild_preserves_rows first split 0 depth batches.flatten
  have right : (contents updated).Perm batches.flatten := by
    simpa only [updated, contents, List.nil_append] using
      batched_rows_match_history second other height 0 batches (.leaf [])
  exact congrArg (encodedPage wire cap) (ranked_permutation order image cursor
    base side limit bytes after _ _ (left.trans right.symm))

#print axioms rebuild_ranked
#print axioms rebuild_history
#print axioms rebuild_inputs
#print axioms rebuild_claim
#print axioms rebuild_observations
#print axioms rebuild_visit
#print axioms same_stamp_swap
#print axioms split_tie
#print axioms disjoint_pages
#print axioms fresh_pages
#print axioms validatePath_answer_iff
#print axioms heldPages_validate_iff
#print axioms protected_history_pages
#print axioms tied_pages
#print axioms quiet_first_frontier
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
