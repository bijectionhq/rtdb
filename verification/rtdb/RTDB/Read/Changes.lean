import Std
import RTDB.Read.EraseNotice
import RTDB.Read.EraseRepair

namespace RTDB.Read.Changes

structure Basis where
  cut : Nat
  seen : Nat
  deriving DecidableEq, Repr

inductive Refusal
  | cursorExpired
  | regressed
  | incompleteHistory
  | withheld
  deriving DecidableEq, Repr

structure GroupAdmission where
  visible : Bool
  withheld : Bool
  latestErasure : Option Nat

def groupVisible (basis : Basis) (atPosition : Nat) (admission : GroupAdmission) :
    Except Refusal Bool :=
  if !admission.visible then .ok false
  else if admission.withheld then .error .withheld
  else match admission.latestErasure with
    | some erasure =>
      if erasure ≤ basis.seen then .ok (decide (erasure ≤ atPosition))
      else .ok true
    | none => .ok true

def segment (entries : List (Option (List G))) (trimmedThrough after through : Nat) :=
  ((entries.drop (after - trimmedThrough)).take (through - after)).zipIdx (after + 1)

def projectBatches (basis : Basis) (classifyGroup : Basis → G → GroupAdmission)
    (seg : List (Option (List G) × Nat)) : Except Refusal (List (Nat × List G)) :=
  seg.filterMapM fun
    | (none, _) => pure none
    | (some groups, atPosition) => do
      let visible ← groups.filterM (fun group => groupVisible basis atPosition (classifyGroup basis group))
      pure (if visible.isEmpty then none else some (atPosition, visible))

def admitWindow (trimmedThrough historyFloor entryCount after through seen : Nat) : Except Refusal Basis :=
  if after < max trimmedThrough historyFloor then .error .cursorExpired
  else if through < after ∨ seen < through then .error .regressed
  else if entryCount ≠ seen - trimmedThrough then .error .incompleteHistory
  else .ok ⟨through, seen⟩

def changes (entries : List (Option (List G))) (trimmedThrough historyFloor after through seen : Nat)
    (classifyGroup : Basis → G → GroupAdmission) : Except Refusal (Basis × List (Nat × List G)) :=
  match admitWindow trimmedThrough historyFloor entries.length after through seen with
  | .error refusal => .error refusal
  | .ok basis =>
    (projectBatches basis classifyGroup (segment entries trimmedThrough after through)).map (fun batches => (basis, batches))

theorem cursor_expired_definite (entries : List (Option (List G)))
    (classifyGroup : Basis → G → GroupAdmission) (expired : after < max trimmedThrough historyFloor) :
    changes entries trimmedThrough historyFloor after through seen classifyGroup = .error .cursorExpired := by
  simp [changes, admitWindow, expired]

theorem changes_exact (entries : List (Option (List G))) (classifyGroup : Basis → G → GroupAdmission)
    (retained : max trimmedThrough historyFloor ≤ after) (ordered : after ≤ through)
    (applied : through ≤ seen) (complete : entries.length = seen - trimmedThrough) :
    changes entries trimmedThrough historyFloor after through seen classifyGroup =
      (projectBatches ⟨through, seen⟩ classifyGroup (segment entries trimmedThrough after through)).map
        (fun batches => (⟨through, seen⟩, batches)) := by
  simp [changes, admitWindow, Nat.not_lt_of_ge retained, Nat.not_lt_of_ge ordered,
    Nat.not_lt_of_ge applied, complete]

theorem changes_erasure_basis (basis : Basis) (atPosition erasure : Nat)
    (inPage : atPosition ≤ basis.cut) (afterCut : basis.cut < erasure) (withinSeen : erasure ≤ basis.seen) :
    groupVisible basis atPosition ⟨true, false, some erasure⟩ = .ok false := by
  have covered := Nat.lt_of_le_of_lt inPage afterCut
  simp [groupVisible, withinSeen, Nat.not_le_of_lt covered]

theorem pre_erase_groups_elided (basis : Basis) (atPosition erasure : Nat)
    (afterGroup : atPosition < erasure) (withinCut : erasure ≤ basis.cut) (applied : basis.cut ≤ basis.seen) :
    groupVisible basis atPosition ⟨true, false, some erasure⟩ = .ok false := by
  simp [groupVisible, Nat.le_trans withinCut applied, Nat.not_le_of_lt afterGroup]

def erasureMasks (atPosition seen : Nat) (erasure : Option Nat) (visible withheld : Bool) : Prop :=
  visible = true ∧ withheld = false ∧
    groupVisible ⟨atPosition, seen⟩ atPosition ⟨visible, withheld, erasure⟩ = .ok false

theorem erasure_mask_independent_of_page_end (cut anotherCut seen atPosition : Nat) (admission : GroupAdmission) :
    groupVisible ⟨cut, seen⟩ atPosition admission = groupVisible ⟨anotherCut, seen⟩ atPosition admission := rfl

structure KeyRange where
  start : List UInt8
  stop : Option (List UInt8)
  deriving DecidableEq, Repr

def before (left right : List UInt8) : Bool := compare left right == .lt

def contains (range : KeyRange) (key : List UInt8) : Bool :=
  !before key range.start && range.stop.all (before key)

def intersects (left right : KeyRange) : Bool :=
  left.stop.all (before right.start) && right.stop.all (before left.start)

inductive Touch
  | key (key : List UInt8)
  | erase (scope : KeyRange)
  deriving DecidableEq, Repr

def meets (range : KeyRange) : Touch → Bool
  | .key key => contains range key
  | .erase scope => intersects range scope

def touchAdmission (touch : Touch) (admission : GroupAdmission) : GroupAdmission :=
  match touch with
  | .key _ => admission
  | .erase _ => { admission with latestErasure := none }

theorem selected_erase_retains_scope (range scope : KeyRange)
    (overlap : intersects range scope = true) :
    meets range (.erase scope) = true := overlap

theorem erase_scope_uses_visibility_and_withholding (basis : Basis) (atPosition : Nat)
    (scope : KeyRange) (admission : GroupAdmission) :
    groupVisible basis atPosition (touchAdmission (.erase scope) admission) =
      if !admission.visible then .ok false else if admission.withheld then .error .withheld else .ok true := by
  rfl

/-- What a selected erase owes the reader of the range it meets. It reaches the reader
(`selected_erase_retains_scope`); a reader holding a slice the erase removed is shown the erase or
ended, never passed over (`EraseNotice.a_holder_is_told`, given the batch names the label of every
removed slice, `rtdb_changes::changes::erase_notice`, Verus area `erase_notice`); and the marker with
the repair of every surviving slice leaves a follower holding what a fresh read at the same cut shows
(`EraseRepair.follower_equals_fresh_read`, `rtdb_changes::changes::after_erase`, Verus area
`after_erase`). -/
theorem selected_erase_tells_its_holders_and_rebuilds {L V : Type} (range scope : KeyRange)
    (overlap : intersects range scope = true)
    (labels : L → Bool) (removed names : L → Prop) (mayRead reads named : Bool)
    (covers : ∀ l, removed l → names l) (answer : mayRead = false → ∀ l, names l → labels l = false)
    (holds : ∃ l, removed l ∧ labels l = true) (history : List (EraseRepair.Edit V)) :
    meets range (.erase scope) = true ∧
      EraseNotice.notice reads mayRead false named ≠ .passed ∧
      EraseRepair.follow EraseRepair.cleared (EraseRepair.repair [] history) = EraseRepair.shown history :=
  ⟨selected_erase_retains_scope range scope overlap,
    EraseNotice.a_holder_is_told labels removed names mayRead reads named covers answer holds,
    EraseRepair.follower_equals_fresh_read history⟩

/-- A reader whose range meets no label the erase names is told nothing
(`EraseNotice.a_stranger_learns_nothing`), so a selected erase leaks no row a reader could not read. -/
theorem selected_erase_tells_a_stranger_nothing {L : Type} (labels : L → Bool) (names : L → Prop)
    (mayRead startsEmpty named : Bool) (answer : mayRead = true → ∃ l, names l ∧ labels l = true)
    (stranger : ∀ l, names l → labels l = false) :
    EraseNotice.notice false mayRead startsEmpty named = .passed :=
  EraseNotice.a_stranger_learns_nothing labels names mayRead startsEmpty named answer stranger

def firstTouch : List (Nat × List G) → Option (Nat × List G)
  | [] => none
  | (_, []) :: rest => firstTouch rest
  | (atPosition, group :: groups) :: _ => some (atPosition, group :: groups)

theorem first_touch_exact (batches : List (Nat × List G)) (found : Nat × List G)
    (observed : firstTouch batches = some found) :
    ∃ earlier later, batches = earlier ++ found :: later ∧
      (∀ group ∈ earlier, group.2 = []) ∧ found.2 ≠ [] := by
  induction batches with
  | nil => contradiction
  | cons batch rest ih =>
    obtain ⟨position, groups⟩ := batch
    cases groups with
    | nil =>
      have tail : firstTouch rest = some found := by simpa [firstTouch] using observed
      obtain ⟨earlier, later, order, empty, nonempty⟩ := ih tail
      refine ⟨(position, []) :: earlier, later, by simpa using congrArg (List.cons (position, [])) order, ?_, nonempty⟩
      intro group member
      rcases List.mem_cons.1 member with same | prior
      · simp [same]
      · exact empty group prior
    | cons group groups =>
      simp [firstTouch] at observed
      subst found
      exact ⟨[], rest, rfl, by simp, by simp⟩

def shouldWait (touches complete timeRemaining : Bool) : Bool :=
  !touches && !complete && timeRemaining

theorem waiting_requires_an_open_untouched_interval (touches complete timeRemaining : Bool) :
    shouldWait touches complete timeRemaining = true ↔
      touches = false ∧ complete = false ∧ timeRemaining = true := by
  cases touches <;> cases complete <;> cases timeRemaining <;> decide

/-- Each slot counts contributions to one applied posting, including multiple
owners of the same place. Row and judgment contributions detach separately. -/
def postingCount (owners : List Nat) (slot : Nat) : Nat :=
  (owners.filter (· == slot)).length

theorem withdraw_posting (left right : List Nat) (removed slot : Nat) :
    postingCount (left ++ [removed] ++ right) slot - (if removed = slot then 1 else 0) =
      postingCount (left ++ right) slot := by
  by_cases same : removed = slot
  · subst removed
    simp [postingCount, List.filter_append] <;> omega
  · simp [postingCount, List.filter_append, same]

theorem shared_posting_survives (slot : Nat) :
    postingCount [slot, slot] slot - 1 = 1 := by
  simp [postingCount]

/-- Candidate projection precedes label admission. A metadata-only edit
may be the sole reason to consult the scoped delivery judge. -/
theorem applied_candidates (rows series : List Nat) (place : Nat) :
    place ∈ rows ++ series ↔ place ∈ rows ∨ place ∈ series := List.mem_append

theorem series_only_retraction (place : Nat) :
    place ∉ ([] : List Nat) ∧ place ∈ ([] : List Nat) ++ [place] := by simp

/-- Each row owner contributes independently, even when the scope or place
is shared. The order here is the feed's interest order. -/
theorem ranged_withdrawal (left right : List Nat) (owner : Nat) (explicit : Nat → Bool) :
    (left ++ owner :: right).filter explicit =
      left.filter explicit ++ (if explicit owner then [owner] else []) ++ right.filter explicit := by
  cases h : explicit owner <;> simp [List.filter_append, h]

/-- The non-folding stamp used by the hosted judge. A missing keeper
answer leaves the ordered cut intact. -/
def judgmentStamp (ordered : Int) : Option Int → Int
  | none => ordered
  | some lower => max lower ordered

theorem deadline_selection (ordered premise : Int) (lower : Option Int) :
    premise ≤ judgmentStamp ordered lower ↔
      premise ≤ ordered ∨ ∃ bound, lower = some bound ∧ premise ≤ bound := by
  cases lower with
  | none => simp [judgmentStamp]
  | some bound => simp [judgmentStamp] <;> omega

/-- The first entry in the premise index suffices for the applied wait.
The row cursor and the node wake need not have advanced. -/
theorem ordered_wake (ordered first : Int) (rest : List Int)
    (earliest : ∀ p ∈ rest, first ≤ p) :
    first ≤ ordered ↔ ∃ p ∈ first :: rest, p ≤ judgmentStamp ordered none := by
  constructor
  · intro h
    exact ⟨first, by simp, h⟩
  · rintro ⟨p, member, due⟩
    rcases List.mem_cons.mp member with same | tail
    · subst p
      exact due
    · exact Int.le_trans (earliest p tail) due

theorem deadline_without_touch :
    judgmentStamp 9 none < 10 ∧ 10 ≤ judgmentStamp 10 none := by decide

/-- The projection before lineage hashing. Repeated addresses contribute one
posting per registration, including an epoch without a matching term. -/
def watchPlaces (ranges partitions epochs registry : List Nat) : List Nat :=
  (ranges ++ partitions ++ epochs ++ registry).eraseDups

theorem watch_places_exact (ranges partitions epochs registry : List Nat) (p : Nat) :
    p ∈ watchPlaces ranges partitions epochs registry ↔
      p ∈ ranges ∨ p ∈ partitions ∨ p ∈ epochs ∨ p ∈ registry := by
  simp [watchPlaces, List.mem_eraseDups]

theorem empty_hits_keep_corpus :
    2 ∉ ([1] : List Nat) ∧ 2 ∈ watchPlaces [1] [1, 2] [2] [] := by decide

/-- An unanswered keeper call and an unasked page have the same judgment
stamp but different scheduling obligations. All times are microseconds. -/
inductive Round
  | unasked
  | silent
  | answered (lower : Int)

def Round.floor : Round → Option Int
  | .answered lower => some lower
  | .unasked | .silent => none

def nextWake (wall premise : Int) (prior : Option (Int × Int)) (round : Round) : Int :=
  let scheduled := prior.bind fun old => if old.1 = premise then some old.2 else none
  match round with
  | .unasked => scheduled.getD wall
  | .silent =>
    match scheduled with
    | some wake => if wall < wake then wake else wall + 1000000
    | none => wall + 1000000
  | .answered lower => max (-9223372036854775808) (min 9223372036854775807 (wall + premise - lower))

theorem quiet_page_preserves_wake (wall premise wake : Int) :
    nextWake wall premise (some (premise, wake)) .unasked = wake := by
  simp [nextWake]

theorem due_silence_retries (wall premise wake ordered : Int) (due : wake ≤ wall)
    (early : ordered < premise) :
    nextWake wall premise (some (premise, wake)) .silent = wall + 1000000 ∧
    judgmentStamp ordered Round.silent.floor < premise := by
  simp [nextWake, Round.floor, judgmentStamp, early, Int.not_lt.mpr due]

theorem new_premise_requests_round (wall premise : Int) :
    nextWake wall premise none .unasked = wall := rfl

theorem calibrated_wake (wall premise lower : Int)
    (fitsLo : -9223372036854775808 ≤ wall + premise - lower)
    (fitsHi : wall + premise - lower ≤ 9223372036854775807) :
    nextWake wall premise none (.answered lower) - wall = premise - lower := by
  simp only [nextWake, Int.min_eq_right fitsHi, Int.max_eq_right fitsLo]
  omega

/-- The time-only branch after successful replay of a retained interval
with no earlier conflict. A regressed head cannot discharge a partial page. -/
def expiryObservation (afterPosition head : Nat) (ordered premise : Int) (round : Round) :
    Except Refusal (Option Nat) :=
  if head < afterPosition then .error .incompleteHistory
  else if premise ≤ judgmentStamp ordered round.floor then .ok (some head) else .ok none

theorem no_write_invalidation (position : Nat) (ordered lower premise : Int)
    (early : ordered < premise) (due : premise ≤ lower) :
    expiryObservation position position ordered premise .silent = .ok none ∧
    expiryObservation position position ordered premise (.answered lower) = .ok (some position) := by
  have reached : premise ≤ judgmentStamp ordered (some lower) :=
    (deadline_selection ordered premise (some lower)).2 (.inr ⟨lower, rfl, due⟩)
  have waiting : ¬ premise ≤ judgmentStamp ordered none := Int.not_le.mpr early
  simp [expiryObservation, Round.floor, reached, waiting]

theorem regressed_witness_refuses (afterPosition head : Nat) (ordered premise : Int)
    (round : Round) (regressed : head < afterPosition) :
    expiryObservation afterPosition head ordered premise round = .error .incompleteHistory := by
  simp [expiryObservation, regressed]

/-- The Store interest hub withdraws the registration before inspecting
the cause. A cause at the basis resets instead of fabricating progress. -/
inductive WatchWake
  | none
  | reset
  | touched (position : Nat)

def observeExpiry (basis : Nat) : Except Refusal (Option Nat) → Except Refusal WatchWake
  | .error refusal => .error refusal
  | .ok none => .ok .none
  | .ok (some cause) => if cause ≤ basis then .ok .reset else .ok (.touched cause)

theorem same_position_reset (basis : Nat) (ordered lower premise : Int)
    (early : ordered < premise) (due : premise ≤ lower) :
    observeExpiry basis (expiryObservation basis basis ordered premise .silent) = .ok .none ∧
    observeExpiry basis (expiryObservation basis basis ordered premise (.answered lower)) = .ok .reset := by
  obtain ⟨waiting, reached⟩ := no_write_invalidation basis ordered lower premise early due
  simp [waiting, reached, observeExpiry]

/-- Selection for one table and place after a complete activity window.
A router posting contributes only on behalf of its own registration. -/
def posted (data router : Bool) (depends : Nat → Bool) (owners : List Nat) : List Nat :=
  owners.filter fun id => data || (router && depends id)

theorem router_candidates (owners : List Nat) (depends : Nat → Bool) (id : Nat) :
    id ∈ posted false true depends owners ↔ id ∈ owners ∧ depends id = true := by
  simp [posted]

theorem correction_dominates_router (owners : List Nat) (depends : Nat → Bool) (router : Bool) :
    posted true router depends owners = owners := by
  simp [posted]

theorem router_only_distinguishes_equal_pages :
    posted false true (· == 2) [1, 2] = [2] ∧ posted true true (· == 2) [1, 2] = [1, 2] := by
  decide

theorem partial_delivery_excludes_last (last : Nat) (positive : 0 < last) :
    ∀ version : Nat, version ≤ last - 1 ↔ version < last := by
  intro version
  omega

/-- Once immediate witnesses are removed, the first pending cause
blocks every later cause, including ties on a partial version. -/
theorem pending_drain_prefix (position first later : Nat) (partialPage : Bool)
    (ordered : first ≤ later)
    (blocked : ¬ (position > first ∨ (position = first ∧ partialPage = false))) :
    ¬ (position > later ∨ (position = later ∧ partialPage = false)) := by
  cases partialPage <;> simp_all <;> omega

theorem pending_drain_horizon (position left right : Nat) :
    max left right ≤ position ↔ left ≤ position ∧ right ≤ position := by
  omega

/-! ### Page request limits

One rule sizes every page a read answers: answer rows, ranked hits, change groups and change bytes
(`rtdb_storage_encoding::request_limit::request_limit`, Verus area `request_limit`). A zero request asks for
the most a page may hold; any other request is cut to it. -/

def requestLimit (requested most : Nat) : Nat :=
  if requested = 0 then most else min requested most

/-- The page a limited request takes from what remains, in order. -/
def limitedPage (requested most : Nat) (items : List α) : List α :=
  items.take (requestLimit requested most)

theorem requestLimit_le_most (requested most : Nat) : requestLimit requested most ≤ most := by
  unfold requestLimit; split <;> omega

theorem requestLimit_le_requested (requested most : Nat) (asked : requested ≠ 0) :
    requestLimit requested most ≤ requested := by
  unfold requestLimit; split <;> omega

theorem requestLimit_exact (requested most : Nat) (asked : requested ≠ 0) (within : requested ≤ most) :
    requestLimit requested most = requested := by
  unfold requestLimit; split <;> omega

/-- A positive bound never sizes a page at zero, whatever was requested. -/
theorem requestLimit_pos (requested most : Nat) (positive : 0 < most) :
    0 < requestLimit requested most := by
  unfold requestLimit; split <;> omega

theorem limitedPage_prefix (requested most : Nat) (items : List α) :
    limitedPage requested most items <+: items :=
  List.take_prefix _ _

theorem limitedPage_length (requested most : Nat) (items : List α) :
    (limitedPage requested most items).length = min (requestLimit requested most) items.length := by
  simp [limitedPage]

/-- A paging reader advances: while items remain and the bound is positive, a page is never empty. -/
theorem limitedPage_progress (requested most : Nat) (items : List α) (positive : 0 < most)
    (remaining : items ≠ []) : limitedPage requested most items ≠ [] := by
  have sized := requestLimit_pos requested most positive
  intro empty
  rcases List.take_eq_nil_iff.mp empty with zero | none
  · omega
  · exact remaining none

/-! ### Admitted page requests

A protocol request that names its page size is admitted by the refusing form of the rule
(`rtdb_storage_encoding::request_limit::admitted_limit`, Verus area `request_limit`; adapter-services's route, armed and fired
deadline pages and the fence-rebuild census page): a zero request asks for the page's fallback, a request past the
bound is refused rather than cut, and any other request is answered exactly. -/

def admittedLimit (requested fallback most : Nat) : Option Nat :=
  if most < requested then none else if requested = 0 then some fallback else some requested

/-- A request is refused exactly when it exceeds the bound; nothing within the bound is refused. -/
theorem admittedLimit_refused_iff (requested fallback most : Nat) :
    admittedLimit requested fallback most = none ↔ most < requested := by
  unfold admittedLimit
  by_cases past : most < requested <;> by_cases zero : requested = 0 <;> simp [past, zero]

theorem admittedLimit_zero (fallback most : Nat) : admittedLimit 0 fallback most = some fallback := by
  simp [admittedLimit]

theorem admittedLimit_exact (requested fallback most : Nat) (asked : requested ≠ 0) (within : requested ≤ most) :
    admittedLimit requested fallback most = some requested := by
  have notPast : ¬ most < requested := by omega
  simp [admittedLimit, notPast, asked]

/-- With its fallback within the bound, an admitted page never exceeds the bound. -/
theorem admittedLimit_le_most (requested fallback most limit : Nat) (fits : fallback ≤ most)
    (admitted : admittedLimit requested fallback most = some limit) : limit ≤ most := by
  unfold admittedLimit at admitted
  by_cases past : most < requested <;> by_cases zero : requested = 0 <;> simp [past, zero] at admitted <;> omega

/-- When the fallback is the bound, admitting agrees with `requestLimit` on every request it does not refuse. -/
theorem admittedLimit_agrees (requested most : Nat) (within : requested ≤ most) :
    admittedLimit requested most most = some (requestLimit requested most) := by
  have notPast : ¬ most < requested := by omega
  unfold admittedLimit requestLimit
  by_cases zero : requested = 0 <;> simp [notPast, zero] <;> omega

/-- Control: the cutting rule never refuses, so it cannot stand in for admission past the bound. -/
theorem requestLimit_never_refuses_past_bound :
    admittedLimit 2 1 1 = none ∧ requestLimit 2 1 = 1 := by
  decide

/-! ### Ranked windows

A maintained ranked leg (spatial, vector, text and fused seeds, and `top_k`) keeps `limit + lookahead` hits and
reads one hit past them (`rtdb_storage_encoding::request_limit::ranked_window`, Verus area `request_limit`). The extra hit names
the unseen cutoff, and its presence alone tells whether more hits remain past the window. No smaller read tells:
a read of only the kept hits sees the same page whether the index holds exactly the window or more. The Rust takes
the sum once and refuses a window whose read leaves `usize`. -/

def rankedKept (limit lookahead : Nat) : Nat := limit + lookahead

def rankedRead (limit lookahead : Nat) : Nat := rankedKept limit lookahead + 1

/-- The read sees a hit past the window exactly when the ranked hits run past it. -/
theorem rankedRead_tells_more (limit lookahead : Nat) (hits : List α) :
    rankedKept limit lookahead < (hits.take (rankedRead limit lookahead)).length ↔
      rankedKept limit lookahead < hits.length := by
  simp only [rankedRead, List.length_take]
  omega

/-- The kept hits are the first hits the read sees, in rank order. -/
theorem rankedRead_keeps_a_prefix (limit lookahead : Nat) (hits : List α) :
    (hits.take (rankedRead limit lookahead)).take (rankedKept limit lookahead) =
      hits.take (rankedKept limit lookahead) := by
  simp only [rankedRead, List.take_take]
  congr 1
  omega

/-- Lower bound (control): a read of only the kept hits cannot tell an index holding exactly the window from one
holding one hit more. -/
theorem keptRead_cannot_tell (kept : Nat) (hit : α) :
    (List.replicate kept hit).take kept = (List.replicate (kept + 1) hit).take kept ∧
      (List.replicate kept hit).length ≠ (List.replicate (kept + 1) hit).length := by
  refine ⟨?_, by simp⟩
  rw [List.take_replicate, List.take_replicate]
  congr 1
  omega

/-! ### Answer egress

An answer stream may carry several delivery cutoffs (the relay's, each release's window, each grant's transport
deadline). It emits a byte only while it is open, before every cutoff and with every grant live. The stream keeps only
the earliest cutoff (`delivery/src/egress.rs` `EgressState::install`) and its gate compares the time with that
one (`delivery/src/egress/gate.rs` `admits_egress`, Verus area `retained_store_delivery`).
Keeping the earliest is exact. -/

/-- The cutoff a stream holds after installing `cutoffs`: the earliest, or none. -/
def heldCutoff : List Nat → Option Nat
  | [] => none
  | first :: rest => some (rest.foldl min first)

/-- A combined answer keeps the grants of both inputs, including repeated grants. -/
def joinedGrants {G : Type} (first second : List G) : List G := first ++ second

def carry {T G : Type} (value : T) (grants : List G) := (value, grants)

def clearedResult {T E G : Type} (answer : Except E T) (grants : List G) : Except E (T × List G) :=
  match answer with
  | .error error => .error error
  | .ok value => .ok (carry value grants)

theorem a_cleared_answer_retains_its_checks {T E G : Type} (answer : Except E T) (grants : List G)
    (value : T) (held : List G) :
    clearedResult answer grants = .ok (value, held) ↔ answer = .ok value ∧ grants = held := by
  cases answer <;> simp [clearedResult, carry]

#print axioms a_cleared_answer_retains_its_checks

theorem a_combined_answer_needs_both_grant_sets {G : Type}
    (live : G → Prop) (first second : List G) :
    (∀ g ∈ joinedGrants first second, live g) ↔ (∀ g ∈ first, live g) ∧ (∀ g ∈ second, live g) := by
  simp only [joinedGrants, List.mem_append]
  constructor
  · intro both
    exact ⟨fun g h => both g (.inl h), fun g h => both g (.inr h)⟩
  · rintro ⟨left, right⟩ g (h | h)
    · exact left g h
    · exact right g h

/-- What the gate admits from the held cutoff. -/
def heldAdmits (closed : Bool) (held : Option Nat) (grantsLive : Bool) (now : Nat) : Prop :=
  closed = false ∧ held.all (fun cutoff => decide (now < cutoff)) = true ∧ grantsLive = true

/-- What egress must satisfy: open, before every cutoff, every grant live. -/
def egressAllowed (closed : Bool) (cutoffs : List Nat) (grantsLive : Bool) (now : Nat) : Prop :=
  closed = false ∧ (∀ cutoff ∈ cutoffs, now < cutoff) ∧ grantsLive = true

/-- A forwarded release needs at least one authority window and a successful intersection. -/
def boundedRelay (windows : List Nat) (limited : Bool) : Prop :=
  windows ≠ [] ∧ limited = true

theorem a_relay_has_a_limiting_window (windows : List Nat) (limited : Bool) :
    boundedRelay windows limited ↔ (∃ limit, heldCutoff windows = some limit) ∧ limited = true := by
  cases windows <;> simp [boundedRelay, heldCutoff]

#print axioms a_relay_has_a_limiting_window

theorem before_earliest_iff (now : Nat) (rest : List Nat) :
    ∀ first, now < rest.foldl min first ↔ now < first ∧ ∀ cutoff ∈ rest, now < cutoff := by
  induction rest with
  | nil => intro first; simp
  | cons next rest ih =>
    intro first
    simp only [List.foldl_cons, ih, Nat.lt_min, List.forall_mem_cons, and_assoc]

/-- Keeping only the earliest cutoff decides egress exactly as every cutoff would. -/
theorem held_cutoff_exact (closed : Bool) (cutoffs : List Nat) (grantsLive : Bool) (now : Nat) :
    heldAdmits closed (heldCutoff cutoffs) grantsLive now ↔ egressAllowed closed cutoffs grantsLive now := by
  cases cutoffs with
  | nil => simp [heldAdmits, egressAllowed, heldCutoff]
  | cons first rest =>
    simp only [heldAdmits, egressAllowed, heldCutoff, Option.all_some, decide_eq_true_eq,
      before_earliest_iff, List.forall_mem_cons]

/-- Control: keeping the latest cutoff instead lets bytes out after an earlier one passed. -/
theorem latest_cutoff_leaks : 7 < 10 ∧ ¬ (∀ cutoff ∈ [5, 10], 7 < cutoff) := by
  decide

/-! ### Retractions seen at a cut

A time series block keeps cut-stamped retraction deltas, ascending by version (its decoder refuses any other order).
A read at `cut` applies every delta committed at or before it. Every `VersionedRetractions` operation
(`format/src/timeseries.rs`: mask, point check, delta recording, compaction, rewind) takes the deltas' prefix of length `seenAt cut` (`format/src/retraction_cut.rs` `seen_at`, Verus area
`retraction_cut`). On ascending versions that prefix is exactly the deltas at or before the cut. -/

/-- The number of leading versions at or before `cut`. -/
def seenAt (cut : Nat) : List Nat → Nat
  | [] => 0
  | v :: rest => if v ≤ cut then seenAt cut rest + 1 else 0

theorem none_seen_after (cut v : Nat) (late : cut < v) :
    ∀ rest : List Nat, (∀ w ∈ rest, v < w) → rest.filter (fun w => decide (w ≤ cut)) = []
  | [], _ => rfl
  | w :: ws, above => by
    have later : v < w := above w (by simp)
    have unseen : ¬ w ≤ cut := by omega
    have tail := none_seen_after cut v late ws (fun x member => above x (by simp [member]))
    simp [unseen, tail]

/-- On ascending versions, the prefix a read at `cut` takes is exactly the deltas committed at or before `cut`. -/
theorem seen_prefix_is_filter (cut : Nat) :
    ∀ versions : List Nat, versions.Pairwise (· < ·) →
      versions.take (seenAt cut versions) = versions.filter (fun v => decide (v ≤ cut))
  | [], _ => by simp [seenAt]
  | v :: rest, ascending => by
    have parts := List.pairwise_cons.mp ascending
    by_cases seen : v ≤ cut
    · have tail := seen_prefix_is_filter cut rest parts.2
      simp [seenAt, seen, tail]
    · have none := none_seen_after cut v (by omega) rest parts.1
      simp [seenAt, seen, none]

/-- Control: without ascending versions the prefix misses a delta the cut should see. -/
theorem seen_needs_ascending :
    ([2, 1] : List Nat).take (seenAt 1 [2, 1]) ≠ ([2, 1] : List Nat).filter (fun v => decide (v ≤ 1)) := by
  decide

/-- Control: reading a zero request as a zero-item page stalls a reader that still has items. -/
theorem zero_as_empty_stalls :
    ([1] : List Nat).take (if (0 : Nat) = 0 then 0 else min 0 5) = [] := by
  decide

end RTDB.Read.Changes
