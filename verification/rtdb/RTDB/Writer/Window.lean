import Std
import RTDB.Core.History.Time

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
Pass E-window: keeper-witnessed `not_before` admission (Pass E §3.2, RECONCILED.md lines 111, 115 and 243).

A write with `not_before = N` whose keepers' witnessed lower bound `lo` is below `N` is answered with the non-terminal
`rtdb/window-pending` reply, `retry_after = N − lo`; it takes no log position, stages nothing and receipts nothing.
Once `lo ≥ N` it decides normally and commits at `t = assign(predecessor, hi) ≥ hi ≥ lo ≥ N`. The receipt ledger is
read before the window: a matching durable receipt answers regardless of the window, and a different body under the
same key conflicts only against a durable receipt (a key still being decided is answered `pending`).

Production correspondence (`shells/window-pending.json`):
- `rust/crates/tx/src/time_window.rs`: `check_not_before` (`checkNotBefore`), `is_empty` (`Window.empty`), `window_pending`. The link
  area `window_opening` binds both rules to `time_window/opening.rs`, and `Window.expired` to `time_window/fit.rs`.
- `rust/crates/tx/src/decide.rs`: `Dispatched::NotYet`.
- `rust/crates/tx/src/transact/decide.rs`: `decide_request` (`decideRequest`): the ledger lookup, then the window
  check on `now` (the witnessed `lo`), skipped for an empty window that `decide_ops` refuses, then the decision at the
  grant's time.
- `rust/crates/writer/src/speculation.rs`: `SpeculativeHead::decide_kernel` and `stage_decided` (`stageDecided`):
  only a `Decided` dispatch is staged; `deciding` holds a key until its record is acknowledged (`pending`).
- `rust/crates/writer/src/pipeline.rs`: `Speculation::{grant_witnessed, take_grant}`: a grant takes nothing, and `take_grant` moves
  the next log position only for `Decision::Append` (`step`).
- `rust/crates/writer/src/pipeline/writer.rs`: `WriteView::{retry_receipt, write_witness}`, `Writes::{decide_one,
  decide_group}`: every seated write is witnessed, its `now` is the witness's `lo` and its grant the same witness's
  time; a group decides each request through the same step (`stepAll`).

Deadline judged at ordering (Pass E item 6, `DeadlineJudgedAtOrdering`, RTDB e91b742fc2): a write with a deadline
`before` is judged on its assigned time `t = assign(predecessor, hi)` (`decide_request`'s `decision_time`, the later of
`lo` and the grant's time, which is `t` for a well-formed witness). `t < before` commits and `t ≥ before` decides
`Refused(rtdb/window-expired)` (`decide_ops`, a caller error `decide_request` receipts), either way in one record at the
grant's own position. The sequencer issues one version per decision. Both outcomes
are `decidedReceipt`, staged by `step` at one position.

The assignment `assign` is `system_time::assign` over the witnessed upper bound with exhaustion elided (Pass E-assign,
`verification/verus/system_time/laws.rs`); times are integers.
-/

namespace RTDB.Writer.Window

/-- `rtdb_domain::time::TimeWindow`: the keepers' witnessed interval. -/
structure Witness where
  lo : Int
  hi : Int

/-- `Window`: an optional `not_before` and an optional deadline `before`. -/
structure Window where
  notBefore : Option Int
  before : Option Int

structure Request (Key Body : Type) where
  key : Key
  body : Body
  window : Window

/-- A receipt row: the request body it answers (its retry fingerprint), its system time, and whether it committed. -/
structure Receipt (Body : Type) where
  body : Body
  time : Int
  committed : Bool

/-- The writer's ledger and log: durable receipts, receipts staged and still being decided, the next log position and
the speculative predecessor's time. -/
structure State (Key Body : Type) where
  durable : Key → Option (Receipt Body)
  staged : Key → Option (Receipt Body)
  position : Nat
  predecessor : Option Int

/-- `Dispatched`, with the replay and the idempotency conflict of `decide_request` and the `pending_error` of a key
still being decided. Only `decided` carries something to stage. -/
inductive Dispatched (Body : Type) where
  | pending
  | answered (receipt : Receipt Body)
  | conflict
  | notYet (retryAfter : Int)
  | decided (receipt : Receipt Body)

/-- The number of log positions an answer takes. -/
def Dispatched.weight {Body : Type} : Dispatched Body → Nat
  | .decided _ => 1
  | _ => 0

variable {Key Body : Type} [DecidableEq Key] [DecidableEq Body]

/-- `system_time::assign` over the witnessed upper bound (the writer's witnessed grant): at least `hi`, strictly after the predecessor. -/
def assign (predecessor : Option Int) (hi : Int) : Int :=
  match predecessor with
  | none => hi
  | some p => if p < hi then hi else p + 1

theorem assign_ge_hi (predecessor : Option Int) (hi : Int) : hi ≤ assign predecessor hi := by
  cases predecessor with
  | none => simp [assign]
  | some p =>
    simp only [assign]
    split <;> omega

/-- `check_not_before`: `some (not_before − lo)` exactly when `lo < not_before`. -/
def checkNotBefore (notBefore : Option Int) (lo : Int) : Option Int :=
  match notBefore with
  | none => none
  | some n => if lo < n then some (n - lo) else none

/-- An empty window (`not_before ≥ before`), which `decide_ops` refuses as `rtdb/invalid-window`. -/
def Window.empty (window : Window) : Bool :=
  match window.notBefore, window.before with
  | some n, some b => decide (b ≤ n)
  | _, _ => false

/-- The deadline has passed at `t` (`rtdb/window-expired`). -/
def Window.expired (window : Window) (t : Int) : Bool :=
  match window.before with
  | some b => decide (b ≤ t)
  | none => false

/-- The window check of `decide_request`: skipped for an empty window, else `check_not_before` on the witnessed `lo`. -/
def pendingWindow (window : Window) (lo : Int) : Option Int :=
  if window.empty then none else checkNotBefore window.notBefore lo

/-- The receipt a decision records: at the grant's time `assign(predecessor, hi)`, committed unless refused. -/
def decidedReceipt (s : State Key Body) (r : Request Key Body) (w : Witness) : Receipt Body :=
  let t := assign s.predecessor w.hi
  { body := r.body, time := t, committed := !(r.window.empty || r.window.expired t) }

/-- `decide_request` behind `SpeculativeHead::decide_kernel`: the key being decided, then the ledger, then the window,
then the decision. -/
def decideRequest (s : State Key Body) (r : Request Key Body) (w : Witness) : Dispatched Body :=
  match s.staged r.key with
  | some _ => .pending
  | none =>
    match s.durable r.key with
    | some stored => if stored.body = r.body then .answered stored else .conflict
    | none =>
      match pendingWindow r.window w.lo with
      | some wait => .notYet wait
      | none => .decided (decidedReceipt s r w)

def update {V : Type} (f : Key → Option V) (k : Key) (v : Option V) : Key → Option V :=
  fun k' => if k' = k then v else f k'

/-- `SpeculativeHead::stage_decided`: takes a decided receipt only, at the next log position, as the new predecessor. -/
def stageDecided (s : State Key Body) (k : Key) (receipt : Receipt Body) : State Key Body :=
  { s with staged := update s.staged k (some receipt), position := s.position + 1, predecessor := some receipt.time }

/-- One decision and what it stages: `decide_kernel` stages only `Decided`, and `took` moves the log only for it. -/
def step (s : State Key Body) (r : Request Key Body) (w : Witness) : Dispatched Body × State Key Body :=
  match decideRequest s r w with
  | .decided receipt => (.decided receipt, stageDecided s r.key receipt)
  | other => (other, s)

/-- The acknowledgment of a staged record: its receipt becomes durable and the key stops being decided. -/
def acknowledge (s : State Key Body) (k : Key) : State Key Body :=
  match s.staged k with
  | none => s
  | some receipt => { s with durable := update s.durable k (some receipt), staged := update s.staged k none }

/-- `Writes::decide_group`: each request decided in submission order through the same step, at its own witness. -/
def stepAll (s : State Key Body) : List (Request Key Body × Witness) → List (Dispatched Body) × State Key Body
  | [] => ([], s)
  | item :: rest =>
    let here := step s item.1 item.2
    let later := stepAll here.2 rest
    (here.1 :: later.1, later.2)

def decidedCount : List (Dispatched Body) → Nat
  | [] => 0
  | d :: ds => d.weight + decidedCount ds

theorem pendingWindow_some {window : Window} {lo wait : Int} (h : pendingWindow window lo = some wait) :
    window.empty = false ∧ ∃ n, window.notBefore = some n ∧ lo < n ∧ wait = n - lo := by
  unfold pendingWindow at h
  cases hw : window.empty with
  | true => simp [hw] at h
  | false =>
    simp [hw] at h
    cases hn : window.notBefore with
    | none => simp [hn, checkNotBefore] at h
    | some n =>
      by_cases lower : lo < n
      · simp [hn, checkNotBefore, lower] at h
        refine ⟨rfl, n, rfl, lower, ?_⟩
        omega
      · simp [hn, checkNotBefore, lower] at h

theorem pendingWindow_none {window : Window} {lo : Int} (h : pendingWindow window lo = none)
    (hw : window.empty = false) (n : Int) (hn : window.notBefore = some n) : n ≤ lo := by
  unfold pendingWindow at h
  by_cases lower : lo < n
  · simp [hw, checkNotBefore, hn, lower] at h
  · omega

omit [DecidableEq Key] in
theorem decided_shape {s : State Key Body} {r : Request Key Body} {w : Witness} {receipt : Receipt Body}
    (h : decideRequest s r w = .decided receipt) :
    s.staged r.key = none ∧ s.durable r.key = none ∧ pendingWindow r.window w.lo = none ∧
      receipt = decidedReceipt s r w := by
  unfold decideRequest at h
  cases hs : s.staged r.key with
  | some _ => simp [hs] at h
  | none =>
    cases hd : s.durable r.key with
    | some stored => by_cases same : stored.body = r.body <;> simp [hs, hd, same] at h
    | none =>
      cases hp : pendingWindow r.window w.lo with
      | some wait => simp [hs, hd, hp] at h
      | none =>
        simp [hs, hd, hp] at h
        exact ⟨by simp [hs], by simp [hd], by simp [hp], by rw [h]⟩

/-! ## Laws -/

omit [DecidableEq Key] in
/-- `lo < not_before` with no receipt for the key answers `window-pending` with `retry_after = not_before − lo > 0`. -/
theorem a_lower_bound_before_not_before_is_window_pending (s : State Key Body) (r : Request Key Body) (w : Witness)
    (n : Int) (hs : s.staged r.key = none) (hd : s.durable r.key = none) (hw : r.window.empty = false)
    (hn : r.window.notBefore = some n) (lower : w.lo < n) :
    decideRequest s r w = .notYet (n - w.lo) ∧ 0 < n - w.lo := by
  have hp : pendingWindow r.window w.lo = some (n - w.lo) := by
    simp [pendingWindow, hw, checkNotBefore, hn, lower]
  refine ⟨?_, by omega⟩
  simp [decideRequest, hs, hd, hp]

omit [DecidableEq Key] in
/-- A witness straddling `not_before` (`lo < N ≤ hi`) is window-pending although the time it would assign is at least
`N`: the window is judged on the lower bound only. -/
theorem a_straddling_witness_is_window_pending (s : State Key Body) (r : Request Key Body) (w : Witness) (n : Int)
    (hs : s.staged r.key = none) (hd : s.durable r.key = none) (hw : r.window.empty = false)
    (hn : r.window.notBefore = some n) (lower : w.lo < n) (upper : n ≤ w.hi) :
    decideRequest s r w = .notYet (n - w.lo) ∧ n ≤ assign s.predecessor w.hi := by
  refine ⟨(a_lower_bound_before_not_before_is_window_pending s r w n hs hd hw hn lower).1, ?_⟩
  have := assign_ge_hi s.predecessor w.hi
  omega

omit [DecidableEq Key] in
/-- `window-pending` is answered only below `not_before`, only for a key with no receipt, with `retry_after = N − lo`. -/
theorem window_pending_only_below_not_before (s : State Key Body) (r : Request Key Body) (w : Witness) (wait : Int)
    (h : decideRequest s r w = .notYet wait) :
    s.staged r.key = none ∧ s.durable r.key = none ∧ r.window.empty = false ∧
      ∃ n, r.window.notBefore = some n ∧ w.lo < n ∧ wait = n - w.lo := by
  unfold decideRequest at h
  cases hs : s.staged r.key with
  | some _ => simp [hs] at h
  | none =>
    cases hd : s.durable r.key with
    | some stored => by_cases same : stored.body = r.body <;> simp [hs, hd, same] at h
    | none =>
      cases hp : pendingWindow r.window w.lo with
      | none => simp [hs, hd, hp] at h
      | some wait' =>
        simp [hs, hd, hp] at h
        obtain ⟨hw, n, hn, lower, hwait⟩ := pendingWindow_some hp
        exact ⟨by simp [hs], by simp [hd], hw, n, hn, lower, by omega⟩

omit [DecidableEq Key] in
/-- A committed write is never before `not_before`: it was admitted with `N ≤ lo`, and its time is `≥ hi ≥ lo`. -/
theorem a_committed_write_is_never_before_not_before (s : State Key Body) (r : Request Key Body) (w : Witness)
    (receipt : Receipt Body) (h : decideRequest s r w = .decided receipt) (committed : receipt.committed = true)
    (valid : w.lo ≤ w.hi) (n : Int) (hn : r.window.notBefore = some n) :
    n ≤ w.lo ∧ w.lo ≤ w.hi ∧ w.hi ≤ receipt.time ∧ n ≤ receipt.time := by
  obtain ⟨_, _, hp, hr⟩ := decided_shape h
  subst hr
  have hw : r.window.empty = false := by
    cases he : r.window.empty with
    | false => rfl
    | true => simp [decidedReceipt, he] at committed
  have hlo := pendingWindow_none hp hw n hn
  have hhi := assign_ge_hi s.predecessor w.hi
  have ht : (decidedReceipt s r w).time = assign s.predecessor w.hi := rfl
  exact ⟨hlo, valid, by omega, by omega⟩

omit [DecidableEq Key] in
/-- Commit requires the witnessed lower bound to have reached `not_before` (never the upper bound or another clock). -/
theorem a_commit_requires_the_lower_bound_at_not_before (s : State Key Body) (r : Request Key Body) (w : Witness)
    (receipt : Receipt Body) (h : decideRequest s r w = .decided receipt) (committed : receipt.committed = true)
    (n : Int) (hn : r.window.notBefore = some n) : n ≤ w.lo := by
  obtain ⟨_, _, hp, hr⟩ := decided_shape h
  subst hr
  have hw : r.window.empty = false := by
    cases he : r.window.empty with
    | false => rfl
    | true => simp [decidedReceipt, he] at committed
  exact pendingWindow_none hp hw n hn

/-- A window-pending answer stages nothing: the log position, both ledgers and the predecessor are unchanged. -/
theorem a_window_pending_answer_stages_nothing (s : State Key Body) (r : Request Key Body) (w : Witness) (wait : Int)
    (h : decideRequest s r w = .notYet wait) : step s r w = (.notYet wait, s) := by
  simp [step, h]

/-- Only a decided answer changes the writer's state, by staging it at the next position; every other answer leaves the
state as it was. -/
theorem only_a_decided_answer_changes_the_state (s : State Key Body) (r : Request Key Body) (w : Witness) :
    (∃ receipt, decideRequest s r w = .decided receipt ∧ step s r w = (.decided receipt, stageDecided s r.key receipt)) ∨
      ((decideRequest s r w).weight = 0 ∧ step s r w = (decideRequest s r w, s)) := by
  unfold step
  cases hd : decideRequest s r w with
  | decided receipt => exact Or.inl ⟨receipt, rfl, rfl⟩
  | pending => exact Or.inr ⟨rfl, rfl⟩
  | answered receipt => exact Or.inr ⟨rfl, rfl⟩
  | conflict => exact Or.inr ⟨rfl, rfl⟩
  | notYet wait => exact Or.inr ⟨rfl, rfl⟩

omit [DecidableEq Key] in
/-- The ledger lookup runs before the window: a matching durable receipt answers whatever the witness. -/
theorem a_durable_receipt_answers_before_the_window (s : State Key Body) (r : Request Key Body) (w : Witness)
    (stored : Receipt Body) (hs : s.staged r.key = none) (hd : s.durable r.key = some stored)
    (same : stored.body = r.body) : decideRequest s r w = .answered stored := by
  simp [decideRequest, hs, hd, same]

omit [DecidableEq Key] in
/-- A different body under the same key conflicts only against a durable receipt. -/
theorem a_different_body_conflicts_only_with_a_durable_receipt (s : State Key Body) (r : Request Key Body)
    (w : Witness) (h : decideRequest s r w = .conflict) :
    ∃ stored, s.durable r.key = some stored ∧ stored.body ≠ r.body := by
  unfold decideRequest at h
  cases hs : s.staged r.key with
  | some _ => simp [hs] at h
  | none =>
    cases hd : s.durable r.key with
    | none =>
      cases hp : pendingWindow r.window w.lo with
      | some _ => simp [hs, hd, hp] at h
      | none => simp [hs, hd, hp] at h
    | some stored =>
      by_cases same : stored.body = r.body
      · simp [hs, hd, same] at h
      · exact ⟨stored, by simp [hd], same⟩

omit [DecidableEq Key] in
/-- A key still being decided answers `pending`, never a conflict or a second decision. -/
theorem a_key_being_decided_is_pending (s : State Key Body) (r : Request Key Body) (w : Witness)
    (staged : Receipt Body) (hs : s.staged r.key = some staged) : decideRequest s r w = .pending := by
  simp [decideRequest, hs]

/-- Once acknowledged, a resubmission of the same body is answered from the durable receipt, whatever the window. -/
theorem an_acknowledged_retry_answers_its_receipt (s : State Key Body) (r : Request Key Body) (w w' : Witness)
    (receipt : Receipt Body) (h : decideRequest s r w = .decided receipt) :
    decideRequest (acknowledge (step s r w).2 r.key) r w' = .answered receipt := by
  have hb : receipt.body = r.body := by
    obtain ⟨_, _, _, hr⟩ := decided_shape h
    subst hr
    rfl
  have hstep : (step s r w).2 = stageDecided s r.key receipt := by
    simp [step, h]
  rw [hstep]
  simp [acknowledge, stageDecided, update, decideRequest, hb]

/-! ## Every standing write, heard or not -/

/-- The assigned time lies in the window. -/
def Window.Holds (window : Window) (t : Int) : Prop :=
  (∀ n, window.notBefore = some n → n ≤ t) ∧ ∀ b, window.before = some b → t < b

omit [DecidableEq Key] in
theorem a_committed_write_lies_in_its_window (s : State Key Body) (r : Request Key Body) (w : Witness)
    (receipt : Receipt Body) (h : decideRequest s r w = .decided receipt) (committed : receipt.committed = true)
    (valid : w.lo ≤ w.hi) : r.window.Holds receipt.time := by
  refine ⟨fun n hn => (a_committed_write_is_never_before_not_before s r w receipt h committed valid n hn).2.2.2,
    fun b hb => ?_⟩
  obtain ⟨_, _, _, hr⟩ := decided_shape h
  subst hr
  have early : r.window.expired (assign s.predecessor w.hi) = false := by
    cases late : r.window.expired (assign s.predecessor w.hi) with
    | false => rfl
    | true => simp [decidedReceipt, late] at committed
  simp only [Window.expired, hb, decide_eq_false_iff_not] at early
  show assign s.predecessor w.hi < b
  omega

/-- What can happen to the receipts of a writer: it decides a request, a staged record becomes durable, or a staged record
is lost with its writer. No event says whether a caller heard a reply, so what follows holds for each run of them. -/
inductive Event (Key Body : Type) where
  | decide (request : Request Key Body) (witness : Witness)
  | acknowledge (key : Key)
  | lose (key : Key)

def act (s : State Key Body) : Event Key Body → State Key Body
  | .decide r w => (step s r w).2
  | .acknowledge k => acknowledge s k
  | .lose k => { s with staged := update s.staged k none }

/-- The key has this receipt, durable or still staged. -/
def Stands (s : State Key Body) (k : Key) (receipt : Receipt Body) : Prop :=
  s.staged k = some receipt ∨ s.durable k = some receipt

/-- A receipt that stands after one event stood before it, or this event decided it. -/
theorem a_standing_receipt_was_decided (s : State Key Body) (e : Event Key Body) (k : Key) (receipt : Receipt Body)
    (stands : Stands (act s e) k receipt) :
    Stands s k receipt ∨ ∃ r w, e = .decide r w ∧ r.key = k ∧ decideRequest s r w = .decided receipt := by
  cases e with
  | decide r w =>
    rcases only_a_decided_answer_changes_the_state s r w with ⟨fresh, decided, same⟩ | ⟨_, same⟩
    · have after : act s (.decide r w) = stageDecided s r.key fresh := by simp only [act, same]
      rw [after] at stands
      rcases stands with staged | durable
      · by_cases here : k = r.key
        · subst here
          have one : fresh = receipt := by simpa [stageDecided, update] using staged
          subst one
          exact .inr ⟨r, w, rfl, rfl, decided⟩
        · exact .inl (.inl (by simpa [stageDecided, update, here] using staged))
      · exact .inl (.inr durable)
    · have after : act s (.decide r w) = s := by simp only [act, same]
      rw [after] at stands
      exact .inl stands
  | acknowledge j =>
    cases waiting : s.staged j with
    | none =>
      have after : act s (.acknowledge j) = s := by simp only [act, acknowledge, waiting]
      rw [after] at stands
      exact .inl stands
    | some settled =>
      have after : act s (.acknowledge j) =
          { s with durable := update s.durable j (some settled), staged := update s.staged j none } := by
        simp only [act, acknowledge, waiting]
      rw [after] at stands
      rcases stands with staged | durable
      · by_cases here : k = j
        · simp [update, here] at staged
        · exact .inl (.inl (by simpa [update, here] using staged))
      · by_cases here : k = j
        · have one : settled = receipt := by simpa [update, here] using durable
          exact .inl (.inl (by rw [here, waiting, one]))
        · exact .inl (.inr (by simpa [update, here] using durable))
  | lose j =>
    rcases stands with staged | durable
    · by_cases here : k = j
      · simp [act, update, here] at staged
      · exact .inl (.inl (by simpa [act, update, here] using staged))
    · exact .inl (.inr durable)

/-- **Every committed write that stands lies in the window that its own request was sent with**, whether or not its caller
heard the reply: it stood before the run, or a request of the run with its key and its body was judged against its window
at the time that the record has. -/
theorem every_standing_write_lies_in_the_window_it_was_sent_with (events : List (Event Key Body))
    (valid : ∀ r w, Event.decide r w ∈ events → w.lo ≤ w.hi) (s : State Key Body) (k : Key) (receipt : Receipt Body)
    (stands : Stands (events.foldl act s) k receipt) (committed : receipt.committed = true) :
    Stands s k receipt ∨ ∃ r w, Event.decide r w ∈ events ∧ r.key = k ∧ r.body = receipt.body ∧
      r.window.Holds receipt.time := by
  induction events generalizing s with
  | nil => exact .inl stands
  | cons e rest ih =>
    rcases ih (fun r w sent => valid r w (List.mem_cons_of_mem _ sent)) (act s e) stands with earlier | later
    · rcases a_standing_receipt_was_decided s e k receipt earlier with before | ⟨r, w, rfl, same, decided⟩
      · exact .inl before
      · have ordered := valid r w List.mem_cons_self
        have inside := a_committed_write_lies_in_its_window s r w receipt decided committed ordered
        obtain ⟨_, _, _, shape⟩ := decided_shape decided
        exact .inr ⟨r, w, List.mem_cons_self, same, by rw [shape]; rfl, inside⟩
    · obtain ⟨r, w, sent, rest⟩ := later
      exact .inr ⟨r, w, List.mem_cons_of_mem _ sent, rest⟩

/-- `decide_group` takes exactly one log position per decided answer; window-pending answers take none. -/
theorem a_group_takes_one_position_per_decided_answer (items : List (Request Key Body × Witness)) :
    ∀ s : State Key Body, (stepAll s items).2.position = s.position + decidedCount (stepAll s items).1 := by
  induction items with
  | nil =>
    intro s
    simp [stepAll, decidedCount]
  | cons item rest ih =>
    intro s
    have later := ih (step s item.1 item.2).2
    rcases only_a_decided_answer_changes_the_state s item.1 item.2 with ⟨receipt, _, hstep⟩ | ⟨hweight, hstep⟩
    · simp only [hstep] at later
      have hp : (stageDecided s item.1.key receipt).position = s.position + 1 := rfl
      simp only [stepAll, hstep, decidedCount, Dispatched.weight]
      omega
    · simp only [hstep] at later
      simp only [stepAll, hstep, decidedCount, hweight]
      omega

/-! ## The deadline, judged at ordering -/

/-- A decided write takes exactly one log position and stages exactly its receipt under its key, whatever its window:
no write reserves a second, terminal slot. -/
theorem a_decided_write_takes_one_position (s : State Key Body) (r : Request Key Body) (w : Witness)
    (receipt : Receipt Body) (h : decideRequest s r w = .decided receipt) :
    (step s r w).2.position = s.position + 1 ∧ (step s r w).2.staged r.key = some receipt := by
  simp [step, h, stageDecided, update]

/-- A write whose assigned time is before its deadline commits, at that time, in one record. -/
theorem a_timed_write_before_its_deadline_commits_in_one_record (s : State Key Body) (r : Request Key Body)
    (w : Witness) (receipt : Receipt Body) (b : Int) (h : decideRequest s r w = .decided receipt)
    (hw : r.window.empty = false) (hb : r.window.before = some b) (early : assign s.predecessor w.hi < b) :
    receipt.committed = true ∧ receipt.time = assign s.predecessor w.hi ∧ (step s r w).2.position = s.position + 1 := by
  have one := (a_decided_write_takes_one_position s r w receipt h).1
  obtain ⟨_, _, _, hr⟩ := decided_shape h
  subst hr
  have notLate : ¬ b ≤ assign s.predecessor w.hi := by omega
  refine ⟨?_, rfl, one⟩
  simp [decidedReceipt, hw, Window.expired, hb, notLate]

/-- A write whose assigned time is at or past its deadline is refused (`rtdb/window-expired`) in exactly one record:
the refusal takes one position, is staged as the key's receipt and, once acknowledged, answers every retry of the
request, so the request never takes a second record. The witnessed lower bound plays no part: a write whose `lo` is
before the deadline is refused all the same once its assigned time reaches it. -/
theorem a_timed_write_at_or_past_its_deadline_is_one_receipted_refusal (s : State Key Body) (r : Request Key Body)
    (w : Witness) (receipt : Receipt Body) (b : Int) (h : decideRequest s r w = .decided receipt)
    (hb : r.window.before = some b) (late : b ≤ assign s.predecessor w.hi) :
    receipt.committed = false ∧ receipt.time = assign s.predecessor w.hi ∧ receipt.body = r.body ∧
      (step s r w).2.position = s.position + 1 ∧ (step s r w).2.staged r.key = some receipt ∧
      ∀ w' : Witness, decideRequest (acknowledge (step s r w).2 r.key) r w' = .answered receipt := by
  have one := a_decided_write_takes_one_position s r w receipt h
  have retry := fun w' => an_acknowledged_retry_answers_its_receipt s r w w' receipt h
  obtain ⟨_, _, _, hr⟩ := decided_shape h
  subst hr
  refine ⟨?_, rfl, rfl, one.1, one.2, retry⟩
  simp [decidedReceipt, Window.expired, hb, late]

omit [DecidableEq Key] in
/-- Conversely, a decided write over a non-empty window is refused only when its assigned time has reached its
deadline. -/
theorem a_refused_write_is_past_its_deadline (s : State Key Body) (r : Request Key Body) (w : Witness)
    (receipt : Receipt Body) (h : decideRequest s r w = .decided receipt) (hw : r.window.empty = false)
    (refused : receipt.committed = false) : ∃ b, r.window.before = some b ∧ b ≤ receipt.time := by
  obtain ⟨_, _, _, hr⟩ := decided_shape h
  subst hr
  cases hb : r.window.before with
  | none => simp [decidedReceipt, hw, Window.expired, hb] at refused
  | some b =>
    by_cases late : b ≤ assign s.predecessor w.hi
    · exact ⟨b, rfl, late⟩
    · simp [decidedReceipt, hw, Window.expired, hb, late] at refused


/-! ## Controls

Each control is the decision with one guard ablated; the theorem exhibits the law it breaks. -/

namespace Controls

def emptyState : State Nat Nat :=
  { durable := fun _ => none, staged := fun _ => none, position := 0, predecessor := none }

def early : Request Nat Nat :=
  { key := 1, body := 7, window := { notBefore := some 5, before := none } }

/-- Mutation: `not_before` judged on the writer's wall clock instead of the witnessed lower bound. -/
def decideOnWallClock (wall : Int) (s : State Nat Nat) (r : Request Nat Nat) (w : Witness) : Dispatched Nat :=
  decideRequest s r { lo := wall, hi := w.hi }

/-- With the wall clock at 10 and the keepers' witness at `[0, 0]`, a write with `not_before = 5` commits at time 0. -/
theorem a_wall_clock_window_commits_before_not_before :
    decideOnWallClock 10 emptyState early { lo := 0, hi := 0 } = .decided { body := 7, time := 0, committed := true } ∧
      decideRequest emptyState early { lo := 0, hi := 0 } = .notYet 5 := by
  constructor <;>
    simp [decideOnWallClock, decideRequest, emptyState, early, pendingWindow, checkNotBefore, Window.empty,
      Window.expired, decidedReceipt, assign]

/-- Mutation: the upper bound `hi` opens the lower window end. -/
def decideOnUpperBound (s : State Nat Nat) (r : Request Nat Nat) (w : Witness) : Dispatched Nat :=
  decideRequest s r { lo := w.hi, hi := w.hi }

/-- A straddling witness `[0, 8]` commits a write with `not_before = 5` although its lower bound is below it. -/
theorem an_upper_bound_window_commits_a_straddling_witness :
    decideOnUpperBound emptyState early { lo := 0, hi := 8 } = .decided { body := 7, time := 8, committed := true } ∧
      decideRequest emptyState early { lo := 0, hi := 8 } = .notYet 5 := by
  constructor <;>
    simp [decideOnUpperBound, decideRequest, emptyState, early, pendingWindow, checkNotBefore, Window.empty,
      Window.expired, decidedReceipt, assign]

/-- Mutation: a window-pending answer takes a log position. -/
def stepTakingAPosition (s : State Nat Nat) (r : Request Nat Nat) (w : Witness) : Dispatched Nat × State Nat Nat :=
  match decideRequest s r w with
  | .decided receipt => (.decided receipt, stageDecided s r.key receipt)
  | .notYet wait => (.notYet wait, { s with position := s.position + 1 })
  | other => (other, s)

theorem a_window_pending_answer_that_takes_a_position_moves_the_log :
    (stepTakingAPosition emptyState early { lo := 0, hi := 8 }).2.position = 1 ∧
      (step emptyState early { lo := 0, hi := 8 }).2.position = 0 := by
  constructor <;>
    simp [stepTakingAPosition, step, decideRequest, emptyState, early, pendingWindow, checkNotBefore, Window.empty,
      Window.expired, decidedReceipt, assign]

/-- Mutation: the window is checked before the receipt ledger. -/
def decideWindowFirst (s : State Nat Nat) (r : Request Nat Nat) (w : Witness) : Dispatched Nat :=
  match pendingWindow r.window w.lo with
  | some wait => .notYet wait
  | none => decideRequest s r w

def answeredState : State Nat Nat :=
  { emptyState with durable := fun k => if k = 1 then some { body := 7, time := 3, committed := true } else none }

/-- A durable receipt of the same request is hidden behind a window-pending answer. -/
theorem a_window_checked_before_the_ledger_hides_a_durable_receipt :
    decideWindowFirst answeredState early { lo := 0, hi := 0 } = .notYet 5 ∧
      decideRequest answeredState early { lo := 0, hi := 0 } = .answered { body := 7, time := 3, committed := true } := by
  constructor <;>
    simp [decideWindowFirst, decideRequest, answeredState, emptyState, early, pendingWindow, checkNotBefore,
      Window.empty, Window.expired]

def timed : Request Nat Nat :=
  { key := 1, body := 7, window := { notBefore := none, before := some 5 } }

/-- Mutation: the deadline judged on the witnessed lower bound rather than on the assigned time. -/
def decidedReceiptOnLower (s : State Nat Nat) (r : Request Nat Nat) (w : Witness) : Receipt Nat :=
  { body := r.body, time := assign s.predecessor w.hi, committed := !(r.window.empty || r.window.expired w.lo) }

/-- With the witness `[0, 8]` and the deadline 5, the ablated judgement commits a write at time 8, past its deadline;
the write is refused at ordering. -/
theorem a_deadline_judged_on_the_lower_bound_commits_past_it :
    decidedReceiptOnLower emptyState timed { lo := 0, hi := 8 } = { body := 7, time := 8, committed := true } ∧
      decideRequest emptyState timed { lo := 0, hi := 8 } = .decided { body := 7, time := 8, committed := false } := by
  constructor <;>
    simp [decidedReceiptOnLower, decideRequest, emptyState, timed, pendingWindow, checkNotBefore, Window.empty,
      Window.expired, decidedReceipt, assign]

/-- Mutation: a timed write reserves a second, terminal slot (the deleted `grant_witnessed_timed`). -/
def stepWithTerminalSlot (s : State Nat Nat) (r : Request Nat Nat) (w : Witness) : Dispatched Nat × State Nat Nat :=
  match decideRequest s r w with
  | .decided receipt =>
    let staged := stageDecided s r.key receipt
    (.decided receipt, if r.window.before.isSome then { staged with position := staged.position + 1 } else staged)
  | other => (other, s)

theorem a_terminal_slot_takes_a_second_position :
    (stepWithTerminalSlot emptyState timed { lo := 0, hi := 0 }).2.position = 2 ∧
      (step emptyState timed { lo := 0, hi := 0 }).2.position = 1 := by
  constructor <;>
    simp [stepWithTerminalSlot, step, stageDecided, decideRequest, emptyState, timed, pendingWindow, checkNotBefore,
      Window.empty, Window.expired, decidedReceipt, assign]

/-- Mutation: a refused write is answered without a receipt, as a non-terminal reply would be. -/
def stepRefusingUnreceipted (s : State Nat Nat) (r : Request Nat Nat) (w : Witness) : Dispatched Nat × State Nat Nat :=
  match decideRequest s r w with
  | .decided receipt => if receipt.committed then (.decided receipt, stageDecided s r.key receipt) else (.decided receipt, s)
  | other => (other, s)

/-- Unreceipted, the expired write is decided again on its retry and takes a second record; receipted, the retry
answers the one refusal. -/
theorem an_unreceipted_refusal_takes_a_second_record :
    decideRequest (acknowledge (stepRefusingUnreceipted emptyState timed { lo := 0, hi := 8 }).2 1) timed
        { lo := 0, hi := 8 } = .decided { body := 7, time := 8, committed := false } ∧
      decideRequest (acknowledge (step emptyState timed { lo := 0, hi := 8 }).2 1) timed { lo := 0, hi := 8 } =
        .answered { body := 7, time := 8, committed := false } := by
  constructor <;>
    simp [stepRefusingUnreceipted, step, acknowledge, stageDecided, update, decideRequest, emptyState, timed,
      pendingWindow, checkNotBefore, Window.empty, Window.expired, decidedReceipt, assign]

end Controls

end RTDB.Writer.Window

namespace RTDB.Writer.Window.ClosedIntake

/-!
Event numbers identify occurrences in the writer trace, independently of keeper timestamps.
An arrival identifies one submission, including a retry of the same key.
A closure identifies one pass, including a refresh of exactly the same members.
The pass owns one Stamp subscription while reads prepare independently.
-/

structure Seat where
  epoch : Nat
  segment : Nat
  deriving DecidableEq

structure Intake where
  seat : Seat
  members : List Nat
  closed : Nat
  round : Nat
  sealedBefore : ∀ a ∈ members, a < closed

/-- The subscription retains its original closure even if its completion races a refresh.
The send event identifies the fresh challenge of the shared round. -/
structure Flight where
  seat : Seat
  closed : Nat
  joined : Nat
  sent : Nat
  completed : Nat
  packet : Nat

/-- The log boundary checks a distinct signed quorum against the segment and the
nonzero nonce of the send event, returning the interval derived from that packet.
Signature verification and challenge uniqueness are environmental premises. -/
abbrev Verify := Nat → Nat → Nat → Option Witness

structure Decision where
  current : Seat
  arrival : Nat
  prepared : Nat
  ordered : Nat

/-- Only the fresh path after a receipt miss needs evidence.
Neither completion has to wait for the other. -/
def consume (verify : Verify) (group : Intake) (f : Flight) (d : Decision) : Option Witness :=
  if d.arrival ∈ group.members ∧ f.closed = group.closed ∧
      f.seat = group.seat ∧ d.current = f.seat ∧
      group.closed < f.joined ∧ f.joined < f.sent ∧ f.sent < f.completed ∧
      f.completed ≤ d.ordered ∧ d.prepared ≤ d.ordered ∧ f.sent = group.round then
    verify f.seat.segment f.sent f.packet
  else none

variable {verify : Verify} {group : Intake} {f : Flight} {d : Decision} {w : Witness}

structure Consumed (verify : Verify) (group : Intake) (f : Flight) (d : Decision) (w : Witness) : Prop where
  member : d.arrival ∈ group.members
  fresh : d.arrival < f.joined
  unsent : f.joined < f.sent
  responded : f.sent < f.completed
  complete : f.completed ≤ d.ordered
  prepared : d.prepared ≤ d.ordered
  origin : f.closed = group.closed
  closed : group.closed < f.joined
  subscribed : f.seat = group.seat
  current : d.current = group.seat
  round : f.sent = group.round
  verified : verify d.current.segment f.sent f.packet = some w

theorem consumed_is_fresh (used : consume verify group f d = some w) :
    Consumed verify group f d w := by
  unfold consume at used
  split at used
  · rename_i valid
    obtain ⟨member, same, seat, current, closed, unsent, sent, done, ready, round⟩ := valid
    exact ⟨member, Nat.lt_trans (group.sealedBefore _ member) closed, unsent, sent, done,
      ready, same, closed, seat, current.trans seat, round, by simpa only [current] using used⟩
  · contradiction

/-- Every member of the sealed queue arrived before this round started.
This also covers the unprepared tail when the first ready prefix decides. -/
theorem round_covers_intake (used : consume verify group f d = some w) :
    ∀ a ∈ group.members, a < f.sent := by
  have evidence := consumed_is_fresh used
  intro a member
  exact Nat.lt_trans (Nat.lt_trans (group.sealedBefore a member) evidence.closed) evidence.unsent

theorem one_round_per_pass {g : Flight} {other : Decision} {v : Witness}
    (first : consume verify group f d = some w) (second : consume verify group g other = some v) :
    f.sent = g.sent := by
  exact (consumed_is_fresh first).round.trans (consumed_is_fresh second).round.symm

/-- Even an outstanding subscription whose send has yet to happen cannot be
transferred to the next pass. -/
theorem refresh_discards_flight {next : Intake} (origin : f.closed = group.closed)
    (refresh : group.closed < next.closed) :
    consume verify next f d = none := by
  have different : f.closed ≠ next.closed := by omega
  simp [consume, different]

/-- A new subscription after a previous decision cannot accept the same send. -/
theorem refresh_requires_new_round {next : Intake} {g : Flight} {later : Decision} {v : Witness}
    (first : consume verify group f d = some w) (refresh : d.ordered < next.closed)
    (second : consume verify next g later = some v) : f.sent < g.sent := by
  have earlier := consumed_is_fresh first
  have renewed := consumed_is_fresh second
  exact Nat.lt_trans (Nat.lt_of_lt_of_le earlier.responded earlier.complete)
    (Nat.lt_trans refresh (Nat.lt_trans renewed.closed renewed.unsent))

/-- Recompute the floor per member, including any census advance during preparation.
Only the upper input to the existing window model is raised. -/
def funded (sample : Witness) (census : Int) : Witness :=
  ⟨sample.lo, max (max census sample.hi) sample.lo⟩

/-- Connect the window model to the sequencer's checked observed assignment. -/
theorem checked_assignment (previous : Option Int) (floor : Int) :
    RTDB.Core.History.Time.assign none previous (.observed floor) =
      RTDB.Core.History.Time.finish (assign previous floor) := by
  cases previous with
  | none => rfl
  | some p =>
    change RTDB.Core.History.Time.finish (max floor (p + 1)) =
      RTDB.Core.History.Time.finish (if p < floor then floor else p + 1)
    congr 1
    split <;> omega

/-- A staged decision carries the time of its own grant.
As in `decidedReceipt`, the state supplies the latest speculative predecessor. -/
theorem fresh_decision {K B : Type} [DecidableEq B] {s : State K B} (requests : Nat → Request K B)
    {receipt : Receipt B} {census : Int}
    (used : consume verify group f d = some w)
    (decided : decideRequest s (requests d.arrival) (funded w census) = .decided receipt) :
    verify d.current.segment f.sent f.packet = some w ∧
    (∀ p, s.predecessor = some p → p < receipt.time) ∧
    w.hi ≤ receipt.time ∧ census ≤ receipt.time ∧
    (receipt.committed = true → ∀ n, (requests d.arrival).window.notBefore = some n → n ≤ w.lo) := by
  have shape := (decided_shape decided).2.2.2
  have floor := assign_ge_hi s.predecessor (funded w census).hi
  refine ⟨(consumed_is_fresh used).verified, ?_, ?_, ?_, a_commit_requires_the_lower_bound_at_not_before
    s (requests d.arrival) (funded w census) receipt decided⟩
  · intro p previous
    simp only [shape, decidedReceipt, previous, assign]
    split <;> omega
  · simp only [shape, decidedReceipt, funded] at floor ⊢
    omega
  · simp only [shape, decidedReceipt, funded] at floor ⊢
    omega

namespace Controls

def intake : Intake := ⟨⟨1, 2⟩, [1, 2], 3, 5, by simp <;> omega⟩
def flight : Flight := ⟨intake.seat, 3, 4, 5, 7, 42⟩
def order : Decision := ⟨intake.seat, 2, 6, 9⟩

def check : Verify := fun segment sent packet =>
  if segment = 2 ∧ sent = 5 ∧ packet = 42 then some ⟨0, 8⟩ else none

theorem either_completion_order :
    consume check intake flight order = some ⟨0, 8⟩ ∧
    consume check intake flight { order with prepared := 8 } = some ⟨0, 8⟩ :=
  ⟨rfl, rfl⟩

theorem reject_stale_or_incomplete :
    consume check intake { flight with joined := 5 } order = none ∧
    consume check intake { flight with packet := 43 } order = none ∧
    consume check intake { flight with completed := 10 } order = none ∧
    consume check intake flight { order with prepared := 10 } = none ∧
    consume check intake flight { order with arrival := 4 } = none ∧
    consume check intake flight { order with current := ⟨2, 2⟩ } = none ∧
    consume check intake flight { order with current := ⟨1, 3⟩ } = none :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- Dropping the closure check lets a completion from the old pass through
even when all original arrivals precede the send. -/
theorem late_response_does_not_survive_refresh :
    consume check intake flight order = some ⟨0, 8⟩ ∧
    consume check intake { flight with closed := 2 } order = none :=
  ⟨rfl, rfl⟩

theorem ignoring_the_challenge_accepts_a_different_packet :
    consume (fun _ _ _ => some ⟨0, 8⟩) intake { flight with packet := 43 } order = some ⟨0, 8⟩ ∧
    consume check intake { flight with packet := 43 } order = none :=
  ⟨rfl, rfl⟩

theorem census_never_opens_the_lower_window :
    decideRequest RTDB.Writer.Window.Controls.emptyState RTDB.Writer.Window.Controls.early (funded ⟨0, 8⟩ 12) = .notYet 5 ∧
    assign (some 2) (funded ⟨0, 8⟩ 4).hi = 8 ∧
    assign (some 3) (funded ⟨0, 8⟩ 12).hi = 12 ∧
    assign (some 12) (funded ⟨0, 8⟩ 12).hi = 13 :=
  ⟨rfl, rfl, rfl, rfl⟩

end Controls
end RTDB.Writer.Window.ClosedIntake
