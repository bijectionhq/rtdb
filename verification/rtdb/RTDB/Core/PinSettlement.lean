import Std
import Logkeeper.Settlement

set_option autoImplicit false

/-!
History pin settlement, refusal fence included (`spec/history.allium` `PinReceiptSettlement`, `PinRefusalFence`).

A history pin may name the request whose answer settles it (`rtdb_history::history_pin::PinSettling`). Armed on
refusal, a placement is freed when its request is refused and recorded (disarmed) when it applies; armed on commit, a
recorded pin is freed when its request applies and kept (disarmed) when it is refused (`settle_pin`).

Two events settle a request `r`:
- `decide r apply`: the writer orders a fresh attempt of `r` and folds its receipt (`transact::db_writer::stage`).
  `apply` is what the attempt's own decision would do. A fenced request is refused without a receipt: its effects never
  apply (`WriterCore::require_unfenced`).
- `refuse r`: the adapter fixed a refusal of `r` as definitely not applied (`effect_for` gives `NotApplied` for
  `Submit`), or the writer answered a refusal with no receipt. The register frees the refusal-armed pins of `r` and
  fences `r` until the latest expiry among them (`HistoryPinRequestRefused`, `Retention::refuse_request`). An ambiguous
  error (`MayHaveApplied`) has no event: the pin waits for a definite answer.

The danger is K1's own: a refusal answer is about one attempt, and a later retry of the same request may still apply.
If the register freed a placement on such an answer, the applying retry would leave its holder believing in a pin that
is gone. `freed_placement_never_recorded` shows the fence rules this out on every schedule: within the freed pin's own
bound, no later attempt of its request applies. Past that bound the pin would have left by its expiry anyway.
`unfenced_release_loses_a_placement` is the control: the same schedule with a release that does not fence (the answered
refusal's `HistoryPinReleased` of RTDB 6122922a5e) applies the retry and the holder's placement is gone.
-/

namespace RTDB.Core.PinSettlement

abbrev Name := Nat
abbrev Req := Nat
abbrev Time := Int

inductive SettlesOn where
  | refusal
  | commit
  deriving DecidableEq, Repr

structure Pin where
  name : Name
  settling : Option (Req × SettlesOn)
  expires : Time
  deriving DecidableEq, Repr

structure State where
  pins : List Pin
  /-- Refused requests and the instant their fence holds until. -/
  fences : List (Req × Time)
  /-- The folded keeper-witnessed lower bound on now. -/
  lo : Time
  /-- Recorded receipts by request, `true` when it applied. A retry of a recorded request replays its answer. -/
  receipts : List (Req × Bool)
  deriving Repr

def Pin.holds (lo : Time) (p : Pin) : Bool := decide (lo < p.expires)

/-- `rtdb_history::history_pin::settle_pin`. -/
def settlePin (r : Req) (committed : Bool) (p : Pin) : Option Pin :=
  match p.settling with
  | some (q, on) =>
    if q = r then
      match on, committed with
      | .refusal, false => none
      | .commit, true => none
      | _, _ => some { p with settling := none }
    else some p
  | none => some p

def settleAll (r : Req) (committed : Bool) (pins : List Pin) : List Pin := pins.filterMap (settlePin r committed)

/-- The live placements a refusal of `r` frees. -/
def placements (s : State) (r : Req) : List Pin :=
  s.pins.filter fun p => p.settling == some (r, .refusal) && p.holds s.lo

def fenced (s : State) (r : Req) : Bool := s.fences.any fun f => f.1 == r && decide (s.lo < f.2)

/-- The latest expiry among `ps`, from `t`. -/
def latest (t : Time) (ps : List Pin) : Time := ps.foldl (fun u p => max u p.expires) t

inductive Event where
  | place (p : Pin)
  | decide (r : Req) (apply : Bool)
  | refuse (r : Req)
  | clock (t : Time)
  deriving Repr

/-- `applied` and `refused` answer a fresh attempt; `replayed` answers a recorded request from its receipt, whose
folding settled the pins armed on it then. -/
inductive Answer where
  | applied
  | refused
  | replayed (applied : Bool)
  | none
  deriving DecidableEq, Repr

def step (s : State) : Event → State × Answer
  | .place p => ({ s with pins := p :: s.pins.filter (·.name ≠ p.name) }, .none)
  | .decide r apply =>
    match s.receipts.lookup r with
    | some b => (s, .replayed b)
    | none =>
      if apply && !fenced s r then ({ s with pins := settleAll r true s.pins, receipts := (r, true) :: s.receipts }, .applied)
      else if apply then (s, .refused)
      else ({ s with pins := settleAll r false s.pins, receipts := (r, false) :: s.receipts }, .refused)
  | .refuse r =>
    match placements s r with
    | [] => ({ s with pins := settleAll r false s.pins }, .refused)
    | p :: ps => ({ s with pins := settleAll r false s.pins, fences := (r, latest p.expires ps) :: s.fences }, .refused)
  | .clock t => ({ s with lo := max s.lo t }, .none)

def run (s : State) : List Event → State
  | [] => s
  | e :: es => run (step s e).1 es

/-! ## The fence persists, and the clock only rises -/

/-! ## The fence and the receipts persist, and the clock only rises -/

theorem step_lo (s : State) (e : Event) : s.lo ≤ (step s e).1.lo := by
  cases e with
  | clock t => exact Int.le_max_left _ _
  | _ => simp only [step]; repeat' split
         all_goals exact Int.le_refl _

theorem step_fences (s : State) (e : Event) (f : Req × Time) (h : f ∈ s.fences) : f ∈ (step s e).1.fences := by
  cases e with
  | refuse r =>
    simp only [step]
    split
    · exact h
    · exact List.mem_cons_of_mem _ h
  | _ => simp only [step]; repeat' split
         all_goals exact h

/-- A recorded answer is never rewritten: a request is decided fresh only while it has no receipt. -/
theorem step_receipt (s : State) (e : Event) (r : Req) (b : Bool) (h : s.receipts.lookup r = some b) :
    (step s e).1.receipts.lookup r = some b := by
  cases e with
  | decide q apply =>
    simp only [step]
    split
    · exact h
    · next none =>
      have ne : q ≠ r := fun eq => by rw [eq, h] at none; cases none
      split
      · simp [List.lookup, beq_false_of_ne (Ne.symm ne), h]
      · split
        · exact h
        · simp [List.lookup, beq_false_of_ne (Ne.symm ne), h]
  | refuse q => simp only [step]; split <;> exact h
  | _ => exact h

theorem run_fences (s : State) (es : List Event) (f : Req × Time) (h : f ∈ s.fences) : f ∈ (run s es).fences := by
  induction es generalizing s with
  | nil => exact h
  | cons e es ih => exact ih _ (step_fences s e f h)

theorem run_receipt (s : State) (es : List Event) (r : Req) (b : Bool) (h : s.receipts.lookup r = some b) :
    (run s es).receipts.lookup r = some b := by
  induction es generalizing s with
  | nil => exact h
  | cons e es ih => exact ih _ (step_receipt s e r b h)

theorem run_lo (s : State) (es : List Event) : s.lo ≤ (run s es).lo := by
  induction es generalizing s with
  | nil => exact Int.le_refl _
  | cons e es ih => exact Int.le_trans (step_lo s e) (ih _)

theorem fenced_of_mem {s : State} {r : Req} {u : Time} (h : (r, u) ∈ s.fences) (live : s.lo < u) : fenced s r = true := by
  simp only [fenced, List.any_eq_true, Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq]
  exact ⟨(r, u), h, rfl, live⟩

/-- A fenced request's attempt never applies fresh. -/
theorem fenced_never_applies {s : State} {r : Req} {apply : Bool} (h : fenced s r = true) :
    (step s (.decide r apply)).2 ≠ .applied := by
  simp only [step]
  split
  · intro e; cases e
  · simp only [h, Bool.not_true, Bool.and_false, Bool.false_eq_true, ↓reduceIte]
    split <;> (intro e; cases e)

/-- A request recorded refused is only ever replayed refused. -/
theorem recorded_never_applies {s : State} {r : Req} {apply : Bool} (h : s.receipts.lookup r = some false) :
    (step s (.decide r apply)).2 = .replayed false := by
  simp [step, h]

theorem latest_ge_init (t : Time) (ps : List Pin) : t ≤ latest t ps := by
  induction ps generalizing t with
  | nil => exact Int.le_refl _
  | cons q qs ih => exact Int.le_trans (Int.le_max_left _ _) (ih _)

theorem latest_ge (t : Time) (ps : List Pin) (p : Pin) (h : p ∈ ps) : p.expires ≤ latest t ps := by
  induction ps generalizing t with
  | nil => cases h
  | cons q qs ih =>
    rcases List.mem_cons.mp h with rfl | h
    · exact Int.le_trans (Int.le_max_right _ _) (latest_ge_init _ _)
    · exact ih _ h

/-- A refusal that frees a placement fences its request at least until that placement's own expiry. -/
theorem refuse_fences {s : State} {r : Req} {p : Pin} (freed : p ∈ placements s r) :
    ∃ u, p.expires ≤ u ∧ (r, u) ∈ (step s (.refuse r)).1.fences := by
  simp only [step]
  split
  · next none => rw [none] at freed; cases freed
  · next q qs eq =>
    refine ⟨latest q.expires qs, ?_, List.mem_cons_self⟩
    rw [eq] at freed
    rcases List.mem_cons.mp freed with rfl | h
    · exact latest_ge_init _ _
    · exact latest_ge _ _ _ h

theorem settleAll_frees (r : Req) (pins : List Pin) (p : Pin) (armed : p.settling = some (r, .refusal)) :
    p ∉ settleAll r false pins := by
  intro h
  obtain ⟨q, _, hq⟩ := List.mem_filterMap.mp h
  simp only [settlePin] at hq
  split at hq
  · split at hq
    · subst_vars
      split at hq
      · cases hq
      · cases hq
      · cases hq; simp_all
    · cases hq; simp_all
  · cases hq; simp_all

/-! ## Soundness: a freed placement is never recorded by a later applying retry -/

/-- On every schedule after a definite refusal freed the placement `p` of `r`, no attempt of `r` applies fresh while
`p` would still hold: the holder that placed `p` never sees `r` applied with `p` gone. -/
theorem freed_placement_never_recorded (s : State) (r : Req) (p : Pin) (freed : p ∈ placements s r)
    (post : List Event) (apply : Bool) (within : (run (step s (.refuse r)).1 post).lo < p.expires) :
    (step (run (step s (.refuse r)).1 post) (.decide r apply)).2 ≠ .applied := by
  obtain ⟨u, le, mem⟩ := refuse_fences freed
  exact fenced_never_applies (fenced_of_mem (run_fences _ post _ mem) (Int.lt_of_lt_of_le within le))

/-- The same for a placement freed by a recorded refusal: every later attempt replays the refusal. -/
theorem refused_receipt_never_recorded (s : State) (r : Req) (fresh : s.receipts.lookup r = none)
    (post : List Event) (apply : Bool) :
    (step (run (step s (.decide r false)).1 post) (.decide r apply)).2 = .replayed false := by
  apply recorded_never_applies
  apply run_receipt
  simp [step, fresh]

/-- A definite refusal frees every placement armed on it. -/
theorem refuse_frees (s : State) (r : Req) (p : Pin) (armed : p.settling = some (r, .refusal)) :
    p ∉ (step s (.refuse r)).1.pins := by
  simp only [step]
  split <;> exact settleAll_frees r s.pins p armed

/-- A fresh application records every placement armed on it: the holder's pin is held, disarmed. -/
theorem applied_records (s : State) (r : Req) (p : Pin) (armed : p.settling = some (r, .refusal)) (mem : p ∈ s.pins)
    (applied : (step s (.decide r true)).2 = .applied) :
    { p with settling := none } ∈ (step s (.decide r true)).1.pins := by
  have hr : s.receipts.lookup r = none := by
    cases h : s.receipts.lookup r with
    | none => rfl
    | some b => simp [step, h] at applied
  have hf : fenced s r = false := by
    cases h : fenced s r
    · rfl
    · exact absurd applied (fenced_never_applies h)
  simp only [step, hr, hf, Bool.not_false, Bool.and_self, ↓reduceIte]
  refine List.mem_filterMap.mpr ⟨p, mem, ?_⟩
  simp [settlePin, armed]

/-! ## Completeness: an unrecorded, unfenced request applies, and a refusal with nothing to free fences nothing -/

theorem unfenced_applies {s : State} {r : Req} (hr : s.receipts.lookup r = none) (h : fenced s r = false) :
    (step s (.decide r true)).2 = .applied := by
  simp [step, hr, h]

theorem refuse_without_placement_fences_nothing (s : State) (r : Req) (none : placements s r = []) :
    (step s (.refuse r)).1.fences = s.fences := by
  simp [step, none]

/-! ## The request's settlement is a `Logkeeper.Settlement` verdict

A request's receipt is its settlement: `pending` until a fresh attempt is folded, then `decided` whether it applied,
never rewritten (`step_receipt`). An `Answer` is one event's reply, not the request's verdict: `replayed b` re-reads the
decided `b`, and a definite refusal of one attempt (`refuse`) records nothing, so the request stays `pending`. The
refusal fence is what keeps that pending line from a later `decided true` that a freed placement's holder would never
see (`freed_placement_never_recorded`): without it, the request's history would be `decided false` then
`decided true`, which the order joins to `revoked`. -/

/-- The request's settlement in the shared order. -/
def State.verdict (s : State) (r : Req) : _root_.Logkeeper.Settlement.Verdict Bool :=
  match s.receipts.lookup r with
  | some b => .decided b
  | none => .pending

/-- No event lowers a request's settlement (`Settlement.Writer.lines_mono`); a decided request stays decided the same
way (`step_receipt`). -/
theorem verdict_mono (s : State) (e : Event) (r : Req) :
    _root_.Logkeeper.Settlement.Verdict.le (s.verdict r) ((step s e).1.verdict r) := by
  cases h : s.receipts.lookup r with
  | none =>
    simp only [State.verdict, h]
    exact _root_.Logkeeper.Settlement.Verdict.pending_le _
  | some b =>
    simp only [State.verdict, h, step_receipt s e r b h]
    exact _root_.Logkeeper.Settlement.Verdict.le_refl _

theorem run_verdict_mono (s : State) (es : List Event) (r : Req) :
    _root_.Logkeeper.Settlement.Verdict.le (s.verdict r) ((run s es).verdict r) := by
  induction es generalizing s with
  | nil => exact _root_.Logkeeper.Settlement.Verdict.le_refl _
  | cons e es ih => exact _root_.Logkeeper.Settlement.Verdict.le_trans (verdict_mono s e r) (ih _)

/-! ## Control: a release that does not fence loses the holder's placement -/

/-- RTDB 6122922a5e's answered refusal: it frees the refusal-armed pins of `r` and fences nothing. -/
def stepUnfenced (s : State) : Event → State × Answer
  | .refuse r => ({ s with pins := settleAll r false s.pins }, .refused)
  | e => step s e

def runUnfenced (s : State) : List Event → State × Answer
  | [] => (s, .none)
  | [e] => stepUnfenced s e
  | e :: es => runUnfenced (stepUnfenced s e).1 es

def placement : Pin := ⟨7, some (1, .refusal), 10⟩
def start : State := ⟨[], [], 0, []⟩
def lossy : List Event := [.place placement, .refuse 1, .decide 1 true]

/-- Unfenced: the retry applies and the placement it should have recorded is gone. -/
theorem unfenced_release_loses_a_placement :
    (runUnfenced start lossy).2 = .applied ∧ (runUnfenced start lossy).1.pins = [] := by decide

/-- Fenced: the same schedule refuses the retry. -/
theorem fenced_release_refuses_the_retry : (step (run start (lossy.take 2)) (.decide 1 true)).2 = .refused := by decide

#print axioms freed_placement_never_recorded
#print axioms applied_records

end RTDB.Core.PinSettlement
