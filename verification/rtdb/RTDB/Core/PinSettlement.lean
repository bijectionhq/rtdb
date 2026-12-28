import Std
import Logkeeper.Settlement
import Logkeeper.Lease

set_option autoImplicit false

/-!
History pin settlement, refusal fence and arm fence included (`spec/history.allium` `PinReceiptSettlement`,
`PinRefusalFence`, `PinFenceSettlement`).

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

A third settlement covers a request that is never answered at all (the holder's process exited, every send was lost, or
the holder abandoned it). Each arming names its request's fence (`PinSettling::fence`). `clock t` folds a keeper-witnessed
lower bound, and every request an armed pin names whose fence the folded bound has reached is settled as `refuse` settles
it (`Retention::expire_pins`, `settle_past_fence`). An arming whose fence has already passed is refused at `place`
(`check_arm`). `armed_waits_only_until_its_fence`: after any witness fold, no armed pin is past its fence. So an armed
pin is a `Logkeeper.Settlement` waiting record, decided kept or released by its request's evidence and never left to its
own expiry. `fence_settled_never_recorded`: once the fence settled `r`, no attempt of `r` applies while the freed
placement would still hold. `clock_keeps_settled`: a fence settles only pins whose current arming names a request past
it, so a pin its request's receipt recorded is never freed by a fence; `place_never_rearms_a_placement` and
`place_keeps_first_arming` keep a late duplicate placement or a second request from re-arming it (control
`rearm_frees_a_recorded_pin`). `unfenced_arm_lapses` is the control: without the fence settlement, an unanswered placement
stays armed past its fence until its expiry (Native 12 N12-01d).

Every time judgement here is `Logkeeper.Lease`'s (`passedAt`, `liveAt`; `fence_is_lease_end`, `placed_is_lease_renewal`, and `fence_settlement_sound` derived from
`Logkeeper.Lease.expire_sound`).

Premise G, stated and not modelled: the model's events are atomic folds. In RTDB a decision is staged after it is made,
so a witness fold can land between the two. The writer orders a fresh attempt under an armed key only if its window's
`before` is at or below the arm's fence (`require_within_arm_fence`), and a grant is at or past every keeper-witnessed
lower bound folded before it (`writer.allium` `TimeWindowFilledAtGrant`). So a request granted after the fold that passed
its fence is refused by its window. That makes RTDB's order of folds the atomic order this model takes. Premise A,
owed by the holder: a pin is armed before its request is first sent.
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
  /-- The armed request's fence (`PinSettling::fence`); read only while the pin is armed. -/
  fence : Time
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

/-- An unarmed pin's lease still holds at the folded floor (`Logkeeper.Lease.liveAt`). -/
def Pin.holds (lo : Time) (p : Pin) : Bool := Logkeeper.Lease.liveAt lo p.expires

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

def fenced (s : State) (r : Req) : Bool := s.fences.any fun f => f.1 == r && Logkeeper.Lease.liveAt s.lo f.2

/-- The latest expiry among `ps`, from `t`. -/
def latest (t : Time) (ps : List Pin) : Time := ps.foldl (fun u p => max u p.expires) t

/-- The embedded register visits the pins freed by settlement, including lapsed holds.
Only a live placement for this request contributes an expiry. -/
def freedFence (prior : Option Time) (live places : Bool) (expiry : Time) : Option Time :=
  if live && places then some (max (prior.getD expiry) expiry) else prior

/-- Folding the freed pins selects exactly the latest contributing expiry.
An empty selection leaves the prior fence untouched, including an absent one. -/
theorem freed_fence_exact (lo : Time) (r : Req) (pins : List Pin) (prior : Option Time) :
    pins.foldl (fun acc p => freedFence acc (p.holds lo) (p.settling == some (r, .refusal)) p.expires) prior =
      (pins.filter fun p => p.settling == some (r, .refusal) && p.holds lo).foldl
        (fun (acc : Option Time) p => some (latest (acc.getD p.expires) [p])) prior := by
  induction pins generalizing prior with
  | nil => rfl
  | cons p ps ih =>
    rw [List.foldl_cons, ih]
    cases live : p.holds lo <;> cases placed : (p.settling == some (r, .refusal)) <;>
      simp [List.filter, freedFence, live, placed, latest]

/-- A definite refusal of `r` with no receipt (`Retention::settle_refused`): frees its placements, disarms the pins it
would have released, and fences `r` until the latest expiry among the placements it freed. -/
def refuseState (s : State) (r : Req) : State :=
  match placements s r with
  | [] => { s with pins := settleAll r false s.pins }
  | p :: ps => { s with pins := settleAll r false s.pins, fences := (r, latest p.expires ps) :: s.fences }

/-- The requests an armed pin names whose fence the folded bound has reached. -/
def armedPast (s : State) : List Req :=
  s.pins.filterMap fun p =>
    match p.settling with
    | some (r, _) => if Logkeeper.Lease.passedAt s.lo p.fence then some r else none
    | none => none

/-- `PinFenceSettlement`: every request past its fence settles as a definite refusal. -/
def settleFenced (s : State) : State := (armedPast s).foldl refuseState s

/-- The pin a placement of `p` folds to (`fold_pin`, `renewed_arming`). A held pin keeps its first arming, and its
fence with it; a held pin its request already settled may be armed afresh only on a commit (a release), never on a
refusal, so a late duplicate of its placement never re-arms it. -/
def placed (s : State) (p : Pin) : Pin :=
  match s.pins.find? (·.name == p.name) with
  | none => p
  | some h =>
    match h.settling, p.settling with
    | some a, _ => { p with settling := some a, fence := h.fence }
    | none, some (r, .commit) => { p with settling := some (r, .commit) }
    | none, _ => { p with settling := none }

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
  | .place p =>
    if p.settling.isSome && Logkeeper.Lease.passedAt s.lo p.fence then (s, .refused)
    else ({ s with pins := placed s p :: s.pins.filter (·.name ≠ p.name) }, .none)
  | .decide r apply =>
    match s.receipts.lookup r with
    | some b => (s, .replayed b)
    | none =>
      if apply && !fenced s r then ({ s with pins := settleAll r true s.pins, receipts := (r, true) :: s.receipts }, .applied)
      else if apply then (s, .refused)
      else ({ s with pins := settleAll r false s.pins, receipts := (r, false) :: s.receipts }, .refused)
  | .refuse r => (refuseState s r, .refused)
  | .clock t => (settleFenced { s with lo := max s.lo t }, .none)

def run (s : State) : List Event → State
  | [] => s
  | e :: es => run (step s e).1 es

/-! ## The fence and the receipts persist, and the clock only rises -/

theorem refuseState_lo (s : State) (r : Req) : (refuseState s r).lo = s.lo := by
  unfold refuseState; split <;> rfl

theorem refuseState_receipts (s : State) (r : Req) : (refuseState s r).receipts = s.receipts := by
  unfold refuseState; split <;> rfl

theorem refuseState_fences (s : State) (r : Req) (f : Req × Time) (h : f ∈ s.fences) : f ∈ (refuseState s r).fences := by
  unfold refuseState
  split
  · exact h
  · exact List.mem_cons_of_mem _ h

theorem foldl_lo (rs : List Req) (s : State) : (rs.foldl refuseState s).lo = s.lo := by
  induction rs generalizing s with
  | nil => rfl
  | cons r rs ih => exact (ih (refuseState s r)).trans (refuseState_lo s r)

theorem foldl_receipts (rs : List Req) (s : State) : (rs.foldl refuseState s).receipts = s.receipts := by
  induction rs generalizing s with
  | nil => rfl
  | cons r rs ih => exact (ih (refuseState s r)).trans (refuseState_receipts s r)

theorem foldl_fences (rs : List Req) (s : State) (f : Req × Time) (h : f ∈ s.fences) :
    f ∈ (rs.foldl refuseState s).fences := by
  induction rs generalizing s with
  | nil => exact h
  | cons r rs ih => exact ih (refuseState s r) (refuseState_fences s r f h)

theorem clock_lo (s : State) (t : Time) : (step s (.clock t)).1.lo = max s.lo t :=
  foldl_lo (armedPast { s with lo := max s.lo t }) { s with lo := max s.lo t }

theorem step_lo (s : State) (e : Event) : s.lo ≤ (step s e).1.lo := by
  cases e with
  | clock t => rw [clock_lo]; exact Int.le_max_left _ _
  | refuse r => show s.lo ≤ (refuseState s r).lo; rw [refuseState_lo]; exact Int.le_refl _
  | place p => simp only [step]; split <;> exact Int.le_refl _
  | decide r apply => simp only [step]; repeat' split
                      all_goals exact Int.le_refl _

theorem step_fences (s : State) (e : Event) (f : Req × Time) (h : f ∈ s.fences) : f ∈ (step s e).1.fences := by
  cases e with
  | refuse r => exact refuseState_fences s r f h
  | clock t => exact foldl_fences _ _ f h
  | place p => simp only [step]; split <;> exact h
  | decide r apply => simp only [step]; repeat' split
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
  | refuse q => show (refuseState s q).receipts.lookup r = some b; rw [refuseState_receipts]; exact h
  | clock t =>
    show ((armedPast { s with lo := max s.lo t }).foldl refuseState { s with lo := max s.lo t }).receipts.lookup r = some b
    rw [foldl_receipts]; exact h
  | place p => simp only [step]; split <;> exact h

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
  simp only [fenced, List.any_eq_true, Bool.and_eq_true, beq_iff_eq, Logkeeper.Lease.liveAt_iff]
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
    ∃ u, p.expires ≤ u ∧ (r, u) ∈ (refuseState s r).fences := by
  unfold refuseState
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
  show p ∉ (refuseState s r).pins
  unfold refuseState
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
  simp [step, refuseState, none]

/-! ## An armed pin waits only until its fence (`PinFenceSettlement`) -/

/-- A settlement of `r` keeps an armed pin only if it was there and is armed on another request. -/
theorem mem_settleAll_armed {r : Req} {b : Bool} {ps : List Pin} {q : Pin} (h : q ∈ settleAll r b ps)
    (armed : q.settling ≠ none) : q ∈ ps ∧ ∀ on, q.settling ≠ some (r, on) := by
  obtain ⟨p, hp, hq⟩ := List.mem_filterMap.mp h
  simp only [settlePin] at hq
  split at hq
  · next r' on' hs =>
    split at hq
    · split at hq
      · cases hq
      · cases hq
      · cases hq; exact (armed rfl).elim
    · next ne =>
      cases hq
      refine ⟨hp, fun on e => ?_⟩
      rw [hs] at e
      cases e
      exact ne rfl
  · next hs => cases hq; exact (armed hs).elim

/-- A settlement of `r` keeps every pin armed on another request, unchanged. -/
theorem settleAll_keeps {r : Req} {b : Bool} {ps : List Pin} {p : Pin} (hp : p ∈ ps)
    (other : ∀ on, p.settling ≠ some (r, on)) : p ∈ settleAll r b ps := by
  refine List.mem_filterMap.mpr ⟨p, hp, ?_⟩
  simp only [settlePin]
  split
  · next q on hs =>
    split
    · next eq => subst eq; exact absurd hs (other on)
    · rfl
  · rfl

theorem mem_refuseState_armed {s : State} {r : Req} {q : Pin} (h : q ∈ (refuseState s r).pins)
    (armed : q.settling ≠ none) : q ∈ s.pins ∧ ∀ on, q.settling ≠ some (r, on) := by
  unfold refuseState at h
  split at h <;> exact mem_settleAll_armed h armed

theorem refuseState_keeps {s : State} {r : Req} {p : Pin} (hp : p ∈ s.pins) (other : ∀ on, p.settling ≠ some (r, on)) :
    p ∈ (refuseState s r).pins := by
  unfold refuseState
  split <;> exact settleAll_keeps hp other

theorem mem_foldl_armed (rs : List Req) (s : State) (q : Pin) (h : q ∈ (rs.foldl refuseState s).pins)
    (armed : q.settling ≠ none) : q ∈ s.pins ∧ ∀ r ∈ rs, ∀ on, q.settling ≠ some (r, on) := by
  induction rs generalizing s with
  | nil => exact ⟨h, fun r hr => by cases hr⟩
  | cons r rs ih =>
    obtain ⟨h1, h2⟩ := ih (refuseState s r) h
    obtain ⟨h3, h4⟩ := mem_refuseState_armed h1 armed
    refine ⟨h3, fun r' hr' => ?_⟩
    rcases List.mem_cons.mp hr' with rfl | hr'
    · exact h4
    · exact h2 r' hr'

theorem mem_armedPast {s : State} {q : Pin} {r : Req} {on : SettlesOn} (hq : q ∈ s.pins)
    (hs : q.settling = some (r, on)) (past : q.fence ≤ s.lo) : r ∈ armedPast s := by
  unfold armedPast
  exact List.mem_filterMap.mpr ⟨q, hq, by simp [hs, (Logkeeper.Lease.passedAt_iff _ _).mpr past]⟩

/-- After any witness fold, no pin is armed past its fence: an armed pin is a waiting record only until its request's
fence, never until its own expiry. -/
theorem armed_waits_only_until_its_fence (s : State) (t : Time) (q : Pin) (hq : q ∈ (step s (.clock t)).1.pins)
    (armed : q.settling ≠ none) : (step s (.clock t)).1.lo < q.fence := by
  rw [clock_lo]
  obtain ⟨mem, unarmed⟩ := mem_foldl_armed (armedPast { s with lo := max s.lo t }) { s with lo := max s.lo t } q hq armed
  cases hs : q.settling with
  | none => exact (armed hs).elim
  | some ro =>
    obtain ⟨r, on⟩ := ro
    apply Int.not_le.mp
    intro past
    exact unarmed r (mem_armedPast (s := { s with lo := max s.lo t }) mem hs past) on hs

/-- A placement whose request's fence the folded bound reaches is freed: decided released, not lapsed. -/
theorem fence_settles_released (s : State) (t : Time) (p : Pin) (r : Req) (hp : p ∈ s.pins)
    (armed : p.settling = some (r, .refusal)) (past : p.fence ≤ max s.lo t) :
    p ∉ (step s (.clock t)).1.pins := by
  intro h
  obtain ⟨_, unarmed⟩ := mem_foldl_armed (armedPast { s with lo := max s.lo t }) { s with lo := max s.lo t } p h
    (by rw [armed]; exact Option.some_ne_none _)
  exact unarmed r (mem_armedPast (s := { s with lo := max s.lo t }) hp armed past) .refusal armed

theorem foldl_fences_placement (rs : List Req) (s : State) (r : Req) (p : Pin) (hp : p ∈ s.pins)
    (armed : p.settling = some (r, .refusal)) (live : s.lo < p.expires) (hr : r ∈ rs) :
    ∃ u, p.expires ≤ u ∧ (r, u) ∈ (rs.foldl refuseState s).fences := by
  induction rs generalizing s with
  | nil => cases hr
  | cons r0 rs ih =>
    by_cases eq : r0 = r
    · subst eq
      have holds : p.holds s.lo = true := (Logkeeper.Lease.liveAt_iff _ _).mpr live
      have freed : p ∈ placements s r0 := List.mem_filter.mpr ⟨hp, by simp [armed, holds]⟩
      obtain ⟨u, le, mem⟩ := refuse_fences freed
      exact ⟨u, le, foldl_fences rs _ _ mem⟩
    · have keep : p ∈ (refuseState s r0).pins :=
        refuseState_keeps hp (fun on e => by rw [armed] at e; cases e; exact eq rfl)
      have hr' : r ∈ rs := by
        rcases List.mem_cons.mp hr with h | h
        · exact absurd h.symm eq
        · exact h
      exact ih (refuseState s r0) keep (by rw [refuseState_lo]; exact live) hr'

/-- Once its fence settled `r`, no attempt of `r` applies fresh while the freed placement would still hold: the fence
settlement is final, as a definite refusal is (`freed_placement_never_recorded`). -/
theorem fence_settled_never_recorded (s : State) (t : Time) (r : Req) (p : Pin) (hp : p ∈ s.pins)
    (armed : p.settling = some (r, .refusal)) (past : p.fence ≤ max s.lo t)
    (post : List Event) (apply : Bool) (within : (run (step s (.clock t)).1 post).lo < p.expires) :
    (step (run (step s (.clock t)).1 post) (.decide r apply)).2 ≠ .applied := by
  have rises := run_lo (step s (.clock t)).1 post
  rw [clock_lo] at rises
  obtain ⟨u, le, mem⟩ := foldl_fences_placement (armedPast { s with lo := max s.lo t }) { s with lo := max s.lo t } r p hp
    armed (Int.lt_of_le_of_lt rises within) (mem_armedPast (s := { s with lo := max s.lo t }) hp armed past)
  exact fenced_never_applies (fenced_of_mem (run_fences (step s (.clock t)).1 post _ mem) (Int.lt_of_lt_of_le within le))

theorem foldl_keeps (rs : List Req) (s : State) (p : Pin) (hp : p ∈ s.pins)
    (other : ∀ r ∈ rs, ∀ on, p.settling ≠ some (r, on)) : p ∈ (rs.foldl refuseState s).pins := by
  induction rs generalizing s with
  | nil => exact hp
  | cons r rs ih =>
    exact ih (refuseState s r) (refuseState_keeps hp (other r List.mem_cons_self))
      (fun r' h => other r' (List.mem_cons_of_mem _ h))

/-- A fence settles only pins whose current arming names a request past it: a pin its request already settled
(disarmed, recorded) survives every witness fold, so "decided kept" is final. -/
theorem clock_keeps_settled (s : State) (t : Time) (p : Pin) (hp : p ∈ s.pins) (settled : p.settling = none) :
    p ∈ (step s (.clock t)).1.pins :=
  foldl_keeps (armedPast { s with lo := max s.lo t }) { s with lo := max s.lo t } p hp
    (fun _ _ on e => by rw [settled] at e; cases e)

/-- Feed admission before the register fold (require_feed_owner).
The lookup is over live pins in the authenticated principal's namespace. -/
def feedOwner (held : Option Pin) (asked : Pin) : Bool :=
  match asked.settling, held with
  | none, _ => true
  | some (_, side), none => side == .refusal
  | some arm, some h => h.settling.isNone || (h.settling == some arm && h.fence == asked.fence)

theorem release_owns_first_arm (p : Pin) (r : Req) (h : Option Pin)
    (release : p.settling = some (r, .commit)) (ok : feedOwner h p = true) :
    ∃ old, h = some old ∧ (old.settling = none ∨
      (old.settling = some (r, .commit) ∧ old.fence = p.fence)) := by
  cases h with
  | none => simp [feedOwner, release] at ok
  | some old =>
    refine ⟨old, rfl, ?_⟩
    simpa [feedOwner, release] using ok

/-- A late duplicate of a placement never re-arms a pin its request already settled. -/
theorem place_never_rearms_a_placement (s : State) (p h : Pin) (r : Req) (hfind : s.pins.find? (·.name == p.name) = some h)
    (settled : h.settling = none) (asked : p.settling = some (r, .refusal)) : (placed s p).settling = none := by
  simp [placed, hfind, settled, asked]

/-- A held pin keeps its first arming: a second request never re-arms it. -/
theorem place_keeps_first_arming (s : State) (p h : Pin) (a : Req × SettlesOn)
    (hfind : s.pins.find? (·.name == p.name) = some h) (armed : h.settling = some a) : (placed s p).settling = some a := by
  simp [placed, hfind, armed]

/-- Completeness: a witness fold that passes no fence settles nothing. -/
theorem clock_before_every_fence (s : State) (t : Time) (none : armedPast { s with lo := max s.lo t } = []) :
    (step s (.clock t)).1.pins = s.pins := by
  simp [step, settleFenced, none]

/-- An arming whose fence has already passed is refused: nothing is armed on a request that can no longer be ordered. -/
theorem place_past_fence_refused (s : State) (p : Pin) (armed : p.settling.isSome) (past : p.fence ≤ s.lo) :
    (step s (.place p)).2 = .refused := by
  simp [step, armed, (Logkeeper.Lease.passedAt_iff _ _).mpr past]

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

/-! ## The arm fence and the pin's expiry are a `Logkeeper.Lease`

An armed pin is a lease armed at its request's fence (`PinSettling::fence`, the first arming): its end waits for its
request's evidence (`decide`, `refuse`) and otherwise for a folded keeper-witnessed floor that passes the fence, which is
the lease's end half on that floor (`Logkeeper.Lease.expire`, `passedAt`). An unarmed pin's own expiry is the holder's
half (`liveAt`). Renewal keeps the first arming (`Logkeeper.Lease.renew`). No private time arithmetic remains here. -/

/-- The witness fold settles an armed pin's request exactly when the lease's end half decides it on the folded floor. -/
theorem fence_is_lease_end (lo : Time) (p : Pin) :
    Logkeeper.Lease.passedAt lo p.fence = true ↔
      Logkeeper.Lease.expire Logkeeper.WitnessedTime.canon false ⟨some lo, none⟩
        (⟨p.fence, .pending⟩ : Logkeeper.Lease.Lease Bool) ≠ ⟨p.fence, .pending⟩ :=
  (Logkeeper.Lease.expire_floor_ne_iff false lo p.fence).symm

/-- A placement of a held, armed pin is the lease's renewal: it keeps the first arming's fence. -/
theorem placed_is_lease_renewal (s : State) (p h : Pin) (a : Req × SettlesOn)
    (hfind : s.pins.find? (·.name == p.name) = some h) (armed : h.settling = some a) :
    Logkeeper.Lease.renew (some (⟨h.fence, .pending⟩ : Logkeeper.Lease.Lease Bool)) (some ⟨p.fence, .pending⟩) =
      some ⟨(placed s p).fence, .pending⟩ := by
  rw [Logkeeper.Lease.renew_keeps_first]
  simp [placed, hfind, armed]

/-- At the same admitted cursor and account, the writer selects the deadline before
appending. The local register can fold a renewal into the held record.
The two forms agree even when a shorter request arms a release.
Here `release` means the old record is unarmed and this request arms it on commit. -/
def writerRenewal (held asked : Time) (release : Bool) : Option Time :=
  if held < asked then some asked else if release then some held else none

def localRenewal (held asked : Time) (release : Bool) : Option Time :=
  if asked ≤ held ∧ release = false then none else some (max held asked)

theorem renewal_same_record (held asked : Time) (release : Bool) :
    writerRenewal held asked release = localRenewal held asked release := by
  by_cases later : held < asked
  · have h : ¬ asked ≤ held := Int.not_le.mpr later
    simp [writerRenewal, localRenewal, later, h, Int.max_eq_right (Int.le_of_lt later)]
  · have h : asked ≤ held := Int.not_lt.mp later
    cases release <;> simp [writerRenewal, localRenewal, later, h, Int.max_eq_left h]

/-- The trace records each append or replay for an admitted sequence on one hold.
A replay leaves the deadline unchanged. A new arming can append even at equal expiry. -/
def renewalTrace (select : Time → Time → Bool → Option Time) (held : Time) :
    List (Time × Bool) → List (Option Time)
  | [] => []
  | (asked, release) :: rest =>
    let record := select held asked release
    record :: renewalTrace select (record.getD held) rest

theorem renewal_same_trace (held : Time) (requests : List (Time × Bool)) :
    renewalTrace writerRenewal held requests = renewalTrace localRenewal held requests := by
  have same : writerRenewal = localRenewal := by
    funext h a r
    exact renewal_same_record h a r
  rw [same]

/-- Admission is judged on the requested expiry, before deciding to replay.
A still-live record cannot turn an already elapsed request into success. -/
theorem elapsed_repeat_refused (basis lo asked held : Time)
    (live : lo < held) (elapsed : asked ≤ lo) :
    writerRenewal held asked false = none ∧ ¬ (basis < asked ∧ lo < asked) := by
  have h : ¬ held < asked := Int.not_lt.mpr (Int.le_trans elapsed (Int.le_of_lt live))
  simp [writerRenewal, h, Int.not_lt.mpr elapsed]

/-- **The fence settlement is sound in true time** (`Logkeeper.Lease.expire_sound`): a request the witness fold settles
by an arming's fence was truly past that fence, at every true instant `e` the folded floor bounds (`lo ≤ e`, premise
G's folded keeper-witnessed lower bound). -/
theorem fence_settlement_sound (s : State) (r : Req) (hr : r ∈ armedPast s) {b e : Int}
    (honest : (⟨some s.lo, none⟩ : Logkeeper.WitnessedTime.Witness).Bounds b e) :
    ∃ p ∈ s.pins, (∃ on, p.settling = some (r, on)) ∧ p.fence ≤ e := by
  unfold armedPast at hr
  obtain ⟨p, hp, hq⟩ := List.mem_filterMap.mp hr
  cases hs : p.settling with
  | none => simp [hs] at hq
  | some ro =>
    obtain ⟨r', on⟩ := ro
    simp only [hs] at hq
    split at hq
    · next past =>
      cases hq
      have hend := (fence_is_lease_end s.lo p).mp past
      have hb : Logkeeper.WitnessedTime.canon.Bounds ⟨some s.lo, none⟩ b e := by
        rw [Logkeeper.WitnessedTime.canon_bounds]; exact honest
      exact ⟨p, hp, ⟨on, hs⟩, Logkeeper.Lease.expire_sound Logkeeper.WitnessedTime.canon_laws hb hend⟩
    · cases hq

/-! ## Control: a release that does not fence loses the holder's placement -/

/-- RTDB 6122922a5e's answered refusal: it frees the refusal-armed pins of `r` and fences nothing. -/
def stepUnfenced (s : State) : Event → State × Answer
  | .refuse r => ({ s with pins := settleAll r false s.pins }, .refused)
  | e => step s e

def runUnfenced (s : State) : List Event → State × Answer
  | [] => (s, .none)
  | [e] => stepUnfenced s e
  | e :: es => runUnfenced (stepUnfenced s e).1 es

def placement : Pin := ⟨7, some (1, .refusal), 10, 5⟩
def start : State := ⟨[], [], 0, []⟩
def lossy : List Event := [.place placement, .refuse 1, .decide 1 true]

/-- Unfenced: the retry applies and the placement it should have recorded is gone. -/
theorem unfenced_release_loses_a_placement :
    (runUnfenced start lossy).2 = .applied ∧ (runUnfenced start lossy).1.pins = [] := by decide

/-- Fenced: the same schedule refuses the retry. -/
theorem fenced_release_refuses_the_retry : (step (run start (lossy.take 2)) (.decide 1 true)).2 = .refused := by decide

/-! ## Control: without the fence settlement an unanswered placement lapses -/

/-- The register before `PinFenceSettlement`: a witness fold only raises the bound. -/
def stepNoFence (s : State) : Event → State × Answer
  | .clock t => ({ s with lo := max s.lo t }, .none)
  | e => step s e

def runNoFence (s : State) : List Event → State
  | [] => s
  | e :: es => runNoFence (stepNoFence s e).1 es

/-- The request of `placement` is never answered; the bound passes its fence (5) but not its expiry (10). -/
def unanswered : List Event := [.place placement, .clock 7]

/-- Without it, the placement is still armed past its fence, held until its own expiry: Native 12 N12-01d. -/
theorem unfenced_arm_lapses : placement ∈ (runNoFence start unanswered).pins := by decide

/-- With it, the same schedule frees the placement at the fence and fences its request. -/
theorem fence_settles_the_unanswered : (run start unanswered).pins = [] ∧ fenced (run start unanswered) 1 = true := by decide

/-! ## Control: a placement that takes the last arming frees a recorded pin at the fence -/

/-- The register before `renewed_arming`: a placement replaces the held pin, arming included. -/
def stepRearm (s : State) : Event → State × Answer
  | .place p =>
    if p.settling.isSome && Logkeeper.Lease.passedAt s.lo p.fence then (s, .refused)
    else ({ s with pins := p :: s.pins.filter (·.name ≠ p.name) }, .none)
  | e => step s e

def runRearm (s : State) : List Event → State
  | [] => s
  | e :: es => runRearm (stepRearm s e).1 es

/-- `placement` is sent, its request 1 applies and records it, then a delayed duplicate of the placement folds, then the
bound passes request 1's fence. -/
def duplicated : List Event := [.place placement, .decide 1 true, .place placement, .clock 7]

/-- Taking the last arming re-arms the recorded pin on request 1, and the fence frees it although request 1 applied. -/
theorem rearm_frees_a_recorded_pin :
    (runRearm start duplicated).pins = [] ∧ (runRearm start duplicated).receipts.lookup 1 = some true := by decide

/-- Keeping the first arming leaves the recorded pin held, disarmed. -/
theorem first_arming_keeps_the_recorded_pin :
    (run start duplicated).pins = [{ placement with settling := none }] := by decide

#print axioms freed_placement_never_recorded
#print axioms freed_fence_exact
#print axioms applied_records
#print axioms armed_waits_only_until_its_fence
#print axioms fence_settled_never_recorded
#print axioms clock_keeps_settled

end RTDB.Core.PinSettlement

namespace RTDB.Core.PinSettlement.Closed

-- Ordered names are represented by ranks, expiry by signed microseconds.
abbrev Entry := Nat × Option Int

def holds (lo untilTime : Option Int) : Bool :=
  match lo, untilTime with
  | some t, some d => Logkeeper.Lease.liveAt t d
  | _, _ => true

def merge (a b : Option Int) : Option Int :=
  match a, b with
  | some x, some y => some (max x y)
  | none, y => y
  | x, none => x

def survivors (lo : Option Int) (xs : List Entry) :=
  xs.filter fun e => holds lo e.2

-- The victim selector is irrelevant to the no-early-eviction law.
def record (cap : Nat) (evict : List Entry → List Entry) (lo : Option Int)
    (xs : List Entry) (name : Nat) (expiry : Option Int) : List Entry :=
  let live := survivors lo xs
  if live.any (fun e => e.1 == name) then
    live.map fun e => if e.1 = name then (name, merge e.2 expiry) else e
  else (name, expiry) :: (if live.length < cap then live else evict live)

/-- HistoryPinReleased on absence inserts even at capacity. No clock reading
can retire this close before a placement supplies expiry evidence. A subsequent
capacity eviction is a separate step. -/
theorem absent_close_survives {cap name : Nat} {evict : List Entry → List Entry}
    {lo later : Option Int} {xs : List Entry}
    (fresh : (survivors lo xs).any (fun e => e.1 == name) = false) :
    (name, none) ∈ survivors later (record cap evict lo xs name none) := by
  apply List.mem_filter.mpr
  constructor
  · simp [record, fresh]
  · cases later <;> rfl

theorem rejected_acquire_bounds_close {cap name : Nat} {evict : List Entry → List Entry}
    {lo : Option Int} {xs : List Entry} {old : Option Int} {expiry floor : Int}
    (present : (name, old) ∈ survivors lo xs) (early : floor < expiry) :
    (name, merge old (some expiry)) ∈
      survivors (some floor) (record cap evict lo xs name (some expiry)) := by
  have found : (survivors lo xs).any (fun e => e.1 == name) = true :=
    List.any_eq_true.mpr ⟨(name, old), present, by simp⟩
  apply List.mem_filter.mpr
  constructor
  · simp only [record, found, ite_true]
    exact List.mem_map.mpr ⟨(name, old), present, by simp⟩
  · cases old with
    | none => exact (Logkeeper.Lease.liveAt_iff _ _).mpr early
    | some prior =>
      exact (Logkeeper.Lease.liveAt_iff _ _).mpr (Int.lt_of_lt_of_le early (Int.le_max_right prior expiry))

theorem replay_keeps_other {cap name : Nat} {evict : List Entry → List Entry}
    {lo expiry : Option Int} {xs : List Entry} {old other : Entry}
    (present : old ∈ survivors lo xs) (same : old.1 = name)
    (live : other ∈ survivors lo xs) (distinct : other.1 ≠ name) :
    other ∈ record cap evict lo xs name expiry := by
  have found : (survivors lo xs).any (fun e => e.1 == name) = true :=
    List.any_eq_true.mpr ⟨old, present, by simp [same]⟩
  simp only [record, found, ite_true]
  exact List.mem_map.mpr ⟨other, live, by simp [distinct]⟩

theorem room_keeps_survivors {cap name : Nat} {evict : List Entry → List Entry}
    {lo expiry : Option Int} {xs : List Entry}
    (fresh : (survivors lo xs).any (fun e => e.1 == name) = false)
    (room : (survivors lo xs).length < cap) :
    record cap evict lo xs name expiry = (name, expiry) :: survivors lo xs := by
  simp [record, fresh, room]

theorem replay_deadline (x y : Int) :
    merge (merge (some x) (some y)) (some y) = some (max x y) := by
  simp [merge, Int.max_assoc]

theorem missing_floor (xs : List Entry) : survivors none xs = xs := by
  simp [survivors, holds]

-- In expiry order, the production victim is the head. Moving eviction
-- ahead of the existing-name decision loses name 1 on replay of name 2.
def full : List Entry := [(1, some 40), (2, some 50)]
example : record 2 List.tail none full 2 (some 60) = [(1, some 40), (2, some 60)] := by decide
example : (1, some 40) ∉ record 2 List.tail none full.tail 2 (some 60) := by decide
-- After lapse there is room. Testing the old count but selecting from
-- survivors instead would evict the only remaining live entry.
example : record 2 List.tail (some 40) full 3 none = [(3, none), (2, some 50)] := by decide
example : (2, some 50) ∉ (survivors (some 40) full).tail := by decide

end RTDB.Core.PinSettlement.Closed

namespace RTDB.Core.PinSettlement.Rejection

/-! The two registers consulted before pin placement, projected to one name and one settling key.
Admission has already checked the database and arm fence.
A successful lookup here permits the remaining basis, quota and expiry checks.
Only a closed name can have an unknown deadline.
The request component is the latest end among its live fences in `State.fences`.
The writer logs a strict extension and the embedded journal stores the postimage.
The log carrier and the embedded journal sequence have independent positions. -/

structure Register where
  lo : Time
  closed : Option (Option Time)
  refused : Option Time
  deriving DecidableEq, Repr

inductive Gate where
  | closed
  | refused
  | eligible
  deriving DecidableEq, Repr

def gate (s : Register) (placement : Bool) : Gate :=
  if s.closed.isSome then .closed
  else if placement && s.refused.isSome then .refused
  else .eligible

def witness (s : Register) (t : Time) : Register :=
  let floor := max s.lo t
  ⟨floor, s.closed.filter (Closed.holds (some floor)), s.refused.filter (Logkeeper.Lease.liveAt floor)⟩

inductive Record where
  | boundClose (untilTime : Time)
  | extendRefusal (untilTime : Time)
  | clock (lo : Time)
  deriving DecidableEq, Repr

def replay (s : Register) : Option Record → Register
  | none => s
  | some (.clock t) => witness s t
  | some (.boundClose t) =>
    { s with closed := if Logkeeper.Lease.liveAt s.lo t then some (some t) else none }
  | some (.extendRefusal t) => { s with refused := some t }

def extendsEnd (old : Option Time) (asked : Time) : Bool :=
  match old with
  | none => true
  | some t => decide (t < asked)

def delta (s : Register) (g : Gate) (asked : Time) : Option Record :=
  match g with
  | .closed => if extendsEnd s.closed.join asked then some (.boundClose asked) else none
  | .refused => if extendsEnd s.refused asked then some (.extendRefusal asked) else none
  | .eligible => none

/-- The reference directly merges the end with the stored deadline.
The production rejection only writes a record if the end changes. -/
def merged (s : Register) (g : Gate) (asked : Time) : Register :=
  match g with
  | .closed =>
    let bound := Closed.merge s.closed.join (some asked)
    { s with closed := if Closed.holds (some s.lo) bound then some bound else none }
  | .refused => { s with refused := Closed.merge s.refused (some asked) }
  | .eligible => s

/-- A witness has already removed expired tombstones before an admission. -/
def Pruned (s : Register) : Prop :=
  ∀ old, s.closed = some (some old) → s.lo < old

theorem replay_merges (s : Register) (g : Gate) (asked : Time) (pruned : Pruned s) :
    replay s (delta s g asked) = merged s g asked := by
  cases g with
  | eligible => rfl
  | closed =>
    cases s with
    | mk lo closed refused =>
      cases closed with
      | none => rfl
      | some old =>
        cases old with
        | none => rfl
        | some t =>
          by_cases more : t < asked
          · simp [delta, extendsEnd, replay, merged, Closed.merge, Closed.holds,
              more, Int.max_eq_right (Int.le_of_lt more)]
          · have le : asked ≤ t := Int.not_lt.mp more
            have live := (Logkeeper.Lease.liveAt_iff lo t).mpr (pruned t rfl)
            simp [delta, extendsEnd, replay, merged, Closed.merge, Closed.holds,
              more, Int.max_eq_left le, live]
  | refused =>
    cases s with
    | mk lo closed refused =>
      cases refused with
      | none => rfl
      | some t =>
        by_cases more : t < asked
        · simp [delta, extendsEnd, replay, merged, Closed.merge, more, Int.max_eq_right (Int.le_of_lt more)]
        · have le : asked ≤ t := Int.not_lt.mp more
          simp [delta, extendsEnd, replay, merged, Closed.merge, more, Int.max_eq_left le]

inductive Input where
  | attempt (placement : Bool) (asked : Time)
  | clock (t : Time)

/-- Normalize the input as a freshly opened register at its own folded floor. -/
def opened (s : Register) := witness s s.lo

theorem opened_pruned (s : Register) : Pruned (opened s) := by
  intro t h
  have same : max s.lo s.lo = s.lo := Int.max_eq_left (Int.le_refl _)
  simp only [opened, witness, same] at h ⊢
  cases hc : s.closed with
  | none => simp [hc] at h
  | some old =>
    by_cases held : Closed.holds (some s.lo) old = true
    · simp [hc, Option.filter, held] at h
      subst old
      exact (Logkeeper.Lease.liveAt_iff _ _).mp held
    · simp [hc, Option.filter, held] at h

def decideRecord (s : Register) : Input → Option Gate × Option Record
  | .clock t => (none, some (.clock t))
  | .attempt placement asked =>
    let g := gate s placement
    (some g, delta s g asked)

def ordered (s : Register) (e : Input) : Option Gate × Register :=
  let d := decideRecord (opened s) e
  (d.1, replay (opened s) d.2)

def embedded (s : Register) : Input → Option Gate × Register
  | .clock t => (none, witness (opened s) t)
  | .attempt placement asked =>
    let g := gate (opened s) placement
    (some g, merged (opened s) g asked)

theorem one_decision (s : Register) (e : Input) : ordered s e = embedded s e := by
  cases e with
  | clock => rfl
  | attempt placement asked =>
    simp only [ordered, embedded, decideRecord, replay_merges _ _ _ (opened_pruned s)]

def trace (next : Register → Input → Option Gate × Register) (s : Register) :
    List Input → List (Option Gate × Register)
  | [] => []
  | e :: es => next s e :: trace next (next s e).2 es

theorem same_trace (s : Register) (es : List Input) :
    trace ordered s es = trace embedded s es := by
  have same : ordered = embedded := by
    funext a e
    exact one_decision a e
  rw [same]

/-- Recover any log prefix, then compare both the next decision and its residual state. -/
def recover (s : Register) : List (Option Record) → Register
  | [] => s
  | d :: ds => recover (replay (opened s) d) ds

def journal (s : Register) : List Input → List (Option Record)
  | [] => []
  | e :: es => (decideRecord (opened s) e).2 :: journal (embedded s e).2 es

def finalState (s : Register) : List Input → Register
  | [] => s
  | e :: es => finalState (embedded s e).2 es

theorem reopen (s : Register) (es : List Input) :
    recover s (journal s es) = finalState s es := by
  induction es generalizing s with
  | nil => rfl
  | cons e es ih =>
    have stepEq := congrArg Prod.snd (one_decision s e)
    simp only [ordered] at stepEq
    simp only [journal, recover, finalState, stepEq, ih]

theorem next_after_reopen (s : Register) (es : List Input) (e : Input) :
    ordered (recover s (journal s es)) e = embedded (finalState s es) e := by
  rw [reopen, one_decision]

def late : List Input := [.attempt true 50, .attempt true 80, .attempt true 50, .clock 79]
example : finalState ⟨0, some none, some 40⟩ late = ⟨79, some (some 80), none⟩ := by decide
example : finalState ⟨0, none, some 40⟩ late = ⟨79, none, some 80⟩ := by decide
example : ordered (finalState ⟨0, some none, none⟩ (late ++ [.clock 80])) (.attempt true 120) =
    (some .eligible, ⟨80, none, none⟩) := by decide

end RTDB.Core.PinSettlement.Rejection
