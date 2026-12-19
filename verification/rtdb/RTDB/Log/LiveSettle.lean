set_option autoImplicit false
set_option warningAsError true

/-!
# Live settlement of a writer's own unknown appends

`spec/log.allium` `UnknownAppendSettlesLive`; `rust/crates/log/src/seat.rs` `Seat::recover_append`,
`Seat::settle_live`, `Seat::require_live_authority`; Logkeeper `Writer::settle_live` and `law::live_resume`
(mirrored in Logkeeper's `Logkeeper.AckBinding.liveResume`).

A recovery of an unknown append asks the writer to judge one fresh round of its segment's members at its
frontier, the end of the newest batch it sent.
It resumes only when a quorum of unfenced members holds that frontier on its chain and the seat still holds its
authority; by Logkeeper K1 (a member accepts only at `accepted + 1`) every member at the frontier holds every
earlier batch, so every sent batch, every unknown claim included, is held by a quorum.
Otherwise the round is `Undecided`: it is keeper-witnessed time `[lower, upper]`, and the recovery fences only
once a witnessed lower bound reaches the deadline the first such round set, `upper + wait`.

The progress claim the Phase 17 ledger rested on X-17 (an armed retry eventually settles) is restated here as
progress given a witnessed time advance (`progress_given_witnessed_advance`): over any rounds, the first whose
witnessed lower bound passes the deadline fences, with no fairness premise on the host scheduler.
X-20 (`WitnessedInstant.EventuallyAdvances`) supplies such a round.
-/

namespace RTDB.Log.LiveSettle

/-- One member's signed position in the live round: fenced or open, the end it accepted, and whether that end
    is on the writer's chain. -/
structure Stamp where
  fenced : Bool
  accepted : Nat
  onChain : Bool
  deriving DecidableEq, Repr

/-- The member holds exactly the writer's frontier, open and on its chain: what `FrontierRound::of` counts. -/
def atFrontier (frontier : Nat) (m : Stamp) : Bool :=
  !m.fenced && m.onChain && m.accepted == frontier

/-- The member holds every batch ending at or before `last` on the writer's chain (K1). -/
def holds (last : Nat) (m : Stamp) : Bool :=
  !m.fenced && m.onChain && decide (last ≤ m.accepted)

/-- How many distinct members of the round hold the frontier. -/
def holding (frontier : Nat) (r : List Stamp) : Nat :=
  (r.filter (atFrontier frontier)).length

/-- How many members of the round hold the batch ending at `last`. -/
def heldBy (last : Nat) (r : List Stamp) : Nat :=
  (r.filter (holds last)).length

/-- `law::live_resume`'s `Resume`: no member fenced, none beyond the frontier, a quorum at it. -/
def resumes (quorum frontier : Nat) (r : List Stamp) : Bool :=
  !(r.any (·.fenced)) && !(r.any fun m => decide (frontier < m.accepted)) &&
    decide (quorum ≤ holding frontier r)

/-- What a recovery reads from the writer's live settlement. -/
inductive Answer where
  /-- `Resumed`, with the seat's own re-check of the cell fences and the head's tenure. -/
  | resumed (authority : Bool)
  /-- `Undecided`, with the round's keeper-witnessed interval. -/
  | undecided (lower upper : Nat)
  /-- A round no quorum answered. -/
  | unanswered
  /-- `Corrupted`: the seat withdraws. -/
  | corrupted
  /-- Every other answer (`Fenced` among them): the fence path at once. -/
  | other
  deriving DecidableEq, Repr

/-- The answer a round yields for a seat with or without its authority. -/
def answer (quorum frontier : Nat) (r : List Stamp) (authority : Bool) (lower upper : Nat) : Answer :=
  if resumes quorum frontier r then .resumed authority else .undecided lower upper

inductive Phase where
  | waiting
  | resumed
  /-- The recovery takes the fence path (`UnknownAppendResealsInPlace`). -/
  | fencing
  /-- The head or a cell fence names another writer: the stand is marked fenced, nothing resumes. -/
  | displaced
  | withdrawn
  deriving DecidableEq, Repr

/-- A recovery and the deadline the stand keeps across its retries (`Stand::undecided`). -/
structure State where
  phase : Phase
  deadline : Option Nat
  deriving DecidableEq, Repr

def start : State := ⟨.waiting, none⟩

/-- An `Undecided` round: the first one sets the deadline `upper + wait`; only a witnessed lower bound at or past
    it fences. -/
def onUndecided (wait : Nat) (s : State) (lower upper : Nat) : State :=
  if s.deadline.getD (upper + wait) ≤ lower then
    { s with phase := .fencing, deadline := some (s.deadline.getD (upper + wait)) }
  else
    { s with deadline := some (s.deadline.getD (upper + wait)) }

def step (wait : Nat) (s : State) : Answer → State
  | .resumed true => { s with phase := .resumed }
  | .resumed false => { s with phase := .displaced }
  | .undecided lower upper => onUndecided wait s lower upper
  | .unanswered => if s.deadline.isSome then s else { s with phase := .fencing }
  | .corrupted => { s with phase := .withdrawn }
  | .other => { s with phase := .fencing }

/-- One recovery's rounds, in order, while it waits. -/
def run (wait : Nat) : State → List Answer → State
  | s, [] => s
  | s, a :: as => if s.phase = .waiting then run wait (step wait s a) as else s

/-- What the writer may acknowledge: nothing that depends on an unknown claim before the claim resumed. -/
def acknowledge (s : State) : Bool := s.phase == .resumed

theorem atFrontier_holds {frontier last : Nat} (hl : last ≤ frontier) (m : Stamp)
    (h : atFrontier frontier m = true) : holds last m = true := by
  simp only [atFrontier, holds, Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] at h ⊢
  exact ⟨h.1, by rw [h.2]; exact hl⟩

theorem filter_length_mono {p q : Stamp → Bool} (h : ∀ m, p m = true → q m = true) :
    ∀ r : List Stamp, (r.filter p).length ≤ (r.filter q).length
  | [] => Nat.le_refl _
  | m :: r => by
    have ih := filter_length_mono h r
    by_cases hp : p m = true
    · rw [List.filter_cons_of_pos hp, List.filter_cons_of_pos (h m hp), List.length_cons, List.length_cons]
      exact Nat.succ_le_succ ih
    · rw [List.filter_cons_of_neg hp]
      by_cases hq : q m = true
      · rw [List.filter_cons_of_pos hq, List.length_cons]
        exact Nat.le_succ_of_le ih
      · rw [List.filter_cons_of_neg hq]
        exact ih

theorem held_of_resumes {quorum frontier last : Nat} {r : List Stamp}
    (h : resumes quorum frontier r = true) (hl : last ≤ frontier) : quorum ≤ heldBy last r := by
  have hq : quorum ≤ holding frontier r := by
    simp only [resumes, Bool.and_eq_true, decide_eq_true_eq] at h
    exact h.2
  exact Nat.le_trans hq (filter_length_mono (atFrontier_holds hl) r)

/-- A member that answered fenced stops the live path, however many others hold the frontier. -/
theorem a_fenced_member_stops_the_live_path {quorum frontier : Nat} {r : List Stamp}
    (h : r.any (·.fenced) = true) : resumes quorum frontier r = false := by
  simp [resumes, h]

theorem resumes_only_with_authority {wait : Nat} {s : State} {authority : Bool}
    (h : (step wait s (.resumed authority)).phase = .resumed) : authority = true := by
  cases authority
  · simp [step] at h
  · rfl

/-- The writer continues on its segment only when a quorum held every batch it sent, through its frontier, and
    the seat still held its authority (D9.1, D9.3). -/
theorem continues_only_when_every_sent_batch_is_held {wait quorum frontier last lower upper : Nat}
    {r : List Stamp} {authority : Bool} {s : State} (hs : s.phase = .waiting)
    (h : (step wait s (answer quorum frontier r authority lower upper)).phase = .resumed)
    (hl : last ≤ frontier) : authority = true ∧ quorum ≤ heldBy last r := by
  unfold answer at h
  split at h
  next hr => exact ⟨resumes_only_with_authority h, held_of_resumes hr hl⟩
  next =>
    simp only [step] at h
    unfold onUndecided at h
    split at h
    · simp at h
    · simp [hs] at h

/-- An undecided round fences only once its witnessed lower bound reaches the stand's deadline. -/
theorem fences_only_after_witnessed_advance {wait lower upper : Nat} {s : State} (hs : s.phase = .waiting)
    (h : (onUndecided wait s lower upper).phase = .fencing) : s.deadline.getD (upper + wait) ≤ lower := by
  unfold onUndecided at h
  split at h
  · assumption
  · simp [hs] at h

/-- The first undecided round sets the deadline `wait` past its own witnessed upper bound, and does not fence. -/
theorem the_first_round_sets_the_wait {wait lower upper : Nat} {s : State} (hd : s.deadline = none)
    (hw : 0 < wait) (hi : lower ≤ upper) :
    (onUndecided wait s lower upper).deadline = some (upper + wait) ∧
      (onUndecided wait s lower upper).phase = s.phase := by
  unfold onUndecided
  simp only [hd, Option.getD_none]
  rw [ite_eq_right (by omega)]
  exact ⟨rfl, rfl⟩

/-- A later round keeps the deadline the first one set: a retry continues the same wait. -/
theorem the_deadline_is_kept {wait lower upper d : Nat} {s : State} (hd : s.deadline = some d) :
    (onUndecided wait s lower upper).deadline = some d := by
  unfold onUndecided
  simp only [hd, Option.getD_some]
  split <;> rfl

theorem run_stopped (wait : Nat) {s : State} (h : s.phase ≠ .waiting) : ∀ as, run wait s as = s
  | [] => rfl
  | _ :: _ => by simp [run, h]

/-- Progress given a witnessed time advance (the X-17 restatement): from a waiting recovery whose deadline is
    `d`, over any undecided rounds, one whose witnessed lower bound reaches `d` makes the recovery fence.
    Nothing here assumes the host scheduler is fair; X-20 supplies the round. -/
theorem progress_given_witnessed_advance (wait d : Nat) :
    ∀ (rounds : List (Nat × Nat)) (s : State), s.phase = .waiting → s.deadline = some d →
      (∃ x ∈ rounds, d ≤ x.1) →
      (run wait s (rounds.map fun x => Answer.undecided x.1 x.2)).phase = .fencing
  | [], _, _, _, hex => by simp at hex
  | x :: rounds, s, hs, hd, hex => by
    simp only [List.map_cons, run]
    rw [ite_eq_left hs]
    by_cases hx : d ≤ x.1
    · rw [run_stopped wait (s := step wait s (.undecided x.1 x.2)) (by simp [step, onUndecided, hd, hx])]
      simp [step, onUndecided, hd, hx]
    · have hex' : ∃ y ∈ rounds, d ≤ y.1 := by
        obtain ⟨y, hy, hdy⟩ := hex
        rcases List.mem_cons.mp hy with rfl | hy
        · exact absurd hdy hx
        · exact ⟨y, hy, hdy⟩
      exact progress_given_witnessed_advance wait d rounds _
        (by simp [step, onUndecided, hd, hx, hs]) (by simp [step, onUndecided, hd, hx]) hex'

/-- Nothing that depends on an unknown claim is acknowledged while the recovery waits (D10). -/
theorem nothing_acknowledged_while_undecided {s : State} (h : s.phase = .waiting) : acknowledge s = false := by
  simp [acknowledge, h]

namespace Control

/-- 09's hardest history: claim A ends at 6, claim B at 9; two members hold A, one holds B. -/
def hardest : List Stamp := [⟨false, 6, true⟩, ⟨false, 6, true⟩, ⟨false, 9, true⟩]

/-- Phase 17's judgement: a quorum through the earliest retained claim alone. -/
def earliestClaimOnly (quorum claimLast : Nat) (r : List Stamp) : Bool := decide (quorum ≤ heldBy claimLast r)

/-- The earliest claim's quorum would resume a writer whose later claim a minority holds; the frontier
    judgement does not. -/
theorem earliestClaimOnly_resumes_on_a_minority_tail :
    earliestClaimOnly 2 6 hardest = true ∧ heldBy 9 hardest < 2 ∧ resumes 2 9 hardest = false := by
  decide

/-- Counting a member that answered fenced would resume where the frontier judgement does not (D9.4). -/
def countsFenced (quorum frontier : Nat) (r : List Stamp) : Bool :=
  decide (quorum ≤ (r.filter fun m => m.onChain && m.accepted == frontier).length)

def withFence : List Stamp := [⟨true, 9, true⟩, ⟨false, 9, true⟩, ⟨false, 6, true⟩]

theorem countsFenced_resumes_past_a_fence :
    countsFenced 2 9 withFence = true ∧ resumes 2 9 withFence = false := by
  decide

/-- A seat that resumed on `Resumed` without re-checking its authority (D9.3). -/
def trustsResumed (s : State) : Answer → State
  | .resumed _ => { s with phase := .resumed }
  | a => step 2 s a

theorem trustsResumed_resumes_a_displaced_seat :
    (trustsResumed start (.resumed false)).phase = .resumed ∧
      (step 2 start (.resumed false)).phase = .displaced := by
  decide

/-- The mutant that acknowledges while the recovery waits (D10). -/
def acknowledgeWhileWaiting (s : State) : Bool := s.phase == .resumed || s.deadline.isSome

theorem acknowledgeWhileWaiting_loses_an_acknowledgement :
    (run 2 start [.undecided 0 0]).phase = .waiting ∧
      acknowledgeWhileWaiting (run 2 start [.undecided 0 0]) = true ∧
      acknowledge (run 2 start [.undecided 0 0]) = false := by
  decide

/-- A host timer instead of witnessed time: a host clock that ran `hostElapsed` past the round fences while
    keeper-witnessed time has not advanced at all. -/
def hostTimer (wait hostElapsed : Nat) (s : State) : State :=
  if wait ≤ hostElapsed then { s with phase := .fencing } else s

theorem hostTimer_fences_before_the_deadline :
    (hostTimer 2 3 start).phase = .fencing ∧ (onUndecided 2 start 0 0).phase = .waiting := by
  decide

end Control

end RTDB.Log.LiveSettle
