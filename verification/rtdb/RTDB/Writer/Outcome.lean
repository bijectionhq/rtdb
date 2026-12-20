import Logkeeper.WriterPipeline
import RTDB.Writer.Session

namespace RTDB.Writer.Outcome

inductive Reply where
  | ack | refused | unknown
  deriving Repr, DecidableEq

structure Group where
  basis : Nat
  last : Nat
  nonempty : basis < last

inductive Pending where
  | appending (first : Nat) (uncertain : Bool)
  | checking (minimumMatch : Nat)
  | committed
  deriving Repr, DecidableEq

inductive State where
  | pending (progress : Pending)
  | finished (reply : Reply)
  deriving Repr, DecidableEq

inductive Event where
  | committed (identityMatches : Bool) (applied : Nat)
  | refused (identityMatches : Bool)
  | unavailable (identityMatches : Bool)
  | checked (head : Nat) (matched : Option Nat) (mine : Bool) (applied : Nat)
  | applied (through : Nat)
  | authorityLost
  deriving Repr, DecidableEq

def begin (group : Group) : State := .pending (.appending (group.basis + 1) false)

private def finish (reply : Reply) : State × Option Reply := (.finished reply, some reply)

private def ackWhenApplied (group : Group) (applied : Nat) : State × Option Reply :=
  if Session.ackIfApplied group.last applied true then finish .ack else (.pending .committed, none)

def step (group : Group) (state : State) (event : Event) : State × Option Reply :=
  match state, event with
  | .finished _, _ => (state, none)
  | .pending _, .authorityLost => finish .unknown
  | .pending (.appending _ _), .committed true applied => ackWhenApplied group applied
  | .pending (.appending first uncertain), .refused true =>
    finish (if Session.canRefuse uncertain (first == group.basis + 1) then .refused else .unknown)
  | .pending (.appending first _), .unavailable true => (.pending (.checking (first - 1)), none)
  | .pending (.checking minimumMatch), .checked head matched mine applied =>
    let matching := matched.filter (minimumMatch ≤ ·)
    if !mine then finish .unknown
    else match Session.afterUnavailable group.basis group.last head matching mine with
      | .committed => ackWhenApplied group applied
      | .resend first => (.pending (.appending first true), none)
      | .unknown => finish .unknown
  | .pending .committed, .applied through => ackWhenApplied group through
  | _, _ => (state, none)

private theorem reply_finishes (group : Group) (state : State) (event : Event) {reply : Reply}
    (reported : (step group state event).2 = some reply) : (step group state event).1 = .finished reply := by
  cases state with
  | finished previous => cases event <;> simp [step] at reported
  | pending progress =>
    cases progress <;> cases event <;> simp [step, finish, ackWhenApplied] at reported ⊢
    all_goals repeat' first | (solve | simp_all) | (split at reported)

def advance (group : Group) (state : State) (events : List Event) : List Reply :=
  match events with
  | [] => []
  | event :: rest => (step group state event).2.toList ++ advance group (step group state event).1 rest

private theorem finished_silent (group : Group) (reply : Reply) (events : List Event) :
    advance group (.finished reply) events = [] := by
  induction events with
  | nil => rfl
  | cons event rest ih => cases event <;> simp [advance, step, ih]

theorem at_most_one_reply (group : Group) (state : State) (events : List Event) :
    (advance group state events).length ≤ 1 := by
  induction events generalizing state with
  | nil => simp [advance]
  | cons event rest ih =>
    cases report : (step group state event).2 with
    | none => simpa [advance, report] using ih (step group state event).1
    | some reply => simp [advance, report, reply_finishes group state event report, finished_silent]

theorem refusal_needs_an_original_attempt (group : Group) {first : Nat} {uncertain : Bool}
    (report : (step group (.pending (.appending first uncertain)) (.refused true)).2 = some .refused) :
    uncertain = false ∧ first = group.basis + 1 := by
  cases uncertain <;> simp [step, finish, Session.canRefuse] at report ⊢ <;> exact report

theorem commit_waits_for_apply (group : Group) {first applied : Nat} {uncertain : Bool}
    (behind : applied < group.last) :
    step group (.pending (.appending first uncertain)) (.committed true applied) =
      (.pending .committed, none) := by
  simp [step, ackWhenApplied, Session.ackIfApplied, RTDB.Read.Ack.mayAcknowledge, Nat.not_le_of_lt behind]

theorem uncertain_retry_reports_unknown :
    let group : Group := ⟨4, 6, by decide⟩
    advance group (begin group) [.unavailable true, .checked 5 (some 5) true 4,
      .refused true, .applied 6] = [.unknown] := by decide

theorem committed_group_waits_for_apply_and_replies_once :
    let group : Group := ⟨4, 6, by decide⟩
    advance group (begin group) [.committed false 6, .committed true 5, .applied 5,
      .applied 6, .applied 7] = [.ack] := by decide

/-- A session can see the first writer poll and the delivered reply, not the
actor's later work. Only non-deciding attempts enter the retry prefix.
A pre-poll stop never constructs the writer future. -/
inductive Unsettled where
  | beforePoll
  | dropped
  | returned (failure : Logkeeper.WriterPipeline.Failure)

inductive Standing where
  | clean | inDoubt
  deriving DecidableEq

def afterSend (prior : Standing) : Unsettled → Standing
  | .beforePoll | .returned .definite => prior
  | .dropped | .returned .unknown => .inDoubt

theorem doubt_absorbing (later : List Unsettled) :
    later.foldl afterSend .inDoubt = .inDoubt := by
  induction later with
  | nil => rfl
  | cons attempt later ih =>
    cases attempt with
    | returned failure => cases failure <;> exact ih
    | beforePoll => exact ih
    | dropped => exact ih

/-- Starting clean with no intervening occupied-key observation, each
attempt either never polled or returned an explicit definite failure
exactly when the undecided prefix remains clean. Absence of a delivered
reply cannot be substituted for either observation. -/
theorem clean_prefix (attempts : List Unsettled) :
    attempts.foldl afterSend .clean = .clean ↔
      ∀ attempt ∈ attempts, attempt = .beforePoll ∨ attempt = .returned .definite := by
  induction attempts with
  | nil => simp
  | cons attempt attempts ih =>
    rw [List.foldl_cons, List.forall_mem_cons]
    cases attempt with
    | beforePoll => simp [afterSend, ih]
    | dropped => simp [afterSend, doubt_absorbing]
    | returned failure =>
      cases failure with
      | definite => simp [afterSend, ih]
      | unknown => simp [afterSend, doubt_absorbing]

open Logkeeper.WriterPipeline (abandon observe worker_interrupted)

/-- With no transaction receipt, even physical commit still needs apply.
A waiting caller can use an explicit withdrawal for this send only. -/
def withoutReceipt : Option Logkeeper.WriterPipeline.Outcome → Unsettled
  | none => .dropped
  | some .definite => .returned .definite
  | some .unknown | some .committed => .returned .unknown

theorem abandoned_send {width : Nat} (nonempty : width ≠ 0) (sent : List Nat)
    (unsent : Nat) (later : List Unsettled) :
    let claimed := (abandon none (width :: sent) unsent).head?
    let queued := (abandon none [] (unsent + 1)).head?
    (withoutReceipt (observe true claimed) :: later).foldl afterSend .clean = .inDoubt ∧
    afterSend .clean (withoutReceipt (observe true queued)) = .clean ∧
    afterSend .inDoubt (withoutReceipt (observe true queued)) = .inDoubt ∧
    afterSend .clean (withoutReceipt (observe false claimed)) = .inDoubt ∧
    afterSend .clean (withoutReceipt (observe false queued)) = .inDoubt ∧
    afterSend .clean (withoutReceipt (observe true none)) = .inDoubt := by
  obtain ⟨held, withdrawn, _, closed, _⟩ := worker_interrupted nonempty sent unsent
  dsimp only
  rw [held, withdrawn, closed]
  exact ⟨doubt_absorbing later, rfl, rfl, rfl, rfl, rfl⟩

/-- The queued actor can finish either way after the caller stops polling.
An unpolled send did not enter the queue and preserves earlier doubt. -/
theorem dropped_reply_pair (later : List Unsettled) :
    let group : Group := ⟨4, 6, by decide⟩
    advance group (begin group) [.committed true 6] = [.ack] ∧
    advance group (begin group) [.refused true] = [.refused] ∧
    afterSend .clean .beforePoll = .clean ∧
    afterSend .inDoubt .beforePoll = .inDoubt ∧
    (Unsettled.dropped :: .returned .definite :: later).foldl afterSend .clean = .inDoubt := by
  dsimp only
  exact ⟨by decide, by decide, rfl, rfl, doubt_absorbing later⟩

end RTDB.Writer.Outcome
