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

end RTDB.Writer.Outcome
