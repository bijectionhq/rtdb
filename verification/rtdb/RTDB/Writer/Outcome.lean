import Logkeeper.WriterPipeline
import RTDB.Writer.Session

namespace RTDB.Writer.Outcome

inductive Reply where
  | ack | refused | unknown
  deriving Repr, DecidableEq

structure Group where
  sender : Nat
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
  | committed (installed applied : Nat)
  | refused (installed : Nat)
  | unavailable (installed : Nat)
  | checked (head : Nat) (matched : Option Nat) (installed : Nat) (applied : Nat)
  | applied (installed through : Nat)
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
  | .pending (.appending _ _), .committed installed applied =>
    if installed = group.sender then ackWhenApplied group applied else finish .unknown
  | .pending (.appending first uncertain), .refused installed =>
    if installed ≠ group.sender then finish .unknown
    else finish (if Session.canRefuse uncertain (first == group.basis + 1) then .refused else .unknown)
  | .pending (.appending first _), .unavailable installed =>
    if installed ≠ group.sender then finish .unknown else (.pending (.checking (first - 1)), none)
  | .pending (.checking minimumMatch), .checked head matched installed applied =>
    let matching := matched.filter (minimumMatch ≤ ·)
    if installed ≠ group.sender then finish .unknown
    else match Session.afterUnavailable group.basis group.last head matching true with
      | .committed => ackWhenApplied group applied
      | .resend first => (.pending (.appending first true), none)
      | .unknown => finish .unknown
  | .pending .committed, .applied installed through =>
    if installed = group.sender then ackWhenApplied group through else finish .unknown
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
    (report : (step group (.pending (.appending first uncertain)) (.refused group.sender)).2 = some .refused) :
    uncertain = false ∧ first = group.basis + 1 := by
  cases uncertain <;> simp [step, finish, Session.canRefuse] at report ⊢ <;> exact report

theorem commit_waits_for_apply (group : Group) {first applied : Nat} {uncertain : Bool}
    (behind : applied < group.last) :
    step group (.pending (.appending first uncertain)) (.committed group.sender applied) =
      (.pending .committed, none) := by
  simp [step, ackWhenApplied, Session.ackIfApplied, RTDB.Read.Ack.mayAcknowledge, Nat.not_le_of_lt behind]

theorem installed_reply (group : Group) (installed applied : Nat) :
    (step group (begin group) (.committed installed applied)).2 = some .ack ↔
      installed = group.sender ∧ group.last ≤ applied := by
  have positive : 0 < group.last := Nat.lt_of_le_of_lt (Nat.zero_le _) group.nonempty
  by_cases same : installed = group.sender <;> by_cases covered : group.last ≤ applied <;>
    simp [step, begin, same, covered, ackWhenApplied, Session.ackIfApplied,
      RTDB.Read.Ack.mayAcknowledge, positive, finish]

/-- At the preparation boundary one sealed record occupies one position.
The lengths here are physical payload lengths, independent of retry keys. -/
def sealedGroup (sender basis : Nat) (prior : List (List UInt8)) (record : List UInt8)
    (later : List (List UInt8)) : Group :=
  ⟨sender, basis, basis + (prior ++ record :: later).length, by simp <;> omega⟩

def recordCharges (records : List (List UInt8)) : List Nat :=
  records.map fun bytes => max bytes.length 1

/-- LogBudget.admit after choosing the class limit; the retained stock is always known. -/
def admitRecords (held reserve limit : Nat) (records : List (List UInt8)) : Option Nat :=
  let bytes := (recordCharges records).sum
  if bytes + reserve ≤ limit - held then some (held + bytes) else none

/-- A prefix can be accounted separately, but cannot acknowledge even its
last member on behalf of the remaining group.
The admission reserve buys headroom and is never part of a member's charge. -/
theorem sealed_member_accounting (sender basis installed applied held reserve limit : Nat)
    (prior : List (List UInt8)) (record : List UInt8) (later : List (List UInt8))
    (next : Nat)
    (admitted : admitRecords held reserve limit (prior ++ record :: later) = some next) :
    let group := sealedGroup sender basis prior record later
    let charges := recordCharges (prior ++ record :: later)
    charges.length = group.last - group.basis ∧
    charges[prior.length]? = some (max record.length 1) ∧
    next = held + (recordCharges prior).sum + max record.length 1 + (recordCharges later).sum ∧
    next + reserve ≤ limit ∧
    ((step group (begin group) (.committed installed applied)).2 = some .ack ↔
      installed = sender ∧ basis + prior.length + 1 + later.length ≤ applied) := by
  dsimp only
  simp only [admitRecords, recordCharges, List.map_append, List.sum_append, List.map_cons, List.sum_cons] at admitted
  split at admitted
  · have charged := Option.some.inj admitted
    refine ⟨by simp [sealedGroup, recordCharges], ?_, ?_, by omega, ?_⟩
    · rw [recordCharges, List.map_append, List.getElem?_append_right (by simp)]
      simp
    · unfold recordCharges
      omega
    · rw [installed_reply]
      simp only [sealedGroup, List.length_append, List.length_cons]
      omega
  · contradiction

theorem equal_count_and_total_do_not_identify_the_member :
    let a := recordCharges [[1], [2, 3]]
    let b := recordCharges [[2, 3], [1]]
    a.length = b.length ∧ a.sum = b.sum ∧ a[1]? ≠ b[1]? := by decide

/-- The sending writer allocation survives an in-place roll.
A replacement cannot release the old callback, even after installing the identical prefix. -/
theorem replaced_during_apply (group : Group) (installed applied : Nat)
    (changed : installed ≠ group.sender) :
    step group (.pending .committed) (.applied installed applied) = (.finished .unknown, some .unknown) := by
  simp [step, changed, finish]

theorem uncertain_retry_reports_unknown :
    let group : Group := ⟨7, 4, 6, by decide⟩
    advance group (begin group) [.unavailable 7, .checked 5 (some 5) 7 4,
      .refused 7, .applied 7 6] = [.unknown] := by decide

theorem committed_group_waits_for_apply_and_replies_once :
    let group : Group := ⟨7, 4, 6, by decide⟩
    advance group (begin group) [.committed 7 5, .applied 7 5,
      .applied 7 6, .applied 7 7] = [.ack] := by decide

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

/-- Cuts of an unanswered local order. Reserve and prefetch are inside
the first poll. Only send_boxed_work transfers ownership. Resource
admission and publication are later actor actions. -/
inductive OrderCut where
  | unpolled | preparing | queued | admitted | published

def OrderCut.observation : OrderCut → Unsettled
  | .unpolled => .beforePoll
  | .preparing | .queued | .admitted | .published => .dropped

def OrderCut.handedOff : OrderCut → Bool
  | .unpolled | .preparing => false
  | .queued | .admitted | .published => true

def OrderCut.reserved : OrderCut → Bool
  | .unpolled | .preparing | .queued => false
  | .admitted | .published => true

theorem queue_does_not_imply_admission :
    OrderCut.queued.handedOff = OrderCut.admitted.handedOff ∧
    OrderCut.queued.observation = OrderCut.admitted.observation ∧
    OrderCut.queued.reserved = false ∧ OrderCut.admitted.reserved = true := ⟨rfl, rfl, rfl, rfl⟩

theorem poll_cannot_locate_handoff
    (predict : Unsettled → Bool) :
    ¬ ∀ cut : OrderCut, predict cut.observation = cut.handedOff := by
  intro knows
  have impossible : false = true := (knows .preparing).symm.trans (knows .published)
  contradiction

theorem unanswered_prefix (cut : OrderCut) (polled : cut ≠ .unpolled)
    (later : List Unsettled) :
    (cut.observation :: later).foldl afterSend .clean = .inDoubt := by
  cases cut with
  | unpolled => contradiction
  | preparing | queued | admitted | published => exact doubt_absorbing later

theorem unanswered_then_refused (cut : OrderCut) (polled : cut ≠ .unpolled)
    (later : List Unsettled) :
    (cut.observation :: .returned .definite :: later).foldl afterSend .clean = .inDoubt :=
  unanswered_prefix cut polled (.returned .definite :: later)

/-- The queued actor can finish either way after the caller stops polling.
An unpolled send did not enter the queue and preserves earlier doubt. -/
theorem dropped_reply_pair (later : List Unsettled) :
    let group : Group := ⟨7, 4, 6, by decide⟩
    advance group (begin group) [.committed 7 6] = [.ack] ∧
    advance group (begin group) [.refused 7] = [.refused] ∧
    afterSend .clean .beforePoll = .clean ∧
    afterSend .inDoubt .beforePoll = .inDoubt ∧
    (OrderCut.published.observation :: .returned .definite :: later).foldl afterSend .clean = .inDoubt := by
  dsimp only
  exact ⟨by decide, by decide, rfl, rfl, unanswered_then_refused .published (by intro h; cases h) later⟩

end RTDB.Writer.Outcome
