import RTDB.Log.Contract
import Logkeeper.WriterPipeline
import RTDB.Writer.Session

namespace RTDB.Writer.Outcome

/-- Local judgments depend on the applied cut of their own database.
Only stored receipts can also use the shared history of an ancestor. -/
def coversCut (same : Bool) (judged applied : Nat) : Prop :=
  same = true ∧ judged ≤ applied

def awaitsCut (same : Bool) (judged applied : Nat) : Prop :=
  same = true ∧ applied < judged

def holdsReceipt (same inherited : Bool) (origin applied : Nat) : Prop :=
  origin ≤ applied ∧ (same = true ∨ inherited = true)

def unappended (replayed same : Bool) (judged applied : Nat) : Prop :=
  replayed = false ∧ coversCut same judged applied

theorem held_foreign_receipt_neither_waits_nor_releases {inherited replayed : Bool} {origin applied : Nat}
    (held : holdsReceipt false inherited origin applied) :
    inherited = true ∧ origin ≤ applied ∧ ¬ awaitsCut false origin applied ∧
      ¬ unappended replayed false origin applied := by
  simp [holdsReceipt] at held
  exact ⟨held.2, held.1, by simp [awaitsCut], by simp [unappended, coversCut]⟩

theorem waiting_until_applied (judged applied : Nat) :
    awaitsCut true judged applied ↔ ¬ unappended false true judged applied := by
  simp [awaitsCut, unappended, coversCut, Nat.not_le]

theorem released_stays_released {same replayed : Bool} {judged applied later : Nat}
    (released : unappended replayed same judged applied) (extendsTo : applied ≤ later) :
    replayed = false ∧ unappended replayed same judged later ∧ ¬ awaitsCut same judged later := by
  obtain ⟨original, own, covered⟩ := released
  have reached := Nat.le_trans covered extendsTo
  exact ⟨original, ⟨original, own, reached⟩, fun waiting => Nat.not_lt_of_le reached waiting.2⟩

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

/-- Non-deciding observations within a call. A pre-poll stop never
constructs the writer future. A selected-history miss leaves any earlier
doubt intact. A hit shows occupation without comparing the intent. -/
inductive Unsettled where
  | beforePoll
  | dropped
  | returned (failure : Logkeeper.WriterPipeline.Failure)
  | status (occupied : Bool)

inductive Standing where
  | clean | inDoubt
  deriving DecidableEq

def afterSend (prior : Standing) : Unsettled → Standing
  | .beforePoll | .returned .definite | .status false => prior
  | .dropped | .returned .unknown | .status true => .inDoubt

theorem doubt_absorbing (later : List Unsettled) :
    later.foldl afterSend .inDoubt = .inDoubt := by
  induction later with
  | nil => rfl
  | cons attempt later ih =>
    cases attempt with
    | returned failure => cases failure <;> exact ih
    | status occupied => cases occupied <;> exact ih
    | beforePoll => exact ih
    | dropped => exact ih

/-- The exact clean prefixes include only certain status misses, unpolled
attempts and delivered definite refusals. A failed refresh cannot supply
a certain miss and terminates the lookup before resolution. -/
theorem clean_prefix (attempts : List Unsettled) :
    attempts.foldl afterSend .clean = .clean ↔
      ∀ attempt ∈ attempts,
        attempt = .beforePoll ∨ attempt = .status false ∨ attempt = .returned .definite := by
  induction attempts with
  | nil => simp
  | cons attempt attempts ih =>
    rw [List.foldl_cons, List.forall_mem_cons]
    cases attempt with
    | beforePoll => simp [afterSend, ih]
    | dropped => simp [afterSend, doubt_absorbing]
    | status occupied => cases occupied <;> simp [afterSend, doubt_absorbing, ih]
    | returned failure =>
      cases failure with
      | definite => simp [afterSend, ih]
      | unknown => simp [afterSend, doubt_absorbing]

/-! ## Observing an in-flight call

The observation is the standing exposed to cancellation, including the
legality of the continuation. Each send owns one poll and at most one
reply. The alphabet includes neither final decisions nor the retry clock. -/

namespace Poll

inductive Cursor where
  | idle (prior : Standing)
  | waiting (saved : Standing)

inductive Action where
  | start
  | status (occupied : Bool)
  | drop
  | reply (failure : Logkeeper.WriterPipeline.Failure)

def report : Cursor → Standing
  | .idle prior => prior
  | .waiting _ => .inDoubt

def step : Cursor → Action → Option Cursor
  | .idle prior, .start => some (.waiting prior)
  | .idle prior, .status hit => some (.idle (afterSend prior (.status hit)))
  | .waiting _, .drop => some (.idle .inDoubt)
  | .waiting saved, .reply .definite => some (.idle saved)
  | .waiting _, .reply .unknown => some (.idle .inDoubt)
  | _, _ => none

def run (s : Cursor) : List Action → Option Cursor
  | [] => some s
  | a :: rest => (step s a).bind (fun t => run t rest)

theorem run_append (s : Cursor) (first last : List Action) :
    run s (first ++ last) = (run s first).bind (fun t => run t last) := by
  induction first generalizing s with
  | nil => rfl
  | cons a rest ih =>
    simp only [List.cons_append, run]
    cases step s a with
    | none => rfl
    | some t => exact ih t

def expand : Unsettled → List Action
  | .beforePoll => []
  | .status hit => [.status hit]
  | .dropped => [.start, .drop]
  | .returned result => [.start, .reply result]

/-- Every completed sequence, including drops, agrees with the small
summary used at the call's retry boundaries. -/
theorem run_expanded (events : List Unsettled) (prior : Standing) :
    run (.idle prior) (events.flatMap expand) =
      some (.idle (events.foldl afterSend prior)) := by
  induction events generalizing prior with
  | nil => rfl
  | cons a rest ih =>
    rw [List.flatMap_cons, run_append, List.foldl_cons]
    have one : run (.idle prior) (expand a) = some (.idle (afterSend prior a)) := by
      cases a with
      | returned result => cases result <;> rfl
      | _ => rfl
    rw [one]
    exact ih _

def answer (s : Cursor) (future : List Action) : Option Standing :=
  (run s future).map report

/-- A zero-action observation and one definite reply separate every
pair. Both waiting states report uncertainty until that reply arrives. -/
theorem probes_iff (s t : Cursor) :
    (answer s [] = answer t [] ∧
      answer s [.reply .definite] = answer t [.reply .definite]) ↔ s = t := by
  cases s <;> cases t <;> simp [answer, run, step, report]

theorem observations_iff (s t : Cursor) :
    (∀ future, answer s future = answer t future) ↔ s = t := by
  constructor
  · intro same
    exact (probes_iff s t).mp ⟨same [], same [.reply .definite]⟩
  · rintro rfl _
    rfl

def initial := Cursor.idle .clean

theorem histories_iff {a b : List Action} {s t : Cursor}
    (left : run initial a = some s) (right : run initial b = some t) :
    (∀ w, answer initial (a ++ w) = answer initial (b ++ w)) ↔ s = t := by
  rw [← observations_iff]
  simp only [answer, run_append, left, right, Option.bind_some]

/-- At the boundaries between attempts exactly one bit suffices, even
when the future can interrupt a send. -/
theorem stable_iff (a b : List Unsettled) :
    (∀ w, answer initial (a.flatMap expand ++ w) = answer initial (b.flatMap expand ++ w)) ↔
      a.foldl afterSend .clean = b.foldl afterSend .clean := by
  rw [histories_iff (run_expanded a .clean) (run_expanded b .clean), Cursor.idle.injEq]

theorem saved_required :
    let a := Cursor.waiting .clean
    let b := Cursor.waiting .inDoubt
    report a = report b ∧ answer a [.reply .definite] ≠ answer b [.reply .definite] :=
  ⟨rfl, by intro impossible; cases impossible⟩

def reach : Cursor → List Action
  | .idle .clean => []
  | .idle .inDoubt => [.status true]
  | .waiting .clean => [.start]
  | .waiting .inDoubt => [.status true, .start]

theorem reachable (s : Cursor) : run initial (reach s) = some s := by
  cases s with
  | idle prior | waiting prior => cases prior <;> rfl

/-- Any implementation answering cancellation after arbitrary later
interactions has at least four distinguishable representations. The
saved state resides in the outstanding future in `Submitting::send`. -/
theorem lower_bound {S : Type} (store : List Action → S)
    (query : S → List Action → Option Standing)
    (correct : ∀ h s, run initial h = some s →
      ∀ w, query (store h) w = answer initial (h ++ w)) :
    Function.Injective (fun s => store (reach s)) := by
  intro a b equal
  apply (histories_iff (reachable a) (reachable b)).mp
  intro w
  rw [← correct _ _ (reachable a), ← correct _ _ (reachable b), show store (reach a) = store (reach b) from equal]

end Poll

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
