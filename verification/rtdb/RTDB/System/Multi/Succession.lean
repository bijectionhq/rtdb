import RTDB.Serve.Lease
import RTDB.System.Multi.SeatOwnership

/-! How one head follows another, for every caller of the head register.

`cell/src/lifecycle/succession.rs` decides where a head leaves an act, `SealOver::admit` which writer a seal may replace,
and `log/src/scoped_head.rs` `put_head` which seal the register admits, by `held_back` over a marked head. This module states the three together over any
sequence of writes, so that no law depends on which caller sent one.

`Reg.apply` restates the register's checks by reading. It leaves out what a seal needs beyond them: a `Hot` head is sealed
only over the fences of a keeper quorum, which refuses while a keeper hears the writer. So a law that a write is
refused holds in production, and `every_quarantine_can_be_dropped` says that the register and the routes always leave a
way, not that the keepers answer. -/

set_option autoImplicit false

namespace RTDB.System.Multi.Succession

/-! ## The production decisions (link area `seat_ownership`) -/

inductive Stage where
  | hot | cold | ended
  deriving DecidableEq

def headStage (ended parked : Bool) : Stage :=
  if ended then .ended else if parked then .cold else .hot

inductive Stand where
  | elsewhere | ended | other | here | parked
  deriving DecidableEq

def stand (inPool : Bool) (stage : Stage) (mine : Bool) : Stand :=
  if inPool then
    match stage with
    | .ended => .ended
    | .cold => .parked
    | .hot => if mine then .here else .other
  else .elsewhere

theorem ended_overrides_log (parked mine : Bool) :
    stand true (headStage true parked) mine = .ended := by
  rfl

inductive EndRoute where
  | parked | disputed | lastHot | refused
  deriving DecidableEq

/-- `last` says that no writer can park the head: only an End fits over it, or no writer of the database can open. -/
def endRoute (stage : Stage) (quarantined last : Bool) : EndRoute :=
  match stage with
  | .cold => .parked
  | .ended => .refused
  | .hot => if quarantined then .disputed else if last then .lastHot else .refused

/-- Whether a fork whose attach chose another pool ends by itself: only a marked one that no name or directory entry
reaches. No Move takes its head and no operator reaches its mark. -/
def endsUnplaced (quarantined placedElsewhere routed : Bool) : Bool := quarantined && placedElsewhere && !routed

inductive LossRoute where
  | declare | sealedOnward | unproven | declared | notLost | notHot
  deriving DecidableEq

def lossRoute (stage : Stage) (covered onward declared : Bool) : LossRoute :=
  match stage with
  | .hot => if covered then .declare else if onward then .sealedOnward else .unproven
  | .cold => .notLost
  | .ended => if declared then .declared else .notHot

/-- The one wait of a declared loss takes at most half of its call. -/
def lossWaitFits (wait call : Nat) : Bool := decide (2 * wait ≤ call)

/-- Deployment admission uses the microsecond budget of a 64-bit call. -/
def lossBudgetFits (wait call : Nat) : Bool :=
  lossWaitFits wait (min call 18_446_744_073_709_551_615)

inductive MoveStep where
  | fenced | adopted
  deriving DecidableEq

def moveStep (source destination : Bool) (version lastSeal cut : Nat) : Option MoveStep :=
  if source = true ∧ version = cut then some .fenced
  else if destination = true ∧ lastSeal = cut + 1 then some .adopted
  else none

inductive Landing where
  | sealed (selected exact : Bool) | another | unclear
  deriving DecidableEq

inductive Adoption where
  | adopted | lost | unsettled
  deriving DecidableEq

def adoption (landing : Landing) (committed : Bool) : Adoption :=
  match landing with
  | .sealed selected exact =>
    if selected then .adopted else if exact && !committed then .lost else .unsettled
  | .another => if committed then .unsettled else .lost
  | .unclear => .unsettled

inductive MoveRefusal where
  | refused | retire | stands
  deriving DecidableEq

/-- `move_refusal`: what a desk may do with an admitted move whose source act failed. `MoveStates` composes it with the
route and the head. `selected` is the step of this move that the head selects: a fenced head is taken back by the mark, and an
adopted one never. -/
def moveRefusal (ended retired quarantined : Bool) (selected : Option MoveStep) : MoveRefusal :=
  match selected with
  | some .fenced => .retire
  | some .adopted => .stands
  | none => if ended || retired then .refused else if quarantined then .retire else .stands

/-! ## The plan of a declared loss

An operator repeats a declaration under one retry key. `LifecycleDesk::declare_loss` records a plan under the key, and
`loss_call` decides each call from that record and from the head that the node reads. The record is created only where none
stands, and it lies in the control scope, whose receipts have no watermark, so nothing removes it (shell rules
`lifecycle-receipts`). -/

inductive LossRecord where
  | absent | other | unplanned
  | planned (successor version : Nat)
  deriving DecidableEq

inductive LostHead where
  | unread
  | open_ (version : Nat)
  | lost (successor : Nat) (sameOrder : Bool)
  | ended
  deriving DecidableEq

inductive LossCall where
  | record
  | dispatch (successor version : Nat)
  | act | answer | superseded | conflict | unsettled | ended
  deriving DecidableEq

/-- `loss_call`: the one next step of a call. -/
def lossCall (record : LossRecord) (head : LostHead) : LossCall :=
  match record with
  | .absent => .record
  | .other => .conflict
  | .unplanned => .unsettled
  | .planned successor version =>
    match head with
    | .unread => .dispatch successor version
    | .open_ found => if found = version then .act else .superseded
    | .lost named sameOrder => if named = successor ∧ sameOrder = true then .answer else .ended
    | .ended => .ended

/-- What a retry key fixes: the successor and the version of the lost head. -/
structure LossPlan where
  successor : Nat
  version : Nat
  deriving DecidableEq

def LossPlan.held : Option LossPlan → LossRecord
  | none => .absent
  | some plan => .planned plan.successor plan.version

/-- One step of any call under the key, in any order between the calls. -/
inductive PlanStep where
  /-- Record a plan of the call's own, if `lossCall` says so. -/
  | create (fresh : LossPlan)
  /-- Read the record and send the plan that `lossCall` answers. -/
  | dispatch

/-- The plans that the steps send to a node. -/
def dispatched : Option LossPlan → List PlanStep → List LossPlan
  | _, [] => []
  | recorded, .create fresh :: rest =>
    dispatched (if lossCall (LossPlan.held recorded) .unread = .record then some fresh else recorded) rest
  | recorded, .dispatch :: rest =>
    match lossCall (LossPlan.held recorded) .unread with
    | .dispatch successor version => ⟨successor, version⟩ :: dispatched recorded rest
    | _ => dispatched recorded rest

theorem a_recorded_plan_is_the_only_one {plan : LossPlan} {steps : List PlanStep} :
    ∀ each ∈ dispatched (some plan) steps, each = plan := by
  induction steps with
  | nil => intro each found; cases found
  | cons step rest ih =>
    intro each found
    cases step with
    | create fresh => exact ih each (by simpa [dispatched, LossPlan.held, lossCall] using found)
    | dispatch =>
      have found : each = plan ∨ each ∈ dispatched (some plan) rest := by
        simpa [dispatched, LossPlan.held, lossCall] using found
      rcases found with first | later
      · exact first
      · exact ih each later

/-- **One key, one successor.** No two dispatches under one retry key carry different plans, however the calls interleave. -/
theorem one_retry_key_gives_one_successor {steps : List PlanStep} {first second : LossPlan}
    (one : first ∈ dispatched none steps) (two : second ∈ dispatched none steps) : first = second := by
  induction steps with
  | nil => cases one
  | cons step rest ih =>
    cases step with
    | create fresh =>
      have opened : dispatched none (.create fresh :: rest) = dispatched (some fresh) rest := by
        simp [dispatched, LossPlan.held, lossCall]
      rw [opened] at one two
      exact (a_recorded_plan_is_the_only_one first one).trans (a_recorded_plan_is_the_only_one second two).symm
    | dispatch =>
      have opened : dispatched none (.dispatch :: rest) = dispatched none rest := by
        simp [dispatched, LossPlan.held, lossCall]
      rw [opened] at one two
      exact ih one two

/-- A node acts on a plan at the recorded head version alone. -/
theorem a_loss_acts_only_at_its_recorded_version {plan : LossPlan} {head : LostHead} :
    lossCall (LossPlan.held (some plan)) head = .act ↔ head = .open_ plan.version := by
  cases head with
  | unread => simp [LossPlan.held, lossCall]
  | open_ found => by_cases same : found = plan.version <;> simp [LossPlan.held, lossCall, same]
  | lost named sameOrder =>
    by_cases same : named = plan.successor ∧ sameOrder = true <;> simp [LossPlan.held, lossCall, same]
  | ended => simp [LossPlan.held, lossCall]

/-- **One key, one answer.** Two calls under one retry key that an End answers were answered with one successor. -/
theorem answers_under_one_key_name_one_successor {steps : List PlanStep} {first second : LossPlan} {one two : Nat}
    {here there : Bool}
    (sent : first ∈ dispatched none steps) (again : second ∈ dispatched none steps)
    (answered : lossCall (LossPlan.held (some first)) (.lost one here) = .answer)
    (repeated : lossCall (LossPlan.held (some second)) (.lost two there) = .answer) : one = two := by
  have same := one_retry_key_gives_one_successor sent again
  subst same
  have left : one = first.successor := by
    by_cases named : one = first.successor
    · exact named
    · simp [LossPlan.held, lossCall, named] at answered
  have right : two = first.successor := by
    by_cases named : two = first.successor
    · exact named
    · simp [LossPlan.held, lossCall, named] at repeated
  exact left.trans right.symm

/-- **Control.** Calls that each send their own plan, as they did without a retry key, name two successors. -/
theorem calls_without_a_record_give_two_successors :
    ∃ first ∈ [PlanStep.create ⟨1, 7⟩, .create ⟨2, 7⟩].filterMap (fun | .create fresh => some fresh | .dispatch => none),
      ∃ second ∈ [PlanStep.create ⟨1, 7⟩, .create ⟨2, 7⟩].filterMap (fun | .create fresh => some fresh | .dispatch => none),
        first ≠ second :=
  ⟨⟨1, 7⟩, by simp, ⟨2, 7⟩, by simp, by decide⟩

/-- `loss_can_land`: whether the seal of a loss can still land on a head at `version`, where it replaces `sealsAt`. -/
def lossCanLand (stage : Stage) (version : Nat) (sealsAt : Option Nat) : Bool :=
  match stage with
  | .hot => match sealsAt with
    | some planned => decide (version ≤ planned)
    | none => true
  | .cold => false
  | .ended => false

/-! ## A writer whose node cannot read its key

Its reads of the segment's key have failed for `unread` microseconds. `wait` passes before it asks the ranked successor
whether that one can use its keys, and between two questions. All times of one writer are on its own clock. -/

inductive KeyQuestion where
  /-- No question is open, and the last one began so long ago. -/
  | idle (since : Option Nat)
  /-- The question that began `age` ago is over. -/
  | answered (proved : Bool) (age : Nat)
  deriving DecidableEq

inductive KeyAct where
  | keep | ask | move | alarm
  deriving DecidableEq

def keyAct (unread : Option Nat) (question : KeyQuestion) (wait good : Nat) : KeyAct :=
  match unread with
  | none => .keep
  | some unread =>
    if unread < wait then .keep
    else match question with
      | .idle (some since) => if since < wait then .keep else .ask
      | .idle none => .ask
      | .answered proved age => if proved && decide (age ≤ good) then .move else .alarm

/-- **A database moves only on a proof.** Its own node could not read the key for the whole wait, up to the read after the
answer, and the successor used its keys within `good`. -/
theorem a_key_move_has_its_reasons {unread : Option Nat} {question : KeyQuestion} {wait good : Nat}
    (moves : keyAct unread question wait good = .move) :
    ∃ failed age, unread = some failed ∧ wait ≤ failed ∧ question = .answered true age ∧ age ≤ good := by
  cases unread with
  | none => simp [keyAct] at moves
  | some failed =>
    by_cases early : failed < wait
    · simp [keyAct, early] at moves
    · cases question with
      | idle since =>
        cases since with
        | none => simp [keyAct, early] at moves
        | some since => by_cases soon : since < wait <;> simp [keyAct, early, soon] at moves
      | answered proved age =>
        cases proved with
        | false => simp [keyAct, early] at moves
        | true =>
          by_cases fresh : age ≤ good
          · exact ⟨failed, age, rfl, by omega, rfl, fresh⟩
          · simp [keyAct, early, fresh] at moves

/-- Once both waits have elapsed, an idle watch asks.
A fresh proof then moves the seat if the same outage continues through the second local test.
Both deadlines include equality, including a drain with no initial wait. -/
theorem a_due_question_and_fresh_proof_move {first second since age wait good : Nat}
    (due : wait ≤ first) (continued : first ≤ second) (spaced : wait ≤ since) (fresh : age ≤ good) :
    keyAct (some first) (.idle none) wait good = .ask ∧
    keyAct (some first) (.idle (some since)) wait good = .ask ∧
    keyAct (some second) (.answered true age) wait good = .move := by
  have ready : wait ≤ second := Nat.le_trans due continued
  simp [keyAct, Nat.not_lt.mpr due, Nat.not_lt.mpr spaced, Nat.not_lt.mpr ready, fresh]

/-- **An outage for every node moves nothing.** No node can prove its keys then, and the writers stay where they are. -/
theorem no_proof_no_move (unread : Option Nat) (question : KeyQuestion) (wait good : Nat)
    (unproved : ∀ age, question ≠ .answered true age) : keyAct unread question wait good ≠ .move := by
  intro moves
  obtain ⟨_, age, _, _, proved, _⟩ := a_key_move_has_its_reasons moves
  exact unproved age proved

/-- **A database does not go round.** The node that took it at `moved` read the key of the segment before to open it, and
its own failures begin later, at `failed`. So its next move on this rule, at `now`, is at least a whole wait after. -/
theorem key_moves_are_a_wait_apart {moved failed now wait good : Nat} {question : KeyQuestion}
    (opened : moved ≤ failed) (past : failed ≤ now)
    (moves : keyAct (some (now - failed)) question wait good = .move) : moved + wait ≤ now := by
  obtain ⟨length, _, same, waited, _, _⟩ := a_key_move_has_its_reasons moves
  have : now - failed = length := Option.some.inj same
  omega

/-- **Control.** The rule that moves a database after the wait alone. -/
def keyActOnTime (unread : Option Nat) (wait : Nat) : KeyAct :=
  match unread with
  | none => .keep
  | some unread => if unread < wait then .keep else .move

/-- **Control.** Time alone moves a database in an outage for every node, to a node that cannot open it either. -/
theorem time_alone_moves_in_an_outage :
    keyActOnTime (some 35_000_000) 35_000_000 = .move ∧
      keyAct (some 35_000_000) (.answered false 0) 35_000_000 30_000_000 = .alarm := by
  decide

/-! ## The time of a declared loss

The call that asks for a loss ends after `ACT_TIMEOUT`, on the clock of the control process. Inside it Logkeeper
waits one quiet window for the head lease of the writer, before the End lands. The wait is not stored, so a call that ends
inside it leaves nothing for the next one to continue. All times are in microseconds. -/

/-- The admission check leaves the full wait in the budget even before narrowing the durations. -/
theorem admission_preserves_the_full_wait {wait call : Nat} (fits : lossBudgetFits wait call = true) :
    lossWaitFits wait call = true ∧ 2 * wait < 18_446_744_073_709_551_616 := by
  simp only [lossBudgetFits, lossWaitFits, decide_eq_true_iff, Nat.le_min] at fits ⊢
  omega

/-- **A declared loss has room to answer.** `real` is the true time of the wait, on a node clock that runs slow by at most
5000 parts per million, the largest rate any policy admits. `counted` is what the control process counts meanwhile, on a
clock that runs fast by as much. 49 hundredths of the call are left for the fences, the birth and the head write. That
those fit is a premise (`RestFits`). -/
theorem the_loss_wait_leaves_the_call_room {wait real counted : Nat}
    (fits : lossWaitFits wait Serve.Lease.defaultDeadline = true)
    (slept : real * (Serve.Lease.scale - 5000) ≤ (wait + 2) * Serve.Lease.scale)
    (clock : counted * Serve.Lease.scale ≤ real * (Serve.Lease.scale + 5000) + 2 * Serve.Lease.scale) :
    100 * counted ≤ 51 * Serve.Lease.defaultDeadline := by
  have hfit : 2 * wait ≤ Serve.Lease.defaultDeadline := of_decide_eq_true fits
  simp only [Serve.Lease.defaultDeadline, Serve.Lease.scale] at hfit slept clock ⊢
  omega

/-- **The other half of the call** (premise X-29). `rest` is what the control process counts for everything but the
wait: the reads and the hold before them, the recovery of a boundary, the successor's birth, the fences and the head write. -/
def RestFits (rest : Nat) : Prop := 100 * rest ≤ 49 * Serve.Lease.defaultDeadline

/-- **A declared loss answers its call**, given `RestFits`. Without it a call can end first. That costs time and not
safety: a call under the same retry key continues with the same successor. -/
theorem a_declared_loss_answers_its_call {wait real counted rest : Nat}
    (fits : lossWaitFits wait Serve.Lease.defaultDeadline = true)
    (slept : real * (Serve.Lease.scale - 5000) ≤ (wait + 2) * Serve.Lease.scale)
    (clock : counted * Serve.Lease.scale ≤ real * (Serve.Lease.scale + 5000) + 2 * Serve.Lease.scale)
    (premise : RestFits rest) :
    counted + rest ≤ Serve.Lease.defaultDeadline := by
  have waited := the_loss_wait_leaves_the_call_room fits slept clock
  unfold RestFits at premise
  omega

/-- **Control.** The limits of the single steps do not give `RestFits`. Two register operations that each take their whole
limit of 45 s (Logkeeper `net/src/s3_objects.rs`, `OPERATION_LIMIT`) already break it. -/
theorem two_slow_register_operations_do_not_fit : ¬ RestFits (2 * 45_000_000) := by
  unfold RestFits
  decide

/-- **Control.** With a quiet window of 119 s the wait ends inside the call and leaves 0.4 s for everything else. The admitted
relation refuses it. -/
theorem a_wait_inside_the_call_can_leave_no_room :
    Serve.Lease.inflatedWait 119_000_000 5000 < Serve.Lease.defaultDeadline ∧
      Serve.Lease.defaultDeadline < Serve.Lease.inflatedWait 119_000_000 5000 + 500_000 ∧
      lossWaitFits (Serve.Lease.inflatedWait 119_000_000 5000) Serve.Lease.defaultDeadline = false := by
  decide

/-- The largest admitted quiet window in whole milliseconds. The Terraform module admits less, because the keeper fleet that
it takes from Logkeeper does. -/
theorem the_largest_quiet_window :
    lossWaitFits (Serve.Lease.inflatedWait 59_699_000 5000) Serve.Lease.defaultDeadline = true ∧
      lossWaitFits (Serve.Lease.inflatedWait 59_700_000 5000) Serve.Lease.defaultDeadline = false := by
  decide

/-! ## The seal permission (`SealOver::admit`, restated from its Verus contract) -/

inductive Permit (K : Type) where
  | own
  | absent (version : Nat) (writer : K)
  | handed (version : Nat) (writer : K)
  | unborn (version : Nat)

def Permit.covers {K : Type} [DecidableEq K] (version : Nat) (hot : K) : Permit K → Bool
  | .own => false
  | .absent judged writer => decide (judged = version) && decide (hot = writer)
  | .handed judged writer => decide (judged = version) && decide (hot = writer)
  | .unborn judged => decide (judged = version)

def Permit.isHanded {K : Type} : Permit K → Bool
  | .handed _ _ => true
  | _ => false

/-- `hot` is the writer that the head at `version` names, or `none` if it is parked. -/
def mayReplace {K : Type} [DecidableEq K] (me : K) (version : Nat) (hot : Option K) (permit : Permit K) : Bool :=
  match hot with
  | none => !permit.isHanded
  | some writer => Permit.covers version writer permit || (decide (writer = me) && !permit.isHanded)

theorem another_writer_needs_evidence {K : Type} [DecidableEq K] {me writer : K} {version : Nat} {permit : Permit K}
    (admitted : mayReplace me version (some writer) permit = true) (foreign : writer ≠ me) :
    Permit.covers version writer permit = true := by
  simpa [mayReplace, foreign] using admitted

/-! ## The register -/

variable {K : Type}

inductive Head (K : Type) where
  | hot (writer : K) | cold | ended

def Head.stage : Head K → Stage
  | .hot _ => .hot
  | .cold => .cold
  | .ended => .ended

/-- The control record a head selects. `resume` and `move` stop every other seal until they conclude. -/
inductive Control where
  | standing | resume | move
  deriving DecidableEq

structure Reg (K : Type) where
  head : Head K
  version : Nat
  lastSeal : Nat
  marked : Bool
  control : Control

inductive Write (K : Type) where
  /-- An annex write: it may set or clear the quarantine and select a control, and keeps the head. -/
  | annex (marked : Bool) (control : Control)
  /-- An ordinary seal. `recovers` says that it recovers the held batch of an incident. -/
  | seal (next : Head K) (recovers : Bool)
  /-- The seal of the selected Resume or Move, which replaces a parked head only. A Move carries the parked image to
  its destination, so what it seals is parked too. -/
  | selected (next : Head K)

/-- The register's quarantine check on an ordinary seal over any head (`held_back`, link area `seat_ownership`). -/
def refusedByQuarantine (marked ending recovers : Bool) : Bool :=
  marked && !ending && !recovers

/-- A write compared at `expected`, or `none` where the register refuses it. -/
def Reg.apply (r : Reg K) (expected : Nat) : Write K → Option (Reg K)
  | .annex marked control =>
    if r.version = expected ∧ r.head.stage ≠ .ended then
      some { r with version := r.version + 1, marked := marked, control := control }
    else none
  | .seal next recovers =>
    if r.version = expected ∧ r.head.stage ≠ .ended ∧ r.control = .standing ∧
        refusedByQuarantine r.marked (decide (next.stage = .ended)) recovers = false then
      some ⟨next, r.version + 1, r.version + 1, r.marked, .standing⟩
    else none
  | .selected next =>
    if r.version = expected ∧ r.head.stage = .cold ∧ r.control ≠ .standing ∧
        (r.control = .move → next.stage = .cold) then
      some { r with head := next, version := r.version + 1, lastSeal := r.version + 1 }
    else none

/-- A refused write leaves the register as it was. -/
def Reg.step (r : Reg K) (write : Nat × Write K) : Reg K := (r.apply write.1 write.2).getD r

def Reg.run (r : Reg K) (writes : List (Nat × Write K)) : Reg K := writes.foldl Reg.step r

theorem step_cases (r : Reg K) (write : Nat × Write K) :
    r.step write = r ∨ r.apply write.1 write.2 = some (r.step write) := by
  unfold Reg.step
  cases r.apply write.1 write.2 with
  | none => exact .inl rfl
  | some next => exact .inr rfl

theorem apply_version {r next : Reg K} {expected : Nat} {write : Write K}
    (applied : r.apply expected write = some next) : r.version = expected ∧ next.version = expected + 1 := by
  cases write <;> simp only [Reg.apply] at applied <;> split at applied <;> cases applied
  all_goals
    rename_i ok
    exact ⟨ok.1, congrArg (· + 1) ok.1⟩

/-- Of two writes decided on one version, at most one lands. -/
theorem one_write_per_version {r next : Reg K} {expected : Nat} {first second : Write K}
    (applied : r.apply expected first = some next) : next.apply expected second = none := by
  have moved := (apply_version applied).2
  cases refused : next.apply expected second with
  | none => rfl
  | some later => have := (apply_version refused).1; omega

/-! ## The successor of a declared loss -/

/-- The seal of a loss that was planned over the head at `planned`. It replaces a hot head only (`lossRoute`). -/
def Reg.loss (r : Reg K) (planned : Nat) : Option (Reg K) :=
  if r.head.stage = .hot then r.apply planned (.seal .ended false) else none

/-- The head has left the state that the plan was made for. -/
def Reg.PastLoss (r : Reg K) (planned : Nat) : Prop :=
  planned < r.version ∨ (r.version = planned ∧ r.head.stage ≠ .hot)

theorem past_loss_stays {r : Reg K} {planned : Nat} (past : r.PastLoss planned) (writes : List (Nat × Write K)) :
    (r.run writes).PastLoss planned := by
  induction writes generalizing r with
  | nil => exact past
  | cons write rest ih =>
    show ((r.step write).run rest).PastLoss planned
    apply ih
    rcases step_cases r write with same | applied
    · rw [same]; exact past
    · have moved := apply_version applied
      rcases past with later | ⟨equal, _⟩ <;> exact .inl (by omega)

/-- **A rejected successor may end.** Once `lossCanLand` is false for a plan that was read from this head, no later state
of the head takes the seal of that plan. So no `End` names a successor that this decision ended. -/
theorem a_rejected_loss_never_lands {r : Reg K} {planned : Nat} (recorded : planned ≤ r.version)
    (rejected : lossCanLand r.head.stage r.version (some planned) = false) (writes : List (Nat × Write K)) :
    (r.run writes).loss planned = none := by
  have now : r.PastLoss planned := by
    unfold Reg.PastLoss
    by_cases hot : r.head.stage = .hot
    · rw [hot] at rejected
      simp only [lossCanLand, decide_eq_false_iff_not] at rejected
      exact .inl (by omega)
    · by_cases equal : r.version = planned
      · exact .inr ⟨equal, hot⟩
      · exact .inl (by omega)
  have past := past_loss_stays now writes
  unfold Reg.loss
  split
  next hot =>
    cases landed : (r.run writes).apply planned (.seal .ended false) with
    | none => rfl
    | some next =>
      have found := (apply_version landed).1
      rcases past with later | ⟨_, parked⟩
      · omega
      · exact absurd hot parked
  next => rfl

/-- **Control.** While `lossCanLand` is true the seal can land. An act that ends the successor here, as a rejected
declaration did before, leaves an `End` that names an ended successor. -/
theorem a_pending_loss_still_lands :
    ∃ r : Reg Nat, lossCanLand r.head.stage r.version (some 7) = true ∧ (r.loss 7).isSome = true :=
  ⟨⟨.hot 0, 7, 7, false, .standing⟩, by decide, by decide⟩

/-! ## A quarantined head -/

/-- No ordinary seal replaces a quarantined head, serving or parked, except the End of a Drop and the seal that recovers
the held batch. -/
theorem quarantined_head_admits_only_its_resolution {r next : Reg K} {expected : Nat} {head : Head K} {recovers : Bool}
    (marked : r.marked = true)
    (applied : r.apply expected (.seal head recovers) = some next) : head.stage = .ended ∨ recovers = true := by
  simp only [Reg.apply] at applied
  split at applied
  next ok =>
    have admitted := ok.2.2.2
    by_cases ending : head.stage = .ended
    · exact .inl ending
    · cases recovers
      · simp [refusedByQuarantine, marked, ending] at admitted
      · exact .inr rfl
  · cases applied

/-- A write that neither clears a mark nor resolves it. -/
def Leaves : Write K → Prop
  | .annex marked _ => marked = true
  | .seal next recovers => next.stage ≠ .ended ∧ recovers = false
  | .selected _ => True

private theorem step_holds {r : Reg K} {write : Nat × Write K} (hot : r.head.stage = .hot) (marked : r.marked = true)
    (leaves : Leaves write.2) :
    (r.step write).head = r.head ∧ (r.step write).marked = true ∧ (r.step write).lastSeal = r.lastSeal := by
  rcases step_cases r write with same | applied
  · rw [same]; exact ⟨rfl, marked, rfl⟩
  · generalize r.step write = next at applied ⊢
    obtain ⟨expected, write⟩ := write
    cases write with
    | annex mark control =>
      simp only [Reg.apply] at applied
      split at applied <;> cases applied
      exact ⟨rfl, leaves, rfl⟩
    | «seal» head recovers =>
      rcases quarantined_head_admits_only_its_resolution marked applied with ending | recovered
      · exact absurd ending leaves.1
      · exact absurd (leaves.2.symm.trans recovered) (by decide)
    | selected head =>
      simp only [Reg.apply] at applied
      split at applied
      next ok => exact absurd (hot.symm.trans ok.2.1) (by decide)
      · cases applied

/-- Whoever writes, in whatever order and at whatever versions: until a write clears the mark or resolves it, a
quarantined Hot head keeps its segment and its writer. -/
theorem mark_holds_a_hot_head (writes : List (Nat × Write K)) {r : Reg K} (hot : r.head.stage = .hot)
    (marked : r.marked = true) (leaves : ∀ write ∈ writes, Leaves write.2) :
    (r.run writes).head = r.head ∧ (r.run writes).marked = true ∧ (r.run writes).lastSeal = r.lastSeal := by
  induction writes generalizing r with
  | nil => exact ⟨rfl, marked, rfl⟩
  | cons write rest ih =>
    obtain ⟨head, mark, sealed⟩ := step_holds hot marked (leaves write (by simp))
    have later := ih (r := r.step write) (by rw [head]; exact hot) mark (fun w member => leaves w (by simp [member]))
    exact ⟨later.1.trans head, later.2.1, later.2.2.trans sealed⟩

/-- While a mark stands no writer is seated: whoever writes, a marked head becomes Hot under another writer only by a
write that clears the mark or resolves it, or by a Resume that was selected. -/
private theorem step_seats_no_writer {r : Reg K} {write : Nat × Write K} (marked : r.marked = true)
    (idle : r.head.stage ≠ .hot) (released : r.control ≠ .resume) (leaves : Leaves write.2)
    (keeps : ∀ mark control, write.2 = .annex mark control → control ≠ .resume) :
    (r.step write).marked = true ∧ (r.step write).head.stage ≠ .hot ∧ (r.step write).control ≠ .resume := by
  rcases step_cases r write with same | applied
  · rw [same]; exact ⟨marked, idle, released⟩
  · generalize r.step write = next at applied ⊢
    obtain ⟨expected, write⟩ := write
    cases write with
    | annex mark control =>
      simp only [Reg.apply] at applied
      split at applied <;> cases applied
      exact ⟨leaves, idle, keeps _ _ rfl⟩
    | «seal» head recovers =>
      rcases quarantined_head_admits_only_its_resolution marked applied with ending | recovered
      · exact absurd ending leaves.1
      · exact absurd (leaves.2.symm.trans recovered) (by decide)
    | selected head =>
      simp only [Reg.apply] at applied
      split at applied
      next ok =>
        cases applied
        have moving : r.control = .move := by
          cases control : r.control with
          | standing => exact absurd control ok.2.2.1
          | resume => exact absurd control released
          | move => rfl
        have parked : head.stage = .cold := ok.2.2.2 moving
        exact ⟨marked, by rw [parked]; decide, released⟩
      · cases applied

/-- A quarantined database that no writer serves stays without one until its mark is cleared or resolved. Marking a head
releases its Resume (`Releases`), so none is selected here. -/
theorem mark_seats_no_writer (writes : List (Nat × Write K)) {r : Reg K} (marked : r.marked = true)
    (idle : r.head.stage ≠ .hot) (released : r.control ≠ .resume) (leaves : ∀ write ∈ writes, Leaves write.2)
    (keeps : ∀ write ∈ writes, ∀ mark control, write.2 = .annex mark control → control ≠ .resume) :
    (r.run writes).marked = true ∧ (r.run writes).head.stage ≠ .hot := by
  induction writes generalizing r with
  | nil => exact ⟨marked, idle⟩
  | cons write rest ih =>
    obtain ⟨mark, still, free⟩ := step_seats_no_writer marked idle released (leaves write (by simp)) (keeps write (by simp))
    exact ih (r := r.step write) mark still free (fun w member => leaves w (by simp [member]))
      (fun w member => keeps w (by simp [member]))

/-! ## Every quarantine can be resolved -/

/-- A marked head selects no Resume. `StandingEvent::RecordQuarantine` and `QuarantineUnseatedResume` release it in the
write that marks the head, and `Standing::decode` refuses a pending Resume under a mark. -/
def Released (r : Reg K) : Prop := r.marked = true → r.control ≠ .resume

def Releases : Write K → Prop
  | .annex marked control => marked = true → control ≠ .resume
  | _ => True

theorem released_run (writes : List (Nat × Write K)) {r : Reg K} (released : Released r)
    (releases : ∀ write ∈ writes, Releases write.2) : Released (r.run writes) := by
  induction writes generalizing r with
  | nil => exact released
  | cons write rest ih =>
    refine ih (r := r.step write) ?_ (fun w member => releases w (by simp [member]))
    have own := releases write (by simp)
    rcases step_cases r write with same | applied
    · rw [same]; exact released
    · generalize r.step write = next at applied ⊢
      obtain ⟨expected, write⟩ := write
      cases write <;> simp only [Reg.apply] at applied <;> split at applied <;> cases applied
      · exact own
      · intro _ pending; cases pending
      · exact released

/-- Why the mark must release it: no ordinary seal, not even an End, passes a selected Resume. -/
theorem selected_resume_refuses_every_seal {r : Reg K} (pending : r.control = .resume) (expected : Nat) (next : Head K)
    (recovers : Bool) : r.apply expected (.seal next recovers) = none := by
  simp [Reg.apply, pending]

/-- From every quarantined head that has not ended, a route and at most two register writes lead to its End. A selected
Move concludes first, and keeps the mark. No held batch and no live writer is needed. -/
theorem every_quarantine_can_be_dropped {r : Reg K} (marked : r.marked = true) (live : r.head.stage ≠ .ended)
    (released : Released r) :
    (∀ last, endRoute r.head.stage true last ≠ .refused) ∧
      ∃ writes : List (Nat × Write K), writes.length ≤ 2 ∧ (r.run writes).head = .ended := by
  constructor
  · intro last
    cases stage : r.head.stage with
    | hot => simp [endRoute]
    | cold => simp [endRoute]
    | ended => exact absurd stage live
  · cases control : r.control with
    | standing =>
      refine ⟨[(r.version, .seal .ended false)], by simp, ?_⟩
      cases h : r.head with
      | hot _ => simp [Reg.run, Reg.step, Reg.apply, h, control, refusedByQuarantine, Head.stage]
      | cold => simp [Reg.run, Reg.step, Reg.apply, h, control, refusedByQuarantine, Head.stage]
      | ended => exact absurd (by simp [h, Head.stage]) live
    | resume => exact absurd control (released marked)
    | move =>
      refine ⟨[(r.version, .annex true .standing), (r.version + 1, .seal .ended false)], by simp, ?_⟩
      cases h : r.head with
      | hot _ => simp [Reg.run, Reg.step, Reg.apply, h, refusedByQuarantine, Head.stage]
      | cold => simp [Reg.run, Reg.step, Reg.apply, h, refusedByQuarantine, Head.stage]
      | ended => exact absurd (by simp [h, Head.stage]) live

/-- A fork that a route reaches, or that no incident marks, never ends by itself. One that does has a way to its End. -/
theorem fork_that_ends_by_itself {quarantined placedElsewhere routed : Bool}
    (ends : endsUnplaced quarantined placedElsewhere routed = true) :
    quarantined = true /\ routed = false /\ (endRoute .hot quarantined false = .disputed) /\
      endRoute .cold quarantined false = .parked := by
  cases quarantined <;> cases placedElsewhere <;> cases routed <;> simp_all [endsUnplaced, endRoute]

theorem serving_head_parks_before_it_ends : endRoute .hot false false = .refused := rfl

/-! ## The seal that a decision was taken over -/

private def Follows (r later : Reg K) : Prop :=
  (later.head = r.head ∧ later.lastSeal = r.lastSeal) ∨ r.lastSeal < later.lastSeal

private theorem step_follows {r : Reg K} (behind : r.lastSeal ≤ r.version) (write : Nat × Write K) :
    Follows r (r.step write) ∧ (r.step write).lastSeal ≤ (r.step write).version := by
  rcases step_cases r write with same | applied
  · rw [same]; exact ⟨.inl ⟨rfl, rfl⟩, behind⟩
  · generalize r.step write = next at applied ⊢
    obtain ⟨expected, write⟩ := write
    cases write <;> simp only [Reg.apply] at applied <;> split at applied <;> cases applied
    · exact ⟨.inl ⟨rfl, rfl⟩, Nat.le_succ_of_le behind⟩
    · exact ⟨.inr (Nat.lt_succ_of_le behind), Nat.le_refl _⟩
    · exact ⟨.inr (Nat.lt_succ_of_le behind), Nat.le_refl _⟩

private theorem run_follows (writes : List (Nat × Write K)) {r : Reg K} (behind : r.lastSeal ≤ r.version) :
    Follows r (r.run writes) := by
  induction writes generalizing r with
  | nil => exact .inl ⟨rfl, rfl⟩
  | cons write rest ih =>
    obtain ⟨first, next⟩ := step_follows behind write
    have later : Follows (r.step write) (r.run (write :: rest)) := ih next
    rcases first with ⟨head, sealed⟩ | above <;> rcases later with ⟨head', sealed'⟩ | above'
    · exact .inl ⟨head'.trans head, sealed'.trans sealed⟩
    · exact .inr (by omega)
    · exact .inr (by omega)
    · exact .inr (by omega)

/-- While the last seal is the same, so is the head: only annex writes came between. -/
theorem same_seal_same_head (writes : List (Nat × Write K)) {r : Reg K} (behind : r.lastSeal ≤ r.version)
    (same : (r.run writes).lastSeal = r.lastSeal) : (r.run writes).head = r.head := by
  rcases run_follows writes behind with ⟨head, _⟩ | above
  · exact head
  · omega

/-- An unpinned takeover may follow annex writes. It still replaces the writer that its evidence names. -/
theorem takeover_replaces_the_writer_its_evidence_names [DecidableEq K] (writes : List (Nat × Write K)) {r : Reg K}
    {me writer : K} {permit : Permit K} (behind : r.lastSeal ≤ r.version) (judged : r.head = .hot writer)
    (foreign : writer ≠ me) (admitted : mayReplace me r.version (some writer) permit = true)
    (same : (r.run writes).lastSeal = r.lastSeal) :
    (r.run writes).head = .hot writer ∧ Permit.covers r.version writer permit = true :=
  ⟨(same_seal_same_head writes behind same).trans judged, another_writer_needs_evidence admitted foreign⟩

/-- Two reads that both find a move adopted at `cut` find one head, the one its adoption sealed. -/
theorem adopted_move_is_one_seal (writes : List (Nat × Write K)) {r : Reg K} {cut : Nat} {a b c d : Bool}
    (behind : r.lastSeal ≤ r.version) (first : moveStep a b r.version r.lastSeal cut = some .adopted)
    (later : moveStep c d (r.run writes).version (r.run writes).lastSeal cut = some .adopted) :
    (r.run writes).head = r.head := by
  have sealedAt : ∀ {s t : Bool} {version lastSeal : Nat},
      moveStep s t version lastSeal cut = some .adopted → lastSeal = cut + 1 := by
    intro s t version lastSeal found
    unfold moveStep at found
    split at found
    · cases found
    · split at found
      next ok => exact ok.2
      · cases found
  exact same_seal_same_head writes behind ((sealedAt later).trans (sealedAt first).symm)

/-- The source hears that its move did not land only if its own seal was not applied. -/
theorem applied_adoption_is_never_lost (landing : Landing) : adoption landing true ≠ .lost := by
  cases landing with
  | sealed selected exact => cases selected <;> cases exact <;> simp [adoption]
  | another => simp [adoption]
  | unclear => simp [adoption]

theorem loss_is_declared_only_over_a_covered_hot_segment {stage : Stage} {covered onward declared : Bool}
    (route : lossRoute stage covered onward declared = .declare) : stage = .hot ∧ covered = true := by
  cases stage <;> cases covered <;> cases onward <;> cases declared <;> simp [lossRoute] at route ⊢

/-! ## With the register's tenures -/

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open Writer.Tenure (Grant FreshQuorum)
open SeatOwnership (Installed replaced_owner_is_refused)

/-- A seat that takes another node's database over holds evidence for the writer it replaces, and that writer's seat
commits nothing past its fixed end, gathers no fresh quorum and never installs again. That `writer` is the owner of
`old.segment` is a call-site reading. -/
theorem admitted_takeover_ends_the_replaced_seat [DecidableEq K] {R X D : Type} {H : ChainHash D R} {d0 : D}
    {s t : Sys Nat K R X} {ws : WriterFaithfulTenure s} {wt : WriterFaithfulTenure t} {old next : Grant} {me writer : K}
    {version : Nat} {permit : Permit K} (inj : ChainInjective H) (reach : Reachable H d0 s)
    (run : TenureHistorySteps H d0 s ws t wt)
    (admitted : mayReplace me version (some writer) permit = true) (foreign : writer ≠ me)
    (a : Installed ws old) (b : Installed wt next) (changed : old.segment ≠ next.segment) :
    Permit.covers version writer permit = true ∧
      ∃ sr, t.sealed old.segment = some sr ∧
        ∀ {v : Sys Nat K R X}, Steps H d0 t v →
          (∀ q, _root_.Logkeeper.Ideal.Committed v old.segment q → q ≤ sr.E) ∧ ¬ FreshQuorum v old.segment ∧
          ∀ wv : WriterFaithfulTenure v, Installed wv old → False :=
  ⟨another_writer_needs_evidence admitted foreign, replaced_owner_is_refused inj reach run a b changed⟩

#print axioms another_writer_needs_evidence
#print axioms one_write_per_version
#print axioms quarantined_head_admits_only_its_resolution
#print axioms mark_seats_no_writer
#print axioms mark_holds_a_hot_head
#print axioms released_run
#print axioms selected_resume_refuses_every_seal
#print axioms every_quarantine_can_be_dropped
#print axioms same_seal_same_head
#print axioms takeover_replaces_the_writer_its_evidence_names
#print axioms adopted_move_is_one_seal
#print axioms applied_adoption_is_never_lost
#print axioms loss_is_declared_only_over_a_covered_hot_segment
#print axioms admitted_takeover_ends_the_replaced_seat

end RTDB.System.Multi.Succession
