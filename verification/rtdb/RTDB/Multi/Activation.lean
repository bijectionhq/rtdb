import RTDB.Log.FencedLog

namespace RTDB.Multi.Activation

inductive Predecessor where
  | open
  | ended (pos : Nat)
  | declaredLoss (survivor : Nat) (drained : Bool)
  deriving Repr, DecidableEq

inductive ChangeStep (State : Type) where
  | done
  | append (epoch pos : Nat) (next : State)
  | reread
  | terminal
  | positionExhausted
  deriving Repr, DecidableEq

inductive SealResult where
  | sealed (cover : Nat)
  | retry
  | ended
  deriving Repr, DecidableEq

def atInspectedHead (inspected cover : Nat) : Prop := inspected = cover

instance (inspected cover : Nat) : Decidable (atInspectedHead inspected cover) :=
  inferInstanceAs (Decidable (inspected = cover))

def canPublish (authorized : Bool) (source base : Nat) : Bool :=
  authorized && decide (source = base)

def changeStep {State : Type} (head : Nat) (state : State) (epoch : Nat)
    (sealed : SealResult) (transition : State → Option State) : ChangeStep State :=
  match sealed with
  | .ended => .terminal
  | .retry => .reread
  | .sealed cover =>
    if ¬ atInspectedHead head cover then .reread
    else match transition state with
      | none => .done
      | some next => if cover < 2 ^ 64 - 1 then .append epoch (cover + 1) next
                     else .positionExhausted

def mayPublish (predecessor : Predecessor) (base : Nat) : Bool :=
  match predecessor with
  | .open => false
  | .ended pos => canPublish true pos base
  | .declaredLoss survivor drained => canPublish drained survivor base

theorem change_linearizes {State : Type} {head epoch written pos : Nat} {state next : State}
    {receipt : SealResult} {transition : State → Option State}
    (append : changeStep head state epoch receipt transition = .append written pos next) :
    receipt = .sealed head ∧ written = epoch ∧ pos = head + 1 ∧ transition state = some next := by
  cases receipt with
  | retry => simp [changeStep] at append
  | ended => simp [changeStep] at append
  | sealed cover =>
    by_cases same : head = cover
    · subst cover
      cases update : transition state with
      | none => simp [changeStep, atInspectedHead, update] at append
      | some state' =>
        by_cases room : head < 2 ^ 64 - 1
        · simp [changeStep, atInspectedHead, update, room] at append
          obtain ⟨eqEpoch, eqPos, eqState⟩ := append
          exact ⟨rfl, eqEpoch.symm, eqPos.symm, congrArg some eqState⟩
        · simp [changeStep, atInspectedHead, update, room] at append
    · simp [changeStep, atInspectedHead, same] at append

theorem change_none_is_done {State : Type} (head epoch : Nat) (state : State)
    (transition : State → Option State) (unchanged : transition state = none) :
    changeStep head state epoch (.sealed head) transition = .done := by simp [changeStep, atInspectedHead, unchanged]

inductive History {State : Type} (initial : State) : State → Prop where
  | genesis : History initial initial
  | append {state next : State} {transition : State → Option State} {head epoch : Nat} :
    History initial state → changeStep head state epoch (.sealed head) transition =
      .append epoch (head + 1) next → History initial next

theorem one_active_incarnation {State : Type} {initial current : State}
    {Unique : State → Prop} (history : History initial current) (genesis : Unique initial)
    (preserved : ∀ {state next}, Unique state →
      ∀ (transition : State → Option State), transition state = some next → Unique next) : Unique current := by
  induction history with
  | genesis => exact genesis
  | append _ h ih => exact preserved ih _ (change_linearizes h).2.2.2

theorem lossless_superseded_silent (log : Writer.TerminalLog) {pos base : Nat}
    (published : mayPublish (.ended pos) base = true) (ended : log.ended pos) :
    base = pos ∧ ∀ owner epoch index, log.effective owner epoch index → index ≤ pos :=
  ⟨Eq.symm (by simpa [mayPublish, canPublish] using published), log.end_terminal ended⟩

structure ServingEvidence where
  lineage : Nat
  binding : Nat
  acknowledgement : Nat
  lineageBeforeBinding : lineage ≤ binding
  bindingBeforeAck : binding < acknowledgement

theorem ack_after_binding (evidence : ServingEvidence) :
    evidence.lineage < evidence.acknowledgement :=
  Nat.lt_of_le_of_lt evidence.lineageBeforeBinding evidence.bindingBeforeAck

theorem successor_starts_exact {predecessor : Predecessor} {base : Nat}
    (published : mayPublish predecessor base = true) :
    predecessor = .ended base ∨ predecessor = .declaredLoss base true := by
  cases predecessor with
  | «open» => simp [mayPublish] at published
  | ended pos =>
    have same : pos = base := by simpa [mayPublish, canPublish] using published
    exact Or.inl (congrArg Predecessor.ended same)
  | declaredLoss pos drained =>
    simp [mayPublish, canPublish] at published
    obtain ⟨same, ready⟩ := published
    simp [same, ready]

theorem publish_without_end : mayPublish .open 0 = false := rfl

end RTDB.Multi.Activation
