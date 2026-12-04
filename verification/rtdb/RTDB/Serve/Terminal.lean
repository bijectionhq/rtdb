import Std

namespace RTDB.Serve.Terminal

abbrev Bytes (n : Nat) := { bytes : List UInt8 // bytes.length = n }

structure Memo where
  successor : Bytes 16
  digest : Bytes 32
  deriving DecidableEq

def version : UInt8 := 1

def encode (memo : Memo) : List UInt8 :=
  version :: (memo.successor.val ++ memo.digest.val)

def decode : List UInt8 → Option Memo
  | [] => none
  | tag :: rest =>
    if tag = version then
      let successor := rest.take 16
      let digest := rest.drop 16
      if hs : successor.length = 16 then
        if hd : digest.length = 32 then
          some ⟨⟨successor, hs⟩, ⟨digest, hd⟩⟩
        else none
      else none
    else none

theorem encoding_has_fixed_nonempty_length (memo : Memo) :
    (encode memo).length = 49 ∧ encode memo ≠ [] := by
  simp [encode, memo.successor.property, memo.digest.property]

theorem decode_encode (memo : Memo) : decode (encode memo) = some memo := by
  rcases memo with ⟨⟨successor, hs⟩, ⟨digest, hd⟩⟩
  change decode (version :: (successor ++ digest)) = some ⟨⟨successor, hs⟩, ⟨digest, hd⟩⟩
  have successorPart : (successor ++ digest).take 16 = successor := List.take_left' hs
  have digestPart : (successor ++ digest).drop 16 = digest := List.drop_left' hs
  simp [decode, successorPart, digestPart, hs, hd]

structure Decision where
  memo : Memo
  position : Nat
  systemTime : Int
  deriving DecidableEq

inductive Record where
  | deciding (decision : Decision)
  | refused (decision : Decision) (reason : Nat)
  | sealed (decision : Decision)
  | dropped (decision : Decision)

inductive Begin where
  | decide | resume | busy | stands (decision : Decision)
  deriving DecidableEq

def begin (current : Option Record) (decision : Decision) : Begin :=
  match current with
  | none | some (.refused _ _) => .decide
  | some (.deciding other) => if other = decision then .resume else .busy
  | some (.sealed sealed) | some (.dropped sealed) => .stands sealed

def replay : Record → Option Decision
  | .sealed decision | .dropped decision => some decision
  | .deciding _ | .refused _ _ => none

def droppedWitness : Record → Option Decision
  | .dropped decision => some decision
  | _ => none

inductive Action where
  | retry (decision : Decision)
  | seal | refuse (reason : Nat) | drop

def transition : Record → Action → Option Record
  | .refused _ _, .retry decision => some (.deciding decision)
  | .deciding decision, .seal => some (.sealed decision)
  | .deciding decision, .refuse reason => some (.refused decision reason)
  | .sealed decision, .drop | .dropped decision, .drop => some (.dropped decision)
  | _, _ => none

def Allowed : Record → Record → Prop
  | .refused _ _, .deciding _ => True
  | .deciding old, .sealed next | .deciding old, .refused next _
  | .sealed old, .dropped next | .dropped old, .dropped next => next = old
  | _, _ => False

theorem begin_decides_only_absent_or_refused (current : Option Record) (decision : Decision) :
    begin current decision = .decide ↔
      current = none ∨ ∃ prior reason, current = some (.refused prior reason) := by
  cases current with
  | none => simp [begin]
  | some state =>
    cases state with
    | deciding prior =>
      by_cases same : prior = decision <;> simp [begin, same]
    | refused _ _ => simp [begin]
    | sealed _ => simp [begin]
    | dropped _ => simp [begin]

theorem transitions_exact (before after : Record) :
    (∃ command, transition before command = some after) ↔ Allowed before after := by
  constructor
  · intro steps
    obtain ⟨command, executed⟩ := steps
    cases before <;> cases command <;> simp [transition] at executed <;>
      subst after <;> simp [Allowed]
  · intro allowed
    cases before <;> cases after <;> simp [Allowed] at allowed
    all_goals subst_vars
    all_goals
      first
      | exact ⟨.retry _, rfl⟩
      | exact ⟨.seal, rfl⟩
      | exact ⟨.refuse _, rfl⟩
      | exact ⟨.drop, rfl⟩

theorem replay_names_only_the_standing_decision (record : Record) (decision : Decision) :
    replay record = some decision ↔ record = .sealed decision ∨ record = .dropped decision := by
  cases record <;> simp [replay]

theorem dropping_preserves_the_replay (record next : Record)
    (dropped : transition record .drop = some next) : replay next = replay record := by
  cases record <;> simp [transition] at dropped <;> subst next <;> rfl

theorem only_a_dropped_register_produces_a_witness (record : Record) (decision : Decision) :
    droppedWitness record = some decision ↔ record = .dropped decision := by
  cases record <;> simp [droppedWitness]

inductive Head where
  | hot | cold | moved | lost
  | terminal (endPosition : Nat) (bytes : List UInt8)

inductive Recorded where
  | openHead | otherEnd
  | dropped (endPosition : Nat)
  | decided (memo : Memo) (endPosition : Nat)

def recorded : Head → Recorded
  | .hot | .cold => .openHead
  | .moved | .lost => .otherEnd
  | .terminal endPosition [] => .dropped endPosition
  | .terminal endPosition (first :: rest) =>
    match decode (first :: rest) with
    | some memo => .decided memo endPosition
    | none => .otherEnd

def checked (head : Head) (witness : Option Decision) : Option Nat :=
  match head with
  | .terminal endPosition bytes =>
    match witness with
    | none => if bytes = [] then some endPosition else none
    | some decision =>
      match decode bytes with
      | none => none
      | some memo =>
        if memo = decision.memo ∧ endPosition = decision.position then some endPosition else none
  | _ => none

theorem encoded_decision_reads_back (endPosition : Nat) (memo : Memo) :
    recorded (.terminal endPosition (encode memo)) = .decided memo endPosition := by
  have decoded := decode_encode memo
  change decode (version :: (memo.successor.val ++ memo.digest.val)) = some memo at decoded
  simp [recorded, encode, decoded]

theorem plain_drop_requires_an_empty_memo (endPosition reported : Nat) (bytes : List UInt8) :
    checked (.terminal endPosition bytes) none = some reported ↔ bytes = [] ∧ endPosition = reported := by
  cases bytes <;> simp [checked]

theorem terminal_drop_requires_the_same_memo_and_position
    (endPosition reported : Nat) (bytes : List UInt8) (decision : Decision) :
    checked (.terminal endPosition bytes) (some decision) = some reported ↔
      (decode bytes = some decision.memo ∧ endPosition = decision.position) ∧ endPosition = reported := by
  cases decoded : decode bytes with
  | none => simp [checked, decoded]
  | some memo =>
    by_cases same : memo = decision.memo ∧ endPosition = decision.position
    · simp [checked, decoded, same]
    · simp [checked, decoded, same]

theorem seal_needs_a_dropped_register (record : Record) (decision : Decision) :
    checked (.terminal decision.position (encode decision.memo)) (droppedWitness record) =
        some decision.position ↔
      ∃ dropped, record = .dropped dropped ∧ decision.memo = dropped.memo ∧
        decision.position = dropped.position := by
  cases record with
  | deciding _ => simp [droppedWitness, checked, encode]
  | refused _ _ => simp [droppedWitness, checked, encode]
  | sealed _ => simp [droppedWitness, checked, encode]
  | dropped actual =>
    rw [droppedWitness, terminal_drop_requires_the_same_memo_and_position, decode_encode]
    simp

theorem nonterminal_head_cannot_witness_disposal (head : Head) (witness : Option Decision)
    (nonterminal : ∀ position bytes, head ≠ .terminal position bytes) : checked head witness = none := by
  cases head with
  | terminal position bytes => exact False.elim (nonterminal position bytes rfl)
  | hot | cold | moved | lost => rfl

#print axioms encoding_has_fixed_nonempty_length
#print axioms decode_encode
#print axioms begin_decides_only_absent_or_refused
#print axioms transitions_exact
#print axioms replay_names_only_the_standing_decision
#print axioms dropping_preserves_the_replay
#print axioms only_a_dropped_register_produces_a_witness
#print axioms encoded_decision_reads_back
#print axioms plain_drop_requires_an_empty_memo
#print axioms terminal_drop_requires_the_same_memo_and_position
#print axioms seal_needs_a_dropped_register
#print axioms nonterminal_head_cannot_witness_disposal

end RTDB.Serve.Terminal
