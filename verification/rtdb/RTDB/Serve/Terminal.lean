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

abbrev SplitChild := Nat × Bytes 32

inductive Cause where
  | successor (memo : Memo)
  | split (children : List SplitChild) (captureDigest : Bytes 32)
  deriving DecidableEq

structure Decision where
  cause : Cause
  position : Nat
  systemTime : Option Int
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
  | «seal» | refuse (reason : Nat) | drop

def transition : Record → Action → Option Record
  | .refused _ _, .retry decision => some (.deciding decision)
  | .deciding decision, .«seal» => some (.sealed decision)
  | .deciding decision, .refuse reason => some (.refused decision reason)
  | .sealed decision, .drop | .dropped decision, .drop => some (.dropped decision)
  | _, _ => none

structure Scope where
  pool : String
  name : String

structure ScopedRecord where
  scope : Scope
  state : Record

def dropScoped (record : ScopedRecord) : Option ScopedRecord :=
  (transition record.state .drop).map fun state => { record with state := state }

theorem a_terminal_drop_preserves_the_original_scope (scope : Scope) (decision : Decision) :
    dropScoped ⟨scope, .sealed decision⟩ = some ⟨scope, .dropped decision⟩ := rfl

def terminalTarget (replayOnly : Bool) (authorized : String → Bool) (database : Nat)
    (serving : Option Scope) (register : Nat → Option ScopedRecord) : Option Scope :=
  if replayOnly then
    (register database).bind fun kept => if authorized kept.scope.pool then some kept.scope else none
  else serving

theorem a_dropped_terminal_replay_uses_its_original_pool_and_name
    (scope : Scope) (decision : Decision) (authorized : String → Bool) (database : Nat)
    (serving : Option Scope) (register : Nat → Option ScopedRecord)
    (recorded : register database = some ⟨scope, .dropped decision⟩)
    (allowed : authorized scope.pool = true) :
    terminalTarget true authorized database serving register = some scope := by
  simp [terminalTarget, recorded, allowed]

theorem authorization_of_the_live_name_does_not_authorize_an_old_terminal_replay
    (scope : Scope) (record : Record) (authorized : String → Bool) (database : Nat)
    (serving : Option Scope) (register : Nat → Option ScopedRecord)
    (recorded : register database = some ⟨scope, record⟩)
    (denied : authorized scope.pool = false) :
    terminalTarget true authorized database serving register = none := by
  simp [terminalTarget, recorded, denied]

theorem an_order_without_a_serving_name_has_no_target
    (authorized : String → Bool) (database : Nat) (register : Nat → Option ScopedRecord) :
    terminalTarget false authorized database none register = none := rfl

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
      | exact ⟨.«seal», rfl⟩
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
  | split (endPosition : Nat) (children : List SplitChild)

inductive Recorded where
  | openHead | otherEnd
  | dropped (endPosition : Nat)
  | decided (memo : Memo) (endPosition : Nat)

def recorded : Head → Recorded
  | .hot | .cold => .openHead
  | .moved | .lost | .split _ _ => .otherEnd
  | .terminal endPosition [] => .dropped endPosition
  | .terminal endPosition (first :: rest) =>
    match decode (first :: rest) with
    | some memo => .decided memo endPosition
    | none => .otherEnd

def matchedEnd (decision : Decision) (head : Head) : Option Nat :=
  match decision.cause, head with
  | .successor expected, .terminal endPosition bytes =>
    if decode bytes = some expected ∧ endPosition = decision.position then some endPosition else none
  | .split expected _, .split endPosition children =>
    if children = expected ∧ endPosition = decision.position then some endPosition else none
  | _, _ => none

def checked (head : Head) (witness : Option Decision) : Option Nat :=
  match head with
  | .terminal endPosition bytes =>
    match witness with
    | none => if bytes = [] then some endPosition else none
    | some decision => matchedEnd decision head
  | .split _ _ => witness.bind (fun decision => matchedEnd decision head)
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
    (endPosition reported : Nat) (bytes : List UInt8) (decision : Decision) (memo : Memo)
    (cause : decision.cause = .successor memo) :
    checked (.terminal endPosition bytes) (some decision) = some reported ↔
      (decode bytes = some memo ∧ endPosition = decision.position) ∧ endPosition = reported := by
  by_cases same : decode bytes = some memo ∧ endPosition = decision.position <;>
    simp [checked, matchedEnd, cause, same]

theorem seal_needs_a_dropped_register (record : Record) (position : Nat) (memo : Memo) :
    checked (.terminal position (encode memo)) (droppedWitness record) = some position ↔
      ∃ dropped, record = .dropped dropped ∧ dropped.cause = .successor memo ∧
        position = dropped.position := by
  cases record with
  | deciding _ => simp [droppedWitness, checked, encode]
  | refused _ _ => simp [droppedWitness, checked, encode]
  | sealed _ => simp [droppedWitness, checked, encode]
  | dropped actual =>
    cases cause : actual.cause with
    | successor expected =>
      rw [droppedWitness, terminal_drop_requires_the_same_memo_and_position _ _ _ _ _ cause, decode_encode]
      simp [cause, eq_comm]
    | split children digest => simp [droppedWitness, checked, matchedEnd, cause]

theorem matched_split_end_has_the_same_ordered_children_and_position (decision : Decision)
    (endPosition reported : Nat) (children : List SplitChild) :
    matchedEnd decision (.split endPosition children) = some reported ↔
      (∃ digest, decision.cause = .split children digest) ∧
        endPosition = decision.position ∧ endPosition = reported := by
  constructor
  · intro checked
    cases cause : decision.cause with
    | successor memo => simp [matchedEnd, cause] at checked
    | split expected digest =>
      by_cases same : children = expected ∧ endPosition = decision.position
      · have report : endPosition = reported := by simpa [matchedEnd, cause, same] using checked
        exact ⟨⟨digest, by rw [same.1]⟩, same.2, report⟩
      · simp [matchedEnd, cause, same] at checked
  · rintro ⟨⟨digest, cause⟩, position, report⟩
    exact (by simp [matchedEnd, cause, position] : matchedEnd decision (.split endPosition children) =
      some decision.position).trans (congrArg some (position.symm.trans report))

def splitPairs (decision : Decision) : Option (List SplitChild) :=
  match decision.cause with
  | .successor _ => none
  | .split children _ => some children

def splitFeed (head : Head) : Option (List SplitChild) :=
  match head with
  | .split _ children => some children
  | _ => none

theorem an_installed_split_keeps_the_ordered_child_digests_in_receipts_replay_and_feed
    (decision : Decision) (endPosition reported : Nat) (children : List SplitChild)
    (settled : matchedEnd decision (.split endPosition children) = some reported) :
    (replay (.sealed decision)).bind splitPairs = some children ∧
      (replay (.dropped decision)).bind splitPairs = some children ∧
      splitFeed (.split endPosition children) = some children := by
  obtain ⟨⟨_, cause⟩, _, _⟩ :=
    (matched_split_end_has_the_same_ordered_children_and_position decision endPosition reported children).mp settled
  simp [replay, splitPairs, splitFeed, cause]

theorem split_needs_a_matching_dropped_register (record : Record)
    (endPosition reported : Nat) (children : List SplitChild) :
    checked (.split endPosition children) (droppedWitness record) = some reported ↔
      ∃ dropped digest, record = .dropped dropped ∧ dropped.cause = .split children digest ∧
        endPosition = dropped.position ∧ endPosition = reported := by
  cases record with
  | deciding _ => simp [droppedWitness, checked]
  | refused _ _ => simp [droppedWitness, checked]
  | sealed _ => simp [droppedWitness, checked]
  | dropped decision =>
    change matchedEnd decision (.split endPosition children) = some reported ↔ _
    rw [matched_split_end_has_the_same_ordered_children_and_position]
    constructor
    · rintro ⟨⟨digest, cause⟩, position, report⟩
      exact ⟨decision, digest, rfl, cause, position, report⟩
    · rintro ⟨dropped, digest, same, cause, position, report⟩
      have eq := Record.dropped.inj same
      subst dropped
      exact ⟨⟨digest, cause⟩, position, report⟩

theorem nonterminal_head_cannot_witness_disposal (head : Head) (witness : Option Decision)
    (nonterminal : ∀ position bytes, head ≠ .terminal position bytes)
    (nonsplit : ∀ position children, head ≠ .split position children) : checked head witness = none := by
  cases head with
  | terminal position bytes => exact False.elim (nonterminal position bytes rfl)
  | split position children => exact False.elim (nonsplit position children rfl)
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
#print axioms matched_split_end_has_the_same_ordered_children_and_position
#print axioms split_needs_a_matching_dropped_register
#print axioms nonterminal_head_cannot_witness_disposal

end RTDB.Serve.Terminal
