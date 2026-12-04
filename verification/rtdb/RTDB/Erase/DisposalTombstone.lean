import Std

namespace RTDB.Erase.DisposalTombstone

structure State where
  recordWritten : Bool := false
  tombstone : Bool := false

inductive Step (before : State) : State → Prop where
  | record : Step before { before with recordWritten := true }
  | mark : before.recordWritten = true → Step before { before with tombstone := true }
  | forget : Step before { before with tombstone := false }

inductive Reachable : State → Prop where
  | initial : Reachable {}
  | next : Reachable before → Step before after → Reachable after

theorem a_tombstone_witnesses_an_earlier_retirement_record {state : State}
    (history : Reachable state) (marked : state.tombstone = true) : state.recordWritten = true := by
  induction history with
  | initial => contradiction
  | next _ step ih =>
    cases step with
    | record => rfl
    | mark recorded => exact recorded
    | forget => contradiction

theorem a_mark_before_the_record_breaks_the_invariant :
    ¬ Reachable ({ tombstone := true } : State) := by
  intro history
  have recorded := a_tombstone_witnesses_an_earlier_retirement_record history rfl
  contradiction

inductive Disposal where
  | undisposed | disposing | absent
  deriving DecidableEq

def disposal (tombstone rooted released : Bool) : Disposal :=
  if tombstone then .disposing else if rooted || released then .undisposed else .absent

theorem absence_requires_no_tombstone_root_or_loss_release (tombstone rooted released : Bool) :
    disposal tombstone rooted released = .absent ↔ tombstone = false ∧ rooted = false ∧ released = false := by
  cases tombstone <;> cases rooted <;> cases released <;> decide

inductive Operation where
  | dispose | collectDisposed | collect | unresolvedIssuer

inductive Action where
  | done | begin | finish | collectLive | retryIssuer
  deriving DecidableEq

def route : Operation → Disposal → Action
  | _, .absent => .done
  | .dispose, .undisposed => .begin
  | .collectDisposed, .undisposed | .unresolvedIssuer, .undisposed => .retryIssuer
  | .collect, .undisposed => .collectLive
  | _, .disposing => .finish

theorem a_finished_disposal_does_not_restart (operation : Operation)
    {tombstone rooted released : Bool} (gone : disposal tombstone rooted released = .absent) :
    route operation (disposal tombstone rooted released) = .done := by
  rw [gone]
  cases operation <;> rfl

def mayForgetChild (marked stillChild pinned : Bool) : Bool := marked && !stillChild && !pinned

theorem a_link_or_pin_keeps_the_tombstone (marked stillChild pinned : Bool) :
    mayForgetChild marked stillChild pinned = true ↔ marked = true ∧ stillChild = false ∧ pinned = false := by
  cases marked <;> cases stillChild <;> cases pinned <;> decide

inductive Head where
  | live | ended

inductive Claim where
  | forbidden | ended | unused
  deriving DecidableEq

def claim (head : Option Head) (tombstone root : Bool) : Claim :=
  match head with
  | some .ended => .ended
  | some .live => .forbidden
  | none => if tombstone then .ended else if root then .forbidden else .unused

theorem the_ended_head_refuses_a_claim_after_tombstone_collection (root : Bool) :
    claim (some .ended) false root = .ended := rfl

end RTDB.Erase.DisposalTombstone
