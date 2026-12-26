/-! The last write of control records in the cell.

A fence identity is installed by an installation record and a lineage register. A founder entry is signed under the trust
history, which is another register. A process can stop between two writes, and the next one that asks goes on.
`FenceLineages::install` and `ControlRecords::settle_founder` judge every write again at the next read.
`ControlRecords::settle_pool_kek` records the first confirmation beside the original order. -/

set_option autoImplicit false

namespace RTDB.Cell.Settlement

/-- A hold decision names the pending restore or records that no restore hides the head. -/
def dropOver {Digest : Type} (named hidden : Option Digest) : Prop :=
  match hidden with
  | none => named = none
  | some retry => named = some retry

theorem a_changed_restore_requires_a_new_decision {Digest : Type} (named before after : Option Digest)
    (admitted : dropOver named before) (changed : before ≠ after) : ¬ dropOver named after := by
  have current : named = before := by cases before <;> exact admitted
  intro accepted
  have later : named = after := by cases after <;> exact accepted
  exact changed (current.symm.trans later)

def ownsDrain (compared : Option Bool) : Prop := compared = some true

theorem a_missing_or_foreign_drain_refuses (held : Option Bool) :
    ¬ ownsDrain held ↔ held = none ∨ held = some false := by
  cases held with
  | none => simp [ownsDrain]
  | some same => cases same <;> simp [ownsDrain]

def appliedReport (ended written : Bool) : Prop := ended = false ∧ written = true

theorem withdrawal_precludes_an_applied_report (earlier later written : Bool)
    (permanent : earlier = true → later = true) (reported : appliedReport later written) :
    earlier = false ∧ written = true := by
  cases earlier
  · exact ⟨rfl, reported.2⟩
  · have gone := permanent rfl
    simp [appliedReport, gone] at reported

/-- The outer option records a successful read, the inner option a recorded birth. -/
def useDatabaseId {Key : Type} (read : Option (Option Key)) : Prop :=
  read = some none

def busyRead {Denial : Type} (denial : Option Denial) (unknown busy : Bool) : Prop :=
  denial = none ∧ unknown = false ∧ busy = true

theorem a_recorded_feed_key_excludes_the_database_id {Key : Type} (key : Key) :
    ¬ useDatabaseId (some (some key)) := by
  simp [useDatabaseId]

theorem a_denied_feed_key_is_neither_supplied_nor_busy (Key : Type) {Denial : Type}
    (detail : Denial) (unknown busy : Bool) :
    ¬ useDatabaseId (Key := Key) none ∧ ¬ busyRead (some detail) unknown busy := by
  simp [useDatabaseId, busyRead]

/-- The first operator and an optional confirmation are stored in one row for each pool generation. -/
def pendingKeyOrder {Request : Type} (row : Option (Request × Option Request)) : Prop :=
  ∃ first, row = some (first, none)

def confirmKeyOrder {Request : Type} (row : Option (Request × Option Request)) (request : Request) :
    Option (Request × Option Request) :=
  match row with
  | some (first, none) => some (first, some request)
  | _ => row

theorem a_confirmation_changes_only_a_pending_order {Request : Type}
    (row : Option (Request × Option Request)) (request : Request) :
    confirmKeyOrder row request ≠ row ↔ pendingKeyOrder row := by
  cases row with
  | none => simp [confirmKeyOrder, pendingKeyOrder]
  | some pair =>
    rcases pair with ⟨first, prior⟩
    cases prior <;> simp [confirmKeyOrder, pendingKeyOrder]

theorem the_first_confirmation_keeps_the_order {Request : Type} (first told later : Request) :
    confirmKeyOrder (confirmKeyOrder (some (first, none)) told) later = some (first, some told) := rfl

inductive Installation where
  | unrecorded | pending (own : Bool) | installed
  deriving DecidableEq

inductive InstallStep where
  | answer | settle | propose | create
  deriving DecidableEq

/-- The next step of an installation. `registered` says that a lineage stands. -/
def installStep (held : Installation) (registered : Bool) : InstallStep :=
  match held with
  | .installed => .answer
  | .unrecorded => if registered then .settle else .propose
  | .pending own => if registered then .settle else if own then .create else .propose

def entrySettles (signed current : Nat) : Bool := decide (signed = current)

def checkSuccessor (expected current : Nat) : Prop := expected ≠ current

def refreshes {Entry : Type} (previous : Entry) (accepted : Option Entry) : Prop :=
  accepted = some previous

theorem a_later_rotation_still_requires_the_successor {expected current later : Nat}
    (replaced : expected < current) (advanced : current ≤ later) : checkSuccessor expected later :=
  Nat.ne_of_lt (Nat.lt_of_lt_of_le replaced advanced)

theorem a_renewal_cannot_change_a_historical_decision {Entry : Type} {previous historical : Entry}
    (different : historical ≠ previous) : ¬ refreshes previous (some historical) := by
  simp [refreshes, different]

#print axioms a_later_rotation_still_requires_the_successor
#print axioms a_renewal_cannot_change_a_historical_decision

def sameRaise (prior bound expected requested : Nat) : Prop :=
  (prior, bound) = (expected, requested)

def liveDecision (issued watermark : Int) : Prop := watermark < issued

theorem a_replay_has_one_request {prior bound expected requested later nextBound : Nat}
    (first : sameRaise prior bound expected requested)
    (again : sameRaise prior bound later nextBound) :
    (expected, requested) = (later, nextBound) := by
  unfold sameRaise at first again
  exact first.symm.trans again

theorem an_expired_decision_cannot_return {issued watermark later : Int}
    (expired : ¬ liveDecision issued watermark) (advanced : watermark ≤ later) : ¬ liveDecision issued later := by
  unfold liveDecision at *
  omega

#print axioms a_replay_has_one_request
#print axioms an_expired_decision_cannot_return

/-- A lineage that stands is never proposed over or created again. -/
theorem registered_lineage_is_kept (held : Installation) :
    installStep held true = .answer \/ installStep held true = .settle := by
  cases held <;> simp [installStep]

/-- An installed identity whose lineage object is lost gets no fresh lineage. -/
theorem lost_lineage_is_not_installed_again (registered : Bool) : installStep .installed registered = .answer := rfl

/-- A pending installation blocks no ledger: without a lineage each one proposes its own and then creates it. -/
theorem pending_installation_blocks_nobody {held : Installation} (open_ : held ≠ .installed) :
    (installStep held false = .propose \/ installStep held false = .create) /\ installStep (.pending true) false = .create := by
  refine And.intro ?_ rfl
  cases held with
  | installed => exact absurd rfl open_
  | unrecorded => exact Or.inl rfl
  | pending own => cases own <;> simp [installStep]

/-- Revisions only grow, so an entry settles only if the revision that signed it was current when the entry landed. -/
theorem settled_entry_was_current {signed landed current : Nat} (signs : signed ≤ landed) (grows : landed ≤ current)
    (settles : entrySettles signed current = true) : landed = signed := by
  have same : signed = current := of_decide_eq_true settles
  omega

/-- An entry that a rotation overtook does not settle, so it is signed anew before anyone gets an answer. -/
theorem overtaken_entry_does_not_settle {signed current : Nat} (overtaken : signed < current) :
    entrySettles signed current = false :=
  decide_eq_false (Nat.ne_of_lt overtaken)

#print axioms registered_lineage_is_kept
#print axioms a_changed_restore_requires_a_new_decision
#print axioms a_missing_or_foreign_drain_refuses
#print axioms withdrawal_precludes_an_applied_report
#print axioms a_recorded_feed_key_excludes_the_database_id
#print axioms a_denied_feed_key_is_neither_supplied_nor_busy
#print axioms a_confirmation_changes_only_a_pending_order
#print axioms the_first_confirmation_keeps_the_order
#print axioms pending_installation_blocks_nobody
#print axioms settled_entry_was_current

end RTDB.Cell.Settlement
