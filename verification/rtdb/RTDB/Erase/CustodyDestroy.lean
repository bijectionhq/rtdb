import Std

namespace RTDB.Erase.CustodyDestroy

structure Due where
  origin : Nat
  revocation : Nat
  deadline : Int

def relevant (origin : Nat) (endsFamily : Bool) (due : Due) : Bool :=
  endsFamily || decide (due.origin = origin)

def waitsOn (origin : Nat) (endsFamily : Bool) (owed : List Due) : List Due :=
  owed.filter (relevant origin endsFamily)

def disposalMayDelete (origin : Nat) (endsFamily : Bool) (owed : List Due) : Bool :=
  (waitsOn origin endsFamily owed).isEmpty

theorem a_nonfinal_disposal_waits_exactly_on_its_origin (origin : Nat) (owed : List Due) :
    disposalMayDelete origin false owed = true ↔ ∀ due ∈ owed, due.origin ≠ origin := by
  simp [disposalMayDelete, waitsOn, relevant, List.filter_eq_nil_iff]

theorem a_final_disposal_waits_on_the_whole_family (origin : Nat) (owed : List Due) :
    disposalMayDelete origin true owed = true ↔ owed = [] := by
  simp [disposalMayDelete, waitsOn, relevant]

def covers (markOrigin : Nat) (through : Option Nat) (due : Due) : Bool :=
  decide (markOrigin = due.origin) && through.any (fun n => decide (due.revocation ≤ n))

theorem destroy_checks_the_origin_and_revocation (markOrigin : Nat) (through : Option Nat) (due : Due) :
    covers markOrigin through due = true ↔
      markOrigin = due.origin ∧ ∃ n, through = some n ∧ due.revocation ≤ n := by
  cases through <;> simp [covers, Bool.and_eq_true_iff]

structure Revocation where
  dueWritten : Prop
  recorded : Prop
  covered : Prop
  answered : Prop
  destroyed : Prop

def Safety (state : Revocation) : Prop :=
  (state.answered → state.dueWritten) ∧
    (state.covered → state.recorded) ∧
    (state.destroyed → state.covered)

inductive Step (before : Revocation) : Revocation → Prop where
  | owe : Step before { before with dueWritten := True }
  | record : Step before { before with recorded := True }
  | mark : before.recorded → Step before { before with covered := True }
  | answer : before.dueWritten → Step before { before with answered := True }
  | destroy : before.covered → Step before { before with destroyed := True }
  | retry : Step before before

theorem order_preserves_revocation_evidence {before after : Revocation}
    (transition : Step before after) (sound : Safety before) : Safety after := by
  obtain ⟨answers, marked, destroyed⟩ := sound
  cases transition with
  | owe => exact ⟨fun _ => trivial, marked, destroyed⟩
  | record => exact ⟨answers, fun _ => trivial, destroyed⟩
  | mark durable => exact ⟨answers, fun _ => durable, fun _ => trivial⟩
  | answer recorded => exact ⟨fun _ => recorded, marked, destroyed⟩
  | destroy covered => exact ⟨answers, marked, fun _ => covered⟩
  | retry => exact ⟨answers, marked, destroyed⟩

inductive History : Revocation → Prop where
  | initial : History ⟨False, False, False, False, False⟩
  | step {before after : Revocation} : History before → Step before after → History after

theorem durable_revocations_explain_destroyed_keys {state : Revocation} (history : History state) :
    (state.answered → state.dueWritten) ∧ (state.destroyed → state.recorded ∧ state.covered) := by
  have sound : Safety state := by
    induction history with
    | initial => simp [Safety]
    | step _ transition before => exact order_preserves_revocation_evidence transition before
  exact ⟨sound.1, fun gone => ⟨sound.2.1 (sound.2.2 gone), sound.2.2 gone⟩⟩

theorem a_receipt_without_recorded_debt_breaks_the_order (state : Revocation)
    (missing : ¬ state.dueWritten) : ¬ Safety { state with answered := True } :=
  fun broken => missing (broken.1 trivial)

structure Request where
  erases : Bool
  revokesOnMain : Bool
  revokesOnOtherwise : Bool
  validatesOnly : Bool

def Request.revokes (request : Request) : Bool := request.revokesOnMain || request.revokesOnOtherwise

def Request.batchable (request : Request) : Bool :=
  !request.erases && !request.revokes && !request.validatesOnly

inductive Lane where
  | serial | batch
  deriving DecidableEq

def route (request : Request) : Lane := if request.batchable then .batch else .serial

theorem revocation_in_either_branch_always_routes_to_serial (request : Request)
    (revokes : request.revokesOnMain = true ∨ request.revokesOnOtherwise = true) :
    route request = .serial := by
  rcases revokes with main | otherwise <;> simp [route, Request.batchable, Request.revokes, *]

structure CommittedRevocation where
  group : Nat
  due : Due

def debtFor (requested : List Nat) (own : Nat) (head : List CommittedRevocation) : List CommittedRevocation :=
  head.filter fun record => decide (record.due.origin = own ∧ record.group ∈ requested)

def canReply (succeeded : Bool) (debts : List CommittedRevocation) (wrote : CommittedRevocation → Bool) : Bool :=
  succeeded && debts.all wrote

theorem an_acknowledged_retry_owes_its_own_group {requested : List Nat} {own : Nat}
    {head : List CommittedRevocation} {wrote : CommittedRevocation → Bool} {group : CommittedRevocation}
    (committed : group ∈ head) (owned : group.due.origin = own) (named : group.group ∈ requested)
    (receipt : canReply true (debtFor requested own head) wrote = true) : wrote group = true := by
  have debt : group ∈ debtFor requested own head :=
    List.mem_filter.mpr ⟨committed, decide_eq_true ⟨owned, named⟩⟩
  exact List.all_eq_true.mp (Bool.and_eq_true_iff.mp receipt).2 group debt

theorem a_later_revocation_does_not_replace_a_requested_older_group
    {old newer : CommittedRevocation} {own : Nat} (owned : old.due.origin = own) (different : newer.group ≠ old.group) :
    debtFor [old.group] own [old, newer] = [old] := by
  simp [debtFor, owned, different]

def withinMargin (pagingFrom : Int) (upper : Option Int) : Bool :=
  upper.isNone || upper.any (fun witness => decide (pagingFrom ≤ witness))

def raisesIncident (due : Option Due) (pagingFrom : Int) (upper : Option Int) : Bool :=
  due.isSome && withinMargin pagingFrom upper

theorem a_wait_raises_only_in_the_margin_or_without_a_witness
    (due : Option Due) (pagingFrom : Int) (upper : Option Int) :
    raisesIncident due pagingFrom upper = true ↔
      due.isSome = true ∧ (upper = none ∨ ∃ witness, upper = some witness ∧ pagingFrom ≤ witness) := by
  cases upper <;> simp [raisesIncident, withinMargin, Bool.and_eq_true_iff]

inductive MissingKey where
  | erased | revoked | fault
  deriving DecidableEq

def explain (erased revoked : Bool) : MissingKey :=
  if erased then .erased else if revoked then .revoked else .fault

theorem an_unexplained_missing_key_faults (erased revoked : Bool) :
    explain erased revoked = .fault ↔ erased = false ∧ revoked = false := by
  cases erased <;> cases revoked <;> simp [explain]

#print axioms a_nonfinal_disposal_waits_exactly_on_its_origin
#print axioms a_final_disposal_waits_on_the_whole_family
#print axioms destroy_checks_the_origin_and_revocation
#print axioms durable_revocations_explain_destroyed_keys
#print axioms a_receipt_without_recorded_debt_breaks_the_order
#print axioms a_wait_raises_only_in_the_margin_or_without_a_witness
#print axioms revocation_in_either_branch_always_routes_to_serial
#print axioms an_acknowledged_retry_owes_its_own_group
#print axioms a_later_revocation_does_not_replace_a_requested_older_group
#print axioms an_unexplained_missing_key_faults

end RTDB.Erase.CustodyDestroy
