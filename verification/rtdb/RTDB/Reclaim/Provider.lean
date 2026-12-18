import Logkeeper.MutationSettlement

universe u v

namespace RTDB.Reclaim.Provider

variable {Key : Type u} {Version : Type v}

abbrev Inventory (Key : Type u) (Version : Type v) := Key → Version → Prop

def erase (inventory : Inventory Key Version) (key : Key) (version : Version) :
    Inventory Key Version :=
  fun listedKey listedVersion =>
    inventory listedKey listedVersion ∧ ¬ (listedKey = key ∧ listedVersion = version)

def CompleteFor (listed actual : Inventory Key Version) (key : Key) (version : Version) : Prop :=
  actual key version → listed key version

theorem an_exact_removal_excludes_its_target (actual : Inventory Key Version) (key : Key)
    (version : Version) : ¬ erase actual key version key version := by
  simp [erase]

theorem an_exact_removal_preserves_other_versions (actual : Inventory Key Version)
    (key otherKey : Key) (version otherVersion : Version)
    (different : otherKey ≠ key ∨ otherVersion ≠ version) :
    erase actual key version otherKey otherVersion ↔ actual otherKey otherVersion := by
  have distinct : ¬ (otherKey = key ∧ otherVersion = version) := by
    intro same
    exact different.elim (fun h => h same.1) (fun h => h same.2)
  simp [erase, distinct]

theorem a_repeated_exact_removal_is_idempotent (actual : Inventory Key Version)
    (key otherKey : Key) (version otherVersion : Version) :
    erase (erase actual key version) key version otherKey otherVersion ↔
      erase actual key version otherKey otherVersion := by
  constructor
  · intro removed
    exact removed.1
  · intro removed
    exact ⟨removed, removed.2⟩

theorem a_complete_negative_observation_establishes_absence (listed actual : Inventory Key Version)
    (key : Key) (version : Version) (complete : CompleteFor listed actual key version)
    (unlisted : ¬ listed key version) : ¬ actual key version := by
  intro present
  exact unlisted (complete present)

#print axioms an_exact_removal_excludes_its_target
#print axioms an_exact_removal_preserves_other_versions
#print axioms a_repeated_exact_removal_is_idempotent
#print axioms a_complete_negative_observation_establishes_absence

namespace Fork

open Logkeeper.MutationSettlement

structure Handle where
  domain : Nat
  child : Nat
  attempt : Nat
  operation : Nat
  token : Nat
  key : Nat
  digest : Nat
  size : Nat
deriving DecidableEq

inductive Phase
  | writing (deadline : Nat)
  | draining
  | closed
  | finished
deriving DecidableEq

def expire (lower : Nat) : Phase → Phase
  | .writing deadline => if deadline < lower then .draining else .writing deadline
  | phase => phase

def authority : Phase → Option CancelAuthority
  | .writing _ | .finished => none
  | .draining => some .draining
  | .closed => some .logicallyClosed

theorem strict_expiry (deadline lower : Nat) :
    authority (expire lower (.writing deadline)) = some .draining ↔ deadline < lower := by
  by_cases past : deadline < lower <;> simp [expire, past, authority]

-- The cursor reservation retains every attached handle before starting I/O.
def reserve (phase : Phase) (owed : List Handle) : Option Phase :=
  match authority phase with
  | none => none
  | some a =>
    match settleCancelObligation a .pending with
    | .logicallyClosedPhysicalOwed => some (if owed.isEmpty then .finished else .closed)
    | _ => none

theorem reserve_requires_fence (phase next : Phase) (owed : List Handle)
    (won : reserve phase owed = some next) :
    (phase = .draining ∨ phase = .closed) ∧ next = (if owed.isEmpty then .finished else .closed) := by
  cases phase with
  | writing _ | finished => simp [reserve, authority] at won
  | draining => exact ⟨Or.inl rfl, (Option.some.inj won).symm⟩
  | closed => exact ⟨Or.inr rfl, (Option.some.inj won).symm⟩

def pay (owed : List Handle) (receipt : Handle) (result : CancelSettlement) : List Handle :=
  match settleCancelObligation .logicallyClosed result with
  | .physicallyDischarged .committed | .physicallyDischarged .abandoned
  | .physicallyDischarged .convergedOther => owed.filter (fun h => decide (h ≠ receipt))
  | _ => owed

theorem foreign_receipt_preserves_debt (owed : List Handle) (h other : Handle)
    (different : h ≠ other) (result : CancelSettlement) :
    h ∈ pay owed other result ↔ h ∈ owed := by
  cases result <;> simp [pay, settleCancelObligation, different]

theorem equal_bytes_need_operation (owed : List Handle) (h : Handle) (op : Nat)
    (other : op ≠ h.operation) :
    pay owed h (settleCancelledUpload false true true (decide (op = h.operation))) = owed := by
  rw [decide_eq_false other]
  rfl

theorem delayed_commit_pays_only_its_handle (owed : List Handle) (h : Handle) :
    h ∉ pay owed h (settleCancelledUpload false true true true) := by
  change h ∉ owed.filter (fun x => decide (x ≠ h))
  simp

-- Ordered ids greater than the cursor followed by those at or below it.
-- A pending or interrupted turn rotates its head to the end of the next cycle.
def turn : List Handle → List Handle
  | [] => []
  | h :: rest => rest ++ [h]

def turns : Nat → List Handle → List Handle
  | 0, queue => queue
  | n + 1, queue => turns n (turn queue)

theorem failed_prefix_cannot_starve (before after : List Handle) (target : Handle) :
    (turns before.length (before ++ target :: after)).head? = some target := by
  induction before generalizing after with
  | nil => rfl
  | cons h rest ih =>
    simp only [List.length_cons, List.cons_append, turns, turn, List.append_assoc]
    exact ih (after ++ [h])

-- A successful Writing.finish hands the staged result to its own adoption path.
def canFinish (phase : Phase) (owed : List Handle) : Bool :=
  match phase with
  | .writing _ => owed.isEmpty
  | _ => false

theorem retry_after_closure_cannot_publish (phase next : Phase) (owed : List Handle)
    (won : reserve phase owed = some next) (h : Handle) (result : CancelSettlement) :
    canFinish next (pay owed h result) = false := by
  rw [(reserve_requires_fence phase next owed won).2]
  split <;> rfl

def acceptTransfer (phase : Phase) (owed : List Handle) (receipt : Handle) : Bool :=
  match phase with
  | .writing _ => decide (receipt ∈ owed)
  | .draining | .closed | .finished => false

theorem sibling_cannot_consume_receipt (deadline : Nat) (owed : List Handle) (receipt : Handle)
    (absent : receipt ∉ owed) :
    acceptTransfer (.writing deadline) owed receipt = false ∧
    acceptTransfer (.writing deadline) (receipt :: owed) receipt = true ∧
    acceptTransfer .closed (receipt :: owed) receipt = false := by
  simp [acceptTransfer, absent]

inductive Claim
  | attaching
  | expired
  | discarding (order target : Nat)
  | discarded (order target fence : Nat)
deriving DecidableEq

def claim (prior : Option Claim) (requested : Claim) : Claim :=
  prior.getD requested

def closeDiscard (prior : Claim) (order target fence : Nat) : Claim :=
  if prior = .discarding order target then .discarded order target fence else prior

theorem attach_and_expiry_exclude_discard (order target fence : Nat) :
    closeDiscard (claim (some .attaching) (.discarding order target)) order target fence = .attaching ∧
    closeDiscard (claim (some .expired) (.discarding order target)) order target fence = .expired := by
  simp [closeDiscard, claim]

theorem discard_retry_binds_target (order target other fence : Nat) (different : other ≠ target) :
    closeDiscard (.discarding order target) order other fence = .discarding order target ∧
    claim (some (closeDiscard (.discarding order target) order target fence)) .attaching =
      .discarded order target fence := by
  simp [closeDiscard, claim, Ne.symm different]

#print axioms reserve_requires_fence
#print axioms foreign_receipt_preserves_debt
#print axioms failed_prefix_cannot_starve
#print axioms retry_after_closure_cannot_publish

end Fork

end RTDB.Reclaim.Provider
