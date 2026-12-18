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
  providerNamespace : Nat
  qualifiedKey : Nat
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
  | .physicallyDischarged .conflict | .physicallyDischarged .convergedOther => owed.filter (fun h => decide (h ≠ receipt))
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

-- The register owns a token before it owns any right to transfer.
inductive Slot
  | unarmed
  | allocated (h : Handle)
  | attached (h : Handle)
deriving DecidableEq

def authorize (phase : Phase) (slot : Slot) (request : Handle) : Option Slot :=
  match phase, slot with
  | .writing _, .allocated h => if h = request then some (.attached request) else none
  | _, _ => none

theorem authorization_requires_custody (phase : Phase) (slot : Slot) (h : Handle) :
    authorize phase slot h = some (.attached h) ↔
      (∃ deadline, phase = .writing deadline) ∧ slot = .allocated h := by
  cases phase <;> cases slot <;> simp [authorize] <;> split <;> simp_all

inductive Cancellation
  | unconfirmed | allocationReleased | fenced
deriving DecidableEq

-- The closed register supplies the slot. The adapter supplies the scoped observation.
def discharge (slot : Slot) (receipt : Handle) (cancel : Cancellation)
    (present content operation : Bool) : Bool :=
  match slot with
  | .unarmed => false
  | .allocated h => decide (h = receipt ∧ cancel ≠ .unconfirmed)
  | .attached h =>
    decide (h = receipt) && cancelPhysicallySettled
      (settleCancelledUpload (decide (cancel = .fenced)) present content operation)

theorem release_is_not_a_fence (h : Handle) (present content : Bool) :
    discharge (.allocated h) h .allocationReleased present content false = true ∧
    discharge (.attached h) h .allocationReleased present content false = false ∧
    discharge (.attached h) h .fenced false false false = true := by
  cases present <;> cases content <;>
    simp [discharge, settleCancelledUpload, settleStagedUpload, cancelPhysicallySettled]

theorem stale_cleanup_cannot_pay (h other : Handle) (different : h ≠ other)
    (c : Cancellation) (p d op : Bool) :
    discharge (.allocated h) other c p d op = false ∧
    discharge (.attached h) other c p d op = false := by
  simp [discharge, different]

theorem attached_discharge_is_exact (h : Handle) (c : Cancellation) (p d op : Bool) :
    discharge (.attached h) h c p d op = true ↔
      c = .fenced ∨ (p = true ∧ d = true ∧ op = true) := by
  cases c <;> cases p <;> cases d <;> cases op <;>
    simp [discharge, settleCancelledUpload, settleStagedUpload, cancelPhysicallySettled]

theorem fenced_conflict_only_pays_debt (owed : List Handle) (h : Handle) :
    h ∉ pay owed h (settleCancelledUpload true true false false) := by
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

-- Cursor order is the strictly greater suffix followed by the wrapped prefix.
-- A completed turn deletes the head. Every interruption retains it behind the suffix.
def visits (paid : Nat → Bool) : Nat → List Handle → List Handle
  | 0, queue => queue
  | _n + 1, [] => []
  | n + 1, h :: rest => visits paid n (if paid n then rest else rest ++ [h])

theorem mixed_revisits (paid : Nat → Bool) (before after : List Handle) (target : Handle) :
    (visits paid before.length (before ++ target :: after)).head? = some target := by
  induction before generalizing after with
  | nil => rfl
  | cons h rest ih =>
    simp only [List.length_cons, List.cons_append, visits]
    split
    · exact ih after
    · rw [List.append_assoc]
      exact ih (after ++ [h])

theorem indefinite_pending (h : Handle) (n : Nat) :
    visits (fun _ => false) n [h] = [h] := by
  induction n with
  | zero => rfl
  | succ n ih => exact ih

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
