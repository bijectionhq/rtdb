import Logkeeper.MutationSettlement
import RTDB.Reclaim.Kernel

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

/-- A closed attempt's key order is fixed. Late resolutions can remove keys
but cannot insert a new one. The cursor may itself have disappeared. -/
def nextId (ids : List Nat) (cursor : Option Nat) : Option Nat :=
  match cursor with
  | none => ids.head?
  | some last =>
    match ids.find? (fun id => decide (last < id)) with
    | some id => some id
    | none => ids.head?

theorem next_after_removed (last first : Nat) (low high : List Nat)
    (passed : ∀ i ∈ low, i ≤ last) (ahead : last < first) :
    nextId (low ++ first :: high) (some last) = some first := by
  have found : (low ++ first :: high).find? (fun id => decide (last < id)) = some first := by
    induction low with
    | nil => simp [List.find?, ahead]
    | cons i rest ih =>
      have old := passed i (by simp)
      have tail := ih (fun j hj => passed j (by simp [hj]))
      simp [List.find?, Nat.not_lt.mpr old, tail]
  simp only [nextId, found]

theorem wrap_after_last (last first : Nat) (rest : List Nat)
    (passed : ∀ i ∈ first :: rest, i ≤ last) :
    nextId (first :: rest) (some last) = some first := by
  have missed : ∀ xs : List Nat, (∀ i ∈ xs, i ≤ last) →
      xs.find? (fun id => decide (last < id)) = none := by
    intro xs
    induction xs with
    | nil => intro _; rfl
    | cons i xs ih =>
      intro prior
      simp [List.find?, Nat.not_lt.mpr (prior i (by simp)), ih (fun j hj => prior j (by simp [hj]))]
  simp only [nextId, missed _ passed]

/-- A visit can lose an exact result before its payment CAS. A concurrent
lookup supplies ownership only. Other conclusions use a post-fence read. -/
inductive Visit
  | reserved
  | dispatched
  | interruptedAfterReply
  | allocation (cancel : Cancellation)
  | concurrent (creator : Handle)
  | readBack (cancel : Cancellation) (present content : Bool)

def paidAt (h : Handle) (slot : Slot) : Visit → Bool
  | .reserved | .dispatched | .interruptedAfterReply => false
  | .allocation c => match slot with
    | .allocated _ => discharge slot h c false false false
    | _ => false
  | .concurrent creator => match slot with
    | .attached _ => discharge slot h .unconfirmed true true (decide (creator = h))
    | _ => false
  | .readBack c p d => match slot with
    | .attached _ => discharge slot h c p d false
    | _ => false

theorem concurrent_exact (h creator : Handle) :
    paidAt h (.attached h) (.concurrent creator) = true ↔ creator = h := by
  simp [paidAt, attached_discharge_is_exact]

theorem empty_custody (h : Handle) (c : Cancellation) :
    paidAt h (.allocated h) (.allocation c) = true ↔ c ≠ .unconfirmed := by
  simp [paidAt, discharge]

/-- The actual outcome of the exact conditional replacement. An unknown
reply can correspond to either history. No client infers which from timeout. -/
inductive Payment
  | interrupted
  | refused
  | applied
  | appliedReplyLost
deriving DecidableEq

def Payment.landed : Payment → Bool
  | .applied | .appliedReplyLost => true
  | .interrupted | .refused => false

/-- The attempt key is fixed by the caller. The reservation and receipt
carry complete slots. Resolve compares again on every CAS base. -/
structure Resolution where
  receipt : Slot
  observation : Visit
  current : Option Slot
  payment : Payment

def removes (h : Handle) (reserved : Slot) (r : Resolution) : Bool :=
  decide (r.receipt = reserved) && paidAt h reserved r.observation &&
    decide (r.current = some reserved) && r.payment.landed

theorem resolve_turn (h : Handle) (reserved : Slot) (r : Resolution) :
    removes h reserved r = true ↔ r.receipt = reserved ∧
      paidAt h reserved r.observation = true ∧ r.current = some reserved ∧
      r.payment.landed = true := by
  simp [removes, and_assoc]

theorem exact_removal (h creator : Handle) (receipt : Slot) (current : Option Slot)
    (payment : Payment) :
    removes h (.attached h) ⟨receipt, .concurrent creator, current, payment⟩ = true ↔
      receipt = .attached h ∧ creator = h ∧ current = some (.attached h) ∧
      payment.landed = true := by
  simp [resolve_turn, concurrent_exact]

-- A negative lookup overlapping cancellation never produces readBack.
-- A fresh, completed observation after the exact fence may establish any
-- content result. Positive ownership alone uses concurrent instead.
theorem readback_payment (h : Handle) (c : Cancellation) (p d : Bool)
    (receipt : Slot) (current : Option Slot) (payment : Payment) :
    removes h (.attached h) ⟨receipt, .readBack c p d, current, payment⟩ = true ↔
      receipt = .attached h ∧ c = .fenced ∧ current = some (.attached h) ∧
      payment.landed = true := by
  simp [resolve_turn, paidAt, attached_discharge_is_exact]

-- Order starts just after the durable cursor. Before reservation there is no
-- turn. After reservation even an interrupted turn moves the head to the back.
def settleTurn (slot : Handle → Slot) (v : Resolution) : List Handle → List Handle
  | [] => []
  | h :: rest => if removes h (slot h) v then rest else rest ++ [h]

theorem sibling_survives (slot : Handle → Slot) (h other : Handle)
    (different : other ≠ h) (rest : List Handle) (v : Resolution) :
    other ∈ settleTurn slot v (h :: rest) ↔ other ∈ rest := by
  simp only [settleTurn]
  split <;> simp [different]

theorem foreign_or_stale (slot : Handle → Slot) (h : Handle) (rest : List Handle)
    (r : Resolution) (bad : r.receipt ≠ slot h ∨ r.current ≠ some (slot h) ∨
      r.payment.landed = false) :
    settleTurn slot r (h :: rest) = rest ++ [h] := by
  have keep : ¬ removes h (slot h) r = true := by
    intro yes
    obtain ⟨same, _, current, applied⟩ := (resolve_turn h (slot h) r).mp yes
    rcases bad with foreign | stale | interrupted
    · exact foreign same
    · exact stale current
    · simp [applied] at interrupted
  simp [settleTurn, keep]

def owned (h : Handle) (payment : Payment) : Resolution :=
  ⟨.attached h, .concurrent h, some (.attached h), payment⟩

/-- Two operations can name exactly the same bytes. Reserve A, lose its
continuation, visit B observing A, then pay A while losing the CAS reply.
B survives even a replay of A's genuine receipt or an allocation release. -/
theorem restart_payment (a : Handle) (id : Nat) (different : id ≠ a.operation) :
    let b := { a with operation := id }
    let slots := Slot.attached
    let dropped := settleTurn slots (owned a .interrupted) [a,b]
    let rotated := settleTurn slots ⟨.attached b, .concurrent a, some (.attached b), .applied⟩ dropped
    let restarted := settleTurn slots (owned a .appliedReplyLost) rotated
    dropped = [b,a] ∧ rotated = [a,b] ∧ restarted = [b] ∧
      settleTurn slots (owned a .applied) restarted = [b] ∧
      settleTurn slots ⟨.attached b, .readBack .allocationReleased true true,
        some (.attached b), .applied⟩ restarted = [b] ∧
      settleTurn slots ⟨.attached b, .readBack .fenced true true,
        some (.attached b), .appliedReplyLost⟩ restarted = [] := by
  intro b slots dropped rotated restarted
  have distinct : a ≠ b := fun eq => different (congrArg Handle.operation eq.symm)
  simp [restarted, rotated, dropped, slots, settleTurn, owned, exact_removal,
    readback_payment, distinct, Payment.landed]

def runVisits (slot : Handle → Slot) : List Resolution → List Handle → List Handle
  | [], q => q
  | v :: vs, q => runVisits slot vs (settleTurn slot v q)

theorem one_cycle (slot : Handle → Slot) (before after : List Handle) (h : Handle) (vs : List Resolution)
    (size : vs.length = before.length)
    (bounded : (before ++ h :: after).length ≤ 64) :
    ∃ tail, runVisits slot vs (before ++ h :: after) = h :: tail ∧
      tail.length ≤ before.length + after.length ∧ vs.length < 64 := by
  induction before generalizing vs after with
  | nil =>
    cases vs with
    | nil => exact ⟨after, rfl, by simp, by decide⟩
    | cons => simp at size
  | cons x xs ih =>
    cases vs with
    | nil => simp at size
    | cons v vs =>
      simp only [List.length_cons, Nat.succ.injEq] at size
      simp only [List.length_append, List.length_cons] at bounded
      simp only [List.cons_append, runVisits, settleTurn]
      split
      · obtain ⟨tail, path, len, _⟩ := ih (after := after) (vs := vs) size (by simp <;> omega)
        exact ⟨tail, path, by simp <;> omega, by simp <;> omega⟩
      · rw [List.append_assoc]
        obtain ⟨tail, path, len, _⟩ := ih (after := after ++ [x]) (vs := vs) size (by simp <;> omega)
        simp only [List.length_append, List.length_cons, List.length_nil] at len
        exact ⟨tail, path, by simp <;> omega, by simp <;> omega⟩

theorem productive_cycle (slot : Handle → Slot) (before after : List Handle) (h : Handle)
    (vs : List Resolution) (size : vs.length = before.length)
    (bounded : (before ++ h :: after).length ≤ 64)
    (attached : slot h = .attached h) (payment : Payment) (won : payment.landed = true) :
    ∃ tail, runVisits slot vs (before ++ h :: after) = h :: tail ∧
      settleTurn slot (owned h payment) (h :: tail) = tail ∧
      tail.length < (before ++ h :: after).length ∧ vs.length < 64 := by
  obtain ⟨tail, path, len, limit⟩ := one_cycle slot before after h vs size bounded
  refine ⟨tail, path, ?_, ?_, limit⟩
  · simp [settleTurn, attached, owned, resolve_turn, concurrent_exact, won]
  · simp only [List.length_append, List.length_cons]
    omega

/-- Useful service is a joint condition on a reached turn. The provider
replies for the reserved slot with release of an unsent allocation, a verified
creator, or an exact fence with fresh read-back. The register is responsive
and the conditional replacement wins, whether or not its reply returns. -/
inductive Service (h : Handle) : Slot → Resolution → Prop where
  | allocated (c : Cancellation) (released : c ≠ .unconfirmed) (p : Payment)
      (won : p.landed = true) :
      Service h (.allocated h) ⟨.allocated h, .allocation c, some (.allocated h), p⟩
  | completed (p : Payment) (won : p.landed = true) :
      Service h (.attached h) (owned h p)
  | fenced (present content : Bool) (p : Payment) (won : p.landed = true) :
      Service h (.attached h)
        ⟨.attached h, .readBack .fenced present content, some (.attached h), p⟩

theorem Service.pays {h : Handle} {s : Slot} {r : Resolution} (served : Service h s r) :
    removes h s r = true := by
  cases served with
  | allocated c released p won => simp [resolve_turn, empty_custody, released, won]
  | completed p won => simp [owned, resolve_turn, concurrent_exact, won]
  | fenced present content p won => simp [readback_payment, won]

/-- Count actual durable reservations, excluding scheduler delays. Arbitrary
interruptions are allowed. A service opportunity must coincide with the head
being dispatched. A permanently inaccessible last handle violates this premise. -/
theorem finite_drain (slot : Handle → Slot) (queue : Nat → List Handle)
    (visit : Nat → Resolution)
    (step : ∀ i, queue (i+1) = settleTurn slot (visit i) (queue i))
    (useful : ∀ start, (∀ i ≥ start, queue i ≠ []) →
      ∃ i ≥ start, ∃ h rest, queue i = h :: rest ∧ Service h (slot h) (visit i)) :
    ∃ i, queue i = [] := by
  have smaller (i : Nat) : (queue (i+1)).length ≤ (queue i).length := by
    rw [step]
    cases queue i with
    | nil => exact Nat.le_refl _
    | cons h rest =>
      simp only [settleTurn]
      split <;> simp
  have bounded (start i : Nat) (later : start ≤ i) :
      (queue i).length ≤ (queue start).length := by
    induction later with
    | refl => exact Nat.le_refl _
    | step _ ih => exact Nat.le_trans (smaller _) ih
  apply Classical.byContradiction
  intro never
  have drops (n : Nat) : ∃ i, (queue i).length + n ≤ (queue 0).length := by
    induction n with
    | zero => exact ⟨0, by simp⟩
    | succ n ih =>
      obtain ⟨start, bound⟩ := ih
      obtain ⟨i, later, h, rest, head, service⟩ :=
        useful start (fun i _ empty => never ⟨i, empty⟩)
      have le := bounded start i later
      rw [head, List.length_cons] at le
      refine ⟨i+1, ?_⟩
      rw [step, head, settleTurn, if_pos service.pays]
      omega
  obtain ⟨i, impossible⟩ := drops ((queue 0).length + 1)
  omega

theorem indefinite_sibling (h other : Handle) (different : other ≠ h) (n : Nat) :
    runVisits Slot.attached (List.replicate n
      ⟨.attached h, .concurrent other, some (.attached h), .applied⟩) [h] = [h] ∧
    runVisits Slot.attached (List.replicate n
      ⟨.attached h, .readBack .allocationReleased true true, some (.attached h), .applied⟩) [h] = [h] ∧
    runVisits Slot.attached (List.replicate n (owned h .interrupted)) [h] = [h] := by
  induction n with
  | zero => exact ⟨rfl, rfl, rfl⟩
  | succ n ih =>
    simpa [List.replicate_succ, runVisits, settleTurn, owned, exact_removal,
      readback_payment, different, Payment.landed] using ih

/-- The disposal driver observes a complete staging scan for this child.
One closed attempt contributes its actual remaining queue. Other attempts
can independently hold the barrier. A failed scan produces no Evidence. -/
def stagingEvidence (e : Kernel.Evidence) (otherWriters : Bool) (remaining : List Handle) :
    Kernel.Evidence :=
  { e with hasForkStagingWriters := otherWriters || !remaining.isEmpty }

/-- Between this turn and the scan there are no intervening resolutions.
Gone needs the last handle's exact payment, even with no roots left. A
Retire plan or completion of a logical discard need not clear this barrier. -/
theorem gone_after_turn (e : Kernel.Evidence) (otherWriters : Bool) (slot : Handle → Slot)
    (h : Handle) (rest : List Handle) (r : Resolution) (db : Kernel.Db)
    (gone : Kernel.verdict (stagingEvidence e otherWriters (settleTurn slot r (h :: rest))) =
      .gone db) :
    otherWriters = false ∧ rest = [] ∧ r.receipt = slot h ∧
      paidAt h (slot h) r.observation = true ∧ r.current = some (slot h) ∧
      r.payment.landed = true := by
  obtain ⟨_, _, _, _, noWriters, _⟩ := Kernel.gone_only_with_complete_evidence gone
  by_cases paid : removes h (slot h) r = true
  · refine ⟨?_, ?_, (resolve_turn h (slot h) r).mp paid⟩
    · cases otherWriters with
      | false => rfl
      | true => simp [stagingEvidence] at noWriters
    · cases rest with
      | nil => rfl
      | cons => simp [stagingEvidence, settleTurn, paid] at noWriters
  · cases rest <;> simp [stagingEvidence, settleTurn, paid] at noWriters

/-- Hold all unrelated disposal observations fixed. A paid head with a
sibling, or an interrupted final payment, still blocks destruction. -/
theorem disposal_restart :
    let e := { Kernel.Controls.heldAbsentDrop none with tombstone := true }
    let h : Handle := ⟨1,2,3,1,4,5,6,7,8,9⟩
    let sibling := { h with operation := 10, token := 11 }
    let payment := owned h .appliedReplyLost
    let observe := fun q => Kernel.verdict (stagingEvidence e false q)
    observe (settleTurn Slot.attached payment [h,sibling]) = .await .forkStagingActive ∧
      observe (settleTurn Slot.attached (owned h .interrupted) [h]) = .await .forkStagingActive ∧
      observe (settleTurn Slot.attached payment [h]) = .gone 1 := by
  decide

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
