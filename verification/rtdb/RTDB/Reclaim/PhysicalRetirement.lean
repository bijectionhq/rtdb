import RTDB.Writer.RootLife
import RTDB.Reclaim.Kernel
import RTDB.Reclaim.Provider
import RTDB.Reclaim.RetirementIdentity

namespace RTDB.Reclaim.PhysicalRetirement

open RetirementIdentity (ObjectVersion Publication deleteExact)

def providerKey (version : ObjectVersion) : Nat × Nat :=
  (version.providerNamespace, version.physicalKey)

def inventory (publications : List Publication) : Provider.Inventory (Nat × Nat) Nat :=
  fun key version => ∃ publication ∈ publications,
    providerKey publication.identity = key ∧ publication.identity.version = version

theorem provider_identity_eq {before after : ObjectVersion} :
    before = after ↔ providerKey before = providerKey after ∧ before.version = after.version := by
  cases before
  cases after
  simp [providerKey, and_assoc]

theorem exact_retirement_matches_provider (selected : ObjectVersion) (publications : List Publication)
    (key : Nat × Nat) (version : Nat) :
    inventory (deleteExact selected publications) key version ↔
      Provider.erase (inventory publications) (providerKey selected) selected.version key version := by
  constructor
  · rintro ⟨publication, member, atKey, atVersion⟩
    have available := List.mem_filter.mp member
    have different : publication.identity ≠ selected := of_decide_eq_true available.2
    refine ⟨⟨publication, available.1, atKey, atVersion⟩, ?_⟩
    intro same
    exact different (provider_identity_eq.mpr ⟨atKey.trans same.1, atVersion.trans same.2⟩)
  · rintro ⟨⟨publication, member, atKey, atVersion⟩, different⟩
    have retained : publication.identity ≠ selected := by
      intro same
      exact different ⟨atKey.symm.trans (congrArg providerKey same),
        atVersion.symm.trans (congrArg ObjectVersion.version same)⟩
    exact ⟨publication, List.mem_filter.mpr ⟨member, decide_eq_true retained⟩, atKey, atVersion⟩

/-- A scan partitions the catalog itself before sidecar I/O.
    Cached verdicts have already been copied when the shared index can change. -/
theorem scan_partition {α : Type} (catalog : List α) (held : α → Bool)
    (due : α → Prop) (file : α) :
    (file ∈ catalog.filter held ∧ due file) ∨
      (file ∈ catalog.filter (fun f => !(held f)) ∧ due file) ↔
      file ∈ catalog ∧ due file := by
  cases h : held file <;> simp [List.mem_filter, h]

theorem shared_deadline (first second bound : Nat) :
    min first second ≤ bound ↔ first ≤ bound ∨ second ≤ bound := by
  omega

/-- Looking up a skipped file again after eviction loses the only hit. -/
theorem eviction_counterexample :
    let catalog := [1, 2]
    let misses := catalog.filter (fun n => n != 1)
    let afterEviction := ([] : List Nat)
    1 ∈ catalog ∧ 1 ∉ afterEviction ++ misses := by
  decide

/-- A covered catalog can occur with several different recovery bodies.
    The seal selects by body digest, independently of listing order. -/
theorem sealed_selection {α : Type} (digest : α → Nat) (sealDigest : Nat)
    (images : List α) (image : α) :
    image ∈ images.filter (fun i => digest i == sealDigest) ↔
      image ∈ images ∧ digest image = sealDigest := by
  simp [List.mem_filter]

open RTDB.Reclaim.Kernel.Reservation

/-- RootInventory and the position reader use independent name sources.
Only successful fresh reads enter selection. An unavailable read aborts
the pass before this projection. A missing object has no image. -/
def recoveryBodies (listed : List Nat) (rows : List (Nat × Bool))
    (fresh : Nat → Option Nat) (sealDigest : Nat) : List Nat :=
  ((sweepNames listed rows).eraseDups.filterMap fresh).filter (fun body => body == sealDigest)

theorem recovery_body_iff (listed : List Nat) (rows : List (Nat × Bool))
    (fresh : Nat → Option Nat) (sealDigest body : Nat) :
    body ∈ recoveryBodies listed rows fresh sealDigest ↔
      (∃ key ∈ sweepNames listed rows, fresh key = some body) ∧ body = sealDigest := by
  simpa only [recoveryBodies, List.mem_filterMap, List.mem_eraseDups] using
    (sealed_selection (fun x : Nat => x) sealDigest ((sweepNames listed rows).eraseDups.filterMap fresh) body)

/-- The admission directory can find a loser even when the object
listing omits it. Its body cannot stand in for the installed seal. -/
theorem named_loser (listed : List Nat) (rows : List (Nat × Bool))
    (fresh : Nat → Option Nat) (key sealDigest body : Nat)
    (owed : (key, false) ∈ rows) (read : fresh key = some body) (lost : body ≠ sealDigest) :
    key ∈ sweepNames listed rows ∧ body ∈ (sweepNames listed rows).eraseDups.filterMap fresh ∧
    body ∉ recoveryBodies listed rows fresh sealDigest := by
  have found : key ∈ sweepNames listed rows := List.mem_append.mpr (Or.inr
    (List.mem_map.mpr ⟨(key, false), List.mem_filter.mpr ⟨owed, rfl⟩, rfl⟩))
  exact ⟨found, List.mem_filterMap.mpr ⟨key, List.mem_eraseDups.mpr found, read⟩,
    fun h => lost ((recovery_body_iff listed rows fresh sealDigest body).mp h).2⟩

/-- Replaying an erase needs a closed gate and an unpaid admission.
A fresh miss alone is compatible with both a paused send and a lost
erase reply. The permanent gate excludes a later admission only after close. -/
def resumeMissing (gate : Gate) (paid : Bool) : Bool :=
  decide (gate = .closed) && !paid

theorem resume_requires_close {gate : Gate} {paid : Bool}
    (retry : resumeMissing gate paid = true) :
    paid = false ∧ ∀ next, Change gate next → next = .closed := by
  cases gate with
  | available => simp [resumeMissing] at retry
  | closed => exact ⟨by simpa [resumeMissing] using retry, fun _ step => closed_stays step⟩

theorem same_miss_distinct_obligations :
    sweepNames [] [(7, false)] = [7] ∧
    resumeMissing (.available 1 1) false = false ∧
    resumeMissing .closed false = true ∧ resumeMissing .closed true = false ∧
    recoveryBodies [8] [(7, false)] (fun k => if k = 7 then none else some 2) 1 = [] := by
  decide

/-- The scan visits the permanent directory before looking for a head.
A returned read error has no verdict and contributes no attempt. The caller
keeps the first error separately. No completed traversal is assumed. -/
def attempts (visited : List Nat) (read : Nat → Option (Gate × Bool)) : List Nat :=
  visited.filter fun key =>
    match read key with
    | none => false
    | some (gate, paid) => resumeMissing gate paid

theorem attempted_iff (visited : List Nat) (read : Nat → Option (Gate × Bool)) (key : Nat) :
    key ∈ attempts visited read ↔ key ∈ visited ∧ read key = some (.closed, false) := by
  cases h : read key with
  | none => simp [attempts, List.mem_filter, h]
  | some row =>
    obtain ⟨gate, paid⟩ := row
    cases gate <;> cases paid <;> simp [attempts, List.mem_filter, h, resumeMissing]

/-- At the next successful read, interruption before the final tagged
write leaves the name due even after the primary erase. A lost CAS reply
permits either installed value. An unavailable row supplies no grant. -/
theorem retry_after_cut (visited : List Nat) (read : Nat → Option (Gate × Bool))
    (key bucket : Nat) (mounted : Option Nat) (remote erased absent installed : Bool)
    (seen : key ∈ visited)
    (row : read key = some (.closed,
      paidAt (.closed, some bucket) mounted remote erased absent installed)) :
    key ∉ attempts visited read ↔
      mounted = some bucket ∧ remote = true ∧ erased = true ∧ absent = true ∧ installed = true := by
  rw [show key ∉ attempts visited read ↔ ¬ (key ∈ visited ∧ read key = some (.closed, false)) from
    not_congr (attempted_iff visited read key)]
  have unpaid (b : Bool) : (¬ (key ∈ visited ∧
      some (Gate.closed, b) = some (.closed, false))) ↔ b = true := by
    cases b <;> simp [seen]
  rw [row, unpaid]
  simp [paidAt, canRetire, and_assoc]

/-- On a closed name, retain the exact outstanding destination, including
local-only work. The outer none is the permanent settled fence. -/
def outstanding (target : Option Nat) (paid : Bool) : Option (Option Nat) :=
  if paid then none else some target

/-- The selected never-versioned bucket either acknowledged a conditional
empty write or returned the empty payload. No read, a missing key and
a live payload cannot substitute for either observation. -/
def remoteReceipt (readback : Option (Option (List UInt8))) (putAck : Bool) : Bool :=
  putAck || decide (readback = some (some []))

/-- After an actual transfer admission, losing the destination in the
register requires all physical observations and the final installation.
The transfer may never have reached its destination. -/
theorem forget_transfer_iff (state : Nat → Gate × Option Nat)
    (steps : ∀ t, CustodyChange (state t) (state (t + 1)))
    {t finish bucket : Nat} (sent : registerTransfer bucket (state t) = some (state (t + 1)))
    (later : t + 1 ≤ finish) (closed : (state finish).1 = .closed)
    (mounted : Option Nat) (readback : Option (Option (List UInt8))) (putAck erased absent installed : Bool) :
    outstanding (state finish).2 (paidAt (state finish) mounted (remoteReceipt readback putAck) erased absent installed) = none ↔
      mounted = some bucket ∧ (putAck = true ∨ readback = some (some [])) ∧
      erased = true ∧ absent = true ∧ installed = true := by
  have finalRow : state finish = (.closed, some bucket) :=
    Prod.ext closed (transfer_retained state steps sent later)
  have cleared (p : Bool) : outstanding (some bucket) p = none ↔ p = true := by
    cases p <;> simp [outstanding]
  rw [finalRow]
  change outstanding (some bucket) _ = none ↔ _
  rw [cleared]
  simp [paidAt, canRetire, remoteReceipt, and_assoc]

/-- A fresh local head returns unknown, present or absent. A settled
retry can acknowledge only the last. No such input restores erase work.
The second component is the complete list of fresh absence decisions. -/
def closedReplay (target : Option Nat) (paid : Bool) (heads : List (Option Bool)) :=
  (outstanding target paid, heads.map fun absent => paid && (absent == some true))

/-- Equality of the outstanding work is exactly equivalence under every
future sequence of replay reads, even with a different recovery mount. -/
theorem replay_equivalent_iff (a b : Option Nat) (p q : Bool) :
    (∀ heads, closedReplay a p heads = closedReplay b q heads) ↔
      (p = true ∧ q = true) ∨ (p = false ∧ q = false ∧ a = b) := by
  constructor
  · intro same
    have work := congrArg Prod.fst (same [])
    cases p <;> cases q <;> simp [closedReplay, outstanding] at work ⊢ <;> exact work
  · rintro (⟨rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩) heads <;> rfl

theorem stale_replay_control :
    closedReplay (some 7) true [none, some false, some true] = (none, [false, false, true]) ∧
    remoteReceipt none false = false ∧ remoteReceipt (some none) false = false ∧
    remoteReceipt (some (some [1])) false = false ∧ remoteReceipt (some (some [])) false = true ∧
    outstanding (some 7) false ≠ outstanding (some 8) false ∧
    outstanding none false ≠ outstanding none true ∧
    closeAt 4 (.available 5 0) = false := by decide

theorem failed_prefix (earlier later : List Nat) (key : Nat)
    (read : Nat → Option (Gate × Bool)) (due : read key = some (.closed, false)) :
    key ∈ attempts (earlier ++ (key :: later)) read ∧
    ∀ next, Change .closed next → next = .closed := by
  exact ⟨(attempted_iff _ _ _).mpr ⟨by simp, due⟩,
    (resume_requires_close (gate := .closed) (paid := false) rfl).2⟩

open RTDB.Writer.RootLife in
/-- An installed predecessor, followed by a losing seal attempt, supplies
coverage only for its catalog. A second body at that catalog still has to
match the installed digest. Cleanup is independent of this projection. -/
theorem winner_after_competing_upload (winner loser : RootId) (s : Positioned)
    (listed : List Nat) (rows : List (Nat × Bool)) (fresh : Nat → Option Nat)
    (sealDigest body : Nat) :
    project (observe winner (observe winner s (.seal winner))
      (sealAttempt (some winner) loser)) = true ∧
    (body ∈ recoveryBodies listed rows fresh sealDigest ↔
      (∃ key ∈ sweepNames listed rows, fresh key = some body) ∧ body = sealDigest) := by
  refine ⟨?_, recovery_body_iff _ _ _ _ _⟩
  change project (observe winner s (.seal winner)) = true
  rw [seal_projection winner winner s rfl]
  simp

theorem same_catalog_distinct_debt :
    let images : List (Nat × Nat) := [(7, 1), (7, 2)]
    images.filter (fun i => i.1 == 7) = images ∧
      images.filter (fun i => i.2 == 1) = [(7, 1)] := by
  decide

/-- Each final edit contributes its patch and the objects in the encoded
    replacement. Repetition and sharing need no separate ownership list. -/
theorem ring_dependency {Edit Key : Type} (edits : List Edit)
    (patch : Edit → Key) (replacement : Edit → List Key) (key : Key) :
    key ∈ edits.flatMap (fun edit => patch edit :: replacement edit) ↔
      ∃ edit ∈ edits, key = patch edit ∨ key ∈ replacement edit := by
  simp [List.mem_flatMap]

theorem ambiguous_dependency_retained (landed uncertain : List Nat) (key : Nat)
    (pending : key ∈ uncertain) :
    key ∉ landed.filter (fun k => decide (k ∉ uncertain)) := by
  simp [List.mem_filter, pending]

theorem shared_patch_control :
    [1, 2, 3].filter (fun k => decide (k ∉ ([2, 4] : List Nat))) = [1, 3] := by
  decide

end RTDB.Reclaim.PhysicalRetirement
