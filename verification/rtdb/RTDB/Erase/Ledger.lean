import Std

namespace RTDB.Erase.Ledger

def rewrite (tainted : Unit → Bool) (live : List Unit) : List Unit := live.filter tainted

def rewrap (tainted : Unit → Bool) (live : List Unit) : List Unit := live.filter fun name => !tainted name

theorem plan_partition (tainted : Unit → Bool) (live : List Unit) (name : Unit) :
    (name ∈ rewrite tainted live ↔ name ∈ live ∧ tainted name = true) ∧
    (name ∈ rewrap tainted live ↔ name ∈ live ∧ tainted name = false) := by
  simp [rewrite, rewrap]

structure ManifestEntry (Unit : Type) where
  name : Unit
  generation : Nat

def admit_publish (tainted : Unit → Bool) (nextGeneration : Nat)
    (entries : List (ManifestEntry Unit)) : Bool := entries.all fun entry =>
  decide (entry.generation < nextGeneration) || !tainted entry.name

theorem publish_clean_after_arm {tainted : Unit → Bool} {nextGeneration : Nat}
    {entries : List (ManifestEntry Unit)} (admitted : admit_publish tainted nextGeneration entries = true)
    {entry : ManifestEntry Unit} (published : entry ∈ entries) (new : nextGeneration ≤ entry.generation) :
    tainted entry.name = false := by
  unfold admit_publish at admitted
  have clean := List.all_eq_true.mp admitted entry published
  simpa [Nat.not_lt.mpr new] using clean

inductive ClipAction where
  | keep | retargetFork | endOwner
  deriving DecidableEq

def clip_action (due readsOld isFork : Bool) : ClipAction :=
  if due && readsOld then
    if isFork then .retargetFork else .endOwner
  else .keep

theorem no_root_exempt (due readsOld isFork : Bool) :
    clip_action due readsOld isFork = .keep ↔ due = false ∨ readsOld = false := by
  cases due <;> cases readsOld <;> cases isFork <;> decide

theorem clip_unreaches_tainted_keys {oldKeys : Key → Prop}
    {live : Root → Prop} {reaches : Root → Key → Prop}
    (allLiveRootsClean : ∀ root key, live root → reaches root key → ¬ oldKeys key)
    {key : Key} (old : oldKeys key) : ¬ ∃ root, live root ∧ reaches root key := by
  rintro ⟨root, retained, reachesKey⟩
  exact allLiveRootsClean root key retained reachesKey old

structure RecoveryCover (Unit Key : Type) where
  image : Unit → Prop
  suffix : Unit → Prop
  sealingKey : Unit → Key

def RecoveryCover.needs (base : RecoveryCover Unit Key) (name : Unit) : Prop :=
  base.image name ∨ base.suffix name

def RecoveryCover.readable (base : RecoveryCover Unit Key) (present : Unit → Prop)
    (live : Key → Prop) : Prop :=
  ∀ name, base.needs name → present name ∧ live (base.sealingKey name)

theorem destroy_keeps_recovery {base : RecoveryCover Unit Key}
    {present : Unit → Prop} {live reachable : Key → Prop} {condemned : Key}
    (admissible : base.readable present live)
    (coverRoot : ∀ name, base.needs name → reachable (base.sealingKey name))
    (grant : ¬ reachable condemned) :
    base.readable present (fun key => live key ∧ key ≠ condemned) := by
  intro name needed
  rcases admissible name needed with ⟨stored, decryptable⟩
  refine ⟨stored, decryptable, ?_⟩
  intro equal
  exact grant (equal ▸ coverRoot name needed)

theorem disposal_preserves_fork (isFork : Bool) :
    clip_action true true isFork = .endOwner ↔ isFork = false := by
  cases isFork <;> decide

def disposal_receipt (plannedThrough receiptAt finalPosition : Nat)
    (planDigest precedingDigest : Nat) : Bool :=
  decide (plannedThrough + 1 = receiptAt ∧ receiptAt = finalPosition ∧ planDigest = precedingDigest)

theorem disposal_plan_before_terminal {plannedThrough receiptAt finalPosition planDigest precedingDigest : Nat}
    (recorded : disposal_receipt plannedThrough receiptAt finalPosition planDigest precedingDigest = true) :
    plannedThrough < receiptAt ∧ receiptAt = finalPosition ∧ planDigest = precedingDigest := by
  simp only [disposal_receipt, decide_eq_true_eq] at recorded
  exact ⟨by omega, recorded.2⟩

end RTDB.Erase.Ledger
