import RTDB.Erase.Scope

namespace RTDB.Erase.Ledger

variable {Unit : Type}

def rewrite (tainted : Unit → Bool) (live : List Unit) : List Unit := live.filter tainted

def rewrap (tainted : Unit → Bool) (live : List Unit) : List Unit := live.filter fun name => !tainted name

theorem plan_partition (tainted : Unit → Bool) (live : List Unit) (name : Unit) :
    (name ∈ rewrite tainted live ↔ name ∈ live ∧ tainted name = true) ∧
    (name ∈ rewrap tainted live ↔ name ∈ live ∧ tainted name = false) := by
  simp [rewrite, rewrap]

structure ManifestEntry (Unit : Type) where
  name : Unit
  generation : Nat

def publication_tag (current generation : Nat) (dirty : Bool) : Nat :=
  if current ≠ generation then 1 else if dirty then 2 else 0

def admit_publish (tainted : Unit → Bool) (generation : Nat)
    (entries : List (ManifestEntry Unit)) : Bool := entries.all fun entry =>
  publication_tag generation entry.generation (tainted entry.name) == 0

theorem publish_clean_after_arm {tainted : Unit → Bool} {generation : Nat}
    {entries : List (ManifestEntry Unit)} (admitted : admit_publish tainted generation entries = true)
    {entry : ManifestEntry Unit} (published : entry ∈ entries) :
    entry.generation = generation ∧ tainted entry.name = false := by
  unfold admit_publish at admitted
  have clean := List.all_eq_true.mp admitted entry published
  by_cases same : generation = entry.generation
  · refine ⟨same.symm, ?_⟩
    cases dirty : tainted entry.name <;> simp [publication_tag, same, dirty] at clean ⊢
  · simp [publication_tag, same] at clean

theorem publish_excludes_erased_material {tainted : Unit → Bool}
    {summary : Unit → Scope.Summary Table Iid} {erase : Scope.Erase Table Iid}
    {generation : Nat} {entries : List (ManifestEntry Unit)}
    (taintSound : ∀ name, (summary name).tainted erase → tainted name = true)
    (admitted : admit_publish tainted generation entries = true)
    {entry : ManifestEntry Unit} (published : entry ∈ entries)
    {event : Scope.Event Table Iid} (covers : (summary entry.name).covers event) :
    ¬ erase.material event := by
  intro material
  have dirty := taintSound entry.name (Scope.material_implies_tainted covers material)
  have clean := (publish_clean_after_arm admitted published).2
  simp [dirty] at clean

theorem erased_wrap_precedes_arm {tainted : Unit → Bool}
    {summary : Unit → Scope.Summary Table Iid} {erase : Scope.Erase Table Iid}
    {successor : Nat} {before : List (ManifestEntry Unit)}
    {after : List (Nat × List (ManifestEntry Unit))}
    (taintSound : ∀ name, (summary name).tainted erase → tainted name = true)
    (previous : ∀ entry ∈ before, entry.generation < successor)
    (subsequent : ∀ publication ∈ after, admit_publish tainted publication.1 publication.2 = true)
    {entry : ManifestEntry Unit} (recorded : entry ∈ before ++ after.flatMap Prod.snd)
    {event : Scope.Event Table Iid} (covers : (summary entry.name).covers event)
    (material : erase.material event) : entry.generation < successor := by
  rcases List.mem_append.mp recorded with original | published
  · exact previous entry original
  · obtain ⟨publication, isSubsequent, inManifest⟩ := List.mem_flatMap.mp published
    exact (publish_excludes_erased_material taintSound (subsequent publication isSubsequent)
      inManifest covers material).elim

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
