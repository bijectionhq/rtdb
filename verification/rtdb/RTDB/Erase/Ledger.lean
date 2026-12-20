import Logkeeper.Catalog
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

/-- One protection, newest first. The successor of u64::MAX denotes Exhausted.
These are admitted closes, never a listing of surviving rows. -/
def generationFloor : List Nat → Nat
  | [] => 0
  | g :: past => max (generationFloor past) (g + 1)

theorem floor_admits (past : List Nat) (g : Nat) :
    generationFloor past ≤ g ↔ ∀ closed ∈ past, closed < g := by
  induction past with
  | nil => simp [generationFloor]
  | cons c past ih =>
    rw [generationFloor, List.forall_mem_cons, ← ih]
    omega

/-- Only the arm contributes to its notice. The next local snapshot also
includes the predecessor, even if a restore has rewound every data row. -/
theorem floor_join (arm past : List Nat) :
    generationFloor (arm ++ past) = max (generationFloor past) (generationFloor arm) := by
  induction arm with
  | nil => simp [generationFloor]
  | cons c arm ih => simp only [List.cons_append, generationFloor, ih, Nat.max_assoc]

def familyMaximum : Nat → Option Nat
  | 0 => none
  | n + 1 => some n

theorem family_roundtrip (floor : Nat) :
    (familyMaximum floor).elim 0 Nat.succ = floor := by
  cases floor <;> rfl

theorem family_admits (arm prior : List Nat) (g : Nat) :
    max (generationFloor prior) ((familyMaximum (generationFloor arm)).elim 0 Nat.succ) ≤ g ↔
      ∀ closed ∈ arm ++ prior, closed < g := by
  rw [family_roundtrip, ← floor_join, floor_admits]

/-- GenerationBelowFloor reports the exact minimum before consulting a lease.
None inside an available answer means this gate passed, not that the write landed. -/
def floorProbe (floor g : Nat) : Option (Option Nat) :=
  some (if g < floor then some floor else none)

def floorFuture (past : List Nat) :=
  Logkeeper.Catalog.Factors.future
    (Logkeeper.Fold.guardStep (fun (_ : List Nat) (g : Nat) => g < 2 ^ 64)
      (fun history g => g :: history))
    (fun history => floorProbe (generationFloor history)) (some past)

theorem floor_factor (past : List Nat) :
    floorFuture past = Logkeeper.Catalog.Factors.future
      (Logkeeper.Fold.guardStep (fun (_ : Nat) (g : Nat) => g < 2 ^ 64)
        (fun floor g => max floor (g + 1))) floorProbe (some (generationFloor past)) := by
  symm
  exact Logkeeper.Catalog.Factors.future_guarded
    (fun (_ : List Nat) (g : Nat) => g < 2 ^ 64) (fun history g => g :: history)
    (fun (_ : Nat) (g : Nat) => g < 2 ^ 64) (fun floor g => max floor (g + 1))
    generationFloor (fun _ => True) (fun history => floorProbe (generationFloor history))
    floorProbe (fun _ _ _ => Iff.rfl) (fun _ _ _ _ => ⟨trivial, rfl⟩)
    (fun _ _ _ => rfl) past trivial

theorem floor_minimal (a b : List Nat) :
    floorFuture a = floorFuture b ↔ generationFloor a = generationFloor b := by
  rw [floor_factor, floor_factor]
  constructor
  · intro same
    have probe_inj (x y : Nat) (eq : floorProbe x 0 = floorProbe y 0) : x = y := by
      cases x <;> cases y <;> simp [floorProbe] at eq ⊢ <;> assumption
    apply probe_inj
    exact ((Logkeeper.Catalog.Factors.step_iff
      (fun (_ : Nat) (g : Nat) => g < 2 ^ 64) (fun floor g => max floor (g + 1))
      floorProbe (generationFloor a) (generationFloor b)).mp same).1 0
  · intro same
    rw [same]

theorem same_floor_distinct_duties :
    floorFuture [4, 1] = floorFuture [4] ∧ (1 : Nat) ∈ [4, 1] ∧ (1 : Nat) ∉ [4] ∧
      familyMaximum (generationFloor [1]) ≠ familyMaximum (generationFloor [1, 4]) := by
  rw [floor_minimal]
  decide

theorem single_publication (dirty : Unit → Bool) (name : Unit) (current g : Nat) :
    admit_publish dirty current [⟨name, g⟩] = true ↔ g = current ∧ dirty name = false := by
  constructor
  · intro accepted
    exact publish_clean_after_arm accepted (entry := ⟨name, g⟩) (by simp)
  · rintro ⟨rfl, clean⟩
    simp [admit_publish, publication_tag, clean]

theorem reopened_publication (past : List Nat) (dirty : Unit → Bool)
    (name : Unit) (current g : Nat) :
    (generationFloor past ≤ g ∧ admit_publish dirty current [⟨name, g⟩] = true) ↔
      (∀ closed ∈ past, closed < g) ∧ g = current ∧ dirty name = false := by
  rw [floor_admits, single_publication]

/-- The selected request carries exact protection identities. Only the matching
    closes affect this probe, including after the receipt body is masked. -/
def closesFor (p : Nat) (units : List (Nat × Nat)) : List Nat :=
  units.filterMap fun u => if u.1 = p then some u.2 else none

theorem checkpoint_join (p : Nat) (prior suffix : List (Nat × Nat)) :
    generationFloor (closesFor p (prior ++ suffix)) =
      max (generationFloor (closesFor p prior)) (generationFloor (closesFor p suffix)) := by
  unfold closesFor
  rw [List.filterMap_append, floor_join, Nat.max_comm]

theorem checkpoint_publication (p : Nat) (prior suffix : List (Nat × Nat))
    (dirty : Unit → Bool) (name : Unit) (current g : Nat) :
    (max (generationFloor (closesFor p prior)) (generationFloor (closesFor p suffix)) ≤ g ∧
      admit_publish dirty current [⟨name, g⟩] = true) ↔
      (∀ closed ∈ closesFor p (prior ++ suffix), closed < g) ∧ g = current ∧ dirty name = false := by
  rw [← checkpoint_join, reopened_publication]

theorem protection_matters :
    generationFloor (closesFor 7 [(7, 4)]) = 5 ∧
    generationFloor (closesFor 7 [(8, 4)]) = 0 ∧
    generationFloor (closesFor 7 [(7, 0), (7, 4)]) = 5 := by
  decide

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
