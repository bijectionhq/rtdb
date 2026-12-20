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
theorem sealed_selection {α : Type} (digest : α → Nat) (seal : Nat)
    (images : List α) (image : α) :
    image ∈ images.filter (fun i => digest i == seal) ↔
      image ∈ images ∧ digest image = seal := by
  simp [List.mem_filter]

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
