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

end RTDB.Reclaim.PhysicalRetirement
