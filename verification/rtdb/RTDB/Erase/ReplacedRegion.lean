set_option autoImplicit false

/-!
# RTDB.Erase.ReplacedRegion

A replacement built after a region loss takes a fork family from the lost region. The family then has two sets of copies:
those of this storage domain, and those the lost region kept. A receipt speaks of the first set alone.

`purges` is the decision of `rtdb_erasure::settlement::source_region` (Verus area `source_region`, link area
`source_region`). An erase that it purges has no copy left in any region
(`a_purged_erase_has_no_copy_in_any_region`). The settlement of this storage domain is not enough
(`a_receipt_of_one_region_leaves_the_other`).

The second premise is that a family with copies in a lost region is recorded as imported. `inherit_birth` discharges it:
it writes the region before the family's first birth, so a crash between the two leaves no replacement without its region
(`a_born_replacement_names_its_region`), and the other order leaves one (`a_birth_first_can_lose_the_region`).

Premises and who discharges them:

* `settled`: a receipt whose lines all settled leaves no copy here. The erase pass, its audit and the settlement of the
  keyrings discharge it (`RTDB.Erase.Physical`, and `Settlement::Purged` by call-site reading).
* `recorded`: only an import leaves copies in a region that is not this one. The import path is the one caller of
  `inherit_birth`, and every other birth joins a family of this storage domain (call-site reading).
-/

namespace RTDB.Erase.ReplacedRegion

/-- When an erase is purged. -/
def purges (settledHere replaced : Bool) : Bool := settledHere && !replaced

inductive Region
  | here
  | lost

/-- Which copies of the erased rows each region still holds. -/
abbrev Holds (Copy : Type) := Region → Copy → Prop

theorem a_purged_erase_has_no_copy_in_any_region {Copy : Type} (holds : Holds Copy) (settledHere replaced : Bool)
    (settled : settledHere = true → ∀ copy, ¬ holds .here copy)
    (recorded : (∃ copy, holds .lost copy) → replaced = true)
    (purged : purges settledHere replaced = true) (region : Region) (copy : Copy) : ¬ holds region copy := by
  simp only [purges, Bool.and_eq_true, Bool.not_eq_true'] at purged
  cases region with
  | here => exact settled purged.1 copy
  | lost =>
    intro held
    have imported := recorded ⟨copy, held⟩
    rw [purged.2] at imported
    exact Bool.noConfusion imported

/-- The settlement of this storage domain alone says nothing of the lost region. Both premises hold here. -/
theorem a_receipt_of_one_region_leaves_the_other :
    ∃ (holds : Holds Unit) (settledHere replaced : Bool),
      (settledHere = true → ∀ copy, ¬ holds .here copy) ∧ ((∃ copy, holds .lost copy) → replaced = true) ∧
        settledHere = true ∧ purges settledHere replaced = false ∧ holds .lost () :=
  ⟨fun region _ => match region with | .here => False | .lost => True, true, true,
    fun _ _ held => held, fun _ => rfl, rfl, rfl, trivial⟩

/-! The writes of an import, and a crash after any of them. -/

inductive Write
  | region
  | birth
  deriving DecidableEq

/-- What is stored after a crash that let the first `reached` writes through. -/
def stored (writes : List Write) (reached : Nat) : List Write := writes.take reached

theorem a_born_replacement_names_its_region (reached : Nat) (born : Write.birth ∈ stored [.region, .birth] reached) :
    Write.region ∈ stored [.region, .birth] reached := by
  cases reached with
  | zero => simp [stored] at born
  | succ rest => simp [stored]

theorem a_birth_first_can_lose_the_region :
    Write.birth ∈ stored [.birth, .region] 1 ∧ Write.region ∉ stored [.birth, .region] 1 := by decide

end RTDB.Erase.ReplacedRegion
