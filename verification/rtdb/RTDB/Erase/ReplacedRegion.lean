set_option autoImplicit false

/-!
# RTDB.Erase.ReplacedRegion

A replacement built after a region loss takes a fork family from the lost region. The family then has two sets of copies:
those of this storage domain, and those the lost region kept. A receipt speaks of the first set alone. After a second loss
there are three.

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
* `truthful`: a region stated destroyed holds no copy. The operator who signs the statement discharges it. RTDB cannot check
  it, and a false statement makes the receipt false (`a_false_statement_purges_a_held_row`).
* `recorded`: only an import leaves copies in a region that is not this one. The import path is the one caller of
  `inherit_birth`, and every other birth joins a family of this storage domain (call-site reading).
-/

namespace RTDB.Erase.ReplacedRegion

/-- When an erase is purged. -/
def purges (settledHere replaced : Bool) : Bool := settledHere && !replaced

/-- A replacement needs at least one recorded loss and no outstanding loss. -/
def carriedReady (destroyed pending : Bool) : Bool := purges (destroyed || pending) pending

theorem carried_ready_iff (destroyed pending : Bool) :
    carriedReady destroyed pending = true ↔ destroyed = true ∧ pending = false := by
  cases destroyed <;> cases pending <;> decide

/-- Every statement has to be present before a recorded time can date a carried receipt. -/
def carriedStamp (destroyed pending : Bool) (recorded : Option Int) : Option Int :=
  if carriedReady destroyed pending then recorded else none

theorem carried_stamp_iff (destroyed pending : Bool) (recorded : Option Int) (observed : Int) :
    carriedStamp destroyed pending recorded = some observed ↔
      destroyed = true ∧ pending = false ∧ recorded = some observed := by
  cases destroyed <;> cases pending <;> simp [carriedStamp, carriedReady, purges]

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

/-! ## Several losses, and the statement that ends the wait for one of them

`lineage_secrets::replaced_regions` is `recorded`, and `region_destruction` answers for each whether it is in `stated`. It
answers only with a statement whose signature by this Cell's Control the asking node checked (`CheckedDestruction`). -/

section Losses

variable {Loss Copy : Type} [DecidableEq Loss]

/-- Whether some recorded loss has no statement. -/
def outstanding (recorded stated : List Loss) : Bool := recorded.any fun loss => !decide (loss ∈ stated)

theorem outstanding_false_iff (recorded stated : List Loss) :
    outstanding recorded stated = false ↔ ∀ loss ∈ recorded, loss ∈ stated := by
  simp [outstanding, List.any_eq_false]

theorem a_carried_receipt_covers_each_loss (recorded stated : List Loss) (stamp : Option Int) (observed : Int)
    (receipt : carriedStamp (!stated.isEmpty) (outstanding recorded stated) stamp = some observed) :
    stated.isEmpty = false ∧ (∀ loss ∈ recorded, loss ∈ stated) ∧ stamp = some observed := by
  obtain ⟨nonempty, complete, dated⟩ := (carried_stamp_iff _ _ _ _).mp receipt
  exact ⟨by simpa using nonempty, (outstanding_false_iff _ _).mp complete, dated⟩

/-- A purged erase has no copy here and none in any region the family was ever lost from. -/
theorem a_purged_erase_has_no_copy_after_any_number_of_losses (here : Copy → Prop) (lost : Loss → Copy → Prop)
    (settledHere : Bool) (recorded stated : List Loss)
    (settled : settledHere = true → ∀ copy, ¬ here copy)
    (named : ∀ loss copy, lost loss copy → loss ∈ recorded)
    (truthful : ∀ loss ∈ stated, ∀ copy, ¬ lost loss copy)
    (purged : purges settledHere (outstanding recorded stated) = true) :
    (∀ copy, ¬ here copy) ∧ ∀ loss copy, ¬ lost loss copy := by
  simp only [purges, Bool.and_eq_true, Bool.not_eq_true'] at purged
  refine ⟨settled purged.1, fun loss copy held => ?_⟩
  exact truthful loss ((outstanding_false_iff recorded stated).mp purged.2 loss (named loss copy held)) copy held

/-- The list that an import records: the source's own, which the certified image carries, and the source. -/
def imported (image : List Loss) (source : Loss) : List Loss := image ++ [source]

omit [DecidableEq Loss] in
/-- After any chain of losses the record names each of them, which is `named` above. -/
theorem every_loss_of_the_chain_is_recorded (losses : List Loss) : losses.foldl imported [] = losses := by
  have general : ∀ (rest held : List Loss), rest.foldl imported held = held ++ rest := by
    intro rest
    induction rest with
    | nil => intro held; simp
    | cons next rest ih => intro held; simp [List.foldl_cons, ih, imported]
  simpa using general losses []

/-- A statement ends the wait for its own loss alone. -/
theorem a_statement_leaves_every_other_region (recorded stated : List Loss) (other : Loss)
    (held : other ∈ recorded) (silent : other ∉ stated) (settledHere : Bool) :
    purges settledHere (outstanding recorded stated) = false := by
  have waits : outstanding recorded stated = true := by
    cases h : outstanding recorded stated with
    | true => rfl
    | false => exact absurd ((outstanding_false_iff recorded stated).mp h other held) silent
  simp [purges, waits]

end Losses

/-- An image without the source's list: the second import records the second loss alone. The statement about that one then
purges an erase whose row the first region still holds. Every premise but `named` holds. -/
theorem an_image_that_forgets_the_first_loss_purges_a_held_row :
    ∃ (recorded : List Nat) (lost : Nat → Unit → Prop),
      recorded = [1, 2].foldl (fun _ source => [source]) [] ∧ (∀ loss ∈ [2], ∀ copy, ¬ lost loss copy) ∧
        purges true (outstanding recorded [2]) = true ∧ lost 1 () := by
  refine ⟨[2], fun loss _ => loss = 1, rfl, ?_, by decide, rfl⟩
  intro loss member copy (held : loss = 1)
  simp only [List.mem_singleton] at member
  omega

/-- The statement is an assumption about the world, not a check of it. -/
theorem a_false_statement_purges_a_held_row :
    ∃ lost : Nat → Unit → Prop, lost 1 () ∧ purges true (outstanding [1] [1]) = true :=
  ⟨fun _ _ => True, trivial, by decide⟩

/-- A row that the certified image does not hold may still be in the lost region: the source can have acknowledged a commit
above the cut that wrote it, and the replacement sees the image alone. So an erase of a row written only after the import
is not excused from the wait. -/
theorem a_row_absent_from_the_image_may_be_held_by_the_source {Row : Type} (image : List Row) (row : Row) :
    ∃ source : List Row, image <+: source ∧ row ∈ source :=
  ⟨image ++ [row], ⟨[row], rfl⟩, by simp⟩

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
