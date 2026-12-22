set_option autoImplicit false

/-!
# An index entry stays while a visible version needs it

A typed table keeps a `units` entry for each unit of a row and an `expires` entry for its expiry. A read that seeks an
index finds a row only through such an entry. The history here is of one row and one entry, newest batch first.

* A batch that writes a version needing the entry posts it (Verus `a_put_is_found_by_its_unit_and_its_expiry`).
* A batch that takes the entry away leaves no visible version that needs it. A sweep does so by its own test (Verus
  `a_sweep_ends_only_unneeded_entries`). An erase takes the entries of the units it closes, after it erased each
  version that carries one.
* A version that a batch hid is not shown again.

A place's entry is never taken away, so for it the second clause is empty.
-/

namespace RTDB.Read.IndexPostings

variable {V : Type}

structure Batch (V : Type) where
  wrote : List V
  posts : Bool
  takes : Bool

/-- Whether the index holds the entry after a history. -/
def held : List (Batch V) → Bool
  | [] => false
  | batch :: before => !batch.takes && (batch.posts || held before)

/-- What the batches of a history keep to. `visible` says which versions a read at the end of a history shows. -/
structure Kept (needs : V → Bool) (visible : List (Batch V) → V → Prop) : Prop where
  empty : ∀ v, ¬ visible [] v
  stays_hidden : ∀ batch before v, visible (batch :: before) v → v ∈ batch.wrote ∨ visible before v
  posted : ∀ batch before v, visible (batch :: before) v → v ∈ batch.wrote → needs v = true → batch.posts = true
  unneeded : ∀ batch before v, batch.takes = true → visible (batch :: before) v → needs v = false

/-- A read at any batch finds, through the index, each version it shows that needs the entry. -/
theorem visible_version_is_indexed {needs : V → Bool} {visible : List (Batch V) → V → Prop} (kept : Kept needs visible) :
    ∀ (history : List (Batch V)) (v : V), visible history v → needs v = true → held history = true
  | [], v, shown, _ => absurd shown (kept.empty v)
  | batch :: before, v, shown, need => by
    have stays : batch.takes = false := by
      cases taken : batch.takes with
      | false => rfl
      | true =>
        have none := kept.unneeded batch before v taken shown
        rw [need] at none
        exact absurd none (by decide)
    have present : (batch.posts || held before) = true := by
      rcases kept.stays_hidden batch before v shown with wrote | older
      · rw [kept.posted batch before v shown wrote need]
        rfl
      · rw [visible_version_is_indexed kept before v older need]
        exact Bool.or_true _
    show (!batch.takes && (batch.posts || held before)) = true
    rw [stays, present]
    rfl

/-- So a read that seeks an index by a term of its filter finds every version the filter selects, when the term holds
of each of them. For an expiry that is Verus `a_selected_expiry_is_sought`. For a unit the term is the filter's own
`_units` membership. -/
theorem selected_version_is_found {needs : V → Bool} {visible : List (Batch V) → V → Prop} {selects : V → Prop}
    (kept : Kept needs visible) (term : ∀ v, selects v → needs v = true) {history : List (Batch V)} {v : V}
    (shown : visible history v) (selected : selects v) : held history = true :=
  visible_version_is_indexed kept history v shown (term v selected)

/-- Control: a sweep that ends the entry of a version it leaves visible loses that version. -/
theorem a_needed_entry_taken_away_is_missed :
    held [⟨[], false, true⟩, (⟨[7], true, false⟩ : Batch Nat)] = false ∧
      held [⟨[], false, false⟩, (⟨[7], true, false⟩ : Batch Nat)] = true := by decide

#print axioms visible_version_is_indexed

end RTDB.Read.IndexPostings
