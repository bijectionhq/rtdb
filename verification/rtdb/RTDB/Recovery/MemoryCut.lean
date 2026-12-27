/-!
A retained cut edits two streams of keys, removals and writes.
The decoder supplies order and equality observations from the concrete collections.
Indices refer to the old row until every replacement has been applied.
-/

namespace RTDB.Recovery.MemoryCut

open Classical

def emptyEdit (gone : Nat) (put : Nat) : Prop :=
  gone + put = 0

def orderedEdit (removals : Bool) (writes : Bool) : Prop :=
  removals = true ∧ writes = true

def checkPairs (interests : Bool) (deadlines : Bool) : Prop :=
  ¬ (interests = false ∧ deadlines = false)

def storedVersion (version : Nat) : Prop :=
  0 < version

def keepVersions (empty : Bool) (catalog : Nat) (erasure : Nat) (next_catalog : Nat) (next_erasure : Nat) : Prop :=
  empty = true ∧ (catalog, erasure) = (next_catalog, next_erasure)

def keepCarries (counts : Bool) (settled : Bool) (grouped : Bool) (held : Nat) (reflected : Nat) : Prop :=
  held = reflected ∧ counts = true ∧ settled = true ∧ grouped = true

def sampleBefore (left : Int) (right : Int) : Prop :=
  left + 1 ≤ right

def recountStats (redefined : Bool) (visibility_changed : Bool) : Prop :=
  ¬ (redefined = false ∧ visibility_changed = false)

def omitTable (same : Bool) (recount : Bool) (rows_empty : Bool) (stats_kept : Bool) : Prop :=
  recount = false ∧ same = true ∧ rows_empty = true ∧ stats_kept = true

def sameEvent (version_matches : Bool) (interval_matches : Bool) : Prop :=
  version_matches = true ∧ interval_matches = true

def eventSlot (index : Nat) (length : Nat) : Prop :=
  index + 1 ≤ length

def rewritePrefix (changed : Nat) (removed : Nat) : Prop :=
  0 < changed + removed

def sampleVersion (first : Nat) (other : Nat) : Prop :=
  other = first

def seriesDelta (remaining : Nat) (uniform : Bool) : Prop :=
  0 < remaining ∧ uniform = true

def tableHeader (unnamed : Bool) (known : Bool) : Prop :=
  unnamed = true ∧ known = true

/-- Reusing both registers preserves every epoch and excludes edits to any of the four maps. -/
theorem reuse_exact (gone put catalog erasure fresh erased held epoch : Nat)
    (counts settled grouped : Bool) :
    (keepVersions (decide (emptyEdit gone put)) catalog erasure fresh erased ∧
     keepCarries counts settled grouped held epoch) ↔
      gone = 0 ∧ put = 0 ∧ catalog = fresh ∧ erasure = erased ∧ held = epoch ∧
      counts = true ∧ settled = true ∧ grouped = true := by
  simp [keepVersions, emptyEdit, keepCarries, and_assoc]

theorem unpaired_unchanged (interests deadlines : Bool) :
    ¬ checkPairs interests deadlines ↔ interests = false ∧ deadlines = false := by
  simp [checkPairs]

theorem omission_preserves_basis (same redefined visibility rows stats : Bool)
    (skip : omitTable same (decide (recountStats redefined visibility)) rows stats) :
    redefined = false ∧ visibility = false ∧ same = true ∧ rows = true ∧ stats = true := by
  simp [omitTable, recountStats] at skip
  exact ⟨skip.1.1, skip.1.2, skip.2⟩

theorem append_only (changed removed : Nat) :
    ¬ rewritePrefix changed removed ↔ emptyEdit changed removed := by
  unfold rewritePrefix emptyEdit
  omega

/-- Bounding the greatest removed index protects every earlier index. -/
theorem earlier_slot {i last length : Nat} (order : i ≤ last) (bound : eventSlot last length) :
    eventSlot i length := by
  unfold eventSlot at *
  omega

theorem replacement_identity {α β : Type} [DecidableEq α] [DecidableEq β]
    (v w : α) (a b : β) :
    sameEvent (decide (v = w)) (decide (a = b)) ↔ (v, a) = (w, b) := by
  simp [sameEvent]

theorem sample_run {a b c : Int} (ab : sampleBefore a b) (bc : sampleBefore b c) :
    sampleBefore a c ∧ a ≠ c := by
  unfold sampleBefore at *
  omega

theorem reduction_preserves_version (remaining first other : Nat)
    (delta : seriesDelta remaining (decide (sampleVersion first other))) :
    remaining ≠ 0 ∧ first = other := by
  have same : sampleVersion first other := of_decide_eq_true delta.2
  exact ⟨Nat.ne_of_gt delta.1, Eq.symm same⟩

theorem edit_requires_both_orders (removed written : Bool) :
    ¬ orderedEdit removed written ↔ removed = false ∨ written = false := by
  cases removed <;> cases written <;> simp [orderedEdit]

theorem admitted_table (fresh : Bool) (defined cut : Nat)
    (header : tableHeader fresh (decide (defined ≤ cut))) :
    fresh = true ∧ defined ∈ List.range (cut + 1) := by
  simp [tableHeader] at header
  exact ⟨header.1, List.mem_range.mpr (by omega)⟩

theorem absent_version_excluded (versions : List Nat)
    (stored : ∀ v ∈ versions, storedVersion v) : 0 ∉ versions :=
  fun found => Nat.lt_irrefl 0 (stored 0 found)

/-- The removal check needs only the greatest element of a strictly ordered stream. -/
theorem removals_in_bounds (gone : List Nat) (length : Nat)
    (ascending : gone.Pairwise (· < ·))
    (checked : ∀ last, gone.getLast? = some last → eventSlot last length) :
    ∀ i ∈ gone, i < length := by
  intro i member
  cases h : gone.getLast? with
  | none => simp [List.getLast?_eq_none_iff.mp h] at member
  | some last =>
    have bound := checked last h
    obtain ⟨initial, rfl⟩ := List.getLast?_eq_some_iff.mp h
    rcases List.mem_append.mp member with prior | final
    · have lt := (List.pairwise_append.mp ascending).2.2 i prior last (by simp)
      exact earlier_slot (Nat.le_of_lt lt) bound
    · simp at final
      exact final.symm ▸ bound

/-- Replacing erased content at an admitted slot preserves the entire sequence of event identities. -/
theorem row_identity {Event Version Interval : Type} [DecidableEq Version] [DecidableEq Interval]
    (version : Event → Version) (valid : Event → Interval) (events : List Event)
    (i : Nat) (new : Event) (slot : eventSlot i events.length)
    (matchesOld : sameEvent (decide (version (events[i]'slot) = version new))
      (decide (valid (events[i]'slot) = valid new))) :
    (events.set i new).map (fun e => (version e, valid e)) =
      events.map (fun e => (version e, valid e)) := by
  have same := (replacement_identity _ _ _ _).mp matchesOld
  rw [List.map_set]
  have bound : i < (events.map (fun e => (version e, valid e))).length := by
    rw [List.length_map]
    exact slot
  have unchanged := List.set_getElem_self bound
  rw [List.getElem_map] at unchanged
  change (events.map (fun e => (version e, valid e))).set i (version new, valid new) = _
  rw [← same]
  exact unchanged

end RTDB.Recovery.MemoryCut
