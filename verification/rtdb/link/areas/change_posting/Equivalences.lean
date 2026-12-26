import RTDB.Link.Generated
import RTDB.Core.ChangePosting
import RTDB.System.Compose.StoredHistory

namespace RTDB.Link.change_posting

open RTDB.Core.ChangePosting

theorem link_ordered_spec (xs : Bytes) : ordered_spec xs = ordered xs := by
  induction xs with
  | nil => rw [ordered_spec]; rfl
  | cons x xs ih =>
    rw [ordered_spec, ordered]
    by_cases zero : x = 0 <;> simp [seqIndex, zero, ih]

private theorem clip_byte (n : Nat) :
    UInt8.ofNat (clipUnsigned 8 (n : Int)) = UInt8.ofNat (n % 256) := by
  have eq : clipUnsigned 8 (n : Int) = n % 256 := by
    change ((n : Int) % 256).toNat = _
    omega
  rw [eq]

theorem link_position_spec (p : Nat) : position_spec p = stamp p := by
  simp only [position_spec, clip_byte, stamp, unsigned, Nat.div_div_eq_div_mul]
  rfl

theorem link_changes_key_spec (place : Bytes) (position : Nat) (id : Bytes) :
    changes_key_spec place position id = key place position id := by
  rw [changes_key_spec, link_ordered_spec, link_position_spec, key, List.append_assoc]

theorem link_published_spec {Table : Type} [Nonempty Table] (changes : Table) (place : Bytes)
    (position : Nat) (id storage : Bytes) (index : Table) (posted row atPlace : Bytes) :
    published_spec changes place position id storage index posted row atPlace ↔
      published changes place position id storage index posted row atPlace := by
  simp only [published_spec, published_iff, link_changes_key_spec, and_assoc]

/-! ### The rows of a batch (`typed/src/seek/posting.rs`) -/

theorem link_row_key_spec (place id : Bytes) : row_key_spec place id = rowKey place id := by
  have small : width place ≤ 65535 := by unfold width; split <;> omega
  have high : clipUnsigned 8 ((width place / 256 : Nat) : Int) = width place / 256 :=
    clipUnsigned_nat 8 _ (by omega)
  have low : clipUnsigned 8 ((width place % 256 : Nat) : Int) = width place % 256 :=
    clipUnsigned_nat 8 _ (by omega)
  have length : (if place.length < 65535 then place.length else 65535) = width place := by
    unfold width
    split <;> rfl
  simp only [row_key_spec, rowKey]
  rw [length, high, low]

theorem link_is_at (stored place : Bytes) : is_at stored place ↔ IsAt stored place := by
  simp only [is_at, IsAt, link_row_key_spec]

theorem a_place_range_selects_exactly_its_rows {place other id : Bytes}
    (fits : place.length ≤ 65535) (also : other.length ≤ 65535) :
    is_at (row_key_spec other id) place ↔ place = other := by
  rw [link_is_at, link_row_key_spec, isAt_rowKey_iff fits also]

theorem link_change_of (stored : Bytes) (position : Nat) (posted : Bytes) :
    change_of stored position posted ↔ ChangeOf stored position posted := by
  simp only [change_of, ChangeOf, link_row_key_spec, link_changes_key_spec, and_assoc]

private theorem index_is {T : Type} [Nonempty T] {xs : List T} {n : Nat} {x : T} (found : xs[n]? = some x) :
    seqIndex xs (n : Int) = x := by
  rw [seqIndex, ite_eq_left (by omega : (0 : Int) ≤ (n : Int)), Int.toNat_natCast, found]
  rfl

private theorem found_at {T : Type} [Nonempty T] (xs : List T) {n : Nat} (inside : n < xs.length) :
    xs[n]? = some (seqIndex xs (n : Int)) := by
  have held : xs[n]? = some xs[n] := List.getElem?_eq_getElem inside
  rw [index_is held]
  exact held

theorem link_every_row_posted (rows : List (Option Bytes)) (puts : List (Option (Bytes × Bytes))) (position : Nat) :
    every_row_posted rows puts position ↔ EveryRowPosted rows puts position := by
  constructor
  · intro all i stored found
    obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp found
    have here := all (i : Int) (by omega)
    simp only [row_posted, index_is found] at here
    obtain ⟨j, range, posts⟩ := here
    obtain ⟨n, rfl⟩ := Int.eq_ofNat_of_zero_le (by omega : 0 ≤ j)
    have within : n < puts.length := by omega
    cases put : seqIndex puts (n : Int) with
    | none => simp [posts_row, put] at posts
    | some entry =>
      simp only [posts_row, put] at posts
      refine ⟨n, entry.1, by omega, ?_, (link_change_of _ _ _).mp posts.2⟩
      rw [found_at puts within, put, ← posts.1]
  · intro all i range
    obtain ⟨n, rfl⟩ := Int.eq_ofNat_of_zero_le (by omega : 0 ≤ i)
    have within : n < rows.length := by omega
    unfold row_posted
    cases row : seqIndex rows (n : Int) with
    | none => simp
    | some stored =>
      obtain ⟨j, posted, above, found, change⟩ := all n stored ((found_at rows within).trans (congrArg some row))
      obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp found
      refine ⟨(j : Int), by omega, ?_⟩
      simp only [posts_row, index_is found]
      exact ⟨trivial, (link_change_of _ _ _).mpr change⟩

/-- **What `StoredHistory` asks of a batch**, from the type invariant of `RowBatch` (`all_posted`, which
`RowBatch::into_steps` hands on). -/
theorem a_production_batch_posts {Rec V : Type}
    {means : RTDB.System.Compose.StoredHistory.Meaning Rec RTDB.System.Compose.StoredHistory.KeysOfATable.Key V} {record : Rec}
    {p : Nat} {rows : List (Option Bytes)} {puts : List (Option (Bytes × Bytes))} (contract : every_row_posted rows puts p)
    (edits : ∀ key write, write ∈ means.rows record → write.key = .row key → some key ∈ rows)
    (erases : ∀ key v, means.takes record (.row key) v ≠ .whole → some key ∈ rows)
    (written : ∀ posted row, some (posted, row) ∈ puts → ∃ write, write ∈ means.rows record ∧ write.key = .change posted) :
    RTDB.System.Compose.StoredHistory.Posts means RTDB.System.Compose.StoredHistory.KeysOfATable.rowOf
      RTDB.System.Compose.StoredHistory.KeysOfATable.entryOf p record :=
  RTDB.System.Compose.StoredHistory.KeysOfATable.a_batch_posts ((link_every_row_posted _ _ _).mp contract) edits erases written

#print axioms link_row_key_spec
#print axioms link_is_at
#print axioms a_place_range_selects_exactly_its_rows
#print axioms link_change_of
#print axioms link_every_row_posted
#print axioms a_production_batch_posts

end RTDB.Link.change_posting
