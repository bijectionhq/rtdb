import RTDB.Link.Generated
import RTDB.Read.SignedCount

/-! What the summary blocks of a section add up to is the signed total of `RTDB.Read.SignedCount`. Verus
`a_count_adds_the_signs_of_its_range` and `what_stands_adds_up` conclude `total` of the block sums, and
`a_count_is_the_standing_versions` carries that to the number of rows. -/

namespace RTDB.Link.section_blocks

open RTDB.Read.SignedCount (Entry Kept Life)

theorem link_weight {Version : Type} (cut : Nat) (entry : Entry Version) :
    weight cut entry.written entry.asserts = RTDB.Read.SignedCount.weight cut entry := by
  rcases entry with ⟨version, written, asserts⟩
  cases asserts <;> by_cases below : written ≤ cut <;> simp [weight, RTDB.Read.SignedCount.weight, below]

theorem link_total {Version : Type} (cut : Nat) (entries : List (Entry Version)) :
    total cut (entries.map fun entry => (entry.written, entry.asserts)) = RTDB.Read.SignedCount.total cut entries := by
  induction entries with
  | nil =>
      rw [total]
      simp [RTDB.Read.SignedCount.total]
  | cons entry rest ih =>
      have first : seqIndex ((entry.written, entry.asserts) :: rest.map fun other => (other.written, other.asserts)) 0
          = (entry.written, entry.asserts) := by simp [seqIndex]
      rw [List.map_cons, total, ite_eq_right (by simp), first]
      show weight cut entry.written entry.asserts + total cut (rest.map fun other => (other.written, other.asserts))
        = RTDB.Read.SignedCount.weight cut entry + RTDB.Read.SignedCount.total cut rest
      rw [link_weight, ih]

/-- The blocks of a range answer with the number of its versions that stand at the cut. `Kept` is the premise about what
the writes put there (`RTDB.Read.PairedEntries.every_write_keeps_the_pair`). -/
theorem a_count_is_the_standing_versions {Version : Type} [DecidableEq Version]
    (cut : Nat) (versions : List Version) (once : versions.Nodup) (entries : List (Entry Version))
    (known : ∀ entry ∈ entries, entry.version ∈ versions)
    (lives : Version → Life) (kept : ∀ version ∈ versions, Kept cut entries version (lives version)) :
    total cut (entries.map fun entry => (entry.written, entry.asserts))
      = ((versions.filter fun version => (lives version).stands cut).length : Int) :=
  (link_total cut entries).trans
    (RTDB.Read.SignedCount.a_count_is_the_number_of_standing_versions cut versions once entries known lives kept)

#print axioms link_weight
#print axioms link_total
#print axioms a_count_is_the_standing_versions

end RTDB.Link.section_blocks
