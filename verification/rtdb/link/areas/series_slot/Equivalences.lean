import RTDB.Link.Generated
import RTDB.Read.Changes
import RTDB.Erase.SeriesInstant

/-! Which samples of a series a read at a cut sees. `format/src/timeseries/retraction_cut.rs` `seen_prefix`, the contract
of `seen_at` in Verus area `retraction_cut`, is Lean `RTDB.Read.Changes.seenAt`. Its `masked`, the contract of `masked_at`,
and `open_slot` of `fold-persisted/src/persisted/timeseries_store/standing_slot.rs`, over which `standing` is stated, are the
two halves of Lean `RTDB.Erase.SeriesInstant.Slot.openAt`. -/

namespace RTDB.Link.series_slot

open RTDB.Read.Changes
open RTDB.Erase.SeriesInstant

variable {α : Type}

theorem link_same_block_spec (held asked : Nat) :
    same_block_spec held asked ↔ reusableMask held asked := by
  simp only [same_block_spec, reusableMask]
  constructor
  · intro same names
    rw [same]
  · intro every
    have bit := every (fun b => decide (held = b))
    exact of_decide_eq_true (bit.symm.trans (by simp))

theorem index_at {T : Type} [Nonempty T] (xs : List T) (n : Nat) (inside : n < xs.length) :
    seqIndex xs (n : Int) = xs[n] := by
  simp [seqIndex, inside]

/-- On ascending versions `seenAt` counts exactly the versions at or before the cut. -/
theorem counted (cut : Nat) : ∀ versions : List Nat, versions.Pairwise (· < ·) →
    seenAt cut versions ≤ versions.length ∧
      (∀ i (h : i < versions.length), i < seenAt cut versions → versions[i] ≤ cut) ∧
      (∀ i (h : i < versions.length), seenAt cut versions ≤ i → cut < versions[i])
  | [], _ => by simp [seenAt]
  | v :: rest, up => by
    have parts := List.pairwise_cons.mp up
    obtain ⟨fits, low, high⟩ := counted cut rest parts.2
    by_cases seen : v ≤ cut
    · have count : seenAt cut (v :: rest) = seenAt cut rest + 1 := by simp [seenAt, seen]
      rw [count]
      refine ⟨by simp only [List.length_cons]; omega, ?_, ?_⟩
      · intro i h under
        cases i with
        | zero => exact seen
        | succ i =>
          have inside : i < rest.length := by simpa using h
          exact low i inside (by omega)
      · intro i h over
        cases i with
        | zero => omega
        | succ i =>
          have inside : i < rest.length := by simpa using h
          exact high i inside (by omega)
    · have count : seenAt cut (v :: rest) = 0 := by simp [seenAt, seen]
      rw [count]
      refine ⟨by omega, fun i h under => by omega, ?_⟩
      intro i h _
      cases i with
      | zero =>
        show cut < v
        omega
      | succ i =>
        have inside : i < rest.length := by simpa using h
        have above : v < rest[i] := parts.1 rest[i] (List.getElem_mem inside)
        show cut < rest[i]
        omega

theorem link_seen_prefix (cut : Nat) (versions : List Nat) (up : versions.Pairwise (· < ·)) (n : Nat) :
    seen_prefix versions cut (n : Int) ↔ n = seenAt cut versions := by
  obtain ⟨fits, low, high⟩ := counted cut versions up
  simp only [seen_prefix]
  constructor
  · intro held
    obtain ⟨_, top, before, after⟩ := held
    rcases Nat.lt_trichotomy n (seenAt cut versions) with under | same | over
    · have inside : n < versions.length := by omega
      have late := after (n : Int) ⟨by omega, by omega⟩
      rw [index_at versions n inside] at late
      have early := low n inside under
      omega
    · exact same
    · have inside : seenAt cut versions < versions.length := by omega
      have early := before (seenAt cut versions : Int) ⟨by omega, by omega⟩
      rw [index_at versions _ inside] at early
      have late := high _ inside (Nat.le_refl _)
      omega
  · intro same
    subst same
    refine ⟨by omega, by omega, ?_, ?_⟩
    · intro i inside
      have positive : 0 ≤ i := by omega
      obtain ⟨k, rfl⟩ := Int.eq_ofNat_of_zero_le positive
      have here : k < versions.length := by omega
      rw [index_at versions k here]
      exact low k here (by omega)
    · intro i inside
      have positive : 0 ≤ i := by omega
      obtain ⟨k, rfl⟩ := Int.eq_ofNat_of_zero_le positive
      have here : k < versions.length := by omega
      rw [index_at versions k here]
      exact high k here (by omega)

/-- The versions of the deltas that name the row: the bits of its slot in Lean. -/
def bitsOf (stamps : List Nat) (names : List Bool) : List Nat :=
  ((stamps.zip names).filter (fun d => d.2)).map (fun d => d.1)

theorem named_bit (stamps : List Nat) (names : List Bool) (same : names.length = stamps.length) (cut : Nat) :
    (∃ v ∈ bitsOf stamps names, v ≤ cut) ↔
      ∃ n, ∃ h : n < stamps.length, names[n]'(by omega) = true ∧ stamps[n] ≤ cut := by
  constructor
  · intro ⟨v, member, early⟩
    simp only [bitsOf, List.mem_map, List.mem_filter] at member
    obtain ⟨⟨stamp, name⟩, ⟨there, on⟩, rfl⟩ := member
    obtain ⟨n, inside, found⟩ := List.getElem_of_mem there
    have here : n < stamps.length := by
      rw [List.length_zip] at inside
      omega
    rw [List.getElem_zip] at found
    have parts := Prod.mk.inj found
    exact ⟨n, here, parts.2.trans on, by rw [parts.1]; exact early⟩
  · intro ⟨n, here, on, early⟩
    have inside : n < (stamps.zip names).length := by
      rw [List.length_zip]
      omega
    have there := List.getElem_mem inside
    rw [List.getElem_zip] at there
    refine ⟨stamps[n], ?_, early⟩
    simp only [bitsOf, List.mem_map, List.mem_filter]
    exact ⟨_, ⟨there, on⟩, rfl⟩

/-- A slot is open where its block was made by the cut and `masked` does not hold of it. -/
theorem link_masked (row : α) (born : Nat) (base : Bool) (stamps : List Nat) (names : List Bool)
    (same : names.length = stamps.length) (cut : Nat) :
    (Slot.mk row born base (bitsOf stamps names)).openAt cut = true ↔
      born ≤ cut ∧ ¬ masked base stamps names cut := by
  have masked_names : masked base stamps names cut ↔ base = true ∨ ∃ v ∈ bitsOf stamps names, v ≤ cut := by
    rw [named_bit stamps names same]
    simp only [masked, and_assoc]
    apply or_congr Iff.rfl
    constructor
    · intro h
      obtain ⟨i, h1⟩ := h
      have low : 0 ≤ i := And.left h1
      have h2 := And.right h1
      have top : i < (stamps.length : Int) := And.left h2
      have h3 := And.right h2
      have on : seqIndex names i = true := And.left h3
      have early : seqIndex stamps i ≤ cut := And.right h3
      obtain ⟨n, rfl⟩ := Int.eq_ofNat_of_zero_le low
      have here : n < stamps.length := by omega
      rw [index_at names n (by omega)] at on
      rw [index_at stamps n here] at early
      exact ⟨n, here, on, early⟩
    · intro h
      obtain ⟨n, here, on, early⟩ := h
      exact Exists.intro (n : Int) (And.intro (by omega) (And.intro (by omega)
        (And.intro (by rw [index_at names n (by omega)]; exact on) (by rw [index_at stamps n here]; exact early))))
  rw [masked_names]
  cases base <;> simp [Slot.openAt]

theorem link_open_slot (s : Slot α) (cut : Nat) :
    open_slot s.born (s.base || s.bits.any (fun v => decide (v ≤ cut))) cut ↔ s.openAt cut = true := by
  simp only [open_slot, Slot.openAt]
  cases s.base <;> cases s.bits.any (fun v => decide (v ≤ cut)) <;> simp

/-- The ordered join in `row_masks::gathered` hides exactly the rows closed by the deltas at this cut or the base.
The count is the actual prefix length from `seen_at`. -/
theorem link_prefix_masked (row : α) (born : Nat) (base : Bool) (stamps : List Nat) (names : List Bool)
    (same : names.length = stamps.length) (up : stamps.Pairwise (· < ·)) (cut n : Nat)
    (seen : seen_prefix stamps cut (n : Int)) :
    (Slot.mk row born base (bitsOf stamps names)).openAt cut = true ↔
      born ≤ cut ∧ ¬ prefix_masked base names (n : Int) := by
  have size := (link_seen_prefix cut stamps up n).mp seen
  obtain ⟨fits, low, high⟩ := counted cut stamps up
  have in_prefix : prefix_masked base names (n : Int) ↔ base = true ∨ ∃ v ∈ bitsOf stamps names, v ≤ cut := by
    rw [named_bit stamps names same]
    simp only [prefix_masked, and_assoc]
    apply or_congr Iff.rfl
    constructor
    · rintro ⟨i, nonneg, before, on⟩
      obtain ⟨k, rfl⟩ := Int.eq_ofNat_of_zero_le nonneg
      have here : k < stamps.length := by omega
      rw [index_at names k (by omega)] at on
      exact ⟨k, here, on, low k here (by omega)⟩
    · rintro ⟨k, here, on, early⟩
      have before : k < n := by
        by_cases earlier : k < n
        · exact earlier
        · have late := high k here (by omega)
          omega
      refine ⟨(k : Int), by omega, by omega, ?_⟩
      rw [index_at names k (by omega)]
      exact on
  rw [in_prefix]
  cases base <;> simp [Slot.openAt]

#print axioms link_seen_prefix
#print axioms link_masked
#print axioms link_open_slot
#print axioms link_same_block_spec
#print axioms cached_mask_visible
#print axioms link_prefix_masked

end RTDB.Link.series_slot
