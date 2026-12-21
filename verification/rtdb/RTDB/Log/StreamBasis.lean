import RTDB.Log.FrameAddress

/-!
The common aligned Home stream of journal replay and writer grants.
A supported offset fits the signed field and is nonnegative. Every
physical and logical position must fit in one unsigned word.
-/

set_option autoImplicit false

namespace RTDB

/-- Only supported alignments can index a journal. The basis comes from
    the selected physical cut and its database frontier, never a reservation. -/
structure StreamBasis where
  offset : Nat
  bounded : offset ≤ 9223372036854775807
  deriving DecidableEq

namespace StreamBasis

def alignedAt (through frontier : Nat) : Option StreamBasis :=
  if h : through ≤ frontier ∧ frontier ≤ 18446744073709551615 ∧
      frontier - through ≤ 9223372036854775807 then
    some ⟨frontier - through, h.2.2⟩
  else none

def coordinates (basis : StreamBasis) : FrameCoordinates := Log.FrameAddress.aligned basis.offset

theorem coordinates_injective : Function.Injective coordinates := by
  intro left right eq
  have offsets := congrArg FrameCoordinates.offset eq
  cases left
  cases right
  simp [coordinates, Log.FrameAddress.aligned] at offsets
  cases offsets
  rfl

def version (basis : StreamBasis) (p : Nat) : Option Nat :=
  if p + basis.offset ≤ 18446744073709551615 then some (p + basis.offset) else none

theorem version_iff {basis : StreamBasis} {p v : Nat} :
    basis.version p = some v ↔ p + basis.offset = v ∧ v < 2 ^ 64 := by
  unfold version
  split <;> simp <;> omega

theorem version_eq {basis : StreamBasis} {p v : Nat}
    (mapped : basis.version p = some v) : p + basis.offset = v :=
  (version_iff.mp mapped).1

theorem version_some {basis : StreamBasis} {p : Nat} (fits : p + basis.offset < 2 ^ 64) :
    basis.version p = some (p + basis.offset) :=
  version_iff.mpr ⟨rfl, fits⟩

/-- The fast natural-number addition is the signed address map restricted to
    the supported Home basis, including at the physical and version limits. -/
theorem coordinate_version (basis : StreamBasis) (p : Nat) :
    Log.FrameAddress.version basis.coordinates p = basis.version p := by
  apply Option.ext
  intro v
  rw [Log.FrameAddress.version_iff]
  have bound := basis.bounded
  simp only [coordinates, Log.FrameAddress.aligned, Log.FrameAddress.fits, UInt64.size, version]
  split <;> simp <;> omega

theorem aligned_iff (basis : StreamBasis) (p v : Nat) :
    alignedAt p v = some basis ↔ basis.version p = some v := by
  cases basis with
  | mk d bounded =>
    change alignedAt p v = some ⟨d, bounded⟩ ↔
      (if p + d ≤ 18446744073709551615 then some (p + d) else none) = some v
    unfold alignedAt
    split <;> split <;> simp <;> omega

/-- The upload captures the physical tip before the asynchronous write.
    A census projection version is never an input to tail coverage. -/
def position (basis : StreamBasis) (v : Nat) : Option Nat :=
  Log.FrameAddress.position basis.coordinates v

theorem position_iff (basis : StreamBasis) (p v : Nat) :
    basis.position v = some p ↔ basis.version p = some v := by
  rw [position, ← Log.FrameAddress.inverse, coordinate_version]

theorem position_eq {basis : StreamBasis} {p v : Nat}
    (mapped : basis.position v = some p) : p + basis.offset = v :=
  version_eq ((basis.position_iff p v).mp mapped)

def pendingTail (p : Nat) (published : Option Nat) : Bool :=
  match published with
  | none => true
  | some through => decide (through < p)

theorem tail_coverage {basis : StreamBasis} {p v through frontier : Nat}
    (claimed : basis.position v = some p) (published : basis.version through = some frontier) :
    pendingTail p (some through) = decide (frontier < v) := by
  have mapped := (basis.position_iff p v).mp claimed
  unfold version at mapped published
  split at mapped
  · split at published
    · have value := Option.some.inj mapped
      have root := Option.some.inj published
      unfold pendingTail
      by_cases h : through < p
      · simp [h, show frontier < v by omega]
      · simp [h, show ¬ frontier < v by omega]
    · contradiction
  · contradiction

/-- Writer recovery advances by one beyond any decisions still outstanding
    at the physical head. Both the head and the next grant must be representable. -/
def resume (basis : StreamBasis) (head through : Nat) : Option (Nat × Nat) :=
  let current := head + basis.offset
  let decided := max through current
  let next := head + (decided - current) + 1
  if decided < 18446744073709551615 then some (decided, next) else none

theorem resume_iff (basis : StreamBasis) {head through decided next : Nat} :
    basis.resume head through = some (decided, next) ↔
      decided = max through (head + basis.offset) ∧ decided < 18446744073709551615 ∧
        next + basis.offset = decided + 1 := by
  dsimp only [resume]
  split <;> simp <;> omega

theorem resume_none_iff (basis : StreamBasis) {head through : Nat} :
    basis.resume head through = none ↔
      18446744073709551615 ≤ head + basis.offset ∨ 18446744073709551615 ≤ through := by
  dsimp only [resume]
  split <;> simp <;> omega

theorem resume_exact (basis : StreamBasis) {head through decided next : Nat}
    (ok : basis.resume head through = some (decided, next)) :
    head < next ∧ decided = max through (head + basis.offset) ∧
    basis.version next = some (decided + 1) := by
  obtain ⟨selected, room, aligned⟩ := basis.resume_iff.mp ok
  exact ⟨by omega, selected, version_iff.mpr ⟨aligned, by omega⟩⟩

/-- A reservation above the recovered frontier changes the next grant.
    It cannot be forgotten to make the next physical position fit. -/
theorem contiguous_grant (basis : StreamBasis) (head reserved : Nat) :
    basis.resume head reserved = some (head + basis.offset, head + 1) ↔
      reserved ≤ head + basis.offset ∧ head + basis.offset < 18446744073709551615 := by
  rw [resume_iff]
  omega

end StreamBasis
end RTDB
