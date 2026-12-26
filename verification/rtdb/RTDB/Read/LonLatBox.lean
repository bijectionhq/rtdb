set_option autoImplicit false
set_option linter.unusedSimpArgs false

/-!
# The law of a box between two meridians and two parallels

A box is given by its four sides in degrees. When its west lies east of its east, it goes over the
antimeridian. The longitudes -180 and 180 are one meridian, and at a pole each longitude is the
same point.

* `crosses_as_two`: a box over the antimeridian holds the points of two boxes, one from its west to
  180 and one from -180 to its east.
* `one_meridian`: a box holds both spellings of a point on the antimeridian, or neither.
* `pole_is_one_point`: at a pole a box looks at the latitude alone.

This models the order comparisons in geometry's `predicates/places.rs`.
The native Verus contracts cover binary64 comparisons and the split into longitude spans.
The integer model uses only their order and the identification of the two ends of the turn.
-/
namespace RTDB.Read.LonLatBox

/-- `Longitude span`. -/
def Spans (wraps pastWest toEast : Bool) : Prop :=
  wraps = true ∧ (pastWest = true ∨ toEast = true) ∨
    wraps = false ∧ pastWest = true ∧ toEast = true

instance (wraps pastWest toEast : Bool) : Decidable (Spans wraps pastWest toEast) :=
  inferInstanceAs (Decidable (_ ∨ _))

/-- `Closed membership`. -/
def Inside (latitude pole spanned antimeridian mirrored : Bool) : Prop :=
  latitude = true ∧ (pole = true ∨ spanned = true ∨ antimeridian = true ∧ mirrored = true)

/-- `between` of `BoxRegion::has`. -/
def between (west east longitude : Int) : Bool :=
  decide (Spans (decide (east < west)) (decide (west ≤ longitude)) (decide (longitude ≤ east)))

/-- `BoxRegion::has`. -/
def Holds (west south east north longitude latitude : Int) : Prop :=
  Inside (decide (south ≤ latitude ∧ latitude ≤ north)) (decide (latitude = 90 ∨ latitude = -90))
    (between west east longitude) (decide (longitude = 180 ∨ longitude = -180))
    (between west east (-longitude))

/-- The longitudes of a box, in words of the order alone. -/
def Between (west east longitude : Int) : Prop :=
  east < west ∧ (west ≤ longitude ∨ longitude ≤ east) ∨
    west ≤ east ∧ west ≤ longitude ∧ longitude ≤ east

theorem between_iff (west east longitude : Int) :
    between west east longitude = true ↔ Between west east longitude := by
  unfold between Spans Between
  simp only [decide_eq_true_eq, decide_eq_false_iff_not] <;> omega

theorem holds_iff (west south east north longitude latitude : Int) :
    Holds west south east north longitude latitude ↔
      (south ≤ latitude ∧ latitude ≤ north) ∧
        ((latitude = 90 ∨ latitude = -90) ∨ Between west east longitude ∨
          (longitude = 180 ∨ longitude = -180) ∧ Between west east (-longitude)) := by
  unfold Holds Inside
  simp only [decide_eq_true_eq, between_iff]

/-- The longitudes of a box over the antimeridian are those of its two parts. -/
theorem longitudes_split {west east longitude : Int} (crosses : east < west) (left : west ≤ 180)
    (right : -180 ≤ east) (low : -180 ≤ longitude) (high : longitude ≤ 180) :
    Between west east longitude ↔ Between west 180 longitude ∨ Between (-180) east longitude := by
  unfold Between
  omega

/-- **A box over the antimeridian is two boxes that end there.** -/
theorem crosses_as_two {west south east north longitude latitude : Int} (crosses : east < west)
    (left : west ≤ 180) (right : -180 ≤ east) (low : -180 ≤ longitude) (high : longitude ≤ 180) :
    Holds west south east north longitude latitude ↔
      Holds west south 180 north longitude latitude ∨
        Holds (-180) south east north longitude latitude := by
  rw [holds_iff west south east, holds_iff west south 180, holds_iff (-180) south east,
    longitudes_split crosses left right low high,
    longitudes_split (longitude := -longitude) crosses left right (by omega) (by omega)]
  constructor
  · intro ⟨inside, rest⟩
    rcases rest with pole | (first | second) | ⟨edge, first | second⟩
    · exact Or.inl ⟨inside, Or.inl pole⟩
    · exact Or.inl ⟨inside, Or.inr (Or.inl first)⟩
    · exact Or.inr ⟨inside, Or.inr (Or.inl second)⟩
    · exact Or.inl ⟨inside, Or.inr (Or.inr ⟨edge, first⟩)⟩
    · exact Or.inr ⟨inside, Or.inr (Or.inr ⟨edge, second⟩)⟩
  · intro held
    rcases held with ⟨inside, pole | first | ⟨edge, first⟩⟩ | ⟨inside, pole | second | ⟨edge, second⟩⟩
    · exact ⟨inside, Or.inl pole⟩
    · exact ⟨inside, Or.inr (Or.inl (Or.inl first))⟩
    · exact ⟨inside, Or.inr (Or.inr ⟨edge, Or.inl first⟩)⟩
    · exact ⟨inside, Or.inl pole⟩
    · exact ⟨inside, Or.inr (Or.inl (Or.inr second))⟩
    · exact ⟨inside, Or.inr (Or.inr ⟨edge, Or.inr second⟩)⟩

/-- **The antimeridian has two spellings and one answer.** -/
theorem one_meridian (west south east north latitude : Int) :
    Holds west south east north 180 latitude ↔ Holds west south east north (-180) latitude := by
  rw [holds_iff west south east north 180, holds_iff west south east north (-180)]
  have back : -(-180 : Int) = 180 := by decide
  rw [back]
  constructor
  · intro ⟨inside, rest⟩
    rcases rest with pole | here | ⟨_, there⟩
    · exact ⟨inside, Or.inl pole⟩
    · exact ⟨inside, Or.inr (Or.inr ⟨Or.inr rfl, here⟩)⟩
    · exact ⟨inside, Or.inr (Or.inl there)⟩
  · intro ⟨inside, rest⟩
    rcases rest with pole | here | ⟨_, there⟩
    · exact ⟨inside, Or.inl pole⟩
    · exact ⟨inside, Or.inr (Or.inr ⟨Or.inl rfl, here⟩)⟩
    · exact ⟨inside, Or.inr (Or.inl there)⟩

/-- **At a pole the longitude does not matter.** -/
theorem pole_is_one_point {west south east north longitude latitude : Int}
    (pole : latitude = 90 ∨ latitude = -90) :
    Holds west south east north longitude latitude ↔ south ≤ latitude ∧ latitude ≤ north := by
  rw [holds_iff]
  exact ⟨fun held => held.1, fun inside => ⟨inside, Or.inl pole⟩⟩

end RTDB.Read.LonLatBox
