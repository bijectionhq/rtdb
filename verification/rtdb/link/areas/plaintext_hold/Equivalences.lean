import RTDB.Link.Generated
import RTDB.Erase.PlaintextPlaces

/-! How long a place in a running process keeps a copy. `effects/src/plaintext_hold.rs` `hold_seconds`, the contract of
`longest_hold_seconds` in Verus area `plaintext_hold`, is Lean `RTDB.Erase.PlaintextPlaces.seconds`. Each shipped place is
one Lean place, and `every_bound_is_shipped` says that Lean gives no other place a bound. -/

namespace RTDB.Link.plaintext_hold

open RTDB.Erase

def placeOf : PlaintextPlace → PlaintextPlaces.Place
  | .LeasedUnit => .leaseCache
  | .SegmentKey => .segmentKey
  | .HeldRead => .query
  | .CatalogPage => .catalogCache
  | .Follower => .follower
  | .WriterRows => .writerLive

theorem link_hold_seconds (place : PlaintextPlace) :
    hold_seconds place = PlaintextPlaces.seconds (placeOf place) := by
  cases place <;> rfl

theorem link_still_held_spec (age hold : Nat) :
    still_held_spec age hold ↔ PlaintextPlaces.stillHeld age hold = true := by
  simp [still_held_spec, PlaintextPlaces.stillHeld]

theorem link_wide_held_spec (age hold : Nat) :
    wide_held_spec age hold ↔ PlaintextPlaces.stillHeld age (min hold 18446744073709551615) = true := by
  simp [wide_held_spec, PlaintextPlaces.stillHeld, Nat.lt_min]

theorem link_period_fits_spec (ns : Nat) (place : PlaintextPlace) :
    period_fits_spec ns place ↔ PlaintextPlaces.periodFits ns (placeOf place) = true := by
  simp [period_fits_spec, PlaintextPlaces.periodFits, link_hold_seconds]

theorem every_bound_is_shipped (place : PlaintextPlaces.Place) :
    PlaintextPlaces.today place = .within ↔ ∃ shipped, placeOf shipped = place := by
  constructor
  · intro ruled
    cases place with
    | telemetry | coreDump | deadFile | freedMemory => simp [PlaintextPlaces.today] at ruled
    | leaseCache => exact ⟨.LeasedUnit, rfl⟩
    | segmentKey => exact ⟨.SegmentKey, rfl⟩
    | query => exact ⟨.HeldRead, rfl⟩
    | catalogCache => exact ⟨.CatalogPage, rfl⟩
    | follower => exact ⟨.Follower, rfl⟩
    | writerLive => exact ⟨.WriterRows, rfl⟩
  · rintro ⟨shipped, rfl⟩
    cases shipped <;> rfl

/-- One shipped place is empty once the window of the erase and its shipped number of seconds have passed. -/
theorem shipped_place_is_empty {window start T : Nat} {s : PlaintextPlaces.State} (place : PlaintextPlace)
    (run : PlaintextPlaces.Reach PlaintextPlaces.today PlaintextPlaces.seconds window (.born start) s)
    (erased : s.erased = some T) (passed : T + window + hold_seconds place < s.now) :
    ∀ c ∈ s.copies, c.place ≠ placeOf place := by
  refine PlaintextPlaces.place_is_empty run erased ?_ (by rwa [link_hold_seconds] at passed)
  rw [(every_bound_is_shipped _).mpr ⟨place, rfl⟩]
  decide

#print axioms link_hold_seconds
#print axioms link_period_fits_spec
#print axioms link_still_held_spec
#print axioms link_wide_held_spec
#print axioms every_bound_is_shipped
#print axioms shipped_place_is_empty

end RTDB.Link.plaintext_hold
