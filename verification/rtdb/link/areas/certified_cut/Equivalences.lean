import RTDB.Link.Generated
import RTDB.System.RegionReturn

namespace RTDB.Link.certified_cut

open RTDB.System.RegionReturn

theorem link_base_contents_spec (root erases : Nat) :
    base_contents_spec root erases ↔ completeBase root erases := by
  simp [base_contents_spec, completeBase]

#print axioms link_base_contents_spec

theorem link_found (search : Except Nat Nat) :
    found search = manifestSlot search := by
  cases search <;> simp [found, selected, manifestSlot]

theorem link_suffix_gap (before position : Nat) :
    suffix_gap before position ↔ suffixGap before position := by
  simp [suffix_gap, adjacent, suffixGap]
  omega

#print axioms link_found
#print axioms link_suffix_gap

theorem link_one_opening {α : Type} (held : List α) :
    one_opening (!held.isEmpty) (!held.tail.isEmpty) ↔ uniqueOpening held := by
  cases held with
  | nil => simp [one_opening, uniqueOpening]
  | cons first rest => cases rest <;> simp [one_opening, uniqueOpening]

theorem link_settled_time (covered bucket now : Int) :
    settled_time covered bucket now ↔ settledAt covered bucket now := by
  simp [settled_time, settledAt]

#print axioms link_one_opening
#print axioms link_settled_time

theorem link_census_member_spec (behind hasCut : Bool) :
    census_member_spec behind hasCut ↔ censusMember behind hasCut := by
  simp [census_member_spec, censusMember, or_comm]

theorem link_retention_matches_spec (kept : Option Int) (held : Bool) :
    retention_matches_spec kept held ↔ retentionMatches kept held := by
  cases kept <;> cases held <;> simp [retention_matches_spec, retentionMatches]

theorem link_census_time_spec (behind : Option (Option Int)) (held : Bool) (census : Int) :
    census_time_spec behind held census = censusTime behind held census := by
  cases behind <;> cases held <;> simp [census_time_spec, censusTime]

theorem link_shipment_slot_spec {S : Type} [Nonempty S] (admitted : Option Bool) (vacant : Option S) :
    shipment_slot_spec admitted vacant = shipmentSlot admitted vacant := by
  rcases admitted with _ | (_ | _) <;> rfl

theorem link_retained_cut_spec {C : Type} [Nonempty C] (missed : Option (Option Int)) (census : Int) (cut : Option C) :
    retained_cut_spec missed census cut = retainedCut missed census cut := by
  rcases missed with _ | (_ | time) <;> cases cut <;> rfl

theorem link_settled_grant_spec (source sameFence successor : Bool) :
    settled_grant_spec source sameFence successor ↔ settledGrant source sameFence successor := by
  simp [settled_grant_spec, settledGrant, and_assoc]

#print axioms link_census_member_spec
#print axioms link_retention_matches_spec
#print axioms link_census_time_spec
#print axioms link_shipment_slot_spec
#print axioms link_retained_cut_spec
#print axioms link_settled_grant_spec

theorem link_observed_point_spec {D : Type} [Nonempty D] (database : D) (version : Nat) (openErase : Option Nat) :
    observed_point_spec database version openErase = observedPoint database version openErase := by
  cases openErase <;> simp [observed_point_spec, observedPoint]

#print axioms link_observed_point_spec

theorem link_advance_extent_spec (before first last : Nat) :
    advance_extent_spec before first last = extentEnd before first last := by
  have eq : (first : Int) = (before : Int) + 1 ↔ first = before + 1 := by omega
  simp [advance_extent_spec, extentEnd, eq]

theorem link_suffix_reaches_cut_spec (through certified : Nat) :
    suffix_reaches_cut_spec through certified ↔ suffixReachesCut through certified := by
  simp [suffix_reaches_cut_spec, suffixReachesCut]

#print axioms link_advance_extent_spec
#print axioms link_suffix_reaches_cut_spec

theorem link_image_cut_matches_spec (sameBasis : Bool) (position through : Nat) (time certifiedTime : Int) :
    image_cut_matches_spec sameBasis position through time certifiedTime ↔
      imageMatchesCut sameBasis position through time certifiedTime := by
  simp [image_cut_matches_spec, imageMatchesCut, and_assoc]

#print axioms link_image_cut_matches_spec

end RTDB.Link.certified_cut
