import RTDB.Link.Generated
import RTDB.Writer.RetentionHolds

namespace RTDB.Link.retention_holds

open RTDB.Writer

theorem link_admit_root_spec (named requested : Vector UInt8 16) :
    admit_root_spec named requested ↔ RetentionHolds.rootFor named requested := by
  simp [admit_root_spec, RetentionHolds.rootFor]

theorem link_within_frontier_spec (position frontier : Nat) :
    within_frontier_spec position frontier ↔ RetentionHolds.withinFrontier position frontier := by
  simp [within_frontier_spec, RetentionHolds.withinFrontier]

theorem link_covers_spec (recorded : Option Nat) (requested : Nat) :
    covers_spec recorded requested ↔ RetentionHolds.alreadyRecorded recorded requested := by
  cases recorded <;> simp [covers_spec, RetentionHolds.alreadyRecorded]

theorem link_own (position opening : Nat) (inherited : Option Nat) :
    own position opening inherited ↔ RetentionHolds.ownFrame position opening inherited := by
  cases inherited <;> simp [own, RetentionHolds.ownFrame]

theorem link_fence_retired_spec (recorded : Option Int) (floor : Int) :
    fence_retired_spec recorded floor ↔ RetentionHolds.retired recorded floor := by
  cases recorded <;> simp [fence_retired_spec, RetentionHolds.retired]

theorem link_need_births_spec (recorded : Option Int) (opening : Int) :
    need_births_spec recorded opening ↔ RetentionHolds.needBirths recorded opening := by
  cases recorded <;> simp [need_births_spec, RetentionHolds.needBirths, Int.not_le]

theorem link_window_lane_spec (cursor standing : Option Nat) :
    window_lane_spec cursor standing = RetentionHolds.lower cursor standing := by
  cases standing with
  | none => cases cursor <;> rfl
  | some v =>
    cases cursor with
    | none => rfl
    | some w =>
      by_cases le : w ≤ v
      · simp [window_lane_spec, RetentionHolds.lower, le, Nat.min_eq_left le]
      · have rev : v ≤ w := by omega
        simp [window_lane_spec, RetentionHolds.lower, le, Nat.min_eq_right rev]

theorem link_fence_stands (fence : Nat) (raised : Option Nat) (expired : Bool) :
    fence_stands fence raised expired ↔ RetentionHolds.stands fence raised expired := by
  cases raised <;> cases expired <;> simp [fence_stands, RetentionHolds.stands]

theorem link_fenced (fence : Nat) (raised : Option Nat) (expired : Bool) :
    fenced fence raised expired = RetentionHolds.fenced fence raised expired := by
  simp [fenced, link_fence_stands, RetentionHolds.stands, RetentionHolds.fenced]

theorem link_search_opening_spec (floor opening : Int) :
    search_opening_spec floor opening ↔ RetentionHolds.searchOpening floor opening := by
  simp [search_opening_spec, RetentionHolds.searchOpening]

theorem link_opening_instant_spec (opening : Int) :
    opening_instant_spec opening = RetentionHolds.openingInstant opening := by
  simp [opening_instant_spec, RetentionHolds.openingInstant]

theorem link_predecessor_candidate_spec (next : Nat) (recorded : Option Int) (moment : Int) :
    predecessor_candidate_spec next recorded moment ↔ RetentionHolds.tryPredecessor next recorded moment := by
  simp [predecessor_candidate_spec, RetentionHolds.tryPredecessor]

theorem link_known_start_spec (time : Int) :
    known_start_spec time = RetentionHolds.knownStart time := by
  simp [known_start_spec, RetentionHolds.knownStart]

theorem link_readable_position_spec (first : Option Nat) (frontier : Nat) :
    readable_position_spec first frontier = RetentionHolds.readablePosition first frontier := by
  cases first <;> rfl

theorem link_opening_held (floor opening : Int) (recorded : Option Int) :
    opening_held floor opening recorded ↔ RetentionHolds.held floor opening recorded := by
  cases recorded <;> simp [opening_held, RetentionHolds.held]

#print axioms link_admit_root_spec
#print axioms link_within_frontier_spec
#print axioms RetentionHolds.a_root_cannot_serve_two_databases
#print axioms RetentionHolds.a_surviving_frame_is_local
#print axioms link_covers_spec
#print axioms RetentionHolds.a_later_record_keeps_retries
#print axioms link_own
#print axioms link_fence_retired_spec
#print axioms link_need_births_spec
#print axioms link_window_lane_spec
#print axioms link_fence_stands
#print axioms link_fenced
#print axioms link_search_opening_spec
#print axioms link_opening_instant_spec
#print axioms link_predecessor_candidate_spec
#print axioms link_known_start_spec
#print axioms link_readable_position_spec
#print axioms RetentionHolds.the_first_instant_excludes_an_exact_predecessor
#print axioms RetentionHolds.the_readable_start_stays_within_the_frontier
#print axioms link_opening_held
#print axioms RetentionHolds.unknown_time_protects_both
#print axioms RetentionHolds.skip_births_requires_evidence
#print axioms RetentionHolds.no_opening_skipped
#print axioms RetentionHolds.fence_and_window_both_hold
#print axioms RetentionHolds.no_frame_at_either_birth

end RTDB.Link.retention_holds
