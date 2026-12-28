import RTDB.Link.Generated
import RTDB.Transaction.Predecessor

namespace RTDB.Link.predecessor_step

open RTDB.Transaction

def accessOf {T : Type} : Predecessor.StageRead T → StageAccess T
  | .refused => .Refused
  | .publicRow => .Public
  | .check pair => .Check pair

theorem link_stage_access_spec {D L : Type} [Nonempty D] [Nonempty L]
    (definition : Option (D × Bool)) (label : Option L) :
    stage_access_spec definition label = accessOf (Predecessor.stageAccess definition label) := by
  cases definition with
  | none => cases label <;> rfl
  | some pair =>
    obtain ⟨d, series⟩ := pair
    cases series <;> cases label <;> simp [stage_access_spec, Predecessor.stageAccess, accessOf]

theorem link_closed_reference_spec {T E : Type} [Nonempty T] [Nonempty E]
    (ref : T) (read : Except E Bool) :
    closed_reference_spec ref read = Predecessor.closedReference ref read := by
  cases read with
  | error reason => rfl
  | ok closed => cases closed <;> simp [closed_reference_spec, Predecessor.closedReference]

#print axioms link_stage_access_spec
#print axioms link_closed_reference_spec
#print axioms Predecessor.a_missing_definition_refuses_even_an_unlabelled_row
#print axioms Predecessor.only_an_open_answer_discharges_the_reference

theorem link_bounded_expiry_spec (ends : Option (Option Int × Option Int)) :
    bounded_expiry_spec ends = Predecessor.boundedExpiry ends := by
  rcases ends with _ | ⟨lower, _ | upper⟩ <;> rfl

#print axioms link_bounded_expiry_spec
#print axioms Predecessor.an_expiry_seek_keeps_exactly_the_bounded_range

theorem link_absence_range_spec (membership pinned : Bool) :
    absence_range_spec membership pinned ↔ Predecessor.absenceRange membership pinned := by
  cases membership <;> cases pinned <;> simp [absence_range_spec, Predecessor.absenceRange]

#print axioms link_absence_range_spec
#print axioms Predecessor.a_point_or_membership_cannot_certify_a_range

theorem link_review_changes_spec (wholesale : Bool) (expiring : Nat) (redacted : Bool) :
    review_changes_spec wholesale expiring redacted ↔ Predecessor.reviewChanges wholesale expiring redacted := by
  cases wholesale <;> cases redacted <;> simp [review_changes_spec, Predecessor.reviewChanges]

theorem link_has_certificate_spec (unchanged absent : Nat) :
    has_certificate_spec unchanged absent ↔ Predecessor.hasCertificate unchanged absent := by
  simp [has_certificate_spec, Predecessor.hasCertificate]

#print axioms link_review_changes_spec
#print axioms link_has_certificate_spec
#print axioms Predecessor.a_redaction_blocks_review
#print axioms Predecessor.an_absence_alone_can_supply_the_certificate

theorem link_prefix_span_spec (since through head : Nat) (eligible : Bool) :
    prefix_span_spec since through head eligible = Predecessor.prefixSpan since through head eligible := by
  cases eligible <;> simp [prefix_span_spec, Predecessor.prefixSpan]

theorem link_absence_prefix_spec (through head : Nat) (eligible defined restored : Bool) :
    absence_prefix_spec through head eligible defined restored ↔
      Predecessor.absencePrefix through head eligible defined restored := by
  cases eligible <;> cases defined <;> cases restored <;>
    simp [absence_prefix_spec, Predecessor.absencePrefix]

#print axioms link_prefix_span_spec
#print axioms link_absence_prefix_spec
#print axioms Predecessor.an_absence_cannot_change_the_guard_basis

theorem link_incarnation_admitted_spec (comparison : Option (Bool × Bool)) :
    incarnation_admitted_spec comparison ↔ Predecessor.incarnationAdmitted comparison := by
  cases comparison with
  | none => simp [incarnation_admitted_spec, Predecessor.incarnationAdmitted]
  | some pair =>
    obtain ⟨database, marker⟩ := pair
    cases database <;> cases marker <;> simp [incarnation_admitted_spec, Predecessor.incarnationAdmitted]

#print axioms link_incarnation_admitted_spec
#print axioms Predecessor.only_the_current_incarnation_or_no_premise

theorem link_read_through_spec (validation : Bool) (position : Nat) (rows : Option Nat) (globals : Nat) :
    read_through_spec validation position rows globals ↔ Predecessor.readThrough validation position rows globals := by
  cases position <;> cases validation <;> simp [read_through_spec, Predecessor.readThrough] <;> omega

theorem link_census_time_spec (grant : Option Int) (clock floor : Int) :
    census_time_spec grant clock floor = Predecessor.censusTime grant clock floor := by
  cases grant with
  | some time => simp [census_time_spec, Predecessor.censusTime]
  | none =>
    simp only [census_time_spec, Predecessor.censusTime, Option.getD, Int.max_def]
    split <;> (try split) <;> omega

theorem link_ends_in_spec (expiry basis : Int) (through : Option Int) :
    ends_in_spec expiry basis through ↔ Predecessor.expired expiry basis through := by
  cases through <;> simp [ends_in_spec, Predecessor.expired]

theorem link_selected (admitted : Option Bool) :
    selected admitted ↔ Predecessor.expirySelected admitted := by
  simp [selected, Predecessor.expirySelected]

theorem link_addressable (place id : Nat) :
    addressable place id ↔ Predecessor.expiryAddress place id := by
  simp [addressable, Predecessor.expiryAddress]

def expiryOf : Predecessor.ExpiryEntry → Entry
  | .skip => .Skip
  | .malformed => .Malformed
  | .keep => .Keep

theorem link_decision (admitted : Option Bool) (place id : Nat) :
    decision admitted place id = expiryOf (Predecessor.expiryEntry admitted place id) := by
  cases admitted with
  | none => simp [decision, selected, Predecessor.expiryEntry, expiryOf]
  | some present =>
    by_cases fits : 0 < place ∧ 0 < id <;>
      cases present <;> simp [decision, selected, addressable, Predecessor.expiryEntry, expiryOf, fits]

#print axioms link_selected
#print axioms link_addressable
#print axioms link_decision
#print axioms Predecessor.selected_expiry_never_skips
#print axioms Predecessor.expiry_skips_only_unselected_rows

def editOf : Predecessor.Edit → EditAt
  | .before => .Before
  | .told pos => .Told pos
  | .ahead => .Ahead
  | .untold => .Untold

theorem link_edit_at_spec (atPos : Option Nat) (time : Int) (basis : Nat) (clock : Int) (latest : Nat) :
    edit_at_spec atPos time basis clock latest = editOf (Predecessor.locate atPos time basis clock latest) := by
  cases atPos with
  | none =>
    by_cases earlier : clock ≤ time <;> simp [edit_at_spec, Predecessor.locate, editOf, earlier]
  | some pos =>
    by_cases future : latest < pos <;> by_cases seen : pos ≤ basis <;>
      simp [edit_at_spec, Predecessor.locate, editOf, future, seen]

variable {E : Type} [Nonempty E]

theorem link_is_closed_spec (ledgers : Except E Bool) (marked : Bool) :
    is_closed_spec ledgers marked = Predecessor.withMarker ledgers marked := by
  cases marked <;> simp [is_closed_spec, Predecessor.withMarker]

theorem link_closed_unit_spec (ledgers : Except E Bool) (read : Except E (Option Bool)) :
    closed_unit_spec ledgers read = Predecessor.unitAnswer ledgers read := by
  cases ledgers with
  | ok closed =>
    cases closed <;> cases read with
    | error reason => simp [closed_unit_spec, Predecessor.unitAnswer]
    | ok told =>
      cases told with
      | none => simp [closed_unit_spec, Predecessor.unitAnswer, link_is_closed_spec]
      | some marked => cases marked <;> simp [closed_unit_spec, Predecessor.unitAnswer, link_is_closed_spec]
  | error reason =>
    cases read with
    | error refusal => simp [closed_unit_spec, Predecessor.unitAnswer]
    | ok told =>
      cases told with
      | none => simp [closed_unit_spec, Predecessor.unitAnswer, link_is_closed_spec]
      | some marked => cases marked <;> simp [closed_unit_spec, Predecessor.unitAnswer, link_is_closed_spec]

theorem link_same_round_spec (same_meta catalog mask : Bool) (pinned applied : Nat) (assigned time : Int) :
    same_round_spec same_meta catalog mask pinned applied assigned time ↔
      Predecessor.sameRound same_meta catalog mask pinned applied assigned time := by
  cases same_meta <;> cases catalog <;> cases mask <;> simp [same_round_spec, Predecessor.sameRound]

theorem link_active (current : Option Nat) (epoch : Nat) :
    active current epoch ↔ Predecessor.groupActive current epoch := by
  simp [active, Predecessor.groupActive]

theorem link_counted_spec (unplaced : Bool) (current : Option Nat) (epoch : Nat) :
    counted_spec unplaced current epoch ↔ Predecessor.countedGroup unplaced current epoch := by
  cases unplaced <;> simp [counted_spec, Predecessor.countedGroup, Predecessor.groupActive]

#print axioms link_active
#print axioms link_counted_spec

theorem link_count_declared_spec (count : Nat) (dropped : Bool) :
    count_declared_spec count dropped ↔ Predecessor.rebuildGroups count dropped := by
  cases dropped <;> simp [count_declared_spec, Predecessor.rebuildGroups, Nat.pos_iff_ne_zero]

theorem link_indexes_unchanged_spec (dropped ordered ranked : Bool) :
    indexes_unchanged_spec dropped ordered ranked ↔ Predecessor.reuseIndexes dropped ordered ranked := by
  cases dropped <;> cases ordered <;> cases ranked <;>
    simp [indexes_unchanged_spec, Predecessor.reuseIndexes]

#print axioms link_count_declared_spec
#print axioms link_indexes_unchanged_spec
#print axioms Predecessor.a_drop_invalidates_both_kinds_of_reuse
#print axioms Predecessor.any_index_change_invalidates_reuse
#print axioms link_same_round_spec
#print axioms link_read_through_spec
#print axioms Predecessor.a_write_reads_rows_and_globals_at_the_same_cut
#print axioms link_census_time_spec
#print axioms link_is_closed_spec
#print axioms link_closed_unit_spec
#print axioms link_edit_at_spec
#print axioms link_ends_in_spec

end RTDB.Link.predecessor_step
