import RTDB.Link.Generated
import RTDB.Writer.KeyedWake

namespace RTDB.Link.keyed_wake

open RTDB.Writer

def wakeOf : Wake → KeyedWake.Wake
  | .One h => .one h
  | .Every => .every

def startOf : Start → KeyedWake.Start
  | .OwnCursor => .ownCursor
  | .OwesEarlier through => .owesEarlier through
  | .CheckAfter after => .checkAfter after

theorem link_quiet_checkpoint_spec {R E : Type} [Nonempty R] [Nonempty E]
    (root : R) (occupied : Except E Bool) :
    quiet_checkpoint_spec root occupied = KeyedWake.quietCheckpoint root occupied := by
  cases occupied with
  | error reason => rfl
  | ok pending => cases pending <;> rfl

theorem link_prior_progress_spec {T E : Type} [Nonempty T] [Nonempty E]
    (progress : Except E (Option T)) (initial : T) :
    prior_progress_spec progress initial = KeyedWake.priorProgress progress initial := by
  cases progress with
  | error reason => rfl
  | ok prior => cases prior <;> rfl

theorem link_member_start_spec (retained : Bool) (consumed complete enrolledAt : Nat) :
    startOf (member_start_spec retained consumed complete enrolledAt) =
      KeyedWake.memberStart retained consumed complete enrolledAt := by
  cases retained with
  | false => simp [startOf, member_start_spec, KeyedWake.memberStart]
  | true =>
    by_cases earlier : complete < consumed
    · simp [startOf, member_start_spec, KeyedWake.memberStart, earlier]
    · by_cases before : complete < enrolledAt
      · simp [startOf, member_start_spec, KeyedWake.memberStart, earlier, before,
          Nat.max_eq_right (Nat.le_of_lt before)]
      · simp [startOf, member_start_spec, KeyedWake.memberStart, earlier, before,
          Nat.max_eq_left (Nat.le_of_not_lt before)]

def factOf : SourceFact → KeyedWake.SourceFact
  | .MaskedOrAbsent => .maskedOrAbsent
  | .Owner => .owner
  | .Recorded => .recorded
  | .Busy => .busy

def classOf : SourceClass → KeyedWake.SourceClass
  | .Live => .live
  | .Retire => .retire
  | .Withhold => .withhold

theorem link_assigned_class_spec (fact : SourceFact) (next : Option SourceClass) :
    (assigned_class_spec fact next).map classOf = KeyedWake.assignedClass (factOf fact) (next.map classOf) := by
  cases fact <;> rfl

theorem link_retired_source_spec {T : Type} [Nonempty T] (source : T) (decision : SourceClass) :
    retired_source_spec source decision = KeyedWake.retiredSource source (classOf decision) := by
  cases decision <;> rfl

def namesOf : Names → KeyedWake.Names
  | .Place => .place
  | .Table => .table

theorem link_series_edit_spec (prior : Option Names) (selected erased : Bool) :
    (series_edit_spec prior selected erased).map namesOf =
      KeyedWake.seriesEdit (prior.map namesOf) selected erased := by
  cases prior <;> cases selected <;> cases erased <;> rfl

theorem link_may_count_as_erased_spec (names : Names) :
    may_count_as_erased_spec names ↔ KeyedWake.mayCountAsErased (namesOf names) = true := by
  cases names <;> simp [may_count_as_erased_spec, KeyedWake.mayCountAsErased, namesOf]

theorem link_enrolled (start frame : Nat) :
    enrolled start frame ↔ KeyedWake.enrolled start frame = true := by
  simp [enrolled, KeyedWake.enrolled]

theorem link_visible_layout (id generation observed : Nat) :
    visible_layout id generation observed ↔ KeyedWake.visibleLayout id generation observed := by
  simp [visible_layout, KeyedWake.visibleLayout, and_assoc]

theorem link_addressed (coordinate : Option Nat) (erase : Bool) :
    (addressed coordinate erase).map wakeOf = KeyedWake.addressed coordinate erase := by
  cases coordinate <;> cases erase <;> simp [addressed, KeyedWake.addressed, wakeOf]

theorem link_combined {H : Type} [Nonempty H] (held : Option H) (wake : Wake) :
    combined held wake = KeyedWake.combined held (wakeOf wake) := by
  cases held <;> cases wake <;> rfl

#print axioms link_enrolled
#print axioms link_assigned_class_spec
#print axioms link_retired_source_spec
#print axioms KeyedWake.selected_for_retirement_iff
#print axioms link_series_edit_spec
#print axioms link_may_count_as_erased_spec
#print axioms KeyedWake.selected_commit_requires_its_entry
#print axioms link_quiet_checkpoint_spec
#print axioms link_prior_progress_spec
#print axioms KeyedWake.quiet_iff
#print axioms KeyedWake.checked_history_covers_recorded_progress
#print axioms link_member_start_spec
#print axioms KeyedWake.checked_history_is_enrolled
#print axioms link_visible_layout
#print axioms link_addressed
#print axioms link_combined

end RTDB.Link.keyed_wake
