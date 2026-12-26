import Std

set_option autoImplicit false

/-! A keyed reaction observes signed rows at their coordinates.
An erase with no single coordinate ends each lane's feed (transaction.allium).
The writer combines all observations of a place before asking for its lane layout. -/

namespace RTDB.Writer.KeyedWake

inductive Wake where
  | one (coordinate : Nat)
  | every
  deriving DecidableEq

def enrolled (start frame : Nat) : Bool := decide (start ≤ frame)

theorem enrollment_reaches_later_frames {start frame later : Nat}
    (observes : enrolled start frame = true) (order : frame ≤ later) :
    enrolled start later = true := by
  simp [enrolled] at observes ⊢
  exact Nat.le_trans observes order

def visibleLayout (id generation observed : Nat) : Prop :=
  id ≠ 0 ∧ 0 < generation ∧ generation ≤ observed

theorem witnessed_generation_is_enrolled {id generation observed frame : Nat}
    (seen : visibleLayout id generation observed) (later : observed ≤ frame) :
    enrolled generation frame = true := by
  simp [enrolled]
  exact Nat.le_trans seen.2.2 later

/-- An occupied slot could have been armed by an earlier commit.
Only the exact root with a confirmed empty slot can supply progress. -/
def quietCheckpoint {R E : Type} (root : R) : Except E Bool → Except E (Option R)
  | .error reason => .error reason
  | .ok true => .ok none
  | .ok false => .ok (some root)

theorem quiet_iff {R E : Type} (root chosen : R) (occupied : Except E Bool) :
    quietCheckpoint root occupied = .ok (some chosen) ↔ occupied = .ok false ∧ root = chosen := by
  cases occupied with
  | error reason => simp [quietCheckpoint]
  | ok pending => cases pending <;> simp [quietCheckpoint]

def priorProgress {T E : Type} (progress : Except E (Option T)) (initial : T) : Except E T :=
  match progress with
  | .error reason => .error reason
  | .ok none => .ok initial
  | .ok (some consumed) => .ok consumed

/-- An unkeyed member keeps its own cursor.
Only a wake still in history lets the writer check continuity on its behalf. -/
inductive Start where
  | ownCursor
  | owesEarlier (through : Nat)
  | checkAfter (after : Nat)
  deriving DecidableEq

def memberStart (retained : Bool) (consumed complete enrolledAt : Nat) : Start :=
  if retained then
    if complete < consumed then .owesEarlier consumed
    else .checkAfter (max complete enrolledAt)
  else .ownCursor

theorem check_after_iff (retained : Bool) (consumed complete enrolledAt after : Nat) :
    memberStart retained consumed complete enrolledAt = .checkAfter after ↔
      retained = true ∧ consumed ≤ complete ∧ after = max complete enrolledAt := by
  cases retained with
  | false => simp [memberStart]
  | true =>
    by_cases earlier : complete < consumed
    · simp [memberStart, earlier, Nat.not_le.mpr earlier]
    · simp [memberStart, earlier, Nat.le_of_not_lt earlier, eq_comm]

/-- Every interval checked for continuity starts in the enrolled history.
The host already covers each earlier consumption. -/
theorem checked_history_is_enrolled {retained : Bool} {consumed complete enrolledAt after : Nat}
    (checked : memberStart retained consumed complete enrolledAt = .checkAfter after) :
    retained = true ∧ consumed ≤ complete ∧ complete ≤ after ∧ enrolled enrolledAt after = true := by
  obtain ⟨kept, caught, rfl⟩ := (check_after_iff _ _ _ _ _).mp checked
  exact ⟨kept, caught, Nat.le_max_left _ _, decide_eq_true (Nat.le_max_right _ _)⟩

theorem checked_history_covers_recorded_progress {E : Type} {retained : Bool}
    {progress : Except E (Option Nat)} {recorded consumed initial complete enrolledAt after : Nat}
    (known : progress = .ok (some recorded))
    (found : priorProgress progress initial = .ok consumed)
    (checked : memberStart retained consumed complete enrolledAt = .checkAfter after) :
    recorded ≤ complete ∧ recorded ≤ after := by
  subst progress
  have same : recorded = consumed := by simpa [priorProgress] using found
  rw [same]
  obtain ⟨_, caught, covered, _⟩ := checked_history_is_enrolled checked
  exact ⟨caught, Nat.le_trans caught covered⟩

inductive SourceFact where
  | maskedOrAbsent
  | owner
  | recorded
  | busy

inductive SourceClass where
  | live
  | retire
  | withhold

def assignedClass (fact : SourceFact) (next : Option SourceClass) : Option SourceClass :=
  match fact with
  | .maskedOrAbsent => some .retire
  | .owner => some .live
  | .recorded => next
  | .busy => some .withhold

def retiredSource {T : Type} (source : T) : SourceClass → Option T
  | .retire => some source
  | .live | .withhold => none

theorem selected_for_retirement_iff {T : Type} (source kept : T)
    (fact : SourceFact) (next : Option SourceClass) :
    (assignedClass fact next).bind (retiredSource source) = some kept ↔
      source = kept ∧ (fact = .maskedOrAbsent ∨ (fact = .recorded ∧ next = some .retire)) := by
  cases next with
  | none => cases fact <;> simp [assignedClass, retiredSource]
  | some decision => cases fact <;> cases decision <;> simp [assignedClass, retiredSource]

inductive Names where
  | place
  | table
  deriving DecidableEq

/-- The strongest address still present among the edits of a retained series commit. -/
def seriesEdit (prior : Option Names) (selected erased : Bool) : Option Names :=
  if selected then some .place
  else if erased && prior.isNone then some .table
  else prior

def mayCountAsErased : Names → Bool
  | .place => false
  | .table => true

def observeEdit (prior : Option Names) (edit : Bool × Bool) : Option Names :=
  seriesEdit prior edit.1 edit.2

theorem selected_place_stays_named (later : List (Bool × Bool)) :
    later.foldl observeEdit (some .place) = some .place := by
  induction later with
  | nil => rfl
  | cons edit rest ih =>
    have kept : observeEdit (some .place) edit = some .place := by
      simp [observeEdit, seriesEdit]
    rw [List.foldl_cons, kept, ih]

theorem selected_commit_requires_its_entry (earlier later : List (Bool × Bool)) (erased : Bool) :
    ((earlier ++ ((true, erased) :: later)).foldl observeEdit none).map mayCountAsErased = some false := by
  rw [List.foldl_append, List.foldl_cons]
  change (later.foldl observeEdit (some .place)).map mayCountAsErased = some false
  simp [selected_place_stays_named, mayCountAsErased]

def addressed (coordinate : Option Nat) (erase : Bool) : Option Wake :=
  match coordinate with
  | some h => some (.one h)
  | none => if erase then some .every else none

/-- A set of signed coordinates can be extended only while every observation names one.
An absent set means that every lane must wake. -/
def combined {H : Type} (held : Option H) (wake : Wake) : Option (H × Nat) :=
  match held, wake with
  | some seen, .one h => some (seen, h)
  | _, _ => none

def observe (held : Option (List Nat)) (wake : Wake) : Option (List Nat) :=
  (combined held wake).map fun (seen, h) => h :: seen

theorem all_lanes_stay_awake (later : List Wake) :
    later.foldl observe none = none := by
  induction later with
  | nil => rfl
  | cons wake rest ih => cases wake <;> exact ih

theorem an_erase_reaches_every_lane (earlier later : List Wake) (held : Option (List Nat)) :
    addressed none true = some .every ∧
      (earlier ++ (.every :: later)).foldl observe held = none := by
  constructor
  · rfl
  · rw [List.foldl_append, List.foldl_cons]
    cases earlier.foldl observe held <;> exact all_lanes_stay_awake later

end RTDB.Writer.KeyedWake
