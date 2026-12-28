import Std

namespace RTDB.Transaction.Predecessor

def readThrough (validation : Bool) (position : Nat) (rows : Option Nat) (globals : Nat) : Prop :=
  rows = (if validation then none else some globals) ∧ globals = position - 1

theorem a_write_reads_rows_and_globals_at_the_same_cut {position globals : Nat} {rows : Option Nat}
    (cut : readThrough false position rows globals) :
    rows = some (position - 1) ∧ globals = position - 1 := by
  obtain ⟨r, g⟩ := cut
  exact ⟨by simpa [g] using r, g⟩

inductive StageRead (T : Type) where
  | refused
  | publicRow
  | check (pair : T)

def stageAccess {D L : Type} : Option (D × Bool) → Option L → StageRead (D × L)
  | some (d, false), some l => .check (d, l)
  | some (_, false), none => .publicRow
  | _, _ => .refused

def closedReference {T E : Type} (ref : T) : Except E Bool → Except E (Option T)
  | .error e => .error e
  | .ok true => .ok (some ref)
  | .ok false => .ok none

theorem a_missing_definition_refuses_even_an_unlabelled_row {D L : Type} :
    stageAccess (D := D) (L := L) none none = .refused := rfl

theorem only_an_open_answer_discharges_the_reference {T E : Type} (ref : T) (read : Except E Bool) :
    closedReference ref read = .ok none ↔ read = .ok false := by
  cases read with
  | error reason => simp [closedReference]
  | ok closed => cases closed <;> simp [closedReference]

#print axioms a_missing_definition_refuses_even_an_unlabelled_row
#print axioms only_an_open_answer_discharges_the_reference

def boundedExpiry : Option (Option Int × Option Int) → Option (Option Int × Int)
  | some (lower, some upper) => some (lower, upper)
  | _ => none

theorem an_expiry_seek_keeps_exactly_the_bounded_range
    (ends : Option (Option Int × Option Int)) (lower : Option Int) (upper : Int) :
    boundedExpiry ends = some (lower, upper) ↔ ends = some (lower, some upper) := by
  rcases ends with _ | ⟨lo, _ | hi⟩ <;> simp [boundedExpiry]

#print axioms an_expiry_seek_keeps_exactly_the_bounded_range

def absenceRange (membership pinned : Bool) : Prop :=
  membership = false ∧ pinned = false

theorem a_point_or_membership_cannot_certify_a_range (membership pinned : Bool)
    (excluded : membership = true ∨ pinned = true) : ¬ absenceRange membership pinned := by
  cases membership <;> cases pinned <;> simp [absenceRange] at *

#print axioms a_point_or_membership_cannot_certify_a_range

def reviewChanges (wholesale : Bool) (expiring : Nat) (redacted : Bool) : Prop :=
  wholesale = false ∧ expiring = 0 ∧ redacted = false

def hasCertificate (unchanged absent : Nat) : Prop := 0 < unchanged ∨ 0 < absent

theorem a_redaction_blocks_review (wholesale : Bool) (expiring : Nat) :
    ¬ reviewChanges wholesale expiring true := by
  simp [reviewChanges]

theorem an_absence_alone_can_supply_the_certificate (absent : Nat) :
    hasCertificate 0 absent ↔ 0 < absent := by
  simp [hasCertificate]

#print axioms a_redaction_blocks_review
#print axioms an_absence_alone_can_supply_the_certificate

def prefixSpan (since through head : Nat) (eligible : Bool) : Option (Nat × Nat) :=
  if eligible = true ∧ since ≤ through ∧ through ≤ head then some (since, through) else none

def absencePrefix (through head : Nat) (eligible defined restored : Bool) : Prop :=
  through ≤ head ∧ eligible = true ∧ defined = true ∧ restored = false

theorem an_absence_cannot_change_the_guard_basis {since through head : Nat} {eligible defined restored : Bool}
    (accepted : absencePrefix through head eligible defined restored) (ordered : since ≤ through) :
    prefixSpan since through head eligible = some (since, through) ∧ restored = false := by
  unfold prefixSpan
  exact ⟨ite_eq_left ⟨accepted.2.1, ordered, accepted.1⟩, accepted.2.2.2⟩

#print axioms an_absence_cannot_change_the_guard_basis

/-- The mask and catalog can change independently of the applied position. -/
def sameRound (same_meta catalog mask : Bool) (pinned applied : Nat) (assigned time : Int) : Prop :=
  same_meta = true ∧ catalog = true ∧ mask = true ∧ pinned = applied ∧ assigned = time

theorem a_replay_has_one_position_and_clock {same_meta catalog mask : Bool} {pinned a b : Nat} {assigned x y : Int}
    (first : sameRound same_meta catalog mask pinned a assigned x)
    (second : sameRound same_meta catalog mask pinned b assigned y) : a = b ∧ x = y := by
  exact ⟨first.2.2.2.1.symm.trans second.2.2.2.1, first.2.2.2.2.symm.trans second.2.2.2.2⟩

theorem mask_changes_invalidate_even_at_the_same_position (pos : Nat) (clock : Int) :
    ¬ sameRound true true false pos pos clock clock := by
  simp [sameRound]

def groupActive (current : Option Nat) (epoch : Nat) : Prop :=
  current = some epoch

def countedGroup (unplaced : Bool) (current : Option Nat) (epoch : Nat) : Prop :=
  unplaced = false ∧ groupActive current epoch

/-- An unplaced tally can veto a raise but is never itself checked against a group limit. -/
theorem an_unplaced_tally_is_never_an_ordinary_group (current : Option Nat) (epoch : Nat) :
    ¬ countedGroup true current epoch := by
  simp [countedGroup]

theorem two_counted_rows_share_the_epoch {current : Option Nat} {a b : Nat} {left right : Bool}
    (first : countedGroup left current a) (second : countedGroup right current b) : a = b := by
  have ha : current = some a := first.2
  have hb : current = some b := second.2
  exact Option.some.inj (ha.symm.trans hb)

def bindingClock (assignment : Option Int) (head : Int) : Int :=
  assignment.getD head

/-- The expected database and its restore marker are either absent together or checked together. -/
def incarnationAdmitted : Option (Bool × Bool) → Prop
  | none => True
  | some (database, marker) => database = true ∧ marker = true

theorem only_the_current_incarnation_or_no_premise (comparison : Option (Bool × Bool)) :
    incarnationAdmitted comparison ↔ comparison = none ∨ comparison = some (true, true) := by
  cases comparison with
  | none => simp [incarnationAdmitted]
  | some pair =>
    obtain ⟨database, marker⟩ := pair
    simp [incarnationAdmitted]

#print axioms only_the_current_incarnation_or_no_premise

def censusTime (grant : Option Int) (clock floor : Int) : Int :=
  grant.getD (max clock floor)

def mintClock (census : Int) (retired : Option Int) : Int :=
  max census (retired.getD census)

/-- Once a grant exists, retirement alone can raise the mint time. -/
theorem mint_from_grant (assignment : Option Int) (head grant floor bound : Int) :
    mintClock (censusTime (some grant) (bindingClock assignment head) floor) (some bound) =
      max grant bound := by
  simp [mintClock, censusTime]

/-- Without a grant the least permissible clock covers all three observations. -/
theorem mint_without_grant (assignment : Option Int) (head floor bound limit : Int) :
    mintClock (censusTime none (bindingClock assignment head) floor) (some bound) ≤ limit ↔
      assignment.getD head ≤ limit ∧ floor ≤ limit ∧ bound ≤ limit := by
  simp [mintClock, censusTime, bindingClock, Int.max_def] <;> grind

/-- A row that was live at the basis and has expired by the decision. -/
def expired (expiry basis : Int) (through : Option Int) : Prop :=
  basis < expiry ∧ ∀ last, through = some last → expiry ≤ last

def expirySelected (admitted : Option Bool) : Prop := admitted = some true

def expiryAddress (place id : Nat) : Prop := 0 < place ∧ 0 < id

inductive ExpiryEntry where
  | skip
  | malformed
  | keep

def expiryEntry (admitted : Option Bool) (place id : Nat) : ExpiryEntry :=
  match admitted with
  | some true => if 0 < place ∧ 0 < id then .keep else .malformed
  | _ => .skip

theorem selected_expiry_never_skips (place id : Nat) :
    expiryEntry (some true) place id ≠ .skip ∧
    (expiryEntry (some true) place id = .malformed ↔ ¬ expiryAddress place id) := by
  by_cases fits : 0 < place ∧ 0 < id <;> simp [expiryEntry, expiryAddress, fits]

theorem expiry_skips_only_unselected_rows (admitted : Option Bool) (place id : Nat) :
    expiryEntry admitted place id = .skip ↔ ¬ expirySelected admitted := by
  cases admitted with
  | none => simp [expiryEntry, expirySelected]
  | some present =>
    cases present with
    | false => simp [expiryEntry, expirySelected]
    | true => simp [expirySelected, (selected_expiry_never_skips place id).1]

theorem splitting_a_window_keeps_every_expiry {basis middle last expiry : Int}
    (ordered : basis ≤ middle) (bounded : middle ≤ last) :
    expired expiry basis (some last) ↔
      expired expiry basis (some middle) ∨ expired expiry middle (some last) := by
  simp [expired]
  omega

theorem adjacent_windows_never_count_twice {basis middle expiry : Int} {last : Option Int}
    (seen : expired expiry basis (some middle)) :
    ¬ expired expiry middle last := by
  intro later
  exact (Int.not_lt_of_ge (seen.2 middle rfl)) later.1

inductive Edit where
  | before
  | told (position : Nat)
  | ahead
  | untold

def locate (atPos : Option Nat) (time : Int) (basis : Nat) (clock : Int) (latest : Nat) : Edit :=
  match atPos with
  | none => if clock ≤ time then .untold else .before
  | some pos => if latest < pos then .ahead else if pos ≤ basis then .before else .told pos

theorem a_later_edit_is_reported_or_refused {pos basis latest : Nat} (time clock : Int)
    (later : basis < pos) :
    locate (some pos) time basis clock latest = .told pos ∨
    locate (some pos) time basis clock latest = .ahead := by
  by_cases future : latest < pos <;> simp [locate, future, Nat.not_le_of_lt later]

theorem an_unplaced_later_edit_cannot_pass {pos basis latest : Nat} {time clock : Int}
    (ordered : basis < pos → clock ≤ time) (later : basis < pos) :
    locate none time basis clock latest = .untold := by
  simp [locate, ordered later]

variable {E : Type}

def withMarker (ledgers : Except E Bool) (marked : Bool) : Except E Bool :=
  if marked then .ok true else ledgers

def unitAnswer (ledgers : Except E Bool) (read : Except E (Option Bool)) : Except E Bool :=
  match ledgers with
  | .ok true => .ok true
  | _ => match read with
    | .error refusal => .error refusal
    | .ok told => withMarker ledgers (told == some true)

theorem a_missing_marker_preserves_refusal (reason : E) :
    withMarker (.error reason) false = .error reason := rfl

theorem a_positive_ledger_needs_no_marker (read : Except E (Option Bool)) :
    unitAnswer (.ok true) read = .ok true := rfl

theorem only_two_negative_answers_open_a_unit (ledgers : Except E Bool) (read : Except E (Option Bool)) :
    unitAnswer ledgers read = .ok false ↔
      ledgers = .ok false ∧ (read = .ok none ∨ read = .ok (some false)) := by
  cases ledgers with
  | ok closed =>
    cases closed <;> cases read with
    | error reason => simp [unitAnswer]
    | ok told =>
      cases told with
      | none => simp [unitAnswer, withMarker]
      | some marked => cases marked <;> simp [unitAnswer, withMarker]
  | error reason =>
    cases read with
    | error refusal => simp [unitAnswer]
    | ok told =>
      cases told with
      | none => simp [unitAnswer, withMarker]
      | some marked => cases marked <;> simp [unitAnswer, withMarker]

def probeAllowed (descendant : Option Nat) (member : Nat) (writable : Bool) : Prop :=
  writable = true ∧ descendant = some member

theorem a_probe_is_scoped_to_one_member {descendant : Option Nat} {first second : Nat} {writable : Bool}
    (left : probeAllowed descendant first writable) (right : probeAllowed descendant second writable) :
    writable = true ∧ first = second := by
  exact ⟨left.1, Option.some.inj (left.2.symm.trans right.2)⟩

inductive BindingStatus where
  | available
  | closed

def bindingStatus (erased : Except E Bool) : Except E BindingStatus :=
  match erased with
  | .error reason => .error reason
  | .ok true => .ok .closed
  | .ok false => .ok .available

theorem only_a_negative_closure_opens_a_binding (answer : Except E Bool) :
    bindingStatus answer = .ok .available ↔ answer = .ok false := by
  cases answer with
  | error reason => simp [bindingStatus]
  | ok closed => cases closed <;> simp [bindingStatus]

theorem a_binding_needs_two_negative_readings (ledgers : Except E Bool) (read : Except E (Option Bool)) :
    bindingStatus (unitAnswer ledgers read) = .ok .available ↔
      ledgers = .ok false ∧ (read = .ok none ∨ read = .ok (some false)) := by
  rw [only_a_negative_closure_opens_a_binding, only_two_negative_answers_open_a_unit]

def missingProbes (defined : Bool) (asked : Nat) : Option Nat :=
  if defined then none else some asked

/-- Only the member's own mark shares the issuance ceiling. -/
def liveProbe (birth issued ceiling : Nat) (ownMark : Option Nat) : Prop :=
  birth < issued ∧ issued ≤ ceiling ∧ ∀ mark, ownMark = some mark → mark ≤ ceiling

theorem a_live_probe_requires_a_cut_after_birth {birth issued ceiling : Nat} {ownMark : Option Nat}
    (live : liveProbe birth issued ceiling ownMark) : birth < ceiling :=
  Nat.lt_of_lt_of_le live.1 live.2.1

theorem a_live_probe_covers_both_issuance_and_its_own_mark {birth issued ceiling mark : Nat} :
    liveProbe birth issued ceiling (some mark) ↔ birth < issued ∧ max issued mark ≤ ceiling := by
  simp [liveProbe, Nat.max_le]

theorem a_missing_table_answers_each_probe {defined : Bool} {asked count : Nat} :
    missingProbes defined asked = some count ↔ defined = false ∧ asked = count := by
  cases defined <;> simp [missingProbes]

def bindingEvidence {T : Type} (status : Except E BindingStatus) (available closed : T) : Except E T :=
  match status with
  | .error reason => .error reason
  | .ok .available => .ok available
  | .ok .closed => .ok closed

theorem inconclusive_closure_preserves_the_failure {T : Type} (reason : E) (available closed : T) :
    bindingEvidence (bindingStatus (.error reason)) available closed = .error reason := rfl

theorem a_live_incumbent_needs_both_negative_readings (ledgers : Except E Bool)
    (read : Except E (Option Bool)) (unit : Nat) :
    bindingEvidence (bindingStatus (unitAnswer ledgers read)) (some unit) none = .ok (some unit) ↔
      ledgers = .ok false ∧ (read = .ok none ∨ read = .ok (some false)) := by
  rw [← a_binding_needs_two_negative_readings]
  cases bindingStatus (unitAnswer ledgers read) with
  | error reason => simp [bindingEvidence]
  | ok status => cases status <;> simp [bindingEvidence]

def rebuildGroups (count : Nat) (dropped : Bool) : Prop :=
  dropped = false ∧ count ≠ 0

def reuseIndexes (dropped ordered ranked : Bool) : Prop :=
  dropped = false ∧ ordered = true ∧ ranked = true

theorem a_drop_invalidates_both_kinds_of_reuse (count : Nat) (ordered ranked : Bool) :
    ¬ rebuildGroups count true ∧ ¬ reuseIndexes true ordered ranked := by
  simp [rebuildGroups, reuseIndexes]

theorem any_index_change_invalidates_reuse (dropped ordered ranked : Bool)
    (changed : ordered = false ∨ ranked = false) : ¬ reuseIndexes dropped ordered ranked := by
  rcases changed with h | h <;> simp [reuseIndexes, h]

end RTDB.Transaction.Predecessor
