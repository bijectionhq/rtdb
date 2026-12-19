import Std

namespace RTDB.Erase.Inflight

abbrev Time := Int

def withinBounds (bound rewrite : Nat) : Prop :=
  60000000 ≤ bound ∧ bound ≤ 86400000000 ∧ bound + rewrite ≤ 2592000000000

def deadline (time : Time) (micros : Nat) : Time :=
  min 9223372036854775807 (time + (micros : Int))

structure Entry where
  time : Time
  recordedMicros : Nat

def Entry.cutoff (entry : Entry) : Time := deadline entry.time entry.recordedMicros

def recordEarlier (prior : Option Time) (cutoff : Time) : Time :=
  prior.elim cutoff (min cutoff)

theorem record_earlier_keeps_each_bound (prior cutoff : Time) :
    recordEarlier (some prior) cutoff ≤ prior ∧ recordEarlier (some prior) cutoff ≤ cutoff := by
  exact ⟨Int.min_le_right _ _, Int.min_le_left _ _⟩

def inRange (through : Option Time) (latest time : Time) : Prop :=
  (∀ held, through = some held → held < time) ∧ time ≤ latest

private def above (through : Option Time) (time : Time) : Bool :=
  match through with
  | none => true
  | some held => decide (held < time)

def candidates (through : Option Time) (latest fallback : Time) (entries : List (Time × Time)) : List Time :=
  fallback :: ((entries.filter fun entry => above through entry.1 && decide (entry.1 ≤ latest)).map Prod.snd)

private theorem recorded_in_range {through : Option Time} {latest fallback time cutoff : Time}
    {entries : List (Time × Time)} (present : (time, cutoff) ∈ entries)
    (interval : inRange through latest time) : cutoff ∈ candidates through latest fallback entries := by
  have after : above through time = true := by
    cases through with
    | none => rfl
    | some held => exact decide_eq_true (interval.1 held rfl)
  apply List.mem_cons_of_mem
  exact List.mem_map.mpr ⟨(time, cutoff), List.mem_filter.mpr ⟨present, by simp [after, interval.2]⟩, rfl⟩

def aggregate (first : Time) (rest : List Time) : Time := rest.foldl min first

private theorem aggregate_le_first (first : Time) (rest : List Time) : aggregate first rest ≤ first := by
  induction rest generalizing first with
  | nil => exact Int.le_refl _
  | cons next rest ih => exact Int.le_trans (ih (min first next)) (Int.min_le_left _ _)

private theorem aggregate_le_members (first : Time) (rest : List Time) {candidate : Time}
    (member : candidate ∈ first :: rest) : aggregate first rest ≤ candidate := by
  induction rest generalizing first with
  | nil =>
    have equal : candidate = first := List.mem_singleton.mp member
    subst candidate
    exact Int.le_refl _
  | cons next rest ih =>
    change aggregate (min first next) rest ≤ candidate
    simp only [List.mem_cons] at member
    rcases member with rfl | rfl | deeper
    · exact Int.le_trans (aggregate_le_first _ _) (Int.min_le_left _ _)
    · exact Int.le_trans (aggregate_le_first _ _) (Int.min_le_right _ _)
    · exact ih _ (List.mem_cons_of_mem _ deeper)

theorem ledger_deadline_bounds_every_record_in_a_missed_range
    {through : Option Time} {latest fallback time cutoff : Time} {entries : List (Time × Time)}
    (recorded : (time, cutoff) ∈ entries) (interval : inRange through latest time) :
    aggregate fallback (candidates through latest fallback entries).tail ≤ cutoff := by
  apply aggregate_le_members
  exact recorded_in_range recorded interval

theorem combined_cutoff_bounds_each_missed_own_erase
    (ledgerOrFirst : Time) (own : List Entry) {entry : Entry} (missed : entry ∈ own) :
    aggregate ledgerOrFirst (own.map Entry.cutoff) ≤ entry.cutoff :=
  aggregate_le_members _ _ (List.mem_cons_of_mem _ (List.mem_map.mpr ⟨entry, missed, rfl⟩))

theorem combined_cutoff_bounds_the_ledger (ledger : Time) (own : List Entry) :
    aggregate ledger (own.map Entry.cutoff) ≤ ledger := aggregate_le_first _ _

def accepted (cutoff : Time) (witnessLower : Option Time) : Prop :=
  ∃ lower, witnessLower = some lower ∧ lower ≤ cutoff

theorem fresh_witness_uses_inclusive_aggregate_bound (cutoff lower : Time) :
    accepted cutoff (some lower) ↔ lower ≤ cutoff := by simp [accepted]

theorem unavailable_witness_refuses (cutoff : Time) : ¬ accepted cutoff none := by simp [accepted]

theorem passing_any_missed_deadline_refuses {cutoff recorded lower : Time}
    (bounded : cutoff ≤ recorded) (late : recorded < lower) : ¬ accepted cutoff (some lower) := by
  rw [fresh_witness_uses_inclusive_aggregate_bound]
  exact Int.not_le.mpr (Int.lt_of_le_of_lt bounded late)

theorem recorded_bound_matches_receipt (entry : Entry) (receiptMicros : Nat)
    (receipt : receiptMicros = entry.recordedMicros) :
    entry.cutoff = deadline entry.time receiptMicros := by simp [Entry.cutoff, receipt]

theorem a_closed_miss_forces_refusal {lower : Time} {bound : Nat}
    (legal : bound ≤ 86400000000) (keeper : -9223372036854775808 + 86400000000 < lower) :
    ¬ accepted (deadline (-9223372036854775808) bound) (some lower) := by
  apply passing_any_missed_deadline_refuses (recorded := -9223372036854775808 + 86400000000)
  · exact Int.le_trans (Int.min_le_right _ _) (by omega)
  · exact keeper

theorem accepted_config_is_within_legal_bound {bound rewrite : Nat} (valid : withinBounds bound rewrite) :
    60000000 ≤ bound ∧ bound ≤ 86400000000 ∧ bound + rewrite ≤ 2592000000000 := valid

/-- `EraseInflight::DELIVERY_MARGIN` (fold-core `erasure/policy.rs`), in microseconds. -/
def deliveryMargin : Nat := 45000000

/-- `PLAINTEXT_DELIVERY_WINDOW` (delivery `delivery.rs`), in microseconds. -/
def deliveryWindow : Nat := 30000000

/-- `EraseInflight::acknowledge_by`: the recorded in-flight cutoff less the delivery margin. -/
def acknowledgeBy (entry : Entry) (margin : Nat) : Time := entry.cutoff - (margin : Int)

/-- `EraseInflight::require_acknowledged` on a fresh keeper witness: refused when no witness is
available, and passed only when its upper bound lies strictly before `acknowledgeBy`. -/
def acknowledgeable (entry : Entry) (margin : Nat) (witnessUpper : Option Time) : Prop :=
  ∃ upper, witnessUpper = some upper ∧ upper < acknowledgeBy entry margin

/-- The erase acknowledgement bound (formerly Premise ledger X-16), discharged by the check. The
writer takes the witness round after the erase's entry, mark and ledger refresh made it visible,
so visibility precedes the round's start, which the round's upper bound bounds (X-7). An answer
captured before visibility is released within the delivery window, at most the margin in true time
(X-5, asserted in `rtdb-database` `delivery.rs`). Every such answer is then released strictly before
the erase's recorded in-flight cutoff. -/
theorem acknowledged_erase_releases_every_missed_answer_before_its_cutoff
    {entry : Entry} {margin window : Nat} {upper roundStart visibleAt capturedAt releasedAt : Time}
    (checked : acknowledgeable entry margin (some upper))
    (sequenced : visibleAt ≤ roundStart) (witnessed : roundStart ≤ upper)
    (missed : capturedAt < visibleAt) (delivered : releasedAt ≤ capturedAt + (window : Int))
    (fits : window ≤ margin) :
    releasedAt < entry.cutoff := by
  obtain ⟨bound, same, early⟩ := checked
  have equal := Option.some.inj same
  simp only [acknowledgeBy, Time] at *
  omega

theorem unavailable_witness_refuses_acknowledgement (entry : Entry) (margin : Nat) :
    ¬ acknowledgeable entry margin none := by
  rintro ⟨_, never, _⟩
  cases never

theorem a_witness_at_or_past_the_bound_refuses_acknowledgement {entry : Entry} {margin : Nat} {upper : Time}
    (late : acknowledgeBy entry margin ≤ upper) : ¬ acknowledgeable entry margin (some upper) := by
  rintro ⟨bound, same, early⟩
  have equal := Option.some.inj same
  exact Int.lt_irrefl _ (Int.lt_of_le_of_lt late (equal ▸ early))

/-- Negative control: an erase with `T_INFLIGHT = MIN` that becomes visible at 35 s, after its
15 s acknowledgement bound, lets an answer captured just before visibility be released past the
cutoff, and the check refuses its acknowledgement. -/
theorem a_late_visibility_releases_past_the_cutoff_and_is_refused :
    (34999999 : Time) < 35000000 ∧
      (⟨0, 60000000⟩ : Entry).cutoff < 34999999 + (deliveryWindow : Int) ∧
      ¬ acknowledgeable ⟨0, 60000000⟩ deliveryMargin (some 35000000) :=
  ⟨by decide, by decide, a_witness_at_or_past_the_bound_refuses_acknowledgement (by decide)⟩

/-- Negative control: with a margin shorter than the delivery window, a passing check still admits a
release past the cutoff, which is why `rtdb-database` asserts that the window fits inside the margin. -/
theorem a_margin_below_the_window_admits_a_late_release :
    acknowledgeable ⟨0, 60000000⟩ 20000000 (some 39999999) ∧
      (39999998 : Time) < 39999999 ∧
      (⟨0, 60000000⟩ : Entry).cutoff < 39999998 + (deliveryWindow : Int) := by
  refine ⟨?_, by decide, by decide⟩
  unfold acknowledgeable
  exact ⟨39999999, rfl, by decide⟩

theorem the_delivery_window_fits_the_margin_and_the_margin_the_least_bound :
    deliveryWindow * 3 ≤ deliveryMargin * 2 ∧ deliveryMargin < 60000000 := by decide

#print axioms ledger_deadline_bounds_every_record_in_a_missed_range
#print axioms combined_cutoff_bounds_each_missed_own_erase
#print axioms passing_any_missed_deadline_refuses
#print axioms a_closed_miss_forces_refusal
#print axioms acknowledged_erase_releases_every_missed_answer_before_its_cutoff

end RTDB.Erase.Inflight
