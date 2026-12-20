import Std
import Logkeeper.WitnessedTime

namespace RTDB.Erase.Inflight

open Logkeeper.WitnessedTime

abbrev Time := Int

def withinBounds (bound rewrite : Nat) : Prop :=
  60000000 ≤ bound ∧ bound ≤ 86400000000 ∧ bound + rewrite ≤ 2592000000000

/-- `EraseInflight::deadline`: `T_INFLIGHT` armed on `t_e` by the one arming rule (`rtdb_value::lapse::arm`, Logkeeper
`arm_deadline`, `Witness.arm`), and where the rule refuses, past the `i64` carrier, the window is refused: the cutoff is
`t_e` itself (`unwrap_or(t_e)`). It never saturates to the end of the range (Phase 20 G3, Phase 21 owner decision 3). -/
def deadline (time : Time) (micros : Nat) : Time :=
  (canon.arm ⟨none, some time⟩ micros).getD time

structure Entry where
  time : Time
  recordedMicros : Nat

def Entry.cutoff (entry : Entry) : Time := deadline entry.time entry.recordedMicros

/-- Inside the carrier the deadline is exactly the bound after `t_e` (`canon_arm_some`). -/
theorem deadline_of_fit {time : Time} {micros : Nat} (hfit : time + (micros : Int) ≤ Logkeeper.DurableTime.i64Max) :
    deadline time micros = time + (micros : Int) := by
  rw [deadline, canon_arm_some hfit, Option.getD_some]

/-- Past the carrier the window is refused: the cutoff is `t_e` (`canon_arm_past_carrier`). Countermodel to a
saturating reading, under which work that missed the erase would be served to the end of the range. -/
theorem deadline_past_carrier {time : Time} {micros : Nat} (hgt : ¬ time + (micros : Int) ≤ Logkeeper.DurableTime.i64Max) :
    deadline time micros = time := by
  rw [deadline, canon_arm_past_carrier hgt, Option.getD_none]

/-- The deadline never passes the bound after `t_e`, armed or refused. -/
theorem deadline_le (time : Time) (micros : Nat) : deadline time micros ≤ time + (micros : Int) := by
  by_cases hfit : time + (micros : Int) ≤ Logkeeper.DurableTime.i64Max
  · rw [deadline_of_fit hfit]; exact Int.le_refl _
  · rw [deadline_past_carrier hfit]
    exact Int.le_add_of_nonneg_right (Int.natCast_nonneg _)

/-- **The cutoff is judged from a bounded origin (R17, Phase 20 lane 01).** An admitted erase's `t_e` is a Logkeeper
`Stamp` (`rtdb_tx::time_window::erase_stamp`), so its cutoff is at most the ceiling it was assigned under plus the
recorded bound, whatever floor the writer asked above, and, short of saturation, at least the bound after every start
the admitting witness allows (`Stamp.origin_sound`). -/
theorem cutoff_from_stamp {w : Witness} {floor b e : Int} {s : Stamp} (entry : Entry)
    (stamped : Stamp.assign w floor = some s) (isStamp : entry.time = s.time) (hb : canon.Bounds w b e) :
    entry.cutoff ≤ s.ceiling + (entry.recordedMicros : Int) ∧
      (s.time + (entry.recordedMicros : Int) ≤ Logkeeper.DurableTime.i64Max →
        b + (entry.recordedMicros : Int) ≤ entry.cutoff) := by
  have hle := stamp_le_ceiling s
  have horigin := Stamp.origin_sound hb stamped
  have hcap : entry.cutoff ≤ entry.time + (entry.recordedMicros : Int) := deadline_le _ _
  rw [isStamp] at hcap
  refine ⟨Int.le_trans hcap (Int.add_le_add_right hle _), fun hfit => ?_⟩
  have hexact : entry.cutoff = s.time + (entry.recordedMicros : Int) := by
    show deadline entry.time entry.recordedMicros = _
    rw [isStamp]
    exact deadline_of_fit hfit
  rw [hexact]
  exact Int.add_le_add_right horigin _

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

theorem recorded_bound_matches_receipt (entry : Entry) (receiptMicros : Nat)
    (receipt : receiptMicros = entry.recordedMicros) :
    entry.cutoff = deadline entry.time receiptMicros := by simp [Entry.cutoff, receipt]

theorem accepted_config_is_within_legal_bound {bound rewrite : Nat} (valid : withinBounds bound rewrite) :
    60000000 ≤ bound ∧ bound ≤ 86400000000 ∧ bound + rewrite ≤ 2592000000000 := valid

/-- `EraseInflight::DELIVERY_MARGIN` (fold-core `erasure/policy.rs`), in microseconds. -/
def deliveryMargin : Nat := 45000000

/-- `PLAINTEXT_DELIVERY_WINDOW` (delivery `delivery.rs`), in microseconds. -/
def deliveryWindow : Nat := 30000000

/-- `EraseInflight::acknowledge_by`: the recorded in-flight cutoff less the delivery margin. -/
def acknowledgeBy (entry : Entry) (margin : Nat) : Time := entry.cutoff - (margin : Int)

/-- `EraseInflight::require_acknowledged` on a fresh keeper witness: Logkeeper's "not yet" judgement at
the witness's ceiling (`canon.before`, `logkeeper_law::witness_before` through `rtdb_value::lapse::before`)
of `acknowledgeBy`. No witness has no ceiling, so it is refused. -/
def acknowledgeable (entry : Entry) (margin : Nat) (witnessUpper : Option Time) : Prop :=
  canon.before ⟨none, witnessUpper⟩ (acknowledgeBy entry margin) = true

theorem acknowledgeable_iff {entry : Entry} {margin : Nat} {upper : Time} :
    acknowledgeable entry margin (some upper) ↔ upper < acknowledgeBy entry margin := by
  simp [acknowledgeable, canon, Witness.before]

/-- The writer visits the entire ordered input from the fold.
Outer none is an interrupted or failed bound lookup.
A completed empty input alone leaves an initially empty accumulator empty. -/
def resolveOwn (lookup : Nat → Option Nat) : List (Nat × Time) → Option Time → Option (Option Time)
  | [], held => some held
  | (position, admitted) :: rest, held =>
    match lookup position with
    | none => none
    | some micros => resolveOwn lookup rest (some (recordEarlier held (deadline admitted micros)))

def beforeEach (threshold : Time) (held : Option Time) : Prop :=
  ∀ cutoff, held = some cutoff → threshold < cutoff

private theorem before_record (threshold cutoff : Time) (held : Option Time) :
    beforeEach threshold (some (recordEarlier held cutoff)) ↔
      beforeEach threshold held ∧ threshold < cutoff := by
  cases held <;> simp [beforeEach, recordEarlier, Int.lt_min, and_comm]

/-- Every future threshold observes precisely the same decision as checking
each original pair. No successful prefix can stand for a failed lookup. -/
theorem resolve_own_iff (lookup : Nat → Option Nat) (own : List (Nat × Time))
    (threshold : Time) (held : Option Time) :
    (∃ result, resolveOwn lookup own held = some result ∧ beforeEach threshold result) ↔
      beforeEach threshold held ∧ ∀ pair ∈ own, ∃ micros, lookup pair.1 = some micros ∧
        threshold < deadline pair.2 micros := by
  induction own generalizing held with
  | nil => simp [resolveOwn]
  | cons pair rest ih =>
    obtain ⟨position, admitted⟩ := pair
    cases found : lookup position with
    | none => simp [resolveOwn, found]
    | some micros =>
      simp only [resolveOwn, found, ih, before_record, List.forall_mem_cons]
      simp [and_assoc]

/-- The independent domain is the fold's exact admissions, prior to filtering
by the held head. The ledger may still constrain an empty local suffix. -/
theorem delivery_from_fold (lookup : Nat → Option Nat) (history : List (Nat × Time))
    (held : Nat) (ledger : Option Time) (upper : Time) :
    (∃ result, resolveOwn lookup (history.filter fun pair => decide (held < pair.1)) none = some result ∧
      beforeEach (upper + deliveryMargin) result ∧ beforeEach (upper + deliveryMargin) ledger) ↔
      beforeEach (upper + deliveryMargin) ledger ∧
        ∀ pair ∈ history, held < pair.1 → ∃ micros, lookup pair.1 = some micros ∧
          acknowledgeable ⟨pair.2, micros⟩ deliveryMargin (some upper) := by
  have all := resolve_own_iff lookup (history.filter fun pair => decide (held < pair.1))
    (upper + deliveryMargin) none
  constructor
  · rintro ⟨result, resolved, allowed, family⟩
    refine ⟨family, ?_⟩
    intro pair member missed
    obtain ⟨micros, found, fits⟩ := (all.mp ⟨result, resolved, allowed⟩).2 pair
      (List.mem_filter.mpr ⟨member, decide_eq_true missed⟩)
    refine ⟨micros, found, acknowledgeable_iff.mpr ?_⟩
    change upper < deadline pair.2 micros - (deliveryMargin : Int)
    exact Int.lt_sub_right_of_add_lt fits
  · rintro ⟨family, allowed⟩
    have result : ∃ cutoff, resolveOwn lookup (history.filter fun pair => decide (held < pair.1)) none =
        some cutoff ∧ beforeEach (upper + deliveryMargin) cutoff := by
      apply all.mpr
      refine ⟨by simp [beforeEach], ?_⟩
      intro pair selected
      obtain ⟨member, missed⟩ := List.mem_filter.mp selected
      obtain ⟨micros, found, fits⟩ := allowed pair member (of_decide_eq_true missed)
      refine ⟨micros, found, ?_⟩
      have bound := acknowledgeable_iff.mp fits
      change upper < deadline pair.2 micros - (deliveryMargin : Int) at bound
      exact Int.add_lt_of_lt_sub_right bound
    obtain ⟨cutoff, resolved, fits⟩ := result
    exact ⟨cutoff, resolved, fits, family⟩

/-- A compacted run has no individual admission times.
An ordered append extends its endpoint even when the minimum legal deadline stays fixed. -/
theorem compacted_span_refusal (start last held : Nat) (tail : List Nat)
    (ordered : start ≤ last) (bounded : ∀ p ∈ tail, p ≤ last) :
    held < last ↔ ∃ p ∈ start :: (tail ++ [last]), held < p := by
  constructor
  · intro missed
    exact ⟨last, by simp, missed⟩
  · rintro ⟨p, member, missed⟩
    have le : p ≤ last := by
      rcases List.mem_cons.mp member with first | rest
      · exact Nat.le_trans (Nat.le_of_eq first) ordered
      rcases List.mem_append.mp rest with mid | final
      · exact bounded p mid
      · exact Nat.le_of_eq (List.mem_singleton.mp final)
    exact Nat.lt_of_lt_of_le missed le

theorem a_span_start_alone_misses_the_next_erase :
    ¬ (1024 : Nat) < 1024 ∧ (1024 : Nat) < 1025 := by decide

theorem unresolved_second_erase_refuses (held : Option Time) :
    resolveOwn (fun p => if p = 7 then some 60000000 else none) [(7, 100), (9, 100)] held = none := by
  simp [resolveOwn]

/-- The erase acknowledgement bound (formerly Premise ledger X-16), discharged by the check. The
writer takes the witness round after the erase's entry, mark and ledger refresh made it visible,
so visibility precedes the round's start, which the round's upper bound bounds (X-7: the witness is
true of a span starting at `roundStart`, `Bounds`). The check is `before`, so by Logkeeper's
`BeforeSound` the round began before `acknowledgeBy`. An answer captured before visibility is
released within the delivery window, at most the margin in true time (X-5, asserted in
`rtdb-database` `delivery.rs`). Every such answer is then released strictly before the erase's
recorded in-flight cutoff. The composed form, with X-7 read from `aKeeperTime`, is
`RTDB.System.Assumptions.delivered_missed_answer_precedes_inflight_cutoff` (G-05-4). -/
theorem acknowledged_erase_releases_every_missed_answer_before_its_cutoff
    {entry : Entry} {margin window : Nat} {upper roundStart visibleAt capturedAt releasedAt : Time}
    (checked : acknowledgeable entry margin (some upper))
    (sequenced : visibleAt ≤ roundStart) (witnessed : roundStart ≤ upper)
    (missed : capturedAt < visibleAt) (delivered : releasedAt ≤ capturedAt + (window : Int))
    (fits : window ≤ margin) :
    releasedAt < entry.cutoff := by
  have bounds : canon.Bounds (⟨none, some upper⟩ : Witness) roundStart roundStart := by
    simpa [canon, Witness.Bounds] using witnessed
  have began : roundStart < acknowledgeBy entry margin := canon_laws.beforeSound _ _ _ _ bounds checked
  simp only [acknowledgeBy, Time] at *
  omega

theorem unavailable_witness_refuses_acknowledgement (entry : Entry) (margin : Nat) :
    ¬ acknowledgeable entry margin none := by
  simp [acknowledgeable, canon, Witness.before]

theorem a_witness_at_or_past_the_bound_refuses_acknowledgement {entry : Entry} {margin : Nat} {upper : Time}
    (late : acknowledgeBy entry margin ≤ upper) : ¬ acknowledgeable entry margin (some upper) := by
  intro checked
  exact Int.lt_irrefl _ (Int.lt_of_le_of_lt late (acknowledgeable_iff.mp checked))

/-- Negative control: an erase with `T_INFLIGHT = MIN` that becomes visible at 35 s, after its
15 s acknowledgement bound, lets an answer captured just before visibility be released past the
cutoff, and the check refuses its acknowledgement. -/
theorem a_late_visibility_releases_past_the_cutoff_and_is_refused :
    (34999999 : Time) < 35000000 ∧
      (⟨0, 60000000⟩ : Entry).cutoff < 34999999 + (deliveryWindow : Int) ∧
      ¬ acknowledgeable ⟨0, 60000000⟩ deliveryMargin (some 35000000) := by
  have hcut : (⟨0, 60000000⟩ : Entry).cutoff = (0 : Int) + ((60000000 : Nat) : Int) :=
    deadline_of_fit (time := 0) (micros := 60000000) (by decide)
  refine ⟨by decide, ?_, a_witness_at_or_past_the_bound_refuses_acknowledgement ?_⟩
  · rw [hcut]; decide
  · rw [acknowledgeBy, hcut]; decide

/-- Negative control: with a margin shorter than the delivery window, a passing check still admits a
release past the cutoff, which is why `rtdb-database` asserts that the window fits inside the margin. -/
theorem a_margin_below_the_window_admits_a_late_release :
    acknowledgeable ⟨0, 60000000⟩ 20000000 (some 39999999) ∧
      (39999998 : Time) < 39999999 ∧
      (⟨0, 60000000⟩ : Entry).cutoff < 39999998 + (deliveryWindow : Int) := by
  have hcut : (⟨0, 60000000⟩ : Entry).cutoff = (0 : Int) + ((60000000 : Nat) : Int) :=
    deadline_of_fit (time := 0) (micros := 60000000) (by decide)
  refine ⟨acknowledgeable_iff.mpr ?_, by decide, ?_⟩
  · rw [acknowledgeBy, hcut]; decide
  · rw [hcut]; decide

theorem the_delivery_window_fits_the_margin_and_the_margin_the_least_bound :
    deliveryWindow * 3 ≤ deliveryMargin * 2 ∧ deliveryMargin < 60000000 := by decide

#print axioms delivery_from_fold
#print axioms compacted_span_refusal
#print axioms ledger_deadline_bounds_every_record_in_a_missed_range
#print axioms combined_cutoff_bounds_each_missed_own_erase
#print axioms acknowledged_erase_releases_every_missed_answer_before_its_cutoff

end RTDB.Erase.Inflight
