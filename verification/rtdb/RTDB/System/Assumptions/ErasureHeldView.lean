import RTDB.Erase.Inflight
import RTDB.System.Assumptions.Erasure
import RTDB.System.Assumptions.RecordedTime
import RTDB.System.Execution.ErasureRead
import RTDB.Log.Contract
import Logkeeper.WitnessedTime

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Core (Iid KeyName Pos Time)
open Core.Temporal (Basis Event Window answer inCut project rows)

/-- The held view keeps the answer selected by its physical cut whenever a fresh keeper witness places the check's round
before the deadline (`check_erased_since` serving): the judgment reads only the witnessed upper bound, never a host
wall clock. -/
theorem held_erasure_answer_exact_before_deadline
    {Value : Type} (view : Log.View (Compose.Database.Slot Value)) {cut : Pos} {cap : Time} {basis : Basis}
    (captured : Execution.physicalReadBasis view cut cut cap = some basis)
    (history held : List (Event Iid Value)) (window : Window)
    {applied eraseAt : Nat} {touches inherited : Bool} {deadline witnessedUpper : Int}
    {ledger : Reclaim.State} {id : Reclaim.RootId} {root : Reclaim.Root} {needs : KeyName → Prop}
    (valid : ledger.inv) (live : ledger.live id root)
    (covered : ∀ key, needs key → Reclaim.Reach ledger.edges (ledger.expand root.target) (.key key))
    (complete : held.filter (inCut basis) = history.filter (inCut basis))
    (served : inflightServed deadline witnessedUpper = true) :
    (∀ key, needs key → ¬ ledger.closed (.key key)) ∧
      (if Erase.Views.withheld cut applied eraseAt touches (!inflightServed deadline witnessedUpper) inherited then
        .error .erasedSinceBasis else answer held basis window) =
        .ok ((rows history basis).filterMap (project window)) := by
  have seenAtCut : basis.seen = basis.cut := by
    dsimp only [Execution.physicalReadBasis] at captured
    split at captured
    · cases captured
      rfl
    · contradiction
  have clear : (!inflightServed deadline witnessedUpper) = false := by
    simp [served]
  exact Erase.Temporal.held_view_exact_before_deadline history held basis window
    cut applied eraseAt touches inherited valid live covered seenAtCut complete clear

open Logkeeper.WitnessedTime in
/-- **G-05-2, the upper side, as a corollary of the algebra.** The held view serves on Logkeeper's "not yet" judgement
at the ceiling of a verified keeper round (`inflightServed` is `canon.before`). By `BeforeSound` over the round's X-7
`Bounds` (`aKeeperTime`), the round began strictly before the deadline; and by `before_forget_false` the verdict does
not survive drift: once the round's ceiling is forgotten no lawful judge says "not yet" of any deadline, so a served
verdict is true only at its own witness and every serve judges a fresh one (`rtdb_fold_core::erasure::require_within`
on `KeeperTime::witness`). Countermodels: `a_slow_faulty_lower_bound_would_serve_past_the_deadline` (judged at the
floor instead) and Logkeeper `Independence.independent_beforeSound` (judged inclusively at the ceiling). -/
theorem held_view_serves_only_on_a_fresh_before
    {params : Params} {env : Environment} (shared : Assumptions params env)
    {check : KeeperRound} (verified : check ∈ env.keeperRounds) {deadline : Int}
    (served : inflightServed deadline check.witnessed.latestBeginUs = true) :
    check.origin < deadline ∧
      canon.before (canon.forget (Discharge.ofOnline check.witnessed)) deadline = false := by
  have bounds : canon.Bounds (⟨none, some check.witnessed.latestBeginUs⟩ : Witness) check.origin check.origin := by
    simpa [canon, Witness.Bounds] using (shared.witnessed_round_sound verified).2
  exact ⟨canon_laws.beforeSound _ _ _ _ bounds served,
    before_forget_false canon_laws (keeper_round_bounds shared verified) deadline⟩

/-- **G-05-4: a delivered missed answer precedes `t_e + T_INFLIGHT`.** Composed: the acknowledgement is Logkeeper's
`before` on a verified keeper round (`Erase.Inflight.acknowledgeable`, `EraseInflight::require_acknowledged`), whose
start X-7 places at or below its ceiling (`aKeeperTime` through `witnessed_round_sound`), not a hypothesis. The writer
takes that round after the erase became visible (`sequenced`, program order in `ErasureView::require_acknowledgeable`),
and the answer captured before visibility is released within one delivery window that fits the margin (X-5, the host
monotonic rate, a premise of the delivery holder, asserted in `rtdb-database` `delivery.rs`). Countermodels:
`Erase.Inflight.a_late_visibility_releases_past_the_cutoff_and_is_refused` (no check) and
`Erase.Inflight.a_margin_below_the_window_admits_a_late_release` (`fits` dropped). -/
theorem delivered_missed_answer_precedes_inflight_cutoff
    {params : Params} {env : Environment} (shared : Assumptions params env)
    {check : KeeperRound} (verified : check ∈ env.keeperRounds)
    {entry : Erase.Inflight.Entry} {margin window : Nat} {visibleAt capturedAt releasedAt : Int}
    (checked : Erase.Inflight.acknowledgeable entry margin (some check.witnessed.latestBeginUs))
    (sequenced : visibleAt ≤ check.origin) (missed : capturedAt < visibleAt)
    (delivered : releasedAt ≤ capturedAt + (window : Int)) (fits : window ≤ margin) :
    releasedAt < entry.time + (entry.recordedMicros : Int) := by
  have released := Erase.Inflight.acknowledged_erase_releases_every_missed_answer_before_its_cutoff checked
    sequenced (shared.witnessed_round_sound verified).2 missed delivered fits
  have capped : entry.cutoff ≤ entry.time + (entry.recordedMicros : Int) := Erase.Inflight.deadline_le _ _
  exact Int.lt_of_lt_of_le released capped

open Core.Temporal in
/-- Retain the observed prefix, including markers above the selected row cut.
Later corrections and erases cannot edit this answer.
Their effect on release is a separate judgment. -/
theorem held_prefix_after_growth {Value : Type}
    {earlier later : Log.View (Compose.Database.Slot Value)} (grows : earlier.Grows later)
    (valid : Core.WF (earlier.history.filterMap Core.frameEntry))
    {cut seen : Pos} {cap : Time} (ordered : cut ≤ seen) (within : seen ≤ earlier.head)
    (bounded : cap ≤ Execution.recordedTimeThrough earlier cut + 1)
    (history : List (Event Iid Value)) (window : Window) :
    let basis : Basis := ⟨Execution.recordedTimeThrough earlier cut, Execution.recordedTimeThrough earlier seen, cap⟩
    let held := history.filter fun event => event.time ≤ basis.seen
    Execution.physicalReadBasis later cut seen cap = some basis ∧
      capturedAnswer held basis window = capturedAnswer history basis window := by
  refine ⟨Execution.physical_read_basis_stable_at_old_pair grows
    (Execution.physical_basis_from_positions earlier valid ordered within bounded), ?_⟩
  let basis : Basis := ⟨Execution.recordedTimeThrough earlier cut, Execution.recordedTimeThrough earlier seen, cap⟩
  exact Except.ok.inj (deterministic (events := history) (basis := basis) (window := window))

open Core.Temporal in
theorem held_scan_success_iff {Value : Type}
    {earlier later : Log.View (Compose.Database.Slot Value)} (grows : earlier.Grows later)
    (valid : Core.WF (earlier.history.filterMap Core.frameEntry))
    {cut seen : Pos} {cap : Time} (ordered : cut ≤ seen) (within : seen ≤ earlier.head)
    (bounded : cap ≤ Execution.recordedTimeThrough earlier cut + 1)
    (history : List (Event Iid Value)) (window : Window)
    (ready : Except ReadFailure Unit) (out : List (Row Iid Value)) :
    let basis : Basis := ⟨Execution.recordedTimeThrough earlier cut, Execution.recordedTimeThrough earlier seen, cap⟩
    let held := history.filter fun event => event.time ≤ basis.seen
    completeRead ready (Core.Temporal.fold held basis window) = .ok out ↔
      ready = .ok () ∧ held.Pairwise (fun prior next => orderedAfter next prior = true) ∧
        out = capturedAnswer history basis window := by
  dsimp only
  rw [completeRead_fold_iff, (held_prefix_after_growth grows valid ordered within bounded history window).2]

section
open Core.Temporal

/-- Apply the captured version limits before the time-only Basis.
A later ordinary correction at the same instant cannot enter a held scan.
A marker through the observation head can still suppress the earlier put. -/
def heldPositioned {Key Value : Type} (cut seen : Int) (p : Positioned Key Value) : Bool :=
  p.tx ≤ seen && (p.op.isErase || p.tx ≤ cut)

theorem held_positioned_scan_iff {Value : Type}
    (history : List (Positioned Iid Value)) (cut seen : Int) (basis : Basis)
    (window : Window) (ready : Except ReadFailure Unit) (out : List (Row Iid Value)) :
    let held := history.filter (heldPositioned cut seen)
    completeRead ready (Core.Temporal.fold (held.map Positioned.event) basis window) = .ok out ↔
      ready = .ok () ∧ held.Pairwise Positioned.before ∧
        out = capturedAnswer (held.map Positioned.event) basis window := by
  dsimp only
  rw [completeRead_fold_iff, positioned_stream_order]

/-- A missed, touching erase requires the fresh delivery check even when
the complete ordered scan could be replayed from the same pages. -/
theorem positioned_delivery_before_deadline {Value : Type}
    {params : Params} {env : Environment} (shared : Assumptions params env)
    {check : KeeperRound} (verified : check ∈ env.keeperRounds) {deadline : Int}
    (history : List (Positioned Iid Value)) (cut seen applied eraseAt : Pos)
    (missed : cut < eraseAt) (inherited : Bool) (basis : Basis) (window : Window)
    (ready : Except ReadFailure Unit) (out : List (Row Iid Value))
    (delivered :
      (if Erase.Views.withheld cut applied eraseAt true
          (!inflightServed deadline check.witnessed.latestBeginUs) inherited then
        Except.error (Sum.inr Refusal.erasedSinceBasis)
       else completeRead ready (Core.Temporal.fold
        ((history.filter (heldPositioned cut seen)).map Positioned.event) basis window)) = .ok out) :
    let held := history.filter (heldPositioned cut seen)
    check.origin < deadline ∧ ready = .ok () ∧ held.Pairwise Positioned.before ∧
      out = capturedAnswer (held.map Positioned.event) basis window := by
  cases served : inflightServed deadline check.witnessed.latestBeginUs with
  | false => simp [Erase.Views.withheld, served, missed] at delivered
  | true =>
    simp [Erase.Views.withheld, served] at delivered
    exact ⟨(held_view_serves_only_on_a_fresh_before shared verified served).1,
      (held_positioned_scan_iff history cut seen basis window ready out).mp delivered⟩

theorem held_positioned_growth {Key Value : Type}
    (arrivals history : List (Positioned Key Value)) (cut seen : Int)
    (later : ∀ p ∈ arrivals, seen < p.tx ∨ (cut < p.tx ∧ p.op.isErase = false)) :
    (arrivals ++ history).filter (heldPositioned cut seen) =
      history.filter (heldPositioned cut seen) := by
  have excluded : arrivals.filter (heldPositioned cut seen) = [] := by
    apply List.filter_eq_nil_iff.mpr
    intro p member
    rcases later p member with unseen | ⟨correction, ordinary⟩
    · simp [heldPositioned, Int.not_le.mpr unseen]
    · simp [heldPositioned, ordinary, Int.not_le.mpr correction]
  simp [List.filter_append, excluded]

theorem tied_erase_and_correction_cuts :
    let old : Positioned Nat Nat := ⟨0, 7, 1, 99, .put 1 ⟨0, 8⟩, by decide, by decide⟩
    let erase : Positioned Nat Nat := ⟨0, 7, 2, 0, .erase, by decide, by decide⟩
    let newer : Positioned Nat Nat := ⟨0, 7, 2, 1, .put 2 ⟨0, 8⟩, by decide, by decide⟩
    let events := fun cut seen => ([newer, erase, old].filter (heldPositioned cut seen)).map Positioned.event
    let b : Basis := ⟨7, 7, 8⟩
    liveAdmitted (events 1 1) b = [old.event] ∧
      liveAdmitted (events 1 2) b = [] ∧
      liveAdmitted (events 2 2) b = [newer.event] ∧
      orderedAfter erase.event newer.event = true ∧ orderedAfter newer.event erase.event = false := by
  decide

end

open Reclaim in
/-- Derive the live root from registration, before relying on its decoded generation edges. -/
theorem registered_history_protects_generations {before held : State} {epoch : Option Epoch}
    {id : RootId} {root : Root}
    (registered : Reclaim.apply before epoch (.retain root.owner id root.target) = .ok held) :
    held.live id root ∧ ∀ key : KeyName, Reach held.edges (held.expand root.target) (.key key) →
      ¬ held.closed (.key key) := by
  classical
  have sound := apply_sound registered
  have live : held.live id root := by
    have drafted := sound.2.2
    unfold draft at drafted
    cases active : before.ended root.owner with
    | some why => simp [active] at drafted
    | none =>
      simp only [active] at drafted
      split at drafted
      · contradiction
      · rename_i fresh
        have unreleased : before.released id = none := by
          exact Classical.byContradiction fun used => fresh (Or.inr used)
        split at drafted
        · contradiction
        · split at drafted
          · contradiction
          · cases drafted
            exact ⟨put_here _ _ _, active, unreleased⟩
  exact ⟨live, fun _ reached => Erase.Reclamation.recovery_root_keeps_its_keys sound.1 live reached⟩

open Reclaim in
theorem released_history_has_no_live_owner {held after : State} {epoch : Option Epoch}
    {id : RootId} {root : Root} {why : Reason} (live : held.live id root)
    (released : Reclaim.apply held epoch (.release id why) = .ok after) :
    ∀ candidate, ¬ after.live id candidate := by
  have drafted := (apply_sound released).2.2
  simp [draft, live.1, live.2.2] at drafted
  subst after
  intro candidate active
  have absent := active.2.2
  simp at absent

private def recordsErase {Value : Type} : Core.Op Value → Bool
  | .erase .. => true
  | _ => false

/-- Erasure::record folds once per version even when several operations erase.
Inert slots still occupy their original indices. -/
def eraseTimeAt {Value : Type} (view : Log.View (Compose.Database.Slot Value)) (index : Nat) :
    Option Time :=
  match view.history[index]? with
  | some (some frame) =>
    match frame.stored.entry with
    | .batch batch =>
      if batch.ops.any recordsErase
      then some batch.t_c else none
    | _ => none
  | _ => none

def physicalEraseAdmissions {Value : Type} (view : Log.View (Compose.Database.Slot Value)) :
    List (Pos × Time) :=
  (List.range view.head).filterMap fun index =>
    (eraseTimeAt view index).map fun time => (index + 1, time)

/-- The indexed ledger object must carry the admission time of this very slot. -/
def matchedInflight {Value : Type} (view : Log.View (Compose.Database.Slot Value))
    (entry : Pos → Option (Time × Nat)) (position : Pos) : Option Nat :=
  match entry position with
  | none => none
  | some (time, micros) => if eraseTimeAt view (position - 1) = some time then some micros else none

private theorem recorded_erase_at_index {Value : Type} {view : Log.View (Compose.Database.Slot Value)}
    {table : Core.TableRef} {event : Event Iid Value} (marker : Execution.RecordedErasure view table event) :
    eraseTimeAt view (marker.position - 1) = some event.time ∧
      (marker.position, event.time) ∈ physicalEraseAdmissions view := by
  obtain ⟨frame, found, stored⟩ := marker.located
  have erased : marker.batch.ops.any recordsErase = true :=
    List.any_eq_true.mpr ⟨_, List.mem_of_getElem? marker.operation, rfl⟩
  have exactTime : eraseTimeAt view (marker.position - 1) = some event.time := by
    simp [eraseTimeAt, found, stored, erased, marker.time]
  refine ⟨exactTime, ?_⟩
  unfold physicalEraseAdmissions
  refine List.mem_filterMap.mpr ⟨marker.position - 1, ?_, ?_⟩
  · exact List.mem_range.mpr (List.getElem?_eq_some_iff.mp found).1
  · simp only [exactTime, Option.map_some, Nat.sub_add_cancel marker.positive]

open Erase.Inflight in
/-- Derive the obligation from the physical operation, without a supplied list of missed markers.
An erase between cut and seen belongs to admission even when the ordinary correction there does not.
An erase beyond seen needs its own recorded bound and the fresh round. -/
theorem held_marker_covered_or_witnessed {Value : Type}
    {params : Params} {env : Environment} (shared : Assumptions params env)
    {check : KeeperRound} (verified : check ∈ env.keeperRounds)
    {earlier later : Log.View (Compose.Database.Slot Value)} (grows : earlier.Grows later)
    (valid : Core.WF (later.history.filterMap Core.frameEntry))
    {cut seen : Pos} {cap : Core.Time} {basis : Basis}
    (captured : Execution.physicalReadBasis earlier cut seen cap = some basis)
    {table : Core.TableRef} {event : Event Iid Value} (marker : Execution.RecordedErasure later table event)
    (entry : Pos → Option (Core.Time × Nat)) (ledger : Option Core.Time)
    (served : ∃ result, resolveOwn (matchedInflight later entry)
        ((physicalEraseAdmissions later).filter fun pair => decide (seen < pair.1)) none = some result ∧
      beforeEach (check.witnessed.latestBeginUs + deliveryMargin) result ∧
      beforeEach (check.witnessed.latestBeginUs + deliveryMargin) ledger) :
    (marker.position ≤ seen ∧ Core.Temporal.atAdmission basis event = true) ∨
      (seen < marker.position ∧ ∃ micros, entry marker.position = some (event.time, micros) ∧
        check.origin < acknowledgeBy ⟨event.time, micros⟩ deliveryMargin) := by
  by_cases observed : marker.position ≤ seen
  · have stable := Execution.physical_read_basis_stable_at_old_pair grows captured
    have horizon : basis.seen = Execution.recordedTimeThrough later seen := by
      dsimp only [Execution.physicalReadBasis] at stable
      split at stable
      · cases stable
        rfl
      · contradiction
    exact Or.inl ⟨observed, by
      simp [Core.Temporal.atAdmission, marker.is_marker, horizon, (marker.time_matches_cut valid seen).mpr observed]⟩
  · have missed := Nat.lt_of_not_ge observed
    obtain ⟨atIndex, member⟩ := recorded_erase_at_index marker
    obtain ⟨micros, found, before⟩ := folded_delivery_round_precedes_each_cutoff shared verified
      (matchedInflight later entry) (physicalEraseAdmissions later) seen ledger served
      (marker.position, event.time) member missed
    refine Or.inr ⟨missed, micros, ?_, before⟩
    change matchedInflight later entry marker.position = some micros at found
    cases located : entry marker.position with
    | none => simp [matchedInflight, located] at found
    | some pair =>
      obtain ⟨time, bound⟩ := pair
      by_cases same : event.time = time
      · subst time
        simp [matchedInflight, located, atIndex] at found
        rw [found]
      · simp [matchedInflight, located, atIndex, same] at found

theorem repeated_erase_in_one_slot_cannot_authorize_an_adjacent_or_mistimed_lookup :
    let digest : Core.Digest := Vector.replicate 32 0
    let scope : Core.EraseScope := ⟨⟨"public", "notes"⟩, [Vector.replicate 16 0]⟩
    let batch : Core.Batch Unit := ⟨7, [.erase scope 2, .erase scope 2], none, none⟩
    let frame : Core.Framed Unit := ⟨2, ⟨digest, none⟩, ⟨.batch batch, digest⟩⟩
    let view : Log.View (Compose.Database.Slot Unit) := ⟨[none, some frame], 0, by decide⟩
    let resolve := fun entry => Erase.Inflight.resolveOwn (matchedInflight view entry)
      (physicalEraseAdmissions view) none
    physicalEraseAdmissions view = [(2, 7)] ∧
      resolve (fun p => if p = 1 then some (7, 60000000) else none) = none ∧
      resolve (fun _ => some (6, 60000000)) = none ∧
      resolve (fun _ => some (7, 60000000)) =
        some (some (Erase.Inflight.deadline 7 60000000)) := by
  exact ⟨rfl, rfl, rfl, rfl⟩

end RTDB.System.Assumptions
