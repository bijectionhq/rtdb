import RTDB.Erase.Inflight
import RTDB.System.Assumptions.Erasure
import RTDB.System.Assumptions.RecordedTime
import RTDB.System.Execution.ErasureRead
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
    (history held : List (Event Iid Value)) (meets : Iid → Bool) (window : Window)
    {applied eraseAt : Nat} {touches inherited : Bool} {deadline witnessedUpper : Int}
    {ledger : Reclaim.State} {id : Reclaim.RootId} {root : Reclaim.Root} {needs : KeyName → Prop}
    (valid : ledger.inv) (live : ledger.live id root)
    (covered : ∀ key, needs key → Reclaim.Reach ledger.edges (ledger.expand root.target) (.key key))
    (complete : held.filter (inCut basis) = history.filter (inCut basis))
    (served : inflightServed deadline witnessedUpper = true) :
    (∀ key, needs key → ¬ ledger.closed (.key key)) ∧
      (if Erase.Views.withheld cut applied eraseAt touches (!inflightServed deadline witnessedUpper) inherited then
        .error .erasedSinceBasis else answer held basis meets window) =
        .ok ((rows history basis).filterMap (project window)) := by
  have seenAtCut : basis.seen = basis.cut := by
    dsimp only [Execution.physicalReadBasis] at captured
    split at captured
    · cases captured
      rfl
    · contradiction
  have clear : (!inflightServed deadline witnessedUpper) = false := by
    simp [served]
  exact Erase.Temporal.held_view_exact_before_deadline history held basis meets window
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
  have capped : entry.cutoff ≤ entry.time + (entry.recordedMicros : Int) := by
    simp only [Erase.Inflight.Entry.cutoff, Erase.Inflight.deadline]
    exact Int.min_le_right _ _
  exact Int.lt_of_lt_of_le released capped

end RTDB.System.Assumptions
