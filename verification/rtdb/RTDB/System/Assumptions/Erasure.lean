import RTDB.Erase.Forks
import RTDB.Erase.Inflight
import RTDB.Erase.Physical
import RTDB.Erase.Views
import RTDB.System.Assumptions
import RTDB.Log.Contract
import Logkeeper.WitnessedTime

set_option autoImplicit false

namespace RTDB.System

namespace Assumptions

variable {params : Params} {env : Environment}

open Logkeeper.WitnessedTime in
/-- `rtdb_fold_core::erasure::require_within`: work in flight whose masks miss an erase is served only while the
witnessed upper bound of a fresh keeper round lies strictly before the erase's in-flight deadline. It is Logkeeper's
"not yet" judgement at the ceiling (`canon.before`, `logkeeper_law::witness_before` through `rtdb_domain::lapse::before`),
not an RTDB comparison. -/
def inflightServed (deadline witnessedUpper : Int) : Bool :=
  canon.before ⟨none, some witnessedUpper⟩ deadline

open Logkeeper.WitnessedTime in
theorem inflightServed_iff {deadline witnessedUpper : Int} :
    inflightServed deadline witnessedUpper = true ↔ witnessedUpper < deadline := by
  simp [inflightServed, canon, Witness.before]

/-- Served work was judged in a round that began before the deadline, whichever answering keepers of the round's fault
budget are faulty (X-7 per answer). No host wall clock enters. -/
theorem inflight_served_round_began_before_deadline
    (shared : Assumptions params env)
    {check : KeeperRound} (verified : check ∈ env.keeperRounds) {deadline : Int}
    (served : inflightServed deadline check.witnessed.latestBeginUs = true) :
    check.origin < deadline := by
  have upper := (shared.witnessed_round_sound verified).2
  have before : check.witnessed.latestBeginUs < deadline := inflightServed_iff.mp served
  omega

open RTDB.Erase.Inflight in
/-- X-7 applied to each actual missed admission after the actor returned a complete minimum.
The threshold includes the delivery margin, as in require_within. -/
theorem folded_delivery_round_precedes_each_cutoff
    (shared : Assumptions params env) {check : KeeperRound} (verified : check ∈ env.keeperRounds)
    (lookup : Nat → Option Nat) (history : List (Nat × Int)) (held : Nat) (ledger : Option Int)
    (served : ∃ result, resolveOwn lookup (history.filter fun pair => decide (held < pair.1)) none = some result ∧
      beforeEach (check.witnessed.latestBeginUs + deliveryMargin) result ∧
      beforeEach (check.witnessed.latestBeginUs + deliveryMargin) ledger) :
    ∀ pair ∈ history, held < pair.1 → ∃ micros, lookup pair.1 = some micros ∧
      check.origin < acknowledgeBy ⟨pair.2, micros⟩ deliveryMargin := by
  intro pair member missed
  obtain ⟨micros, found, allowed⟩ := ((delivery_from_fold lookup history held ledger
    check.witnessed.latestBeginUs).mp served).2 pair member missed
  exact ⟨micros, found, shared.inflight_served_round_began_before_deadline verified
    (inflightServed_iff.mpr (acknowledgeable_iff.mp allowed))⟩

/-- The in-flight deadline runs from the erase's system time `t_e`, at or after its own round's witnessed upper bound
(the writer's witnessed grant), so it lies at least `inflight` after the true start of that round. -/
theorem erase_deadline_follows_its_round
    (shared : Assumptions params env)
    {admission : KeeperRound} (verified : admission ∈ env.keeperRounds) {tE inflight : Int}
    (assigned : admission.witnessed.latestBeginUs ≤ tE) :
    admission.origin + inflight ≤ tE + inflight := by
  have upper := (shared.witnessed_round_sound verified).2
  omega

/-- **R17 closed (Phase 20 lane 01).** An admitted erase's `t_e` is a Logkeeper stamp of its own round's witnessed upper
bound (`rtdb_tx::time_window::erase_stamp` over `logkeeper_law::stamp`): the erase gate refuses, non-terminally, a grant a
predecessor, census moment, ordering sample or hint pushed above the ceiling. So its in-flight deadline lies at least
`inflight` after the round's true start, `t_e` is exactly the ceiling, and served work was judged in a round that began
before the ceiling plus `inflight`, whatever floor the writer asked the stamp above. The floor (the host's input) changes
only whether the erase is admitted (`Logkeeper.WitnessedTime.Stamp.assign_host_inert`): a fast host clock costs liveness,
never the cutoff. X-7 (the round's soundness) is the only premise. -/
theorem erase_cutoff_from_stamp
    (shared : Assumptions params env)
    {admission check : KeeperRound} (verified : admission ∈ env.keeperRounds) (checked : check ∈ env.keeperRounds)
    {w : Logkeeper.WitnessedTime.Witness} (ceiling : w.ceiling = some admission.witnessed.latestBeginUs)
    {floor inflight : Int} {s : Logkeeper.WitnessedTime.Stamp}
    (stamped : Logkeeper.WitnessedTime.Stamp.assign w floor = some s)
    (served : inflightServed (s.time + inflight) check.witnessed.latestBeginUs = true) :
    admission.origin + inflight ≤ s.time + inflight ∧
      s.time = admission.witnessed.latestBeginUs ∧
      check.origin < admission.witnessed.latestBeginUs + inflight := by
  obtain ⟨hc, ht, _⟩ := Logkeeper.WitnessedTime.Stamp.assign_spec stamped
  have hL : admission.witnessed.latestBeginUs = s.ceiling := Option.some.inj (ceiling.symm.trans hc)
  have upper := (shared.witnessed_round_sound verified).2
  have began := inflight_served_round_began_before_deadline shared checked served
  refine ⟨by omega, by omega, by omega⟩

/-- A check whose round began at or after the deadline withholds exactly the reads the erase touches that its basis
missed, with no clock slack. -/
theorem late_erasure_gate_exact
    (shared : Assumptions params env)
    {check : KeeperRound} (verified : check ∈ env.keeperRounds)
    {cut applied eraseAt : Nat} {deadline : Int} {touches inherited : Bool}
    (late : deadline ≤ check.origin) :
    Erase.Views.withheld cut applied eraseAt touches
      (!inflightServed deadline check.witnessed.latestBeginUs) inherited = true ↔
      touches = true ∧ (inherited = true ∨ cut < eraseAt ∨ applied < eraseAt) := by
  have upper := (shared.witnessed_round_sound verified).2
  have refused : inflightServed deadline check.witnessed.latestBeginUs = false := by
    cases served : inflightServed deadline check.witnessed.latestBeginUs
    · rfl
    · have := inflightServed_iff.mp served
      omega
  rw [Erase.Views.withheld_iff, refused]
  simp

/-- Work that missed several erases is judged against the earliest of their deadlines (`read_progress::check_erased_since`),
so a check late for any one of them withholds. -/
theorem late_inherited_erasure_gate_exact
    (shared : Assumptions params env)
    {check : KeeperRound} (verified : check ∈ env.keeperRounds)
    {cut applied eraseAt : Nat} {firstDeadline : Int} (laterDeadlines : List Int) {touches inherited : Bool}
    (late : firstDeadline ≤ check.origin) :
    Erase.Views.withheld cut applied eraseAt touches
      (!inflightServed (laterDeadlines.foldl min firstDeadline) check.witnessed.latestBeginUs) inherited = true ↔
      touches = true ∧ (inherited = true ∨ cut < eraseAt ∨ applied < eraseAt) :=
  shared.late_erasure_gate_exact verified
    (Erase.Forks.inherited_pulls_keep_refusal laterDeadlines late)

/-- Negative control for the lower-bound gate `check_erased_since` used before Phase 18: two answers of a 2-of-3 cell,
one honest and one faulty an hour slow, give a lower bound (`sorted_lo[n - 1 - f]`, the faulty answer) before the
deadline although the round began after it. The lower-bound gate serves; the upper-bound gate refuses. -/
theorem a_slow_faulty_lower_bound_would_serve_past_the_deadline :
    let deadline : Int := 3_600
    let origin : Int := 5_000
    let faultyLower : Int := 1_400
    let upper : Int := 5_100
    faultyLower ≤ deadline ∧ deadline < origin ∧ origin ≤ upper ∧
      inflightServed deadline upper = false := by
  decide

/-- The deadline is exclusive: a witness whose upper bound reaches it is refused (`require_within` boundary). -/
theorem a_witness_reaching_the_deadline_is_refused : inflightServed 100 100 = false ∧ inflightServed 100 99 = true := by
  decide

theorem later_pulls_keep_a_due_inherited_read_withheld :
    Erase.Views.withheld 9 9 9 true (decide (([12, 14] : List Int).foldl min 10 ≤ 11)) true = true := by
  decide

theorem settled_erasure_receipt_precludes_recovery
    (shared : Assumptions params env) (observedAt : Nat)
    {Material : Type} {inventory : Erase.Physical.Inventory Material env.DataKey}
    {tainted : Material → Prop} {settled : env.DataKey → Bool} {plan issued : Erase.Receipts.ErasureReceipt env.DataKey}
    (receipt : Erase.Receipts.issue_receipt plan settled = some issued)
    (scopeComplete : ∀ material key, tainted material → inventory.wraps material key → key ∈ plan.destroyed)
    (settledAt : ∀ key ∈ plan.destroyed, settled key = true →
      ∃ destroyedAt ≤ observedAt, env.keys.destroyed destroyedAt key)
    (drained : ∀ name, tainted name → ¬ inventory.plaintext name) {name : Material} (erased : tainted name) :
    ¬ (inventory.plaintext name ∨
      (inventory.stored name ∧ ∃ key, inventory.wraps name key ∧ env.keys.readable observedAt key)) := by
  have completed := ((Erase.Receipts.receipt_exact plan settled issued).mp receipt).2
  intro recoverable
  rcases recoverable with plaintext | ⟨_, key, wrapped, stillReadable⟩
  · exact drained name erased plaintext
  · have included := scopeComplete name key erased wrapped
    obtain ⟨destroyedAt, ordered, destroyed⟩ := settledAt key included (completed key included)
    exact shared.aKeys.2 destroyedAt observedAt key ordered destroyed stillReadable

end Assumptions
end RTDB.System
