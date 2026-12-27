import RTDB.System.Assumptions.Erasure
import RTDB.System.Assumptions.KeyLease
import RTDB.Erase.Live
import RTDB.Reclaim.Log
import RTDB.Reclaim.Kernel

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Erase.Live

/-- A bounded offer for every pending phase yields a physical completion bound from the native rank. -/
theorem erasure_completes_within_scheduled_budget (phase : Nat → Phase) (time : Nat → Nat)
    (stepBudget : Nat) (steps : ∀ step, tick (phase step) (phase (step + 1)))
    (offers : ∀ step, phase step ≠ .complete → ∃ next, step < next ∧
      time next ≤ time step + stepBudget ∧ Progress (phase (next - 1)) (phase next)) (start : Nat) :
    ∃ later, start ≤ later ∧ phase later = .complete ∧
      time later ≤ time start + rank (phase start) * stepBudget := by
  generalize rankAtStart : rank (phase start) = remaining
  induction remaining using Nat.strongRecOn generalizing start with
  | ind remaining ih =>
    by_cases finished : phase start = .complete
    · exact ⟨start, Nat.le_refl _, finished, Nat.le_add_right ..⟩
    · obtain ⟨next, later, prompt, progress⟩ := offers start finished
      have before := rank_nonincreasing steps (show start ≤ next - 1 by omega)
      have decrease := progress_decreases_rank progress
      have fewer : rank (phase next) < remaining := by omega
      obtain ⟨settled, afterWork, complete, within⟩ := ih _ fewer next rfl
      have budget := Nat.mul_le_mul_right stepBudget (Nat.succ_le_of_lt fewer)
      rw [Nat.succ_mul] at budget
      exact ⟨settled, Nat.le_trans (Nat.le_of_lt later) afterWork, complete, by omega⟩

/-- Project consecutive successful claim CASes, including abandoned claims.
A clipped phase has one slot per outstanding member. Activation, expiry and
the final whole-set check each need independent service in their one slot. -/
def archiveWidth : Phase → Nat
  | .clipped (n + 1) => n + 1
  | .armed _ | .rotated _ | .clipped 0 | .complete => 1

/-- On a stable suffix, first is the last turn before this sequence.
For one outstanding slot per phase, at least one of any two adjacent
opportunities can be serviced. This tolerates losing every odd claim.
Count one discharge per projected step, including the separate member fire
and evidence publication. The last phase requires a whole review window. -/
theorem archive_completes_with_rotating_claims
    (phase : Nat → Phase) (time : Nat → Nat) (first budget : Nat)
    (service : Nat → Nat → Bool)
    (step : ∀ i, phase (i + 1) =
      if Archive.paired (service i) (first + i) (archiveWidth (phase i))
      then Archive.visit (phase i) else phase i)
    (available : ∀ i, phase i ≠ .complete →
      archiveWidth (phase i) ≤ 2^64 ∧
      ∃ slot < archiveWidth (phase i), ∀ j, i ≤ j → j < i + 2 * archiveWidth (phase i) →
        phase j = phase i → service j slot = true ∨ service (j+1) slot = true)
    (paced : ∀ i j, i < j → j ≤ i + 2 * archiveWidth (phase i) + 1 → time j ≤ time i + budget)
    (start : Nat) :
    ∃ later, start ≤ later ∧ phase later = .complete ∧
      time later ≤ time start + rank (phase start) * budget := by
  have steps : ∀ i, tick (phase i) (phase (i+1)) := by
    intro i
    rw [step i]
    split
    · by_cases done : phase i = .complete
      · exact Or.inl (by simp [done, Archive.visit])
      · exact Or.inr (Archive.useful_decreases _ done)
    · exact Or.inl rfl
  refine erasure_completes_within_scheduled_budget phase time budget steps ?_ start
  intro i pending
  obtain ⟨fits, slot, inside, serves⟩ := available i pending
  let width := archiveWidth (phase i)
  by_cases earlier : ∃ j, i ≤ j ∧ j < i + 2 * width ∧ Progress (phase j) (phase (j + 1))
  · obtain ⟨j, after, before, progress⟩ := earlier
    exact ⟨j+1, by omega, paced i _ (by omega) (by unfold width at before; omega), by simpa using progress⟩
  have same (d : Nat) (within : d ≤ 2 * width) : phase (i + d) = phase i := by
    induction d with
    | zero => rfl
    | succ d ih =>
      rcases steps (i + d) with idle | progress
      · exact idle.trans (ih (by omega))
      · exact False.elim (earlier ⟨i+d, by omega, by omega, progress⟩)
  obtain ⟨delay, short, success⟩ := Archive.paired_rotation (first + i) width slot fits inside
    (fun d => service (i + d)) (by
      intro d bound
      exact serves (i+d) (by omega) (by unfold width at bound; omega) (same d (by omega)))
  rw [Nat.add_assoc first i delay] at success
  refine ⟨i + delay + 1, by omega, paced i _ (by omega) (by unfold width at short; omega), ?_⟩
  rw [Nat.add_sub_cancel, step (i + delay), same delay short, ite_eq_left success]
  exact Archive.useful_decreases _ pending

open Logkeeper.KeyHome RTDB.Reclaim.Residual RTDB.Reclaim.SwapFloor

/-- The review's confirmed digest denotes the exact current registrations
under X-1. Confirmed uses the actual scoped closures of this visit.
A stale resolver must pass both the current fold and the regional walk. -/
theorem archive_refuses_stale_work {floor : List UInt8 → Nat} {runs : Address → Run} {home barrier observed : Nat}
    {targets : Nat → List Target} {current : Archive.Cohort} {work : Archive.Review}
    (unpaid : work.observed.members ≠ current.members ∨ work.observed.digest ≠ current.digest ∨
      work.observed.deadline ≠ current.deadline ∨ work.lower < current.deadline ∨
      (∃ db ∈ current.members, db ∉ work.frames ∨ db ∉ work.images) ∨
      ∃ t ∈ targets current.digest, ¬ Advances ((runs ⟨home, t.ring⟩).h barrier).primary
        ((runs ⟨home, t.ring⟩).h observed).secondary) :
    ¬ (Archive.Ready current work ∧ Confirmed floor runs home (targets work.observed.digest) barrier observed) := by
  rintro ⟨⟨same, _, past, covered⟩, regional⟩
  rcases unpaid with members | digest | deadline | early | ⟨db, member, missing⟩ | ⟨t, member, lag⟩
  · exact members (congrArg Archive.Cohort.members same)
  · exact digest (congrArg Archive.Cohort.digest same)
  · exact deadline (congrArg Archive.Cohort.deadline same)
  · exact Nat.not_lt_of_ge past early
  · exact missing.elim (fun h => h (covered db member).1) (fun h => h (covered db member).2)
  · rw [same] at regional
    exact lag_at_barrier_refuses member lag regional

/-- Bounded completion and evidenced settlement make covered material unrecoverable. -/
theorem erasure_unrecoverable_by_physical_bound {params : Params} {env : Environment}
    (shared : Assumptions params env)
    (phase : Nat → Phase) (time : Nat → Nat) (stepBudget : Nat)
    (steps : ∀ step, tick (phase step) (phase (step + 1)))
    (offers : ∀ step, phase step ≠ .complete → ∃ next, step < next ∧
      time next ≤ time step + stepBudget ∧ Progress (phase (next - 1)) (phase next))
    {start physicalBound observedAt : Nat} (fitsBound : rank (phase start) * stepBudget ≤ physicalBound)
    (afterDeadline : time start + physicalBound ≤ observedAt)
    {Material : Type} (inventory : Erase.Physical.Inventory Material env.DataKey) (tainted : Material → Prop)
    (plan : Erase.Receipts.ErasureReceipt env.DataKey) (settled : Nat → env.DataKey → Bool)
    (published : ∀ step, phase step = .complete → ∃ issued,
      Erase.Receipts.issue_receipt plan (settled step) = some issued)
    (settlementEvidence : ∀ step, phase step = .complete → ∀ key ∈ plan.destroyed, settled step key = true →
      ∃ destroyedAt ≤ time step, env.keys.destroyed destroyedAt key)
    (scopeComplete : ∀ material key, tainted material → inventory.wraps material key → key ∈ plan.destroyed)
    (drained : ∀ material, tainted material → ¬ inventory.plaintext material)
    (name : Material) (erased : tainted name) :
    ¬ (inventory.plaintext name ∨
      (inventory.stored name ∧ ∃ key, inventory.wraps name key ∧ env.keys.readable observedAt key)) := by
  obtain ⟨step, _, completed, onTime⟩ :=
    erasure_completes_within_scheduled_budget phase time stepBudget steps offers start
  obtain ⟨issued, receipt⟩ := published step completed
  apply shared.settled_erasure_receipt_precludes_recovery observedAt receipt scopeComplete _ drained erased
  intro key plannedKey settledKey
  obtain ⟨destroyedAt, destroyedBeforeReceipt, recorded⟩ := settlementEvidence step completed key plannedKey settledKey
  exact ⟨destroyedAt, by omega, recorded⟩

end RTDB.System.Assumptions

namespace RTDB.Reclaim.Residual

open RTDB.System
open Logkeeper.KeyHome SwapFloor

variable {floor : List UInt8 → Nat}

/-- The first exact member disposal among eligible committed entries.
The end alone loses the position at which the evidence was recorded. -/
def disposalSource (eligible : List Nat) (disposed : Nat → Nat → Option Nat) (member : Nat) :=
  (eligible.filterMap fun pos => (disposed pos member).map (pos, ·)).head?

/-- Project the sources checked by the receipt, before deduplicating repeated uses. -/
def disposalPositions (own : Nat) (eligible : List Nat) (disposed : Nat → Nat → Option Nat)
    (members : List Nat) : List Nat :=
  own :: members.filterMap fun db => (disposalSource eligible disposed db).map Prod.fst

/-- One returned close, keyed by the original ring, with the times of its
subsequent confirmation. A missing close has no entry in the receipt vector. -/
structure RingVisit where
  first : Nat
  closed : Nat
  confirmed : Option (Nat × Nat)

def walkPaid (targets : List Target) (visit : Nat → Option RingVisit) : Bool :=
  let rings := (targets.map Target.ring).eraseDups
  let receipts := rings.filter fun ring => (visit ring).isSome
  decide (receipts.length = rings.length) &&
    receipts.all fun ring => ((visit ring).bind RingVisit.confirmed).isSome

/-- Only observations actually returned by the two regional operations carry
physical evidence. Enumeration and the full barrier are separate from that premise. -/
def ObservedWalk (floor : List UInt8 → Nat) (runs : Address → Run) (home : Nat) (targets : List Target)
    (barrier observed : Nat) (visit : Nat → Option RingVisit) : Prop :=
  ∀ ring v, visit ring = some v →
    Closure floor (runs ⟨home, ring⟩) (floorFor ring targets) v.first v.closed ∧
    v.closed ≤ barrier ∧ ∀ read done, v.confirmed = some (read, done) →
      barrier ≤ read ∧ Confirmation floor (runs ⟨home, ring⟩) (floorFor ring targets) v.first read done ∧
        done ≤ observed

theorem walk_confirms_registered {runs : Address → Run} {home barrier observed : Nat}
    {targets : List Target} {visit : Nat → Option RingVisit}
    (walk : ObservedWalk floor runs home targets barrier observed visit)
    (paid : walkPaid targets visit = true) :
    Confirmed floor runs home targets barrier observed := by
  intro t member
  have named : t.ring ∈ (targets.map Target.ring).eraseDups :=
    List.mem_eraseDups.mpr (List.mem_map.mpr ⟨t, member, rfl⟩)
  unfold walkPaid at paid
  obtain ⟨count, confirmed⟩ := Bool.and_eq_true_iff.mp paid
  have present := (RTDB.Reclaim.Kernel.filter_length_eq_length_iff
    (f := fun ring => (visit ring).isSome) _).mp (of_decide_eq_true count) t.ring named
  have refresh := List.all_eq_true.mp confirmed t.ring (List.mem_filter.mpr ⟨named, present⟩)
  cases h : visit t.ring with
  | none => simp [h] at present
  | some v =>
    obtain ⟨receipt, before, order⟩ := walk t.ring v h
    cases checked : v.confirmed with
    | none => simp [h, checked] at refresh
    | some times =>
      obtain ⟨read, done⟩ := times
      exact ⟨v.first, v.closed, read, done, receipt, before, order read done checked⟩

/-- A recorded RecoveryInStep for the current digest must come from the corresponding
close and confirm walk. This is a producer premise, not a bucket observation at read time. -/
theorem disposal_source_followed {eligible : List Nat} {disposed : Nat → Nat → Option Nat}
    {member pos last own : Nat} {members : List Nat} {inStep : Nat → Bool}
    {runs : Address → Run} {home : Nat} {targets : Nat → List Target}
    {barrier observed : Nat → Nat} {t : Target}
    (edited : ∀ ring, Edited floor (runs ⟨home, ring⟩))
    (used : disposalSource eligible disposed member = some (pos, last))
    (named : member ∈ members)
    (paid : (disposalPositions own eligible disposed members).all inStep = true)
    (producer : ∀ p, inStep p = true → ∃ visit,
      ObservedWalk floor runs home (targets p) (barrier p) (observed p) visit ∧
      walkPaid (targets p) visit = true)
    (registered : t ∈ targets pos) :
    disposed pos member = some last ∧
      ClosedThrough floor ((runs ⟨home, t.ring⟩).h (observed pos)).secondary (floorFor t.ring (targets pos)) := by
  have included : pos ∈ disposalPositions own eligible disposed members := by
    unfold disposalPositions
    apply List.mem_cons_of_mem
    exact List.mem_filterMap.mpr ⟨member, named, by simp [used]⟩
  unfold disposalSource at used
  obtain ⟨tail, rows⟩ := List.head?_eq_some_iff.mp used
  have found : (pos, last) ∈ eligible.filterMap (fun p => (disposed p member).map (p, ·)) := by
    rw [rows]
    exact List.mem_cons_self ..
  obtain ⟨p, _, equal⟩ := List.mem_filterMap.mp found
  cases h : disposed p member with
  | none => simp [h] at equal
  | some ending =>
    simp only [h, Option.map_some, Option.some.injEq, Prod.mk.injEq] at equal
    rcases equal with ⟨hp, he⟩
    subst p
    subst ending
    obtain ⟨_, walk, complete⟩ := producer pos (List.all_eq_true.mp paid pos included)
    have confirmed := walk_confirms_registered walk complete
    exact ⟨h, (regions_stay_closed edited confirmed registered (Nat.le_refl _)).2⟩

/-- A member end alone cannot reconstruct the positions consumed by disposal_source_followed. -/
theorem equal_member_ends_need_distinct_sources :
    let first := fun (p : Nat) (_ : Nat) => if p = 10 then some 4 else none
    let later := fun (p : Nat) (_ : Nat) => if p = 13 then some 4 else none
    disposalSource [10, 13] first 2 = some (10, 4) ∧
    disposalSource [10, 13] later 2 = some (13, 4) ∧
    (disposalPositions 10 [10, 13] first [2]).all (· == 10) = true ∧
    (disposalPositions 10 [10, 13] later [2]).all (· == 10) = false := by decide

theorem successor_disposal_cannot_replace_member :
    disposalSource [4, 8] (fun _ db => if db = 2 then some 9 else none) 1 = none := by decide

/-- A live member's image requires the same closed set and a separate
keeper lower bound. A lease is charged from its request, even if the
ciphertext or key reply is delayed. -/
theorem image_release_safe {runs : Address → Run} {home : Nat} {registered current : List Target}
    {barrier observed previous upper lower now requested startNanos useNanos rate : Nat}
    {params : Params} {env : Environment}
    (shared : Assumptions params env)
    (reader : env.Process) (lease : Units.Duration)
    (edited : ∀ ring, Edited floor (runs ⟨home, ring⟩))
    (confirmed : Confirmed floor runs home registered barrier observed)
    (sample : observed ≤ upper) (witness : lower ≤ now)
    (release : ImageRelease registered current previous upper (Assumptions.keyLeaseWait lease rate) lower)
    (before : requested ≤ observed) (covers : params.rateErrorPpm ≤ rate) (valid : rate ≤ 5000)
    (requestRead : env.clockRead reader requested) (useRead : env.clockRead reader now)
    (requestSample : env.monotonicReading reader requested = startNanos / 1000)
    (useSample : env.monotonicReading reader now = useNanos / 1000) :
    (∀ t ∈ current, ∀ base, ¬ CanLand floor t.generation base ((runs ⟨home, t.ring⟩).h now).primary) ∧
    ¬ RTDB.Serve.Lease.valid startNanos useNanos (lease.microseconds * 1000) := by
  obtain ⟨rfl, past⟩ := release
  have reached := Nat.le_trans (Nat.le_max_right _ _) past
  constructor
  · intro t member base
    have both := regions_stay_closed edited confirmed member (show observed ≤ now by omega)
    exact both.1.excludes (registered_covered member) base
  · exact Assumptions.regional_reader_expired shared reader lease before sample reached
      witness covers valid requestRead useRead requestSample useSample

end RTDB.Reclaim.Residual
