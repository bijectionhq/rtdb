import RTDB.Log.Contract
import Logkeeper.Fold
import Logkeeper.Lease
import Logkeeper.Settlement
import Logkeeper.WitnessedTime
import RTDB.System.Sim.Oracle

set_option autoImplicit false
set_option linter.unusedSectionVars false

/-!
# Simulation oracles derived from the shared primitives

Each oracle is the executable side of a Logkeeper primitive's law, stated over what a host simulation
observes, and `rust/crates/host/tests/support/storage_law.rs` transliterates it, one Rust oracle per
Lean oracle with the Lean name in its `Law`:

* `settlementWatch` (`Law::Settlement`, `SettlementWatch`): every observation of a claim's line goes
  through the one retraction rule `Logkeeper.Settlement.Verdict.observe` (`logkeeper_law::observe_verdict`)
  as a reader of the line: it rises in the information order and never retracts
  (`Verdict.line_accepts_iff`, `Settlement.Writer.lines_mono`), and every revocation of a decided
  claim raises exactly one incident (`Verdict.observe_revoked_iff`, `Settlement.Writer.incident_once`);
  the incidents are the Fold of the node's served log (`rtdb_served::served::Revocations::raised`, `RTDB.Log.Served`). The oracle is itself a
  refusing state machine, so it judges a restarted run from its checkpointed state
  (`Logkeeper.Fold.machineM_checkpoint`), never from `pending`.
* `splitReads` (`Law::SplitReads`, `SplitReads`): every read of one section at one cut answers the
  same whatever its hot/cold split and before or after an offload (`split_invariant`, from
  `Logkeeper.Fold.Fold.readCut_split`; `Fold.offload_preserves`).
* `timeWatch` (`Law::WitnessedTime`, `TimeWatch`): each judgement is the shipped rule
  (`Logkeeper.WitnessedTime.canon`, `logkeeper_law::judge_witness`), `past` is true at the true
  instant it was taken (`passed_true_at_decision`), `notYet` is true of the instant the witness's
  span began (`BeforeSound`), and a `past` verdict of one accumulating witness never retracts
  (`passed_run_monotone`). `canon_judgement_lawful` shows an honest witness never fails it.
* `leaseWatch` (`Law::Lease`, `LeaseWatch`): each holder judgement is `Logkeeper.Lease.usable` on the
  holder's witness (forgotten across a reboot, `WitnessedTime.reboot_invalidates_lease`), each end is
  the fence passed on the granter's witness (`Lease.expire`), a use precedes its fence and an end
  follows it in true time (`Lease.use_precedes_end`, `expire_true_at_decision`), no host clock
  reading decides (`WitnessedTime.host_clock_inert`, `rate_error_passes_nothing_early`,
  `slow_clock_does_not_extend_service`), a lease keeps its first fence (`Lease.renew_keeps_first`)
  and an ended lease is never usable (`Lease.ended_not_usable`). A holder on a host monotonic clock
  (the head and holder leases) is judged on its X-5 ceiling, the count inflated by the rate bound
  (`Lease.monotonic_ceiling`, `monotonic_use_precedes_end`): a slow clock or a rate error extends
  its service only through an uninflated reading, which the oracle refuses.
* `survivingPrefix` (`Law::DeclaredLoss`, `declared_loss`): a declared loss's successor serves
  exactly the acknowledged writes at or below the frontier (`Settlement.Frontier.survives_iff`), and
  the lost database answers no read once the successor has served (the drain clause).
* `reclaimed` (`Law::ReclamationLiveness`, `reclamation_liveness`): at quiescence and past every
  lease, collection reaches a pass that deletes nothing and owes nothing, so every accounted object
  no live root reaches is gone (`ReclamationProgress`; liveness under X-17 and X-20, no Lean
  theorem).
-/

namespace RTDB.System.Sim

open Logkeeper.Settlement (Verdict)
open Logkeeper.WitnessedTime (Witness canon DeadlineVerdict)

/-! ## Settlement: never retracts, one incident per revocation -/

/-- What a simulation observes of a settled claim: its verdict now, or an incident it raised. -/
inductive SettleEvent (D : Type) where
  | observe (claim : Nat) (verdict : Verdict D)
  | incident (claim : Nat)

/-- The oracle's record: each claim's verdict so far, the revocations of decided claims that owe
an incident, and the incidents raised. -/
structure SettleState (D : Type) where
  verdicts : List (Nat × Verdict D)
  owed : List Nat
  raised : List Nat

namespace SettleState

variable {D : Type} [DecidableEq D]

def init : SettleState D := ⟨[], [], []⟩

/-- A claim not yet observed is `pending`. -/
def verdictOf (s : SettleState D) (claim : Nat) : Verdict D :=
  ((s.verdicts.find? (fun entry => entry.1 == claim)).map Prod.snd).getD .pending

/-- One observation, decided by the one retraction rule as a reader of the line
(`Verdict.observe`, `Verdict.lineAccepts`): refused when it leaves the information order, and owing
one incident when it raises a decision to the top (`Step.revoked`); an incident is refused when no
such revocation owes it. -/
def step (s : SettleState D) : SettleEvent D → Option (SettleState D)
  | .observe claim verdict =>
    if Verdict.lineAccepts (Verdict.observe (s.verdictOf claim) verdict).2 then
      some { s with
        verdicts := (claim, (Verdict.observe (s.verdictOf claim) verdict).1) ::
          s.verdicts.filter (fun entry => entry.1 != claim)
        owed := if (Verdict.observe (s.verdictOf claim) verdict).2 = .revoked then claim :: s.owed
          else s.owed }
    else none
  | .incident claim =>
    if s.owed.contains claim && !s.raised.contains claim then
      some { s with owed := s.owed.erase claim, raised := claim :: s.raised }
    else none

/-- The oracle accepts an observation exactly when it rises in the information order: the step a
lawful run never takes (`Settlement.Writer.lines_mono`) is the one it refuses. -/
theorem observe_accepted_iff (s : SettleState D) (claim : Nat) (verdict : Verdict D) :
    (s.step (.observe claim verdict)).isSome = true ↔ Verdict.le (s.verdictOf claim) verdict := by
  rw [← Verdict.line_accepts_iff]
  unfold step
  by_cases h : Verdict.lineAccepts (Verdict.observe (s.verdictOf claim) verdict).2 = true <;> simp [h]

end SettleState

def settleCheck {D : Type} [DecidableEq D] (events : List (SettleEvent D)) : Bool :=
  match events.foldlM SettleState.step SettleState.init with
  | some s => s.owed.isEmpty
  | none => false

/-- Every observation rises in the order, and every owed incident was raised exactly once. -/
def SettleHolds {D : Type} [DecidableEq D] (events : List (SettleEvent D)) : Prop :=
  ∃ s, events.foldlM SettleState.step SettleState.init = some s ∧ s.owed = []

theorem settleCheck_iff {D : Type} [DecidableEq D] (events : List (SettleEvent D)) :
    settleCheck events = true ↔ SettleHolds events := by
  unfold settleCheck SettleHolds
  cases events.foldlM SettleState.step SettleState.init with
  | none => simp
  | some s => simp [List.isEmpty_iff]

def settlementWatch (D : Type) [DecidableEq D] : Oracle (List (SettleEvent D)) where
  name := .settlement
  Holds := SettleHolds
  check := settleCheck
  decides := settleCheck_iff
  antecedent := fun events => !events.isEmpty

example : settleCheck [SettleEvent.observe (D := Bool) 1 .pending, .observe 1 (.decided true),
    .observe 1 (.decided true), .observe 1 .revoked, .incident 1, .observe 1 .revoked] = true := by decide

/-- A claim revoked before any decision wrote nothing, so it owes no incident. -/
example : settleCheck [SettleEvent.observe (D := Bool) 1 .revoked] = true := by decide

theorem retracted_decision_rejected :
    settleCheck [SettleEvent.observe (D := Bool) 1 (.decided true), .observe 1 (.decided false)] = false := by
  decide

theorem decision_back_to_pending_rejected :
    settleCheck [SettleEvent.observe (D := Bool) 1 (.decided true), .observe 1 .pending] = false := by
  decide

theorem silent_revocation_rejected :
    settleCheck [SettleEvent.observe (D := Bool) 1 (.decided true), .observe 1 .revoked] = false := by
  decide

theorem second_incident_rejected :
    settleCheck [SettleEvent.observe (D := Bool) 1 (.decided true), .observe 1 .revoked,
      .incident 1, .incident 1] = false := by
  decide

theorem incident_without_revocation_rejected :
    settleCheck [SettleEvent.observe (D := Bool) 1 (.decided true), .incident 1] = false := by
  decide

/-- `NC-TWO-DECIDERS`, `NC-SP3-TWOLIVE`: two deciders (two live incarnations) write two different
decisions on one claim; the rule classifies it `contradicted` and the watch refuses it. -/
theorem two_deciders_rejected :
    settleCheck [SettleEvent.observe (D := Nat) 1 (.decided 3), .observe 1 (.decided 4)] = false := by
  decide

/-- `NC-L13`: a duplicated deadline act re-settles a written record with another decision. The same
decision again is lawful (duplicate-safe). -/
theorem duplicated_act_rewrites_rejected :
    settleCheck [SettleEvent.observe (D := Nat) 7 (.decided 1), .observe 7 (.decided 1)] = true ∧
    settleCheck [SettleEvent.observe (D := Nat) 7 (.decided 1), .observe 7 (.decided 2)] = false := by
  decide

/-! ## Fold: a read does not depend on its split -/

/-- Two hot/cold splits of one section read the same at every cut: both are the section's read
(`Logkeeper.Fold.Fold.readCut_split`). Offload is one such re-split. -/
theorem split_invariant {E M : Type} (F : Logkeeper.Fold.Fold E M) (comm : F.Commutes) (at_ : E → Nat)
    (c : Nat) {s hot₁ cold₁ hot₂ cold₂ : List E}
    (split₁ : s.Perm (hot₁ ++ cold₁)) (split₂ : s.Perm (hot₂ ++ cold₂)) :
    F.op (F.readCut at_ c hot₁) (F.readCut at_ c cold₁) =
      F.op (F.readCut at_ c hot₂) (F.readCut at_ c cold₂) := by
  rw [← F.readCut_split comm at_ c split₁, ← F.readCut_split comm at_ c split₂]

/-- One read the simulation took: the section and cut it read, the split it read through (hot,
after graduation, after offload, after restart), and its answer. -/
structure SplitRead (K M : Type) where
  section_ : K
  cut : Nat
  split : String
  answer : M

def SplitAgrees {K M : Type} (reads : List (SplitRead K M)) : Prop :=
  ∀ a ∈ reads, ∀ b ∈ reads, a.section_ = b.section_ → a.cut = b.cut → a.answer = b.answer

def splitReads (K M : Type) [DecidableEq K] [DecidableEq M] : Oracle (List (SplitRead K M)) where
  name := .fold
  Holds := SplitAgrees
  check := fun reads => reads.all fun a => reads.all fun b =>
    decide (a.section_ = b.section_ → a.cut = b.cut → a.answer = b.answer)
  decides := by
    intro reads
    simp only [SplitAgrees, List.all_eq_true, decide_eq_true_eq]
  antecedent := fun reads => !reads.isEmpty

example : (splitReads Nat Int).check [⟨1, 5, "hot", 15⟩, ⟨1, 5, "offloaded", 15⟩, ⟨1, 4, "hot", 10⟩] = true := by
  decide

theorem split_disagreement_rejected :
    (splitReads Nat Int).check [⟨1, 5, "hot", 15⟩, ⟨1, 5, "offloaded", 14⟩] = false := by
  decide

/-! ## Witnessed time: sound against true time, `past` never retracts -/

/-- One deadline judgement: the accumulating witness (`holder`) it read, its bounds, the verdict
taken, the true instant the witness's earliest round began, and the true instant of the verdict.
A deadline armed from a stamp (`Logkeeper.WitnessedTime.Stamp.assign`, `logkeeper_law::stamp`)
carries its `origin`: the true instant the stamp's witness span began and the length armed after
the stamp. -/
structure TimeJudgement where
  holder : Nat
  deadline : Int
  floor : Option Int
  ceiling : Option Int
  verdict : DeadlineVerdict
  begun : Int
  decidedAt : Int
  origin : Option (Int × Nat)

/-- A deadline armed `n` after a stamp of a span begun at `b` is passed no earlier than `b + n` in
true time (`Logkeeper.WitnessedTime.Stamp.cutoff_not_early`). -/
def TimeJudgement.originSound (j : TimeJudgement) : Bool :=
  match j.origin with
  | some (b, n) => decide (b + (n : Int) ≤ j.decidedAt)
  | none => true

/-- The shipped rule, sound in both directions against true time, and a stamped deadline not passed
early. The last clause is the one a stamp below its witness ceiling breaks (`NC-STAMP`): the early
deadline it arms is judged `past` soundly against itself, so only the origin catches it. -/
def TimeJudgement.Lawful (j : TimeJudgement) : Prop :=
  j.verdict = canon.judge ⟨j.floor, j.ceiling⟩ j.deadline ∧
  (j.verdict = .past → j.deadline ≤ j.decidedAt) ∧
  (j.verdict = .notYet → j.begun < j.deadline) ∧
  (j.verdict = .past → j.originSound = true)

instance (j : TimeJudgement) : Decidable j.Lawful := by
  unfold TimeJudgement.Lawful
  infer_instance

/-- A `past` verdict of one witness stays `past` at every later judgement of the same deadline. -/
def PastStays : List TimeJudgement → Prop
  | [] => True
  | j :: rest =>
    (j.verdict = .past → ∀ k ∈ rest, k.holder = j.holder → k.deadline = j.deadline → k.verdict = .past) ∧
      PastStays rest

instance decPastStays : (judgements : List TimeJudgement) → Decidable (PastStays judgements)
  | [] => isTrue trivial
  | j :: rest => by
    unfold PastStays
    haveI := decPastStays rest
    infer_instance

def TimeHolds (judgements : List TimeJudgement) : Prop :=
  (∀ j ∈ judgements, j.Lawful) ∧ PastStays judgements

instance (judgements : List TimeJudgement) : Decidable (TimeHolds judgements) := by
  unfold TimeHolds
  infer_instance

def timeWatch : Oracle (List TimeJudgement) where
  name := .time
  Holds := TimeHolds
  check := fun judgements => decide (TimeHolds judgements)
  decides := by
    intro judgements
    simp only [decide_eq_true_eq]
  antecedent := fun judgements => !judgements.isEmpty

/-- An honest witness never fails the oracle's soundness clauses: a witness true of the span
`[b, e]` judges `past` only for deadlines at or before `e` and `notYet` only for deadlines after `b`
(`Logkeeper.WitnessedTime.judge_past_sound`, `judge_notYet_sound` over `canon_laws`). -/
theorem canon_judgement_lawful (w : Witness) (b e d : Int) (hb : canon.Bounds w b e) :
    (canon.judge w d = .past → d ≤ e) ∧ (canon.judge w d = .notYet → b < d) :=
  ⟨fun h => Logkeeper.WitnessedTime.judge_past_sound Logkeeper.WitnessedTime.canon_laws hb h,
   fun h => Logkeeper.WitnessedTime.judge_notYet_sound Logkeeper.WitnessedTime.canon_laws hb h⟩

private def lapse : TimeJudgement := ⟨1, 10, some 12, some 4, .past, 3, 13, none⟩

example : timeWatch.check [lapse, { lapse with floor := some 15, decidedAt := 16 }] = true := by decide

theorem early_lapse_rejected : timeWatch.check [{ lapse with decidedAt := 9 }] = false := by decide

theorem off_rule_verdict_rejected : timeWatch.check [{ lapse with verdict := .notYet }] = false := by decide

theorem retracted_lapse_rejected :
    timeWatch.check [lapse, { lapse with floor := none, ceiling := none, verdict := .undetermined }] = false := by decide

theorem early_not_yet_rejected :
    timeWatch.check [⟨1, 10, none, some 4, .notYet, 10, 11, none⟩] = false := by decide

/-- `NC-STAMP`: a stamp taken at the witness floor (2) instead of its ceiling arms `2 + 8 = 10`, which
the rule judges `past` at floor 12 and true instant 13; the stamp's span began at 6, so the cutoff
is not passed before 14. -/
theorem early_cutoff_rejected :
    timeWatch.check [⟨1, 10, some 12, some 15, .past, 11, 13, some (6, 8)⟩] = false := by decide

/-- The same deadline, armed from the ceiling-stamped origin of a span begun at 2: lawful. -/
example : timeWatch.check [⟨1, 10, some 12, some 15, .past, 11, 13, some (2, 8)⟩] = true := by decide

/-! ## Lease: a WitnessedTime fence and a Settlement end, judged against true time

The archived `Clocks` oracle judged service on a host clock reading. Its three clauses (rate error,
a reboot invalidates a lease, a slow clock does not extend service) are now `Logkeeper.WitnessedTime`
laws (section `Clocks`), and this oracle judges every lease judgement of a run against them and
against `Logkeeper.Lease`. Each judgement records the host clock reading it was taken at, which the
rule never reads: a judgement that followed the host clock instead of the witness is the fault
`NC-RATE` plants. -/

/-- Who judged: the holder (may I use it?) or the granter (has it ended?). -/
inductive LeaseSide where
  | holder
  | granter
  deriving DecidableEq, Repr

/-- One judgement of lease `lease` with fence `fence`: the witness it read, whether the judging
process rebooted since that witness, the verdict (holder: usable; granter: ended), the host clock
reading, the true instant the witness's span began and the true instant of the verdict. A
host-monotonic holder (the head and holder leases) reads no witness: its `reading` is the send's
instant `s`, the monotonic count `k` since it and the rate bound `ρ` ppm, and X-5 makes
`s + inflate k ρ` its ceiling (`Logkeeper.Lease.monotonic_ceiling`). -/
structure LeaseJudgement where
  lease : Nat
  fence : Int
  side : LeaseSide
  floor : Option Int
  ceiling : Option Int
  rebooted : Bool
  verdict : Bool
  host : Int
  begun : Int
  decidedAt : Int
  reading : Option (Int × Nat × Nat)
  deriving DecidableEq, Repr

/-- The witness the judgement may rely on: a reboot is drift (`Witness.forget`). -/
def LeaseJudgement.witness (j : LeaseJudgement) : Witness :=
  let read : Witness := match j.reading with
    | some (s, k, ρ) => ⟨none, some (s + (Logkeeper.Lease.inflate k ρ : Int))⟩
    | none => ⟨j.floor, j.ceiling⟩
  if j.rebooted then canon.forget read else read

/-- The shipped rule: the holder's half is `Lease.usable`, the end's half is the fence passed on the
witness (`Lease.expire`). The host reading is not an argument. -/
def LeaseJudgement.rule (j : LeaseJudgement) : Bool :=
  match j.side with
  | .holder => Logkeeper.Lease.usable canon j.witness (⟨j.fence, .pending⟩ : Logkeeper.Lease.Lease Unit)
  | .granter => canon.passed j.witness j.fence

/-- Lawful: the verdict is the rule's (a host-monotonic holder may refuse more: its production rule
adds the timer's precision, which only raises the ceiling), a use is judged on a span that began
before the fence, and an end is taken at or after the fence in true time. -/
def LeaseJudgement.Lawful (j : LeaseJudgement) : Prop :=
  (if j.reading.isSome = true then (j.verdict = true → j.rule = true) else j.verdict = j.rule) ∧
  (j.side = .holder → j.verdict = true → j.begun < j.fence) ∧
  (j.side = .granter → j.verdict = true → j.fence ≤ j.decidedAt)

instance (j : LeaseJudgement) : Decidable j.Lawful := by
  unfold LeaseJudgement.Lawful
  infer_instance

/-- Across a run, in order: a lease keeps its first fence (`renew_keeps_first`), and once ended it
is never judged usable again (`ended_not_usable`). -/
def LeaseOrder : List LeaseJudgement → Prop
  | [] => True
  | j :: rest =>
    (∀ k ∈ rest, k.lease = j.lease → k.fence = j.fence) ∧
    (j.side = .granter → j.verdict = true →
      ∀ k ∈ rest, k.lease = j.lease → k.side = .holder → k.verdict = false) ∧
    LeaseOrder rest

instance decLeaseOrder : (judgements : List LeaseJudgement) → Decidable (LeaseOrder judgements)
  | [] => isTrue trivial
  | j :: rest => by
    unfold LeaseOrder
    haveI := decLeaseOrder rest
    infer_instance

def LeaseHolds (judgements : List LeaseJudgement) : Prop :=
  (∀ j ∈ judgements, j.Lawful) ∧ LeaseOrder judgements

instance (judgements : List LeaseJudgement) : Decidable (LeaseHolds judgements) := by
  unfold LeaseHolds
  infer_instance

def leaseWatch : Oracle (List LeaseJudgement) where
  name := .lease
  Holds := LeaseHolds
  check := fun judgements => decide (LeaseHolds judgements)
  decides := by
    intro judgements
    simp only [decide_eq_true_eq]
  antecedent := fun judgements => !judgements.isEmpty

/-- Exclusion in true time follows from two lawful judgements of one fence: every use precedes
every end (`Logkeeper.Lease.use_precedes_end`, here over the oracle's observations). -/
theorem lawful_use_precedes_end {h g : LeaseJudgement} (hh : h.Lawful) (hg : g.Lawful)
    (hside : h.side = .holder) (gside : g.side = .granter) (fence : h.fence = g.fence)
    (used : h.verdict = true) (ended : g.verdict = true) : h.begun < g.decidedAt := by
  have h1 := hh.2.1 hside used
  have h2 := hg.2.2 gside ended
  omega

private def aUse : LeaseJudgement := ⟨1, 100, .holder, some 10, some 50, false, true, 40, 45, 51, none⟩
private def anEnd : LeaseJudgement := ⟨1, 100, .granter, some 120, some 130, false, true, 0, 125, 131, none⟩

/-- A host-monotonic holder 40 µs after its send, rate bound 50%: its X-5 ceiling is
`inflate 40 500000 = 80`, before the fence 100. -/
example : leaseWatch.check
    [{ aUse with floor := none, ceiling := none, reading := some (0, 40, 500000) }] = true := by
  decide

/-- `NC-RATE`, `NC-LEASE` (X-5): a host-monotonic holder judged its raw count (99 µs, before the fence
100) where the count inflated by the rate bound (`inflate 99 500000 = 198`) is past it: the reading
that serves late in `Logkeeper.Lease.Independence.uninflated_reading_serves_late`. -/
theorem uninflated_reading_rejected :
    leaseWatch.check
      [{ aUse with floor := none, ceiling := none, reading := some (0, 99, 500000) }] = false := by
  decide

example : leaseWatch.check [aUse, anEnd, { aUse with verdict := false, floor := some 120, ceiling := some 130 }] = true := by
  decide

/-- `NC-RATE`: the holder judged on its host clock (reading 40, before the fence) while its witness
does not admit "not yet" (ceiling 120 ≥ fence 100). -/
theorem host_clock_use_rejected :
    leaseWatch.check [{ aUse with ceiling := some 120, host := 40 }] = false := by decide

/-- `NC-RATE` (slow clock): a witness whose span began after the fence cannot extend service. -/
theorem slow_clock_extension_rejected :
    leaseWatch.check [{ aUse with ceiling := some 95, begun := 105 }] = false := by decide

/-- `NC20`: after a reboot the holder still judged the lease usable on the ceiling it held before. -/
theorem reboot_keeps_lease_rejected :
    leaseWatch.check [{ aUse with rebooted := true }] = false := by decide

/-- `NC-LEASE`, `NC-RELEASE`, `NC-L4`, `NC-ACTIVATE-UNADDRESSED-DIRECT`: the lease is used after its
end (a holder serving past the end, or an end the holder did not see). -/
theorem use_after_end_rejected :
    leaseWatch.check [anEnd, aUse] = false := by decide

/-- An end taken before the fence in true time (a granter's lying floor). -/
theorem early_end_rejected :
    leaseWatch.check [{ anEnd with decidedAt := 90 }] = false := by decide

/-- `NC-J20-REGIONAL`, `NC-SP3-RENEWREAD`: a renewal re-armed the fence instead of keeping the first. -/
theorem rearmed_lease_rejected :
    leaseWatch.check [aUse, { aUse with fence := 190 }] = false := by decide

/-! ## Declared loss: the frontier, and the drain -/

/-- What a declared loss left: the lost and successor database ids, the frontier, the writes the
lost database acknowledged (key, value, position), the rows the successor serves, and whether the
lost database answered a read after the successor served. -/
structure LossObservation where
  lost : Nat
  successor : Nat
  frontier : Nat
  acknowledged : List (Nat × Nat × Nat)
  served : List (Nat × Nat)
  lostAnsweredAfter : Bool

def LossObservation.Lawful (o : LossObservation) : Prop :=
  o.successor ≠ o.lost ∧
  (∀ w ∈ o.acknowledged, w.2.2 ≤ o.frontier → (w.1, w.2.1) ∈ o.served) ∧
  (∀ r ∈ o.served, ∃ w ∈ o.acknowledged, w.1 = r.1 ∧ w.2.1 = r.2 ∧ w.2.2 ≤ o.frontier) ∧
  o.lostAnsweredAfter = false

instance (o : LossObservation) : Decidable o.Lawful := by
  unfold LossObservation.Lawful
  infer_instance

def survivingPrefix : Oracle (List LossObservation) where
  name := .loss
  Holds := fun losses => ∀ o ∈ losses, o.Lawful
  check := fun losses => losses.all fun o => decide o.Lawful
  decides := by
    intro losses
    simp only [List.all_eq_true, decide_eq_true_eq]
  antecedent := fun losses => !losses.isEmpty

private def loss : LossObservation := ⟨1, 2, 5, [(1, 10, 3), (2, 20, 7)], [(1, 10)], false⟩

example : survivingPrefix.check [loss] = true := by decide

theorem resurrected_write_rejected : survivingPrefix.check [{ loss with served := [(1, 10), (2, 20)] }] = false := by
  decide

theorem truncated_prefix_rejected : survivingPrefix.check [{ loss with served := [] }] = false := by decide

theorem reused_id_rejected : survivingPrefix.check [{ loss with successor := 1 }] = false := by decide

theorem undrained_holder_rejected : survivingPrefix.check [{ loss with lostAnsweredAfter := true }] = false := by
  decide

/-! ## Reclamation: collection reaches quiescence -/

/-- One collection pass, at quiescence, past every lease: what it deleted and the retirement records
and orphaned uploads it still owes. -/
structure CollectionPass where
  deleted : Nat
  pending : Nat

/-- The last pass deletes nothing and owes nothing: every accounted object no live root reaches is
gone. -/
def ReclaimHolds (passes : List CollectionPass) : Prop :=
  match passes.getLast? with
  | some last => last.deleted = 0 ∧ last.pending = 0
  | none => True

def reclaimCheck (passes : List CollectionPass) : Bool :=
  match passes.getLast? with
  | some last => last.deleted == 0 && last.pending == 0
  | none => true

theorem reclaimCheck_iff (passes : List CollectionPass) : reclaimCheck passes = true ↔ ReclaimHolds passes := by
  unfold reclaimCheck ReclaimHolds
  cases passes.getLast? with
  | none => simp
  | some last => simp

def reclaimed : Oracle (List CollectionPass) where
  name := .reclamation
  Holds := ReclaimHolds
  check := reclaimCheck
  decides := reclaimCheck_iff
  antecedent := fun passes => !passes.isEmpty

example : reclaimCheck [⟨3, 1⟩, ⟨1, 0⟩, ⟨0, 0⟩] = true := by decide

theorem garbage_kept_rejected : reclaimCheck [⟨3, 1⟩, ⟨0, 1⟩] = false := by decide

theorem unsettled_collection_rejected : reclaimCheck [⟨3, 0⟩] = false := by decide

/-! ## Planted families: each seeded plant is rejected for every parameter

`rust/crates/host/tests/fault_sweep.rs` plants each `NC-*` fault at a step its seed draws. The
literal negative controls above fix one history; these state the rejection over every history the
plant can produce, so a seed is only a choice of parameters. Each proof reads the oracle's own
definitions (RTDB's, not a shape's): no shape is unfolded. -/

/-- `NC-STAMP`, every seed: a `past` judgement of a stamped deadline taken before true time reached
the stamp's span start plus its length is rejected, whatever the witness and the deadline. -/
theorem early_cutoff_rejected_all (j : TimeJudgement) (b : Int) (n : Nat)
    (past : j.verdict = .past) (origin : j.origin = some (b, n)) (early : j.decidedAt < b + n) :
    timeWatch.check [j] = false := by
  simp only [timeWatch, decide_eq_false_iff_not]
  intro holds
  unfold TimeHolds at holds
  have lawful : j.Lawful := holds.1 j (by simp)
  unfold TimeJudgement.Lawful at lawful
  have sound := lawful.2.2.2 past
  simp only [TimeJudgement.originSound, origin, decide_eq_true_eq] at sound
  omega

/-- `NC-LEASE`, `NC-RELEASE`, `NC-L4`, `NC-ACTIVATE-UNADDRESSED-DIRECT`, every seed: once a granter
judged a lease ended, any later holder judgement of it that uses it is rejected, whatever the
witnesses, fences and clocks. -/
theorem used_after_end_rejected_all {g h : LeaseJudgement} (gside : g.side = .granter)
    (ended : g.verdict = true) (hside : h.side = .holder) (used : h.verdict = true)
    (same : h.lease = g.lease) : leaseWatch.check [g, h] = false := by
  simp only [leaseWatch, decide_eq_false_iff_not]
  intro holds
  unfold LeaseHolds at holds
  have order := holds.2
  simp only [LeaseOrder] at order
  have unused := order.2.1 gside ended h (by simp) same hside
  rw [used] at unused
  exact Bool.noConfusion unused

/-- `NC-PARKTRIM`, `NC-SP4-EARLYACK`, every seed: a successor that does not serve one acknowledged
write at or below the frontier is rejected. -/
theorem truncated_prefix_rejected_all (o : LossObservation) (w : Nat × Nat × Nat)
    (acked : w ∈ o.acknowledged) (below : w.2.2 ≤ o.frontier) (missing : (w.1, w.2.1) ∉ o.served) :
    survivingPrefix.check [o] = false := by
  simp only [survivingPrefix, List.all_cons, List.all_nil, Bool.and_true, decide_eq_false_iff_not]
  intro lawful
  unfold LossObservation.Lawful at lawful
  exact missing (lawful.2.1 w acked below)

/-- `NC-SP4-LAZYEXTEND`, every seed: a successor that serves a row no write at or below the
frontier wrote is rejected. -/
theorem resurrected_write_rejected_all (o : LossObservation) (r : Nat × Nat) (served : r ∈ o.served)
    (unwritten : ∀ w ∈ o.acknowledged, w.1 = r.1 → w.2.1 = r.2 → o.frontier < w.2.2) :
    survivingPrefix.check [o] = false := by
  simp only [survivingPrefix, List.all_cons, List.all_nil, Bool.and_true, decide_eq_false_iff_not]
  intro lawful
  unfold LossObservation.Lawful at lawful
  obtain ⟨w, acked, key, value, below⟩ := lawful.2.2.1 r served
  have above := unwritten w acked key value
  omega

/-- `NC-FORGET`, every seed: a lost database that answers once its successor served is rejected. -/
theorem forgotten_loss_rejected_all (o : LossObservation) (answered : o.lostAnsweredAfter = true) :
    survivingPrefix.check [o] = false := by
  simp only [survivingPrefix, List.all_cons, List.all_nil, Bool.and_true, decide_eq_false_iff_not]
  intro lawful
  unfold LossObservation.Lawful at lawful
  rw [answered] at lawful
  exact Bool.noConfusion lawful.2.2.2

/-- `NC-OVERWRITE`, `NC-OBJ-FAKE`, `NC-FLOOR`, `NC-WALK`, `NC-PUBLISH`, every seed: two reads of one
section at one cut that answer differently are rejected, whichever split each read through. -/
theorem split_disagreement_rejected_all {K M : Type} [DecidableEq K] [DecidableEq M]
    (a b : SplitRead K M) (section_ : a.section_ = b.section_) (cut : a.cut = b.cut)
    (differs : a.answer ≠ b.answer) : (splitReads K M).check [a, b] = false := by
  apply Bool.eq_false_iff.mpr
  intro checked
  have agrees : SplitAgrees [a, b] := ((splitReads K M).decides [a, b]).mp checked
  unfold SplitAgrees at agrees
  exact differs (agrees a (by simp) b (by simp) section_ cut)

end RTDB.System.Sim
