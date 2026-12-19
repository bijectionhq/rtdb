import Logkeeper.Fold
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

* `settlementWatch` (`Law::Settlement`, `SettlementWatch`): every claim's observed verdict rises in
  the information order `Logkeeper.Settlement.Verdict.le` and never retracts
  (`Settlement.Writer.lines_mono`, `Settlement.Append.settle_mono`), and every revocation of a decided
  claim raises exactly one incident (`Settlement.Writer.incident_once`). The oracle is itself a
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
open Logkeeper.WitnessedTime (Witness canon)
open Logkeeper.DurableTime (DeadlineVerdict)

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

/-- A decided claim raised to the top owes one incident. -/
def raises : Verdict D → Verdict D → Bool
  | .decided _, .revoked => true
  | _, _ => false

/-- One observation, refused when it leaves the information order or raises an incident that no
revocation owes. -/
def step (s : SettleState D) : SettleEvent D → Option (SettleState D)
  | .observe claim verdict =>
    if Verdict.leb (s.verdictOf claim) verdict then
      some { s with
        verdicts := (claim, verdict) :: s.verdicts.filter (fun entry => entry.1 != claim)
        owed := if raises (s.verdictOf claim) verdict then claim :: s.owed else s.owed }
    else none
  | .incident claim =>
    if s.owed.contains claim && !s.raised.contains claim then
      some { s with owed := s.owed.erase claim, raised := claim :: s.raised }
    else none

/-- The oracle accepts an observation exactly when it rises in the information order: the step a
lawful run never takes (`Settlement.Writer.lines_mono`) is the one it refuses. -/
theorem observe_accepted_iff (s : SettleState D) (claim : Nat) (verdict : Verdict D) :
    (s.step (.observe claim verdict)).isSome = true ↔ Verdict.le (s.verdictOf claim) verdict := by
  unfold step Verdict.le
  by_cases h : Verdict.leb (s.verdictOf claim) verdict = true <;> simp [h]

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
taken, the true instant the witness's earliest round began, and the true instant of the verdict. -/
structure TimeJudgement where
  holder : Nat
  deadline : Int
  floor : Option Int
  ceiling : Option Int
  verdict : DeadlineVerdict
  begun : Int
  decidedAt : Int

/-- The shipped rule, sound in both directions against true time. -/
def TimeJudgement.Lawful (j : TimeJudgement) : Prop :=
  j.verdict = canon.judge ⟨j.floor, j.ceiling⟩ j.deadline ∧
  (j.verdict = .past → j.deadline ≤ j.decidedAt) ∧
  (j.verdict = .notYet → j.begun < j.deadline)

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

private def lapse : TimeJudgement := ⟨1, 10, some 12, some 4, .past, 3, 13⟩

example : timeWatch.check [lapse, { lapse with floor := some 15, decidedAt := 16 }] = true := by decide

theorem early_lapse_rejected : timeWatch.check [{ lapse with decidedAt := 9 }] = false := by decide

theorem off_rule_verdict_rejected : timeWatch.check [{ lapse with verdict := .notYet }] = false := by decide

theorem retracted_lapse_rejected :
    timeWatch.check [lapse, { lapse with floor := none, ceiling := none, verdict := .undetermined }] = false := by decide

theorem early_not_yet_rejected :
    timeWatch.check [⟨1, 10, none, some 4, .notYet, 10, 11⟩] = false := by decide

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

end RTDB.System.Sim
