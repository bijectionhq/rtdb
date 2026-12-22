import RTDB.Core.Fold
import RTDB.Link.Generated
import RTDB.Log.Port
import RTDB.Read.Ack
import RTDB.Recovery.Cover
import RTDB.Recovery.Readiness
import RTDB.Recovery.Tail
import RTDB.System.Multi.PublicationStep
import RTDB.System.Multi.NativeOpening
import Logkeeper.Fold

namespace RTDB.Link.fold

open RTDB.Log.Retained in
theorem link_retained_span (pass : Pass) (start : Nat) (newest : Option Nat) :
    retained_span pass start newest = span pass start newest := by
  cases pass <;> cases newest <;> rfl

open RTDB.Log.Retained in
theorem link_retained_next (pass : Pass) (start last : Nat) (head newest : Option Nat) :
    retained_next pass start last head newest = advance pass start last head newest := by
  cases head with
  | none =>
    by_cases same : last + 1 = start
    · subst start
      cases pass <;> cases newest <;> simp [retained_next, advance, span] <;> split <;> rfl
    · have diff : (last : Int) + 1 ≠ (start : Int) := by omega
      simp [retained_next, advance, diff, same]
  | some seen =>
    have bad : ∀ n : Nat, (start = 0 ∨ start > last ∨ last ≠ n ∨ seen < last) ↔
        ¬ (0 < start ∧ start ≤ last ∧ last = n ∧ last ≤ seen) := by
      intro n
      omega
    cases pass <;> cases newest <;>
      simp only [retained_next, advance, promise, or_assoc, bad, ite_not, Option.getD, Nat.not_lt_zero, ↓reduceIte]

open RTDB.Log.Retained in
theorem link_retained_retry (pass : Pass) (last target trimmed : Nat) (head : Option Nat) :
    retained_retry pass last target trimmed head = retry pass last target trimmed head := by
  have gate : (trimmed : Int) - 1 ≤ (target : Int) ↔ trimmed ≤ target + 1 := by omega
  have passed : (last : Int) + 1 < (trimmed : Int) ↔ last + 1 < trimmed := by omega
  unfold retained_retry retry
  simp only [gate, passed]
  split
  · cases pass <;> cases head <;> simp [Nat.max_def] <;> split <;> split <;> omega
  · rfl

theorem link_may_acknowledge (position durable applied : Nat) (readback : Bool) :
    may_acknowledge position durable applied readback ↔
      RTDB.Read.Ack.mayAcknowledge position durable applied readback = true := by
  simp [may_acknowledge, RTDB.Read.Ack.mayAcknowledge, and_assoc]


def tagReadiness : RTDB.Recovery.Readiness.Verdict → Nat
  | .regressed => 0
  | .writable _ => 1
  | .fresh _ => 2
  | .replaying _ _ => 3
  | .atCut _ => 4

theorem link_readiness_code
    (cut head : Nat) (linearizable : Bool) (sealedMine : Option Nat) (target : Nat) (writer : Bool) :
    readiness_code cut head linearizable sealedMine target writer =
      tagReadiness (RTDB.Recovery.Readiness.readiness cut head linearizable sealedMine target writer) := by
  simp [readiness_code, RTDB.Recovery.Readiness.readiness, tagReadiness]
  split <;> (try split) <;> (try split) <;> (try split) <;> simp_all

theorem link_advances_coordinate_order (previousTime nextTime : Int) (previousOrd nextOrd : Nat) :
    advances_coordinate_order previousTime previousOrd nextTime nextOrd ↔
      RTDB.Core.Intake.admissible (fun _ => some ⟨previousTime, previousOrd⟩)
        ⟨.source, ⟨nextTime, nextOrd⟩⟩ = true := by
  change advances_coordinate_order previousTime previousOrd nextTime nextOrd ↔
    decide (previousTime < nextTime ∨ (previousTime = nextTime ∧ previousOrd < nextOrd)) = true
  simp [advances_coordinate_order]

theorem link_next_ordinal (time : Int) (ordinal : Nat) :
    next_ordinal ordinal = (RTDB.Core.Intake.resumePoint (fun _ => some ⟨time, ordinal⟩)).bind
      (fun resume => if resume.ord < 2 ^ 64 then some resume.ord else none) := by
  change next_ordinal ordinal = if ordinal + 1 < 2 ^ 64 then some (ordinal + 1) else none
  have fits (before : ordinal < 18446744073709551615) : ordinal + 1 < 2 ^ 64 := by omega
  unfold next_ordinal
  by_cases before : ordinal < 18446744073709551615
  · have cast : (↑(ordinal + 1 : Nat) : Int) = (ordinal : Int) + 1 := by omega
    rw [ite_eq_left before, ite_eq_left (fits before), ← cast, clipUnsigned_nat 64 (ordinal + 1) (fits before)]
  · have exhausted : ¬ ordinal + 1 < 2 ^ 64 := by omega
    rw [ite_eq_right before, ite_eq_right exhausted]

/-! The replay reader of `rtdb-log` `segment_log::replay_order` against the
fold law's reader (`Logkeeper.Fold`). Inputs are `u64`, hence the bounds. -/

theorem link_following (head : Nat) :
    following head = Logkeeper.Fold.Fold.following head := by
  unfold following Logkeeper.Fold.Fold.following
  have cast : ((head : Int) + 1) = ((head + 1 : Nat) : Int) := by omega
  rw [cast]
  split
  · rw [clipUnsigned_nat 64 _ (by omega)]
  · rfl

theorem link_resume (applied target : Nat) (recorded : Bool) (bounded : target < 2 ^ 64) :
    resume applied target recorded = RTDB.Recovery.Tail.resume applied target recorded := by
  unfold resume RTDB.Recovery.Tail.resume
  split
  · rfl
  split
  · rfl
  by_cases same : applied = target
  · simp [same]
  · have cast : ((applied : Int) + 1) = ((applied + 1 : Nat) : Int) := by omega
    rw [ite_eq_right same, ite_eq_right (Ne.symm same), cast, clipUnsigned_nat 64 _ (by omega)]

theorem link_anchor_matches (applied position : Nat) (digest : Option Bool)
    (heldEpoch readEpoch : Nat) (record sections : Bool) :
    anchor_matches applied position digest heldEpoch readEpoch record sections ↔
      RTDB.Recovery.Tail.anchorMatches applied position digest heldEpoch readEpoch record sections = true := by
  rw [RTDB.Recovery.Tail.anchor_matches_iff]
  have same : (position = applied) ↔ applied = position := eq_comm
  cases digest <;> simp [anchor_matches, and_assoc, same]

theorem link_publication_positioned (applied through frontier : Nat) (cut : Option Nat) :
    publication_positioned applied through frontier cut ↔
      RTDB.System.Multi.PublicationStep.positioned applied through frontier cut = true := by
  cases cut <;> simp [publication_positioned, RTDB.System.Multi.PublicationStep.positioned] <;> omega

theorem link_publication_on_stream (through applied frontier : Nat) (version : Option Nat) :
    publication_on_stream through applied frontier version ↔
      RTDB.System.Multi.NativeOpening.onStream through applied frontier version = true := by
  cases version <;> simp [publication_on_stream, RTDB.System.Multi.NativeOpening.onStream]

theorem link_publication_facts_admit (positioned rowsLive conflicting renamesDirty chainMatches timeMatches : Bool) :
    publication_facts_admit positioned rowsLive conflicting renamesDirty chainMatches timeMatches ↔
      RTDB.System.Multi.PublicationStep.factsAdmit positioned rowsLive conflicting renamesDirty chainMatches
        timeMatches = true := by
  cases positioned <;> cases rowsLive <;> cases conflicting <;> cases renamesDirty <;> cases chainMatches <;>
    cases timeMatches <;> simp [publication_facts_admit, RTDB.System.Multi.PublicationStep.factsAdmit]

theorem link_publication_lease_within (lease floor : Int) :
    publication_lease_within lease floor ↔ RTDB.System.Multi.PublicationStep.leaseWithin lease floor = true := by
  simp [publication_lease_within, RTDB.System.Multi.PublicationStep.leaseWithin]

theorem link_admits_checkpoint (predecessor through : Nat) :
    admits_checkpoint predecessor through ↔
      RTDB.Recovery.Cover.admitsCheckpoint predecessor through = true := by
  simp [admits_checkpoint, RTDB.Recovery.Cover.admitsCheckpoint]

theorem link_admits_entry (next position currentEpoch entryEpoch : Nat) :
    admits_entry next position currentEpoch entryEpoch ↔
      Logkeeper.Fold.Fold.admits next position currentEpoch entryEpoch = true := by
  simp [admits_entry, Logkeeper.Fold.Fold.admits]

theorem link_admits_page_position (floor pageHead target expected position : Nat) :
    admits_page_position floor pageHead target expected position ↔
      Logkeeper.Fold.Fold.admitsPagePosition floor pageHead target expected position = true := by
  simp [admits_page_position, Logkeeper.Fold.Fold.admitsPagePosition, and_assoc]

theorem link_page_limit (expected target capacity : Nat) (fits : capacity < 2 ^ 64) :
    page_limit expected target capacity = RTDB.Recovery.Tail.pageLimit expected target capacity := by
  unfold page_limit RTDB.Recovery.Tail.pageLimit
  split
  · omega
  · split
    · have cast : (target : Int) - expected + 1 = ((target + 1 - expected : Nat) : Int) := by omega
      rw [cast, clipUnsigned_nat 64 _ (by omega)]
      omega
    · omega

theorem link_page_start (floor head expected : Nat) (probe active empty : Bool) :
    page_start floor head expected probe active empty =
      RTDB.Log.Page.start floor head expected (probe && active) empty := by
  have malformed : ((head : Int) + 1 < (floor : Int)) ↔ head < floor - 1 := by omega
  cases empty <;> simp [page_start, RTDB.Log.Page.start, malformed]

theorem link_observed_head (previous : Option Nat) (head : Nat) :
    observed_head previous head = RTDB.Log.Page.observedHead previous head := by
  cases previous with
  | none => simp [observed_head, RTDB.Log.Page.observedHead]
  | some seen =>
    simp [observed_head, RTDB.Log.Page.observedHead]
    split <;> omega

theorem link_refusal {E : Type} [Nonempty E] (expected position : Nat) (current regressed gap : E) :
    refusal expected position current regressed gap =
      RTDB.Recovery.Tail.refusal expected position current regressed gap := by
  simp [refusal, RTDB.Recovery.Tail.refusal, gt_iff_lt]

theorem link_deliver {E : Type} [Nonempty E]
    (floor head target expected position : Nat) (payload : E) (bounded : target < 2 ^ 64) :
    deliver floor head target expected position payload =
      RTDB.Recovery.Tail.deliverRecord floor head target expected position payload := by
  unfold deliver RTDB.Recovery.Tail.deliverRecord RTDB.Recovery.Tail.refusal
  by_cases admitted : Logkeeper.Fold.Fold.admitsPagePosition floor head target expected position = true
  · rw [ite_eq_left admitted]
    obtain ⟨floor0, lo, hi, upper, same⟩ := RTDB.Recovery.Tail.admits_iff.mp admitted
    subst expected
    have safe : ¬ (floor = 0 ∨ position < floor ∨ head < position ∨ target < position) := by omega
    rw [RTDB.Recovery.Tail.afterPage_admitted upper]
    simp only [Nat.lt_irrefl, gt_iff_lt, ↓reduceIte, or_assoc, safe]
    by_cases done : position = target
    · simp [done]
    · have cast : ((position : Int) + 1) = ((position + 1 : Nat) : Int) := by omega
      simp only [done, ↓reduceIte, cast, clipUnsigned_nat 64 _ (show position + 1 < 2 ^ 64 by omega)]
  · rw [ite_eq_right admitted]
    rw [RTDB.Recovery.Tail.admits_iff] at admitted
    by_cases earlier : position < expected
    · simp [earlier]
    by_cases later : expected < position
    · simp [earlier, gt_iff_lt, later]
    have bad : ((floor = 0 ∨ position < floor) ∨ head < position) ∨ target < position := by omega
    simp [earlier, gt_iff_lt, later, bad]

theorem link_after_page (requestedFrom applied target : Nat) (bounded : target < 2 ^ 64) :
    after_page requestedFrom applied target =
      Logkeeper.Fold.Fold.afterPage requestedFrom applied target := by
  unfold after_page Logkeeper.Fold.Fold.afterPage
  have cast : ((applied : Int) + 1) = ((applied + 1 : Nat) : Int) := by omega
  rw [cast]
  split
  · rfl
  · split
    · have go : applied < target ∧ requestedFrom < applied + 1 := by omega
      simp only [go, and_self, ↓reduceIte, clipUnsigned_nat 64 _ (show applied + 1 < 2 ^ 64 by omega)]
    · have stop : ¬ (applied < target ∧ requestedFrom < applied + 1) := by omega
      simp only [stop, ↓reduceIte]

theorem link_after_trim (requestedFrom : Nat) (verify : Option Nat) (target floor : Nat) :
    after_trim requestedFrom verify target floor =
      Logkeeper.Fold.Fold.afterTrim requestedFrom verify target floor := by
  unfold after_trim Logkeeper.Fold.Fold.afterTrim
  have same : ((floor : Int) = (requestedFrom : Int) + 1) ↔ floor = requestedFrom + 1 := by omega
  have checkpoint : ((floor : Int) - 1 ≤ (target : Int)) ↔ floor - 1 ≤ target := by omega
  simp only [same, checkpoint, and_assoc]

#print axioms link_following
#print axioms link_page_limit
#print axioms link_retained_span
#print axioms link_retained_next
#print axioms link_retained_retry
#print axioms RTDB.Log.Retained.completed
#print axioms link_resume
#print axioms link_refusal
#print axioms link_deliver
#print axioms link_admits_checkpoint
#print axioms link_after_page
#print axioms link_after_trim

end RTDB.Link.fold
