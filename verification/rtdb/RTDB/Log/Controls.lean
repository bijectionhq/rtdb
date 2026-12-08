import RTDB.Log.Kafka

set_option autoImplicit false
set_option warningAsError true

namespace RTDB.Log.Kafka.Controls

def admitWithoutStaleFence (fence : TermFence) (record : Record Unit) : TermFence × Verdict :=
  match record with
  | .sequenced term sequence payload => fence.admitRecord (.sequenced (max term fence.highest) sequence payload)
  | .barrier seen => fence.admitRecord (.barrier seen : Record Unit)

theorem admitting_old_terms_breaks_stale_never_committed :
    ¬ (∀ (fence : TermFence) (term sequence : Nat), term < fence.highest →
      (admitWithoutStaleFence fence (.sequenced term sequence ())).2 = .fenced) := by
  intro stale
  have displaced := stale ⟨2, .expecting 1⟩ 1 1 (by decide)
  contradiction

def admitAcrossGap (fence : TermFence) (record : Record Unit) : TermFence × Verdict :=
  match record, fence.position with
  | .sequenced term observed payload, .expecting expected =>
    fence.admitRecord (.sequenced term (min observed expected) payload)
  | _, _ => fence.admitRecord record

theorem accepting_a_sequence_gap_breaks_gap_voids_term :
    ¬ (∀ (term expected observed : Nat), expected < observed →
      (admitAcrossGap ⟨term, .expecting expected⟩ (.sequenced term observed ())).2 = .voided) := by
  intro voids
  have gap := voids 1 1 2 (by decide)
  contradiction

private def resumeVoidedTerm (fence : TermFence) (record : Record Unit) : TermFence × Verdict :=
  match record, fence.position with
  | .sequenced _ sequence _, .voided =>
    { fence with position := .expecting sequence }.admitRecord record
  | _, _ => fence.admitRecord record

theorem reopening_a_voided_term_can_commit_a_late_record :
    ¬ (∀ (term expected observed late : Nat), expected < observed →
      let afterGap := (TermFence.admitRecord ⟨term, .expecting expected⟩ (.sequenced term observed ())).1
      let record : Record Unit := .sequenced term late ()
      record.project (resumeVoidedTerm afterGap record).2 = none) := by
  intro inert
  have late := inert 1 1 2 1 (by decide)
  contradiction

private def discardHigherClaim (fence : TermFence) (term : Nat) : TermFence × Verdict :=
  if fence.highest < term then (fence, .discarded)
  else fence.admitRecord (.sequenced term 0 ())

theorem discarding_a_higher_claim_breaks_claim_opens_term :
    ¬ (∀ (fence : TermFence) (term : Nat), fence.highest < term →
      discardHigherClaim fence term = (⟨term, .expecting 1⟩, .apply)) := by
  intro opens
  have claim := opens ⟨1, .voided⟩ 2 (by decide)
  contradiction

theorem bypassing_fencing_breaks_ack_survives_claim :
    ¬ (∀ (fence : TermFence) (term oldTerm sequence : Nat) (intervening : List (Record Unit)),
      fence.highest < term → oldTerm < term →
      let opened := (fence.admitRecord (.sequenced term 0 ())).1
      let current := foldFence opened intervening
      (admitWithoutStaleFence current (.sequenced oldTerm sequence ())).2 = .fenced) := by
  intro fenced
  have late := fenced TermFence.initial 2 1 1 [.barrier 3] (by decide) (by decide)
  contradiction

def admitBarrierAsClaim (fence : TermFence) (seen : Nat) : TermFence × Verdict :=
  fence.admitRecord (.sequenced seen 0 ())

theorem a_sequenced_barrier_can_displace_the_writer :
    ¬ (∀ (fence : TermFence) (seenTerm : Nat),
      admitBarrierAsClaim fence seenTerm = (fence, .discarded)) := by
  intro inert
  have displacement := inert ⟨1, .expecting 2⟩ 2
  contradiction

theorem a_cached_high_water_mark_can_miss_an_acknowledgement :
    ¬ (∀ (cached atInvocation : List (Record Unit)) (acknowledged : Nat),
      cached <+: atInvocation → acknowledged ≤ atInvocation.length → acknowledged ≤ cached.length) := by
  intro fresh
  have missed := fresh [] [.sequenced 1 0 ()] 1 (by simp) (by decide)
  exact (by decide : ¬ 1 ≤ ([] : List (Record Unit)).length) missed

end RTDB.Log.Kafka.Controls
