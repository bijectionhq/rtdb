import RTDB.Log.Kafka

set_option autoImplicit false
set_option warningAsError true

namespace RTDB.Log.Kafka.Controls

def admitWithoutStaleFence (fence : TermFence) (record : Record Unit) : TermFence × Verdict :=
  match record with
  | .sequenced term sequence payload => fence.admit (.sequenced (max term fence.highest) sequence payload)
  | .barrier seen => fence.admit (.barrier seen : Record Unit)

theorem admitting_old_terms_breaks_stale_never_committed :
    ¬ (∀ (fence : TermFence) (term sequence : Nat), term < fence.highest →
      (admitWithoutStaleFence fence (.sequenced term sequence ())).2 = .fenced) := by
  intro stale
  have displaced := stale ⟨2, .expecting 1⟩ 1 1 (by decide)
  contradiction

def admitAcrossGap (fence : TermFence) (record : Record Unit) : TermFence × Verdict :=
  match record, fence.position with
  | .sequenced term observed payload, .expecting expected =>
    fence.admit (.sequenced term (min observed expected) payload)
  | _, _ => fence.admit record

theorem accepting_a_sequence_gap_breaks_gap_voids_term :
    ¬ (∀ (term expected observed : Nat), expected < observed →
      (admitAcrossGap ⟨term, .expecting expected⟩ (.sequenced term observed ())).2 = .voided) := by
  intro voids
  have gap := voids 1 1 2 (by decide)
  contradiction

def admitBarrierAsClaim (fence : TermFence) (seen : Nat) : TermFence × Verdict :=
  fence.admit (.sequenced seen 0 ())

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
