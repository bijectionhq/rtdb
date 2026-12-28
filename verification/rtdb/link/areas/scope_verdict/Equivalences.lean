import RTDB.Link.Generated
import RTDB.Writer.Suspension
import RTDB.Writer.SuspensionKind

/-! `writer/src/pipeline/grant/scope_step.rs` `clears` and `judged`, the contracts of `admits` and `scope_verdict` in Verus
area `scope_verdict`, are Lean `SuspensionKind.admits` and, at the epoch in force, `Suspension.scopeDecision`. `covered`, the contract of
`grant_covers`, is when `SuspensionKind.grantedKind` answers a kind.
`snapshot_read` also compares the caller's epoch to the head, including a stale request. -/

namespace RTDB.Link.scope_verdict

open RTDB.Writer

def admissionOf (suspended : Bool) : SuspensionKind.Admission := if suspended then .suspended else .serving

theorem link_sole_submit (t : SuspensionKind.Transact) :
    (sole_submit t.submit.isSome t.otherwiseEmpty ∧
      ∀ s, t.submit = some s → s.ErasesOnly) ↔ SuspensionKind.transactKind t = .erasure := by
  rw [SuspensionKind.the_erasure_kind_is_one_erase_only_submit]
  rcases t with ⟨_ | s, o⟩ <;> simp [sole_submit]

theorem link_clears (suspended : Bool) (kind : SuspensionKind.Kind) :
    clears suspended (decide (kind = .erasure)) ↔ SuspensionKind.admits (admissionOf suspended) kind = true := by
  cases suspended <;> cases kind <;> simp [clears, admissionOf, SuspensionKind.admits]

def changeOf : SuspensionKind.RouterChange → ChangeKind
  | .stage => .Stage
  | .activate => .Activate
  | .taint => .Taint
  | .retire => .Retire

theorem link_tag (change : SuspensionKind.RouterChange) :
    tag (changeOf change) = SuspensionKind.routerTag change := by
  cases change <;> rfl

theorem link_router_erases_spec (change : SuspensionKind.RouterChange) :
    router_erases_spec (changeOf change) ↔ SuspensionKind.routerKind change = .erasure := by
  cases change <;> simp [changeOf, router_erases_spec, SuspensionKind.routerKind]

theorem suspended_router_admission (change : SuspensionKind.RouterChange) :
    router_erases_spec (changeOf change) ↔ tag (changeOf change) = 2 ∨ tag (changeOf change) = 3 := by
  rw [link_router_erases_spec, link_tag, ← SuspensionKind.suspended_router_tags,
    SuspensionKind.a_suspension_admits_exactly_the_erasure_kind]

/-- `granted_kind` refuses what the grant does not cover and otherwise answers the transaction's own kind. -/
theorem link_covered (t : SuspensionKind.Transact) (native erases : Bool) :
    covered (SuspensionKind.usesErasure t native) erases ↔
      SuspensionKind.grantedKind t native erases = some (SuspensionKind.transactKind t) := by
  cases uses : SuspensionKind.usesErasure t native <;> cases erases <;>
    simp [covered, SuspensionKind.grantedKind, uses]

def verdictOf : Suspension.ScopeDecision → ScopeVerdict
  | .allowed => .Admitted
  | .suspended => .Suspended
  | .gone => .Retired

theorem link_judged (record : Suspension.Record) (epoch : Nat) (live : 0 < epoch) :
    judged epoch epoch record.retiredThrough record.blocksCommits false =
      verdictOf (Suspension.scopeDecision record (some epoch)) := by
  have set : epoch ≠ 0 := by omega
  unfold judged Suspension.scopeDecision
  by_cases gone : epoch ≤ record.retiredThrough
  · have some_retired : record.retiredThrough ≠ 0 := by omega
    simp [gone, some_retired, verdictOf]
  · cases blocks : record.blocksCommits <;> simp [gone, set, clears, verdictOf]

/-- The bridge checks the caller's epoch after rejecting quarantine and resumption.
Even an exact match cannot authorize a read when the head has no writer. -/
theorem standing_reader_verdict (record : Suspension.Record) (named current : Nat) :
    judged named current record.retiredThrough record.blocksCommits false = .Admitted ↔
      named = current ∧ Suspension.scopeDecision record (some current) = .allowed := by
  by_cases same : named = current
  · subst named
    by_cases live : 0 < current
    · rw [link_judged record current live]
      cases Suspension.scopeDecision record (some current) <;> simp [verdictOf]
    · have zero : current = 0 := by omega
      by_cases retired : record.retiredThrough = 0 <;>
        simp [zero, judged, Suspension.scopeDecision, retired]
  · by_cases gone : named ≤ record.retiredThrough <;>
      by_cases zero : record.retiredThrough = 0 <;> simp [judged, same, gone, zero]

theorem link_pool_applies (namedPool : Option Bool) :
    pool_applies namedPool ↔ Suspension.PoolAllowed namedPool := by
  cases namedPool with
  | none => simp [pool_applies, Suspension.PoolAllowed]
  | some same => cases same <;> simp [pool_applies, Suspension.PoolAllowed]

theorem link_unfenced (ownedFence : Option Bool) :
    unfenced ownedFence ↔ Suspension.LiveSeat ownedFence := by
  cases ownedFence with
  | none => simp [unfenced, Suspension.LiveSeat]
  | some fenced => cases fenced <;> simp [unfenced, Suspension.LiveSeat]

theorem link_requested_epoch (named : Option Nat) (current : Nat) :
    requested_epoch named current = Suspension.requestedEpoch named current := by
  cases named <;> simp [requested_epoch, Suspension.requestedEpoch]

theorem snapshot_read (record : Suspension.Record) (pool ownedFence : Option Bool)
    (named : Option Nat) (current : Nat) (live : 0 < current) :
    (pool_applies pool ∧ unfenced ownedFence ∧
      judged (requested_epoch named current) current record.retiredThrough record.blocksCommits false = .Admitted)
      ↔ Suspension.ScopedRead record pool ownedFence named current := by
  unfold Suspension.ScopedRead
  rw [link_pool_applies, link_unfenced, link_requested_epoch]
  by_cases same : Suspension.requestedEpoch named current = current
  · rw [same, link_judged record current live]
    cases Suspension.scopeDecision record (some current) <;> simp [verdictOf]
  · by_cases gone : Suspension.requestedEpoch named current ≤ record.retiredThrough <;>
      by_cases zero : record.retiredThrough = 0 <;> simp [judged, same, gone, zero]

theorem link_needs_scan (coveredPos through : Nat) :
    needs_scan coveredPos through ↔ Suspension.needsScan coveredPos through := by
  simp [needs_scan, Suspension.needsScan]

theorem link_reads_all (read ending : Nat) :
    reads_all read ending ↔ Suspension.readsAll read ending := by
  simp [reads_all, Suspension.readsAll]

#print axioms link_pool_applies
#print axioms link_unfenced
#print axioms link_requested_epoch
#print axioms snapshot_read
#print axioms link_needs_scan
#print axioms link_reads_all
#print axioms link_clears
#print axioms link_tag
#print axioms link_router_erases_spec
#print axioms suspended_router_admission
#print axioms SuspensionKind.a_router_retry_preserves_admission
#print axioms link_covered
#print axioms link_judged
#print axioms standing_reader_verdict

end RTDB.Link.scope_verdict
