import RTDB.Link.Generated
import RTDB.Writer.Suspension
import RTDB.Writer.SuspensionKind

/-! `writer/src/pipeline/grant/scope_step.rs` `clears` and `judged`, the contracts of `admits` and `scope_verdict` in Verus
area `scope_verdict`, are Lean `SuspensionKind.admits` and, at the epoch in force, `Suspension.scopeDecision`. `covered`, the contract of
`grant_covers`, is when `SuspensionKind.grantedKind` answers a kind. Lean models
no other epoch: Rust refuses it as stale. -/

namespace RTDB.Link.scope_verdict

open RTDB.Writer

def admissionOf (suspended : Bool) : SuspensionKind.Admission := if suspended then .suspended else .serving

theorem link_clears (suspended : Bool) (kind : SuspensionKind.Kind) :
    clears suspended (decide (kind = .erasure)) ↔ SuspensionKind.admits (admissionOf suspended) kind = true := by
  cases suspended <;> cases kind <;> simp [clears, admissionOf, SuspensionKind.admits]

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

theorem link_needs_scan (coveredPos through : Nat) :
    needs_scan coveredPos through ↔ Suspension.needsScan coveredPos through := by
  simp [needs_scan, Suspension.needsScan]

theorem link_reads_all (read ending : Nat) :
    reads_all read ending ↔ Suspension.readsAll read ending := by
  simp [reads_all, Suspension.readsAll]

#print axioms link_needs_scan
#print axioms link_reads_all
#print axioms link_clears
#print axioms link_covered
#print axioms link_judged

end RTDB.Link.scope_verdict
