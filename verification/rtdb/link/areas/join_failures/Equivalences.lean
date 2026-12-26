import RTDB.Link.Generated
import RTDB.Query.Failures

namespace RTDB.Link.join_failures

open RTDB.Query

theorem link_failed_row {E : Type} [Nonempty E] (row : Nat) (failure : Option E) :
    failed_row row failure = Failures.failedRow row failure := by
  cases failure <;> rfl

theorem link_nonempty (rows : Nat) :
    nonempty rows ↔ Failures.crossWitness rows = true := by
  simp [nonempty, Failures.crossWitness]

theorem link_retry_key_rows (fallible localError : Bool) :
    retry_key_rows fallible localError ↔ Failures.retryKeyRows fallible localError = true := by
  simp [retry_key_rows, Failures.retryKeyRows]

theorem link_need_beside_keys_residual (left right : Bool) (comparisons keys : Nat) :
    need_beside_keys_residual left right comparisons keys ↔
      Failures.needResidual left right comparisons keys = true := by
  simp [need_beside_keys_residual, Failures.needResidual]

theorem link_reads_probe_alone (anti kept : Bool) :
    reads_probe_alone anti kept ↔ Failures.readsProbeAlone anti kept = true := by
  cases anti <;> cases kept <;>
    simp [reads_probe_alone, Failures.readsProbeAlone, OuterJoin.keepsMember, OuterJoin.extendsProbe]

theorem link_probe_error_ignored_on_empty_build (rows : Nat) (alone : Bool) :
    probe_error_ignored_on_empty_build rows alone ↔ Failures.ignoresProbeError rows alone = true := by
  cases alone <;> simp [probe_error_ignored_on_empty_build, Failures.ignoresProbeError]

#print axioms link_failed_row
#print axioms link_nonempty
#print axioms link_retry_key_rows
#print axioms link_need_beside_keys_residual
#print axioms link_reads_probe_alone
#print axioms link_probe_error_ignored_on_empty_build

end RTDB.Link.join_failures
