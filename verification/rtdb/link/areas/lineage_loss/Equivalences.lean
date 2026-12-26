import RTDB.Link.Generated
import RTDB.Writer.LineageLoss

namespace RTDB.Link.lineage_loss

open RTDB.Writer

theorem link_resolved_mark_spec {T : Type} [Nonempty T] (reading : Option (T × Bool)) :
    resolved_mark_spec reading = LineageLoss.resolved reading := by
  cases reading with
  | none => rfl
  | some pair =>
    obtain ⟨mark, owes⟩ := pair
    cases owes <;> rfl

theorem link_after_models_spec {T E : Type} [Nonempty T] [Nonempty E]
    (prefix : T) (changed : Except E Bool) :
    after_models_spec prefix changed = LineageLoss.afterModels prefix changed := by
  cases changed with
  | error => rfl
  | ok wrote => cases wrote <;> rfl

#print axioms link_resolved_mark_spec
#print axioms link_after_models_spec
#print axioms LineageLoss.record_requires_same_resolved_capture
#print axioms LineageLoss.failed_model_erase_refuses_record
#print axioms LineageLoss.covers_every_inherited_deadline

theorem link_earliest (held : Option Int) (next : Int) :
    earliest held next = LineageLoss.deadline held next := by
  cases held with
  | none => rfl
  | some old =>
    simp only [earliest, LineageLoss.deadline]
    split <;> omega

theorem link_loses_counts_spec (gone unread : Nat) :
    loses_counts_spec gone unread ↔ LineageLoss.countLoss gone unread := by
  simp [loses_counts_spec, LineageLoss.countLoss, Nat.pos_iff_ne_zero]

theorem link_overflows_spec (unread : Nat) :
    overflows_spec unread ↔ LineageLoss.overflow unread := by
  simp [overflows_spec, LineageLoss.overflow, Nat.pos_iff_ne_zero]

theorem link_retry_prefix_spec {T : Type} [Nonempty T] (shorter : Option T) (unread : Nat) :
    retry_prefix_spec shorter unread = LineageLoss.retry shorter unread := by
  by_cases empty : unread = 0 <;>
    simp [retry_prefix_spec, overflows_spec, LineageLoss.retry, Nat.pos_iff_ne_zero, empty]

theorem link_erased_after_spec (erased position : Nat) :
    erased_after_spec erased position ↔ LineageLoss.afterCut erased position := by
  simp [erased_after_spec, LineageLoss.afterCut]

theorem link_warn_table_spec (forgotten : Bool) (erased : Option Nat) (position : Nat) :
    warn_table_spec forgotten erased position ↔ LineageLoss.warn forgotten erased position := by
  cases erased <;> simp [warn_table_spec, link_erased_after_spec, LineageLoss.warn]

#print axioms link_earliest
#print axioms link_loses_counts_spec
#print axioms link_overflows_spec
#print axioms link_retry_prefix_spec
#print axioms link_erased_after_spec
#print axioms link_warn_table_spec
#print axioms LineageLoss.deadline_bounds_both
#print axioms LineageLoss.retry_keeps_exact_prefix
#print axioms LineageLoss.settled_loss
#print axioms LineageLoss.retired_warns_all
#print axioms LineageLoss.surviving_series_warns_exactly_after_cut

end RTDB.Link.lineage_loss
