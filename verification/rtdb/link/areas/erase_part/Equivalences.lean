import RTDB.Link.Generated
import RTDB.Erase.PartRead

namespace RTDB.Link.erase_part

open RTDB.Erase

theorem link_history_limit_spec (changed : Bool) (probe full : Nat) :
    history_limit_spec changed probe full = PartRead.historyLimit changed probe full := by
  cases changed <;> simp [history_limit_spec, PartRead.historyLimit]

theorem link_may_limit_history_spec (changed : Bool) :
    may_limit_history_spec changed ↔ PartRead.mayLimitHistory changed := by
  cases changed <;> simp [may_limit_history_spec, PartRead.mayLimitHistory]

theorem link_row_complete_spec (named loaded beyond : Nat) :
    row_complete_spec named loaded beyond ↔ PartRead.rowComplete named loaded beyond := by
  simp [row_complete_spec, PartRead.rowComplete]

theorem link_remove_posting_spec (remaining : Option Bool) :
    remove_posting_spec remaining ↔ PartRead.removePosting remaining := by
  cases remaining with
  | none => simp [remove_posting_spec, PartRead.removePosting]
  | some carried => cases carried <;> simp [remove_posting_spec, PartRead.removePosting]

theorem link_dropped_with_index (defined indexDropped : Bool) :
    dropped_with_index defined indexDropped ↔ PartRead.droppedWithIndex defined indexDropped := by
  cases defined <;> cases indexDropped <;> simp [dropped_with_index, PartRead.droppedWithIndex]

theorem link_expiry_source_spec {Event : Type} [Nonempty Event]
    (expires : Bool) (missing : Nat) (ended : Option Event) :
    expiry_source_spec expires missing ended = PartRead.expirySource expires missing ended := by
  cases expires <;> simp [expiry_source_spec, PartRead.expirySource]

theorem link_count_debt_spec (missing erased : Nat) :
    count_debt_spec missing erased ↔ PartRead.countDebt missing erased := by
  simp [count_debt_spec, PartRead.countDebt]

#print axioms PartRead.a_prior_put_keeps_its_origin
#print axioms link_dropped_with_index
#print axioms link_expiry_source_spec
#print axioms link_count_debt_spec
#print axioms PartRead.a_posting_has_one_route
#print axioms PartRead.damage_precludes_an_expiry_source
#print axioms PartRead.a_fold_uses_the_ended_event

#print axioms PartRead.held_image_provenance
#print axioms PartRead.later_units_keep_the_match
#print axioms PartRead.inherited_sample_keeps_its_writer
#print axioms link_remove_posting_spec
#print axioms link_history_limit_spec
#print axioms PartRead.a_short_read_requires_an_unchanged_row
#print axioms link_may_limit_history_spec
#print axioms link_row_complete_spec

end RTDB.Link.erase_part
