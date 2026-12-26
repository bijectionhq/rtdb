import RTDB.Link.Generated
import RTDB.Erase.PartRead

namespace RTDB.Link.erase_part

open RTDB.Erase

theorem link_image_required_spec (copies hold : Bool) :
    image_required_spec copies hold ↔ PartRead.imageRequired copies hold := by
  cases copies <;> cases hold <;> simp [image_required_spec, PartRead.imageRequired]

theorem link_may_limit_history_spec (changed system : Bool) :
    may_limit_history_spec changed system ↔ PartRead.mayLimitHistory changed system := by
  cases changed <;> cases system <;> simp [may_limit_history_spec, PartRead.mayLimitHistory]

theorem link_row_complete_spec (named loaded beyond : Nat) :
    row_complete_spec named loaded beyond ↔ PartRead.rowComplete named loaded beyond := by
  simp [row_complete_spec, PartRead.rowComplete]

theorem link_remove_posting_spec (remaining : Option Bool) :
    remove_posting_spec remaining ↔ PartRead.removePosting remaining := by
  cases remaining with
  | none => simp [remove_posting_spec, PartRead.removePosting]
  | some carried => cases carried <;> simp [remove_posting_spec, PartRead.removePosting]

theorem link_primary_table (hold system bound : Bool) :
    primary_table hold system bound ↔ PartRead.primaryTable hold system bound := by
  cases hold <;> cases system <;> cases bound <;> simp [primary_table, PartRead.primaryTable]

theorem link_active_branch_spec (dropped : Bool) :
    active_branch_spec dropped ↔ PartRead.liveBranch dropped := by
  cases dropped <;> simp [active_branch_spec, PartRead.liveBranch]

theorem link_active_generation_spec (branch : Option (Nat × Bool)) :
    active_generation_spec branch = PartRead.generationOf branch := by
  cases branch with
  | none => rfl
  | some row =>
    obtain ⟨g, d⟩ := row
    cases d <;> simp [active_generation_spec, active_branch_spec, PartRead.generationOf]

theorem link_attached_spec (prior hit : Bool) :
    attached_spec prior hit ↔ PartRead.hasHit prior hit := by
  cases prior <;> cases hit <;> simp [attached_spec, PartRead.hasHit]

theorem link_image_source_spec {B K : Type} [Nonempty B] [Nonempty K]
    (basis : Option B) (key : Option K) :
    image_source_spec basis key = PartRead.imageSource basis key := by
  cases basis <;> cases key <;> rfl

theorem link_sample_writer_spec (ancestor : Option (Vector UInt8 16)) (head : Vector UInt8 16) :
    sample_writer_spec ancestor head = PartRead.sampleWriter ancestor head := by
  cases ancestor <;> rfl

#print axioms link_primary_table
#print axioms link_active_branch_spec
#print axioms link_active_generation_spec
#print axioms link_attached_spec
#print axioms link_image_source_spec
#print axioms link_sample_writer_spec
#print axioms PartRead.held_image_provenance
#print axioms PartRead.later_units_keep_the_match
#print axioms PartRead.inherited_sample_keeps_its_writer
#print axioms link_remove_posting_spec
#print axioms link_image_required_spec
#print axioms link_may_limit_history_spec
#print axioms link_row_complete_spec

end RTDB.Link.erase_part
