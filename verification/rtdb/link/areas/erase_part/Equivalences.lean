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

theorem link_put_definition_spec {D : Type} [Nonempty D] (old : Bool) (defined : Option D) :
    put_definition_spec old defined = PartRead.putDefinition old defined := by
  cases old <;> simp [put_definition_spec, PartRead.putDefinition]

theorem link_carrier_origin_spec (put : Option (Option Nat)) (version : Nat) :
    carrier_origin_spec put version = PartRead.carrierOrigin put version := by
  cases put with
  | none => rfl
  | some written => cases written <;> rfl

#print axioms link_put_definition_spec
#print axioms link_carrier_origin_spec
#print axioms PartRead.a_prior_put_keeps_its_origin
#print axioms link_dropped_with_index
#print axioms link_expiry_source_spec
#print axioms link_count_debt_spec
#print axioms PartRead.a_posting_has_one_route
#print axioms PartRead.damage_precludes_an_expiry_source
#print axioms PartRead.a_fold_uses_the_ended_event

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
