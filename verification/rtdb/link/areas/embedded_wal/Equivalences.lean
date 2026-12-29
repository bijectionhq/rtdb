import RTDB.Link.Generated
import RTDB.Erase.Physical
import RTDB.Recovery.EmbeddedWal

namespace RTDB.Link.embedded_wal

open RTDB.Recovery

theorem link_at_head_spec (recorded head : Nat) :
    at_head_spec recorded head ↔ EmbeddedWal.atHead recorded head := by
  simp [at_head_spec, EmbeddedWal.atHead]

theorem link_activation_due_spec (pending redefined : Bool) :
    activation_due_spec pending redefined ↔ EmbeddedWal.activationDue pending redefined := by
  cases pending <;> cases redefined <;> simp [activation_due_spec, EmbeddedWal.activationDue]

theorem link_carries_erase (position floor units : Nat) :
    carries_erase position floor units ↔ EmbeddedWal.carriesErase position floor units := by
  simp [carries_erase, EmbeddedWal.carriesErase]

theorem link_index_candidate_spec {α : Type} [Nonempty α] (reached : Option α) (position floor : Nat) :
    index_candidate_spec reached position floor = EmbeddedWal.indexCandidate reached position floor := by
  simp [index_candidate_spec, EmbeddedWal.indexCandidate]

theorem link_omit_index_entry_spec (survives : Option Bool) :
    omit_index_entry_spec survives ↔ EmbeddedWal.omitIndexEntry survives := by
  simp [omit_index_entry_spec, EmbeddedWal.omitIndexEntry]

theorem link_erase_outstanding (position floor : Nat) :
    erase_outstanding position floor ↔ EmbeddedWal.eraseOutstanding position floor := by
  simp [erase_outstanding, EmbeddedWal.eraseOutstanding]

theorem link_supports_destruction (attested durable : Bool) :
    supports_destruction attested durable ↔ RTDB.Erase.Physical.destructionCertificate attested durable := by
  simp [supports_destruction, RTDB.Erase.Physical.destructionCertificate]

theorem link_removal_time (memory barrier : Int) :
    some (removal_time memory barrier) = RTDB.Erase.Physical.localSettlement memory (some barrier) := by
  change some (removal_time memory barrier) = some (if memory < barrier then barrier else memory)
  apply congrArg some
  unfold removal_time
  split <;> split <;> omega

theorem link_clock_witness (lower ordered : Option Int) :
    clock_witness lower ordered = EmbeddedWal.clockWitness lower ordered := by
  cases lower <;> rfl

theorem link_later_time (prior : Option Int) (offered : Int) :
    later_time prior offered = EmbeddedWal.laterTime prior offered := by
  cases prior with
  | none => rfl
  | some held =>
    simp only [later_time, EmbeddedWal.laterTime]
    split <;> omega

theorem link_advances_clock (prior : Option Int) (offered : Int) :
    advances_clock prior offered ↔ EmbeddedWal.advancesClock prior offered := by
  cases prior <;> simp [advances_clock, EmbeddedWal.advancesClock]

theorem link_clock_move_spec (prior : Option Int) (offered : Int) :
    clock_move_spec prior offered = EmbeddedWal.clockRecord prior offered := by
  cases prior <;> rfl

#print axioms link_at_head_spec
#print axioms link_activation_due_spec
#print axioms EmbeddedWal.activation_survives_publish
#print axioms link_carries_erase
#print axioms link_index_candidate_spec
#print axioms link_omit_index_entry_spec
#print axioms EmbeddedWal.index_omission_exact
#print axioms EmbeddedWal.erase_after_advance
#print axioms EmbeddedWal.settled_erase_at_floor
#print axioms link_erase_outstanding
#print axioms link_supports_destruction
#print axioms link_removal_time
#print axioms link_clock_witness
#print axioms link_later_time
#print axioms link_advances_clock
#print axioms link_clock_move_spec
#print axioms EmbeddedWal.checkpoint_finishes_erase
#print axioms RTDB.Erase.Physical.destruction_requires_durable_settlement
#print axioms EmbeddedWal.physical_witness_after_order
#print axioms EmbeddedWal.logical_witness_at_empty_order
#print axioms EmbeddedWal.folded_clock_refuses_older

end RTDB.Link.embedded_wal
