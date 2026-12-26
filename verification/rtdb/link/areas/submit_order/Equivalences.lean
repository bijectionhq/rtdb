import RTDB.Link.Generated
import RTDB.Transaction.Submission

namespace RTDB.Link.submit_order

open RTDB.Transaction

theorem link_shift_fits (held delta lower upper : Int) :
    shift_fits held delta lower upper ↔ Submission.shiftFits held delta lower upper := by
  unfold shift_fits Submission.shiftFits
  omega

theorem link_edit_width (removed : Nat) (put : Bool) :
    edit_width removed put = Submission.editWidth removed put := by
  cases put <;> simp [edit_width, Submission.editWidth]

#print axioms link_shift_fits
#print axioms link_edit_width
#print axioms Submission.coincident_shift_returns
#print axioms Submission.every_removal_precedes_the_put

theorem link_lease_fits (attached reserved : Nat) :
    lease_fits attached reserved ↔ Submission.leaseCovers attached reserved := by
  simp [lease_fits, Submission.lease_covers]

theorem link_operation_fits (bytes limit : Nat) :
    operation_fits bytes limit ↔ Submission.withinLimit bytes limit := by
  simp [operation_fits, Submission.withinLimit]

theorem link_held_through (held : Option Nat) :
    held_through held = Submission.scopePosition held := by
  cases held <;> simp [held_through, Submission.scopePosition]

theorem link_scope_admitted (width through tuples : Nat) :
    scope_admitted width through tuples ↔ Submission.scopeFrame width through tuples := by
  simp [scope_admitted, Submission.scopeFrame, and_assoc]

theorem link_open_ticket_spec (database : Bool) (sequence : Nat) (lapse : Bool) :
    open_ticket_spec database sequence lapse ↔ Submission.ticketFrame database sequence lapse := by
  simp [open_ticket_spec, Submission.ticketFrame, and_assoc]

theorem ticket_readback {Database : Type} (id : Option Database) (sequence : Nat) (atTime : Option Int) :
    open_ticket_spec id.isSome sequence atTime.isSome ↔
      ∃ owner prior instant, id = some owner ∧ sequence = Nat.succ prior ∧ atTime = some instant :=
  (link_open_ticket_spec _ _ _).trans (Submission.ticket_coordinates id sequence atTime)

theorem retry_within_reservation {attached reserved stable limit : Nat}
    (lease : lease_fits attached reserved)
    (budget : operation_fits (stable + reserved + 99) limit) :
    operation_fits (stable + attached + 99) limit :=
  (link_operation_fits _ _).mpr
    (Submission.retry_fits ((link_lease_fits _ _).mp lease) ((link_operation_fits _ _).mp budget))

theorem scope_readback (held : Option Nat) (tuples : Nat) :
    scope_admitted (if held.isSome then 32 else 0) (held_through held) tuples ↔
      (match held with
       | none => tuples = 0
       | some position => 0 < position ∧ 0 < tuples) := by
  rw [link_scope_admitted, link_held_through]
  exact Submission.scoped_submission held tuples

theorem link_binds_target (database key blinded fenced : Bool) :
    binds_target database key blinded fenced ↔ Submission.publicationTarget database key blinded fenced := by
  cases blinded <;> cases fenced <;> simp [binds_target, Submission.publicationTarget, and_assoc]

theorem link_write_lineage_spec (named primary alternative : Bool) :
    write_lineage_spec named primary alternative ↔ Submission.lineageFrame named primary alternative := by
  cases named <;> cases primary <;> cases alternative <;> simp [write_lineage_spec, Submission.lineageFrame]

theorem publication_has_no_fence_write {database key blinded named primary alternative : Bool}
    (target : binds_target database key blinded named)
    (lineage : write_lineage_spec named primary alternative) :
    primary = false ∧ alternative = false :=
  Submission.publication_excludes_both_fence_arms ((link_binds_target _ _ _ _).mp target)
    ((link_write_lineage_spec _ _ _).mp lineage)

#print axioms link_write_lineage_spec
#print axioms publication_has_no_fence_write

theorem link_has_second_arm (condition : Bool) (edits : Nat) :
    has_second_arm condition edits ↔ Submission.carriesAlternative condition edits := by
  cases condition <;> simp [has_second_arm, Submission.carriesAlternative]

theorem link_has_no_terminal (primary second : Nat) :
    has_no_terminal primary second ↔ Submission.noTerminal primary second := by
  simp [has_no_terminal, Submission.noTerminal]

theorem publication_split (left right : Bool) (a b c d : Nat) :
    (has_second_arm (left || right) (b + d) ↔ has_second_arm left b ∨ has_second_arm right d) ∧
    (has_no_terminal (a + c) (b + d) ↔ has_no_terminal a b ∧ has_no_terminal c d) := by
  simp only [link_has_second_arm, link_has_no_terminal]
  exact ⟨Submission.split_alternative left right b d, Submission.split_terminal a b c d⟩

theorem link_is_alone (operations guards : Nat) (alternative timed : Bool) :
    is_alone operations guards alternative timed ↔ Submission.isolated operations guards alternative timed := by
  cases alternative <;> cases timed <;> simp [is_alone, Submission.isolated, and_assoc]

theorem link_is_filled (entries limit : Nat) :
    is_filled entries limit ↔ Submission.filled entries limit := by
  simp [is_filled, Submission.filled]

theorem link_tells_only_its_cut (guards : Nat) (alternative : Bool) (cancelled : Nat) (erases : Bool) :
    tells_only_its_cut guards alternative cancelled erases ↔
      Submission.cutOnly guards alternative cancelled erases := by
  cases alternative <;> cases erases <;> simp [tells_only_its_cut, Submission.cutOnly, and_assoc]

theorem link_binds_later (primary alternative conditional binds : Bool) :
    binds_later primary alternative conditional binds ↔
      Submission.defersBindings primary alternative conditional binds := by
  simp [binds_later, Submission.defersBindings, and_assoc]

#print axioms link_lease_fits
#print axioms link_operation_fits
#print axioms link_held_through
#print axioms link_scope_admitted
#print axioms link_open_ticket_spec
#print axioms ticket_readback
#print axioms retry_within_reservation
#print axioms scope_readback
#print axioms link_binds_later
#print axioms Submission.a_single_arm_never_defers
#print axioms link_binds_target
#print axioms link_has_second_arm
#print axioms link_has_no_terminal
#print axioms Submission.unique_publication_target
#print axioms Submission.split_alternative
#print axioms Submission.split_terminal
#print axioms publication_split
#print axioms link_is_alone
#print axioms link_is_filled
#print axioms link_tells_only_its_cut
#print axioms Submission.maintenance_page
#print axioms Submission.no_disclosed_rows

end RTDB.Link.submit_order
