import RTDB.Link.Generated
import RTDB.Core.KeyedEdits

namespace RTDB.Link.keyed_edits

open RTDB.Core

theorem link_edited_member (same prior removing : Bool) :
    edited_member same prior removing ↔ KeyedEdits.member same prior removing := by
  cases same <;> cases prior <;> cases removing <;> simp [edited_member, KeyedEdits.member]

theorem link_membership_transition (prior removing changed current : Bool) :
    membership_transition prior removing changed current ↔
      KeyedEdits.transition prior removing changed current := by
  cases prior <;> cases removing <;> cases changed <;> cases current <;>
    simp [membership_transition, KeyedEdits.transition, KeyedEdits.changes]

theorem link_displacement_changed {T : Type} [Nonempty T] (item : Option T) (removing : Bool) :
    displacement_changed item removing ↔ KeyedEdits.displacement item removing := by
  cases item <;> cases removing <;>
    simp [displacement_changed, KeyedEdits.displacement, KeyedEdits.changes]

theorem link_lookup (row : Nat × Nat) (key : Nat) :
    lookup row key = KeyedEdits.readRow row key := by
  simp [lookup, KeyedEdits.readRow, KeyedEdits.value, eq_comm]

theorem link_replacement (key : Nat) (written : Option Nat) :
    replacement key written = KeyedEdits.writeRow key written := by
  cases written <;> simp [replacement, KeyedEdits.writeRow]

theorem link_in_range (key : Nat) (lower upper : Option Nat) :
    in_range key lower upper ↔ KeyedEdits.inRange key lower upper := by
  cases lower <;> cases upper <;> simp [in_range, KeyedEdits.inRange]

theorem link_passes_filter (payload : Nat) (oddOnly : Bool) :
    passes_filter payload oddOnly ↔ KeyedEdits.accepts payload oddOnly := by
  cases oddOnly <;> simp [passes_filter, KeyedEdits.accepts]

theorem link_retain_other (existing removed : Nat) :
    retain_other existing removed ↔ KeyedEdits.survives existing removed := by
  simp [retain_other, KeyedEdits.survives]

theorem link_candidate (row : Nat × Nat) (lower upper : Option Nat) (oddOnly : Bool) :
    candidate row lower upper oddOnly ↔ KeyedEdits.eligible row lower upper oddOnly := by
  cases lower <;> cases upper <;> cases oddOnly <;>
    simp [candidate, eligible, KeyedEdits.eligible, KeyedEdits.inRange, KeyedEdits.accepts, and_assoc]

theorem link_insert_if_absent (held : Option Nat) (next : Nat) :
    insert_if_absent held next = KeyedEdits.insertProposal held next := by
  cases held <;> simp [insert_if_absent, KeyedEdits.insertProposal]

theorem link_membership_changes (prior removing : Bool) :
    membership_changes prior removing ↔ KeyedEdits.changes prior removing := by
  cases prior <;> cases removing <;> simp [membership_changes, KeyedEdits.changes]

theorem link_value_after (probe key : Nat) (prior written : Option Nat) :
    value_after probe key prior written = KeyedEdits.value probe key prior written := by
  by_cases same : probe = key <;> simp [value_after, KeyedEdits.value, same]

theorem link_member_after (probe key : Nat) (prior removing : Bool) :
    member_after probe key prior removing ↔ KeyedEdits.memberAt probe key prior removing := by
  by_cases same : probe = key <;> cases removing <;>
    simp [member_after, KeyedEdits.memberAt, KeyedEdits.member, same]

theorem link_agrees_replace (prior displaced current : Option Nat) (written : Nat) :
    agrees_replace prior displaced current written ↔
      KeyedEdits.replacementAgrees prior displaced current written := by
  simp [agrees_replace, KeyedEdits.replacementAgrees]

theorem link_agrees_membership (prior removing changed current : Bool) :
    agrees_membership prior removing changed current ↔
      KeyedEdits.transition prior removing changed current := by
  cases prior <;> cases removing <;> cases changed <;> cases current <;>
    simp [agrees_membership, KeyedEdits.transition, KeyedEdits.changes]

theorem link_repeated_member (duplicate present empty : Bool) :
    repeated_member duplicate present empty ↔ KeyedEdits.repeated duplicate present empty := by
  simp [repeated_member, KeyedEdits.repeated, and_assoc]

theorem link_last_member_removed (removed present empty : Bool) :
    last_member_removed removed present empty ↔ KeyedEdits.lastRemoval removed present empty := by
  simp [last_member_removed, KeyedEdits.lastRemoval, and_assoc]

theorem link_group_insert (wasEmpty displaced : Bool) (size : Nat) (empty : Bool) :
    group_insert wasEmpty displaced size empty ↔ KeyedEdits.firstInsertion wasEmpty displaced size empty := by
  simp [group_insert, KeyedEdits.firstInsertion, and_assoc]

/-- The list oracle sees the same set transition as the generic collection contract. -/
theorem oracle_matches_contract (prior removing changed current : Bool) :
    agrees_membership prior removing changed current ↔
      membership_transition prior removing changed current :=
  (link_agrees_membership prior removing changed current).trans
    (link_membership_transition prior removing changed current).symm

theorem indexed_write (probe key : Nat) (prior written : Option Nat) :
    (value_after probe key prior written).isSome = true ↔
      member_after probe key prior.isSome written.isNone := by
  rw [link_value_after, link_member_after, KeyedEdits.index_tracks_write]

#print axioms link_edited_member
#print axioms link_membership_transition
#print axioms link_displacement_changed
#print axioms link_lookup
#print axioms link_replacement
#print axioms link_in_range
#print axioms link_passes_filter
#print axioms link_retain_other
#print axioms link_candidate
#print axioms link_insert_if_absent
#print axioms link_membership_changes
#print axioms link_value_after
#print axioms link_member_after
#print axioms link_agrees_replace
#print axioms link_agrees_membership
#print axioms link_repeated_member
#print axioms link_last_member_removed
#print axioms link_group_insert
#print axioms oracle_matches_contract
#print axioms indexed_write

end RTDB.Link.keyed_edits
