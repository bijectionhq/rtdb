import RTDB.Link.Generated
import RTDB.Writer.RecordShape

namespace RTDB.Link.record_shape

open RTDB.Writer

theorem link_no_units_spec (count : Option Nat) :
    no_units_spec count ↔ RecordShape.noUnits count := by
  cases count <;> simp [no_units_spec, RecordShape.noUnits]

theorem link_put_units_spec (count : Option Nat) (receipt posts : Bool) :
    put_units_spec count receipt posts ↔ RecordShape.putUnits count receipt posts := by
  cases count <;> cases receipt <;> cases posts <;> simp [put_units_spec, RecordShape.putUnits, RecordShape.noUnits]

theorem link_delete_units_spec (count : Nat) (posts : Bool) :
    delete_units_spec count posts ↔ RecordShape.deleteUnits count posts := by
  cases posts <;> simp [delete_units_spec, RecordShape.deleteUnits]

theorem link_fresh_mint_spec (replayed refused : Bool) (prior : Nat) :
    fresh_mint_spec replayed refused prior ↔ RecordShape.freshMint replayed refused prior := by
  cases replayed <;> cases refused <;> simp [fresh_mint_spec, RecordShape.freshMint]

theorem link_mint_header_spec (refused : Bool) (position database founder : Nat) (stamped ordered : Bool) :
    mint_header_spec refused position database founder stamped ordered ↔
      RecordShape.mintHeader refused position database founder stamped ordered := by
  cases refused <;> cases stamped <;> cases ordered <;> simp [mint_header_spec, RecordShape.mintHeader, and_assoc]

theorem link_mint_member_spec (sameFounder sameBasis : Bool) (minted committed expiry common : Int) (written : Bool) :
    mint_member_spec sameFounder sameBasis minted committed expiry common written ↔
      RecordShape.mintMember sameFounder sameBasis minted committed expiry common written := by
  cases sameFounder <;> cases sameBasis <;> cases written <;>
    simp [mint_member_spec, RecordShape.mintMember] <;> omega

theorem link_text_section_allowed_spec (sameCut admitted : Bool) :
    text_section_allowed_spec sameCut admitted ↔ RecordShape.textSection sameCut admitted := by
  cases sameCut <;> cases admitted <;> simp [text_section_allowed_spec, RecordShape.textSection]

theorem link_text_erase_allowed_spec (erases sameCut admitted covered : Bool) :
    text_erase_allowed_spec erases sameCut admitted covered ↔ RecordShape.correction erases sameCut admitted covered := by
  simp [text_erase_allowed_spec, link_text_section_allowed_spec, RecordShape.correction, and_comm, and_left_comm, and_assoc]

theorem link_addresses_match_spec (position version database owner : Nat) :
    addresses_match_spec position version database owner ↔ RecordShape.addresses position version database owner := by
  simp [addresses_match_spec, RecordShape.addresses, and_comm]

#print axioms link_no_units_spec
#print axioms link_put_units_spec
#print axioms link_delete_units_spec
#print axioms link_fresh_mint_spec
#print axioms link_mint_header_spec
#print axioms link_mint_member_spec
#print axioms link_text_section_allowed_spec
#print axioms link_text_erase_allowed_spec
#print axioms link_addresses_match_spec

end RTDB.Link.record_shape
