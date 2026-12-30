import RTDB.Link.Generated
import RTDB.Transaction.StoredWords

namespace RTDB.Link.stored_words

open RTDB.Transaction

theorem link_compare_tag (code : Int) (isEq isNe isLt isLe isGt isGe : Bool) :
    compare_tag code isEq isNe isLt isLe isGt isGe ↔ StoredWords.compareTag code isEq isNe isLt isLe isGt isGe := by
  simp only [compare_tag, StoredWords.compareTag, iff_comm]

theorem link_side_tag (code : Int) (isAfter isThrough : Bool) :
    side_tag code isAfter isThrough ↔ StoredWords.sideTag code isAfter isThrough := by
  simp only [side_tag, StoredWords.sideTag, iff_comm]

theorem link_overflow_tag (code : Int) (isRefuse isClamp : Bool) :
    overflow_tag code isRefuse isClamp ↔ StoredWords.overflowTag code isRefuse isClamp := by
  simp only [overflow_tag, StoredWords.overflowTag, iff_comm]

theorem link_expiry_tag (code : Int) (isDrop isFold : Bool) :
    expiry_tag code isDrop isFold ↔ StoredWords.expiryTag code isDrop isFold := by
  simp only [expiry_tag, StoredWords.expiryTag, iff_comm]

theorem link_time_unit_tag (code : Int) (isSecond isMillisecond isMicrosecond isNanosecond : Bool) :
    time_unit_tag code isSecond isMillisecond isMicrosecond isNanosecond ↔ StoredWords.timeUnitTag code isSecond isMillisecond isMicrosecond isNanosecond := by
  simp only [time_unit_tag, StoredWords.timeUnitTag, iff_comm]

theorem link_version_fields (stamp : Int) (position ordinal : Nat) (time : Option Int) (written index : Option Nat) :
    version_fields stamp position ordinal time written index ↔ StoredWords.versionFields stamp position ordinal time written index := by
  simp [version_fields, StoredWords.versionFields, and_assoc]

#print axioms link_compare_tag
#print axioms link_side_tag
#print axioms link_overflow_tag
#print axioms link_expiry_tag
#print axioms link_time_unit_tag
#print axioms link_version_fields

end RTDB.Link.stored_words
