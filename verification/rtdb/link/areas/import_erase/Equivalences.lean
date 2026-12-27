import RTDB.Link.Generated
import RTDB.Writer.ImportErase

namespace RTDB.Link.import_erase

open RTDB.Writer

theorem link_inherited (resolves : Nat) (continuation : Bool) :
    inherited resolves continuation ↔ ImportErase.inherited resolves continuation := by
  simp [inherited, ImportErase.inherited, or_comm, Nat.pos_iff_ne_zero]

theorem link_search_spec (own : Bool) (units : Nat) :
    search_spec own units ↔ ImportErase.search own units := by
  simp [search_spec, ImportErase.search, Nat.pos_iff_ne_zero]

theorem link_issuer_spec (source issuer : Nat) :
    issuer_spec source issuer ↔ ImportErase.sameIssuer source issuer := by
  simp [issuer_spec, ImportErase.sameIssuer, eq_comm]

theorem link_position_spec (erase position : Nat) :
    position_spec erase position ↔ ImportErase.samePosition erase position := by
  simp [position_spec, ImportErase.samePosition, eq_comm]

theorem link_identifies (source position : Bool) :
    identifies source position ↔ ImportErase.identifies source position := by
  simp [identifies, ImportErase.identifies]

theorem link_complete_spec (missing : Option Nat) :
    complete_spec missing ↔ ImportErase.complete missing := by
  cases missing <;> simp [complete_spec, ImportErase.complete]

theorem link_admitted (own found : Bool) :
    admitted own found ↔ ImportErase.accept own found := by
  cases own <;> simp [admitted, ImportErase.accept]

theorem link_image_source_spec (bound : Bool) (actual : Nat) (source : Nat) (replacement : Nat) :
    image_source_spec bound actual source replacement ↔ ImportErase.imageSource bound actual source replacement := by
  simp [image_source_spec, ImportErase.imageSource, and_assoc]

theorem link_image_base_spec (root : Bool) (lsn : Nat) (position : Nat) (database : Bool) (version : Bool) (time : Bool) :
    image_base_spec root lsn position database version time ↔ ImportErase.imageBase root lsn position database version time := by
  simp [image_base_spec, ImportErase.imageBase, and_assoc]

theorem link_retry_birth_spec (matching : Bool) (empty : Bool) :
    retry_birth_spec matching empty ↔ ImportErase.retryBirth matching empty := by
  simp [retry_birth_spec, ImportErase.retryBirth]

theorem link_suffix_record_spec (actual : Nat) (recorded : Nat) (prior : Int) (current : Int) :
    suffix_record_spec actual recorded prior current ↔ ImportErase.suffixRecord actual recorded prior current := by
  simp [suffix_record_spec, ImportErase.suffixRecord]

theorem link_reaches_image_spec (version : Bool) (time : Bool) (head : Nat) (position : Nat) :
    reaches_image_spec version time head position ↔ ImportErase.reachesImage version time head position := by
  simp [reaches_image_spec, ImportErase.reachesImage, and_assoc]

theorem link_fold_within_spec (version : Nat) (time : Int) (cap : Nat) (limit : Int) :
    fold_within_spec version time cap limit ↔ ImportErase.foldWithin version time cap limit := by
  simp [fold_within_spec, ImportErase.foldWithin]

#print axioms link_image_source_spec
#print axioms link_image_base_spec
#print axioms link_retry_birth_spec
#print axioms link_suffix_record_spec
#print axioms link_reaches_image_spec
#print axioms link_fold_within_spec
#print axioms ImportErase.replacement_is_distinct
#print axioms ImportErase.base_and_suffix
#print axioms ImportErase.exact_replacement
#print axioms link_inherited
#print axioms link_search_spec
#print axioms link_issuer_spec
#print axioms link_position_spec
#print axioms link_identifies
#print axioms link_complete_spec
#print axioms link_admitted
#print axioms ImportErase.independent_erase
#print axioms ImportErase.matching_closure
#print axioms ImportErase.own_erase_needs_a_nonempty_search
#print axioms ImportErase.inherited_erase_needs_no_search

end RTDB.Link.import_erase
