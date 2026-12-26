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
