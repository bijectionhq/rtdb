import RTDB.Link.Generated
import RTDB.Erase.Router

namespace RTDB.Link.router_erase

open RTDB.Erase

theorem link_unknown_place_spec (prior found lacks : Bool) :
    unknown_place_spec prior found lacks ↔ Router.unknown prior found lacks := by
  cases prior <;> cases found <;> cases lacks <;> simp [unknown_place_spec, Router.unknown]

theorem link_includes_place_spec (uncertain named : Bool) :
    includes_place_spec uncertain named ↔ Router.includes uncertain named := by
  cases uncertain <;> cases named <;> simp [includes_place_spec, Router.includes]

theorem link_skip_taint_spec (named tainted : Bool) :
    skip_taint_spec named tainted ↔ Router.maySkip named tainted := by
  cases named <;> cases tainted <;> simp [skip_taint_spec, Router.maySkip]

theorem link_taint_time_spec (taint commit : Nat) (strict : Bool) :
    taint_time_spec taint commit strict ↔ Router.taintValid taint commit strict := by
  cases strict <;> simp [taint_time_spec, Router.taintValid] <;> omega

theorem link_erase_shape_spec (count : Nat) (ends kept : Bool) :
    erase_shape_spec count ends kept ↔ Router.eraseValid count ends kept := by
  cases ends <;> cases kept <;> simp [erase_shape_spec, Router.eraseValid]

theorem link_older_spec (position commit : Nat) :
    older_spec position commit ↔ Router.earlier position commit := by
  simp [older_spec, Router.earlier]

#print axioms link_unknown_place_spec
#print axioms link_includes_place_spec
#print axioms link_skip_taint_spec
#print axioms link_taint_time_spec
#print axioms link_erase_shape_spec
#print axioms link_older_spec

end RTDB.Link.router_erase
