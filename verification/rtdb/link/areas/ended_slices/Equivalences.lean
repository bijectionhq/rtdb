import RTDB.Link.Generated
import RTDB.Read.PairedEntries

/-! An edit takes from a version the instants it covers and no other. Verus `an_edit_takes_exactly_what_it_covers`
concludes `takes` of the slices the version held and the ones it is left with. `PairedEntries.a_step_is_derived` reads
one step of `derived` off it. -/

namespace RTDB.Link.ended_slices

theorem link_takes (before after covers : Int → Bool) :
    takes before after covers ↔ RTDB.Read.PairedEntries.Takes before after covers := by
  constructor
  · intro all instant
    have here := all instant
    cases held : before instant <;> cases left : after instant <;> cases covered : covers instant <;>
      simp_all
  · intro all instant
    have here := all instant
    cases held : before instant <;> cases left : after instant <;> cases covered : covers instant <;>
      simp_all

#print axioms link_takes

end RTDB.Link.ended_slices
