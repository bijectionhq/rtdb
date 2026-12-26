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

theorem link_taint_batch_spec (count tail : Nat) :
    taint_batch_spec count tail ↔ Router.batch count tail := by
  simp [taint_batch_spec, Router.batch, and_comm]

theorem link_taint_follows_spec (order : Option Bool) :
    taint_follows_spec order ↔ Router.follows order := by
  cases order with
  | none => simp [taint_follows_spec, Router.follows]
  | some increasing => cases increasing <;> simp [taint_follows_spec, Router.follows]

theorem link_lifecycle_row_spec (generation whole : Bool) :
    lifecycle_row_spec generation whole ↔ Router.lifecycle generation whole := by
  simp [lifecycle_row_spec, Router.lifecycle, and_comm]

theorem link_standing_table_spec (dropped same : Bool) :
    standing_table_spec dropped same ↔ Router.standing dropped same := by
  cases dropped <;> cases same <;> simp [standing_table_spec, Router.standing]

theorem link_bounded (now legal : Int) (waiting : Option Int) :
    bounded now legal waiting = Router.deadline now legal waiting := by
  cases waiting with
  | none =>
    unfold bounded Router.deadline
    dsimp only [Option.getD]
    rw [Int.min_eq_left (by omega : legal ≤ legal)]
    by_cases h : legal < now
    · rw [ite_eq_left h, Int.max_eq_left (Int.le_of_lt h)]
    · rw [ite_eq_right h, Int.max_eq_right (Int.not_lt.mp h)]
  | some parent =>
    unfold bounded Router.deadline
    dsimp only [Option.getD]
    by_cases h1 : parent < legal
    · rw [ite_eq_left h1, Int.min_eq_right (Int.le_of_lt h1)]
      by_cases h2 : parent < now
      · rw [ite_eq_left h2, Int.max_eq_left (Int.le_of_lt h2)]
      · rw [ite_eq_right h2, Int.max_eq_right (Int.not_lt.mp h2)]
    · rw [ite_eq_right h1, Int.min_eq_left (Int.not_lt.mp h1)]
      by_cases h2 : legal < now
      · rw [ite_eq_left h2, Int.max_eq_left (Int.le_of_lt h2)]
      · rw [ite_eq_right h2, Int.max_eq_right (Int.not_lt.mp h2)]

#print axioms link_unknown_place_spec
#print axioms link_includes_place_spec
#print axioms link_skip_taint_spec
#print axioms link_taint_time_spec
#print axioms link_erase_shape_spec
#print axioms link_older_spec
#print axioms link_taint_batch_spec
#print axioms link_taint_follows_spec
#print axioms link_lifecycle_row_spec
#print axioms link_standing_table_spec
#print axioms link_bounded

end RTDB.Link.router_erase
