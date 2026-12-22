import RTDB.Link.Generated
import RTDB.Read.FeedPage

/-! Which deliveries lie after a feed cursor, and where a page may end beside a restore. `is_owed` is the contract of
`rtdb_typed::changes::owed`, and `stays_clear` is what `restore_step` ensures of each end it leaves.
`is_expired` is the contract of `rtdb_typed::changes::expired`, by which every feed refuses a cursor. -/

namespace RTDB.Link.feed_delivery

open RTDB.Read

theorem link_is_owed (position after : Nat) (past : Option Bool) :
    is_owed position after past ↔ FeedPage.owed position after past := by
  cases past with
  | none => simp [is_owed, FeedPage.owed]
  | some later => cases later <;> simp [is_owed, FeedPage.owed]

theorem link_is_within (position after through : Nat) (resumes : Bool) :
    is_within position after through resumes ↔ FeedPage.within position after through resumes := by
  cases resumes <;> simp [is_within, FeedPage.within]

theorem link_stays_clear (after through cap marker : Nat) :
    stays_clear after through cap marker ↔ FeedPage.clear after through cap marker := by
  constructor <;> intro held <;> simpa [stays_clear, FeedPage.clear] using held

theorem link_is_expired (after floor : Nat) (after_time floor_time : Int) (dropped : Bool) :
    is_expired after floor after_time floor_time dropped ↔
      FeedPage.expired after floor after_time floor_time dropped := by
  cases dropped <;> simp [is_expired, FeedPage.expired]

#print axioms link_is_owed
#print axioms link_is_within
#print axioms link_stays_clear
#print axioms link_is_expired

end RTDB.Link.feed_delivery
