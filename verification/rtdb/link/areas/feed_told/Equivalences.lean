import RTDB.Link.Generated
import RTDB.Read.FeedTold
import RTDB.Read.SeriesCopy
import RTDB.System.Compose.FeedCopy

/-! What a change feed tells of one change of a row. The contracts of `told_of_put`, `told_of_end` and `names_series`, of the steps of
`RowCommit` and of those of `LinePoint` are stated over these functions, and `Read.FeedCopy` is the law of a follower. -/

namespace RTDB.Link.feed_told

open RTDB.Read

theorem link_retain_id_spec (known : Bool) (decoded : Option Bool) :
    retain_id_spec known decoded ↔ FeedCopy.hasIdentity known decoded = true := by
  cases decoded with
  | none => simp [retain_id_spec, FeedCopy.hasIdentity]
  | some valid => cases valid <;> simp [retain_id_spec, FeedCopy.hasIdentity]

#print axioms link_retain_id_spec

theorem link_starts_at_birth_spec (cursor : Nat) :
    starts_at_birth_spec cursor ↔ FeedCopy.atBirth cursor := by
  simp [starts_at_birth_spec, FeedCopy.atBirth]

theorem link_reads_batch_time_spec (upper head : Nat) :
    reads_batch_time_spec upper head ↔ FeedCopy.needsClock upper head := by
  simp [reads_batch_time_spec, FeedCopy.needsClock] <;> omega

theorem link_position_before_spec (position earlier : Nat) :
    position_before_spec position earlier ↔ FeedCopy.adjacentCut position earlier := by
  by_cases birth : position = 0 <;>
    simp [position_before_spec, FeedCopy.adjacentCut, birth] <;> omega

#print axioms link_starts_at_birth_spec
#print axioms link_reads_batch_time_spec
#print axioms link_position_before_spec

theorem link_deleted (shown ended : Bool) : deleted shown ended ↔ FeedTold.deleted shown ended = true := by
  cases shown <;> cases ended <;> simp [deleted, FeedTold.deleted]

theorem link_erased (shown ended masked : Bool) : erased shown ended masked ↔ FeedTold.erased shown ended masked = true := by
  cases shown <;> cases ended <;> cases masked <;> simp [erased, FeedTold.erased]

theorem link_end_told (visible ended whole : Bool) :
    end_told visible ended whole ↔ FeedTold.endTold visible ended whole = true := by
  cases visible <;> cases ended <;> cases whole <;> simp [end_told, FeedTold.endTold]

theorem link_series_named (altered erased stands : Bool) :
    series_named altered erased stands ↔ SeriesCopy.named altered erased stands = true := by
  cases altered <;> cases erased <;> cases stands <;> simp [series_named, SeriesCopy.named]

theorem link_hidden_there (at_ : Nat) (newest : Option Nat) (redacted : Bool) :
    hidden_there at_ newest redacted ↔ FeedCopy.replacedHidden at_ newest redacted = true := by
  cases newest <;> cases redacted <;> simp [hidden_there, FeedCopy.replacedHidden]

theorem link_settled (at_ : Nat) (newest : Option Nat) : settled at_ newest ↔ FeedCopy.settled at_ newest = true := by
  cases newest <;> simp [settled, FeedCopy.settled]

theorem link_lies_through (own : Option Nat) (ownTime : Int) (cut : Option Nat) (cutTime : Int) :
    lies_through own ownTime cut cutTime ↔ FeedCopy.liesThrough own ownTime cut cutTime = true := by
  cases own <;> cases cut <;> simp [lies_through, FeedCopy.liesThrough]

theorem link_lies_before (own : Option Nat) (ownTime : Int) (cut : Option Nat) (cutTime : Int) :
    lies_before own ownTime cut cutTime ↔ FeedCopy.liesBefore own ownTime cut cutTime = true := by
  cases own <;> cases cut <;> simp [lies_before, FeedCopy.liesBefore]

theorem link_retained_upper (cursor requested head : Nat) :
    retained_upper cursor requested head = FeedCopy.retainedUpper cursor requested head := by
  by_cases earlier : requested < head
  · simp [retained_upper, FeedCopy.retainedUpper, earlier, Nat.min_eq_left (Nat.le_of_lt earlier)]
  · have clipped : head ≤ requested := by omega
    simp [retained_upper, FeedCopy.retainedUpper, earlier, Nat.min_eq_right clipped]

/-- The two tests in LinePoint.in_window choose a single ordering for both endpoints. -/
theorem link_retained_interval (own : Option Nat) (time : Int) (lo hi : Nat) (start stop : Int) :
    (¬ lies_through own time (some lo) start ∧ lies_through own time (some hi) stop) ↔
      match own with
      | some pos => lo < pos ∧ pos ≤ hi
      | none => start < time ∧ time ≤ stop := by
  cases own <;> simp [link_lies_through, FeedCopy.liesThrough]

/-- Splitting a retained scan at a shared endpoint never delivers the same event twice. -/
theorem link_adjacent_scans_disjoint (own : Option Nat) (time : Int) (lo mid hi : Nat)
    (start boundary stop : Int)
    (left : ¬ lies_through own time (some lo) start ∧ lies_through own time (some mid) boundary) :
    ¬ (¬ lies_through own time (some mid) boundary ∧ lies_through own time (some hi) stop) := by
  intro right
  exact right.1 left.2

#print axioms link_retained_upper
#print axioms link_retained_interval
#print axioms link_adjacent_scans_disjoint
#print axioms link_deleted
#print axioms link_erased
#print axioms link_end_told
#print axioms link_series_named
#print axioms link_hidden_there
#print axioms link_settled
#print axioms link_lies_through
#print axioms link_lies_before

end RTDB.Link.feed_told
