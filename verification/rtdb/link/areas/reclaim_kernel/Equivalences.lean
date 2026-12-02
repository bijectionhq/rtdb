import RTDB.Link.Generated
import RTDB.Reclaim.LinkReference
import RTDB.Reclaim.Policy

namespace RTDB.Link.reclaim_kernel

open RTDB.Reclaim

theorem link_grantable (born reached closed : Bool) :
    grantable born reached closed ↔ LinkReference.mayGrant born reached closed := by
  cases born <;> cases reached <;> cases closed <;> simp [grantable, LinkReference.mayGrant]

theorem link_installed (current : Option Epoch) (requested : Epoch) :
    installed current requested ↔ LinkReference.installed current requested := Iff.rfl

theorem link_may_install (current : Option Epoch) (requested : Epoch) :
    may_install current requested ↔ LinkReference.mayInstall current requested := by
  cases current <;> simp [may_install, LinkReference.mayInstall]

theorem link_interval_live (born : Position) (retired : Option Position) (first last : Position) :
    interval_live born retired first last ↔ LinkReference.intervalLive born retired first last := by
  cases retired <;> simp [interval_live, LinkReference.intervalLive, intervalLive, and_assoc]

theorem link_admit (cut published : Position) (publishedExact : Bool)
    (pending : Option Position) (pendingExact : Bool) :
    admit cut published publishedExact pending pendingExact ↔
      LinkReference.mayAdmit cut published publishedExact pending pendingExact := by
  cases pending <;> simp [admit, LinkReference.mayAdmit]

theorem link_classify_fault (live covers : Bool) :
    classify_fault live covers ↔ LinkReference.missingIsFault live covers := Iff.rfl

theorem link_clip_first (old rotation : Position) :
    clip_first old rotation = LinkReference.clipFirst old rotation := by
  by_cases order : old ≤ rotation
  · simp [clip_first, LinkReference.clipFirst, order, Nat.max_eq_right order]
  · have opposite : rotation ≤ old := Nat.le_of_lt (Nat.lt_of_not_ge order)
    simp [clip_first, LinkReference.clipFirst, order, Nat.max_eq_left opposite]

theorem link_history_hold_due (deadline historyTime : Int) :
    history_hold_due deadline historyTime ↔ RTDB.Reclaim.feedHoldDue deadline historyTime := Iff.rfl

theorem link_history_floor_refuses (cut floor : Position) (cap : Option Int) (floorTime : Int) :
    history_floor_refuses cut floor cap floorTime ↔ RTDB.Reclaim.belowHistoryFloor cut floor cap floorTime := by
  cases cap <;> simp [history_floor_refuses, RTDB.Reclaim.belowHistoryFloor]

end RTDB.Link.reclaim_kernel
