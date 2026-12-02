import RTDB.Link.Generated
import RTDB.Reclaim.LinkReference
import RTDB.Reclaim.Policy
import RTDB.Reclaim.Log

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

theorem link_uncovered_beside (first last coveredFirst coveredLast : Nat)
    (lastBound : last < 2 ^ 128) (coveredBound : coveredFirst < 2 ^ 128) :
    uncovered_beside first last coveredFirst coveredLast =
      LinkReference.uncoveredBeside first last coveredFirst coveredLast := by
  have gapClip (_ : first < coveredFirst) :
      clipUnsigned 128 ((coveredFirst : Int) - 1) = coveredFirst - 1 := by
    have cast : ((coveredFirst - 1 : Nat) : Int) = (coveredFirst : Int) - 1 := by omega
    rw [← cast, clipUnsigned_nat _ _ (by omega : coveredFirst - 1 < 2 ^ 128)]
  have suffixClip (_ : coveredLast < last) :
      clipUnsigned 128 ((coveredLast : Int) + 1) = coveredLast + 1 := by
    have cast : ((coveredLast + 1 : Nat) : Int) = (coveredLast : Int) + 1 := by omega
    rw [← cast, clipUnsigned_nat _ _ (by omega : coveredLast + 1 < 2 ^ 128)]
  by_cases gap : first < coveredFirst <;> by_cases suffix : coveredLast < last
  · simp [uncovered_beside, LinkReference.uncoveredBeside, gap, suffix, gapClip gap, suffixClip suffix]
  · simp [uncovered_beside, LinkReference.uncoveredBeside, gap, suffix, gapClip gap]
  · simp [uncovered_beside, LinkReference.uncoveredBeside, gap, suffix, suffixClip suffix]
  · simp [uncovered_beside, LinkReference.uncoveredBeside, gap, suffix]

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

theorem link_source_trim_bound (resolved : Nat) (firstRequired : Option Nat)
    (bounded : ∀ first, firstRequired = some first → first < 2 ^ 128) :
    source_trim_bound resolved firstRequired = resolvedSourceTrimBound resolved firstRequired := by
  cases firstRequired with
  | none => rfl
  | some first =>
    cases first with
    | zero => rfl
    | succ previous =>
      by_cases within : previous + 1 ≤ resolved
      · have ge : previous ≤ resolved := by omega
        have bits := Nat.lt_of_succ_lt (bounded (previous + 1) rfl)
        simp [source_trim_bound, resolvedSourceTrimBound, trimBoundSrc, within, Nat.min_eq_right ge, clipUnsigned_nat _ _ bits]
      · have le : resolved ≤ previous := by omega
        simp [source_trim_bound, resolvedSourceTrimBound, trimBoundSrc, within, Nat.min_eq_left le]

theorem link_recovery_suffix (through : Position) (suffix : Option Position) :
    recovery_suffix through suffix ↔ recoverySuffix through suffix := by
  cases suffix with
  | none => simp [recovery_suffix, recoverySuffix]
  | some first =>
    change (through < first ∧ (first : Int) - (through : Int) = 1) ↔
      some first = some (through + 1)
    rw [Option.some.injEq]
    constructor
    · intro anchored
      exact Int.ofNat_inj.mp (Int.sub_eq_iff_eq_add'.mp anchored.2)
    · intro anchored
      subst first
      exact ⟨Nat.lt_succ_self through, Int.sub_eq_iff_eq_add'.mpr rfl⟩

end RTDB.Link.reclaim_kernel
