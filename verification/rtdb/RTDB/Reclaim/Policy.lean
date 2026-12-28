import RTDB.Reclaim.ReaderRetention
import RTDB.Reclaim.Safety

namespace RTDB.Reclaim

def Candidates (s : State) (upper : Names) (listed : List Name) : Names :=
  fun x => x ∈ listed ∧ s.born x ∧ ¬ upper x ∧ ¬ s.granted x

theorem overapprox_candidates {s : State} {upper : Names} {listed : List Name}
    (conservative : Subset s.reach upper) (x : Name)
    (selected : Candidates s upper listed x) : s.grantable x :=
  ⟨selected.2.1, fun h => selected.2.2.1 (conservative _ h), selected.2.2.2⟩

theorem plan_monotone {s : State} {upper : Names} {small large : List Name}
    (listingGrows : ∀ x ∈ small, x ∈ large) :
    Subset (Candidates s upper small) (Candidates s upper large) := by
  intro x member
  exact ⟨listingGrows _ member.1, member.2⟩


def feedHoldDue (deadlineTime historyTime : RTDB.Core.Time) : Prop := deadlineTime ≤ historyTime

def expireFeedHolds (s : State) (historyTime : Option RTDB.Core.Time)
    (deadline : Nat → Option RTDB.Core.Time) : State :=
  { s with ended := fun owner =>
    (s.ended owner).or <| match owner, historyTime with
      | .hold id, some observed =>
        if (deadline id).any (fun deadlineTime => decide (deadlineTime ≤ observed))
        then some .holdExpired else none
      | _, _ => none }

theorem feed_hold_expires_at_assigned_time {s : State} {id : Nat} {deadlineTime applied : RTDB.Core.Time}
    {deadline : Nat → Option RTDB.Core.Time} (active : s.ended (.hold id) = none)
    (recorded : deadline id = some deadlineTime) (due : feedHoldDue deadlineTime applied) :
    (expireFeedHolds s (some applied) deadline).ended (.hold id) = some .holdExpired := by
  unfold feedHoldDue at due
  simp [expireFeedHolds, active, recorded, due]

theorem unknown_time_preserves_holds (s : State) (deadline : Nat → Option RTDB.Core.Time) :
    expireFeedHolds s none deadline = s := by
  cases s
  simp [expireFeedHolds]

theorem feed_expiry_preserves_session (s : State) (time : Option RTDB.Core.Time)
    (deadline : Nat → Option RTDB.Core.Time) (session : Incarnation) :
    (expireFeedHolds s time deadline).ended (.session session) = s.ended (.session session) := by
  simp [expireFeedHolds]

structure HistoryFloor where
  position : Position
  time : RTDB.Core.Time
  deriving DecidableEq, Repr

def belowHistoryFloor (cut floor : Position) (cap : Option RTDB.Core.Time)
    (floorTime : RTDB.Core.Time) : Prop :=
  cut < floor ∨ ∃ time, cap = some time ∧ time < floorTime

def historyFloorRefuses (floors : RTDB.Core.TableRef → Option HistoryFloor)
    (selected : List RTDB.Core.TableRef) (cut : Position) (cap : Option RTDB.Core.Time) : Prop :=
  ∃ table ∈ selected, ∃ floor, floors table = some floor ∧
    belowHistoryFloor cut floor.position cap floor.time

inductive ReadFloorEvidence where
  | unavailable (selected : Bool)
  | checked (greatest : Option Position)

inductive HistoryRefusal where
  | unknown
  | below (floor : Position)

def historyVerdict : ReadFloorEvidence → Option HistoryRefusal
  | .unavailable true => some .unknown
  | .unavailable false => none
  | .checked greatest => greatest.map HistoryRefusal.below

theorem missing_map_admits_only_empty_selection (selected : List RTDB.Core.TableRef) :
    historyVerdict (.unavailable (!selected.isEmpty)) = none ↔ selected = [] := by
  cases selected <;> simp [historyVerdict]

theorem checked_map_admits_iff_no_floor_refuses
    (floors : RTDB.Core.TableRef → Option HistoryFloor) (selected : List RTDB.Core.TableRef)
    (cut : Position) (cap : Option RTDB.Core.Time) (greatest : Option Position)
    (complete : greatest.isSome = true ↔ historyFloorRefuses floors selected cut cap) :
    historyVerdict (.checked greatest) = none ↔ ¬ historyFloorRefuses floors selected cut cap := by
  rw [← complete]
  cases greatest <;> simp [historyVerdict]

theorem unselected_floors_irrelevant
    {left right : RTDB.Core.TableRef → Option HistoryFloor} {selected : List RTDB.Core.TableRef}
    (same : ∀ table ∈ selected, left table = right table) (cut : Position)
    (cap : Option RTDB.Core.Time) :
    historyFloorRefuses left selected cut cap ↔ historyFloorRefuses right selected cut cap := by
  constructor
  · rintro ⟨table, member, floor, recorded, below⟩
    exact ⟨table, member, floor, (same table member) ▸ recorded, below⟩
  · rintro ⟨table, member, floor, recorded, below⟩
    exact ⟨table, member, floor, (same table member).symm ▸ recorded, below⟩

private theorem active_before_feed_expiry (s : State) (time : Option RTDB.Core.Time)
    (deadline : Nat → Option RTDB.Core.Time) (owner : Owner)
    (active : (expireFeedHolds s time deadline).ended owner = none) : s.ended owner = none := by
  cases prior : s.ended owner with
  | none => rfl
  | some _ => simp [expireFeedHolds, prior] at active

theorem feed_expiry_reach_subset (s : State) (time : Option RTDB.Core.Time)
    (deadline : Nat → Option RTDB.Core.Time) : Subset (expireFeedHolds s time deadline).reach s.reach := by
  apply closure_least
  · intro x seed
    rcases seed with head | alloc | ⟨id, root, ⟨value, active, released⟩, target⟩
    · exact .seed (Or.inl head)
    · obtain ⟨born, kept, producer, allocated, active⟩ := alloc
      exact .seed (Or.inr (Or.inl ⟨born, kept, producer, allocated,
        active_before_feed_expiry s time deadline _ active⟩))
    · exact .seed (Or.inr (Or.inr ⟨id, root,
        ⟨value, active_before_feed_expiry s time deadline _ active, released⟩, target⟩))
  · intro _ _ reach edge
    exact .edge reach edge

theorem feed_expiry_preserves_recovery (s : State) (time : Option RTDB.Core.Time)
    (deadline : Nat → Option RTDB.Core.Time) (recovery : s.recovery) :
    (expireFeedHolds s time deadline).recovery := by
  obtain ⟨id, root, checkpoint, ⟨value, active, released⟩, owner, known⟩ := recovery
  refine ⟨id, root, checkpoint, ⟨value, ?_, released⟩, owner, known⟩
  simpa [owner, expireFeedHolds] using active

namespace ReaderRetention

def cutUses (state : State) (name : Name) (cut : Position) : Prop :=
  Reach state.edges (fun root => root = state.cutName cut) name

theorem cut_uses_is_reached {state : State} {id : RootId} {root : Root} {cut : Position}
    {name : Name} (live : state.live id root) (includes : state.expand root.target (state.cutName cut))
    (used : cutUses state name cut) : state.reach name := by
  apply closure_mono (fun _ _ edge => edge) _ _ used
  intro seed same
  subst seed
  exact Or.inr (Or.inr ⟨id, root, live, includes⟩)

end ReaderRetention

end RTDB.Reclaim
