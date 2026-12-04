import Std

namespace RTDB.Core.FoldMetaDispatch

inductive Subfold where
  | head | lineage | store | definitions | custody | retention
  | attachments | formatFloor | erasure | source
  deriving DecidableEq

inductive Effect where
  | define
  | createCustodyGroup | revokeCustodyGroup | reserveCustodyPlacement
  | activateCustodyOccurrence | activateDerivedCustodyOccurrence | custodyRelease
  | scopedHold | setHistoryWindow | forkPinned | forkReleased | pin | releasePin
  | storeWriterFence | storeWriterHandoff | claimStoreWriter | reclaimStoreHistory
  | retainStoreHold | releaseStoreHold | expireStoreHolds
  | attachDatabase | detachDatabase | forkMaterialized
  | bindSource | advanceSource | unbindSource
  | witnessed (lo : Int)

inductive Route where
  | one (subfold : Subfold)
  | witness (lo : Int)

def target : Effect → Route
  | .define => .one .definitions
  | .createCustodyGroup | .revokeCustodyGroup | .reserveCustodyPlacement
  | .activateCustodyOccurrence | .activateDerivedCustodyOccurrence | .custodyRelease => .one .custody
  | .scopedHold | .setHistoryWindow | .forkPinned | .forkReleased | .pin | .releasePin => .one .retention
  | .storeWriterFence | .storeWriterHandoff | .claimStoreWriter | .reclaimStoreHistory
  | .retainStoreHold | .releaseStoreHold | .expireStoreHolds => .one .store
  | .attachDatabase | .detachDatabase => .one .attachments
  | .forkMaterialized => .one .lineage
  | .bindSource | .advanceSource | .unbindSource => .one .source
  | .witnessed lo => .witness lo

def route (effect : Effect) : List Subfold :=
  match target effect with
  | .one subfold => [subfold]
  | .witness _ => [.head, .retention]

theorem witnessed_alone_routes_to_two (effect : Effect) :
    (route effect).length = 2 ↔ ∃ lo, effect = .witnessed lo := by
  cases effect <;> simp [route, target]

structure Part where
  contents : Nat := 0
  witnessedLo : Option Int := none
  pinExpiries : List Int := []

abbrev State := Subfold → Part
abbrev Step := Subfold → Part → Option Part

def replace (state : State) (target : Subfold) (value : Part) : State :=
  fun part => if part = target then value else state part

def witness (state : State) (lo : Int) : State :=
  let head := state .head
  let folded := max lo (head.witnessedLo.getD lo)
  let witnessed := replace state .head { head with witnessedLo := some folded }
  let retention := witnessed .retention
  replace witnessed .retention
    { retention with pinExpiries := retention.pinExpiries.filter (fun expires => decide (folded < expires)) }

def dispatch (state : State) (effect : Effect) (step : Step) : Option State :=
  match target effect with
  | .witness lo => some (witness state lo)
  | .one subfold => (step subfold (state subfold)).map (replace state subfold)

theorem dispatch_preserves_unrouted (state after : State) (effect : Effect) (step : Step)
    (success : dispatch state effect step = some after) (part : Subfold)
    (outside : part ∉ route effect) : after part = state part := by
  cases routed : target effect with
  | one subfold =>
    have unequal : part ≠ subfold := fun eq => outside (by simp [route, routed, eq])
    cases stepped : step subfold (state subfold) with
    | none => simp [dispatch, routed, stepped] at success
    | some value =>
      have same : replace state subfold value = after := by
        simpa [dispatch, routed, stepped] using success
      rw [← same]
      simp [replace, unequal]
  | witness lo =>
    have notHead : part ≠ .head := fun eq => outside (by simp [route, routed, eq])
    have notRetention : part ≠ .retention := fun eq => outside (by simp [route, routed, eq])
    have same : witness state lo = after := by simpa [dispatch, routed] using success
    rw [← same]
    simp [witness, replace, notHead, notRetention]

theorem witness_uses_raised_bound (state : State) (lo : Int) :
    (witness state lo .head).witnessedLo = some (max lo ((state .head).witnessedLo.getD lo)) ∧
      (witness state lo .retention).pinExpiries =
        (state .retention).pinExpiries.filter
          (fun expires => decide (max lo ((state .head).witnessedLo.getD lo) < expires)) := by
  simp [witness, replace]

def apply (state : State) (effect : Effect) (step : Step) (withinLimits : State → Bool) : State × Bool :=
  match dispatch state effect step with
  | some candidate => if withinLimits candidate then (candidate, true) else (state, false)
  | none => (state, false)

theorem refusal_keeps_every_subfold (state : State) (effect : Effect) (step : Step)
    (withinLimits : State → Bool) (refused : (apply state effect step withinLimits).2 = false) :
    (apply state effect step withinLimits).1 = state := by
  cases trial : dispatch state effect step with
  | none => simp [apply, trial]
  | some candidate =>
    cases accepted : withinLimits candidate <;> simp [apply, trial, accepted] at refused ⊢

theorem refusing_after_witness_keeps_the_preceding_head_and_pins
    (state : State) (lo : Int) (step : Step) (withinLimits : State → Bool)
    (overLimits : withinLimits (witness state lo) = false) :
    (apply state (.witnessed lo) step withinLimits).1 = state := by
  simp [apply, dispatch, target, overLimits]

#print axioms witnessed_alone_routes_to_two
#print axioms dispatch_preserves_unrouted
#print axioms witness_uses_raised_bound
#print axioms refusal_keeps_every_subfold
#print axioms refusing_after_witness_keeps_the_preceding_head_and_pins

end RTDB.Core.FoldMetaDispatch
