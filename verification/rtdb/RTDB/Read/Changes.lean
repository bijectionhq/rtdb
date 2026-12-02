import Std

namespace RTDB.Read.Changes

structure Basis where
  cut : Nat
  seen : Nat
  deriving DecidableEq, Repr

inductive Refusal
  | cursorExpired
  | regressed
  | incompleteHistory
  | erasedUnderView
  | withheld
  deriving DecidableEq, Repr

structure GroupAdmission where
  visible : Bool
  withheld : Bool
  latestErasure : Option Nat

def groupVisible (basis : Basis) (atPosition : Nat) (admission : GroupAdmission) :
    Except Refusal Bool :=
  if !admission.visible then .ok false
  else if admission.withheld then .error .withheld
  else match admission.latestErasure with
    | some erasure =>
      if erasure ≤ basis.seen then
        if basis.cut < erasure then .error .erasedUnderView
        else .ok (decide (erasure ≤ atPosition))
      else .ok true
    | none => .ok true

def segment (entries : List (Option (List G))) (trimmedThrough after through : Nat) :=
  ((entries.drop (after - trimmedThrough)).take (through - after)).zipIdx (after + 1)

def projectBatches (basis : Basis) (admit : Basis → G → GroupAdmission)
    (seg : List (Option (List G) × Nat)) : Except Refusal (List (Nat × List G)) :=
  seg.filterMapM fun
    | (none, _) => pure none
    | (some groups, atPosition) => do
      let visible ← groups.filterM (fun group => groupVisible basis atPosition (admit basis group))
      pure (if visible.isEmpty then none else some (atPosition, visible))

def changes (entries : List (Option (List G))) (trimmedThrough historyFloor after through seen : Nat)
    (admit : Basis → G → GroupAdmission) : Except Refusal (Basis × List (Nat × List G)) :=
  if after < max trimmedThrough historyFloor then .error .cursorExpired
  else if through < after ∨ seen < through then .error .regressed
  else if entries.length ≠ seen - trimmedThrough then .error .incompleteHistory
  else
    let basis := { cut := through, seen := seen }
    (projectBatches basis admit (segment entries trimmedThrough after through)).map (fun batches => (basis, batches))

theorem cursor_expired_definite (entries : List (Option (List G)))
    (admit : Basis → G → GroupAdmission) (expired : after < max trimmedThrough historyFloor) :
    changes entries trimmedThrough historyFloor after through seen admit = .error .cursorExpired := by
  simp [changes, expired]

theorem changes_exact (entries : List (Option (List G))) (admit : Basis → G → GroupAdmission)
    (retained : max trimmedThrough historyFloor ≤ after) (ordered : after ≤ through)
    (applied : through ≤ seen) (complete : entries.length = seen - trimmedThrough) :
    changes entries trimmedThrough historyFloor after through seen admit =
      (projectBatches ⟨through, seen⟩ admit (segment entries trimmedThrough after through)).map
        (fun batches => (⟨through, seen⟩, batches)) := by
  simp [changes, Nat.not_lt_of_ge retained, Nat.not_lt_of_ge ordered, Nat.not_lt_of_ge applied, complete]

theorem changes_erasure_basis (basis : Basis) (atPosition erasure : Nat)
    (afterCut : basis.cut < erasure) (withinSeen : erasure ≤ basis.seen) :
    groupVisible basis atPosition ⟨true, false, some erasure⟩ = .error .erasedUnderView := by
  simp [groupVisible, withinSeen, afterCut]

theorem pre_erase_groups_elided (basis : Basis) (atPosition erasure : Nat)
    (afterGroup : atPosition < erasure) (withinCut : erasure ≤ basis.cut) (applied : basis.cut ≤ basis.seen) :
    groupVisible basis atPosition ⟨true, false, some erasure⟩ = .ok false := by
  simp [groupVisible, Nat.le_trans withinCut applied, Nat.not_lt_of_ge withinCut, Nat.not_le_of_lt afterGroup]

def erasureRefuses (cut seen : Nat) (erasure : Option Nat) (visible withheld : Bool) : Prop :=
  groupVisible ⟨cut, seen⟩ cut ⟨visible, withheld, erasure⟩ = .error .erasedUnderView

end RTDB.Read.Changes
