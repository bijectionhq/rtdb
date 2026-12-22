import RTDB.Link.Generated
import RTDB.Reclaim.SegmentDropJournal

/-! `reclaim-ledger/src/collection/retirement.rs` `edit_phase` and `next`, the contract of `transition` in Verus area
`reclaim_kernel`, are Lean `RTDB.Reclaim.SegmentDropJournal.step` and `transition`. An edit's extent is any one: the phase
does not depend on it. A stored generation is a `u128`, so it is at most `maxGeneration`. -/

namespace RTDB.Link.segment_drop_journal

open RTDB.Reclaim

def liveOf : SegmentDropJournal.Live → Live
  | .prepared => .Prepared
  | .retry => .Retry

def stateOf {D : Type} : SegmentDropJournal.State D → SegmentRetirementState D
  | .pending => .Pending
  | .first generation => .First generation
  | .shared => .Shared
  | .withdrawn generation => .Withdrawn generation
  | .terminal => .Terminal
  | .settled deadline => .Settled deadline

def editOf {D : Type} (span : SegmentExtent) : SegmentDropJournal.Edit D → Edit D
  | .observe => .Observe span
  | .send live => .Send span (liveOf live)
  | .finish => .End span
  | .withdraw generation => .Withdraw generation
  | .settle deadline => .Settle span deadline

theorem max_generation : SegmentDropJournal.maxGeneration = 340282366920938463463374607431768211455 := by decide

theorem link_edit_phase {D : Type} [Nonempty D] (span : SegmentExtent) (state : SegmentDropJournal.State D)
    (edit : SegmentDropJournal.Edit D) (held : ∀ g, state = .withdrawn g → g ≤ SegmentDropJournal.maxGeneration) :
    edit_phase (stateOf state) (editOf span edit) = (SegmentDropJournal.step state edit).map stateOf := by
  match state, edit, held with
  | .withdrawn last, .send .prepared, held =>
    have small := held last rfl
    rw [max_generation] at small
    by_cases top : last = 340282366920938463463374607431768211455
    · subst top
      simp [edit_phase, SegmentDropJournal.step, stateOf, editOf, liveOf, max_generation]
    · have room : last < 340282366920938463463374607431768211455 := by omega
      have cast : ((last : Int) + 1) = ((last + 1 : Nat) : Int) := by omega
      simp only [edit_phase, SegmentDropJournal.step, stateOf, editOf, liveOf, max_generation, top, room, ↓reduceIte,
        Option.map_some, cast, clipUnsigned_nat 128 _ (show last + 1 < 2 ^ 128 by omega)]
  | .withdrawn _, .send .retry, _ | .withdrawn _, .observe, _ | .withdrawn _, .finish, _
  | .withdrawn _, .withdraw _, _ | .withdrawn _, .settle _, _ => rfl
  | .first holder, .withdraw sender, _ =>
    by_cases same : holder = sender <;> simp [edit_phase, SegmentDropJournal.step, stateOf, editOf, same]
  | .first _, .observe, _ | .first _, .send .prepared, _ | .first _, .send .retry, _ | .first _, .finish, _
  | .first _, .settle _, _ => rfl
  | .pending, edit, _ | .shared, edit, _ | .terminal, edit, _ | .settled _, edit, _ =>
    rcases edit with _ | (_ | _) | _ | _ | _ <;> rfl

theorem link_next {D : Type} [Nonempty D] (span : SegmentExtent) (row : Option (SegmentDropJournal.State D))
    (edit : SegmentDropJournal.Edit D) (held : ∀ g, row = some (.withdrawn g) → g ≤ SegmentDropJournal.maxGeneration) :
    next (row.map stateOf) (editOf span edit) = (SegmentDropJournal.transition row edit).map stateOf := by
  cases row with
  | none => rcases edit with _ | (_ | _) | _ | _ | _ <;> rfl
  | some state => exact link_edit_phase span state edit fun g same => held g (congrArg some same)

#print axioms link_edit_phase
#print axioms link_next

end RTDB.Link.segment_drop_journal
