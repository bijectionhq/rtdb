import RTDB.Log.Contract
import Logkeeper.KeyHome

set_option autoImplicit false

/-!
# The swap floor that a keyring keeps in its payload

Logkeeper's key home gives a payload no meaning.
A keyring holds in its encrypted body the highest swap generation that is closed (`closed_through`).
`floor` stands for the reading of that field from a payload.

Every edit is made from the body that it read and is sent as a replacement of that exact copy (X-2).
An edit of a swap generation is refused when the floor covers the generation, and keeps the floor.
A close raises the floor and keeps the rest.
`Edited` states this of a run: it is a premise about the only writer of these paths, and Logkeeper does not check it
(`unedited_control`).

From it, a closed generation never lands again (`Edited.excludes`), in either region once a follow returned
(`Closure.holds`).
An edit that was prepared before a later change cannot land at all, whatever its generation is (`prepared_edit_lost`).

A keyring whose family key is destroyed also answers that it is gone.
No edit of it can be sealed, and this module does not model it.
-/

namespace RTDB.Reclaim.SwapFloor

open Logkeeper.KeyHome

/-- What a change of a keyring does with the floor. -/
inductive Edit where
  | ordinary
  | swap (generation : Nat)
  | close (through : Nat)

/-- `commit_step::swap_closed` refuses a swap at or below the floor, and `Keyring::closing` makes no lower floor. -/
def Edit.admitted : Edit → Nat → Prop
  | .ordinary, _ => True
  | .swap generation, held => held < generation
  | .close through, held => held < through

def Edit.floor : Edit → Nat → Nat
  | .ordinary, held => held
  | .swap _, held => held
  | .close through, _ => through

theorem Edit.raises {edit : Edit} {held : Nat} (allowed : edit.admitted held) : held ≤ edit.floor held := by
  cases edit with
  | ordinary => exact Nat.le_refl held
  | swap _ => exact Nat.le_refl held
  | close through =>
    have raised : held < through := allowed
    exact Nat.le_of_lt raised

/-- Between two instants a live copy changes its floor only as an admitted edit does. A step that leaves the copy as it
is counts as an ordinary edit. -/
def Edited (floor : List UInt8 → Nat) (r : Run) : Prop :=
  ∀ t i old j new, (r.h t).primary = .live i old → (r.h (t + 1)).primary = .live j new →
    ∃ edit : Edit, edit.admitted (floor old.payload) ∧ floor new.payload = edit.floor (floor old.payload)

/-- The copy closes every generation up to `generation`. A retired keyring closes all of them. An absent one closes
none, for it can still be created. -/
def ClosedThrough (floor : List UInt8 → Nat) (slot : Slot) (generation : Nat) : Prop :=
  match slot with
  | .absent => False
  | .retired => True
  | .live _ e => generation ≤ floor e.payload

/-- A necessary condition for a swap to land: the base that it was made from admits its generation, and is still the
copy at the primary (X-2). -/
def CanLand (floor : List UInt8 → Nat) (generation : Nat) (base current : Slot) : Prop :=
  base = current ∧ ∃ i e, base = .live i e ∧ floor e.payload < generation

variable {floor : List UInt8 → Nat}

theorem ClosedThrough.excludes {current : Slot} {generation bound : Nat} (closed : ClosedThrough floor current bound)
    (covered : generation ≤ bound) (base : Slot) : ¬ CanLand floor generation base current := by
  rintro ⟨same, i, e, live, allowed⟩
  rw [← same, live] at closed
  have held : bound ≤ floor e.payload := closed
  exact Nat.not_lt_of_ge (Nat.le_trans covered held) allowed

private theorem closed_across {before after : Slot} {bound : Nat} (grown : Advances before after)
    (edited : ∀ i old j new, before = .live i old → after = .live j new →
      ∃ edit : Edit, edit.admitted (floor old.payload) ∧ floor new.payload = edit.floor (floor old.payload))
    (closed : ClosedThrough floor before bound) : ClosedThrough floor after bound := by
  cases before with
  | absent => exact False.elim closed
  | retired =>
    rw [grown.retained]
    exact True.intro
  | live i old =>
    have held : bound ≤ floor old.payload := closed
    cases after with
    | absent =>
      rcases grown with same | higher
      · cases same
      · exact False.elim (Nat.not_lt_zero _ higher)
    | retired => exact True.intro
    | live j new =>
      obtain ⟨edit, allowed, result⟩ := edited i old j new rfl rfl
      change bound ≤ floor new.payload
      rw [result]
      exact Nat.le_trans held (Edit.raises allowed)

theorem Edited.keeps {r : Run} (edited : Edited floor r) (bound t : Nat)
    (closed : ClosedThrough floor (r.h t).primary bound) :
    ClosedThrough floor (r.h (t + 1)).primary bound :=
  closed_across (r.primary_advances (Nat.le_succ t)) (edited t) closed

theorem Edited.closed {r : Run} (edited : Edited floor r) {read now bound : Nat}
    (closed : ClosedThrough floor (r.h read).primary bound) (later : read ≤ now) :
    ClosedThrough floor (r.h now).primary bound :=
  r.primary_keeps (fun slot => ClosedThrough floor slot bound) (edited.keeps bound) closed later

/-- The exclusion begins when the close lands at the primary, even if its follow never returns. -/
theorem Edited.excludes {r : Run} (edited : Edited floor r) {read now generation bound : Nat}
    (closed : ClosedThrough floor (r.h read).primary bound) (covered : generation ≤ bound) (later : read ≤ now)
    (base : Slot) : ¬ CanLand floor generation base (r.h now).primary :=
  (edited.closed closed later).excludes covered base

/-- An edit made from an earlier copy never lands, whatever its generation is. This needs no premise on the edits. A
retirement of the exact copy that was inspected (`Change::RetireIf`) is lost in the same way. -/
theorem prepared_edit_lost (r : Run) {read now generation : Nat} {base : Slot}
    (old : rev base < rev (r.h read).primary) (later : read ≤ now) :
    ¬ CanLand floor generation base (r.h now).primary :=
  fun lands => r.stale_base base old later lands.1.symm

theorem followed_ordered {r : Run} {read done : Nat} (ok : Followed r read done) : read ≤ done := by
  cases ok <;> omega

/-- What an answered `close_swaps` or `confirm_swaps` establishes. Each commits at the key home, which follows the
primary that it read, and then reads the floor in that copy. A close whose reply was lost is found by its floor. -/
structure Closure (floor : List UInt8 → Nat) (r : Run) (bound read done : Nat) : Prop where
  positive : 0 < bound
  closed : ClosedThrough floor (r.h read).primary bound
  followed : Followed r read done

/-- The confirmation of a closure. A keyring that was gone when it closed needs no new read. Any other is read again,
followed and judged by the floor of the copy that is there now. -/
inductive Confirmation (floor : List UInt8 → Nat) (r : Run) (bound first read done : Nat) : Prop
  | gone (held : (r.h first).primary = .retired) (order : read ≤ done)
  | kept (again : Closure floor r bound read done)

theorem Confirmation.ordered {r : Run} {bound first read done : Nat}
    (confirmed : Confirmation floor r bound first read done) : read ≤ done := by
  cases confirmed with
  | gone _ order => exact order
  | kept again => exact followed_ordered again.followed

/-- A confirmation covers the particular primary that was there after the barrier. The first follow may precede it. -/
theorem Closure.current {r : Run} {bound first closed read done now : Nat}
    (receipt : Closure floor r bound first closed) (order : closed ≤ read)
    (confirmed : Confirmation floor r bound first read done) (later : done ≤ now) :
    Advances (r.h read).primary (r.h now).secondary := by
  have prior := followed_ordered receipt.followed
  have past := confirmed.ordered
  cases confirmed with
  | gone held _ =>
    have step : Advances (r.h first).primary (r.h read).primary := r.primary_advances (by omega)
    rw [held] at step
    rw [step.retained, (receipt.followed.erased held (by omega : closed ≤ now)).2]
    exact Or.inl rfl
  | kept again => exact (again.followed.covered later).2

/-- After the first follow both regions hold the closure, for good. -/
theorem Closure.holds {r : Run} (edited : Edited floor r) {bound first done now : Nat}
    (receipt : Closure floor r bound first done) (later : done ≤ now) :
    ClosedThrough floor (r.h now).primary bound ∧ ClosedThrough floor (r.h now).secondary bound :=
  receipt.followed.keeps (fun slot => ClosedThrough floor slot bound) (edited.keeps bound) receipt.closed later

/-! ## Controls

A decoder that reads the floor from the first byte stands for the opening of a keyring. -/

def firstByte (payload : List UInt8) : Nat := (payload.headD 0).toNat

/-- `Edited` is needed: the key home lets a replacement drop the floor, and then a closed generation can land. -/
theorem unedited_control :
    let closed := Slot.live ⟨0, by decide⟩ ⟨[1], [15, 7]⟩
    let dropped := Slot.live ⟨1, by decide⟩ ⟨[2], [0, 7]⟩
    Primary closed dropped ∧ ClosedThrough firstByte closed 15 ∧ CanLand firstByte 15 dropped dropped := by
  intro closed dropped
  exact ⟨.replace _ _ _ [2] [0, 7] rfl, (by decide : 15 ≤ firstByte [15, 7]),
    rfl, ⟨1, by decide⟩, ⟨[2], [0, 7]⟩, rfl, by decide⟩

/-- The same floor, but the next ordinary revision can be missing from the secondary. So an unchanged floor alone does
not confirm that revision. -/
theorem confirmation_control :
    let a := Slot.live ⟨1, by decide⟩ ⟨[1], [15, 7]⟩
    let b := Slot.live ⟨2, by decide⟩ ⟨[2], [15, 7]⟩
    Primary a b ∧ ClosedThrough firstByte b 15 ∧ ¬ Advances b a := by
  intro a b
  refine ⟨.replace _ _ _ [2] [15, 7] rfl, (by decide : 15 ≤ firstByte [15, 7]), ?_⟩
  rintro (eq | higher)
  · have same := congrArg rev eq
    exact (by decide : (3 : Nat) ≠ 2) same
  · exact (by decide : ¬ (3 : Nat) < 2) higher

/-- A swap made before the close loses on its own base and is refused on the closed one. An ordinary edit still lands
there, and so does a swap of a generation above the floor. -/
theorem rebase_control :
    let a := Slot.live ⟨0, by decide⟩ ⟨[1], [0, 7]⟩
    let b := Slot.live ⟨1, by decide⟩ ⟨[2], [15, 7]⟩
    let c := Slot.live ⟨2, by decide⟩ ⟨[3], [15, 8]⟩
    Primary a b ∧ ¬ CanLand firstByte 15 a b ∧ ¬ CanLand firstByte 15 b b ∧
      Primary b c ∧ CanLand firstByte 16 b b := by
  intro a b c
  have closed : ClosedThrough firstByte b 15 := (by decide : 15 ≤ firstByte [15, 7])
  exact ⟨.replace _ _ _ [2] [15, 7] rfl, closed.excludes (Nat.le_refl 15) a, closed.excludes (Nat.le_refl 15) b,
    .replace _ _ _ [3] [15, 8] rfl, rfl, ⟨1, by decide⟩, ⟨[2], [15, 7]⟩, rfl, by decide⟩

/-- Two primary histories can end at the same tombstone. So a swap whose reply was lost before a retirement stays
undecided, although none can land after it. -/
theorem retirement_control :
    let a := Slot.live ⟨0, by decide⟩ ⟨[1], [0, 7]⟩
    let b := Slot.live ⟨1, by decide⟩ ⟨[2], [0, 8]⟩
    Primary a b ∧ Primary b .retired ∧ Primary a .retired ∧ ¬ CanLand firstByte 15 a .retired := by
  intro a b
  have gone : ClosedThrough firstByte .retired 15 := True.intro
  exact ⟨.replace _ _ _ [2] [0, 8] rfl, .retire _ (by simp [b]), .retire _ (by simp [a]),
    gone.excludes (Nat.le_refl 15) a⟩

end RTDB.Reclaim.SwapFloor
