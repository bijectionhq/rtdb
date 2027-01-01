set_option autoImplicit false

/-!
See spec/writer.allium.

Every position that a writer appends at is below `2 ^ 64`, and so is the position after it.

`rust/crates/writer/src/pipeline/writer/append.rs#Authority::prepare_inner` advances the next position with
`rust/crates/writer/src/pipeline/writer/append/stamped.rs#after`.
`rust/crates/writer/src/pipeline/writer/append.rs#sealed_tail` checks each frame's position with
`rust/crates/writer/src/pipeline/writer/append/stamped.rs#carries`.
Verus lifts the frame check to the group in `verification/verus/segment_boundary/laws.rs#a_group_is_stamped`.

* `fits`: along any sequence of such groups, the next position and the one after each written frame stay below `2 ^ 64`.
* `Control.the_last_position_takes_no_frame`: a group at the last position is refused.

By reading: `after` is `stamped::after`, whose Verus contract states the same bound (area `segment_boundary`), and the
position that a log starts at is a `u64`. A birth is one frame at position 1.

Lean was not run on this file.
-/

namespace RTDB.System.Construction.AppendedFrames

/-- The position after a group of `count` frames at `first`, or nothing where a `u64` cannot hold it. -/
def after (first count : Nat) : Option Nat :=
  if first + count < 2 ^ 64 then some (first + count) else none

/-- The groups that a writer appended: where it started, the positions it wrote, and its next position. -/
inductive Appended (start : Nat) : List Nat → Nat → Prop where
  | none : Appended start [] start
  | group {placed : List Nat} {next last : Nat} (before : Appended start placed next) (count : Nat)
      (left : after next count = some last) :
      Appended start (placed ++ (List.range count).map (fun i => next + i)) last

theorem after_fits {first count last : Nat} (left : after first count = some last) :
    first + count = last ∧ last < 2 ^ 64 := by
  unfold after at left
  split at left
  · next room =>
    have same := Option.some.inj left
    exact ⟨same, same ▸ room⟩
  · cases left

/-- **No append reaches position `2 ^ 64`**, and the writer can always name the position after a frame it wrote. -/
theorem fits {start next : Nat} {placed : List Nat} (starts : start < 2 ^ 64) (run : Appended start placed next) :
    next < 2 ^ 64 ∧ ∀ at_ ∈ placed, at_ + 1 < 2 ^ 64 := by
  induction run with
  | none => exact ⟨starts, fun _ held => by cases held⟩
  | @group placed next last before count left ih =>
    obtain ⟨ends, room⟩ := after_fits left
    refine ⟨room, fun at_ held => ?_⟩
    rcases List.mem_append.mp held with earlier | here
    · exact ih.2 at_ earlier
    · obtain ⟨i, inside, same⟩ := List.mem_map.mp here
      have below := List.mem_range.mp inside
      have place : next + i = at_ := same
      omega

namespace Control

theorem the_last_position_takes_no_frame : after (2 ^ 64 - 1) 1 = none := by simp [after]

end Control

end RTDB.System.Construction.AppendedFrames
