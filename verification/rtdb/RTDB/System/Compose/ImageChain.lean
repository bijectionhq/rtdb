import RTDB.System.Compose.CrashRecovery

set_option autoImplicit false

/-!
See spec/writer.allium.

A checkpoint's image is the fold of exactly the records whose keeper chain digest the checkpoint names.

Logkeeper states this as its IMAGES premise and drops a segment on the strength of it. `CrashRecovery.Step.put` takes it
as `correct`. `faithful` derives it here for one segment, from three facts:

* `Names`: the checkpoint's digest is the segment's keeper chain through `through` (`Checkpoint::verify_evidence`).
* `Consumed`: the fold that made the image took `seen`, and the packets that carried `seen` end on that same digest
  (`log/src/segment_log/consumed.rs` `ConsumedTo::admits`, asked by `certify_root`, `writerless_boundary` and
  `park_cold`). `Consumed.packet` is `ConsumedTo::extends`, one packet further.
* `Injective`: the chain step has no collision, which Logkeeper assumes as `ChainInjective`.

`parent` is the state below the segment. For a segment that continues another it is the image at the sealed end, so the
law applies along a roll. For a fork child or a loss successor it is the parent's image, and `successor` states the law
over the child's own log. `CrashRecovery.crash_anywhere` then holds with that image as `init`.

`Control.position_is_not_enough` is a checkpoint chosen by position alone.

Premise of a use: `ConsumedTo` is `None` for records the writer applies from its own acknowledged group, and then
nothing compares. The records of such a group are bound to the packets it sent (`PacketSettlement::settled_end`).
No link area ties these definitions to the Rust code.
-/

namespace RTDB.System.Compose.ImageChain

open CrashRecovery (Image Faithful)

variable {E S R C : Type}

def chain (H : C → E → C) (base : C) (records : List E) : C := records.foldl H base

def Injective (H : C → E → C) : Prop := ∀ a b x y, H a x = H b y → a = b ∧ x = y

theorem chain_injective {H : C → E → C} (inj : Injective H) :
    ∀ (xs ys : List E) (a b : C), xs.length = ys.length → chain H a xs = chain H b ys → a = b ∧ xs = ys := by
  intro xs
  induction xs with
  | nil =>
    intro ys a b size same
    cases ys with
    | nil => exact ⟨same, rfl⟩
    | cons y ys => simp at size
  | cons x xs ih =>
    intro ys a b size same
    cases ys with
    | nil => simp at size
    | cons y ys =>
      have shorter : xs.length = ys.length := by simpa using size
      obtain ⟨head, tail⟩ := ih ys (H a x) (H b y) shorter same
      obtain ⟨before, first⟩ := inj a b x y head
      exact ⟨before, by rw [first, tail]⟩

structure Checkpoint (C : Type) where
  through : Nat
  chain : C

/-- `cp` names the chain of the segment that holds the records of `log` after the first `start`. -/
structure Names (H : C → E → C) (base : C) (start : Nat) (log : List E) (cp : Checkpoint C) : Prop where
  above : start ≤ cp.through
  held : cp.through ≤ log.length
  digest : chain H base ((log.take cp.through).drop start) = cp.chain

/-- The fold took `seen` from the state `parent` at `start` and stands on the digest `cp` names. -/
structure Consumed (H : C → E → C) (base : C) (step : S → E → S) (parent : S) (start : Nat) (seen : List E)
    (state : S) (cp : Checkpoint C) : Prop where
  fold : state = seen.foldl step parent
  position : start + seen.length = cp.through
  digest : chain H base seen = cp.chain

/-- A packet that opens on the digest the fold stands on moves it to the digest the packet ends on. -/
theorem Consumed.packet {H : C → E → C} {base : C} {step : S → E → S} {parent : S} {start : Nat} {seen : List E}
    {state : S} {cp : Checkpoint C} (before : Consumed H base step parent start seen state cp) (records : List E) :
    Consumed H base step parent start (seen ++ records) (records.foldl step state)
      ⟨cp.through + records.length, chain H cp.chain records⟩ := by
  refine ⟨?_, ?_, ?_⟩
  · rw [List.foldl_append, ← before.fold]
  · show start + (seen ++ records).length = cp.through + records.length
    rw [List.length_append, ← before.position, Nat.add_assoc]
  · show (seen ++ records).foldl H base = chain H cp.chain records
    rw [List.foldl_append, ← before.digest]
    rfl

/-- The fold took exactly the records the checkpoint names. -/
theorem consumed_exactly {H : C → E → C} (inj : Injective H) {base : C} {step : S → E → S} {parent : S} {start : Nat}
    {log seen : List E} {state : S} {cp : Checkpoint C} (names : Names H base start log cp)
    (consumed : Consumed H base step parent start seen state cp) : seen = (log.take cp.through).drop start := by
  have size : seen.length = ((log.take cp.through).drop start).length := by
    have held := names.held
    have position := consumed.position
    rw [List.length_drop, List.length_take, Nat.min_eq_left held]
    omega
  exact (chain_injective inj seen _ base base size (consumed.digest.trans names.digest.symm)).2

/-- The image is the fold of every record of the log through the checkpoint, given that `parent` is the fold of those
below the segment. This is `correct` of `CrashRecovery.Step.put`. -/
theorem faithful {H : C → E → C} (inj : Injective H) {base : C} {image : Image S R} {step : S → E → S} {init parent : S}
    {start : Nat} {log seen : List E} {r : R} {cp : Checkpoint C} (below : parent = (log.take start).foldl step init)
    (names : Names H base start log cp) (cut : image.cut r = cp.through)
    (consumed : Consumed H base step parent start seen (image.state r) cp) : Faithful image step init log r := by
  refine ⟨?_, ?_⟩
  · rw [cut]
    exact names.held
  · have prefixed : log.take start = (log.take cp.through).take start := by
      rw [List.take_take, Nat.min_eq_left names.above]
    rw [consumed.fold, consumed_exactly inj names consumed, below, prefixed, ← List.foldl_append,
      List.take_append_drop, cut]

/-- A fork child or a loss successor: its image is its parent's image and then the records of its own log. -/
theorem successor {H : C → E → C} (inj : Injective H) {base : C} {image : Image S R} {step : S → E → S} {parent : S}
    {log seen : List E} {r : R} {cp : Checkpoint C} (names : Names H base 0 log cp) (cut : image.cut r = cp.through)
    (consumed : Consumed H base step parent 0 seen (image.state r) cp) : Faithful image step parent log r :=
  faithful inj rfl names cut consumed

namespace Control

/-- The state is the list of records, so a wrong record shows. -/
def keep (state : List Bool) (record : Bool) : List Bool := state ++ [record]

def image : Image (List Bool) Unit := ⟨fun _ => 1, fun _ => [false]⟩

/-- The log holds `true` at position 1. The checkpoint names its chain there. The image folded one record, so it stands at
the checkpoint's position, but the record was another one: a drop at that checkpoint loses an acknowledged write. -/
theorem position_is_not_enough :
    Names keep [] 0 [true] ⟨1, [true]⟩ ∧ image.state () = [false].foldl keep [] ∧ image.cut () = 1 ∧
      ¬ Faithful image keep [] [true] () := by
  refine ⟨⟨Nat.zero_le 1, Nat.le_refl 1, rfl⟩, rfl, rfl, ?_⟩
  intro correct
  have same : [false] = [true] := correct.2
  exact absurd same (by decide)

end Control

end RTDB.System.Compose.ImageChain
