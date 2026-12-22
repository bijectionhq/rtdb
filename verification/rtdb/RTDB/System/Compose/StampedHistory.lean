import RTDB.Core.History.Time
import RTDB.Read.FileReach
import RTDB.System.Compose.Database

set_option autoImplicit false

/-!
# RTDB.System.Compose.StampedHistory

Along a served history, the frames that carry table events come in commit order: each starts strictly later and sits
at a higher position than every earlier one (`monotone`), and a frame's events carry its time and its position
(`stamps`). Bijection's `SpineStore` takes both as premises (`Monotone`, `Stamps`) to order the fold's rows for a scan.

They follow from what the writer does:

* `Stamped`: the writer stamps each batch with `system_time::assign` over the previous batch's time as predecessor
  (Verus `system_time`, link area `system_time` to `History.Time.assign`), which is strictly later
  (`History.Time.assign_strict`).
* `Positioned`: each slot holds the frame of its position, as `RTDBSubstrate.frameAtPosition` states for every run of
  the model (`Positioned 0`).
* `eventsOf`: a batch frame's events of one table, each put or delete at the batch's time and ranked by the frame's
  position (`EventHeader::precedence`: system time first, then position).

Only batch frames carry events, so the order is stated over `batchFrames`; a frame of another entry (a claim, a
publication) decodes to no event. `Compose.WriterClock` derives `Stamped` for every history a writer leaves.
-/

namespace RTDB.System.Compose.StampedHistory

open RTDB.Core
open RTDB.Read.FileReach (Event)

variable {V : Type}

/-- A frame's commit time: its batch's time. Other frames carry no table event. -/
def frameTime (f : Framed V) : Int :=
  match f.stored.entry with
  | .batch b => b.t
  | _ => tMin

/-- The batch frames of a history, in order. -/
def batchFrames : List (Database.Slot V) → List (Framed V)
  | [] => []
  | none :: rest => batchFrames rest
  | some f :: rest => if f.stored.entry.isBatch then f :: batchFrames rest else batchFrames rest

/-- The writer stamped every batch of the history: `assign` accepted its time over the previous batch's time. -/
def Stamped : Option Int → List (Database.Slot V) → Prop
  | _, [] => True
  | previous, none :: rest => Stamped previous rest
  | previous, some f :: rest =>
    if f.stored.entry.isBatch then
      (∃ lead request, History.Time.assign lead previous request = .ok (frameTime f)) ∧
        Stamped (some (frameTime f)) rest
    else Stamped previous rest

/-- Slot `i` of a history that starts after position `n` holds the frame of position `n + i + 1`. -/
def Positioned (n : Nat) (h : List (Database.Slot V)) : Prop :=
  ∀ i f, h[i]? = some (some f) → f.pos = n + i + 1

theorem positioned_tail {n : Nat} {x : Database.Slot V} {rest : List (Database.Slot V)}
    (placed : Positioned n (x :: rest)) : Positioned (n + 1) rest := fun i f found => by
  have := placed (i + 1) f (by simpa using found)
  omega

theorem positioned_head {n : Nat} {f : Framed V} {rest : List (Database.Slot V)}
    (placed : Positioned n (some f :: rest)) : f.pos = n + 1 := by
  have := placed 0 f (by simp)
  omega

/-- Every batch frame of a history stamped after `t` and placed after `n` is later than both. -/
theorem later_than : ∀ (h : List (Database.Slot V)) (t : Int) (n : Nat), Stamped (some t) h → Positioned n h →
    ∀ g ∈ batchFrames h, t < frameTime g ∧ n < g.pos
  | [], _, _, _, _, g, member => by simp [batchFrames] at member
  | none :: rest, t, n, stamped, placed, g, member => by
    have := later_than rest t (n + 1) stamped (positioned_tail placed) g member
    omega
  | some f :: rest, t, n, stamped, placed, g, member => by
    have here := positioned_head placed
    by_cases batch : f.stored.entry.isBatch = true
    · simp only [Stamped] at stamped
      rw [ite_eq_left batch] at stamped
      obtain ⟨⟨_, _, assigned⟩, after⟩ := stamped
      have strict := History.Time.assign_strict assigned
      simp only [batchFrames] at member
      rw [ite_eq_left batch] at member
      rcases List.mem_cons.mp member with same | later
      · subst same
        rw [here]
        exact ⟨strict, Nat.lt_succ_self n⟩
      · have h := later_than rest (frameTime f) (n + 1) after (positioned_tail placed) g later
        exact ⟨Int.lt_trans strict h.1, Nat.lt_trans (Nat.lt_succ_self n) h.2⟩
    · simp only [Stamped] at stamped
      rw [ite_eq_right batch] at stamped
      simp only [batchFrames] at member
      rw [ite_eq_right batch] at member
      have := later_than rest t (n + 1) stamped (positioned_tail placed) g member
      omega

/-- **Along a stamped history, a later batch frame starts strictly later and sits strictly higher** (Bijection
`SpineStore.Monotone` on the frames that carry events). -/
theorem monotone : ∀ (h : List (Database.Slot V)) (previous : Option Int) (n : Nat), Stamped previous h →
    Positioned n h → (batchFrames h).Pairwise (fun a b => frameTime a < frameTime b ∧ a.pos < b.pos)
  | [], _, _, _, _ => List.Pairwise.nil
  | none :: rest, previous, n, stamped, placed => monotone rest previous (n + 1) stamped (positioned_tail placed)
  | some f :: rest, previous, n, stamped, placed => by
    by_cases batch : f.stored.entry.isBatch = true
    · simp only [Stamped] at stamped
      rw [ite_eq_left batch] at stamped
      obtain ⟨_, after⟩ := stamped
      have here := positioned_head placed
      simp only [batchFrames]
      rw [ite_eq_left batch]
      refine List.pairwise_cons.mpr ⟨fun g member => ?_,
        monotone rest (some (frameTime f)) (n + 1) after (positioned_tail placed)⟩
      have h := later_than rest (frameTime f) (n + 1) after (positioned_tail placed) g member
      rw [here]
      exact ⟨h.1, h.2⟩
    · simp only [Stamped] at stamped
      rw [ite_eq_right batch] at stamped
      simp only [batchFrames]
      rw [ite_eq_right batch]
      exact monotone rest previous (n + 1) stamped (positioned_tail placed)

/-- The model's runs place every frame at its position (`RTDBSubstrate.frameAtPosition`), so a stamped served history
is monotone from its first slot. -/
theorem served_monotone {h : List (Database.Slot V)} (stamped : Stamped none h)
    (atPosition : ∀ index frame, h[index]? = some (some frame) → frame.pos = index + 1) :
    (batchFrames h).Pairwise (fun a b => frameTime a < frameTime b ∧ a.pos < b.pos) :=
  monotone h none 0 stamped fun i f found => by
    have := atPosition i f found
    omega

/-! ## The events of a frame -/

/-- The events of `table` in a frame: each put or delete of its batch, at the batch's time and ranked by the frame's
position. Other entries carry none. -/
def eventsOf (iidOf : Iid → Nat) (table : TableRef) (f : Framed V) : List Event :=
  match f.stored.entry with
  | .batch b => b.ops.filterMap fun op =>
      match op with
      | .put t iid valid _ => if t = table then some ⟨iidOf iid, valid.lo, valid.hi, b.t, f.pos⟩ else none
      | .delete t iid valid => if t = table then some ⟨iidOf iid, valid.lo, valid.hi, b.t, f.pos⟩ else none
      | _ => none
  | _ => []

/-- **A frame's events carry its time and its position** (Bijection `SpineStore.Stamps`, with `time := frameTime` and
`rank := Framed.pos`). -/
theorem stamps (iidOf : Iid → Nat) (table : TableRef) (f : Framed V) :
    ∀ e ∈ eventsOf iidOf table f, e.start = frameTime f ∧ e.order = f.pos := by
  unfold eventsOf frameTime
  cases f.stored.entry with
  | batch b =>
    try dsimp only
    intro e member
    obtain ⟨_op, _, made⟩ := List.mem_filterMap.mp member
    split at made
    · split at made
      · cases made
        exact ⟨rfl, rfl⟩
      · cases made
    · split at made
      · cases made
        exact ⟨rfl, rfl⟩
      · cases made
    · cases made
  | _ =>
    intro e member
    simp at member

/-- Control: a writer that reused its predecessor's time would not be stamped; `assign` refuses it. -/
theorem a_repeated_time_is_not_stamped (lead : Option Nat) (request : History.Time.TimeReq) :
    History.Time.assign lead (some (5 : Int)) request ≠ .ok 5 :=
  fun assigned => Int.lt_irrefl 5 (History.Time.assign_strict assigned)

#print axioms monotone
#print axioms served_monotone
#print axioms stamps

end RTDB.System.Compose.StampedHistory
