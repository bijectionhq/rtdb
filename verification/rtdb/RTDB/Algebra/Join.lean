/-!
# What a value raised many times reaches

The laws of `rust/crates/storage-encoding/src/algebra/join.rs`, for the floors, marks, covered cuts and envelopes that only rise
(Verus area `algebra`).
-/

namespace RTDB.Algebra

variable {α : Type _}

/-- Covering is a preorder, and a join is the least value that covers both sides. -/
structure Joins (covers : α → α → Prop) (join : α → α → α) : Prop where
  refl : ∀ a, covers a a
  through : ∀ a b c, covers a b → covers b c → covers a c
  left : ∀ a b, covers (join a b) a
  right : ∀ a b, covers (join a b) b
  least : ∀ a b high, covers high a → covers high b → covers high (join a b)

/-- What stands at `start` after each of `marks` raised it in turn. -/
def raisedBy (join : α → α → α) (start : α) (marks : List α) : α := marks.foldl join start

/-- It never falls below its start or below any raise. -/
theorem raises_cover {covers : α → α → Prop} {join : α → α → α} (law : Joins covers join) :
    ∀ (marks : List α) (start : α),
      covers (raisedBy join start marks) start ∧ ∀ mark ∈ marks, covers (raisedBy join start marks) mark
  | [], start => ⟨law.refl start, fun _ member => absurd member List.not_mem_nil⟩
  | mark :: rest, start => by
    obtain ⟨above, each⟩ := raises_cover law rest (join start mark)
    refine ⟨law.through _ _ _ above (law.left start mark), fun other member => ?_⟩
    rcases List.mem_cons.mp member with same | later
    · rw [same]
      exact law.through _ _ _ above (law.right start mark)
    · exact each other later

/-- Whatever covers the start and every raise covers what they leave. -/
theorem raises_are_least {covers : α → α → Prop} {join : α → α → α} (law : Joins covers join) {high : α} :
    ∀ (marks : List α) (start : α), covers high start → (∀ mark ∈ marks, covers high mark) →
      covers high (raisedBy join start marks)
  | [], _, above, _ => above
  | mark :: rest, start, above, each =>
    raises_are_least law rest (join start mark)
      (law.least _ _ _ above (each mark List.mem_cons_self))
      (fun other member => each other (List.mem_cons_of_mem _ member))

/-- Raises that name every one of `fewer` leave a value that covers what `fewer` leaves. -/
theorem more_marks_cover {covers : α → α → Prop} {join : α → α → α} (law : Joins covers join) {start : α}
    {fewer more : List α} (within : ∀ mark ∈ fewer, mark ∈ more) :
    covers (raisedBy join start more) (raisedBy join start fewer) :=
  raises_are_least law fewer start (raises_cover law more start).1
    (fun mark member => (raises_cover law more start).2 mark (within mark member))

/-- Raises that name the same marks end level, in any order and with any repeats. -/
theorem order_is_irrelevant {covers : α → α → Prop} {join : α → α → α} (law : Joins covers join) {start : α}
    {first second : List α} (same : ∀ mark, mark ∈ first ↔ mark ∈ second) :
    covers (raisedBy join start first) (raisedBy join start second) ∧
      covers (raisedBy join start second) (raisedBy join start first) :=
  ⟨more_marks_cover law fun mark => (same mark).mpr, more_marks_cover law fun mark => (same mark).mp⟩

/-- Control: a join that keeps the newest side covers no earlier raise. -/
theorem the_newest_mark_is_no_join : ¬ Joins (fun high low : Nat => low ≤ high) (fun _ newest => newest) :=
  fun law => Nat.not_succ_le_zero 0 (law.left 1 0)

end RTDB.Algebra
