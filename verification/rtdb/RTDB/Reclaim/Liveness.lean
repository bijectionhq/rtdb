import RTDB.Reclaim.Safety

namespace RTDB.Reclaim

theorem grant_enabled {s : State} {epoch : Epoch} (installed : Installed s epoch)
    (inv : s.inv) {x : Name} (eligible : s.grantable x) :
    ∃ after, apply s (some epoch) (.grant [x]) = .ok after ∧ after.granted x := by
  classical
  let after : State := { s with granted := fun y => s.granted y ∨ y ∈ [x] ∧ s.grantable y }
  have safe : after.safe := by
    intro y live closed
    rcases closed with (granted | new) | dead
    · exact inv.1 y live (Or.inl granted)
    · exact new.2.2.1 live
    · exact inv.1 y live (Or.inr dead)
  have noTrim : after.noTrimmed := inv.2.1
  have invariant : after.inv := ⟨safe, noTrim, fun y h => Or.inl (inv.2.2 y h)⟩
  have keeps : s.recovery → after.recovery := fun h => h
  have authorized : s.epoch = some epoch := installed
  refine ⟨after, ?_, Or.inr ⟨by simp, eligible⟩⟩
  apply apply_of_draft _ _ invariant keeps
  · simp [Op.fenced, Op.writerOnly, authorized]
  · rfl

theorem settle_enabled {s : State} {x : Name} (inv : s.inv)
    (granted : s.granted x) :
    ∃ after, apply s none (.settle x) = .ok after ∧ after.dead x := by
  classical
  let after : State := { s with dead := fun y => s.dead y ∨ y = x }
  have safe : after.safe := by
    intro y live closed
    rcases closed with previously | priorDead | rfl
    · exact inv.1 y live (Or.inl previously)
    · exact inv.1 y live (Or.inr priorDead)
    · exact inv.1 _ live (Or.inl granted)
  have invariant : after.inv := by
    refine ⟨safe, inv.2.1, ?_⟩
    intro y dead
    rcases dead with old | rfl
    · exact inv.2.2 y old
    · exact granted
  have keeps : s.recovery → after.recovery := fun h => h
  refine ⟨after, ?_, Or.inr rfl⟩
  apply apply_of_draft _ _ invariant keeps
  · rfl
  · simp [draft, granted, after]

theorem variant_decreases (unsettled : List Name) (name : Name) (member : name ∈ unsettled) :
    (unsettled.filter (fun x => decide (x ≠ name))).length < unsettled.length := by
  induction unsettled with
  | nil => contradiction
  | cons first tail ih =>
    by_cases same : first = name
    · subst first
      have bounded := List.length_filter_le (fun x => decide (x ≠ name)) tail
      have excluded : ¬ (decide (name ≠ name) : Bool) := by simp
      rw [List.filter_cons_of_neg (p := fun x => decide (x ≠ name)) excluded]
      exact Nat.lt_succ_of_le bounded
    · have remain : name ∈ tail := (List.mem_cons.mp member).resolve_left (Ne.symm same)
      have smaller := ih remain
      have kept : decide (first ≠ name) = true := decide_eq_true same
      rw [List.filter_cons_of_pos (p := fun x => decide (x ≠ name)) kept]
      exact Nat.succ_lt_succ smaller

end RTDB.Reclaim
