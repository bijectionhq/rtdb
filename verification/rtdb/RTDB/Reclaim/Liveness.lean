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

/-- A discovery round in cursor order, before reordering the selected window for
    oldest-first execution. No disposition or successful publication is required. -/
theorem attempt_or_advance {α : Type} (before rest : List α) (target : α) (budget : Nat)
    (positive : 0 < budget) :
    target ∈ (before ++ target :: rest).take budget ∨
      ((before ++ target :: rest).drop budget = before.drop budget ++ target :: rest ∧
       (before.drop budget).length < before.length ∧
       (before.drop budget).length + budget = before.length) := by
  induction before generalizing budget with
  | nil =>
    cases budget with
    | zero => omega
    | succ n => simp
  | cons first tail ih =>
    cases budget with
    | zero => omega
    | succ n =>
      cases n with
      | zero => right; simp
      | succ n =>
        rcases ih (n + 1) (by omega) with hit | ⟨suffix, smaller, count⟩
        · left
          exact List.mem_cons_of_mem _ hit
        · right
          refine ⟨suffix, ?_, ?_⟩
          · exact Nat.lt_trans smaller (Nat.lt_succ_self _)
          · exact congrArg Nat.succ count

/-- Failed attempts and arrivals behind the target can be appended in any order.
    New names inserted ahead are charged explicitly against the rank decrease. -/
theorem attempt_rank_with_arrivals {α : Type} (before arrivals : List α) (budget : Nat)
    (full : budget ≤ before.length) (bounded : arrivals.length < budget) :
    (before.drop budget ++ arrivals).length < before.length := by
  rw [List.length_append, List.length_drop]
  omega

/-- Terminal saw_work and live incomplete reconciliation both accumulate by disjunction.
    Even a suffix consisting entirely of empty pages cannot clear an earlier failure. -/
theorem dirty_suffix_cannot_certify (pages : List Bool) :
    pages.foldl (fun dirty page => dirty || page) true = true := by
  induction pages with
  | nil => rfl
  | cons page rest ih => simpa using ih

theorem fixed_prefix_starves :
    16 ∉ (List.range 17).take 16 := by decide

end RTDB.Reclaim
