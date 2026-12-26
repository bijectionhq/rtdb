namespace RTDB.Erase.PartRead

def imageRequired (copies hold : Bool) : Prop := copies = true ∨ hold = true

def mayLimitHistory (changed system : Bool) : Prop := changed = false ∧ system = false

def rowComplete (named loaded beyond : Nat) : Prop := named = loaded ∧ beyond = 0

theorem a_limited_read_is_ordinary {copies hold changed system : Bool}
    (names : ¬ imageRequired copies hold) (limited : mayLimitHistory changed system) :
    copies = false ∧ hold = false ∧ changed = false ∧ system = false := by
  simp [imageRequired] at names
  exact ⟨names.1, names.2, limited⟩

theorem a_completed_row_names_all_versions {named loaded beyond : Nat}
    (done : rowComplete named loaded beyond) : named = loaded + beyond := by
  rw [done.2, Nat.add_zero, done.1]

theorem a_prefix_can_leave_work : ¬ rowComplete 1 1 1 := by
  simp [rowComplete]

def removePosting (remaining : Option Bool) : Prop := remaining = some false

theorem uncertain_or_carried_stays (remaining : Option Bool)
    (protectedUnit : remaining = none ∨ remaining = some true) : ¬ removePosting remaining := by
  rcases protectedUnit with rfl | rfl <;> simp [removePosting]

end RTDB.Erase.PartRead
