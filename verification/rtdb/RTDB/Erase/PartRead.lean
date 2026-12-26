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

def primaryTable (hold system bound : Bool) : Prop :=
  hold = false ∧ system = false ∧ bound = false

def liveBranch (dropped : Bool) : Prop := dropped = false

def generationOf : Option (Nat × Bool) → Option Nat
  | some (g, false) => some g
  | _ => none

def hasHit (prior hit : Bool) : Prop := prior = true ∨ hit = true

def imageSource {B K : Type} : Option B → Option K → Option (B × K)
  | some b, some k => some (b, k)
  | _, _ => none

def sampleWriter {Db : Type} (ancestor : Option Db) (head : Db) : Db := ancestor.getD head

/-- An attachment remains visible as the remainder of the unit column is decoded. -/
theorem later_units_keep_the_match {prior hit : Bool} (found : hasHit prior hit) (later : Bool) :
    hasHit (prior || hit) later := by
  exact Or.inl (by simpa [hasHit] using found)

/-- An image cannot use the definition of a later generation or inherit the reader's basis. -/
theorem held_image_provenance {B K : Type} {hold system bound : Bool}
    {branch : Option (Nat × Bool)} {basis : Option B} {key : Option K} {g : Nat} {b : B} {k : K}
    (primary : primaryTable hold system bound) (selected : generationOf branch = some g)
    (read : imageSource basis key = some (b, k)) :
    hold = false ∧ system = false ∧ bound = false ∧
      (∃ d, branch = some (g, d) ∧ liveBranch d) ∧ basis = some b ∧ key = some k := by
  refine ⟨primary.1, primary.2.1, primary.2.2, ?_, ?_⟩
  · cases branch with
    | none => simp [generationOf] at selected
    | some row =>
      obtain ⟨n, d⟩ := row
      cases d with
      | true => simp [generationOf] at selected
      | false =>
        have same : n = g := by simpa [generationOf] using selected
        exact ⟨false, by rw [same], rfl⟩
  · cases basis <;> cases key <;> simpa [imageSource] using read

theorem inherited_sample_keeps_its_writer {Db : Type} {ancestor head : Db}
    (foreign : ancestor ≠ head) : sampleWriter (some ancestor) head ≠ head := foreign

#print axioms later_units_keep_the_match
#print axioms held_image_provenance
#print axioms inherited_sample_keeps_its_writer

end RTDB.Erase.PartRead
