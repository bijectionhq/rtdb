namespace RTDB.Repr.FoldPresence

/-- An explicit choice of no limit still carries a tag inside a message. -/
def limitKnown (envelope tag : Bool) : Prop := (envelope, tag) = (true, true)

def spanKnown (start endTag : Bool) : Prop := (start, endTag) = (true, true)

def rangeKnown (lower upper time : Bool) : Prop := (lower, upper, time) = (true, true, true)

inductive Mark where
  | absent
  | complete
  | torn
  deriving DecidableEq

def classify : Bool → Bool → Bool → Mark
  | false, false, false => .absent
  | true, true, true => .complete
  | _, _, _ => .torn

def markComplete (t v o : Bool) : Prop := classify t v o = .complete
def markAbsent (t v o : Bool) : Prop := classify t v o = .absent

theorem torn_iff_disagreement (t v o : Bool) :
    classify t v o = .torn ↔ t ≠ v ∨ v ≠ o := by
  cases t <;> cases v <;> cases o <;> decide

theorem partial_mark_is_neither (t v o : Bool) (h : t ≠ v ∨ v ≠ o) :
    ¬markAbsent t v o ∧ ¬markComplete t v o := by
  simp [markAbsent, markComplete, (torn_iff_disagreement t v o).mpr h]

theorem missing_limit_loses_range (e tag upper time : Bool) (lost : e = false ∨ tag = false) :
    ¬rangeKnown (e && tag) upper time := by
  rcases lost with h | h <;> simp [rangeKnown, h]

theorem explicit_unbounded (u t : Bool) :
    limitKnown true true ∧ spanKnown true true ∧ (rangeKnown true u t ↔ u = true ∧ t = true) := by
  simp [limitKnown, spanKnown, rangeKnown]

end RTDB.Repr.FoldPresence
