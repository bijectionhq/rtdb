namespace RTDB.Transaction.StoredWords

def compareTag (code : Int) (isEq isNe isLt isLe isGt isGe : Bool) : Prop :=
  (code = 1 ↔ isEq = true) ∧
  (code = 2 ↔ isNe = true) ∧
  (code = 3 ↔ isLt = true) ∧
  (code = 4 ↔ isLe = true) ∧
  (code = 5 ↔ isGt = true) ∧
  (code = 6 ↔ isGe = true)

theorem compareTag_recognized (code : Int) (isEq isNe isLt isLe isGt isGe : Bool) (h : compareTag code isEq isNe isLt isLe isGt isGe) :
    (isEq = true ∨ isNe = true ∨ isLt = true ∨ isLe = true ∨ isGt = true ∨ isGe = true) ↔ 1 ≤ code ∧ code ≤ 6 := by
  unfold compareTag at h
  obtain ⟨h1, h2, h3, h4, h5, h6⟩ := h
  rw [← h1, ← h2, ← h3, ← h4, ← h5, ← h6]
  omega

def sideTag (code : Int) (isAfter isThrough : Bool) : Prop :=
  (code = 1 ↔ isAfter = true) ∧
  (code = 2 ↔ isThrough = true)

theorem sideTag_recognized (code : Int) (isAfter isThrough : Bool) (h : sideTag code isAfter isThrough) :
    (isAfter = true ∨ isThrough = true) ↔ 1 ≤ code ∧ code ≤ 2 := by
  unfold sideTag at h
  obtain ⟨h1, h2⟩ := h
  rw [← h1, ← h2]
  omega

def overflowTag (code : Int) (isRefuse isClamp : Bool) : Prop :=
  (code = 1 ↔ isRefuse = true) ∧
  (code = 2 ↔ isClamp = true)

theorem overflowTag_recognized (code : Int) (isRefuse isClamp : Bool) (h : overflowTag code isRefuse isClamp) :
    (isRefuse = true ∨ isClamp = true) ↔ 1 ≤ code ∧ code ≤ 2 := by
  unfold overflowTag at h
  obtain ⟨h1, h2⟩ := h
  rw [← h1, ← h2]
  omega

def expiryTag (code : Int) (isDrop isFold : Bool) : Prop :=
  (code = 0 ↔ isDrop = true) ∧
  (code = 1 ↔ isFold = true)

theorem expiryTag_recognized (code : Int) (isDrop isFold : Bool) (h : expiryTag code isDrop isFold) :
    (isDrop = true ∨ isFold = true) ↔ 0 ≤ code ∧ code ≤ 1 := by
  unfold expiryTag at h
  obtain ⟨h0, h1⟩ := h
  rw [← h0, ← h1]
  omega

def branchTag (code : Int) (isPrimary isAlternative : Bool) : Prop :=
  (code = 1 ↔ isPrimary = true) ∧
  (code = 2 ↔ isAlternative = true)

theorem branchTag_recognized (code : Int) (isPrimary isAlternative : Bool) (h : branchTag code isPrimary isAlternative) :
    (isPrimary = true ∨ isAlternative = true) ↔ 1 ≤ code ∧ code ≤ 2 := by
  unfold branchTag at h
  obtain ⟨h1, h2⟩ := h
  rw [← h1, ← h2]
  omega

def minimumArmTag (code : Int) (isAbsolute isCommitRelative : Bool) : Prop :=
  (code = 1 ↔ isAbsolute = true) ∧
  (code = 2 ↔ isCommitRelative = true)

theorem minimumArmTag_recognized (code : Int) (isAbsolute isCommitRelative : Bool) (h : minimumArmTag code isAbsolute isCommitRelative) :
    (isAbsolute = true ∨ isCommitRelative = true) ↔ 1 ≤ code ∧ code ≤ 2 := by
  unfold minimumArmTag at h
  obtain ⟨h1, h2⟩ := h
  rw [← h1, ← h2]
  omega

def timeUnitTag (code : Int) (isSecond isMillisecond isMicrosecond isNanosecond : Bool) : Prop :=
  (code = 1 ↔ isSecond = true) ∧
  (code = 2 ↔ isMillisecond = true) ∧
  (code = 3 ↔ isMicrosecond = true) ∧
  (code = 4 ↔ isNanosecond = true)

theorem timeUnitTag_recognized (code : Int) (isSecond isMillisecond isMicrosecond isNanosecond : Bool) (h : timeUnitTag code isSecond isMillisecond isMicrosecond isNanosecond) :
    (isSecond = true ∨ isMillisecond = true ∨ isMicrosecond = true ∨ isNanosecond = true) ↔ 1 ≤ code ∧ code ≤ 4 := by
  unfold timeUnitTag at h
  obtain ⟨h1, h2, h3, h4⟩ := h
  rw [← h1, ← h2, ← h3, ← h4]
  omega

def versionFields (stamp : Int) (position ordinal : Nat) (time : Option Int) (written index : Option Nat) : Prop :=
  (time, written, index) = (some stamp, some position, some ordinal)

theorem versionFields_injective {s t : Int} {p q i j : Nat} {time : Option Int} {written index : Option Nat}
    (a : versionFields s p i time written index) (b : versionFields t q j time written index) :
    s = t ∧ p = q ∧ i = j := by
  unfold versionFields at a b
  simpa using a.symm.trans b

def minimumTerms (atMicros offset : Int) (absolute relative : Option Int) : Prop :=
  (absolute, relative) = (some atMicros, some offset)

theorem minimumTerms_injective {a b x y : Int} {absolute relative : Option Int}
    (h : minimumTerms a x absolute relative) (k : minimumTerms b y absolute relative) :
    a = b ∧ x = y := by
  unfold minimumTerms at h k
  simpa using h.symm.trans k

def deadlineOrdinal (ordinal : Nat) (recorded : Option Nat) : Prop :=
  recorded = some ordinal

theorem deadlineOrdinal_unique {i j : Nat} {recorded : Option Nat}
    (h : deadlineOrdinal i recorded) (k : deadlineOrdinal j recorded) : i = j :=
  Option.some.inj (h.symm.trans k)

def selectedSchedule (selected armed : Bool) : Prop :=
  selected = true → armed = true

theorem unarmed_iff_no_selection (selected : Bool) :
    selectedSchedule selected false ↔ selected = false := by
  cases selected <;> simp [selectedSchedule]

end RTDB.Transaction.StoredWords
