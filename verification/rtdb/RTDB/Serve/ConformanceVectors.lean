namespace RTDB.Serve.ConformanceVectors

/-- Folded contributions survive erasure in the total fixture. -/
def keepsErased (fold : Bool) : Bool := fold

def boundFull (room : Nat) : Bool := decide (room = 0)

theorem headroom_available (room : Nat) : boundFull room = false ↔ 0 < room := by
  simp [boundFull, Nat.pos_iff_ne_zero]

/-- The crossing mutation is always disclosed, preceded only by a positive debit. -/
def debitContributors (first : Int) : List Nat :=
  if first > 0 then [0, 1] else [1]

theorem contributor_membership (first : Int) (index : Nat) :
    index ∈ debitContributors first ↔ index = 1 ∨ (index = 0 ∧ first > 0) := by
  by_cases positive : first > 0 <;> simp [debitContributors, positive, or_comm]

def priorMatches (images : Nat) : Bool := decide (images ≤ 1)

theorem point_transition (images : Nat) :
    priorMatches images = true ↔ images = 0 ∨ images = 1 := by
  simp [priorMatches] <;> omega

/-- A fixed frame leaves valid time unrestricted. A moving frame pins it to the evaluation instant. -/
def frameInstant (moving : Bool) (liveAt : Int) : Option Int :=
  if moving then some liveAt else none

theorem frame_instant_exact (moving : Bool) (liveAt instant : Int) :
    frameInstant moving liveAt = some instant ↔ moving = true ∧ liveAt = instant := by
  cases moving <;> simp [frameInstant]

/-- The frame probes lie one microsecond before, at and one microsecond after the exclusive end. -/
def frameCount (fold : Bool) (offset : Int) : Nat :=
  if fold then 1 else if offset < 0 then 1 else 0

theorem frame_boundary (offset : Int) :
    frameCount false offset = 0 ↔ 0 ≤ offset := by
  by_cases h : offset < 0 <;> simp [frameCount, h] <;> omega

def counterBounds : Int × Int := (0, 10)

theorem counter_overflow : counterBounds.1 ≤ 10 ∧ 10 ≤ counterBounds.2 ∧ 11 > counterBounds.2 := by
  decide

/-- In a little-endian WKB point, the longitude ends at byte twelve. -/
def originBytes (sign : UInt8) : List UInt8 :=
  [1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, sign, 0, 0, 0, 0, 0, 0, 0, 0]

theorem origin_sign (sign : UInt8) :
    (originBytes sign)[12]? = some sign ∧ (originBytes sign).length = 21 := by
  exact ⟨rfl, rfl⟩

def pageLimit : Nat := 32

/-- The fixture exercises an embedded zero between the tenant and its local key. -/
def home : List UInt8 :=
  "tenant".toUTF8.data.toList ++ [0] ++ "here".toUTF8.data.toList

theorem retention_exact (fold : Bool) : keepsErased fold = true ↔ fold = true := Iff.rfl

theorem page_fits (n : Nat) : n < pageLimit ↔ n ≤ 31 := by
  unfold pageLimit
  omega

theorem home_separator : home[6]? = some 0 ∧ home.length = 11 := by decide

end RTDB.Serve.ConformanceVectors
