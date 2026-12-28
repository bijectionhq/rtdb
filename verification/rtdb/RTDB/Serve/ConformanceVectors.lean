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
