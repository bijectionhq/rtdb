namespace RTDB.Serve.ConformanceVectors

/-- Folded contributions survive erasure in the total fixture. -/
def keepsErased (fold : Bool) : Bool := fold

def boundFull (room : Nat) : Bool := decide (room = 0)

theorem headroom_available (room : Nat) : boundFull room = false ↔ 0 < room := by
  simp [boundFull, Nat.pos_iff_ne_zero]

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
