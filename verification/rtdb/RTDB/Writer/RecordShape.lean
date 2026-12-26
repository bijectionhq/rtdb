import RTDB.Erase.NamingEntries

namespace RTDB.Writer.RecordShape

def noUnits (count : Option Nat) : Prop := count = some 0

def putUnits (count : Option Nat) (receipt posts : Bool) : Prop :=
  noUnits count ∨ (count ≠ none ∧ (receipt = true ∨ posts = true))

def deleteUnits (count : Nat) (posts : Bool) : Prop :=
  count = 0 ∨ posts = true

theorem malformed_attachment (receipt posts : Bool) :
    ¬ noUnits none ∧ ¬ putUnits none receipt posts := by
  simp [putUnits, noUnits]

/-- In the row history, excluding receipt dependencies, the append check supplies the index premise
    of the naming law for every put and delete. -/
theorem checked_rows_are_posted {Table Unit : Type} {indexed : Table → Bool}
    {log : Nat → List (RTDB.Erase.NamingEntries.Change Table Unit)}
    {posting : Table → Unit → Nat → Prop} {first : Nat}
    (admitted : ∀ v, first ≤ v → ∀ c ∈ log v,
      putUnits (some c.2.length) false (indexed c.1) ∨ deleteUnits c.2.length (indexed c.1))
    (posts : ∀ v, ∀ c ∈ log v, indexed c.1 = true → ∀ u ∈ c.2, posting c.1 u v)
    {v : Nat} (recent : first ≤ v) {c : RTDB.Erase.NamingEntries.Change Table Unit}
    (listed : c ∈ log v) {u : Unit} (carried : u ∈ c.2) : posting c.1 u v := by
  have checked : ∀ t, first ≤ t → ∀ change ∈ log t, change.2 ≠ [] → indexed change.1 = true := by
    intro t since change inLog nonempty
    have ok := admitted t since change inLog
    simpa [putUnits, deleteUnits, noUnits, List.length_eq_zero_iff, nonempty] using ok
  exact RTDB.Erase.NamingEntries.every_unit_is_posted
    (indexed := fun table => indexed table = true) checked posts recent listed carried

def freshMint (replayed refused : Bool) (prior : Nat) : Prop :=
  replayed = false ∧ refused = false ∧ prior = 0

def mintHeader (refused : Bool) (position database founder : Nat) (stamped ordered : Bool) : Prop :=
  refused = false ∧ 0 < position ∧ 0 < database ∧ 0 < founder ∧ stamped = true ∧ ordered = true

def mintMember (sameFounder sameBasis : Bool) (minted committed expiry common : Int) (written : Bool) : Prop :=
  sameFounder = true ∧ sameBasis = true ∧ minted = committed ∧ expiry = common ∧ minted < expiry ∧ written = true

/-- Every member of a newly admitted mint shares one exclusive deadline after the ordered time. -/
theorem fresh_batch {replayed refused stamped ordered : Bool} {prior position database founder : Nat}
    {committed common : Int}
    (fresh : freshMint replayed refused prior)
    (header : mintHeader refused position database founder stamped ordered)
    (members : List (Int × Int)) (nonempty : members ≠ [])
    (valid : ∀ member ∈ members, mintMember true true member.1 committed member.2 common true) :
    replayed = false ∧ prior = 0 ∧ 0 < position ∧ ordered = true ∧ committed < common ∧
      ∀ member ∈ members, member = (committed, common) := by
  have window : committed < common := by
    cases members with
    | nil => exact False.elim (nonempty rfl)
    | cons head tail =>
      have h := valid head (by simp)
      unfold mintMember at h
      omega
  refine ⟨fresh.1, fresh.2.2, header.2.1, header.2.2.2.2.2, window, ?_⟩
  intro member held
  have h := valid member held
  exact Prod.ext h.2.2.1 h.2.2.2.1

def textSection (sameCut admitted : Bool) : Prop :=
  sameCut = true ∧ admitted = true

def correction (erases sameCut admitted covered : Bool) : Prop :=
  textSection sameCut admitted ∧ erases = true ∧ covered = true

def addresses (position version database owner : Nat) : Prop :=
  position = version ∧ database = owner

/-- Even an empty correction needs a real erase and a schema admitted at the same cut.
    Any address evidence accompanying it fixes both coordinates of that record. -/
theorem correction_bound {erases sameCut admitted covered : Bool}
    {position version database owner : Nat}
    (ok : correction erases sameCut admitted covered)
    (localAddress : addresses position version database owner) :
    erases = true ∧ sameCut = true ∧ admitted = true ∧ covered = true ∧
      (version, owner) = (position, database) :=
  ⟨ok.2.1, ok.1.1, ok.1.2, ok.2.2, Prod.ext localAddress.1.symm localAddress.2.symm⟩

end RTDB.Writer.RecordShape
