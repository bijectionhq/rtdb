import RTDB.Core.Temporal.Ref

namespace RTDB.Query.ReadAdmission

open RTDB.Core.Temporal

variable {Key Value : Type}

structure ScanDomain (Key : Type) where
  basis : Basis
  meets : Key → Bool

def admittedErases (events : List (Event Key Value)) (scan : ScanDomain Key) : List (Event Key Value) :=
  events.filter fun event => event.op.isErase && event.time ≤ scan.basis.seen && scan.meets event.iid

theorem admitted_erase_iff (events : List (Event Key Value)) (scan : ScanDomain Key) (event : Event Key Value) :
    event ∈ admittedErases events scan ↔ event ∈ events ∧ event.op.isErase = true ∧
      event.time ≤ scan.basis.seen ∧ scan.meets event.iid = true := by
  simp [admittedErases, and_assoc]

theorem a_scan_omits_versions_covered_by_an_admitted_erase [DecidableEq Key]
    {events : List (Event Key Value)} {scan : ScanDomain Key} {marker version : Event Key Value}
    (admitted : marker ∈ admittedErases events scan) (ordinary : version.op.isErase = false)
    (covered : erases marker version = true) : version ∉ liveAdmitted events scan.basis := by
  intro visible
  obtain ⟨recorded, _, seen, _⟩ := (admitted_erase_iff events scan marker).mp admitted
  have kept := (live_admitted_ordinary_iff events scan.basis version ordinary).mp visible
  have unmasked := ((captured_non_erase_iff events scan.basis version ordinary).mp kept.1).2 marker recorded
  simp [admittedMask, seen, covered] at unmasked

/-- A requested UUID cast uses Arrow only for a bound cell. -/
def castArrow (present requested : Bool) : Prop :=
  present = true ∧ requested = true

/-- An unreadable validity bit supplies no list, just as a null list supplies no cells. -/
def readListCells (nullBit : Option Bool) : Prop :=
  nullBit = some false

theorem absent_binding_never_casts (requested : Bool) : ¬ castArrow false requested := by
  simp [castArrow]

theorem list_requires_validity {nullBit : Option Bool} (read : readListCells nullBit) :
    nullBit ≠ none ∧ nullBit ≠ some true := by
  unfold readListCells at read
  simp [read]

def readsEnded (defaultTime includesExpired : Bool) : Bool :=
  !(defaultTime && !includesExpired)

def standingClaim (atCut ended : Bool) : Bool :=
  atCut && !ended

/-- All scans of a table contribute to its row claim, even scans with different point restrictions. -/
theorem standing_iff_all_current (atCut : Bool) (scans : List (Bool × Bool)) :
    standingClaim atCut (scans.any fun s => readsEnded s.1 s.2) = true ↔
      atCut = true ∧ ∀ s ∈ scans, s.1 = true ∧ s.2 = false := by
  simp [standingClaim, readsEnded, List.any_eq_false]

def declaredClaim (ownClaim sameTable providerKind sameName : Bool) (declared claimed : Nat) : Bool :=
  ownClaim && sameTable && providerKind && sameName && decide (declared = claimed)

/-- Matching a name on one table and a generation on another cannot admit a claim. -/
theorem claim_has_one_witness {D : Type} (declarations : List D) (ownClaim : Bool)
    (sameTable providerKind sameName : D → Bool) (generation : D → Nat) (claimed : Nat) :
    (declarations.any fun d => declaredClaim ownClaim (sameTable d) (providerKind d)
        (sameName d) (generation d) claimed) = true ↔
      ∃ d ∈ declarations, ownClaim = true ∧ sameTable d = true ∧ providerKind d = true ∧
        sameName d = true ∧ generation d = claimed := by
  simp [List.any_eq_true, declaredClaim, and_assoc]

/-- Every materialized selection position must fit in the 4096-entry point budget. -/
def pointsFit (count : Nat) : Prop := ∀ atIndex < count, atIndex < 4096

theorem points_fit_iff (count : Nat) : pointsFit count ↔ count ≤ 4096 := by
  constructor
  · intro h
    have excluded := h 4096
    omega
  · intro h i hi
    omega

def selectionFits (prior incoming : Nat) : Prop := pointsFit (prior + incoming)

def pointList (negated requested : Bool) (prior incoming : Nat) : Prop :=
  negated = false ∧ requested = true ∧ selectionFits prior incoming

/-- Every list in a disjunction shares one budget, including repeated positions. -/
theorem point_list_append (negated requested : Bool) (prior incoming : List Key) :
    pointList negated requested prior.length incoming.length ↔
      negated = false ∧ requested = true ∧ pointsFit (prior ++ incoming).length := by
  simp [pointList, selectionFits]

theorem point_list_prefix (negated requested : Bool) (prior a b : Nat)
    (h : pointList negated requested prior (a + b)) :
    pointList negated requested prior a ∧ pointList negated requested (prior + a) b := by
  simp only [pointList, selectionFits, points_fit_iff] at *
  have fits := h.2.2
  exact ⟨⟨h.1, h.2.1, by omega⟩, ⟨h.1, h.2.1, by omega⟩⟩

def expansionFits (ids places : Nat) : Prop := pointsFit (ids * places)

def disjunctionFits (rows : Nat) : Prop := 0 < rows ∧ pointsFit rows

theorem selection_append (prior incoming : List Key) :
    selectionFits prior.length incoming.length ↔ pointsFit (prior ++ incoming).length := by
  simp [selectionFits]

/-- Every place contributes one candidate per ID before duplicate elimination. -/
theorem expansion_exact {Place : Type} (ids : List Key) (places : List Place) :
    expansionFits ids.length places.length ↔
      pointsFit (ids.flatMap fun key => places.map fun place => (key, place)).length := by
  have count : (ids.flatMap fun key => places.map fun place => (key, place)).length =
      ids.length * places.length := by
    induction ids with
    | nil => simp
    | cons key rest ih =>
      rw [List.flatMap_cons, List.length_append, List.length_map, ih, List.length_cons,
        Nat.succ_mul, Nat.add_comm]
  simp only [expansionFits, count]

theorem disjunction_nonempty (rows : List Key) :
    disjunctionFits rows.length ↔ rows ≠ [] ∧ pointsFit rows.length := by
  cases rows <;> simp [disjunctionFits]

end RTDB.Query.ReadAdmission
