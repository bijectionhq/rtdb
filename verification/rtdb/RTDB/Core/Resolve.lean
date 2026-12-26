import RTDB.Core.Fold
import Logkeeper.Settlement
import Logkeeper.WitnessedTime

namespace RTDB.Core.Resolve

inductive Outcome (V Error : Type) where
  | committed (ops : List (Op V))
  | aborted (cause : Error)
  deriving DecidableEq, Repr

structure Resolver (S Request V Error : Type) where
  decide : S → Request → Except Error (List (Op V))
  apply : S → Op V → S

def evaluate (resolver : Resolver S Request V Error) (s : S) :
    List Request → Except Error (List (Op V))
  | [] => .ok []
  | request :: rest => do
    let ops ← resolver.decide s request
    let later ← evaluate resolver (ops.foldl resolver.apply s) rest
    return ops ++ later

def resolve (resolver : Resolver S Request V Error) (s : S) (requests : List Request) : Outcome V Error :=
  match evaluate resolver s requests with
  | .ok ops => .committed ops
  | .error cause => .aborted cause

def applyOutcome (resolver : Resolver S Request V Error) (s : S) : Outcome V Error → S
  | .committed ops => ops.foldl resolver.apply s
  | .aborted _ => s

theorem aborted_preserves_state (resolver : Resolver S Request V Error) (s : S)
    (cause : Error) : applyOutcome resolver s (.aborted cause) = s := rfl

structure Prepared (V Error : Type) where
  base : Pos
  outcome : Outcome V Error

def prepare (resolver : Resolver S Request V Error) (m : Machine S (Batch V))
    (h : List (Option (Entry V))) (requests : List Request) : Prepared V Error :=
  ⟨h.length, resolve resolver (fold m (h.filterMap id)) requests⟩

def validate (head : Pos) (pending : Prepared V Error) : Option (Outcome V Error) :=
  if pending.base = head then some pending.outcome else none

theorem resolve_serializable (resolver : Resolver S Request V Error) (m : Machine S (Batch V))
    (old predecessor : List (Option (Entry V))) (requests : List Request) (extendsPrefix : old <+: predecessor)
    (committed : validate predecessor.length (prepare resolver m old requests) = some outcome) :
    outcome = resolve resolver (fold m (predecessor.filterMap id)) requests := by
  by_cases same : old.length = predecessor.length
  · have eq := extendsPrefix.eq_of_length same
    subst old
    simpa [validate, prepare, eq_comm] using committed
  · simp [validate, prepare, same] at committed

abbrev GuardKey := List UInt8

structure GuardRange where
  start : GuardKey
  stop : Option GuardKey
  ordered : (stop.all fun upper => compare start upper == .lt) = true
  deriving DecidableEq, Repr

def GuardRange.contains (range : GuardRange) (key : GuardKey) : Bool :=
  compare range.start key != .gt && range.stop.all (fun upper => compare key upper == .lt)

def GuardRange.overlaps (left right : GuardRange) : Bool :=
  left.stop.all (fun upper => compare right.start upper == .lt) &&
    right.stop.all (fun upper => compare left.start upper == .lt)

structure Guard where
  table : TableRef
  range : GuardRange
  since : Pos
  deriving DecidableEq, Repr

namespace Guard

inductive Refusal where
  | basisRetired (guard : Nat) (since floor : Pos)
  | basisAfterPredecessor (guard : Nat) (since predecessor : Pos)
  | touched (guard : Nat) (atPos : Pos)
  deriving DecidableEq, Repr

abbrev KeyOf := TableRef → Iid → GuardKey

structure TouchProjection where
  key : KeyOf
  eraseRanges : EraseScope → List GuardRange

private def TouchProjection.iidsOnly (key : KeyOf) : TouchProjection := ⟨key, fun _ => []⟩

def opTouches (projection : TouchProjection) (guard : Guard) : Op V → Bool
  | .put table iid _ _ | .delete table iid _ =>
    table == guard.table && guard.range.contains (projection.key table iid)
  | .erase scope _ =>
    scope.table == guard.table &&
      ((projection.eraseRanges scope).any guard.range.overlaps ||
        scope.iids.any (fun iid => guard.range.contains (projection.key scope.table iid)))
  | .dropTable table => table == guard.table
  | .floor _ | .assert _ | .attach .. | .detach _ | .receipt _ => false

theorem erased_range_touches (projection : TouchProjection) (guard : Guard) (scope : EraseScope)
    (erased : GuardRange) (table : scope.table = guard.table) (present : erased ∈ projection.eraseRanges scope)
    (hit : guard.range.overlaps erased = true) : opTouches (V := V) projection guard (.erase scope bound) = true := by
  have overlaps : (projection.eraseRanges scope).any guard.range.overlaps = true :=
    List.any_eq_true.mpr ⟨erased, present, hit⟩
  simp [opTouches, table, overlaps]

def entryTouchesWithEraseRanges (projection : TouchProjection) (guard : Guard) : Option (Entry V) → Bool
  | some (.batch batch) => batch.ops.any (opTouches projection guard)
  | _ => false

private def unavailable (guards : List Guard) (floor head : Pos) : Option (Guard × Nat) :=
  guards.zipIdx.find? fun (guard, _) => decide (guard.since < floor ∨ head < guard.since)

private def firstConflict (projection : TouchProjection) (h : List (Option (Entry V))) (guards : List Guard) :
    Option (Nat × Pos) :=
  (h.zipIdx 1).findSome? fun (entry, pos) =>
    (guards.findIdx? fun guard => decide (guard.since < pos) && entryTouchesWithEraseRanges projection guard entry).map
      (fun index => (index, pos))

/-- The table lookup for one retained position. A control consumes its
position even though it has no row operations. -/
def tableChanges (table : TableRef) : Option (Entry V) → List (Op V)
  | some (.batch batch) => batch.ops.filter fun
    | .put t .. | .delete t .. | .dropTable t => t == table
    | .erase scope _ => scope.table == table
    | _ => false
  | _ => []

private theorem tableChanges_touch (projection : TouchProjection) (guard : Guard)
    (entry : Option (Entry V)) :
    (tableChanges guard.table entry).any (opTouches projection guard) =
      entryTouchesWithEraseRanges projection guard entry := by
  cases entry with
  | none => rfl
  | some e =>
    cases e <;> try rfl
    rw [Bool.eq_iff_iff]
    simp only [tableChanges, entryTouchesWithEraseRanges, List.any_eq_true, List.mem_filter]
    constructor
    · rintro ⟨op, ⟨member, _⟩, hit⟩
      exact ⟨op, member, hit⟩
    · rintro ⟨op, member, hit⟩
      refine ⟨op, ⟨member, ?_⟩, hit⟩
      cases op <;> simp [opTouches] at hit ⊢ <;> first | exact hit | exact hit.1

/-- Sharing a table's changes does not sort or deduplicate the guards.
The first conflicting position and the original ordinal both survive. -/
theorem firstConflict_by_table (projection : TouchProjection) (h : List (Option (Entry V)))
    (guards : List Guard) :
    ((h.zipIdx 1).findSome? fun (entry, pos) =>
      (guards.findIdx? fun guard => decide (guard.since < pos) &&
        (tableChanges guard.table entry).any (opTouches projection guard)).map
          (fun index => (index, pos))) = firstConflict projection h guards := by
  simp only [tableChanges_touch, firstConflict]

def admitWithEraseRanges (projection : TouchProjection) (h : List (Option (Entry V))) (floor : Pos) (guards : List Guard) : Except Refusal Unit :=
  match unavailable guards floor h.length with
  | some (guard, index) =>
    if guard.since < floor then .error (.basisRetired index guard.since floor)
    else .error (.basisAfterPredecessor index guard.since h.length)
  | none =>
    match firstConflict projection h guards with
    | some (index, pos) => .error (.touched index pos)
    | none => .ok ()

private theorem available_iff (guards : List Guard) (floor head : Pos) :
    unavailable guards floor head = none ↔ ∀ guard ∈ guards, floor ≤ guard.since ∧ guard.since ≤ head := by
  simp only [unavailable, List.find?_eq_none, Bool.not_eq_true, decide_eq_false_iff_not, not_or,
    Nat.not_lt]
  constructor
  · intro retained guard known
    obtain ⟨index, inList⟩ : ∃ index, (guard, index) ∈ guards.zipIdx := by
      have mapped : guard ∈ (guards.zipIdx).map Prod.fst := by simpa [List.zipIdx_map_fst] using known
      obtain ⟨⟨entry, index⟩, member, rfl⟩ := List.mem_map.mp mapped
      exact ⟨index, member⟩
    exact retained (guard, index) inList
  · intro retained pair member
    exact retained pair.1 (List.fst_mem_of_mem_zipIdx member)

private theorem no_conflict_iff (projection : TouchProjection) (h : List (Option (Entry V))) (guards : List Guard) :
    firstConflict projection h guards = none ↔
    ∀ entry pos, (entry, pos) ∈ h.zipIdx 1 →
      ∀ guard ∈ guards, guard.since < pos → entryTouchesWithEraseRanges projection guard entry = false := by
  simp [firstConflict, List.findIdx?_eq_none_iff]

private theorem admit_iff (projection : TouchProjection) (h : List (Option (Entry V))) (floor : Pos) (guards : List Guard) :
    admitWithEraseRanges projection h floor guards = .ok () ↔
      unavailable guards floor h.length = none ∧ firstConflict projection h guards = none := by
  cases basis : unavailable guards floor h.length with
  | none => cases conflict : firstConflict projection h guards <;> simp [admitWithEraseRanges, basis, conflict]
  | some invalid =>
    obtain ⟨guard, index⟩ := invalid
    by_cases retired : guard.since < floor <;> simp [admitWithEraseRanges, basis, retired]

def entryTouches (key : KeyOf) (guard : Guard) (entry : Option (Entry V)) : Bool :=
  entryTouchesWithEraseRanges (.iidsOnly key) guard entry

def allow (key : KeyOf) (h : List (Option (Entry V))) (floor : Pos) (guards : List Guard) :
    Except Refusal Unit :=
  admitWithEraseRanges (.iidsOnly key) h floor guards

end Guard

theorem guard_exact (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos) (guards : List Guard) :
    Guard.admitWithEraseRanges projection h floor guards = .ok () ↔
      (∀ guard ∈ guards, floor ≤ guard.since ∧ guard.since ≤ h.length) ∧
      ∀ guard ∈ guards, ∀ entry pos, h[pos - 1]? = some entry →
        guard.since < pos → pos < h.length + 1 → Guard.entryTouchesWithEraseRanges projection guard entry = false := by
  rw [Guard.admit_iff, Guard.available_iff, Guard.no_conflict_iff]
  apply and_congr_right
  intro _
  constructor
  · intro safe guard member entry pos atPos after _
    have located : (entry, pos) ∈ h.zipIdx 1 :=
      List.mem_zipIdx_iff_le_and_getElem?_sub.mpr
        ⟨Nat.succ_le_of_lt (Nat.lt_of_le_of_lt (Nat.zero_le _) after), atPos⟩
    exact safe entry pos located guard member after
  · intro safe entry pos located guard member after
    exact safe guard member entry pos (List.mem_zipIdx_iff_le_and_getElem?_sub.mp located).2 after
      (List.snd_lt_of_mem_zipIdx located)


structure BoundedAdd where
  delta : Int64
  min : Int64
  max : Int64
  deriving DecidableEq, Repr

def BoundedAdd.apply (spec : BoundedAdd) (current : Int64) : Option Int64 :=
  let sum := current.toInt + spec.delta.toInt
  if spec.min.toInt ≤ sum ∧ sum ≤ spec.max.toInt then some (Int64.ofInt sum) else none

theorem bounded_add_exact (spec : BoundedAdd) (current result : Int64) :
    spec.apply current = some result ↔
      spec.min.toInt ≤ current.toInt + spec.delta.toInt ∧
      current.toInt + spec.delta.toInt ≤ spec.max.toInt ∧
      result.toInt = current.toInt + spec.delta.toInt := by
  let sum := current.toInt + spec.delta.toInt
  change (if spec.min.toInt ≤ sum ∧ sum ≤ spec.max.toInt then some (Int64.ofInt sum) else none) = some result ↔ _
  change _ ↔ spec.min.toInt ≤ sum ∧ sum ≤ spec.max.toInt ∧ result.toInt = sum
  by_cases allowed : spec.min.toInt ≤ sum ∧ sum ≤ spec.max.toInt
  · have represented : (Int64.ofInt sum).toInt = sum :=
      Int64.toInt_ofInt_of_le (Int.le_trans spec.min.le_toInt allowed.1)
        (Int.lt_of_le_of_lt allowed.2 spec.max.toInt_lt)
    simpa [allowed.1, allowed.2, ← Int64.toInt_inj, represented] using
      (eq_comm : sum = result.toInt ↔ result.toInt = sum)
  · simp [allowed]
    exact fun lower upper _ => allowed ⟨lower, upper⟩

/-- A condition uses each cell's opening value, even if an earlier cell wrote the same row. -/
def BoundedAdd.writesCell (spec : BoundedAdd) (current : Int64) (before live unexpired accepted : Bool) : Prop :=
  before = true ∧ (∃ next, spec.apply current = some next) ∧ (live = true ∨ unexpired = true) ∧ accepted = true

theorem conditional_write_is_bounded {spec : BoundedAdd} {current : Int64} {before live unexpired accepted : Bool}
    (written : spec.writesCell current before live unexpired accepted) :
    before = true ∧ ∃ next, spec.apply current = some next ∧
      spec.min.toInt ≤ next.toInt ∧ next.toInt ≤ spec.max.toInt := by
  obtain ⟨prior, ⟨next, applied⟩, _⟩ := written
  obtain ⟨lo, hi, same⟩ := (bounded_add_exact spec current next).mp applied
  refine ⟨prior, next, applied, ?_⟩
  rw [same]
  exact ⟨lo, hi⟩

inductive BoundedAdd.Base where
  | written
  | opening
  | created

/-- A written image of a newly created row must agree on units.
An opening that is already live retains its own units. -/
def BoundedAdd.editBase (live : Bool) (written : Option Bool) : Option BoundedAdd.Base :=
  match written with
  | some alike => if live || alike then some .written else none
  | none => if live then some .opening else some .created

theorem creation_conflict_only (live : Bool) (written : Option Bool) :
    BoundedAdd.editBase live written = none ↔ live = false ∧ written = some false := by
  cases written with
  | none => cases live <;> simp [BoundedAdd.editBase]
  | some alike => cases live <;> cases alike <;> simp [BoundedAdd.editBase]

def saturatingDelta (current requested minimum maximum : Int) : Int :=
  if 0 < requested then min requested (max 0 (maximum - current))
  else max requested (min 0 (minimum - current))

/-- A signed 64-bit value. -/
def fitsInt64 (x : Int) : Prop := -9223372036854775808 ≤ x ∧ x < 9223372036854775808

/-- `bounded_add::clamped` widens to `i128`, so its delta and the counter it produces fit signed 64 bits for every
signed 64-bit input: a positive request moves toward `maximum` and never past it or past the request, and a
nonpositive one moves toward `minimum` likewise. -/
theorem saturating_delta_fits_int64 {current requested minimum maximum : Int}
    (inCurrent : fitsInt64 current) (inRequested : fitsInt64 requested)
    (inMinimum : fitsInt64 minimum) (inMaximum : fitsInt64 maximum) :
    fitsInt64 (saturatingDelta current requested minimum maximum) ∧
      fitsInt64 (current + saturatingDelta current requested minimum maximum) := by
  obtain ⟨c1, c2⟩ := inCurrent
  obtain ⟨r1, r2⟩ := inRequested
  obtain ⟨n1, n2⟩ := inMinimum
  obtain ⟨x1, x2⟩ := inMaximum
  unfold saturatingDelta fitsInt64
  simp only [Int.min_def, Int.max_def]
  repeat' split
  all_goals omega

/-- A positive request never moves the counter past `maximum` unless it already was, nor past the request. -/
theorem saturating_delta_stops_at_the_bound {current requested minimum maximum : Int} (positive : 0 < requested) :
    0 ≤ saturatingDelta current requested minimum maximum ∧
      saturatingDelta current requested minimum maximum ≤ requested ∧
      current + saturatingDelta current requested minimum maximum ≤ max current maximum := by
  unfold saturatingDelta
  rw [ite_eq_left positive]
  simp only [Int.min_def, Int.max_def]
  repeat' split
  all_goals omega

/-- The mutant that subtracts in signed 64 bits: with `current = minimum` and `maximum` the largest value,
the true headroom exceeds the 64-bit range. -/
theorem the_64_bit_headroom_overflows :
    ¬ fitsInt64 (9223372036854775807 - (-9223372036854775808 : Int)) := by
  unfold fitsInt64
  omega

structure CounterCell where
  table : TableRef
  iid : Iid
  valid : Span
  deriving DecidableEq, Repr

structure BoundedAddGroup where
  adds : List (CounterCell × BoundedAdd)
  nonempty : adds ≠ []
  distinct : (adds.map fun (cell, _) => (cell.table, cell.iid)).Nodup
  deriving Repr

structure AssertionGroup where
  predicates : List Digest
  nonempty : predicates ≠ []
  deriving Repr

inductive AlternativeCondition where
  | assertion (predicate : Digest)
  | assertAll (group : AssertionGroup)
  | boundedAdd (cell : CounterCell) (spec : BoundedAdd)
  | boundedAddGroup (group : BoundedAddGroup)
  deriving Repr

inductive ProposedOp (V : Type) where
  | write (op : Op V)
  | boundedAdd (cell : CounterCell) (spec : BoundedAdd)
  | inventory (cell : CounterCell) (table : List Bool) (capacity : Int64)
  | assertElse (condition : AlternativeCondition) (primary fallback : ProposedOp V)
  | sequence (first next : ProposedOp V)
  | reject
  | empty
  deriving Repr

inductive ProgramRefusal where
  | counterOutOfBounds (cell : CounterCell)
  | counterUnavailable (cell : CounterCell)
  | assertionFailed
  | assertionUnavailable (predicate : Digest)
  | assertionBasisRetired (since floor : Pos)
  deriving DecidableEq, Repr

structure ProgramPort (S V : Type) where
  holds : S → Digest → Except ProgramRefusal Bool
  counter : S → CounterCell → Except ProgramRefusal (Option Int64)
  counterValue : S → CounterCell → Int64 → V
  apply : S → Op V → S

/-- Binding scales the signed delta before the predecessor is opened.
A product outside the carrier refuses even when adding it to a particular stock would fit. -/
def bindDelta (delta amount : Int64) : Option Int64 :=
  let product := delta.toInt * amount.toInt
  if 0 < amount.toInt ∧ Int64.minValue.toInt ≤ product ∧ product ≤ Int64.maxValue.toInt then
    some (Int64.ofInt product)
  else none

theorem bound_delta_is_exact (delta amount scaled : Int64)
    (bound : bindDelta delta amount = some scaled) :
    0 < amount.toInt ∧ scaled.toInt = delta.toInt * amount.toInt := by
  simp only [bindDelta] at bound
  split at bound
  · rename_i fits
    rw [← Option.some.inj bound]
    exact ⟨fits.1, Int64.toInt_ofInt_of_le
      (Int.le_trans Int64.minValue.le_toInt fits.2.1)
      (Int.lt_of_le_of_lt fits.2.2 Int64.maxValue.toInt_lt)⟩
  · contradiction

theorem registered_add_exact (spec : BoundedAdd) (amount scaled current result : Int64)
    (bound : bindDelta spec.delta amount = some scaled) :
    ({ spec with delta := scaled } : BoundedAdd).apply current = some result ↔
      spec.min.toInt ≤ current.toInt + spec.delta.toInt * amount.toInt ∧
      current.toInt + spec.delta.toInt * amount.toInt ≤ spec.max.toInt ∧
      result.toInt = current.toInt + spec.delta.toInt * amount.toInt := by
  rw [bounded_add_exact]
  simp only [(bound_delta_is_exact _ _ _ bound).2]

/-- A fixed signed step is enabled by its predecessor, indexed from the lower
bound. Missing points refuse the request before alternative selection. -/
def transitionSelection (cell : CounterCell) (table : List Bool) (spec : BoundedAdd) (current : Int64) :
    Except ProgramRefusal (Option Int64) :=
  if spec.min.toInt ≤ current.toInt then
    match table[(current.toInt - spec.min.toInt).toNat]? with
    | none => .error (.counterOutOfBounds cell)
    | some false => .ok none
    | some true => .ok (spec.apply current)
  else .error (.counterOutOfBounds cell)

theorem transition_selection_exact (cell : CounterCell) (table : List Bool) (spec : BoundedAdd)
    (current next : Int64) :
    transitionSelection cell table spec current = .ok (some next) ↔
      spec.min.toInt ≤ current.toInt ∧ table[(current.toInt - spec.min.toInt).toNat]? = some true ∧
      spec.min.toInt ≤ current.toInt + spec.delta.toInt ∧ current.toInt + spec.delta.toInt ≤ spec.max.toInt ∧
      next.toInt = current.toInt + spec.delta.toInt := by
  by_cases above : spec.min.toInt ≤ current.toInt
  · rw [transitionSelection, ite_eq_left above]
    cases point : table[(current.toInt - spec.min.toInt).toNat]? with
    | none => simp
    | some accepted => cases accepted <;> simp [above, bounded_add_exact]
  · simp [transitionSelection, above]

theorem transition_domain (cell : CounterCell) (table : List Bool) (spec : BoundedAdd) (current : Int64)
    (size : (table.length : Int) = spec.max.toInt - spec.min.toInt + 1) :
    transitionSelection cell table spec current = .error (.counterOutOfBounds cell) ↔
      current.toInt < spec.min.toInt ∨ spec.max.toInt < current.toInt := by
  by_cases above : spec.min.toInt ≤ current.toInt
  · by_cases inside : (current.toInt - spec.min.toInt).toNat < table.length
    · have point := List.getElem?_eq_getElem inside
      have good : ¬ (current.toInt < spec.min.toInt ∨ spec.max.toInt < current.toInt) := by omega
      rw [transitionSelection, ite_eq_left above, point]
      exact iff_of_false (by cases table[(current.toInt - spec.min.toInt).toNat] <;> simp) good
    · have outside : spec.max.toInt < current.toInt := by omega
      have missing : table[(current.toInt - spec.min.toInt).toNat]? = none :=
        List.getElem?_eq_none (Nat.le_of_not_gt inside)
      rw [transitionSelection, ite_eq_left above, missing]
      simp [outside]
  · have below : current.toInt < spec.min.toInt := by omega
    simp [transitionSelection, above, below]

/-- The inventory image is indexed by the predecessor, while the bound tests the sum.
An absent image point is a refusal, distinct from an installed false byte. -/
def inventorySelection (cell : CounterCell) (table : List Bool) (capacity stock : Int64) :
    Except ProgramRefusal (Option Int64) :=
  if 0 ≤ stock.toInt then
    match table[stock.toInt.toNat]? with
    | none => .error (.counterOutOfBounds cell)
    | some false => .ok none
    | some true => .ok (BoundedAdd.apply ⟨-1, 0, capacity⟩ stock)
  else .error (.counterOutOfBounds cell)

/-- A unit decrement at floor zero is one instance of a finite transition. -/
theorem inventory_is_transition (cell : CounterCell) (table : List Bool) (capacity stock : Int64) :
    transitionSelection cell table ⟨-1, 0, capacity⟩ stock = inventorySelection cell table capacity stock := by
  simp [transitionSelection, inventorySelection, show (0 : Int64).toInt = 0 by rfl]

theorem inventory_selection_exact (cell : CounterCell) (table : List Bool) (capacity stock next : Int64) :
    inventorySelection cell table capacity stock = .ok (some next) ↔
      0 ≤ stock.toInt ∧ table[stock.toInt.toNat]? = some true ∧
      0 ≤ stock.toInt + (-1 : Int64).toInt ∧ stock.toInt + (-1 : Int64).toInt ≤ capacity.toInt ∧
      next.toInt = stock.toInt + (-1 : Int64).toInt := by
  simpa [inventory_is_transition, show (0 : Int64).toInt = 0 by rfl] using
    (transition_selection_exact cell table ⟨-1, 0, capacity⟩ stock next)

theorem inventory_domain (cell : CounterCell) (table : List Bool) (capacity stock : Int64)
    (size : (table.length : Int) = capacity.toInt + 1) :
    inventorySelection cell table capacity stock = .error (.counterOutOfBounds cell) ↔
      stock.toInt < 0 ∨ capacity.toInt < stock.toInt := by
  have width : (table.length : Int) = capacity.toInt - (0 : Int64).toInt + 1 := by
    simpa [show (0 : Int64).toInt = 0 by rfl] using size
  simpa [inventory_is_transition, show (0 : Int64).toInt = 0 by rfl] using
    (transition_domain cell table ⟨-1, 0, capacity⟩ stock width)

/-- The installer supplies partial answers. Missing evidence aborts registration. -/
def specializeInventory (capacity : Int64) (answer : Nat → Option Bool) : Option (List Bool) := do
  if 1 ≤ capacity.toInt ∧ capacity.toInt ≤ 4095 then
    let table ← (List.range (capacity.toInt.toNat + 1)).mapM answer
    if table[0]? = some false then some table else none
  else none

private theorem inventory_points {answer : Nat → Option Bool} {table : List Bool}
    {indices : List Nat} (ok : indices.mapM answer = some table) :
    table.length = indices.length ∧ ∀ i (h : i < indices.length), table[i]? = answer indices[i] := by
  induction indices generalizing table with
  | nil =>
    simp at ok
    subst table
    simp
  | cons x xs ih =>
    cases head : answer x with
    | none => simp [List.mapM_cons, head] at ok
    | some b =>
      cases tail : xs.mapM answer with
      | none => simp [List.mapM_cons, head, tail] at ok
      | some rest =>
        simp [List.mapM_cons, head, tail] at ok
        subst table
        obtain ⟨len, points⟩ := ih tail
        refine ⟨by simp [len], ?_⟩
        intro i h
        cases i with
        | zero => exact head.symm
        | succ i => exact points i (by simpa using h)

theorem inventory_installed {capacity : Int64} {answer : Nat → Option Bool} {table : List Bool}
    (installed : specializeInventory capacity answer = some table) :
    (table.length : Int) = capacity.toInt + 1 ∧ table[0]? = some false ∧
      ∀ i ≤ capacity.toInt.toNat, table[i]? = answer i := by
  by_cases valid : 1 ≤ capacity.toInt ∧ capacity.toInt ≤ 4095
  · unfold specializeInventory at installed
    rw [ite_eq_left valid] at installed
    cases collected : (List.range (capacity.toInt.toNat + 1)).mapM answer with
    | none => rw [collected] at installed; cases installed
    | some result =>
      rw [collected] at installed
      by_cases zero : result[0]? = some false
      · simp [zero] at installed
        subst table
        obtain ⟨len, points⟩ := inventory_points collected
        rw [List.length_range] at len
        refine ⟨by omega, zero, ?_⟩
        intro i inside
        have hi := points i (by rw [List.length_range]; omega)
        rwa [List.getElem_range] at hi
      · simp [zero] at installed
  · simp [specializeInventory, valid] at installed

theorem inventory_specialized_selection (cell : CounterCell) (capacity stock next : Int64)
    (answer : Nat → Option Bool) (table : List Bool)
    (installed : specializeInventory capacity answer = some table) :
    (inventorySelection cell table capacity stock = .error (.counterOutOfBounds cell) ↔
      stock.toInt < 0 ∨ capacity.toInt < stock.toInt) ∧
    (inventorySelection cell table capacity stock = .ok (some next) ↔
      0 ≤ stock.toInt ∧ stock.toInt ≤ capacity.toInt ∧ answer stock.toInt.toNat = some true ∧
      BoundedAdd.apply ⟨-1, 0, capacity⟩ stock = some next) := by
  obtain ⟨size, _, points⟩ := inventory_installed installed
  have domain := inventory_domain cell table capacity stock size
  refine ⟨domain, ?_⟩
  by_cases inside : 0 ≤ stock.toInt ∧ stock.toInt ≤ capacity.toInt
  · rw [inventorySelection, ite_eq_left inside.1, points stock.toInt.toNat (by omega)]
    cases answer stock.toInt.toNat with
    | none => simp
    | some b => cases b <;> simp [inside.1, inside.2]
  · rw [domain.mpr (by omega)]
    apply iff_of_false (by simp)
    intro accepted
    exact inside ⟨accepted.1, accepted.2.1⟩

/-- Registry.install for one cell, after checking read and write slots. -/
def singleCellBudget (fuel memory plan : Nat) : Option (Nat × Nat) :=
  if 4 ≤ fuel ∧ plan ≤ memory ∧ 16 ≤ memory - plan then
    some (fuel - 4, memory - plan - 16)
  else none

/-- The installed predicate pays for the image and lookup before dispatch. -/
def inventoryBudget (fuel memory plan image : Nat) : Option (Nat × Nat) :=
  if 1 ≤ fuel ∧ image ≤ memory then
    singleCellBudget (fuel - 1) (memory - image) plan
  else none

theorem inventory_budget_exact (fuel memory plan image f m : Nat) :
    inventoryBudget fuel memory plan image = some (f, m) ↔
      fuel = f + 5 ∧ memory = m + image + plan + 16 := by
  unfold inventoryBudget singleCellBudget
  split
  · split <;> simp <;> omega
  · simp
    omega

/-- The port owns clearance, liveness and row reconstruction at this cut.
Only a successful absent counter read supplies zero.
The three answers are refusal, alternative and primary put, respectively. -/
private def selectedWrite (port : ProgramPort S V) (s : S) (cell : CounterCell)
    (select : Int64 → Except ProgramRefusal (Option Int64)) :
    Except ProgramRefusal (Option (Op V)) := do
  let current ← port.counter s cell
  let selected ← select (current.getD 0)
  return selected.map fun next =>
    .put cell.table cell.iid cell.valid (port.counterValue s cell next)

private def boundedWrite (port : ProgramPort S V) (s : S) (cell : CounterCell) (spec : BoundedAdd) :
    Except ProgramRefusal (Option (Op V)) :=
  selectedWrite port s cell fun stock =>
    if spec.max.toInt < spec.min.toInt then .error (.counterOutOfBounds cell)
    else .ok (spec.apply stock)

/-- At a covered point, the installed byte for stock > 1 moves the lower
bound from zero to one on the result. No such law holds outside the image. -/
theorem inventory_threshold (cell : CounterCell) (table : List Bool) (capacity stock : Int64)
    (domain : 0 ≤ stock.toInt)
    (point : table[stock.toInt.toNat]? = some (decide (1 < stock.toInt))) :
    inventorySelection cell table capacity stock = .ok (BoundedAdd.apply ⟨-1, 1, capacity⟩ stock) := by
  rw [inventorySelection, ite_eq_left domain, point]
  have neg : (-1 : Int64).toInt = -1 := rfl
  have one : (1 : Int64).toInt = 1 := rfl
  have zero : (0 : Int64).toInt = 0 := rfl
  by_cases passes : 1 < stock.toInt
  · have lower : 1 ≤ stock.toInt + -1 := by omega
    have weaker : 0 ≤ stock.toInt + -1 := by omega
    simp only [decide_eq_true passes, BoundedAdd.apply, neg, one, zero, lower, weaker, true_and]
  · have short : ¬ 1 ≤ stock.toInt + -1 := by omega
    simp only [decide_eq_false passes, BoundedAdd.apply, neg, one, short, false_and, ite_false]

private def boundedGroupWrites (port : ProgramPort S V) (s : S) (group : BoundedAddGroup) :
    Except ProgramRefusal (Option (List (Op V))) := do
  let checked ← group.adds.mapM fun (cell, spec) => boundedWrite port s cell spec
  return checked.mapM id

def runProgram (port : ProgramPort S V) (s : S) : ProposedOp V → Except ProgramRefusal (List (Op V))
  | .write op => .ok [op]
  | .inventory cell table capacity => do
    let selected ← selectedWrite port s cell (inventorySelection cell table capacity)
    return selected.toList
  | .boundedAdd cell spec => do
    match ← boundedWrite port s cell spec with
    | none => .error (.counterOutOfBounds cell)
    | some op => .ok [op]
  | .assertElse (.assertion predicate) primary fallback => do
    if ← port.holds s predicate then runProgram port s primary else runProgram port s fallback
  | .assertElse (.assertAll group) primary fallback => do
    let outcomes ← group.predicates.mapM (port.holds s)
    if outcomes.all id then runProgram port s primary else runProgram port s fallback
  | .assertElse (.boundedAdd cell spec) primary fallback => do
    match ← boundedWrite port s cell spec with
    | none => runProgram port s fallback
    | some op =>
      let ops ← runProgram port (port.apply s op) primary
      return op :: ops
  | .assertElse (.boundedAddGroup group) primary fallback => do
    match ← boundedGroupWrites port s group with
    | none => runProgram port s fallback
    | some writes =>
      let ops ← runProgram port (writes.foldl port.apply s) primary
      return writes ++ ops
  | .sequence first next => do
    let before ← runProgram port s first
    let after ← runProgram port (before.foldl port.apply s) next
    return before ++ after
  | .reject => .error .assertionFailed
  | .empty => .ok []

/-- The selected byte controls the write to the very cell opened by the plan.
The empty list is a successful alternative, distinct from a failed lookup. -/
theorem run_inventory_read (port : ProgramPort S V) (s : S) (cell : CounterCell)
    (table : List Bool) (capacity : Int64) (current : Option Int64)
    (read : port.counter s cell = .ok current) :
    runProgram port s (.inventory cell table capacity) =
      (inventorySelection cell table capacity (current.getD 0)).map (fun choice =>
        (choice.map fun next =>
          Op.put cell.table cell.iid cell.valid (port.counterValue s cell next)).toList) := by
  rw [runProgram, selectedWrite, read]
  simp only [Bind.bind, Except.bind, Pure.pure, Except.pure]
  cases inventorySelection cell table capacity (current.getD 0) <;> rfl

/-- An ordinary Add has no alternative to record on a failed bound. -/
theorem run_refusing_read (port : ProgramPort S V) (s : S) (cell : CounterCell)
    (spec : BoundedAdd) (current : Option Int64) (read : port.counter s cell = .ok current)
    (bounds : spec.min.toInt ≤ spec.max.toInt) :
    runProgram port s (.boundedAdd cell spec) =
      match spec.apply (current.getD 0) with
      | none => .error (.counterOutOfBounds cell)
      | some next => .ok [Op.put cell.table cell.iid cell.valid (port.counterValue s cell next)] := by
  rw [runProgram, boundedWrite, selectedWrite, read]
  simp only [Bind.bind, Except.bind, Pure.pure, Except.pure, ite_eq_right (Int.not_lt.mpr bounds)]
  cases spec.apply (current.getD 0) <;> rfl

/-- The singleton condition of a live registered add, with neither arm
    carrying extra mutations. A failed opening is never a false condition. -/
theorem run_single_add_condition (port : ProgramPort S V) (s : S) (cell : CounterCell)
    (spec : BoundedAdd) (bounds : spec.min.toInt ≤ spec.max.toInt) :
    runProgram port s (.assertElse (.boundedAdd cell spec) .empty .empty) =
      (port.counter s cell).map (fun current =>
        ((spec.apply (current.getD 0)).map fun next =>
          Op.put cell.table cell.iid cell.valid (port.counterValue s cell next)).toList) := by
  rw [runProgram, boundedWrite, selectedWrite]
  cases read : port.counter s cell with
  | error => rfl
  | ok current =>
    simp only [Bind.bind, Except.bind, ite_eq_right (Int.not_lt.mpr bounds), Pure.pure, Except.pure, Except.map]
    cases spec.apply (current.getD 0) <;> rfl

/-- The two-cell group condition with empty arms when both reads succeed. -/
theorem run_pair_add_condition (port : ProgramPort S V) (s : S)
    (c1 c2 : CounterCell) (spec1 spec2 : BoundedAdd)
    (nonempty : [(c1, spec1), (c2, spec2)] ≠ [])
    (distinct : ([(c1, spec1), (c2, spec2)].map fun (cell, _) => (cell.table, cell.iid)).Nodup)
    (cur1 cur2 : Option Int64)
    (read1 : port.counter s c1 = .ok cur1) (read2 : port.counter s c2 = .ok cur2)
    (bounds1 : spec1.min.toInt ≤ spec1.max.toInt)
    (bounds2 : spec2.min.toInt ≤ spec2.max.toInt) :
    runProgram port s (.assertElse (.boundedAddGroup ⟨[(c1, spec1), (c2, spec2)], nonempty, distinct⟩) .empty .empty) =
      .ok (match spec1.apply (cur1.getD 0), spec2.apply (cur2.getD 0) with
        | some n, some m =>
            [Op.put c1.table c1.iid c1.valid (port.counterValue s c1 n),
             Op.put c2.table c2.iid c2.valid (port.counterValue s c2 m)]
        | _, _ => []) := by
  rw [runProgram, boundedGroupWrites]
  simp only [List.mapM_cons, List.mapM_nil, boundedWrite, selectedWrite, read1, read2,
    Bind.bind, Except.bind, Pure.pure, Except.pure, Int.not_lt.mpr bounds1, Int.not_lt.mpr bounds2,
    ite_false]
  cases spec1.apply (cur1.getD 0) <;> cases spec2.apply (cur2.getD 0) <;> rfl

/-- Compare one ordered opening, including an unavailable read.
This is the operation projection only, before binding a request or charging it. -/
theorem inventory_as_condition (port : ProgramPort S V) (s : S) (cell : CounterCell)
    (table : List Bool) (capacity : Int64) (positive : 1 ≤ capacity.toInt)
    (covered : ∀ current, port.counter s cell = .ok current →
      0 ≤ (current.getD 0).toInt ∧
      table[(current.getD 0).toInt.toNat]? = some (decide (1 < (current.getD 0).toInt))) :
    runProgram port s (.inventory cell table capacity) =
      runProgram port s (.assertElse (.boundedAdd cell ⟨-1, 1, capacity⟩) .empty .empty) := by
  rw [runProgram, runProgram, boundedWrite, selectedWrite, selectedWrite]
  cases read : port.counter s cell with
  | error cause => rfl
  | ok current =>
    obtain ⟨domain, point⟩ := covered current read
    have ordered : ¬ capacity.toInt < (1 : Int64).toInt := Int.not_lt.mpr positive
    simp only [Bind.bind, Except.bind, inventory_threshold cell table capacity _ domain point,
      ite_eq_right ordered, Pure.pure, Except.pure]
    cases BoundedAdd.apply ⟨-1, 1, capacity⟩ (current.getD 0) <;> rfl

/-- A later program opens the same overlay, even when that later program refuses. -/
theorem same_writes_same_suffix (port : ProgramPort S V) (s : S) (left right later : ProposedOp V)
    (same : runProgram port s left = runProgram port s right) :
    runProgram port s (.sequence left later) = runProgram port s (.sequence right later) := by
  rw [runProgram, runProgram, same]

theorem assertion_selects_fallback_at_predecessor (port : ProgramPort S V) (s : S) (predicate : Digest)
    (primary fallback : ProposedOp V) (refused : port.holds s predicate = .ok false) :
    runProgram port s (.assertElse (.assertion predicate) primary fallback) = runProgram port s fallback := by
  rw [runProgram, refused]
  rfl

theorem assertion_refusal_never_runs_fallback (port : ProgramPort S V) (s : S) (predicate : Digest)
    (primary fallback : ProposedOp V) (refused : port.holds s predicate = .error cause) :
    runProgram port s (.assertElse (.assertion predicate) primary fallback) = .error cause := by
  rw [runProgram, refused]
  rfl

/-! ## Bounded adds and their recorded results

`runProgram` is unchanged. `runProgramWithResults` refines it: it runs the same programs and records each
selected bounded add's result in program order, including a zero delta (`ApplyBoundedAdd`,
spec/transaction.allium, as changed by 2507734570). A bounded add has no predecessor floor and no crossing: its
headroom and its refusal are judged on the evolving state, the batch's earlier writes over the predecessor, which
is the only state `runProgramWithResults` threads. Its writes projection is `runProgram` on every program without
a bounded add (`run_program_with_results_refines`).

Retired with 2507734570; BoundedAdd has no floor or crossing: `eligibleAt`, `saturatingEffect`, `crosses`,
`crossingWrites`, `crossesEitherWay`, the laws `the_eligibility_read_is_the_original_state` and
`a_crossing_moves_the_counter_forward`, and the controls `eligibility_from_the_evolving_state_changes_the_result`
and `the_downward_crossing_mutant_emits_a_put`. -/

/-- `Overflow`: what a bounded add does when its sum leaves `[min, max]`. -/
inductive Overflow where
  | refuse
  | clamp
  deriving DecidableEq, Repr

/-- `BoundedAdd` (`tx/src/adapter_request.rs`): a counter cell, a signed requested delta, inclusive bounds and
the overflow rule. -/
structure CounterAdd where
  cell : CounterCell
  requested : Int64
  minimum : Int64
  maximum : Int64
  overflow : Overflow
  deriving DecidableEq, Repr

/-- `AddResult`. -/
structure AddResult where
  ordinal : Nat
  effectiveDelta : Int
  deriving DecidableEq, Repr

/-- A program with bounded adds. Each bounded add carries its mutation ordinal. -/
inductive ResultProgram (V : Type) where
  | proposed (op : ProposedOp V)
  | boundedAdd (ordinal : Nat) (add : CounterAdd)
  | sequence (first next : ResultProgram V)

/-- The writes of a run and its bounded-add results, in program order. -/
structure Run (V : Type) where
  writes : List (Op V)
  results : List AddResult

def Run.ofWrites (writes : List (Op V)) : Run V := ⟨writes, []⟩

def Run.append (before after : Run V) : Run V :=
  ⟨before.writes ++ after.writes, before.results ++ after.results⟩

/-- Run `next` on the state `first` leaves and append the two runs. -/
def runThen (first : Except ε (Run V)) (next : Run V → Except ε (Run V)) : Except ε (Run V) :=
  match first with
  | .error cause => .error cause
  | .ok before => (next before).map (Run.append before)

/-- `bounded_add::checked`: the sum from `before` stays inside `[min, max]`. -/
abbrev addFits (add : CounterAdd) (before : Int) : Prop :=
  add.minimum.toInt ≤ before + add.requested.toInt ∧ before + add.requested.toInt ≤ add.maximum.toInt

/-- The delta a selected add applies from the evolving value `before`: a refusing add applies its whole request
when the sum fits and refuses otherwise (`none`); a clamping add applies `saturatingDelta` (`bounded_add::clamped`). -/
def addDelta (add : CounterAdd) (before : Int) : Option Int :=
  match add.overflow with
  | .refuse => if addFits add before then some add.requested.toInt else none
  | .clamp => some (saturatingDelta before add.requested.toInt add.minimum.toInt add.maximum.toInt)

/-- `materialize`'s put (`delta != 0 || current.is_none()`): the counter is written for a nonzero delta, and for a
zero delta only when the row is absent. The port answers `none` for an absent row; a present row whose column is
null answers `some 0`, as `counter_value` reads null as zero. -/
def addWrites (port : ProgramPort S V) (s : S) (add : CounterAdd) (current : Option Int64) (delta : Int) :
    List (Op V) :=
  if delta = 0 ∧ current.isSome = true then []
  else
    [.put add.cell.table add.cell.iid add.cell.valid
      (port.counterValue s add.cell (Int64.ofInt ((current.getD 0).toInt + delta)))]

/-- The run of one selected bounded add: its write, and always one result. -/
def addOutcome (port : ProgramPort S V) (s : S) (ordinal : Nat) (add : CounterAdd) (current : Option Int64)
    (delta : Int) : Run V :=
  ⟨addWrites port s add current delta, [⟨ordinal, delta⟩]⟩

/-- `materialize`'s `Mutation::Add` arm: refuse inverted bounds, read the evolving counter, judge headroom or refusal
on it, then record the outcome. -/
def addStep (port : ProgramPort S V) (s : S) (ordinal : Nat) (add : CounterAdd) : Except ProgramRefusal (Run V) :=
  if add.maximum.toInt < add.minimum.toInt then .error (.counterOutOfBounds add.cell)
  else
    match port.counter s add.cell with
    | .error cause => .error cause
    | .ok current =>
      match addDelta add (current.getD 0).toInt with
      | none => .error (.counterOutOfBounds add.cell)
      | some delta => .ok (addOutcome port s ordinal add current delta)

def runProgramWithResults (port : ProgramPort S V) : S → ResultProgram V → Except ProgramRefusal (Run V)
  | s, .proposed op => (runProgram port s op).map Run.ofWrites
  | s, .boundedAdd ordinal add => addStep port s ordinal add
  | s, .sequence first next =>
    runThen (runProgramWithResults port s first) fun before =>
      runProgramWithResults port (before.writes.foldl port.apply s) next

/-- The program, if it has no bounded add. -/
def ResultProgram.proposedOnly : ResultProgram V → Option (ProposedOp V)
  | .proposed op => some op
  | .boundedAdd _ _ => none
  | .sequence first next =>
    match first.proposedOnly, next.proposedOnly with
    | some a, some b => some (.sequence a b)
    | _, _ => none

/-- The bounded adds' ordinals in program order. -/
def ResultProgram.ordinals : ResultProgram V → List Nat
  | .proposed _ => []
  | .boundedAdd ordinal _ => [ordinal]
  | .sequence first next => first.ordinals ++ next.ordinals

theorem and_then_of_writes {x : Except ε (List (Op V))} {k : Run V → Except ε (Run V)}
    (g : List (Op V) → Except ε (List (Op V))) (hk : ∀ writes, k (Run.ofWrites writes) = (g writes).map Run.ofWrites) :
    runThen (x.map Run.ofWrites) k = (x >>= fun before => g before >>= fun after => pure (before ++ after)).map Run.ofWrites := by
  cases x with
  | error _ => rfl
  | ok before =>
    show (k (Run.ofWrites before)).map (Run.append (Run.ofWrites before)) =
      (g before >>= fun after => pure (before ++ after)).map Run.ofWrites
    rw [hk before]
    cases g before with
    | error _ => rfl
    | ok _ => rfl

theorem and_then_eq_ok {x : Except ε (Run V)} {k : Run V → Except ε (Run V)} {run : Run V}
    (h : runThen x k = .ok run) : ∃ before after, x = .ok before ∧ k before = .ok after ∧ run = before.append after := by
  cases x with
  | error _ => simp [runThen] at h
  | ok before =>
    cases hk : k before with
    | error cause =>
      have failed : runThen (.ok before) k = .error cause := by simp [runThen, hk, Except.map]
      rw [failed] at h
      cases h
    | ok after =>
      have finished : runThen (.ok before) k = .ok (before.append after) := by simp [runThen, hk, Except.map]
      rw [finished] at h
      cases h
      exact ⟨before, after, rfl, hk, rfl⟩

/-- The refinement: on a program without a bounded add, `runProgramWithResults` returns exactly `runProgram`'s
writes and records no result. -/
theorem run_program_with_results_refines (port : ProgramPort S V) :
    ∀ (r : ResultProgram V) (p : ProposedOp V), r.proposedOnly = some p →
      ∀ s, runProgramWithResults port s r = (runProgram port s p).map Run.ofWrites
  | .proposed op, p, plain, s => by
    have same : op = p := Option.some.inj plain
    subst same
    rfl
  | .boundedAdd _ _, _, plain, _ => by
    simp [ResultProgram.proposedOnly] at plain
  | .sequence first next, p, plain, s => by
    cases hf : first.proposedOnly with
    | none => simp [ResultProgram.proposedOnly, hf] at plain
    | some a =>
      cases hn : next.proposedOnly with
      | none => simp [ResultProgram.proposedOnly, hf, hn] at plain
      | some b =>
        have unfolded : (ResultProgram.sequence first next).proposedOnly = some (.sequence a b) := by
          simp only [ResultProgram.proposedOnly, hf, hn]
        have same : ProposedOp.sequence a b = p := Option.some.inj (unfolded.symm.trans plain)
        subst same
        show runThen (runProgramWithResults port s first)
            (fun before => runProgramWithResults port (before.writes.foldl port.apply s) next) =
          (runProgram port s (.sequence a b)).map Run.ofWrites
        rw [run_program_with_results_refines port first a hf s]
        exact and_then_of_writes (x := runProgram port s a)
          (k := fun before => runProgramWithResults port (before.writes.foldl port.apply s) next)
          (fun writes => runProgram port (writes.foldl port.apply s) b)
          (fun writes => run_program_with_results_refines port next b hn (writes.foldl port.apply s))

/-- The writes projection of the refinement: a program without a bounded add commits `runProgram`'s writes and
records no result. -/
theorem run_program_with_results_projects_to_run_program (port : ProgramPort S V) (s : S)
    {r : ResultProgram V} {p : ProposedOp V} (plain : r.proposedOnly = some p) :
    (runProgramWithResults port s r).map Run.writes = runProgram port s p ∧
      (runProgramWithResults port s r).map Run.results =
        (runProgram port s p).map fun _ => ([] : List AddResult) := by
  rw [run_program_with_results_refines port r p plain s]
  cases runProgram port s p with
  | error _ => exact ⟨rfl, rfl⟩
  | ok _ => exact ⟨rfl, rfl⟩

theorem add_step_eq_ok {port : ProgramPort S V} {s : S} {ordinal : Nat} {add : CounterAdd} {run : Run V}
    (h : addStep port s ordinal add = .ok run) :
    ∃ current delta, port.counter s add.cell = .ok current ∧ addDelta add (current.getD 0).toInt = some delta ∧
      run = addOutcome port s ordinal add current delta := by
  unfold addStep at h
  by_cases inverted : add.maximum.toInt < add.minimum.toInt
  · rw [ite_eq_left inverted] at h
    cases h
  · rw [ite_eq_right inverted] at h
    cases hc : port.counter s add.cell with
    | error _ =>
      rw [hc] at h
      cases h
    | ok current =>
      rw [hc] at h
      dsimp only at h
      cases hd : addDelta add (current.getD 0).toInt with
      | none =>
        rw [hd] at h
        cases h
      | some delta =>
        rw [hd] at h
        cases h
        exact ⟨current, delta, rfl, hd, rfl⟩

/-- A selected field followed by a counter in one ordinary materialization pass.
Restrict the port to absent rows and authorized non-null Int64 fields.
A null field cannot use the counter port's zero projection and is refused before arithmetic.
Count reached mutation checks even when the pass returns no writes.
The counter here is unbound with unchanged expiry, as in addStep. -/
def fieldThenAdd (port : ProgramPort S V) (s : S) (cell : CounterCell) (field : BoundedAdd)
    (add : CounterAdd) : Nat × Except ProgramRefusal (Run V) :=
  match port.counter s cell with
  | .error cause => (1, .error cause)
  | .ok opening =>
    match opening.bind field.apply with
    | none => (1, .error (.counterOutOfBounds cell))
    | some next =>
      let put := Op.put cell.table cell.iid cell.valid (port.counterValue s cell next)
      (2, runThen (.ok (Run.ofWrites [put])) fun _ => addStep port (port.apply s put) 1 add)

/-- The first put is staged even for a zero field change.
The second check uses that image and a refusal discards the whole prefix. -/
theorem field_then_add_exact (port : ProgramPort S V) (s : S) (cell : CounterCell)
    (field : BoundedAdd) (opening : Int64) (add : CounterAdd)
    (read : port.counter s cell = .ok (some opening))
    (fits : field.min.toInt ≤ opening.toInt + field.delta.toInt ∧
      opening.toInt + field.delta.toInt ≤ field.max.toInt) :
    ∃ next : Int64, next.toInt = opening.toInt + field.delta.toInt ∧
      let put := Op.put cell.table cell.iid cell.valid (port.counterValue s cell next)
      fieldThenAdd port s cell field add =
        (2, (addStep port (port.apply s put) 1 add).map (Run.append (Run.ofWrites [put]))) := by
  let next := Int64.ofInt (opening.toInt + field.delta.toInt)
  have applied : field.apply opening = some next := by simp [BoundedAdd.apply, fits, next]
  exact ⟨next, ((bounded_add_exact field opening next).mp applied).2.2,
    by simp [fieldThenAdd, read, applied, runThen]⟩

theorem field_refuses_before_counter (port : ProgramPort S V) (s : S) (cell : CounterCell)
    (field : BoundedAdd) (opening : Option Int64) (add : CounterAdd)
    (read : port.counter s cell = .ok opening)
    (outside : ∀ value, opening = some value →
      value.toInt + field.delta.toInt < field.min.toInt ∨ field.max.toInt < value.toInt + field.delta.toInt) :
    fieldThenAdd port s cell field add = (1, .error (.counterOutOfBounds cell)) := by
  cases opening with
  | none => simp [fieldThenAdd, read]
  | some value =>
    have bounds := outside value rfl
    have failed : field.apply value = none := by
      have bad : ¬ (field.min.toInt ≤ value.toInt + field.delta.toInt ∧
          value.toInt + field.delta.toInt ≤ field.max.toInt) := by omega
      simp [BoundedAdd.apply, bad]
    simp [fieldThenAdd, read, failed]

/-- Headroom and refusal are judged on the evolving state: a selected add's delta is `addDelta` of the evolving
counter, its result is recorded even when that delta is zero, and a zero delta on a present row writes nothing. -/
theorem a_bounded_add_records_its_result_from_the_evolving_state {port : ProgramPort S V} {s : S}
    {ordinal : Nat} {add : CounterAdd} {run : Run V} (h : addStep port s ordinal add = .ok run) :
    ∃ current delta, port.counter s add.cell = .ok current ∧ addDelta add (current.getD 0).toInt = some delta ∧
      run.results = [⟨ordinal, delta⟩] ∧ (delta = 0 → current.isSome = true → run.writes = []) := by
  obtain ⟨current, delta, counted, judged, rfl⟩ := add_step_eq_ok h
  refine ⟨current, delta, counted, judged, rfl, fun zero present => ?_⟩
  show addWrites port s add current delta = []
  unfold addWrites
  exact ite_eq_left ⟨zero, present⟩

/-- The step reads no state but the evolving one: two evolving states with the same counter answer give the
same results and the same refusal. -/
theorem a_bounded_add_judges_only_the_evolving_counter (port : ProgramPort S V) {s s' : S} (ordinal : Nat)
    (add : CounterAdd) (same : port.counter s add.cell = port.counter s' add.cell) :
    (addStep port s ordinal add).map Run.results = (addStep port s' ordinal add).map Run.results := by
  unfold addStep
  rw [same]
  by_cases inverted : add.maximum.toInt < add.minimum.toInt
  · rw [ite_eq_left inverted, ite_eq_left inverted]
  · rw [ite_eq_right inverted, ite_eq_right inverted]
    cases port.counter s' add.cell with
    | error _ => rfl
    | ok current =>
      dsimp only
      cases addDelta add (current.getD 0).toInt with
      | none => rfl
      | some _ => rfl

/-- The applied delta follows the overflow rule on the evolving value: a refusing add that fits applies its whole
request, and a clamping add applies `saturatingDelta` (`bounded_add::clamped`). -/
theorem the_applied_delta_follows_the_overflow_rule (add : CounterAdd) (before : Int) :
    (add.overflow = .refuse → addFits add before → addDelta add before = some add.requested.toInt) ∧
      (add.overflow = .clamp →
        addDelta add before = some (saturatingDelta before add.requested.toInt add.minimum.toInt add.maximum.toInt)) := by
  constructor
  · intro refusing fits
    unfold addDelta
    rw [refusing]
    exact ite_eq_left fits
  · intro clamping
    unfold addDelta
    rw [clamping]

/-- A refusing add whose sum from the evolving counter leaves `[min, max]` refuses `CounterBound`. -/
theorem a_refusing_add_out_of_bounds_refuses {port : ProgramPort S V} {s : S} {ordinal : Nat}
    {add : CounterAdd} {current : Option Int64} (refusing : add.overflow = .refuse)
    (counted : port.counter s add.cell = .ok current) (outside : ¬ addFits add (current.getD 0).toInt) :
    addStep port s ordinal add = .error (.counterOutOfBounds add.cell) := by
  have judged : addDelta add (current.getD 0).toInt = none := by
    unfold addDelta
    rw [refusing]
    exact ite_eq_right outside
  unfold addStep
  by_cases inverted : add.maximum.toInt < add.minimum.toInt
  · rw [ite_eq_left inverted]
  · rw [ite_eq_right inverted, counted]
    show (match addDelta add (current.getD 0).toInt with
      | none => Except.error (ProgramRefusal.counterOutOfBounds add.cell)
      | some delta => Except.ok (addOutcome port s ordinal add current delta)) = _
    rw [judged]

/-- Inverted bounds refuse `CounterBound` before the counter is read. -/
theorem inverted_bounds_are_refused (port : ProgramPort S V) (s : S) (ordinal : Nat) {add : CounterAdd}
    (inverted : add.maximum.toInt < add.minimum.toInt) :
    addStep port s ordinal add = .error (.counterOutOfBounds add.cell) := by
  unfold addStep
  rw [ite_eq_left inverted]

/-- A refusal ends the batch: a sequence whose first part refuses refuses with it, so nothing after it runs and
no result is recorded. -/
theorem a_refused_part_refuses_the_program (port : ProgramPort S V) (s : S) (first next : ResultProgram V)
    (refused : runProgramWithResults port s first = .error cause) :
    runProgramWithResults port s (.sequence first next) = .error cause := by
  show runThen (runProgramWithResults port s first)
      (fun before => runProgramWithResults port (before.writes.foldl port.apply s) next) = .error cause
  rw [refused]
  rfl

/-- The results of a run are the program's bounded adds in program order. -/
theorem results_follow_program_order (port : ProgramPort S V) :
    ∀ (r : ResultProgram V) (s : S) (run : Run V), runProgramWithResults port s r = .ok run →
      run.results.map AddResult.ordinal = r.ordinals
  | .proposed op, s, run, h => by
    have mapped : (runProgram port s op).map Run.ofWrites = .ok run := h
    cases hp : runProgram port s op with
    | error _ =>
      rw [hp] at mapped
      simp [Except.map] at mapped
    | ok writes =>
      rw [hp] at mapped
      simp only [Except.map, Except.ok.injEq] at mapped
      subst mapped
      rfl
  | .boundedAdd ordinal add, s, run, h => by
    have step : addStep port s ordinal add = .ok run := h
    obtain ⟨_, _, _, _, rfl⟩ := add_step_eq_ok step
    rfl
  | .sequence first next, s, run, h => by
    have sequenced : runThen (runProgramWithResults port s first)
        (fun before => runProgramWithResults port (before.writes.foldl port.apply s) next) = .ok run := h
    obtain ⟨before, after, ran, rest, rfl⟩ := and_then_eq_ok sequenced
    show (before.results ++ after.results).map AddResult.ordinal = first.ordinals ++ next.ordinals
    rw [List.map_append, results_follow_program_order port first s before ran,
      results_follow_program_order port next _ after rest]

/-- A committed frame: the predecessor its program ran at, the program, and the run it recorded. -/
structure CommittedFrame (S V : Type) where
  original : S
  program : ResultProgram V
  run : Run V

def CommittedFrame.Recorded (port : ProgramPort S V) (frame : CommittedFrame S V) : Prop :=
  runProgramWithResults port frame.original frame.program = .ok frame.run

/-- Replay returns the results the committed frame recorded; it does not recompute them at the retry head. -/
def replayOutcomes (frame : CommittedFrame S V) : List AddResult := frame.run.results

theorem replay_recovers_the_committed_outcomes (port : ProgramPort S V) (frame : CommittedFrame S V)
    (recorded : frame.Recorded port) :
    runProgramWithResults port frame.original frame.program = .ok ⟨frame.run.writes, replayOutcomes frame⟩ ∧
      (replayOutcomes frame).map AddResult.ordinal = frame.program.ordinals :=
  ⟨recorded, results_follow_program_order port frame.program frame.original frame.run recorded⟩

/-- Classification precedes arm selection. A native request with both
    arms empty uses guardsOnly even if it supplies a retry key.
    Session resolution misses are answered outside this append path. -/
inductive Submission (V : Type) where
  | guardedWrite (guards : List Guard) (program : ProposedOp V)
  | guardsOnly (guards : List Guard)

def Submission.guards : Submission V → List Guard
  | .guardedWrite guards _ | .guardsOnly guards => guards

inductive SubmissionRefusal where
  | guard (reason : Guard.Refusal)
  | program (reason : ProgramRefusal)
  deriving DecidableEq, Repr

structure Validation where
  atPos : Pos
  time : Option Time
  requested : Time
  deriving DecidableEq, Repr

def lastBatchTime (h : List (Option (Entry V))) : Option Time :=
  ((batches (h.filterMap id)).getLast?).map Batch.t_c

private def validationAt (h : List (Option (Entry V))) (requested : Time) : Validation :=
  ⟨h.length, lastBatchTime h, requested⟩

inductive PreparedSubmission (V : Type) where
  | writes (atPos : Pos) (batch : { batch : Batch V // batch.ops ≠ [] ∨ batch.key.isSome = true })
  | validated (record : Validation)

def PreparedSubmission.batch? : PreparedSubmission V → Option (Batch V)
  | .writes _ batch => some batch.val
  | .validated _ => none

def prepareSubmissionWithEraseRanges (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos) (t : Time)
    (key : Option RetryKey) (submission : Submission V) : Except SubmissionRefusal (PreparedSubmission V) := do
  (Guard.admitWithEraseRanges projection h floor submission.guards).mapError .guard
  match submission with
  | .guardsOnly _ => return .validated (validationAt h t)
  | .guardedWrite _ program =>
    let ops ← (runProgram port (fold m (h.filterMap id)) program).mapError .program
    match ops, key with
    | [], none => return .validated (validationAt h t)
    | [], some ticket => return .writes (h.length + 1) ⟨⟨t, [], some ticket, none⟩, .inr rfl⟩
    | first :: rest, k => return .writes (h.length + 1) ⟨⟨t, first :: rest, k, none⟩, .inl (by simp)⟩

/-- Already selected literal writes need neither a counter nor an assertion
lookup. Preserve order and multiplicity, including the keyed empty arm. -/
def literalWrites (ops : List (Op V)) : ProposedOp V :=
  ops.foldr (fun op tail => .sequence (.write op) tail) .empty

theorem run_literalWrites (port : ProgramPort S V) (state : S) (ops : List (Op V)) :
    runProgram port state (literalWrites ops) = .ok ops := by
  induction ops generalizing state with
  | nil => rfl
  | cons op ops ih =>
    change (runProgram port (port.apply state op) (literalWrites ops) >>= fun rest =>
      Except.ok ([op] ++ rest)) = .ok (op :: ops)
    rw [ih]
    rfl

/-- Invert a keyed literal submission at its actual predecessor. Positions
are local to h, including non-batch entries. This checks ranges only.
Scope, time-only changes and completeness of the projection of typed
effects into those ranges are separate obligations of the caller. -/
theorem prepared_guard_window (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos)
    (t : Time) (key : RetryKey) (guards : List Guard) (ops : List (Op V)) :
    prepareSubmissionWithEraseRanges port m projection h floor t (some key)
      (.guardedWrite guards (literalWrites ops)) =
      .ok (.writes (h.length + 1) ⟨⟨t, ops, some key, none⟩, .inr rfl⟩) ↔
      (∀ g ∈ guards, floor ≤ g.since ∧ g.since ≤ h.length) ∧
      ∀ g ∈ guards, ∀ entry pos, h[pos - 1]? = some entry →
        g.since < pos → pos < h.length + 1 →
          Guard.entryTouchesWithEraseRanges projection g entry = false := by
  rw [← guard_exact]
  cases admitted : Guard.admitWithEraseRanges projection h floor guards with
  | error cause =>
    rw [prepareSubmissionWithEraseRanges, Submission.guards, admitted]
    exact iff_of_false (by intro eq; cases eq) (by intro eq; cases eq)
  | ok done =>
    cases done
    rw [prepareSubmissionWithEraseRanges, Submission.guards, admitted, run_literalWrites]
    cases ops <;> exact iff_of_true rfl rfl

theorem guards_only_validated_after_range_admission (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos) (t : Time) (key : Option RetryKey)
    (guards : List Guard) :
    prepareSubmissionWithEraseRanges port m projection h floor t key (.guardsOnly guards) =
      .ok (.validated ⟨h.length, lastBatchTime h, t⟩) ↔
      Guard.admitWithEraseRanges projection h floor guards = .ok () := by
  cases admitted : Guard.admitWithEraseRanges projection h floor guards with
  | error cause => simp [prepareSubmissionWithEraseRanges, Submission.guards, admitted, Except.mapError, Functor.map, Except.map]
  | ok done =>
    cases done
    simp [prepareSubmissionWithEraseRanges, Submission.guards, admitted, Except.mapError, Functor.map, Except.map, validationAt]

/-- The ordered read selects the entire preparation, including a later refusal in
the winning arm. The optional key models the core recording obligation. -/
theorem prepare_assertion_at_fold (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos) (t : Time)
    (key : Option RetryKey) (guards : List Guard) (predicate : Digest) (primary fallback : ProposedOp V)
    (admitted : Guard.admitWithEraseRanges projection h floor guards = .ok ()) :
    prepareSubmissionWithEraseRanges port m projection h floor t key
      (.guardedWrite guards (.assertElse (.assertion predicate) primary fallback)) =
      match port.holds (fold m (h.filterMap id)) predicate with
      | .error cause => .error (.program cause)
      | .ok passed => prepareSubmissionWithEraseRanges port m projection h floor t key
          (.guardedWrite guards (if passed then primary else fallback)) := by
  cases observed : port.holds (fold m (h.filterMap id)) predicate with
  | error cause =>
    simp only [prepareSubmissionWithEraseRanges, Submission.guards, admitted, Except.mapError,
      runProgram, observed] <;> rfl
  | ok passed =>
    cases passed <;>
      simp only [prepareSubmissionWithEraseRanges, Submission.guards, admitted, Except.mapError,
        runProgram, observed] <;> rfl

theorem unkeyed_empty_selection_validates_after_range_admission (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos) (t : Time)
    (guards : List Guard) (program : ProposedOp V) (admitted : Guard.admitWithEraseRanges projection h floor guards = .ok ())
    (writeFree : runProgram port (fold m (h.filterMap id)) program = .ok []) :
    prepareSubmissionWithEraseRanges port m projection h floor t none (.guardedWrite guards program) =
      .ok (.validated ⟨h.length, lastBatchTime h, t⟩) := by
  simp only [prepareSubmissionWithEraseRanges, Submission.guards, admitted, writeFree, Except.mapError, validationAt]
  rfl

theorem keyed_empty_selection_records (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos) (t : Time) (key : RetryKey)
    (guards : List Guard) (program : ProposedOp V) (admitted : Guard.admitWithEraseRanges projection h floor guards = .ok ())
    (writeFree : runProgram port (fold m (h.filterMap id)) program = .ok []) :
    prepareSubmissionWithEraseRanges port m projection h floor t (some key) (.guardedWrite guards program) =
      .ok (.writes (h.length + 1) ⟨⟨t, [], some key, none⟩, .inr rfl⟩) := by
  simp only [prepareSubmissionWithEraseRanges, Submission.guards, admitted, writeFree, Except.mapError]
  rfl

/-- The keyed empty batch is determined by the selection, in both directions.
Neither a missing image point nor an unavailable counter prepares a denial. -/
theorem inventory_prepared_empty_iff (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos) (t : Time)
    (key : RetryKey) (cell : CounterCell) (table : List Bool) (capacity : Int64) :
    prepareSubmissionWithEraseRanges port m projection h floor t (some key)
      (.guardedWrite [] (.inventory cell table capacity)) =
      .ok (.writes (h.length + 1) ⟨⟨t, [], some key, none⟩, .inr rfl⟩) ↔
      (port.counter (fold m (h.filterMap id)) cell >>= fun current =>
        inventorySelection cell table capacity (current.getD 0)) = .ok none := by
  have admitted : Guard.admitWithEraseRanges projection h floor [] = .ok () := by
    rw [guard_exact]
    simp
  simp only [prepareSubmissionWithEraseRanges, Submission.guards, admitted, runProgram, selectedWrite]
  cases read : port.counter (fold m (h.filterMap id)) cell with
  | error cause => exact iff_of_false (by intro h; cases h) (by intro h; cases h)
  | ok current =>
    simp only [Bind.bind, Except.bind, Pure.pure, Except.pure, Except.mapError]
    cases inventorySelection cell table capacity (current.getD 0) with
    | error cause => exact iff_of_false (by intro h; cases h) (by intro h; cases h)
    | ok selected =>
      cases selected with
      | none => exact iff_of_true rfl rfl
      | some next => exact iff_of_false (by intro h; cases h) (by intro h; cases h)

/-- The input comes from the same ordered fold as the recorded position.
Visibility, erasure and live-at-time filtering belong to the counter port. -/
theorem inventory_denial_records (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos) (t : Time)
    (key : RetryKey) (cell : CounterCell) (table : List Bool) (capacity : Int64) (current : Option Int64)
    (read : port.counter (fold m (h.filterMap id)) cell = .ok current)
    (denied : table[(current.getD 0).toInt.toNat]? = some false)
    (domain : 0 ≤ (current.getD 0).toInt) :
    prepareSubmissionWithEraseRanges port m projection h floor t (some key)
      (.guardedWrite [] (.inventory cell table capacity)) =
      .ok (.writes (h.length + 1) ⟨⟨t, [], some key, none⟩, .inr rfl⟩) := by
  rw [inventory_prepared_empty_iff, read]
  change inventorySelection cell table capacity (current.getD 0) = .ok none
  rw [inventorySelection, ite_eq_left domain, denied]

def prepareSubmission (port : ProgramPort S V) (m : Machine S (Batch V))
    (keyOf : Guard.KeyOf) (h : List (Option (Entry V))) (floor : Pos) (t : Time)
    (key : Option RetryKey) (submission : Submission V) : Except SubmissionRefusal (PreparedSubmission V) :=
  prepareSubmissionWithEraseRanges port m (.iidsOnly keyOf) h floor t key submission

theorem guards_only_validated_exactly_when_admitted (port : ProgramPort S V) (m : Machine S (Batch V))
    (keyOf : Guard.KeyOf) (h : List (Option (Entry V))) (floor : Pos) (t : Time) (key : Option RetryKey)
    (guards : List Guard) :
    prepareSubmission port m keyOf h floor t key (.guardsOnly guards) =
      .ok (.validated ⟨h.length, lastBatchTime h, t⟩) ↔
      Guard.allow keyOf h floor guards = .ok () :=
  guards_only_validated_after_range_admission port m (.iidsOnly keyOf) h floor t key guards

theorem unkeyed_empty_selection_validates_at_confirmed_cut (port : ProgramPort S V) (m : Machine S (Batch V))
    (keyOf : Guard.KeyOf) (h : List (Option (Entry V))) (floor : Pos) (t : Time)
    (guards : List Guard) (program : ProposedOp V) (admitted : Guard.allow keyOf h floor guards = .ok ())
    (writeFree : runProgram port (fold m (h.filterMap id)) program = .ok []) :
    prepareSubmission port m keyOf h floor t none (.guardedWrite guards program) =
      .ok (.validated ⟨h.length, lastBatchTime h, t⟩) :=
  unkeyed_empty_selection_validates_after_range_admission port m (.iidsOnly keyOf) h floor t guards program
    admitted writeFree

theorem validation_has_no_batch (record : Validation) :
    (PreparedSubmission.validated (V := V) record).batch? = none := rfl

structure ReadBack where
  pos : Pos
  digest : Digest
  effective : Bool

def confirms (expectedAt : Pos) (expectedDigest : Digest) (seen : ReadBack) : Bool :=
  decide (seen.pos = expectedAt ∧ seen.digest = expectedDigest ∧ seen.effective = true)

structure Staged (V : Type) where
  predecessor : Pos
  digest : Digest
  batch : Batch V

structure Pipeline (V : Type) where
  applied : List (Option (Entry V))
  pending : List (Staged V)

def Pipeline.resolverView (p : Pipeline V) : List (Option (Entry V)) :=
  p.applied ++ p.pending.map (some ∘ Entry.batch ∘ Staged.batch)

def Pipeline.stage (p : Pipeline V) (next : Staged V) : Option (Pipeline V) :=
  if next.predecessor = p.resolverView.length then
    some { p with pending := p.pending ++ [next] }
  else none

def Pipeline.publish (p : Pipeline V) (seen : ReadBack) : Option (Pipeline V) :=
  match p.pending with
  | [] => none
  | head :: rest =>
    if head.predecessor = p.applied.length ∧ confirms (head.predecessor + 1) head.digest seen then
      some ⟨p.applied ++ [some (.batch head.batch)], rest⟩
    else none

def Pipeline.discard (p : Pipeline V) : Pipeline V := { p with pending := [] }

def linkedFrom (predecessor : Pos) : List (Staged V) → Prop
  | [] => True
  | head :: tail => head.predecessor = predecessor ∧ linkedFrom (predecessor + 1) tail

def Pipeline.Linked (p : Pipeline V) : Prop := linkedFrom p.applied.length p.pending

private theorem linkedFrom_snoc (predecessor : Pos) (pending : List (Staged V)) (next : Staged V) :
    linkedFrom predecessor (pending ++ [next]) ↔
      linkedFrom predecessor pending ∧ next.predecessor = predecessor + pending.length := by
  induction pending generalizing predecessor with
  | nil => simp [linkedFrom]
  | cons head tail ih => simp [linkedFrom, ih, Nat.add_assoc, Nat.add_comm, and_assoc]

theorem staging_requires_linked_predecessor (p : Pipeline V) (batch : Staged V) :
    (p.stage batch).isSome = true ↔ batch.predecessor = p.resolverView.length := by
  by_cases current : batch.predecessor = p.resolverView.length <;> simp [Pipeline.stage, current]

theorem staging_admits_exactly_the_linked_extension (p : Pipeline V) (batch : Staged V) (linked : p.Linked) :
    (p.stage batch).isSome = true ↔ linkedFrom p.applied.length (p.pending ++ [batch]) := by
  have alreadyLinked : linkedFrom p.applied.length p.pending := linked
  rw [staging_requires_linked_predecessor, linkedFrom_snoc]
  simp [Pipeline.resolverView, alreadyLinked]

theorem resolver_reads_newest_staged_batches_first (p : Pipeline V) :
    p.resolverView.reverse = p.pending.reverse.map (some ∘ Entry.batch ∘ Staged.batch) ++ p.applied.reverse := by
  rw [Pipeline.resolverView, List.reverse_append, List.map_reverse]

theorem staging_extends_resolver_view (p next : Pipeline V) (batch : Staged V)
    (staged : p.stage batch = some next) : next.resolverView = p.resolverView ++ [some (.batch batch.batch)] := by
  unfold Pipeline.stage at staged
  split at staged
  · cases staged
    simp [Pipeline.resolverView, List.append_assoc]
  · cases staged

theorem staging_preserves_linked (p next : Pipeline V) (batch : Staged V) (linked : p.Linked)
    (staged : p.stage batch = some next) : next.Linked := by
  unfold Pipeline.stage at staged
  split at staged
  · rename_i predecessor
    cases staged
    exact (linkedFrom_snoc _ _ _).mpr ⟨linked, by simpa [Pipeline.resolverView] using predecessor⟩
  · cases staged

theorem staging_preserves_applied (p next : Pipeline V) (batch : Staged V)
    (staged : p.stage batch = some next) : next.applied = p.applied := by
  unfold Pipeline.stage at staged
  split at staged
  · cases staged
    rfl
  · cases staged

theorem publication_consumes_confirmed_head (p next : Pipeline V) (seen : ReadBack)
    (published : p.publish seen = some next) :
    ∃ head rest, p.pending = head :: rest ∧ head.predecessor = p.applied.length ∧
      confirms (head.predecessor + 1) head.digest seen = true ∧
      next.applied = p.applied ++ [some (.batch head.batch)] ∧ next.pending = rest := by
  unfold Pipeline.publish at published
  cases pending : p.pending with
  | nil => simp [pending] at published
  | cons head rest =>
    simp only [pending] at published
    split at published
    · rename_i expected
      cases published
      exact ⟨head, rest, rfl, expected.1, expected.2, rfl, rfl⟩
    · cases published

theorem publication_preserves_resolver_view (p next : Pipeline V) (seen : ReadBack)
    (published : p.publish seen = some next) : next.resolverView = p.resolverView := by
  obtain ⟨head, rest, pending, _, _, appliedNext, pendingNext⟩ :=
    publication_consumes_confirmed_head p next seen published
  simp [Pipeline.resolverView, pending, appliedNext, pendingNext, List.append_assoc]

theorem publication_preserves_linked (p next : Pipeline V) (seen : ReadBack)
    (linked : p.Linked) (published : p.publish seen = some next) : next.Linked := by
  obtain ⟨head, rest, pending, _, _, appliedNext, pendingNext⟩ :=
    publication_consumes_confirmed_head p next seen published
  have current : linkedFrom p.applied.length (head :: rest) := by
    simpa only [Pipeline.Linked, pending] using linked
  simpa [Pipeline.Linked, appliedNext, pendingNext] using current.2

theorem discard_preserves_applied (p : Pipeline V) : p.discard.resolverView = p.applied := by
  simp [Pipeline.discard, Pipeline.resolverView]

theorem discarded_pipeline_refuses_read_back (p : Pipeline V) (seen : ReadBack) :
    p.discard.publish seen = none := rfl

theorem read_back_can_publish_without_append_reply (p : Pipeline V) (head : Staged V) (tail : List (Staged V))
    (queue : p.pending = head :: tail) (predecessor : head.predecessor = p.applied.length) :
    p.publish ⟨head.predecessor + 1, head.digest, true⟩ =
      some ⟨p.applied ++ [some (.batch head.batch)], tail⟩ := by
  simp [Pipeline.publish, queue, predecessor, confirms]

/-- Invert the actual prepared record before asking whether its read-back
can publish it.
The ordered fold selects the full vector, even for an empty conditional arm.
The drained pipeline counts every predecessor slot, including non-batches.
The grant time and digest are external inputs, independent of the slot. -/
theorem keyed_ordered_effect (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos)
    (t : Time) (key : RetryKey) (guards : List Guard) (program : ProposedOp V)
    (pos : Pos) (batch : { b : Batch V // b.ops ≠ [] ∨ b.key.isSome = true })
    (digest : Digest) (seen : ReadBack)
    (prepared : prepareSubmissionWithEraseRanges port m projection h floor t (some key)
      (.guardedWrite guards program) = .ok (.writes pos batch)) :
    pos = h.length + 1 ∧ batch.val = ⟨t, batch.val.ops, some key, none⟩ ∧
    Guard.admitWithEraseRanges projection h floor guards = .ok () ∧
    runProgram port (fold m (h.filterMap id)) program = .ok batch.val.ops ∧
    (((Pipeline.mk h []).stage ⟨h.length, digest, batch.val⟩).bind (fun p => p.publish seen) =
      some ⟨h ++ [some (.batch batch.val)], []⟩ ↔ confirms pos digest seen = true) := by
  rw [prepareSubmissionWithEraseRanges, Submission.guards] at prepared
  cases admitted : Guard.admitWithEraseRanges projection h floor guards with
  | error cause => rw [admitted] at prepared; cases prepared
  | ok accepted =>
    cases accepted
    rw [admitted] at prepared
    cases selected : runProgram port (fold m (h.filterMap id)) program with
    | error cause => rw [selected] at prepared; cases prepared
    | ok ops =>
      rw [selected] at prepared
      cases ops <;> cases prepared <;> refine ⟨rfl, rfl, rfl, rfl, ?_⟩ <;>
        cases confirmed : confirms (h.length + 1) digest seen <;>
          simp [Pipeline.stage, Pipeline.resolverView, Pipeline.publish, confirmed]

/-- One fresh, single-arm literal request, without procedure, settlement or
ancillary effects. Classify the complete vector before running the program.
An empty application projection need not mean an empty vector. -/
def literalSubmission (guards : List Guard) : List (Op V) → Submission V
  | [] => .guardsOnly guards
  | op :: rest => .guardedWrite guards (literalWrites (op :: rest))

/-- At a drained predecessor, stage exactly the prepared batch and publish
it as the next entry. The digest and effective observation come from outside
the resolver. This relation does not authenticate them or establish a miss. -/
def LiteralPublication (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos)
    (t : Time) (key : RetryKey) (guards : List Guard) (ops : List (Op V))
    (digest : Digest) (seen : ReadBack) : Prop :=
  let batch : Batch V := ⟨t, ops, some key, none⟩
  let next : Staged V := ⟨h.length, digest, batch⟩
  let staged : Pipeline V := ⟨h, [next]⟩
  prepareSubmissionWithEraseRanges port m projection h floor t (some key)
      (literalSubmission guards ops) =
    .ok (.writes (h.length + 1) ⟨batch, .inr rfl⟩) ∧
  (Pipeline.mk h []).stage next = some staged ∧
  staged.publish seen = some ⟨h ++ [some (.batch batch)], []⟩

theorem literal_publication_iff (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos)
    (t : Time) (key : RetryKey) (guards : List Guard) (ops : List (Op V))
    (digest : Digest) (seen : ReadBack) :
    LiteralPublication port m projection h floor t key guards ops digest seen ↔
      ops ≠ [] ∧ Guard.admitWithEraseRanges projection h floor guards = .ok () ∧
        confirms (h.length + 1) digest seen = true := by
  cases ops with
  | nil =>
    refine iff_of_false ?_ (fun h => h.1 rfl)
    intro published
    have prepared := published.1
    cases admitted : Guard.admitWithEraseRanges projection h floor guards with
    | error cause =>
      rw [literalSubmission, prepareSubmissionWithEraseRanges, Submission.guards, admitted] at prepared
      cases prepared
    | ok done =>
      cases done
      rw [literalSubmission, (guards_only_validated_after_range_admission port m projection h
        floor t (some key) guards).mpr admitted] at prepared
      cases prepared
  | cons op rest =>
    cases confirmed : confirms (h.length + 1) digest seen <;>
      simp [LiteralPublication, literalSubmission, prepared_guard_window, guard_exact,
        Pipeline.stage, Pipeline.resolverView, Pipeline.publish, confirmed]

theorem literal_empty_validation (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos)
    (t : Time) (key : RetryKey) (guards : List Guard) (digest : Digest) (seen : ReadBack)
    (admitted : Guard.admitWithEraseRanges projection h floor guards = .ok ()) :
    prepareSubmissionWithEraseRanges port m projection h floor t (some key)
        (literalSubmission guards []) = .ok (.validated ⟨h.length, lastBatchTime h, t⟩) ∧
      ¬ LiteralPublication port m projection h floor t key guards [] digest seen :=
  ⟨(guards_only_validated_after_range_admission port m projection h floor t (some key) guards).mpr admitted,
    fun published => ((literal_publication_iff port m projection h floor t key guards [] digest seen).mp
      published).1 rfl⟩

/-- One local owner. Rejected calls and dropped replies leave the pipeline unchanged.
    Discard drops speculative work without saying whether a remote append took effect. -/
inductive Pipeline.Reaches (start : Pipeline V) : Pipeline V → Prop where
  | here : Reaches start start
  | stage {p q : Pipeline V} {batch : Staged V} :
      Reaches start p → p.stage batch = some q → Reaches start q
  | discard {p : Pipeline V} : Reaches start p → Reaches start p.discard
  | publish {p q : Pipeline V} {seen : ReadBack} :
      Reaches start p → p.publish seen = some q → Reaches start q

theorem Pipeline.Reaches.applied_mono {start finish : Pipeline V} (run : start.Reaches finish) :
    start.applied.length ≤ finish.applied.length := by
  induction run with
  | here => exact Nat.le_refl _
  | stage _ staged ih => rwa [staging_preserves_applied _ _ _ staged]
  | discard _ ih => exact ih
  | publish _ made ih =>
    obtain ⟨_, _, _, _, _, applied, _⟩ := publication_consumes_confirmed_head _ _ _ made
    rw [applied, List.length_append]
    exact Nat.le_trans ih (Nat.le_add_right _ _)

theorem publication_position {p q : Pipeline V} {seen : ReadBack} (made : p.publish seen = some q) :
    seen.pos = p.applied.length + 1 ∧ q.applied.length = seen.pos := by
  obtain ⟨head, _, _, pred, confirmed, applied, _⟩ := publication_consumes_confirmed_head _ _ _ made
  simp only [confirms, decide_eq_true_eq] at confirmed
  rw [confirmed.1, pred, applied, List.length_append]
  exact ⟨rfl, rfl⟩

/-- After one successful installation, even a different digest at that position is too old. -/
theorem publication_excludes_reentry {p q later : Pipeline V} {seen rival : ReadBack}
    (made : p.publish seen = some q) (delay : q.Reaches later) (old : rival.pos ≤ seen.pos) :
    later.publish rival = none := by
  cases h : later.publish rival with
  | none => rfl
  | some next =>
    have first := (publication_position made).2
    have second := (publication_position h).1
    have monotone := delay.applied_mono
    rw [second, ← first] at old
    exact False.elim (Nat.not_lt.mpr monotone (Nat.lt_of_succ_le old))

/-- Before installation a discard alone cannot revoke evidence of the identical durable batch.
    Restaging at that position still requires the exact digest and an effective read-back. -/
theorem restaged_confirmation (p : Pipeline V) (batch : Staged V)
    (pred : batch.predecessor = p.applied.length) (seen : ReadBack) :
    ((p.discard.stage batch).bind (fun q => q.publish seen)).isSome = true ↔
      seen.pos = p.applied.length + 1 ∧ seen.digest = batch.digest ∧ seen.effective = true := by
  by_cases matched : seen.pos = p.applied.length + 1 ∧ seen.digest = batch.digest ∧ seen.effective = true
  · simp [Pipeline.discard, Pipeline.stage, Pipeline.resolverView, Pipeline.publish, pred, confirms,
      matched.1, matched.2.1, matched.2.2]
  · have no : confirms (p.applied.length + 1) batch.digest seen = false := by
      unfold confirms
      exact decide_eq_false_iff_not.mpr matched
    simp [Pipeline.discard, Pipeline.stage, Pipeline.resolverView, Pipeline.publish, pred, no, matched]

namespace Receipt

structure Ticket where
  key : RetryKey
  expiresAt : Time

inductive Record (Result : Type) where
  | intact (pos : Pos) (expiresAt : Time) (body : Digest) (result : Result) (writes : List (TableRef × Iid))
  | redacted (pos : Pos) (expiresAt : Time)

def Record.expiresAt : Record Result → Time
  | .intact _ untilTime _ _ _ | .redacted _ untilTime => untilTime

abbrev State (Result : Type) := RetryKey → Option (Record Result)

inductive Decision (Result : Type) where
  | execute
  | original (pos : Pos) (result : Result)
  | conflict
  | expired
  | unverifiable (pos : Pos)
  deriving DecidableEq, Repr

def answer (s : State Result) (ticket : Ticket) (t : Time) (body : Digest) : Decision Result :=
  match s ticket.key with
  | none => if ticket.expiresAt ≤ t then .expired else .execute
  | some record =>
    if record.expiresAt ≤ t then .expired else
      match record with
      | .intact pos _ original result _ => if body = original then .original pos result else .conflict
      | .redacted pos _ => .unverifiable pos

def record (s : State Result) (ticket : Ticket) (t : Time) (body : Digest)
    (pos : Pos) (result : Result) (writes : List (TableRef × Iid)) : State Result :=
  match answer s ticket t body with
  | .execute => fun k => if k = ticket.key then some (.intact pos ticket.expiresAt body result writes) else s k
  | _ => s

def applyErase (s : State Result) (scope : EraseScope) (bound : Pos) : State Result := fun k =>
  match s k with
  | some (.intact pos untilTime body result writes) =>
    if pos < bound ∧ writes.any (fun (table, iid) => table == scope.table && scope.iids.contains iid)
    then some (.redacted pos untilTime)
    else some (.intact pos untilTime body result writes)
  | other => other

def applyOp (s : State Result) : Op V → State Result
  | .erase scope bound => applyErase s scope bound
  | _ => s

def applyBatch (s : State Result) (batch : Batch V) : State Result :=
  batch.ops.foldl applyOp s

/-- The bounded projection checks the ticket before reading a possibly reclaimed row. -/
def lookup (s : State Result) (ticket : Ticket) (t : Time) : Option (Decision Result) :=
  if ticket.expiresAt ≤ t then some .expired else
    match s ticket.key with
    | none => none
    | some (.redacted pos _) => some (.unverifiable pos)
    | some (.intact pos _ _ result _) => some (.original pos result)

theorem expired_status_ignores_reclamation (s : State Result) (ticket : Ticket) (t : Time)
    (expired : ticket.expiresAt ≤ t) : lookup s ticket t = some .expired := by
  simp [lookup, expired]

theorem first_execution_records_receipt (s : State Result) (ticket : Ticket) (t : Time)
    (body : Digest) (pos : Pos) (result : Result) (writes : List (TableRef × Iid))
    (unused : s ticket.key = none) (openWindow : t < ticket.expiresAt) :
    record s ticket t body pos result writes ticket.key = some (.intact pos ticket.expiresAt body result writes) := by
  simp [record, answer, unused, Int.not_le.mpr openWindow]

theorem record_preserves_existing (s : State Result) (ticket : Ticket) (t : Time)
    (body : Digest) (pos : Pos) (result : Result) (writes : List (TableRef × Iid))
    (known : s ticket.key = some saved) : record s ticket t body pos result writes = s := by
  by_cases expired : saved.expiresAt ≤ t
  · simp [record, answer, known, expired]
  · cases saved with
    | redacted => simp [record, answer, known, expired]
    | intact _ _ original _ _ =>
      by_cases same : body = original <;> simp [record, answer, known, expired, same]

theorem reply_identifies_committed_receipt (s : State Result) (ticket : Ticket) (t : Time)
    (body : Digest) (reply : answer s ticket t body = .original pos result) :
    ∃ expires writes, s ticket.key = some (.intact pos expires body result writes) := by
  cases known : s ticket.key with
  | none =>
    by_cases expired : ticket.expiresAt ≤ t <;> simp [answer, known, expired] at reply
  | some saved =>
    cases saved with
    | redacted _ expires =>
      by_cases expired : expires ≤ t <;> simp [answer, known, Record.expiresAt, expired] at reply
    | intact savedPos expires savedBody savedResult writes =>
      by_cases expired : expires ≤ t
      · simp [answer, known, Record.expiresAt, expired] at reply
      · by_cases sameBody : body = savedBody
        · subst savedBody
          simp [answer, known, Record.expiresAt, expired] at reply
          obtain ⟨rfl, rfl⟩ := reply
          exact ⟨expires, writes, rfl⟩
        · simp [answer, known, Record.expiresAt, expired, sameBody] at reply

theorem retry_one_effect (s : State Result) (ticket : Ticket) (t : Time) (body : Digest)
    (original : s ticket.key = some (.intact pos expires body result writes)) (openWindow : t < expires) :
    answer s ticket t body = .original pos result ∧
      ∀ p next affected, record s ticket t body p next affected = s := by
  have retry : answer s ticket t body = .original pos result := by
    simp [answer, original, Record.expiresAt, Int.not_le.mpr openWindow]
  exact ⟨retry, fun _ _ _ => by simp [record, retry]⟩

theorem retry_conflict_preserves_receipt (s : State Result) (ticket : Ticket) (t : Time) (body : Digest)
    (original : s ticket.key = some (.intact pos expires originalBody result writes))
    (openWindow : t < expires) (different : body ≠ originalBody) :
    answer s ticket t body = .conflict ∧
      ∀ p next affected, record s ticket t body p next affected = s := by
  have refused : answer s ticket t body = .conflict := by
    simp [answer, original, Record.expiresAt, Int.not_le.mpr openWindow, different]
  exact ⟨refused, fun _ _ _ => by simp [record, refused]⟩

/-- Compare two possible records by retrying the first request before expiry.
The answer includes any selected arm and result ordinals carried by Result.
Affected addresses are invisible to this retry but remain inputs to applyErase. -/
theorem same_retry_iff (s : State Result) (ticket : Ticket) (t retry : Time)
    (leftBody rightBody : Digest) (p q : Pos) (left right : Result)
    (xs ys : List (TableRef × Iid)) (vacant : s ticket.key = none)
    (fresh : t < ticket.expiresAt) (live : retry < ticket.expiresAt) :
    answer (record s ticket t leftBody p left xs) ticket retry leftBody =
      answer (record s ticket t rightBody q right ys) ticket retry leftBody ↔
      leftBody = rightBody ∧ p = q ∧ left = right := by
  have first := first_execution_records_receipt s ticket t leftBody p left xs vacant fresh
  have second := first_execution_records_receipt s ticket t rightBody q right ys vacant fresh
  rw [(retry_one_effect _ ticket retry leftBody first live).1]
  by_cases same : leftBody = rightBody
  · subst rightBody
    rw [(retry_one_effect _ ticket retry leftBody second live).1]
    simp
  · rw [(retry_conflict_preserves_receipt _ ticket retry leftBody second live same).1]
    simp [same]

/-- Derive the retained denial from a fresh slot and the actual record transition.
The comparison uses the whole body including the procedure digest. -/
theorem recorded_inventory_denial (s : State (Option Int64)) (ticket : Ticket) (t retry : Time)
    (body other : Digest) (pos : Pos) (vacant : s ticket.key = none)
    (fresh : t < ticket.expiresAt) (live : retry < ticket.expiresAt) (changed : other ≠ body) :
    let after := record s ticket t body pos none []
    answer after ticket retry body = .original pos none ∧
      answer after ticket retry other = .conflict ∧
      ∀ p next affected, record after ticket retry body p next affected = after := by
  intro after
  have stored := first_execution_records_receipt s ticket t body pos none [] vacant fresh
  exact ⟨(retry_one_effect after ticket retry body stored live).1,
    (retry_conflict_preserves_receipt after ticket retry other stored live changed).1,
    (retry_one_effect after ticket retry body stored live).2⟩

theorem retry_expired_refused (s : State Result) (ticket : Ticket) (t : Time) (body : Digest)
    (expired : (s ticket.key).elim ticket.expiresAt Record.expiresAt ≤ t) :
    answer s ticket t body = .expired ∧ ∀ p result writes, record s ticket t body p result writes = s := by
  have refused : answer s ticket t body = .expired := by
    cases existing : s ticket.key <;> simp_all [answer]
  exact ⟨refused, fun _ _ _ => by simp [record, refused]⟩

abbrev RetryUnverifiableDefinite (admission : Digest → Decision Result)
    (remember : Digest → Pos → Result → List (TableRef × Iid) → State Result)
    (s : State Result) (pos : Pos) : Prop :=
  ∀ body, admission body = .unverifiable pos ∧
    ∀ p result writes, remember body p result writes = s

theorem retry_unverifiable_definite (s : State Result) (ticket : Ticket) (t : Time)
    (redacted : s ticket.key = some (.redacted pos expires)) (openWindow : t < expires) :
    RetryUnverifiableDefinite (answer s ticket t) (record s ticket t) s pos := by
  intro body
  have refused : answer s ticket t body = .unverifiable pos := by
    simp [answer, redacted, Record.expiresAt, Int.not_le.mpr openWindow]
  exact ⟨refused, fun _ _ _ => by simp [record, refused]⟩

theorem erase_redacts_receipt (s : State Result) (scope : EraseScope) (bound : Pos)
    (old : s k = some (.intact pos expires body result writes)) (before : pos < bound)
    (touches : writes.any (fun (table, iid) => table == scope.table && scope.iids.contains iid) = true) :
    applyErase s scope bound k = some (.redacted pos expires) := by
  simp only [applyErase, old, before, touches, and_true, ite_true]

theorem erased_receipt_status_withholds_outcome (s : State Result) (scope : EraseScope) (bound : Pos)
    (ticket : Ticket) (old : s ticket.key = some (.intact pos ticket.expiresAt body result writes))
    (before : pos < bound)
    (touches : writes.any (fun (table, iid) => table == scope.table && scope.iids.contains iid) = true)
    (openWindow : t < ticket.expiresAt) :
    lookup (applyErase s scope bound) ticket t = some (.unverifiable pos) := by
  simp [lookup, erase_redacts_receipt s scope bound old before touches, Int.not_le.mpr openWindow]

end Receipt

namespace Maude

inductive Mode where
  | serialized
  | validated
  | blind
  deriving DecidableEq

inductive Actor where
  | left
  | right
  deriving DecidableEq

structure Stage where
  base : Nat
  result : Nat

structure State where
  revision : Nat
  value : Nat
  pending : Actor → Option Stage

def init : State := ⟨0, 0, fun _ => none⟩

def setPending (s : State) (actor : Actor) (stage : Option Stage) : State :=
  { s with pending := fun a => if a = actor then stage else s.pending a }

inductive Step (mode : Mode) : State → State → Prop where
  | stage (s : State) (actor : Actor) (idle : s.pending actor = none)
      (serialized : mode = .serialized → ∀ other, s.pending other = none) :
      Step mode s (setPending s actor (some ⟨s.revision, s.value + 1⟩))
  | commit (s : State) (actor : Actor) (prepared : Stage) (staged : s.pending actor = some prepared)
      (current : mode = .blind ∨ prepared.base = s.revision) :
      Step mode s (setPending { s with revision := s.revision + 1, value := prepared.result } actor none)
  | retry (s : State) (actor : Actor) (prepared : Stage) (staged : s.pending actor = some prepared)
      (stale : prepared.base < s.revision) :
      Step mode s (setPending s actor none)

inductive Reachable (mode : Mode) : State → Prop where
  | initial : Reachable mode init
  | next : Reachable mode s → Step mode s t → Reachable mode t

def Invariant (s : State) : Prop :=
  s.revision = s.value ∧ ∀ a p, s.pending a = some p → p.result = p.base + 1

theorem safe_resolution (mode : Mode) (safe : mode ≠ .blind) (trace : Reachable mode s) : Invariant s := by
  induction trace with
  | initial => simp [init, Invariant]
  | next _ step ih =>
    obtain ⟨agree, sound⟩ := ih
    cases step with
    | stage a idle serialized =>
      rename_i s _
      refine ⟨agree, ?_⟩
      intro b p pending
      by_cases same : b = a
      · have result : (⟨s.revision, s.value + 1⟩ : Stage) = p := by simpa [setPending, same] using pending
        cases result
        simp [agree]
      · exact sound _ _ (by simpa [setPending, same] using pending)
    | commit a prepared staged current =>
      have base := current.resolve_left safe
      have result := sound a prepared staged
      refine ⟨by simp [setPending, result, base], ?_⟩
      intro b p pending
      by_cases same : b = a
      · simp [setPending, same] at pending
      · exact sound _ _ (by simpa [setPending, same] using pending)
    | retry a _ _ _ =>
      refine ⟨agree, ?_⟩
      intro b p pending
      by_cases same : b = a
      · simp [setPending, same] at pending
      · exact sound _ _ (by simpa [setPending, same] using pending)

end Maude
end RTDB.Core.Resolve

/- Receipt-bearing owner records, after canonical decoding and route selection.
   Batch remains the logical operation projection. A is original answer evidence,
   including the selected arm and any frame commitment, never the retry digest. -/
namespace RTDB.Core.Resolve.Retained

/-- Symbolic preimage of the anchored directory key. ticket is the payload or nonce, horizon the decoded header. Principal scopes typed keys, namespace scopes native keys. -/
structure Slot where
  anchor : Option UInt32
  «namespace» : Option Digest
  principal : Option Digest
  publication : Bool
  ticket : List UInt8
  horizon : Option Time
  deriving DecidableEq, Repr

/-- Collision-free representation of the ordered comparison input.
    canonical is native canonical bytes (session intent for resolved SQL)
    or the Submit message. intent is the terminal commitment already bound
    to custody and admission. Fences include expected incarnation. -/
structure Request where
  slot : Slot
  canonical : List UInt8
  lineage : Option (List UInt8)
  manifest : Option Digest
  intent : Option Digest
  fences : List UInt8
  custody : Option Nat
  admission : Option Digest
  deriving DecidableEq, Repr

inductive Decision (A : Type) where
  | applied (answer : A)
  | refused (answer : A)
  | sourcesRetired
  deriving DecidableEq, Repr

structure Tx (A : Type) where
  request : Request
  pos : Pos
  time : Time
  decision : Decision A
  units : List Digest
  /-- The original transaction record carries this sample. A native StoredReceipt can omit it. -/
  admittedAt : Time
  deriving DecidableEq, Repr

inductive Event (A : Type) where
  | tx (record : Tx A)
  | erase (unit : Digest)
  | restore (after through : Pos)
  | floor (effective : Time)
  deriving DecidableEq, Repr

inductive Query where
  | status (slot : Slot)
  | retry (request : Request)
  | publish (slot : Slot) (intent : Digest)
  deriving DecidableEq, Repr

def Query.slot : Query → Slot
  | .status k | .publish k _ => k
  | .retry r => r.slot

inductive Observation (A : Type) where
  | unavailable
  | behind
  | miss
  | expired
  | unverifiable (pos : Pos)
  | conflict
  | original (pos : Pos) (decision : Decision A)
  deriving DecidableEq, Repr

structure Row (A : Type) where
  pos : Pos
  time : Time
  body : Option (Tx A)

structure State (A : Type) where
  floor : Option Time
  rows : Slot → Option (Row A)
  /-- Historical bound for checking turns, never requested of a receipt lookup. -/
  lastTx : Option (Pos × Time)

variable {A : Type}

def reached (lo deadline : Option Time) : Bool :=
  match lo, deadline with
  | some t, some d => decide (d ≤ t)
  | _, _ => false

def lapsed (lo : Option Time) (k : Slot) (recorded : Time) (duration : Nat) : Bool :=
  k.horizon.isNone && k.principal.isSome &&
    reached lo (Logkeeper.WitnessedTime.Witness.arm ⟨none, some recorded⟩ duration)

/-- A failed arm supplies no deadline, even at the largest witnessed floor. -/
theorem overflow_holds (lo : Option Time) (k : Slot) (recorded : Time) (duration : Nat)
    (past : ¬ recorded + (duration : Int) ≤ Logkeeper.i64Max) :
    lapsed lo k recorded duration = false := by
  cases lo <;> simp [lapsed, Logkeeper.WitnessedTime.Witness.arm, past, reached]

def admissible (s : State A) (k : Slot) : Prop :=
  reached s.floor k.horizon = false ∧ (s.rows k).isNone = true

instance (s : State A) (k : Slot) : Decidable (admissible s k) := by
  unfold admissible
  infer_instance

/-- At the serialized predecessor only, after route, identity and authority
    checks. An observed miss alone cannot supply this ordering or window. -/
def freshAt (s : State A) (k : Slot) (sample : Time) (window : Nat) : Prop :=
  admissible s k ∧ match k.horizon with
    | none => True
    | some h =>
      let lower := max sample (s.floor.getD sample)
      lower < h ∧ h ≤ lower + Int.ofNat window

def redact (s : State A) (covered : Tx A → Bool) : State A :=
  { s with rows := fun k => (s.rows k).map fun row =>
      { row with body := row.body.filter (fun tx => !(covered tx)) } }

def step (s : State A) : Event A → State A
  | .tx tx =>
    if admissible s tx.request.slot then
      { s with
        lastTx := some (tx.pos, tx.time)
        rows := fun k => if k = tx.request.slot then
          some ⟨tx.pos, tx.time, some tx⟩ else s.rows k }
    else s
  | .erase u => redact s (fun tx => tx.units.contains u)
  | .restore cap last => redact s (fun tx => decide (cap < tx.pos ∧ tx.pos ≤ last))
  | .floor t => { s with floor := some (max t (s.floor.getD t)) }

def project (events : List (Event A)) : State A :=
  events.foldl step ⟨none, (fun _ => none), none⟩

def compareBody (q : Query) (tx : Tx A) : Observation A :=
  match q with
  | .status _ => .original tx.pos tx.decision
  | .retry r => if r = tx.request then .original tx.pos tx.decision else .conflict
  | .publish _ intent =>
    match tx.request.intent with
    | none => if tx.request.manifest.isSome then .unverifiable tx.pos else .conflict
    | some original => if original = intent then .original tx.pos tx.decision else .conflict

/-- Availability here is the ability to read the row, after selecting a
    trustworthy root. Bounded expiry needs only that root. -/
def observe (s : State A) (q : Query) (duration : Nat) (available caughtUp : Bool) : Observation A :=
  if !caughtUp then .behind else
  if reached s.floor q.slot.horizon then .expired else
  if !available then .unavailable else
  match s.rows q.slot with
  | none => .miss
  | some row =>
    let timed := match q with
      | .status _ => false
      | _ => lapsed s.floor q.slot row.time duration
    if timed then .expired else
    match row.body with
    | none => .unverifiable row.pos
    | some tx => compareBody q tx

/-- `project` is the run of `Logkeeper.Fold.machine step`: its checkpoint
    law is `machine_checkpoint`, stated here at `project`'s root so callers
    can rewrite `project`. -/
theorem checkpoint (xs ys : List (Event A)) :
    project (xs ++ ys) = ys.foldl step (project xs) :=
  Logkeeper.Fold.machine_checkpoint step _ xs ys

theorem recovered (xs ys : List (Event A)) (q : Query) (duration : Nat) (available caughtUp : Bool) :
    observe (ys.foldl step (project xs)) q duration available caughtUp =
      observe (project (xs ++ ys)) q duration available caughtUp := by
  rw [checkpoint]

theorem «exact» (s : State A) (tx : Tx A) (duration : Nat)
    (fresh : admissible s tx.request.slot)
    (openWindow : lapsed s.floor tx.request.slot tx.time duration = false) :
    observe (step s (.tx tx)) (.retry tx.request) duration true true =
      .original tx.pos tx.decision := by
  simp [observe, Query.slot, step, fresh, fresh.1, openWindow, compareBody]

theorem changed (s : State A) (tx : Tx A) (r : Request) (duration : Nat)
    (fresh : admissible s tx.request.slot) (same : r.slot = tx.request.slot)
    (different : r ≠ tx.request)
    (live : lapsed s.floor tx.request.slot tx.time duration = false) :
    observe (step s (.tx tx)) (.retry r) duration true true = .conflict := by
  simp [observe, Query.slot, step, same, fresh, fresh.1, live, compareBody, different]

theorem occupied_step (s : State A) (k : Slot) (e : Event A)
    (used : (s.rows k).isSome = true) : ((step s e).rows k).isSome = true := by
  cases e with
  | tx tx =>
    by_cases h : admissible s tx.request.slot
    · by_cases eq : k = tx.request.slot
      · simp [step, h, eq]
      · simp [step, h, eq, used]
    · simp [step, h, used]
  | erase _ => simpa [step, redact] using used
  | restore _ _ => simpa [step, redact] using used
  | floor _ => exact used

theorem occupied_suffix (s : State A) (k : Slot) (es : List (Event A))
    (used : (s.rows k).isSome = true) : ((es.foldl step s).rows k).isSome = true := by
  induction es generalizing s with
  | nil => exact used
  | cons e es ih => exact ih _ (occupied_step s k e used)

theorem not_fresh_again (s : State A) (first : Tx A) (es : List (Event A))
    (fresh : admissible s first.request.slot) :
    ¬ admissible (es.foldl step (step s (.tx first))) first.request.slot := by
  let root := es.foldl step (step s (.tx first))
  have used : (root.rows first.request.slot).isSome = true := by
    apply occupied_suffix
    simp [step, fresh]
  intro h
  have empty : (root.rows first.request.slot).isNone = true := h.2
  cases row : root.rows first.request.slot <;> simp [row] at used empty

theorem no_second_use (s : State A) (first later : Tx A) (es : List (Event A))
    (fresh : admissible s first.request.slot) (same : later.request.slot = first.request.slot) :
    let root := es.foldl step (step s (.tx first))
    step root (.tx later) = root := by
  intro root
  have blocked : ¬ admissible root later.request.slot := by
    rw [same]
    exact not_fresh_again s first es fresh
  simp [step, blocked]

theorem restored (s : State A) (tx : Tx A) (cap last : Pos) (duration : Nat)
    (fresh : admissible s tx.request.slot) (undo : cap < tx.pos ∧ tx.pos ≤ last)
    (live : lapsed s.floor tx.request.slot tx.time duration = false) :
    observe (step (step s (.tx tx)) (.restore cap last)) (.retry tx.request) duration true true =
      .unverifiable tx.pos := by
  simp [observe, Query.slot, step, fresh, fresh.1, redact, Option.filter_some, undo.1, undo.2, live]

theorem erased (s : State A) (tx : Tx A) (u : Digest) (duration : Nat)
    (fresh : admissible s tx.request.slot) (touches : tx.units.contains u = true)
    (live : lapsed s.floor tx.request.slot tx.time duration = false) :
    observe (step (step s (.tx tx)) (.erase u)) (.retry tx.request) duration true true =
      .unverifiable tx.pos := by
  simp [observe, Query.slot, step, fresh, fresh.1, redact, Option.filter_some,
    List.contains_iff_mem.mp touches, live]

/-- One authenticated frame: the owner decoder lowers it once and its
    events fold onto the state, or it does not open and the frame refuses. -/
def installFrame {V : Type} (decode : Framed V → Option (List (Event A))) (root : State A)
    (f : Framed V) : Option (State A) :=
  (decode f).map fun es => es.foldl step root

/-- A fixed owner decoder lowers each authenticated frame once. Unopened
    evidence fails the entire recovery. A decoded non-owner contributes [].
    This is the run of `Logkeeper.Fold.machineM (installFrame decode)`: its
    checkpoint law, a refused prefix refusing every extension, is
    `Logkeeper.Fold.machineM_checkpoint`. -/
def installed {V : Type} (root : State A) (decode : Framed V → Option (List (Event A)))
    (frames : List (Framed V)) : Option (State A) :=
  frames.foldlM (installFrame decode) root

theorem installed_nil {V : Type} (root : State A) (decode : Framed V → Option (List (Event A))) :
    installed root decode [] = some root := rfl

theorem installed_cons {V : Type} (root : State A) (decode : Framed V → Option (List (Event A)))
    (f : Framed V) (fs : List (Framed V)) :
    installed root decode (f :: fs) =
      match decode f with
      | none => none
      | some es => installed (es.foldl step root) decode fs := by
  rw [installed, List.foldlM_cons, installFrame]
  cases decode f <;> rfl

/-- Opened frames replay their events onto any root. -/
theorem installed_groups {V : Type} (root : State A)
    (decode : Framed V → Option (List (Event A))) (frames : List (Framed V))
    (groups : List (List (Event A))) (opened : frames.mapM decode = some groups) :
    installed root decode frames = some (groups.flatten.foldl step root) := by
  induction frames generalizing root groups with
  | nil =>
    simp at opened
    subst groups
    simp [installed_nil]
  | cons f fs ih =>
    cases h : decode f with
    | none => simp [List.mapM_cons, h] at opened
    | some es =>
      cases rest : fs.mapM decode with
      | none => simp [List.mapM_cons, h, rest] at opened
      | some tail =>
        simp [List.mapM_cons, h, rest] at opened
        subst groups
        simpa [installed_cons, h] using ih (es.foldl step root) tail rest

theorem installed_checkpoint {V : Type} (xs : List (Event A))
    (decode : Framed V → Option (List (Event A))) (frames : List (Framed V))
    (groups : List (List (Event A))) (opened : frames.mapM decode = some groups) :
    installed (project xs) decode frames = some (project (xs ++ groups.flatten)) := by
  rw [installed_groups _ decode frames groups opened, checkpoint]

/-- Scenario 1 at the frame replay: one unopened frame refuses the whole
    recovery, wherever it sits, because `installed` is a `machineM` run and a
    refused prefix refuses every extension (`Logkeeper.Fold.machineM_checkpoint`). -/
theorem an_unopened_frame_refuses_the_recovery {V : Type} (root : State A)
    (decode : Framed V → Option (List (Event A))) (xs : List (Framed V)) (f : Framed V)
    (rest : List (Framed V)) (unopened : decode f = none) :
    installed root decode (xs ++ f :: rest) = none := by
  rw [installed, Logkeeper.Fold.machineM_checkpoint]
  cases xs.foldlM (installFrame decode) root with
  | none => rfl
  | some s =>
    show List.foldlM (installFrame decode) s (f :: rest) = none
    rw [List.foldlM_cons, installFrame, unopened]
    rfl

/-- The countermodel for `unopened`: a frame that opens to no owner events
    (a decoded non-owner) is not a refusal, and the recovery continues. -/
theorem a_decoded_non_owner_frame_does_not_refuse {V : Type} (root : State A) (f : Framed V) :
    installed root (fun _ => some []) [f] = some root := rfl

/-- The typed producer unzips manifest and intent together. A known
inline body conflicts. An incomplete Publish cannot prove a mismatch. -/
theorem inline_conflict (tx : Tx A) (intent : Digest) (inline : tx.request.manifest = none)
    (missing : tx.request.intent = none) :
    compareBody (.publish tx.request.slot intent) tx = .conflict := by
  simp [compareBody, inline, missing]

theorem missing_intent (tx : Tx A) (intent : Digest) (missing : tx.request.intent = none)
    (staged : tx.request.manifest.isSome = true) :
    compareBody (.publish tx.request.slot intent) tx = .unverifiable tx.pos := by
  simp [compareBody, missing, staged]

theorem different_slot (s : State A) (tx : Tx A) (other : Slot) (ne : other ≠ tx.request.slot) :
    (step s (.tx tx)).rows other = s.rows other := by
  by_cases h : admissible s tx.request.slot <;> simp [step, h, ne]

theorem reached_step (s : State A) (deadline : Option Time) (e : Event A)
    (passed : reached s.floor deadline = true) : reached (step s e).floor deadline = true := by
  cases e with
  | tx tx => by_cases h : admissible s tx.request.slot <;> simpa [step, h] using passed
  | erase _ | restore _ _ => exact passed
  | floor t =>
    cases floor : s.floor <;> cases deadline <;> simp [reached, floor] at passed
    simp only [step, floor, reached, Option.getD_some, decide_eq_true_eq]
    exact Int.le_trans passed (Int.le_max_right ..)

/-- Once the floor reaches its horizon, a key answers `expired` and never executes again, whatever
    `s.rows` holds. So a committed key whose row compaction dropped is refused, not decided afresh. -/
theorem expired_without_row (s : State A) (es : List (Event A)) (q : Query) (d : Nat)
    (available : Bool) (passed : reached s.floor q.slot.horizon = true) :
    observe (es.foldl step s) q d available true = .expired ∧
      ¬ admissible (es.foldl step s) q.slot := by
  induction es generalizing s with
  | nil => simp [observe, admissible, passed]
  | cons e es ih => exact ih (step s e) (reached_step s _ e passed)

/-- One receipt lookup at a selected root, in the order `find_receipt_at` tests
    it: the folded floor, then the read set's cut, then the row. `head` and
    `cut` are arguments of the same call. Neither one says how far the log has
    advanced, so a foreign cut is unusable row evidence and never lag. -/
def lookupAt {C : Type} [DecidableEq C] (s : State A) (head cut : C) (held : Bool)
    (q : Query) (duration : Nat) : Observation A :=
  if reached s.floor q.slot.horizon then .expired else
  if cut ≠ head then .unavailable else observe s q duration held true

/-- A foreign cut and an unread row are one condition of `observe`. The caller
    settles lag before it selects the root, as `refresh_receipts` does. -/
theorem lookupAt_eq {C : Type} [DecidableEq C] (s : State A) (head cut : C)
    (held current : Bool) (q : Query) (duration : Nat) :
    (if !current then .behind else lookupAt s head cut held q duration) =
      observe s q duration (decide (cut = head) && held) current := by
  cases current with
  | false => simp [observe]
  | true =>
    by_cases passed : reached s.floor q.slot.horizon = true
    · simp [lookupAt, observe, passed]
    · by_cases same : cut = head
      · simp [lookupAt, passed, same]
      · simp [lookupAt, observe, passed, same]

/-- Expiry with lag is reachable. A root whose own floor passed the horizon
    gives the answer of every later root, whichever read set it was handed, so
    a reader that cannot detect its lag still answers correctly. A reader that
    detects it answers `behind`, which later becomes this same expiry. -/
theorem expiry_is_final {C : Type} [DecidableEq C] (s : State A) (es : List (Event A))
    (head cut : C) (held available : Bool) (q : Query) (d : Nat)
    (passed : reached s.floor q.slot.horizon = true) :
    lookupAt s head cut held q d = .expired ∧
    observe s q d available false = .behind ∧
    observe (es.foldl step s) q d available true = .expired :=
  ⟨by simp [lookupAt, passed], by simp [observe], (expired_without_row s es q d available passed).1⟩

/-- Separating history for a live key. The same short root reports a miss while
    the next root holds the decision, so undetected lag is never absence. A
    foreign cut hides the decision even at the current root. -/
theorem live_lag_is_not_absence {C : Type} [DecidableEq C] (s : State A) (tx : Tx A)
    (head cut : C) (d : Nat) (fresh : admissible s tx.request.slot) (foreign : cut ≠ head)
    (live : lapsed s.floor tx.request.slot tx.time d = false) :
    lookupAt s head head true (.retry tx.request) d = .miss ∧
    lookupAt (step s (.tx tx)) head head true (.retry tx.request) d = .original tx.pos tx.decision ∧
    lookupAt (step s (.tx tx)) head cut true (.retry tx.request) d = .unavailable := by
  have empty : s.rows tx.request.slot = none := by
    have h := fresh.2
    cases row : s.rows tx.request.slot <;> simp [row] at h ⊢
  refine ⟨?_, ?_, ?_⟩
  · simp [lookupAt, observe, Query.slot, fresh.1, empty]
  · simp [lookupAt, observe, Query.slot, step, fresh, fresh.1, live, compareBody]
  · simp [lookupAt, Query.slot, step, fresh, fresh.1, foreign]

theorem key_only_after_lapse (s : State A) (tx : Tx A) (d : Nat)
    (fresh : admissible s tx.request.slot) (late : lapsed s.floor tx.request.slot tx.time d = true) :
    observe (step s (.tx tx)) (.retry tx.request) d true true = .expired ∧
    observe (step s (.tx tx)) (.status tx.request.slot) d true true = .original tx.pos tx.decision := by
  simp [observe, Query.slot, step, fresh, fresh.1, late, compareBody]

theorem wrong_anchor_or_namespace (s : State A) (tx : Tx A) (retry : Request) (d : Nat)
    (other : retry.slot.anchor ≠ tx.request.slot.anchor ∨
      retry.slot.namespace ≠ tx.request.slot.namespace)
    (vacant : admissible s retry.slot) :
    observe (step s (.tx tx)) (.retry retry) d true true = .miss := by
  have ne : retry.slot ≠ tx.request.slot := by
    intro same
    simp [same] at other
  have empty : s.rows retry.slot = none := by
    have h := vacant.2
    cases row : s.rows retry.slot <;> simp [row] at h ⊢
  by_cases h : admissible s tx.request.slot <;>
    simp [observe, Query.slot, step, h, ne, vacant.1, empty]

theorem miss_outside_window (s : State A) (r : Request) (d window : Nat) (sample h : Time)
    (vacant : admissible s r.slot) (bounded : r.slot.horizon = some h) (late : h ≤ sample) :
    observe s (.retry r) d true true = .miss ∧ ¬ freshAt s r.slot sample window := by
  constructor
  · have empty := vacant.2
    cases row : s.rows r.slot <;> simp [row, observe, Query.slot, vacant.1] at empty ⊢
  · intro fresh
    have span := fresh.2
    rw [bounded] at span
    exact (Int.not_lt.mpr (Int.le_trans late (Int.le_max_left _ _))) span.1

/-- A new admission after exclusion of the lost packet can only identify
    its own position, even for an identical request. -/
theorem later_use_is_not_five (xs : List (Event A)) (later : Tx A) (d window : Nat) (sample : Time)
    (ordered : freshAt (project xs) later.request.slot sample window)
    (live : lapsed (project xs).floor later.request.slot later.time d = false)
    (seven : later.pos = 7) :
    observe (project (xs ++ [.tx later])) (.retry later.request) d true true ≠
      .original 5 later.decision := by
  rw [checkpoint, List.foldl_cons, List.foldl_nil, «exact» _ later d ordered.1 live, seven]
  simp

/-- A retained frameless decision can be recovered from the checkpoint
    without any page or application frame. A missing row read cannot do so. -/
theorem retired_at_checkpoint (xs : List (Event A)) (tx : Tx A) (d : Nat)
    (fresh : admissible (project xs) tx.request.slot)
    (live : lapsed (project xs).floor tx.request.slot tx.time d = false)
    (refused : tx.decision = .sourcesRetired) :
    let root := project (xs ++ [.tx tx])
    observe root (.retry tx.request) d true true = .original tx.pos .sourcesRetired ∧
    observe root (.retry tx.request) d false true = .unavailable ∧
    observe root (.retry tx.request) d true false = .behind := by
  intro root
  constructor
  · unfold root
    rw [checkpoint, List.foldl_cons, List.foldl_nil, «exact» _ tx d fresh live, refused]
  · simp [root, checkpoint, observe, Query.slot, step, fresh, fresh.1]

/-- The selected speculative head after validating the contiguous suffix.
    Positions here are database versions, including any intervening controls. -/
structure Predecessor where
  generation : Nat
  pos : Pos
  time : Time
  deriving DecidableEq, Repr

/-- The final read round. Dependency identifiers stand for full ReadKeys.
    The receipt is read separately, at its own anchored directory key. -/
structure Prefetch where
  cut : Predecessor
  slot : Slot
  dependencies : List Nat
  deriving DecidableEq, Repr

/-- Inputs of the ordering turn, distinct from the record that survives.
    required includes dynamically discovered reads.
    result is the route's judgment after its authority and guard checks.
    None covers an answer without recording, including an unrecorded refusal. -/
structure Turn (A : Type) where
  request : Request
  predecessor : Predecessor
  reads : Option Prefetch
  required : List Nat
  pending : List Slot
  sample : Time
  historyWindow : Nat
  retention : Nat
  grant : Pos
  assigned : Time
  result : Option (Decision A)
  units : List Digest

abbrev Orders (A : Type) := Pos → Option (Turn A)

def Turn.window (t : Turn A) : Nat := min 3600000000 t.historyWindow

/-- The in-flight TxKey omits the anchor. Joining only delays the caller.
    Its eventual lookup still has to read its own anchored slot. -/
def joins (k other : Slot) : Bool :=
  decide ({ k with anchor := none } = { other with anchor := none })

def Turn.ready (s : State A) (t : Turn A) : Bool :=
  match t.reads with
  | none => false
  | some r =>
    decide (r.cut = t.predecessor) && decide (r.slot = t.request.slot) &&
    t.required.all (fun key => r.dependencies.contains key) &&
    decide (t.predecessor.pos < t.grant ∧ t.sample ≤ t.assigned ∧
      (0 < t.predecessor.pos → t.predecessor.time ≤ t.assigned)) &&
    match s.lastTx with
    | none => true
    | some (p, time) =>
      decide (p ≤ t.predecessor.pos ∧ time ≤ t.predecessor.time ∧
        (p = t.predecessor.pos → time = t.predecessor.time))

inductive Verdict (A : Type) where
  | join
  | unavailable
  | answer (observation : Observation A)
  | tooLong
  | unrecorded
  | append (record : Tx A)
  deriving DecidableEq, Repr

inductive WindowCheck where
  | expired
  | tooLong
  | valid
  deriving DecidableEq, Repr

/-- RetryIdentity::check_window with an unbounded signed difference. -/
def checkWindow (s : State A) (t : Turn A) : WindowCheck :=
  match t.request.slot.horizon with
  | none => .valid
  | some h =>
    let lower := max t.sample (s.floor.getD t.sample)
    if h ≤ lower then .expired
    else if Int.ofNat t.window < h - lower then .tooLong
    else .valid

/-- The input row comes from the actual prefix, never from a caller's
    claimed miss. Neither a validation nor a retry consumes a grant. -/
def judge (s : State A) (t : Turn A) : Verdict A :=
  if t.pending.any (joins t.request.slot) then .join else
  if !t.ready s then
    (if reached s.floor t.request.slot.horizon then .answer .expired else .unavailable)
  else
  match observe s (.retry t.request) t.retention true true with
  | .miss =>
    match checkWindow s t with
    | .expired => .answer .expired
    | .tooLong => .tooLong
    | .valid =>
      match t.result with
      | none => .unrecorded
      | some decision => .append ⟨t.request, t.grant, t.assigned, decision, t.units, t.sample⟩
  | prior => .answer prior

theorem miss_vacant (s : State A) (r : Request) (duration : Nat)
    (miss : observe s (.retry r) duration true true = .miss) : admissible s r.slot := by
  cases floor : reached s.floor r.slot.horizon with
  | true => simp [observe, Query.slot, floor] at miss
  | false =>
    refine ⟨floor, ?_⟩
    cases row : s.rows r.slot with
    | none => rfl
    | some stored =>
      cases late : lapsed s.floor r.slot stored.time duration <;>
        cases body : stored.body <;>
        simp [observe, Query.slot, floor, row, late, body, compareBody] at miss
      all_goals split at miss <;> contradiction

theorem window_fresh (s : State A) (t : Turn A)
    (empty : admissible s t.request.slot) (ok : checkWindow s t = .valid) :
    freshAt s t.request.slot t.sample t.window := by
  refine ⟨empty, ?_⟩
  cases horizon : t.request.slot.horizon with
  | none => trivial
  | some h =>
    simp only [checkWindow, horizon] at ok
    by_cases expired : h ≤ max t.sample (s.floor.getD t.sample)
    · simp [expired] at ok
    · by_cases tooLong : Int.ofNat t.window < h - max t.sample (s.floor.getD t.sample)
      · simp [expired] at ok
        simp only [Time, Int.ofNat_eq_natCast] at *
        omega
      · change max t.sample (s.floor.getD t.sample) < h ∧
          h ≤ max t.sample (s.floor.getD t.sample) + Int.ofNat t.window
        simp only [Time, Int.ofNat_eq_natCast] at *
        omega

/-- Once the writer has checked its window, a fresh lookup needs only
the absence of a row at this predecessor. Retention cannot expire a
nonexistent body. Unavailable or lagging readers are outside this rule. -/
theorem miss_iff_vacant_of_window (s : State A) (t : Turn A)
    (valid : checkWindow s t = .valid) (duration : Nat) :
    observe s (.retry t.request) duration true true = .miss ↔
      s.rows t.request.slot = none := by
  constructor
  · intro miss
    have empty := (miss_vacant _ _ _ miss).2
    cases row : s.rows t.request.slot with
    | none => rfl
    | some _ => simp [row] at empty
  · intro empty
    have live : reached s.floor t.request.slot.horizon = false := by
      cases horizon : t.request.slot.horizon with
      | none => cases s.floor <;> rfl
      | some h =>
        cases floor : s.floor with
        | none => rfl
        | some lo =>
          have future : ¬ h ≤ lo := by
            intro expired
            have past : h ≤ max t.sample lo := Int.le_trans expired (Int.le_max_right _ _)
            simp [checkWindow, horizon, floor, past] at valid
          simp [reached, future]
    simp [observe, Query.slot, live, empty]

/-- The append boundary is a ready, unjoined miss with a valid window
and a recorded result. The application patch is absent from this test.
The producer still has to justify that result and its selected operations. -/
theorem judge_append_iff (s : State A) (t : Turn A) (tx : Tx A) :
    judge s t = .append tx ↔
      t.pending.any (joins t.request.slot) = false ∧ t.ready s = true ∧
      observe s (.retry t.request) t.retention true true = .miss ∧
      checkWindow s t = .valid ∧ t.result = some tx.decision ∧
      tx = ⟨t.request, t.grant, t.assigned, tx.decision, t.units, t.sample⟩ := by
  constructor
  · intro made
    cases waiting : t.pending.any (joins t.request.slot) with
    | true => simp [judge, waiting] at made
    | false =>
      cases ready : t.ready s with
      | false =>
        cases h : reached s.floor t.request.slot.horizon <;> simp [judge, waiting, ready, h] at made
      | true =>
        cases prior : observe s (.retry t.request) t.retention true true <;>
          simp [judge, waiting, ready, prior] at made
        cases window : checkWindow s t with
        | expired | tooLong => simp [window] at made
        | valid =>
          cases result : t.result with
          | none => simp [window, result] at made
          | some d =>
            simp [window, result] at made
            subst tx
            refine ⟨?_, ?_, ?_, ?_, ?_, rfl⟩ <;> first | rfl | assumption
  · rintro ⟨waiting, ready, prior, window, result, record⟩
    simp only [judge, waiting, ready, Bool.not_true, Bool.false_eq_true, ite_false,
      prior, window, result]
    exact congrArg Verdict.append record.symm

/-- Output inversion recovers the original read, clock and cap. The
    equality covers every fingerprint component, grant, answer and unit. -/
theorem judge_append (s : State A) (t : Turn A) (tx : Tx A)
    (made : judge s t = .append tx) :
    t.ready s = true ∧ t.pending.any (joins t.request.slot) = false ∧
    t.request = tx.request ∧ t.grant = tx.pos ∧ t.assigned = tx.time ∧
    t.result = some tx.decision ∧ t.units = tx.units ∧ t.sample = tx.admittedAt ∧
    freshAt s tx.request.slot tx.admittedAt t.window := by
  obtain ⟨waiting, ready, prior, window, result, record⟩ :=
    (judge_append_iff s t tx).mp made
  have fresh := window_fresh s t (miss_vacant _ _ _ prior) window
  refine ⟨ready, waiting, ?_, ?_, ?_, result, ?_, ?_, ?_⟩
  all_goals rw [record] <;> first | rfl | exact fresh

/-! Comparison after successful encoding, within one database.
The native operations below are parameters, with no injectivity laws.
See tx/src/{family/request,model,adapter/fingerprint,transact/peer}.rs.
An ordinary Submit here excludes Publish (whose retained intent is already bound).
The Submit bytes include the inner retry key, not the principal-scoped ledger key. -/
structure RetryCodec where
  canonicalDigest : List UInt8 → Digest
  submit : List UInt8 → Option (List UInt8) → Digest
  fence : Digest → List UInt8 → Digest
  cover : Digest → Nat → Digest
  tagged : Digest → Digest → Digest

def bindAdmission (c : RetryCodec) (base : Digest) : Option Digest → Digest
  | none => base
  | some tag => c.tagged base tag

/-- Plain guarded_write protobuf after feature normalization, with the
four place bytes in wire order when away from Home. -/
def plainCanonical (place : Option (Vector UInt8 4)) (body : List UInt8)
    (tag : Option Digest) : List UInt8 :=
  let payload := match tag with
    | none => body
    | some d => [255] ++ "rtdb.client-admission.v1".toUTF8.toList ++ [0] ++ d.toList ++ body
  match place with
  | none => payload
  | some p => [255] ++ "rtdb.place.anchor.v1".toUTF8.toList ++ [0] ++ p.toList ++ payload

/-- Without a session override the complete anchored encoding already
contains any admission prefix. A session instead supplies the intent
separately, so even identical canonical bytes do not determine its retry. -/
def plainFingerprint (c : RetryCodec) (place : Option (Vector UInt8 4)) (body : List UInt8)
    (tag : Option Digest) : Option Digest → Digest
  | none => c.canonicalDigest (plainCanonical place body tag)
  | some intent => bindAdmission c intent tag

/-- Projection after native key decoding and feature normalization.
The scope comes from the route. Ticket and horizon are the two parts
of one ledger key. The place codec relates Slot.anchor to the wire. -/
def plainRequest (placeBytes : UInt32 → Vector UInt8 4) (anchor : Option UInt32)
    (scope : Option Digest) (ticket : List UInt8) (horizon : Option Time)
    (body : List UInt8) (tag intent : Option Digest) : Request :=
  let identity := match intent with
    | none => plainCanonical (anchor.map placeBytes) body tag
    | some original => original.toList
  ⟨⟨anchor, scope, none, false, ticket, horizon⟩, identity, none, none, none, [], none, tag⟩

/-- In the plain append branch of decide_request the canonical record
and retry identity can differ. On a session retry even a new resolution
body is immaterial. Without an override the same normalized body suffices.
Validation and missed resolutions return answers and supply no append. -/
theorem plain_append (c : RetryCodec) (placeBytes : UInt32 → Vector UInt8 4)
    (anchor : Option UInt32) (scope : Option Digest) (ticket : List UInt8)
    (horizon : Option Time) (body retryBody : List UInt8) (tag intent : Option Digest)
    (s : State A) (t : Turn A) (tx : Tx A)
    (input : t.request = plainRequest placeBytes anchor scope ticket horizon body tag intent)
    (made : judge s t = .append tx) (ordinary : intent = none → retryBody = body) :
    tx.request = plainRequest placeBytes anchor scope ticket horizon retryBody tag intent ∧
    plainFingerprint c (anchor.map placeBytes) body tag intent =
      plainFingerprint c (anchor.map placeBytes) retryBody tag intent := by
  have committed := (judge_append s t tx made).2.2.1.symm.trans input
  rw [committed]
  cases intent with
  | none => rw [ordinary rfl] <;> exact ⟨rfl, rfl⟩
  | some original => exact ⟨rfl, rfl⟩

theorem session_needs_intent (c : RetryCodec) (place : Option (Vector UInt8 4)) (bytes : List UInt8)
    (x y : Digest) (different : x ≠ y) :
    plainFingerprint c place bytes none (some x) ≠ plainFingerprint c place bytes none (some y) :=
  different

def submitBase (c : RetryCodec) (q : Request) : Digest :=
  let base := c.submit q.canonical q.lineage
  let fenced := if q.fences.isEmpty then base else c.fence base q.fences
  match q.custody with
  | none => fenced
  | some stamp => c.cover fenced stamp

def submitFingerprint (c : RetryCodec) (q : Request) : Digest :=
  bindAdmission c (submitBase c q) q.admission

/-- After tag parsing and canonical decoding, peer.rs requires the live
commitment to match both openings. Outer none means no permit provenance,
some none means provenance without a client tag. -/
def peerBound (canonical live : Option Digest) (recorded : Option (Option Digest)) : Prop :=
  canonical = live ∧ match recorded with
    | none => live = none
    | some tag => tag = live

theorem peer_tagged_iff (tag : Digest) (live : Option Digest)
    (recorded : Option (Option Digest)) :
    peerBound (some tag) live recorded ↔
      live = some tag ∧ recorded = some (some tag) := by
  constructor
  · rintro ⟨eq, bound⟩
    subst live
    cases recorded with
    | none => cases bound
    | some prior => exact ⟨rfl, congrArg some bound⟩
  · rintro ⟨rfl, rfl⟩
    exact ⟨rfl, rfl⟩

/-- Peer decode reinstalls the separately forwarded intent, if any.
Both plain paths can use the canonical tag instead of the live payload. -/
theorem forwarded_plain (c : RetryCodec) (place : Option (Vector UInt8 4))
    (body : List UInt8) (canonical live intent : Option Digest)
    (recorded : Option (Option Digest)) (bound : peerBound canonical live recorded) :
    plainCanonical place body live = plainCanonical place body canonical ∧
    plainFingerprint c place body live intent = plainFingerprint c place body canonical intent := by
  rw [bound.1]
  exact ⟨rfl, rfl⟩

/-- The deciding turn supplies both the lookup slot and the comparison
input, including for a recorded refusal. No evidence follows from a miss. -/
theorem append_fingerprint (c : RetryCodec) (s : State A) (t : Turn A) (tx : Tx A)
    (made : judge s t = .append tx) :
    t.request.slot = tx.request.slot ∧ submitFingerprint c t.request = submitFingerprint c tx.request := by
  rw [(judge_append s t tx made).2.2.1]
  exact ⟨rfl, rfl⟩

/-- A comparable body is selected by the full slot before digest equality.
None means this row cannot be used for this query, never a proof of vacancy. -/
def compareFingerprint (slot : Slot) (stored : Digest) (pos : Pos) (decision : Decision A)
    (wanted : Slot) (candidate : Digest) : Option (Observation A) :=
  if wanted = slot then some (if candidate = stored then .original pos decision else .conflict)
  else none

/-- Exactly the separation needed at a single occupied row and probe.
This applies after the availability, floor and redaction gates. -/
theorem comparison_iff (fp : Request → Digest) (tx : Tx A) (q : Request)
    (same : q.slot = tx.request.slot) :
    compareFingerprint tx.request.slot (fp tx.request) tx.pos tx.decision q.slot (fp q) =
      some (compareBody (.retry q) tx) ↔
    (q ≠ tx.request → fp q ≠ fp tx.request) := by
  by_cases eq : q = tx.request
  · subst q
    simp [compareFingerprint, compareBody]
  · by_cases hit : fp q = fp tx.request <;>
      simp [compareFingerprint, compareBody, same, eq, hit]

theorem other_scope (slot wanted : Slot) (stored candidate : Digest) (pos : Pos)
    (decision : Decision A) (different : wanted ≠ slot) :
    compareFingerprint slot stored pos decision wanted candidate = none := by
  simp [compareFingerprint, different]

/-- A forwarded tagged Submit can be compared using the live commitment
at the producer and the canonical commitment at the committed row. -/
theorem forwarded_append (c : RetryCodec) (s : State A) (t : Turn A) (tx : Tx A)
    (live : Digest) (recorded : Option (Option Digest))
    (bound : peerBound t.request.admission (some live) recorded)
    (made : judge s t = .append tx) :
    recorded = some (some live) ∧ tx.request.admission = some live ∧
    compareFingerprint tx.request.slot (submitFingerprint c tx.request) tx.pos tx.decision
      t.request.slot (c.tagged (submitBase c t.request) live) =
        some (.original tx.pos tx.decision) := by
  have tag := bound.1
  rw [tag] at bound
  have req := (judge_append s t tx made).2.2.1
  refine ⟨((peer_tagged_iff live _ _).mp bound).2, req ▸ tag, ?_⟩
  rw [← req]
  simp [compareFingerprint, submitFingerprint, tag, bindAdmission]

/-- The second turn may have a different prospective decision or no executable
    plan at all. The occupied row supplies the only answer, at the retry's retention. -/
theorem retry_after_append (s : State A) (first retry : Turn A) (tx : Tx A)
    (made : judge s first = .append tx) (same : retry.request.slot = tx.request.slot)
    (alone : retry.pending.any (joins retry.request.slot) = false)
    (ready : retry.ready (step s (.tx tx)) = true) :
    judge (step s (.tx tx)) retry =
      if lapsed s.floor tx.request.slot tx.time retry.retention then .answer .expired
      else if retry.request = first.request then .answer (.original tx.pos tx.decision)
      else .answer .conflict := by
  obtain ⟨_, _, req, _, _, _, _, _, fresh⟩ := judge_append s first tx made
  have vacant := fresh.1
  simp only [judge, alone, ready, Bool.not_true, Bool.false_eq_true, ite_false]
  cases late : lapsed s.floor tx.request.slot tx.time retry.retention <;>
    by_cases eq : retry.request = tx.request <;>
    simp [observe, Query.slot, step, vacant, vacant.1, same, req, compareBody, late, eq]

/-- Even an arbitrary intervening suffix, including erase, restore and floor
    changes, cannot make a same-slot turn append a competing commit image. -/
theorem occupied_retry_cannot_append (s : State A) (first retry : Turn A)
    (tx other : Tx A) (suffix : List (Event A))
    (made : judge s first = .append tx) (same : retry.request.slot = tx.request.slot) :
    judge (suffix.foldl step (step s (.tx tx))) retry ≠ .append other := by
  intro second
  obtain ⟨_, _, _, _, _, _, _, _, fresh⟩ := judge_append s first tx made
  obtain ⟨_, _, req, _, _, _, _, _, again⟩ := judge_append _ retry other second
  have occupied := not_fresh_again s tx suffix fresh.1
  rw [← same, req] at occupied
  exact occupied again.1

/-- Only the original retained decision contributes terminal evidence for
a retry. In particular a miss, expiry, or conflict is not a recorded refusal. -/
def Observation.settlement : Observation A → Logkeeper.Settlement.Verdict (Pos × Decision A)
  | .original p d => .decided (p, d)
  | .unavailable | .behind | .miss | .expired | .unverifiable _ | .conflict => .pending

/-- After an actual ordered append, losing the reply and observing the
same slot recovers the original decision only for the original binding.
The retained row must still be readable and live. -/
theorem retry_settlement (s : State A) (t : Turn A) (tx : Tx A) (r : Request)
    (made : judge s t = .append tx) (same : r.slot = tx.request.slot)
    (live : lapsed s.floor tx.request.slot tx.time t.retention = false) :
    (observe (step s (.tx tx)) (.retry r) t.retention true true).settlement =
      if r = t.request then .decided (tx.pos, tx.decision) else .pending := by
  obtain ⟨_, _, req, _, _, _, _, _, fresh⟩ := judge_append s t tx made
  rw [req]
  by_cases eq : r = tx.request
  · subst r
    rw [«exact» s tx t.retention fresh.1 live, ite_eq_left rfl]
    rfl
  · rw [changed s tx r t.retention fresh.1 same eq live, ite_eq_right eq]
    rfl

/-- Later conflicting terminal evidence cannot replace the original
position or decision, even if the request key was reused. -/
theorem contradictory_receipt [DecidableEq A] (tx : Tx A) (p : Pos) (d : Decision A)
    (different : (tx.pos, tx.decision) ≠ (p, d)) :
    Logkeeper.Settlement.Verdict.observe
      (Observation.original tx.pos tx.decision).settlement
      (Observation.original p d).settlement = (.revoked, .contradicted) := by
  simp only [Observation.settlement, Logkeeper.Settlement.Verdict.observe, ite_eq_right different]

theorem ordered_read (s : State A) (t : Turn A) (tx : Tx A)
    (made : judge s t = .append tx) :
    ∃ r, t.reads = some r ∧ r.cut = t.predecessor ∧ r.slot = tx.request.slot ∧
      (∀ key ∈ t.required, key ∈ r.dependencies) ∧ t.predecessor.pos < tx.pos := by
  obtain ⟨ready, _, request, grant, _⟩ := judge_append s t tx made
  cases reads : t.reads with
  | none => simp [Turn.ready, reads] at ready
  | some r =>
    simp only [Turn.ready, reads, Bool.and_eq_true, decide_eq_true_eq, and_assoc] at ready
    obtain ⟨cut, slot, complete, afterHead, _⟩ := ready
    refine ⟨r, rfl, cut, slot.trans (congrArg Request.slot request), ?_, grant ▸ afterHead⟩
    simpa [List.all_eq_true] using complete

/-- Historical provenance for one selected run. The same turn map
    applies across page boundaries. Followers only consume decoded events. -/
def serializedOk (orders : Orders A) (s : State A) : Event A → Prop
  | .tx tx => (orders tx.pos).map (judge s) = some (.append tx)
  | .erase _ | .restore .. | .floor _ => True

instance [DecidableEq A] (orders : Orders A) (s : State A) : ∀ e, Decidable (serializedOk orders s e)
  | .tx tx => inferInstanceAs (Decidable ((orders tx.pos).map (judge s) = some (.append tx)))
  | .erase _ | .restore .. | .floor _ => instDecidableTrue

/-- The guarded run of `serializedOk` (`Logkeeper.Fold.guarded`): every
    transaction is the append its own turn judged, at the state it meets. -/
def Serialized (orders : Orders A) (s : State A) (es : List (Event A)) : Prop :=
  Logkeeper.Fold.guarded (serializedOk orders) step s es

/-- `Logkeeper.Fold.guarded_append`. -/
theorem serialized_append (orders : Orders A) (s : State A) (xs ys : List (Event A)) :
    Serialized orders s (xs ++ ys) ↔
      Serialized orders s xs ∧ Serialized orders (xs.foldl step s) ys :=
  Logkeeper.Fold.guarded_append (serializedOk orders) step s xs ys

/-- Hold a successful decision fixed and replace its prefetch. The
remaining admission checks do not read this field. Coverage is a set
condition even when physical reads and the declaration have duplicates. -/
theorem append_prefetch_iff {A : Type} {s : State A} {t : Turn A}
    {tx : Tx A} (made : judge s t = .append tx) (r : Prefetch) :
    judge s { t with reads := some r } = .append tx ↔
      r.cut = t.predecessor ∧ r.slot = t.request.slot ∧
        ∀ key ∈ t.required, key ∈ r.dependencies := by
  obtain ⟨alone, ready, unseen, valid, result, record⟩ :=
    (judge_append_iff _ _ _).mp made
  have enough : judge s { t with reads := some r } = .append tx ↔
      Turn.ready s { t with reads := some r } = true :=
    ⟨fun h => (judge_append _ _ _ h).1, fun h =>
      (judge_append_iff _ _ _).mpr ⟨alone, h, unseen, valid, result, record⟩⟩
  rw [enough]
  cases reads : t.reads with
  | none => simp [Turn.ready, reads] at ready
  | some old =>
    simp only [Turn.ready, reads, Bool.and_eq_true] at ready
    simp only [Turn.ready, Bool.and_eq_true, ready.1.2, ready.2, and_true,
      decide_eq_true_eq, List.all_eq_true, List.contains_iff_mem, and_assoc]

/-- Filling an unused order slot preserves every previously serialized
prefix. No prior request or transaction needs to be evaluated again. -/
theorem serialized_extension {A : Type} {old new : Orders A}
    (extendsOrders : ∀ p, old p ≠ none → new p = old p) {s events}
    (valid : Serialized old s events) : Serialized new s events := by
  refine _root_.Logkeeper.Fold.guarded_mono step ?_ s events valid
  intro prior event ok
  cases event with
  | tx t =>
    rw [serializedOk] at ok ⊢
    have present : old t.pos ≠ none := by
      intro missing
      rw [missing] at ok
      cases ok
    rw [extendsOrders t.pos present]
    exact ok
  | _ => trivial

/-- Terms for one decision independent of all receipt rows. Check the
issued turn against the common floor and the preceding position and time.
The terminal equality binds the sample, units and selected result as well. -/
def orderTerms (orders : Orders A) (floor : Option Time) (last : Option (Pos × Time))
    (x : Tx A) : Prop :=
  ∃ t, orders x.pos = some t ∧
    t.pending.any (joins t.request.slot) = false ∧
    t.ready ⟨floor, fun _ => none, last⟩ = true ∧
    checkWindow ⟨floor, fun _ => none, last⟩ t = .valid ∧
    t.result = some x.decision ∧
    x = ⟨t.request, t.grant, t.assigned, x.decision, t.units, t.sample⟩

/-- One lookup per distinct slot in the initial state, followed by checks
that need only the preceding position and time. There are no intervening
floor, erasure or restoration events in this transaction-only segment. -/
def offers (orders : Orders A) (s : State A) (xs : List (Tx A)) : Prop :=
  (∀ x ∈ xs, admissible s x.request.slot) ∧
  xs.Pairwise (fun a b => a.request.slot ≠ b.request.slot) ∧
  Logkeeper.Fold.guarded (orderTerms orders s.floor)
    (fun _ x => some (x.pos, x.time)) s.lastTx xs

theorem serialized_tx_iff (orders : Orders A) (s : State A) (x : Tx A) :
    serializedOk orders s (.tx x) ↔
      admissible s x.request.slot ∧ orderTerms orders s.floor s.lastTx x := by
  change (orders x.pos).map (judge s) = some (.append x) ↔ _
  rw [Option.map_eq_some_iff]
  constructor
  · rintro ⟨t, issued, made⟩
    obtain ⟨idle, ready, _, window, result, record⟩ := (judge_append_iff _ _ _).mp made
    obtain ⟨_, _, _, _, _, _, _, _, free⟩ := judge_append _ _ _ made
    exact ⟨free.1, t, issued, idle, ready, window, result, record⟩
  · rintro ⟨free, t, issued, idle, ready, window, result, record⟩
    refine ⟨t, issued, (judge_append_iff _ _ _).mpr ⟨idle, ready, ?_, window, result, record⟩⟩
    have same : x.request = t.request := congrArg Tx.request record
    rw [same] at free
    exact (miss_iff_vacant_of_window s t window _).mpr (Option.isNone_iff_eq_none.mp free.2)

/-- Adding a decision at a fresh slot removes precisely that slot from
the set available to the rest of the batch. -/
theorem admissible_after_tx {s : State A} {x : Tx A}
    (free : admissible s x.request.slot) (k : Slot) :
    admissible (step s (.tx x)) k ↔ admissible s k ∧ x.request.slot ≠ k := by
  rw [step, ite_eq_left free]
  by_cases same : k = x.request.slot
  · simp [admissible, same]
  · simp [admissible, same, Ne.symm same]

/-- An exact alternative to replaying the directory at each judgment.
Slot admission reads the initial directory alone. Term validation then
visits the predecessor stamps in order, even across physical gaps. -/
theorem serialized_offers_iff (orders : Orders A) (s : State A) (xs : List (Tx A)) :
    Serialized orders s (xs.map Event.tx) ↔ offers orders s xs := by
  induction xs generalizing s with
  | nil => exact iff_of_true trivial ⟨by simp, by simp, trivial⟩
  | cons x xs ih =>
    change serializedOk orders s (.tx x) ∧ Serialized orders (step s (.tx x)) (xs.map Event.tx) ↔ _
    rw [serialized_tx_iff, ih]
    constructor
    · rintro ⟨⟨free, issued⟩, remaining, fresh, later⟩
      have tail := fun y mem => (admissible_after_tx free y.request.slot).mp (remaining y mem)
      rw [step, ite_eq_left free] at later
      refine ⟨?_, List.pairwise_cons.mpr ⟨fun y mem => (tail y mem).2, fresh⟩, issued, later⟩
      intro y mem
      rcases List.mem_cons.mp mem with rfl | rest
      · exact free
      · exact (tail y rest).1
    · rintro ⟨vacant, distinct, issued, later⟩
      have free := vacant x (.head _)
      obtain ⟨apart, fresh⟩ := List.pairwise_cons.mp distinct
      refine ⟨⟨free, issued⟩, fun y mem => (admissible_after_tx free _).mpr
        ⟨vacant y (.tail _ mem), apart y mem⟩, fresh, ?_⟩
      rw [step, ite_eq_left free]
      exact later

/-- When the predecessor stamp and floor agree, the only other initial
state observation made by a proposed sequence is vacancy on its slots. -/
theorem serialized_vacancy {orders : Orders A} {s u : State A} {xs : List (Tx A)}
    (floor : s.floor = u.floor) (head : s.lastTx = u.lastTx)
    (same : ∀ x ∈ xs, admissible s x.request.slot ↔ admissible u x.request.slot) :
    Serialized orders s (xs.map Event.tx) ↔ Serialized orders u (xs.map Event.tx) := by
  rw [serialized_offers_iff, serialized_offers_iff, offers, offers, floor, head]
  exact and_congr_left (fun _ => forall_congr' fun x =>
    forall_congr' fun h => same x h)

/-- The accepted turn's time window already excludes every expired horizon.
This check depends on the floor, never on a row or its retention status. -/
theorem orderTerms.live {orders : Orders A} {lo : Option Time}
    {last : Option (Pos × Time)} {x : Tx A} (valid : orderTerms orders lo last x) :
    reached lo x.request.slot.horizon = false := by
  obtain ⟨t, _, _, _, window, _, record⟩ := valid
  rw [show x.request = t.request from congrArg Tx.request record]
  exact (miss_vacant _ _ t.retention ((miss_iff_vacant_of_window _ _ window _).mpr rfl)).1

def transactionSlots (es : List (Event A)) : List Slot :=
  es.filterMap fun e => match e with
    | .tx x => some x.request.slot
    | _ => none

/-- Only the floor and preceding transaction stamp participate in the
ordered pass. An erasure or restoration can hide a body but never free a slot. -/
def advanceClock (c : Option Time × Option (Pos × Time)) :
    Event A → Option Time × Option (Pos × Time)
  | .tx x => (c.1, some (x.pos, x.time))
  | .floor t => (some (max t (c.1.getD t)), c.2)
  | .erase _ | .restore .. => c

def scheduleTerms (orders : Orders A) (c : Option Time × Option (Pos × Time)) :
    Event A → Prop
  | .tx x => orderTerms orders c.1 c.2 x
  | .floor _ | .erase _ | .restore .. => True

/-- Exact admission for an arbitrary mixed history. Read the initial
directory once per distinct offered slot. The ordered part then uses
only the running clock, and duplicate slots always fail. -/
theorem serialized_schedule_iff (orders : Orders A) (s : State A) (es : List (Event A)) :
    Serialized orders s es ↔
      (∀ k ∈ transactionSlots es, s.rows k = none) ∧
      (transactionSlots es).Nodup ∧
      Logkeeper.Fold.guarded (scheduleTerms orders) advanceClock (s.floor, s.lastTx) es := by
  induction es generalizing s with
  | nil => exact iff_of_true trivial ⟨by simp [transactionSlots], by simp [transactionSlots], trivial⟩
  | cons e es ih =>
    change serializedOk orders s e ∧ Serialized orders (step s e) es ↔ _
    rw [ih]
    cases e with
    | tx x =>
      rw [serialized_tx_iff]
      change _ ↔ (∀ k ∈ x.request.slot :: transactionSlots es, s.rows k = none) ∧
        (x.request.slot :: transactionSlots es).Nodup ∧ orderTerms orders s.floor s.lastTx x ∧
        Logkeeper.Fold.guarded (scheduleTerms orders) advanceClock
          (s.floor, some (x.pos, x.time)) es
      rw [List.nodup_cons]
      constructor
      · rintro ⟨⟨free, valid⟩, vacant, fresh, later⟩
        rw [step, ite_eq_left free] at vacant later
        have apart : x.request.slot ∉ transactionSlots es := by
          intro dup
          simpa using vacant x.request.slot dup
        refine ⟨?_, ⟨apart, fresh⟩, valid, later⟩
        intro k mem
        rcases List.mem_cons.mp mem with rfl | rest
        · exact Option.isNone_iff_eq_none.mp free.2
        · have ne : k ≠ x.request.slot := fun eq => apart (eq ▸ rest)
          simpa only [ite_eq_right ne] using vacant k rest
      · rintro ⟨vacant, ⟨apart, fresh⟩, valid, later⟩
        have free : admissible s x.request.slot :=
          ⟨valid.live, Option.isNone_iff_eq_none.mpr (vacant _ (.head _))⟩
        refine ⟨⟨free, valid⟩, ?_, fresh, ?_⟩
        · intro k mem
          have ne : k ≠ x.request.slot := fun eq => apart (eq ▸ mem)
          rw [step, ite_eq_left free]
          exact (ite_eq_right ne).trans (vacant k (.tail _ mem))
        · rw [step, ite_eq_left free]
          exact later
    | floor t =>
      simp [serializedOk, transactionSlots, step, Logkeeper.Fold.guarded,
        scheduleTerms, advanceClock]
    | erase u =>
      simp [serializedOk, transactionSlots, step, redact, Logkeeper.Fold.guarded,
        scheduleTerms, advanceClock]
    | restore a b =>
      simp [serializedOk, transactionSlots, step, redact, Logkeeper.Fold.guarded,
        scheduleTerms, advanceClock]

theorem original_turn {orders : Orders A} {s : State A} {tx : Tx A} {es : List (Event A)}
    (run : Serialized orders s (.tx tx :: es)) :
    ∃ t, orders tx.pos = some t ∧ judge s t = .append tx ∧
      freshAt s tx.request.slot tx.admittedAt t.window := by
  rw [Serialized] at run
  have made : (orders tx.pos).map (judge s) = some (.append tx) := run.1
  cases h : orders tx.pos with
  | none => simp [h] at made
  | some t =>
    have issued : judge s t = .append tx := by simpa [h] using made
    exact ⟨t, rfl, issued, (judge_append s t tx issued).2.2.2.2.2.2.2.2⟩

/-- Keep every occurrence, even a duplicate the receipt fold would ignore. -/
def decisionsAt (k : Slot) (es : List (Event A)) : List (Tx A) :=
  es.filterMap fun e => match e with
    | .tx tx => if tx.request.slot = k then some tx else none
    | _ => none

def applications (k : Slot) (es : List (Event A)) : List (Tx A) :=
  (decisionsAt k es).filter fun tx => match tx.decision with
    | .applied _ => true
    | .refused _ | .sourcesRetired => false

/-- The selected arm's ordered mutations, tagged by their original
    transaction. Refusal bookkeeping (e.g. retirement) is outside the
    application projection. No slot lookup, admission or dedup on replay. -/
def mutations {E : Type} (writes : A → List E) (tx : Tx A) : List (Tx A × E) :=
  match tx.decision with
  | .applied answer => (writes answer).map fun op => (tx, op)
  | .refused _ | .sourcesRetired => []

def replayMutations {E : Type} (writes : A → List E) (es : List (Event A)) :
    List (Tx A × E) :=
  es.flatMap fun e => match e with
    | .tx tx => mutations writes tx
    | .erase _ | .restore .. | .floor _ => []

theorem mutations_at {E : Type} (writes : A → List E) (k : Slot) (es : List (Event A)) :
    (replayMutations writes es).filter (fun pair => decide (pair.1.request.slot = k)) =
      (decisionsAt k es).flatMap (mutations writes) := by
  induction es with
  | nil => rfl
  | cons e es ih =>
    cases e with
    | tx tx =>
      have localOps : (mutations writes tx).filter (fun pair => decide (pair.1.request.slot = k)) =
          if tx.request.slot = k then mutations writes tx else [] := by
        cases d : tx.decision with
        | refused _ | sourcesRetired => simp [mutations, d]
        | applied a =>
          simp only [mutations, d]
          generalize writes a = ops
          induction ops with
          | nil => simp
          | cons op ops ih =>
            by_cases same : tx.request.slot = k <;>
              simp [same]
      unfold replayMutations decisionsAt at ih ⊢
      by_cases same : tx.request.slot = k <;>
        simp [List.filter_append, ih, localOps, same]
    | erase _ | restore _ _ | floor _ => exact ih

section WriterControls

private def ticket : Request :=
  ⟨⟨some 1, none, none, false, [5], some 110⟩, [42], none, none, none, [], none, none⟩

private def beforeFive : State Nat :=
  project [.floor 100]

private def fifth : Tx Nat :=
  ⟨ticket, 5, 120, .applied 42, [], 100⟩

private def turn : Turn Nat :=
  ⟨ticket, ⟨1, 4, 99⟩, some ⟨⟨1, 4, 99⟩, ticket.slot, [1, 2]⟩,
    [1, 2], [], 100, 10, 10, 5, 120, some (.applied 42), []⟩

private def seventh : Turn Nat :=
  { turn with
    grant := 7, assigned := 130, predecessor := ⟨1, 6, 121⟩,
    reads := some ⟨⟨1, 6, 121⟩, ticket.slot, [1, 2]⟩ }

theorem sampled_window_controls :
    admissible beforeFive ticket.slot ∧
    ¬ freshAt beforeFive ticket.slot 110 10 ∧
    judge beforeFive { turn with sample := 110 } = .answer .expired ∧
    judge beforeFive { turn with historyWindow := 9 } = .tooLong ∧
    judge beforeFive turn = .append fifth ∧
    judge beforeFive { turn with sample := 90 } = .append { fifth with admittedAt := 90 } ∧
    judge (step beforeFive (.floor 110)) turn = .answer .expired := by
  simp only [freshAt, ticket]
  decide

/-- Historical evidence can distinguish two original records that give
    the same retained answer. The current reader need not recover the sample. -/
theorem same_answer_different_sample :
    let predecessor := { turn.predecessor with time := 119 }
    let order := { turn with
      predecessor := predecessor,
      reads := some ⟨predecessor, ticket.slot, [1, 2]⟩ }
    let early := { fifth with admittedAt := 90 }
    let lookup := fun tx => observe (step beforeFive (.tx tx)) (.retry ticket) 10 true true
    judge beforeFive { order with sample := 90 } = .append early ∧
    judge beforeFive order = .append fifth ∧
    early ≠ fifth ∧
    lookup early = .original 5 (.applied 42) ∧
    lookup early = lookup fifth := by
  decide

theorem read_round_controls :
    judge beforeFive { turn with reads := none } = .unavailable ∧
    judge (step beforeFive (.floor 110)) { turn with reads := none } = .answer .expired ∧
    judge beforeFive { turn with reads := some ⟨turn.predecessor, ticket.slot, [1]⟩ } = .unavailable ∧
    judge beforeFive { turn with reads := some ⟨⟨0, 4, 99⟩, ticket.slot, [1, 2]⟩ } = .unavailable ∧
    judge beforeFive { turn with
      reads := some ⟨turn.predecessor,
      { ticket.slot with anchor := some 2 }, [1, 2]⟩ } = .unavailable ∧
    judge (step beforeFive (.tx fifth)) { turn with grant := 7 } = .unavailable ∧
    judge beforeFive { turn with pending := [ticket.slot] } = .join ∧
    judge beforeFive { turn with result := none } = .unrecorded := by
  decide

theorem retained_application_controls :
    let root := step beforeFive (.tx fifth)
    let unavailablePlan := { seventh with result := none }
    let changedPlan := { seventh with request := { ticket with canonical := [43] } }
    judge root unavailablePlan = .answer (.original 5 (.applied 42)) ∧
    judge root changedPlan = .answer .conflict ∧
    judge beforeFive unavailablePlan = .unrecorded ∧
    judge (step root (.floor 110)) changedPlan = .answer .expired := by
  decide

theorem retained_refusal_controls :
    let refused := { fifth with decision := Decision.sourcesRetired }
    let record := { turn with result := some Decision.sourcesRetired }
    let root := step beforeFive (.tx refused)
    judge beforeFive record = .append refused ∧
    replayMutations (fun n => [n]) [.tx refused] = [] ∧
    judge root seventh = .answer (.original 5 .sourcesRetired) ∧
    judge root { seventh with request := { ticket with intent := some (Vector.replicate 32 1) } } =
      .answer .conflict ∧
    judge (step root (.restore 4 6)) seventh = .answer (.unverifiable 5) ∧
    judge (step (step beforeFive (.tx { fifth with units := [Vector.replicate 32 7] }))
      (.erase (Vector.replicate 32 7))) seventh = .answer (.unverifiable 5) ∧
    judge beforeFive seventh = .append { fifth with pos := 7, time := 130 } := by
  decide

/-- The inadmissible trace has two actual writes even though lookup
    still returns the first answer. A valid trace retains that whole arm. -/
theorem application_controls :
    let rival := { fifth with pos := 7, time := 130, decision := Decision.applied 43 }
    let writes := fun n : Nat => [n, n + 1]
    let orders : Orders Nat := fun v =>
      if v = 5 then some turn else if v = 7 then some { seventh with result := some (.applied 43) } else none
    Serialized orders beforeFive [.tx fifth] ∧
    ¬ Serialized orders beforeFive [.tx { fifth with admittedAt := 101 }] ∧
    ¬ Serialized orders beforeFive [.tx fifth, .tx rival] ∧
    observe (step (step beforeFive (.tx fifth)) (.tx rival)) (.retry ticket) 10 true true =
      .original 5 (.applied 42) ∧
    replayMutations writes [.tx fifth, .tx rival] =
      [(fifth, 42), (fifth, 43), (rival, 43), (rival, 44)] := by
  simp only [Serialized, Logkeeper.Fold.guarded, serializedOk]
  decide

end WriterControls
end RTDB.Core.Resolve.Retained

namespace RTDB.Core.Resolve.Retained

variable {A E S : Type}

/-- The application part of adoption. Receipt occupancy is never a
    condition for executing a decoded record. Control effects and
    refusal housekeeping belong to their own projections. -/
def applyArm (m : Machine S (Tx A × E)) (writes : A → List E) (state : S) : Event A → S
  | .tx tx => (mutations writes tx).foldl m.apply state
  | .erase _ | .restore .. | .floor _ => state

theorem arms_in_order (m : Machine S (Tx A × E)) (writes : A → List E)
    (state : S) (es : List (Event A)) :
    es.foldl (applyArm m writes) state = (replayMutations writes es).foldl m.apply state :=
  (Logkeeper.Fold.Morphism.machine_view (applyArm m writes) m.apply (fun e => replayMutations writes [e]) id
    (fun s e => by cases e <;> simp [applyArm, replayMutations]) state es).trans
    (by simp [replayMutations])

/-- A single pass computes both projections. The application machine
    can be non-idempotent and can inspect the complete transaction. -/
def ownerMachine (root : State A) (m : Machine S (Tx A × E)) (writes : A → List E) :
    Machine (State A × S) (Event A) :=
  Machine.product ⟨root, step⟩ ⟨m.init, applyArm m writes⟩

theorem owner_run (root : State A) (m : Machine S (Tx A × E)) (writes : A → List E)
    (es : List (Event A)) :
    (ownerMachine root m writes).run es =
      (es.foldl step root, m.run (replayMutations writes es)) := by
  rw [ownerMachine, product_fold]
  exact Prod.ext rfl (arms_in_order m writes m.init es)

/-- Single-database, drained order with the full selected vector as the
application projection of the answer.
The caller supplies slot encoding, the common predecessor, ledger readiness
and authentic read-back, but no receipt coordinates or replay answer.
No claim is made about delivery, disclosure, or an unopened directory. -/
theorem ordered_receipt_replay (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos)
    (keyOf : Slot → RetryKey) (guards : List Guard) (program : ProposedOp V)
    (s : State (List (Op V))) (turn : Turn (List (Op V)))
    (batch : { b : Batch V // b.ops ≠ [] ∨ b.key.isSome = true })
    (digest : Digest) (seen : ReadBack)
    (prepared : prepareSubmissionWithEraseRanges port m projection h floor turn.assigned
      (some (keyOf turn.request.slot)) (.guardedWrite guards program) =
      .ok (.writes turn.grant batch))
    (prior : turn.predecessor.pos = h.length)
    (alone : turn.pending.any (joins turn.request.slot) = false)
    (ready : turn.ready s = true) (window : checkWindow s turn = .valid)
    (vacant : s.rows turn.request.slot = none)
    (confirmed : confirms turn.grant digest seen = true) :
    let ordered := { turn with result := some (.applied batch.val.ops) }
    let tx : Tx (List (Op V)) :=
      ⟨turn.request, seen.pos, batch.val.t, .applied batch.val.ops, turn.units, turn.sample⟩
    seen.pos = turn.predecessor.pos + 1 ∧
    batch.val.key = some (keyOf turn.request.slot) ∧
    runProgram port (fold m (h.filterMap id)) program = .ok batch.val.ops ∧
    ((Pipeline.mk h []).stage ⟨h.length, digest, batch.val⟩).bind (fun p => p.publish seen) =
      some ⟨h ++ [some (.batch batch.val)], []⟩ ∧
    judge s ordered = .append tx ∧
    mutations id tx = batch.val.ops.map (fun op => (tx, op)) ∧
    observe (step s (.tx tx)) (.retry turn.request) turn.retention false true = .unavailable ∧
    ∀ retry : Turn (List (Op V)), retry.request.slot = turn.request.slot →
      retry.pending.any (joins retry.request.slot) = false →
      retry.ready (step s (.tx tx)) = true →
      judge (step s (.tx tx)) retry =
        if lapsed s.floor turn.request.slot batch.val.t retry.retention then .answer .expired
        else if retry.request = turn.request then .answer (.original seen.pos tx.decision)
        else .answer .conflict := by
  intro ordered tx
  obtain ⟨pos, shape, _, selected, publish⟩ := keyed_ordered_effect port m projection h floor
    turn.assigned (keyOf turn.request.slot) guards program turn.grant batch digest seen prepared
  have slot : seen.pos = turn.grant := by
    simp only [confirms, decide_eq_true_eq] at confirmed
    exact confirmed.1
  have time : batch.val.t = turn.assigned := congrArg Batch.t shape
  have made : judge s ordered = .append tx := by
    refine (judge_append_iff s ordered tx).mpr ⟨alone, ready,
      (miss_iff_vacant_of_window s turn window turn.retention).mpr vacant, window, rfl, ?_⟩
    dsimp only [ordered, tx]
    rw [slot, time]
  refine ⟨slot.trans (pos.trans (congrArg Nat.succ prior.symm)), congrArg Batch.key shape,
    selected, publish.mpr confirmed, made, rfl, ?_, ?_⟩
  · obtain ⟨_, _, _, _, _, _, _, _, admitted⟩ := judge_append s ordered tx made
    have fresh := admitted.1
    change observe (step s (.tx tx)) (.retry tx.request) turn.retention false true = .unavailable
    simp [observe, Query.slot, step, fresh, fresh.1]
  intro retry same waiting next
  exact retry_after_append s ordered retry tx made same waiting next

/-- A duplicate would change the actual accumulator even though the
    receipt projection ignores it. The refusal contributes no increment. -/
theorem non_idempotent_application :
    let counter : Machine Nat (Tx Nat × Nat) := ⟨0, fun n pair => n + pair.2⟩
    let machine := ownerMachine beforeFive counter (fun amount => [amount])
    let refused := { fifth with decision := Decision.sourcesRetired }
    (machine.run [.tx fifth]).2 = 42 ∧
    (machine.run [.tx refused]).2 = 0 ∧
    (machine.run [.tx fifth, .tx { fifth with pos := 7 }]).2 = 84 := by
  decide

end RTDB.Core.Resolve.Retained

namespace RTDB.Core.Resolve.Retained

variable {A E S : Type}

/-- Cut the decoded owner stream, not the physical log at a purported event count. -/
theorem owner_append (root : State A) (m : Machine S (Tx A × E)) (writes : A → List E)
    (xs ys : List (Event A)) :
    (ownerMachine root m writes).run (xs ++ ys) =
      ys.foldl (ownerMachine root m writes).apply ((ownerMachine root m writes).run xs) := by
  simp only [Machine.run, List.foldl_append]

/-- The step gets the actual decomposition of the fixed history, so a producer
can be inverted at this occurrence even when the same value occurs elsewhere. -/
theorem owner_induction (root : State A) (m : Machine S (Tx A × E)) (writes : A → List E)
    (es : List (Event A)) (P : List (Event A) → State A × S → Prop)
    (start : P [] (root, m.init))
    (advance : ∀ xs e ys, es = xs ++ e :: ys →
      P xs ((ownerMachine root m writes).run xs) →
      P (xs ++ [e]) ((ownerMachine root m writes).apply ((ownerMachine root m writes).run xs) e)) :
    P es ((ownerMachine root m writes).run es) := by
  suffices go : ∀ ys xs, es = xs ++ ys → P xs ((ownerMachine root m writes).run xs) →
      P es ((ownerMachine root m writes).run es) from go es [] rfl start
  intro ys
  induction ys with
  | nil =>
    intro xs splitAt prior
    rw [List.append_nil] at splitAt
    rw [splitAt]
    exact prior
  | cons e ys ih =>
    intro xs splitAt prior
    apply ih (xs ++ [e]) (by simpa only [List.append_assoc, List.singleton_append] using splitAt)
    rw [owner_append]
    exact advance xs e ys splitAt prior

/-- Unit decrement with inclusive lower bound one. This is the single-cell
bounded alternative, with no external index or cached eligibility test. -/
def reserve (stock : Int64) : Option Int64 :=
  BoundedAdd.apply ⟨-1, 1, Int64.maxValue⟩ stock

def reserveDecision (stock : Int64) : Decision (Option Int64) :=
  .applied (reserve stock)

/-- The selected concrete put supplies the after-value. An empty arm carries
no put. The retained answer here projects only this cell of the selected arm. -/
def stockMachine (root : State (Option Int64)) (initial : Int64) :
    Machine (State (Option Int64) × Int64) (Event (Option Int64)) :=
  ownerMachine root ⟨initial, fun _ pair => pair.2⟩ Option.toList

/-- Construct the turn after fresh reserve admission. For an existing producer
use ReserveHistory.at_tx, which also requires the unchanged turn to append. -/
def reserveTurn (s : State (Option Int64) × Int64) (t : Turn (Option Int64)) :
    Verdict (Option Int64) :=
  judge s.1 { t with result := some (reserveDecision s.2) }

variable {root : State (Option Int64)} {initial : Int64}
  {es xs ys : List (Event (Option Int64))} {orders : Orders (Option Int64)}
  {tx : Tx (Option Int64)}

theorem stock_append (root : State (Option Int64)) (initial : Int64)
    (xs ys : List (Event (Option Int64))) :
    (stockMachine root initial).run (xs ++ ys) =
      ys.foldl (stockMachine root initial).apply ((stockMachine root initial).run xs) := by
  unfold stockMachine
  exact owner_append _ _ _ xs ys

theorem stock_receipts (root : State (Option Int64)) (initial : Int64)
    (xs : List (Event (Option Int64))) :
    ((stockMachine root initial).run xs).1 = xs.foldl step root := by
  unfold stockMachine
  rw [owner_run]

/-- Every transaction in this specialization is an admitted reserve.
Control provenance and the physical cut belong to the supplying journal.
In particular, a raw replay of an arbitrary answer does not imply this predicate. -/
def ReserveHistory (orders : Orders (Option Int64)) (root : State (Option Int64))
    (initial : Int64) (es : List (Event (Option Int64))) : Prop :=
  Serialized orders root es ∧
  ∀ (xs : List (Event (Option Int64))) (tx : Tx (Option Int64)) (ys : List (Event (Option Int64)))
    (t : Turn (Option Int64)), es = xs ++ .tx tx :: ys → orders tx.pos = some t →
    t.result = some (reserveDecision ((stockMachine root initial).run xs).2)

theorem ReserveHistory.at_tx (legal : ReserveHistory orders root initial es)
    (splitAt : es = xs ++ .tx tx :: ys) :
    ∃ t, orders tx.pos = some t ∧
      judge ((stockMachine root initial).run xs).1 t = .append tx ∧
      reserveTurn ((stockMachine root initial).run xs) t = .append tx := by
  have serial := legal.1
  rw [splitAt, serialized_append] at serial
  obtain ⟨t, issued, made, _⟩ := original_turn serial.2
  have selected := legal.2 xs tx ys t splitAt issued
  refine ⟨t, issued, ?_, ?_⟩
  · rw [stock_receipts]
    exact made
  · unfold reserveTurn
    rw [← selected, stock_receipts]
    exact made

theorem ReserveHistory.take_left (legal : ReserveHistory orders root initial (xs ++ ys)) :
    ReserveHistory orders root initial xs := by
  refine ⟨((serialized_append _ _ _ _).mp legal.1).1, ?_⟩
  intro before record after t splitAt issued
  refine legal.2 before record (after ++ ys) t ?_ issued
  rw [splitAt, List.append_assoc, List.cons_append]

theorem reserve_append (root : State (Option Int64)) (initial : Int64)
    (xs : List (Event (Option Int64))) (t : Turn (Option Int64)) (tx : Tx (Option Int64))
    (made : reserveTurn ((stockMachine root initial).run xs) t = .append tx) :
    tx.decision = reserveDecision ((stockMachine root initial).run xs).2 ∧
    ((stockMachine root initial).run (xs ++ [.tx tx])).1.rows tx.request.slot =
      some ⟨tx.pos, tx.time, some tx⟩ ∧
    ((stockMachine root initial).run (xs ++ [.tx tx])).2 =
      (reserve ((stockMachine root initial).run xs).2).getD ((stockMachine root initial).run xs).2 := by
  let prior := (stockMachine root initial).run xs
  obtain ⟨_, _, _, _, _, result, _, _, fresh⟩ :=
    judge_append prior.1 { t with result := some (reserveDecision prior.2) } tx made
  have arm : tx.decision = reserveDecision prior.2 := (Option.some.inj result).symm
  rw [stock_append]
  refine ⟨arm, ?_, ?_⟩
  · change (step prior.1 (.tx tx)).rows tx.request.slot = _
    simp [step, fresh.1]
  · change (applyArm (S := Int64) (E := Int64) ⟨initial, fun _ pair => pair.2⟩
      Option.toList prior.2 (.tx tx)) = (reserve prior.2).getD prior.2
    cases selected : reserve prior.2 <;> simp [applyArm, mutations, arm, reserveDecision, selected, Option.toList]

/-- A status read at the named post-cut needs no retry-age assumption.
The result is the selected arm even when it performed no write. -/
theorem ReserveHistory.at_cut (legal : ReserveHistory orders root initial es)
    (splitAt : es = xs ++ .tx tx :: ys) (duration : Nat) :
    let prior := (stockMachine root initial).run xs
    let post := (stockMachine root initial).run (xs ++ [.tx tx])
    observe post.1 (.status tx.request.slot) duration true true =
      .original tx.pos (reserveDecision prior.2) ∧
    post.2 = (reserve prior.2).getD prior.2 := by
  obtain ⟨t, _, made, selected⟩ := legal.at_tx splitAt
  obtain ⟨arm, row, stock⟩ := reserve_append root initial xs t tx selected
  obtain ⟨_, _, _, _, _, _, _, _, fresh⟩ := judge_append _ t tx made
  refine ⟨?_, stock⟩
  have live : reached ((stockMachine root initial).run (xs ++ [.tx tx])).1.floor
      tx.request.slot.horizon = false := by
    rw [stock_append]
    change reached (step ((stockMachine root initial).run xs).1 (.tx tx)).floor _ = false
    simp [step, fresh.1, fresh.1.1]
  simp [observe, Query.slot, live, row, compareBody, arm]

/-- Receipt erasure removes the body from lookup. The event describes the
receipt dependency only, not a deletion of the independently live counter. -/
theorem ReserveHistory.erased_body (legal : ReserveHistory orders root initial es)
    {unit : Digest} (splitAt : es = xs ++ .tx tx :: .erase unit :: ys)
    (covered : tx.units.contains unit = true) :
    let after := (stockMachine root initial).run (xs ++ [.tx tx, .erase unit])
    after.1.rows tx.request.slot = some ⟨tx.pos, tx.time, none⟩ ∧
    after.2 = ((stockMachine root initial).run (xs ++ [.tx tx])).2 := by
  obtain ⟨t, _, made, _⟩ := legal.at_tx splitAt
  obtain ⟨_, _, _, _, _, _, _, _, fresh⟩ := judge_append _ t tx made
  dsimp only
  rw [stock_append, stock_append]
  refine ⟨?_, rfl⟩
  change (step (step ((stockMachine root initial).run xs).1 (.tx tx)) (.erase unit)).rows _ = _
  simp [step, fresh.1, redact, Option.filter_some, List.contains_iff_mem.mp covered]

/-- A finite installed image agrees on its declared domain only. Extending
the bounded rule to stock three would incorrectly turn a refusal into a put. -/
theorem reserve_image (cell : CounterCell) :
    inventorySelection cell [false, false, true] 2 0 = .ok (reserve 0) ∧
    inventorySelection cell [false, false, true] 2 1 = .ok (reserve 1) ∧
    inventorySelection cell [false, false, true] 2 2 = .ok (reserve 2) ∧
    inventorySelection cell [false, false, true] 2 3 = .error (.counterOutOfBounds cell) ∧
    reserve 3 = some 2 := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- Two fresh, otherwise identical turns at different stock cuts. An ordinary
unrecorded denial cannot be substituted for the keyed empty alternative. -/
theorem reserve_controls :
    let root : State (Option Int64) := project [.floor 100]
    let input : Turn (Option Int64) :=
      ⟨ticket, turn.predecessor, turn.reads, turn.required, [], 100, 10, 10, 5, 120, none, []⟩
    let win : Tx (Option Int64) := ⟨ticket, 5, 120, .applied (some 1), [], 100⟩
    let denied := { win with decision := .applied none }
    let post := (stockMachine root 1).run [.tx denied]
    judge root input = .unrecorded ∧
    judge root { input with result := some (reserveDecision 2) } = .append win ∧
    judge root { input with result := some (reserveDecision 1) } = .append denied ∧
    post.2 = 1 ∧ observe post.1 (.retry ticket) 10 true true = .original 5 (.applied none) ∧
    observe root (.retry ticket) 10 true true = .miss := by
  decide

theorem forged_stock_excluded (orders : Orders (Option Int64)) (root : State (Option Int64))
    (record : Tx (Option Int64)) (forged : record.decision = .applied (some 99))
    (tail : List (Event (Option Int64))) :
    ¬ ReserveHistory orders root 2 (.tx record :: tail) := by
  intro legal
  obtain ⟨t, _, _, made⟩ := legal.at_tx (xs := []) (tx := record) (ys := tail) rfl
  have arm := (reserve_append root 2 [] t record made).1
  have impossible : (Decision.applied (some (99 : Int64))) = reserveDecision 2 := forged.symm.trans arm
  exact (by decide : Decision.applied (some (99 : Int64)) ≠ reserveDecision 2) impossible

end RTDB.Core.Resolve.Retained

namespace RTDB.Core.Resolve.Retained

section LastUnit

variable {orders : Orders (Option Int64)} {root : State (Option Int64)}
  {es xs mid ys : List (Event (Option Int64))} {a b : Tx (Option Int64)} {n : Int64}

/-- Registry.register with Bounds and Registry.bind with amount one.
The answer projects the resulting cell, while the native condition result reports the delta. -/
theorem registered_reserve_exact (stock next : Int64) :
    bindDelta (-1) 1 = some (-1) ∧
    (reserve stock = some next ↔
      (1 : Int64).toInt ≤ stock.toInt + (-1 : Int64).toInt * (1 : Int64).toInt ∧
      stock.toInt + (-1 : Int64).toInt * (1 : Int64).toInt ≤ Int64.maxValue.toInt ∧
      next.toInt = stock.toInt + (-1 : Int64).toInt * (1 : Int64).toInt) := by
  have bound : bindDelta (-1) 1 = some (-1) := by decide
  exact ⟨bound, registered_add_exact ⟨-1, 1, Int64.maxValue⟩ 1 (-1) stock next bound⟩

private theorem reserve_cut (legal : ReserveHistory orders root 2 es)
    (split : es = xs ++ (.tx a :: ys)) :
    a.decision = reserveDecision ((stockMachine root 2).run xs).2 ∧
    ((stockMachine root 2).run (xs ++ [.tx a])).2 =
      (reserve ((stockMachine root 2).run xs).2).getD ((stockMachine root 2).run xs).2 := by
  obtain ⟨t, _, _, made⟩ := legal.at_tx split
  obtain ⟨answer, _, stock⟩ := reserve_append root 2 xs t a made
  exact ⟨answer, stock⟩

/-- Count actual transaction occurrences, even across receipt redaction.
Control events have no application effect on this cell. -/
theorem last_unit_prefix (legal : ReserveHistory orders root 2 es) (split : es = xs ++ ys) :
    ((∀ tx, Event.tx tx ∉ xs) → ((stockMachine root 2).run xs).2 = 2) ∧
    (∀ tx, Event.tx tx ∈ xs → ((stockMachine root 2).run xs).2 = 1) := by
  rw [split] at legal
  have prefixLegal := legal.take_left
  refine owner_induction root (S := Int64) (E := Int64) ⟨2, fun _ pair => pair.2⟩
    Option.toList xs (fun pre state =>
      ((∀ tx, Event.tx tx ∉ pre) → state.2 = 2) ∧
      (∀ tx, Event.tx tx ∈ pre → state.2 = 1))
    ⟨fun _ => rfl, fun _ h => by simp at h⟩ ?_
  intro pre e tail cut ih
  obtain ⟨empty, prior⟩ := ih
  cases e with
  | tx tx =>
    have post := (reserve_cut prefixLegal cut).2
    rw [stock_append] at post
    have one : (reserve ((stockMachine root 2).run pre).2).getD
        ((stockMachine root 2).run pre).2 = 1 := by
      by_cases seen : ∃ t, Event.tx t ∈ pre
      · obtain ⟨t, mem⟩ := seen
        have atFloor : ((stockMachine root 2).run pre).2 = 1 := prior t mem
        rw [atFloor]
        decide
      · have full : ((stockMachine root 2).run pre).2 = 2 := empty (fun t mem => seen ⟨t, mem⟩)
        rw [full]
        decide
    exact ⟨fun h => False.elim (h tx (by simp)), fun _ _ => post.trans one⟩
  | erase _ | restore _ _ | floor _ =>
    exact ⟨fun h => empty (fun t mem => h t (List.mem_append_left _ mem)),
      fun t mem => prior t (by simpa using mem)⟩

theorem last_unit_after_tx (legal : ReserveHistory orders root 2 es)
    (split : es = xs ++ (.tx a :: ys)) :
    ((stockMachine root 2).run (xs ++ [.tx a])).2 = 1 :=
  (last_unit_prefix legal (xs := xs ++ [.tx a]) (ys := ys)
    (by simpa using split)).2 a (by simp)

/-- The second transaction takes the empty alternative even if the first
answer was lost or its receipt is no longer readable. -/
theorem last_unit_unique (legal : ReserveHistory orders root 2 es)
    (split : es = xs ++ (.tx a :: (mid ++ (.tx b :: ys))))
    (won : a.decision = .applied (some n)) :
    n = 1 ∧ b.decision = .applied none := by
  obtain ⟨answer, post⟩ := reserve_cut legal split
  rw [reserveDecision, won] at answer
  have spent : reserve ((stockMachine root 2).run xs).2 = some n :=
    (Decision.applied.inj answer).symm
  rw [last_unit_after_tx legal split, spent] at post
  let pre := xs ++ (.tx a :: mid)
  have later : es = pre ++ (.tx b :: ys) := by simp [pre, split]
  have atFloor := (last_unit_prefix legal later).2 a (by simp [pre])
  refine ⟨post.symm, ?_⟩
  rw [(reserve_cut legal later).1, atFloor]
  decide

/-- For a mixed interval only concrete writes of this cell need a no-increase
premise. Refusals, unrelated arms and receipt controls need no such evidence. -/
private theorem stock_nonincreasing {initial : Int64}
    (noRefill : ∀ pre tx tail (next : Int64), mid = pre ++ (.tx tx :: tail) →
      tx.decision = .applied (some next) →
      next.toInt ≤ ((stockMachine root initial).run (xs ++ pre)).2.toInt) :
    ((stockMachine root initial).run (xs ++ mid)).2.toInt ≤
      ((stockMachine root initial).run xs).2.toInt := by
  induction mid generalizing xs with
  | nil => simp
  | cons e rest ih =>
    rw [show xs ++ e :: rest = (xs ++ [e]) ++ rest by simp]
    refine Int.le_trans (ih (xs := xs ++ [e]) ?_) ?_
    · intro pre tx tail next cut put
      simpa using noRefill (e :: pre) tx tail next (by simp only [cut, List.cons_append]) put
    · rw [stock_append]
      change (applyArm (S := Int64) (E := Int64) ⟨initial, fun _ pair => pair.2⟩
        Option.toList ((stockMachine root initial).run xs).2 e).toInt ≤ _
      cases e with
      | tx tx =>
        cases arm : tx.decision with
        | applied value =>
          cases value with
          | none => simp [applyArm, mutations, arm, Option.toList]
          | some next =>
            simpa [applyArm, mutations, arm, Option.toList] using noRefill [] tx rest next rfl arm
        | refused _ | sourcesRetired => simp [applyArm, mutations, arm]
      | erase _ | restore _ _ | floor _ => exact Int.le_refl _

/-- Two admitted reserve turns may straddle arbitrary other transactions.
Only the two turns use the registered rule. The prefix may include refills. -/
theorem last_unit_mixed {initial : Int64} {first second : Turn (Option Int64)}
    (last : ((stockMachine root initial).run xs).2 = 2)
    (earlier : reserveTurn ((stockMachine root initial).run xs) first = .append a)
    (noRefill : ∀ pre tx tail (next : Int64), mid = pre ++ (.tx tx :: tail) →
      tx.decision = .applied (some next) →
      next.toInt ≤ ((stockMachine root initial).run ((xs ++ [.tx a]) ++ pre)).2.toInt)
    (later : reserveTurn ((stockMachine root initial).run ((xs ++ [.tx a]) ++ mid)) second =
      .append b) :
    a.decision = .applied (some 1) ∧ b.decision = .applied none := by
  obtain ⟨win, _, post⟩ := reserve_append root initial xs first a earlier
  rw [last] at win post
  have limit : ((stockMachine root initial).run ((xs ++ [.tx a]) ++ mid)).2.toInt ≤
      ((stockMachine root initial).run (xs ++ [.tx a])).2.toInt :=
    stock_nonincreasing noRefill
  rw [post] at limit
  change _ ≤ (1 : Int64).toInt at limit
  have answer := (reserve_append root initial _ second b later).1
  refine ⟨win, ?_⟩
  rw [answer, reserveDecision]
  cases choice : reserve ((stockMachine root initial).run ((xs ++ [.tx a]) ++ mid)).2 with
  | none => rfl
  | some next =>
    have lower := ((registered_reserve_exact _ next).2.mp choice).1
    rw [show (-1 : Int64).toInt = -1 by decide, show (1 : Int64).toInt = 1 by decide] at lower
    rw [show (1 : Int64).toInt = 1 by decide] at limit
    omega

def raceRequest (actor : UInt8) : Request :=
  ⟨⟨some 1, none, some (Vector.replicate 32 actor), false, [actor], none⟩,
    [1], none, none, none, [], none, none⟩

def raceTurn (actor : UInt8) (cut : Predecessor) (pos : Pos) (time : Time)
    (answer : Option Int64) : Turn (Option Int64) :=
  ⟨raceRequest actor, cut, some ⟨cut, (raceRequest actor).slot, [1, 2]⟩, [1, 2], [],
    time, 10, 10, pos, time, some (.applied answer), []⟩

def raceOrders (first second : UInt8) (later : Option Int64) : Orders (Option Int64) :=
  fun p => if p = 3 then some (raceTurn first ⟨1, 2, 2⟩ 3 3 (some 1))
    else if p = 4 then some (raceTurn second ⟨1, 3, 3⟩ 4 4 later)
    else none

def raceEvents (first second : UInt8) (later : Option Int64) : List (Event (Option Int64)) :=
  [.tx ⟨raceRequest first, 3, 3, .applied (some 1), [], 3⟩,
   .tx ⟨raceRequest second, 4, 4, .applied later, [], 4⟩]

private theorem race_legal (first second : UInt8)
    (serial : Serialized (raceOrders first second none) (project []) (raceEvents first second none)) :
    ReserveHistory (raceOrders first second none) (project []) 2 (raceEvents first second none) := by
  refine ⟨serial, ?_⟩
  intro pre tx tail t cut issued
  cases pre with
  | nil =>
    simp only [raceEvents, List.nil_append, List.cons.injEq, Event.tx.injEq] at cut
    rw [← cut.1] at issued
    simp [raceOrders] at issued
    subst t
    rfl
  | cons e pre =>
    cases pre with
    | nil =>
      simp only [raceEvents, List.cons_append, List.nil_append, List.cons.injEq, Event.tx.injEq] at cut
      rw [← cut.2.1] at issued
      simp [raceOrders] at issued
      subst t
      rw [← cut.1]
      rfl
    | cons f rest =>
      have lengths := congrArg List.length cut
      simp only [raceEvents, List.length_cons, List.length_nil, List.length_append] at lengths
      omega

private def raceObservations (first second : UInt8) : Prop :=
  let after := (stockMachine (project []) 2).run (raceEvents first second none)
  let retry := raceTurn first ⟨1, 4, 4⟩ 5 5 none
  let changed := { retry with request := { retry.request with canonical := [2] } }
  after.2 = 1 ∧
  judge after.1 retry = .answer (.original 3 (.applied (some 1))) ∧
  judge after.1 changed = .answer .conflict ∧
  observe after.1 (.retry (raceRequest second)) 10 true true = .original 4 (.applied none) ∧
  observe after.1 (.retry (raceRequest first)) 10 false true = .unavailable ∧
  observe (project ([] : List (Event (Option Int64)))) (.retry (raceRequest first)) 10 false true =
    .unavailable

/-- Either caller may take the earlier grant. A failed lookup cannot distinguish
a missing append from a lost reply. The actor bytes are symbolic comparison inputs. -/
theorem last_unit_orders :
    ReserveHistory (raceOrders 3 4 none) (project []) 2 (raceEvents 3 4 none) ∧
    ReserveHistory (raceOrders 4 3 none) (project []) 2 (raceEvents 4 3 none) ∧
    raceObservations 3 4 ∧ raceObservations 4 3 := by
  refine ⟨race_legal _ _ ?_, race_legal _ _ ?_, ?_, ?_⟩
  all_goals
    simp only [raceObservations, Serialized, raceEvents, Logkeeper.Fold.guarded, serializedOk]
    decide

/-- Both distinct keys can pass receipt serialization with a stale primary.
The two spends even leave the same final cell as one spend. -/
theorem stale_second_primary :
    Serialized (raceOrders 3 4 (some 1)) (project []) (raceEvents 3 4 (some 1)) ∧
    ((stockMachine (project []) 2).run (raceEvents 3 4 (some 1))).2 = 1 ∧
    ¬ ReserveHistory (raceOrders 3 4 (some 1)) (project []) 2 (raceEvents 3 4 (some 1)) := by
  refine ⟨?_, by decide, ?_⟩
  · simp only [Serialized, raceEvents, Logkeeper.Fold.guarded, serializedOk]
    decide
  · intro legal
    have bad := last_unit_unique legal (xs := []) (mid := []) (ys := [])
      (a := ⟨raceRequest 3, 3, 3, .applied (some 1), [], 3⟩)
      (b := ⟨raceRequest 4, 4, 4, .applied (some 1), [], 4⟩) (n := 1) rfl rfl
    cases bad.2

/-- Compare the same ordered input before either result is published.
The standalone bound has no decision to record on failure. -/
def ordinaryReserveTurn (s : State (Option Int64) × Int64) (t : Turn (Option Int64)) :
    Verdict (Option Int64) :=
  judge s.1 { t with result := (reserve s.2).map fun n => .applied (some n) }

/-- This projection is for a fresh reserve comparison. It does not hide a
prior original, even an empty original returned by retry. -/
def omitEmptyCommit : Verdict (Option Int64) → Verdict (Option Int64)
  | .append tx => if tx.decision = .applied none then .unrecorded else .append tx
  | v => v

theorem ordinary_reserve_projection (s : State (Option Int64) × Int64)
    (t : Turn (Option Int64)) :
    ordinaryReserveTurn s t = omitEmptyCommit (reserveTurn s t) := by
  have ready : ∀ result, Turn.ready s.1 { t with result := result } = t.ready s.1 :=
    fun _ => rfl
  have window : ∀ result, checkWindow s.1 { t with result := result } = checkWindow s.1 t :=
    fun _ => rfl
  simp only [ordinaryReserveTurn, reserveTurn, reserveDecision, judge, ready, window]
  split
  · rfl
  split
  · split <;> rfl
  cases observe s.1 (.retry t.request) t.retention true true <;> try rfl
  cases checkWindow s.1 t <;> try rfl
  cases reserve s.2 <;> rfl

/-- Exact loss of information at a common cut. The observer may include
the whole record, including position and units, on every winning append. -/
theorem reserve_observer_iff {O : Type} (view : Verdict (Option Int64) → O)
    (s : State (Option Int64) × Int64) (t : Turn (Option Int64)) :
    view (reserveTurn s t) = view (ordinaryReserveTurn s t) ↔
      ∀ tx, reserveTurn s t = .append tx → tx.decision = .applied none →
        view (.append tx) = view .unrecorded := by
  rw [ordinary_reserve_projection]
  cases reserveTurn s t <;> simp [omitEmptyCommit]
  all_goals split <;> simp_all

/-- Reuse each actual grant at its own predecessor. No assumption about
the winner, grant number or a vacant slot is supplied by the observer.
This does not replay a shorter journal after deleting the empty records. -/
theorem ReserveHistory.ordinary_at_tx (legal : ReserveHistory orders root 2 es)
    (cut : es = xs ++ .tx a :: ys) :
    ∃ t, orders a.pos = some t ∧
      reserveTurn ((stockMachine root 2).run xs) t = .append a ∧
      ((∀ prior, Event.tx prior ∉ xs) →
        a.decision = .applied (some 1) ∧
        ordinaryReserveTurn ((stockMachine root 2).run xs) t = .append a) ∧
      (∀ prior, Event.tx prior ∈ xs →
        a.decision = .applied none ∧
        ordinaryReserveTurn ((stockMachine root 2).run xs) t = .unrecorded) := by
  obtain ⟨t, issued, _, made⟩ := legal.at_tx cut
  obtain ⟨empty, seen⟩ := last_unit_prefix legal cut
  have arm := (reserve_cut legal cut).1
  refine ⟨t, issued, made, ?_, ?_⟩
  · intro first
    rw [empty first] at arm
    refine ⟨arm, ?_⟩
    rw [ordinary_reserve_projection, made, omitEmptyCommit, arm] <;> rfl
  · intro prior mem
    rw [seen prior mem] at arm
    refine ⟨arm, ?_⟩
    rw [ordinary_reserve_projection, made, omitEmptyCommit, arm] <;> rfl

/-- After the winner the journals can have different rows, positions,
prefetches and even different retry schedules. At every remaining reserve
cut, the shorter journal needs only the unchanged cell to exclude another
winner. No equality of the two lookups follows. -/
theorem ReserveHistory.spent_suffix (legal : ReserveHistory orders root 2 es)
    (cut : es = xs ++ ys) (seen : Event.tx a ∈ xs)
    (other : State (Option Int64)) (left right : Turn (Option Int64)) :
    let s := (stockMachine root 2).run xs
    s.2 = 1 ∧
    (∀ tx, reserveTurn s left = .append tx → tx.decision = .applied none) ∧
    (∀ tx, ordinaryReserveTurn (other, s.2) right ≠ .append tx) := by
  intro s
  have spent : s.2 = 1 := (last_unit_prefix legal cut).2 a seen
  refine ⟨spent, ?_, ?_⟩
  · intro tx made
    have result := (reserve_append root 2 xs left tx made).1
    change tx.decision = reserveDecision s.2 at result
    rw [spent] at result
    exact result
  · intro tx made
    rw [spent] at made
    change judge other { right with result := none } = .append tx at made
    obtain ⟨_, _, _, _, _, impossible, _⟩ := judge_append _ _ _ made
    cases impossible

/-- Continue the two journals separately. Refill takes the first free
position on each side. At floor 14 the empty receipt has lapsed but the
new winning receipt is still live. At 15 both lapse, without undoing a put. -/
theorem reserve_retry_locations (reverse : Bool) :
    let winner : UInt8 := if reverse then 4 else 3
    let other : UInt8 := if reverse then 3 else 4
    let m := stockMachine (project []) 2
    let both := raceEvents winner other none
    let first := both.take 1
    let lose := raceTurn other ⟨1, 3, 3⟩ 4 4 none
    let refill : Tx (Option Int64) := ⟨raceRequest 5, 5, 5, .applied (some 2), [], 5⟩
    let early := { refill with pos := 4, time := 4, admittedAt := 4 }
    let retry := raceTurn other ⟨1, 4, 4⟩ 5 5 none
    let won : Tx (Option Int64) := ⟨raceRequest other, 5, 5, .applied (some 1), [], 5⟩
    let booked := m.run (both ++ [.tx refill])
    let free := m.run (first ++ [.tx early])
    let spent := m.run (first ++ [.tx early, .tx won])
    let lookup := fun (s : State (Option Int64)) (lo : Time) =>
      observe (step s (.floor lo)) (.retry lose.request) 10 true true
    reserveTurn (m.run first) lose = .append ⟨lose.request, 4, 4, .applied none, [], 4⟩ ∧
    ordinaryReserveTurn (m.run first) lose = .unrecorded ∧
    judge (m.run both).1 (raceTurn 5 ⟨1, 4, 4⟩ 5 5 (some 2)) = .append refill ∧
    judge (m.run first).1 (raceTurn 5 ⟨1, 3, 3⟩ 4 4 (some 2)) = .append early ∧
    booked.2 = free.2 ∧
    reserveTurn booked (raceTurn other ⟨1, 5, 5⟩ 6 6 none) =
      .answer (.original 4 (.applied none)) ∧
    ordinaryReserveTurn free retry = .append won ∧
    lookup booked.1 14 = .expired ∧ lookup spent.1 14 = .original 5 (.applied (some 1)) ∧
    lookup booked.1 15 = .expired ∧ lookup spent.1 15 = .expired ∧
    booked.2 = 2 ∧ spent.2 = 1 := by
  cases reverse <;>
    exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

end LastUnit
end RTDB.Core.Resolve.Retained
