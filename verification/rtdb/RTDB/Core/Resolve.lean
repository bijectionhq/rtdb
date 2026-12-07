import RTDB.Core.Fold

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
  | _ => false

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

def admit (key : KeyOf) (h : List (Option (Entry V))) (floor : Pos) (guards : List Guard) :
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


/-- Compatibility name for the System proof of physical guard positions. -/
theorem guard_exact_with_erase_ranges (projection : Guard.TouchProjection) (h : List (Option (Entry V)))
    (floor : Pos) (guards : List Guard) :
    Guard.admitWithEraseRanges projection h floor guards = .ok () ↔
      (∀ guard ∈ guards, floor ≤ guard.since ∧ guard.since ≤ h.length) ∧
      ∀ guard ∈ guards, ∀ entry pos, h[pos - 1]? = some entry →
        guard.since < pos → pos < h.length + 1 → Guard.entryTouchesWithEraseRanges projection guard entry = false :=
  guard_exact projection h floor guards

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

def saturatingDelta (current requested minimum maximum : Int) : Int :=
  if 0 < requested then min requested (max 0 (maximum - current))
  else max requested (min 0 (minimum - current))

/-- A signed 64-bit value. -/
def fitsInt64 (x : Int) : Prop := -9223372036854775808 ≤ x ∧ x < 9223372036854775808

/-- `effective_delta` widens to `i128`, so its delta and the counter it produces fit signed 64 bits for every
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
  rw [if_pos positive]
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

private def boundedWrite (port : ProgramPort S V) (s : S) (cell : CounterCell) (spec : BoundedAdd) :
    Except ProgramRefusal (Option (Op V)) := do
  let current ← port.counter s cell
  if spec.max.toInt < spec.min.toInt then throw (.counterOutOfBounds cell)
  return (spec.apply (current.getD 0)).map fun next =>
    .put cell.table cell.iid cell.valid (port.counterValue s cell next)

private def boundedGroupWrites (port : ProgramPort S V) (s : S) (group : BoundedAddGroup) :
    Except ProgramRefusal (Option (List (Op V))) := do
  let checked ← group.adds.mapM fun (cell, spec) => boundedWrite port s cell spec
  return checked.mapM id

def runProgram (port : ProgramPort S V) (s : S) : ProposedOp V → Except ProgramRefusal (List (Op V))
  | .write op => .ok [op]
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

/-! ## Saturating adds and their recorded results

`runProgram` is unchanged. `runProgramWithResults` refines it: it runs the same programs, threads the original
(predecessor) state beside the evolving one, and records each selected saturating add's result in program
order, including a zero delta. Its writes projection is `runProgram` on every program without a saturating
add (`run_program_with_results_refines`). -/

/-- `SaturatingAddSpec`: a counter cell, a signed requested delta, inclusive bounds, an optional predecessor
floor and an optional crossing threshold with its put. -/
structure SaturatingAdd (V : Type) where
  cell : CounterCell
  requested : Int64
  minimum : Int64
  maximum : Int64
  predecessorFloor : Option Int64
  crossing : Option (Int64 × Op V)

/-- `SaturatingAddResult`. -/
structure SaturatingResult where
  ordinal : Nat
  effectiveDelta : Int
  crossed : Bool
  deriving DecidableEq, Repr

/-- A program with saturating adds. Each saturating add carries its mutation ordinal. -/
inductive ResultProgram (V : Type) where
  | proposed (op : ProposedOp V)
  | saturatingAdd (ordinal : Nat) (add : SaturatingAdd V)
  | sequence (first next : ResultProgram V)

/-- The writes of a run and its saturating results, in program order. -/
structure Run (V : Type) where
  writes : List (Op V)
  results : List SaturatingResult

def Run.ofWrites (writes : List (Op V)) : Run V := ⟨writes, []⟩

def Run.append (before after : Run V) : Run V :=
  ⟨before.writes ++ after.writes, before.results ++ after.results⟩

/-- Run `next` on the state `first` leaves and append the two runs. -/
def runThen (first : Except ε (Run V)) (next : Run V → Except ε (Run V)) : Except ε (Run V) :=
  match first with
  | .error cause => .error cause
  | .ok before => (next before).map (Run.append before)

/-- The predecessor eligibility read: `if_predecessor_at_least` compares the original state's counter. -/
def eligibleAt (port : ProgramPort S V) (original : S) (add : SaturatingAdd V) : Except ProgramRefusal Bool :=
  match add.predecessorFloor with
  | none => .ok true
  | some floor => (port.counter original add.cell).map fun value => decide (floor.toInt ≤ (value.getD 0).toInt)

/-- The effective delta: `saturatingDelta` from the evolving value when eligible, and zero otherwise. -/
def saturatingEffect (add : SaturatingAdd V) (before : Int) (eligible : Bool) : Int :=
  if eligible then saturatingDelta before add.requested.toInt add.minimum.toInt add.maximum.toInt else 0

/-- A crossing happens only from below the threshold to at or above it. -/
def crosses (before delta : Int) : Option (Int64 × Op V) → Bool
  | some (threshold, _) => decide (before < threshold.toInt ∧ threshold.toInt ≤ before + delta)
  | none => false

/-- The counter write, only for a nonzero delta. -/
def counterWrites (port : ProgramPort S V) (s : S) (add : SaturatingAdd V) (before delta : Int) : List (Op V) :=
  if delta = 0 then []
  else [.put add.cell.table add.cell.iid add.cell.valid (port.counterValue s add.cell (Int64.ofInt (before + delta)))]

/-- The crossing put, only for a forward crossing. -/
def crossingWrites (before delta : Int) : Option (Int64 × Op V) → List (Op V)
  | some (threshold, put) => if crosses before delta (some (threshold, put)) then [put] else []
  | none => []

/-- The run of one selected saturating add from the evolving value `before`: the counter write, then the
crossing put, and always one result. -/
def saturatingOutcome (port : ProgramPort S V) (s : S) (ordinal : Nat) (add : SaturatingAdd V) (before : Int)
    (eligible : Bool) : Run V :=
  ⟨counterWrites port s add before (saturatingEffect add before eligible) ++
      crossingWrites before (saturatingEffect add before eligible) add.crossing,
    [⟨ordinal, saturatingEffect add before eligible, crosses before (saturatingEffect add before eligible) add.crossing⟩]⟩

/-- `materialize`'s `Op::SaturatingAdd` arm: refuse inverted bounds, read the evolving value, read eligibility
from the original state, then record the outcome. -/
def saturatingStep (port : ProgramPort S V) (original s : S) (ordinal : Nat) (add : SaturatingAdd V) :
    Except ProgramRefusal (Run V) :=
  if add.maximum.toInt < add.minimum.toInt then .error (.counterOutOfBounds add.cell)
  else
    match port.counter s add.cell with
    | .error cause => .error cause
    | .ok current =>
      match eligibleAt port original add with
      | .error cause => .error cause
      | .ok eligible => .ok (saturatingOutcome port s ordinal add (current.getD 0).toInt eligible)

def runProgramWithResults (port : ProgramPort S V) (original : S) :
    S → ResultProgram V → Except ProgramRefusal (Run V)
  | s, .proposed op => (runProgram port s op).map Run.ofWrites
  | s, .saturatingAdd ordinal add => saturatingStep port original s ordinal add
  | s, .sequence first next =>
    runThen (runProgramWithResults port original s first) fun before =>
      runProgramWithResults port original (before.writes.foldl port.apply s) next

/-- The program, if it has no saturating add. -/
def ResultProgram.proposedOnly : ResultProgram V → Option (ProposedOp V)
  | .proposed op => some op
  | .saturatingAdd _ _ => none
  | .sequence first next =>
    match first.proposedOnly, next.proposedOnly with
    | some a, some b => some (.sequence a b)
    | _, _ => none

/-- The saturating adds' ordinals in program order. -/
def ResultProgram.ordinals : ResultProgram V → List Nat
  | .proposed _ => []
  | .saturatingAdd ordinal _ => [ordinal]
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
      have done : runThen (.ok before) k = .ok (before.append after) := by simp [runThen, hk, Except.map]
      rw [done] at h
      cases h
      exact ⟨before, after, rfl, hk, rfl⟩

/-- The refinement: on a program without a saturating add, `runProgramWithResults` returns exactly
`runProgram`'s writes and records no result. -/
theorem run_program_with_results_refines (port : ProgramPort S V) (original : S) :
    ∀ (r : ResultProgram V) (p : ProposedOp V), r.proposedOnly = some p →
      ∀ s, runProgramWithResults port original s r = (runProgram port s p).map Run.ofWrites
  | .proposed op, p, only, s => by
    have same : op = p := Option.some.inj only
    subst same
    rfl
  | .saturatingAdd _ _, _, only, _ => by
    simp [ResultProgram.proposedOnly] at only
  | .sequence first next, p, only, s => by
    cases hf : first.proposedOnly with
    | none => simp [ResultProgram.proposedOnly, hf] at only
    | some a =>
      cases hn : next.proposedOnly with
      | none => simp [ResultProgram.proposedOnly, hf, hn] at only
      | some b =>
        have unfolded : (ResultProgram.sequence first next).proposedOnly = some (.sequence a b) := by
          simp only [ResultProgram.proposedOnly, hf, hn]
        have same : ProposedOp.sequence a b = p := Option.some.inj (unfolded.symm.trans only)
        subst same
        show runThen (runProgramWithResults port original s first)
            (fun before => runProgramWithResults port original (before.writes.foldl port.apply s) next) =
          (runProgram port s (.sequence a b)).map Run.ofWrites
        rw [run_program_with_results_refines port original first a hf s]
        exact and_then_of_writes (x := runProgram port s a)
          (k := fun before => runProgramWithResults port original (before.writes.foldl port.apply s) next)
          (fun writes => runProgram port (writes.foldl port.apply s) b)
          (fun writes => run_program_with_results_refines port original next b hn (writes.foldl port.apply s))

/-- The writes projection of the refinement: a program without a saturating add commits `runProgram`'s writes
and records no saturating result. -/
theorem run_program_with_results_projects_to_run_program (port : ProgramPort S V) (s : S)
    {r : ResultProgram V} {p : ProposedOp V} (only : r.proposedOnly = some p) :
    (runProgramWithResults port s s r).map Run.writes = runProgram port s p ∧
      (runProgramWithResults port s s r).map Run.results =
        (runProgram port s p).map fun _ => ([] : List SaturatingResult) := by
  rw [run_program_with_results_refines port s r p only s]
  cases runProgram port s p with
  | error _ => exact ⟨rfl, rfl⟩
  | ok _ => exact ⟨rfl, rfl⟩

theorem saturating_step_eq_ok {port : ProgramPort S V} {original s : S} {ordinal : Nat} {add : SaturatingAdd V}
    {run : Run V} (h : saturatingStep port original s ordinal add = .ok run) :
    ∃ current eligible, port.counter s add.cell = .ok current ∧ eligibleAt port original add = .ok eligible ∧
      run = saturatingOutcome port s ordinal add (current.getD 0).toInt eligible := by
  unfold saturatingStep at h
  by_cases inverted : add.maximum.toInt < add.minimum.toInt
  · rw [if_pos inverted] at h
    cases h
  · rw [if_neg inverted] at h
    cases hc : port.counter s add.cell with
    | error _ =>
      rw [hc] at h
      cases h
    | ok current =>
      rw [hc] at h
      cases he : eligibleAt port original add with
      | error _ =>
        rw [he] at h
        cases h
      | ok eligible =>
        rw [he] at h
        cases h
        exact ⟨current, eligible, rfl, rfl, rfl⟩

/-- Eligibility reads the original state only: two original states that agree on the cell's counter give the
same step, whatever the evolving state. -/
theorem the_eligibility_read_is_the_original_state (port : ProgramPort S V) {original original' : S} (s : S)
    (ordinal : Nat) (add : SaturatingAdd V) (same : port.counter original add.cell = port.counter original' add.cell) :
    saturatingStep port original s ordinal add = saturatingStep port original' s ordinal add := by
  have eligible : eligibleAt port original add = eligibleAt port original' add := by
    unfold eligibleAt
    rw [same]
  unfold saturatingStep
  rw [eligible]

/-- Headroom and the crossing read the evolving state: the selected add's delta is `saturatingDelta` of the
evolving value when eligible and zero otherwise, its result is recorded even when the delta is zero, and the
counter is written only for a nonzero delta. -/
theorem a_saturating_add_records_its_result_from_the_evolving_state {port : ProgramPort S V} {original s : S}
    {ordinal : Nat} {add : SaturatingAdd V} {run : Run V} (h : saturatingStep port original s ordinal add = .ok run) :
    ∃ current eligible, port.counter s add.cell = .ok current ∧ eligibleAt port original add = .ok eligible ∧
      run.results = [⟨ordinal, saturatingEffect add (current.getD 0).toInt eligible,
        crosses (current.getD 0).toInt (saturatingEffect add (current.getD 0).toInt eligible) add.crossing⟩] ∧
      (saturatingEffect add (current.getD 0).toInt eligible = 0 →
        run.writes = crossingWrites (current.getD 0).toInt 0 add.crossing) := by
  obtain ⟨current, eligible, counted, read, rfl⟩ := saturating_step_eq_ok h
  refine ⟨current, eligible, counted, read, rfl, fun zero => ?_⟩
  simp [saturatingOutcome, counterWrites, zero]

/-- A crossing only moves forward. -/
theorem a_crossing_moves_the_counter_forward {before delta : Int} {crossing : Option (Int64 × Op V)}
    (crossed : crosses before delta crossing = true) : 0 < delta := by
  rcases crossing with _ | ⟨threshold, _⟩
  · simp [crosses] at crossed
  · simp only [crosses, decide_eq_true_eq] at crossed
    omega

/-- The results of a run are the program's saturating adds in program order. -/
theorem results_follow_program_order (port : ProgramPort S V) (original : S) :
    ∀ (r : ResultProgram V) (s : S) (run : Run V), runProgramWithResults port original s r = .ok run →
      run.results.map SaturatingResult.ordinal = r.ordinals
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
  | .saturatingAdd ordinal add, s, run, h => by
    have step : saturatingStep port original s ordinal add = .ok run := h
    obtain ⟨_, _, _, _, rfl⟩ := saturating_step_eq_ok step
    rfl
  | .sequence first next, s, run, h => by
    have split : runThen (runProgramWithResults port original s first)
        (fun before => runProgramWithResults port original (before.writes.foldl port.apply s) next) = .ok run := h
    obtain ⟨before, after, ran, rest, rfl⟩ := and_then_eq_ok split
    show (before.results ++ after.results).map SaturatingResult.ordinal = first.ordinals ++ next.ordinals
    rw [List.map_append, results_follow_program_order port original first s before ran,
      results_follow_program_order port original next _ after rest]

/-- A committed frame: the original state its program ran at, the program, and the run it recorded. -/
structure CommittedFrame (S V : Type) where
  original : S
  program : ResultProgram V
  run : Run V

def CommittedFrame.Recorded (port : ProgramPort S V) (frame : CommittedFrame S V) : Prop :=
  runProgramWithResults port frame.original frame.original frame.program = .ok frame.run

/-- Replay returns the results the committed frame recorded; it does not recompute them at the retry head. -/
def replayOutcomes (frame : CommittedFrame S V) : List SaturatingResult := frame.run.results

theorem replay_recovers_the_committed_outcomes (port : ProgramPort S V) (frame : CommittedFrame S V)
    (recorded : frame.Recorded port) :
    runProgramWithResults port frame.original frame.original frame.program =
        .ok ⟨frame.run.writes, replayOutcomes frame⟩ ∧
      (replayOutcomes frame).map SaturatingResult.ordinal = frame.program.ordinals :=
  ⟨recorded, results_follow_program_order port frame.original frame.program frame.original frame.run recorded⟩

/-- The mutant crossing that ignores direction. -/
def crossesEitherWay (before delta : Int) : Option (Int64 × Op V) → Bool
  | some (threshold, _) => decide (threshold.toInt ≤ before + delta)
  | none => false

/-- The direction-blind mutant emits a put for a downward move that the bound crossing refuses. -/
theorem the_downward_crossing_mutant_emits_a_put (put : Op V) :
    crossesEitherWay 5 (-1) (some ((3 : Int64), put)) = true ∧ crosses 5 (-1) (some ((3 : Int64), put)) = false := by
  constructor <;> rfl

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
  | writes (atPos : Pos) (batch : { batch : Batch V // batch.ops ≠ [] })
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
    match ops with
    | [] => return .validated (validationAt h t)
    | first :: rest => return .writes (h.length + 1) ⟨⟨t, first :: rest, key, none⟩, by simp⟩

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

theorem write_free_selection_validates_after_range_admission (port : ProgramPort S V) (m : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos) (t : Time) (key : Option RetryKey)
    (guards : List Guard) (program : ProposedOp V) (admitted : Guard.admitWithEraseRanges projection h floor guards = .ok ())
    (writeFree : runProgram port (fold m (h.filterMap id)) program = .ok []) :
    prepareSubmissionWithEraseRanges port m projection h floor t key (.guardedWrite guards program) =
      .ok (.validated ⟨h.length, lastBatchTime h, t⟩) := by
  simp only [prepareSubmissionWithEraseRanges, Submission.guards, admitted, writeFree, Except.mapError, validationAt]
  rfl

def prepareSubmission (port : ProgramPort S V) (m : Machine S (Batch V))
    (keyOf : Guard.KeyOf) (h : List (Option (Entry V))) (floor : Pos) (t : Time)
    (key : Option RetryKey) (submission : Submission V) : Except SubmissionRefusal (PreparedSubmission V) :=
  prepareSubmissionWithEraseRanges port m (.iidsOnly keyOf) h floor t key submission

theorem guards_only_validated_exactly_when_admitted (port : ProgramPort S V) (m : Machine S (Batch V))
    (keyOf : Guard.KeyOf) (h : List (Option (Entry V))) (floor : Pos) (t : Time) (key : Option RetryKey)
    (guards : List Guard) :
    prepareSubmission port m keyOf h floor t key (.guardsOnly guards) =
      .ok (.validated ⟨h.length, lastBatchTime h, t⟩) ↔
      Guard.admit keyOf h floor guards = .ok () :=
  guards_only_validated_after_range_admission port m (.iidsOnly keyOf) h floor t key guards

theorem write_free_selection_validates_at_confirmed_cut (port : ProgramPort S V) (m : Machine S (Batch V))
    (keyOf : Guard.KeyOf) (h : List (Option (Entry V))) (floor : Pos) (t : Time) (key : Option RetryKey)
    (guards : List Guard) (program : ProposedOp V) (admitted : Guard.admit keyOf h floor guards = .ok ())
    (writeFree : runProgram port (fold m (h.filterMap id)) program = .ok []) :
    prepareSubmission port m keyOf h floor t key (.guardedWrite guards program) =
      .ok (.validated ⟨h.length, lastBatchTime h, t⟩) :=
  write_free_selection_validates_after_range_admission port m (.iidsOnly keyOf) h floor t key guards program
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

namespace Receipt

structure Ticket where
  key : RetryKey
  expiresAt : Time

inductive Record (Result : Type) where
  | intact (pos : Pos) (expiresAt : Time) (body : Digest) (result : Result) (writes : List (TableRef × Iid))
  | redacted (pos : Pos) (expiresAt : Time) (result : Result)

def Record.expiresAt : Record Result → Time
  | .intact _ untilTime _ _ _ | .redacted _ untilTime _ => untilTime

abbrev State (Result : Type) := RetryKey → Option (Record Result)

inductive Decision (Result : Type) where
  | execute
  | original (pos : Pos) (result : Result)
  | conflict
  | expired
  | unverifiable (pos : Pos)
  deriving DecidableEq, Repr

def admit (s : State Result) (ticket : Ticket) (t : Time) (body : Digest) : Decision Result :=
  match s ticket.key with
  | none => if ticket.expiresAt ≤ t then .expired else .execute
  | some record =>
    if record.expiresAt ≤ t then .expired else
      match record with
      | .intact pos _ original result _ => if body = original then .original pos result else .conflict
      | .redacted pos _ _ => .unverifiable pos

def record (s : State Result) (ticket : Ticket) (t : Time) (body : Digest)
    (pos : Pos) (result : Result) (writes : List (TableRef × Iid)) : State Result :=
  match admit s ticket t body with
  | .execute => fun k => if k = ticket.key then some (.intact pos ticket.expiresAt body result writes) else s k
  | _ => s

def applyErase (s : State Result) (scope : EraseScope) (bound : Pos) : State Result := fun k =>
  match s k with
  | some (.intact pos untilTime body result writes) =>
    if pos < bound ∧ writes.any (fun (table, iid) => table == scope.table && scope.iids.contains iid)
    then some (.redacted pos untilTime result)
    else some (.intact pos untilTime body result writes)
  | other => other

def applyOp (s : State Result) : Op V → State Result
  | .erase scope bound => applyErase s scope bound
  | _ => s

def applyBatch (s : State Result) (batch : Batch V) : State Result :=
  batch.ops.foldl applyOp s

def lookup (s : State Result) (key : RetryKey) (t : Time) : Option (Record Result) :=
  (s key).filter fun r => decide (t < r.expiresAt)

theorem expired_status_is_unknown (s : State Result) (key : RetryKey) (t : Time) (r : Record Result)
    (known : s key = some r) (expired : r.expiresAt ≤ t) : lookup s key t = none := by
  simpa [lookup, known] using expired

theorem first_execution_records_receipt (s : State Result) (ticket : Ticket) (t : Time)
    (body : Digest) (pos : Pos) (result : Result) (writes : List (TableRef × Iid))
    (unused : s ticket.key = none) (openWindow : t < ticket.expiresAt) :
    record s ticket t body pos result writes ticket.key = some (.intact pos ticket.expiresAt body result writes) := by
  simp [record, admit, unused, Int.not_le.mpr openWindow]

theorem record_preserves_existing (s : State Result) (ticket : Ticket) (t : Time)
    (body : Digest) (pos : Pos) (result : Result) (writes : List (TableRef × Iid))
    (known : s ticket.key = some saved) : record s ticket t body pos result writes = s := by
  by_cases expired : saved.expiresAt ≤ t
  · simp [record, admit, known, expired]
  · cases saved with
    | redacted => simp [record, admit, known, expired]
    | intact _ _ original _ _ =>
      by_cases same : body = original <;> simp [record, admit, known, expired, same]

theorem reply_identifies_committed_receipt (s : State Result) (ticket : Ticket) (t : Time)
    (body : Digest) (reply : admit s ticket t body = .original pos result) :
    ∃ expires writes, s ticket.key = some (.intact pos expires body result writes) := by
  cases known : s ticket.key with
  | none =>
    by_cases expired : ticket.expiresAt ≤ t <;> simp [admit, known, expired] at reply
  | some saved =>
    cases saved with
    | redacted _ expires _ =>
      by_cases expired : expires ≤ t <;> simp [admit, known, Record.expiresAt, expired] at reply
    | intact savedPos expires savedBody savedResult writes =>
      by_cases expired : expires ≤ t
      · simp [admit, known, Record.expiresAt, expired] at reply
      · by_cases sameBody : body = savedBody
        · subst savedBody
          simp [admit, known, Record.expiresAt, expired] at reply
          obtain ⟨rfl, rfl⟩ := reply
          exact ⟨expires, writes, rfl⟩
        · simp [admit, known, Record.expiresAt, expired, sameBody] at reply

theorem retry_one_effect (s : State Result) (ticket : Ticket) (t : Time) (body : Digest)
    (original : s ticket.key = some (.intact pos expires body result writes)) (openWindow : t < expires) :
    admit s ticket t body = .original pos result ∧
      ∀ p next affected, record s ticket t body p next affected = s := by
  have retry : admit s ticket t body = .original pos result := by
    simp [admit, original, Record.expiresAt, Int.not_le.mpr openWindow]
  exact ⟨retry, fun _ _ _ => by simp [record, retry]⟩

theorem retry_conflict_preserves_receipt (s : State Result) (ticket : Ticket) (t : Time) (body : Digest)
    (original : s ticket.key = some (.intact pos expires originalBody result writes))
    (openWindow : t < expires) (different : body ≠ originalBody) :
    admit s ticket t body = .conflict ∧
      ∀ p next affected, record s ticket t body p next affected = s := by
  have refused : admit s ticket t body = .conflict := by
    simp [admit, original, Record.expiresAt, Int.not_le.mpr openWindow, different]
  exact ⟨refused, fun _ _ _ => by simp [record, refused]⟩

theorem retry_expired_refused (s : State Result) (ticket : Ticket) (t : Time) (body : Digest)
    (expired : (s ticket.key).elim ticket.expiresAt Record.expiresAt ≤ t) :
    admit s ticket t body = .expired ∧ ∀ p result writes, record s ticket t body p result writes = s := by
  have refused : admit s ticket t body = .expired := by
    cases existing : s ticket.key <;> simp_all [admit]
  exact ⟨refused, fun _ _ _ => by simp [record, refused]⟩

abbrev RetryUnverifiableDefinite (admission : Digest → Decision Result)
    (remember : Digest → Pos → Result → List (TableRef × Iid) → State Result)
    (s : State Result) (pos : Pos) : Prop :=
  ∀ body, admission body = .unverifiable pos ∧
    ∀ p result writes, remember body p result writes = s

theorem retry_unverifiable_definite (s : State Result) (ticket : Ticket) (t : Time)
    (redacted : s ticket.key = some (.redacted pos expires result)) (openWindow : t < expires) :
    RetryUnverifiableDefinite (admit s ticket t) (record s ticket t) s pos := by
  intro body
  have refused : admit s ticket t body = .unverifiable pos := by
    simp [admit, redacted, Record.expiresAt, Int.not_le.mpr openWindow]
  exact ⟨refused, fun _ _ _ => by simp [record, refused]⟩

theorem erase_redacts_receipt (s : State Result) (scope : EraseScope) (bound : Pos)
    (old : s k = some (.intact pos expires body result writes)) (before : pos < bound)
    (touches : writes.any (fun (table, iid) => table == scope.table && scope.iids.contains iid) = true) :
    applyErase s scope bound k = some (.redacted pos expires result) := by
  simp only [applyErase, old, before, touches, and_true, ite_true]

theorem erased_receipt_status_retains_outcome (s : State Result) (scope : EraseScope) (bound : Pos)
    (old : s k = some (.intact pos expires body result writes)) (before : pos < bound)
    (touches : writes.any (fun (table, iid) => table == scope.table && scope.iids.contains iid) = true)
    (openWindow : t < expires) :
    lookup (applyErase s scope bound) k t = some (.redacted pos expires result) := by
  simp [lookup, erase_redacts_receipt s scope bound old before touches, Record.expiresAt, openWindow]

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
