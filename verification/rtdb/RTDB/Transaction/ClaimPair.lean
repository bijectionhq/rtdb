import RTDB.Core.Resolve
import RTDB.Query.TypedRange

set_option autoImplicit false

namespace RTDB.Transaction.ClaimPair

open RTDB.Core RTDB.Core.Resolve

/- One place, two stock rows and two possible uniqueness keys.
   Only live puts at the fixed valid point occur in these prefixes.
   The claim row is absent until consumed, with a single legal increment of ten. -/

def stock : TableRef := ⟨"public", "stock"⟩
def claims : TableRef := ⟨"public", "claims"⟩
def iid (side : Bool) : Iid := Vector.replicate 16 (if side then 2 else 1)
def cell (table : TableRef) (side : Bool) : CounterCell := ⟨table, iid side, ⟨0, 1⟩⟩

def program (item token : Bool) : ProposedOp Int64 :=
  .assertElse (.boundedAddGroup
    ⟨[(cell stock item, ⟨-1, 1, Int64.maxValue⟩), (cell claims token, ⟨10, 0, 10⟩)],
      by simp, by cases item <;> cases token <;> decide⟩) .empty .empty

abbrev Rows := TableRef → Iid → Option Int64

def port : ProgramPort Rows Int64 where
  holds := fun _ p => .error (.assertionUnavailable p)
  counter := fun rows c => .ok (rows c.table c.iid)
  counterValue := fun _ _ n => n
  apply := fun rows op => match op with
    | .put table key _ value => fun t k =>
        if t = table ∧ k = key then some value else rows t k
    | _ => rows

def machine : Machine Rows (Batch Int64) :=
  ⟨fun _ _ => none, fun rows b => b.ops.foldl port.apply rows⟩

def seed : Batch Int64 :=
  ⟨1, [.put stock (iid false) ⟨0, 1⟩ 2, .put stock (iid true) ⟨0, 1⟩ 2], none, none⟩

def writes (item token : Bool) : List (Op Int64) :=
  [.put stock (iid item) ⟨0, 1⟩ 1, .put claims (iid token) ⟨0, 1⟩ 10]

def record (time : Time) (key : RetryKey) (ops : List (Op Int64)) : Batch Int64 :=
  ⟨time, ops, some key, none⟩

def history (bs : List (Batch Int64)) : List (Option (Entry Int64)) :=
  (seed :: bs).map (fun b => some (.batch b))

def rowsAt (bs : List (Batch Int64)) : Rows := fold machine ((history bs).filterMap id)

def projection : Guard.TouchProjection := ⟨fun _ k => [k[0]], fun _ => []⟩

def submit (bs : List (Batch Int64)) (key : RetryKey) (item token : Bool)
    (guards : List Guard := []) :=
  prepareSubmissionWithEraseRanges port machine projection (history bs) 0 (bs.length + 2 : Nat)
    (some key) (.guardedWrite guards (program item token))

def recorded (pos : Nat) (key : RetryKey) (ops : List (Op Int64)) :
    Except SubmissionRefusal (PreparedSubmission Int64) :=
  .ok (.writes pos ⟨record pos key ops, .inr rfl⟩)

/-- The first preparation determines the entire predecessor used for the next turn.
    A miss on either coordinate suppresses both writes, including a feasible first add. -/
theorem serial_pair (a b : RetryKey) (i x j y : Bool) :
    let first := record 2 a (writes i x)
    submit [] a i x = recorded 2 a (writes i x) ∧
    submit [first] b j y = recorded 3 b (if i = j ∨ x = y then [] else writes j y) := by
  intro first
  constructor
  · cases i <;> cases x <;> rfl
  · cases i <;> cases x <;> cases j <;> cases y <;> rfl

def winners (bs : List (Batch Int64)) : List RetryKey :=
  bs.filterMap fun b => if b.ops.isEmpty then none else b.key

/-- Either order is possible at preparation. The original key identifies the winner
    even when the complete row projection is identical in both orders. -/
theorem original_winner (a b : RetryKey) (distinct : a ≠ b) (i x : Bool) :
    let left := record 2 a (writes i x)
    let right := record 2 b (writes i x)
    submit [] a i x = recorded 2 a (writes i x) ∧
    submit [left] b i x = recorded 3 b [] ∧
    submit [] b i x = recorded 2 b (writes i x) ∧
    submit [right] a i x = recorded 3 a [] ∧
    rowsAt [left, record 3 b []] = rowsAt [right, record 3 a []] ∧
    winners [left, record 3 b []] = [a] ∧ winners [right, record 3 a []] = [b] ∧
    winners [left, record 3 b []] ≠ winners [right, record 3 a []] := by
  intro left right
  have ab := serial_pair a b i x i x
  have ba := serial_pair b a i x i x
  exact ⟨ab.1, by simpa using ab.2, ba.1, by simpa using ba.2, rfl, rfl, rfl,
    by change [a] ≠ [b]; simp [distinct]⟩

/-- Equal-length prefixes agree on the contender's stock but disagree on its claim,
    or agree on its claim but disagree on its stock. Both witnesses start at seed. -/
theorem neither_point_suffices (a b : RetryKey) :
    let free := record 2 a (writes true true)
    let taken := record 2 a (writes true false)
    let depleted := record 2 a (writes false true)
    rowsAt [free] stock (iid false) = rowsAt [taken] stock (iid false) ∧
    rowsAt [free] claims (iid false) = rowsAt [depleted] claims (iid false) ∧
    submit [free] b false false = recorded 3 b (writes false false) ∧
    submit [taken] b false false = recorded 3 b [] ∧
    submit [depleted] b false false = recorded 3 b [] ∧
    rowsAt [taken, record 3 b []] stock (iid false) = some 2 ∧
    rowsAt [depleted, record 3 b []] claims (iid false) = none := by
  exact ⟨rfl, rfl, (serial_pair a b true true false false).2,
    (serial_pair a b true false false false).2, (serial_pair a b false true false false).2,
    rfl, rfl⟩

/-- Two distinct stock rows can still compete. Reversing the turns changes
    which stock was spent, even though the claim ends at ten either way. -/
theorem shared_claim (a b : RetryKey) :
    let left := record 2 a (writes false false)
    let right := record 2 b (writes true false)
    submit [] a false false = recorded 2 a (writes false false) ∧
    submit [left] b true false = recorded 3 b [] ∧
    submit [] b true false = recorded 2 b (writes true false) ∧
    submit [right] a false false = recorded 3 a [] ∧
    rowsAt [left, record 3 b []] stock (iid false) = some 1 ∧
    rowsAt [right, record 3 a []] stock (iid false) = some 2 ∧
    rowsAt [left, record 3 b []] claims (iid false) = some 10 ∧
    rowsAt [right, record 3 a []] claims (iid false) = some 10 := by
  have ab := serial_pair a b false false true false
  have ba := serial_pair b a true false false false
  exact ⟨ab.1, ab.2, ba.1, ba.2, rfl, rfl, rfl, rfl⟩

private theorem same_value (p q : Prop) [Decidable p] [Decidable q]
    (value before : Option Int64) :
    (if p then value else if q then value else before) =
    (if q then value else if p then value else before) := by
  by_cases hp : p <;> by_cases hq : q <;> simp [hp, hq]

/-- Exchange preserves each request's selected operations and the entire row
    function. It exchanges positions, so no equality of journals is implied. -/
theorem exchange (a b : RetryKey) (i x j y : Bool) (items : i ≠ j) (tokens : x ≠ y) :
    let left := record 2 a (writes i x)
    let right := record 2 b (writes j y)
    submit [] a i x = recorded 2 a (writes i x) ∧
    submit [left] b j y = recorded 3 b (writes j y) ∧
    submit [] b j y = recorded 2 b (writes j y) ∧
    submit [right] a i x = recorded 3 a (writes i x) ∧
    rowsAt [left, record 3 b (writes j y)] = rowsAt [right, record 3 a (writes i x)] := by
  intro left right
  have ab := serial_pair a b i x j y
  have ba := serial_pair b a j y i x
  refine ⟨ab.1, ?_, ba.1, ?_, ?_⟩
  · simpa [items, tokens] using ab.2
  · simpa [Ne.symm items, Ne.symm tokens] using ba.2
  · funext t k
    let before := rowsAt [] t k
    change (if t = claims ∧ k = iid y then some 10 else
             if t = stock ∧ k = iid j then some 1 else
             if t = claims ∧ k = iid x then some 10 else
             if t = stock ∧ k = iid i then some 1 else before) =
           (if t = claims ∧ k = iid x then some 10 else
             if t = stock ∧ k = iid i then some 1 else
             if t = claims ∧ k = iid y then some 10 else
             if t = stock ∧ k = iid j then some 1 else before)
    have separate : claims ≠ stock := by decide
    by_cases c : t = claims
    · have away : t ≠ stock := fun eq => separate (c.symm.trans eq)
      simp only [away, false_and, ite_false]
      exact same_value _ _ _ _
    · simp only [c, false_and, ite_false]
      exact same_value _ _ _ _

def resolver : Resolver Rows (ProposedOp Int64) Int64 ProgramRefusal :=
  ⟨runProgram port, port.apply⟩

/-- Serial validation eliminates the need to assume that a competing preparation
    re-read the claim. The earlier complete pair is stale. At the new cut even
    an arbitrary accepted preparation from a prefix can only select no writes. -/
theorem validated_pair (a : RetryKey) :
    let head := history [record 2 a (writes true false)]
    let request := [program false false]
    let old := prepare resolver machine (history []) request
    old.outcome = .committed (writes false false) ∧
    validate head.length old = none ∧
    validate head.length (prepare resolver machine head request) = some (.committed []) ∧
    ∀ prior, prior <+: head → ∀ result,
      validate head.length (prepare resolver machine prior request) = some result →
      result = .committed [] := by
  intro head request old
  refine ⟨rfl, rfl, rfl, ?_⟩
  intro prior earlier result accepted
  exact (resolve_serializable resolver machine prior head request earlier accepted).trans rfl

/-- At the same predecessor, a fresh unguarded contender can record an empty
    arm, whereas an old absence guard refuses before either arm runs. -/
theorem guarded_contender (a b : RetryKey) :
    let first := record 2 a (writes true false)
    let guard : Guard := ⟨claims, ⟨[1], some [2], rfl⟩, 1⟩
    submit [] a true false [guard] = recorded 2 a (writes true false) ∧
    submit [first] b false false [guard] = .error (.guard (.touched 0 2)) ∧
    submit [first] b false false = recorded 3 b [] ∧
    prepareSubmissionWithEraseRanges port machine projection (history [first]) 0 3 none
      (.guardedWrite [] (program false false)) = .ok (.validated ⟨2, some 2, 3⟩) := by
  intro first guard
  have empty : runProgram port (rowsAt [first]) (program false false) = .ok [] := rfl
  exact ⟨rfl, rfl, keyed_empty_selection_records port machine projection
    (history [first]) 0 3 b [] (program false false) rfl empty,
    unkeyed_empty_selection_validates_after_range_admission port machine projection
      (history [first]) 0 3 [] (program false false) rfl empty⟩

open RTDB.Query.TypedRange (GuardCut threshold initialCut inserted empty_thresholds_diverge)

/-- Projection only for the live put batches above. The first IID byte is
    injective on the two keys. Payload, scope and expiration stay at initialCut. -/
def claimCut (batch : Batch Int64) : GuardCut :=
  { initialCut with
    systemAt := batch.t.toNat
    clock := batch.t
    log := batch.ops.filterMap fun op => match op with
      | .put table key span value =>
        if table = claims then
          some (key[0].toNat, ⟨batch.t.toNat, ⟨span.lo, span.hi⟩, .put value.toInt⟩)
        else none
      | _ => none }

/-- The signed predicate observes the value of the second put, independently
    of the byte-range admission above. The stock-only seed has no posting. -/
theorem claim_phantom (a : RetryKey) :
    let first := record 2 a (writes true false)
    submit [] a true false = recorded 2 a (writes true false) ∧
    claimCut seed = initialCut ∧ claimCut first = inserted ∧
    RTDB.Query.TypedRange.validate (threshold 10) (claimCut seed) (claimCut first) = some false ∧
    RTDB.Query.TypedRange.validate (threshold 11) (claimCut seed) (claimCut first) = some true := by
  obtain ⟨_, _, _, _, _, hit, miss, _, _⟩ := empty_thresholds_diverge
  exact ⟨rfl, rfl, rfl, hit, miss⟩

/-- A guard refusal preempts even the keyed empty arm. -/
private theorem gated (bs : List (Batch Int64)) (key : RetryKey) (i x : Bool)
    (gs : List Guard) (pos : Nat) (ops : List (Op Int64)) :
    submit bs key i x gs = recorded pos key ops ↔
      Guard.admitWithEraseRanges projection (history bs) 0 gs = .ok () ∧
      submit bs key i x [] = recorded pos key ops := by
  have empty : Guard.admitWithEraseRanges projection (history bs) 0 [] = .ok () :=
    (guard_exact _ _ _ _).mpr (by simp)
  cases gate : Guard.admitWithEraseRanges projection (history bs) 0 gs with
  | error cause =>
    simp [submit, prepareSubmissionWithEraseRanges, Submission.guards, gate,
      Except.mapError, recorded, Bind.bind, Except.bind]
  | ok done =>
    cases done
    simp [submit, prepareSubmissionWithEraseRanges, Submission.guards, gate, empty]

/-- All recorded outcomes, including a keyed denial. The second admission
    is at the predecessor containing the first pair, never at the seed. -/
theorem guarded_selection_iff (a b : RetryKey) (i x j y : Bool) (ga gb : List Guard)
    (ops : List (Op Int64)) :
    let first := record 2 a (writes i x)
    (submit [] a i x ga = recorded 2 a (writes i x) ∧
      submit [first] b j y gb = recorded 3 b ops) ↔
    Guard.admitWithEraseRanges projection (history []) 0 ga = .ok () ∧
    Guard.admitWithEraseRanges projection (history [first]) 0 gb = .ok () ∧
    ops = (if i = j ∨ x = y then [] else writes j y) := by
  intro first
  have pair := serial_pair a b i x j y
  rw [gated [] a i x ga, gated [first] b j y gb, pair.1, pair.2]
  constructor
  · rintro ⟨⟨ha, _⟩, hb, recordedEq⟩
    refine ⟨ha, hb, ?_⟩
    exact congrArg (fun result : Except SubmissionRefusal (PreparedSubmission Int64) =>
      match result with
      | .ok (.writes _ batch) => batch.val.ops
      | _ => []) recordedEq.symm
  · rintro ⟨ha, hb, rfl⟩
    exact ⟨⟨ha, rfl⟩, hb, rfl⟩

/-- Exact criterion for two primaries in this order. A basis valid only at
    the later cut is allowed for the second request. -/
theorem guarded_pair_iff (a b : RetryKey) (i x j y : Bool) (ga gb : List Guard) :
    let first := record 2 a (writes i x)
    (submit [] a i x ga = recorded 2 a (writes i x) ∧
      submit [first] b j y gb = recorded 3 b (writes j y)) ↔
    Guard.admitWithEraseRanges projection (history []) 0 ga = .ok () ∧
    Guard.admitWithEraseRanges projection (history [first]) 0 gb = .ok () ∧
    i ≠ j ∧ x ≠ y := by
  intro first
  have h := guarded_selection_iff a b i x j y ga gb (writes j y)
  dsimp only at h
  rw [h]
  by_cases clash : i = j ∨ x = y
  · rw [ite_eq_left clash]
    constructor
    · rintro ⟨_, _, impossible⟩
      cases impossible
    · exact fun h => False.elim ((not_or.mpr h.2.2) clash)
  · obtain ⟨items, tokens⟩ := not_or.mp clash
    simp [first, items, tokens]

/-- Exchange at the preparation boundary includes both crossed guard checks.
    The carried suffix is a row replay, with no promise about later guards
    that inspect positions inside the exchanged block. -/
theorem guarded_exchange_iff (a b : RetryKey) (i x j y : Bool) (ga gb : List Guard) :
    let left := record 2 a (writes i x)
    let right := record 2 b (writes j y)
    ((submit [] a i x ga = recorded 2 a (writes i x) ∧
      submit [left] b j y gb = recorded 3 b (writes j y)) ∧
     (submit [] b j y gb = recorded 2 b (writes j y) ∧
      submit [right] a i x ga = recorded 3 a (writes i x)) ∧
     ∀ tail : List (Entry Int64),
       tail.foldl (applyEntry machine) (rowsAt [left, record 3 b (writes j y)]) =
       tail.foldl (applyEntry machine) (rowsAt [right, record 3 a (writes i x)])) ↔
    i ≠ j ∧ x ≠ y ∧
    Guard.admitWithEraseRanges projection (history []) 0 ga = .ok () ∧
    Guard.admitWithEraseRanges projection (history []) 0 gb = .ok () ∧
    Guard.admitWithEraseRanges projection (history [left]) 0 gb = .ok () ∧
    Guard.admitWithEraseRanges projection (history [right]) 0 ga = .ok () := by
  intro left right
  have h1 := guarded_pair_iff a b i x j y ga gb
  have h2 := guarded_pair_iff b a j y i x gb ga
  dsimp only at h1 h2
  rw [h1, h2]
  constructor
  · rintro ⟨⟨ha, hb', items, tokens⟩, ⟨hb, ha', _⟩, _⟩
    exact ⟨items, tokens, ha, hb, hb', ha'⟩
  · rintro ⟨items, tokens, ha, hb, hb', ha'⟩
    refine ⟨⟨ha, hb', items, tokens⟩, ⟨hb, ha', Ne.symm items, Ne.symm tokens⟩, ?_⟩
    intro tail
    exact congrArg (fun rows => tail.foldl (applyEntry machine) rows)
      (exchange a b i x j y items tokens).2.2.2.2

/-- The held proposal reads stock two and no claim, then writes both rows.
    Fix its two keys at byte one. The only predecessor change is a successful
    pair from the same seed. Positions advance, but the request key and the
    exact selected operations must survive. -/
def seedGuards : List Guard :=
  [⟨stock, ⟨[1], some [2], rfl⟩, 1⟩, ⟨claims, ⟨[1], some [2], rfl⟩, 1⟩]

def preservesSeed (a b : RetryKey) (i x : Bool) : Prop :=
  let first := record 2 a (writes i x)
  rowsAt [first] stock (iid false) = some 2 ∧
  rowsAt [first] claims (iid false) = none ∧
  submit [first] b false false = recorded 3 b (writes false false)

theorem seed_guard_iff (a b : RetryKey) (i x : Bool) :
    let first := record 2 a (writes i x)
    submit [] b false false seedGuards = recorded 2 b (writes false false) ∧
    submit [] a i x = recorded 2 a (writes i x) ∧
    (Guard.admitWithEraseRanges projection (history [first]) 0 seedGuards = .ok () ↔
      preservesSeed a b i x) ∧
    (preservesSeed a b i x ↔ i = true ∧ x = true) := by
  intro first
  refine ⟨rfl, (serial_pair a b i x false false).1, ?_⟩
  have low : (some 1 : Option Int64) ≠ some 2 := by decide
  have taken : (some 10 : Option Int64) ≠ none := by decide
  cases i <;> cases x
  · have lost : ¬ preservesSeed a b false false := fun h => low h.1
    exact ⟨⟨fun h => by cases h, fun h => (lost h).elim⟩,
      ⟨fun h => (lost h).elim, fun h => by cases h.1⟩⟩
  · have lost : ¬ preservesSeed a b false true := fun h => low h.1
    exact ⟨⟨fun h => by cases h, fun h => (lost h).elim⟩,
      ⟨fun h => (lost h).elim, fun h => by cases h.1⟩⟩
  · have lost : ¬ preservesSeed a b true false := fun h => taken h.2.1
    exact ⟨⟨fun h => by cases h, fun h => (lost h).elim⟩,
      ⟨fun h => (lost h).elim, fun h => by cases h.2⟩⟩
  · have kept : preservesSeed a b true true := ⟨rfl, rfl, rfl⟩
    exact ⟨⟨fun _ => kept, fun _ => rfl⟩, ⟨fun _ => ⟨rfl, rfl⟩, fun _ => kept⟩⟩

/-- Quantify over all admission policies on these changes, including ones
    that cannot be expressed as a list of RTDB ranges. -/
theorem maximal_seed_guard (a b : RetryKey) (accept : Bool → Bool → Prop) :
    (∀ i x, accept i x → preservesSeed a b i x) ↔
    (∀ i x, accept i x → submit [record 2 a (writes i x)] b false false seedGuards =
      recorded 3 b (writes false false)) := by
  constructor
  · intro sound i x allowed
    have kept := sound i x allowed
    exact (gated [record 2 a (writes i x)] b false false seedGuards 3 (writes false false)).mpr ⟨(seed_guard_iff a b i x).2.2.1.mpr kept, kept.2.2⟩
  · intro passes i x allowed
    exact (seed_guard_iff a b i x).2.2.1.mp
      ((gated [record 2 a (writes i x)] b false false seedGuards 3 (writes false false)).mp (passes i x allowed)).1

/-- Widen only the stock range. A disjoint debit now refuses even though
    both reads and the exact writes survive. On a shared token, a guard
    refusal and the unguarded recorded empty alternative also differ. -/
theorem broad_guard_denies (a b : RetryKey) :
    let broad : List Guard := [⟨stock, ⟨[1], none, rfl⟩, 1⟩, ⟨claims, ⟨[1], some [2], rfl⟩, 1⟩]
    let free := record 2 a (writes true true)
    let taken := record 2 a (writes true false)
    submit [] b false false broad = recorded 2 b (writes false false) ∧
    preservesSeed a b true true ∧
    submit [free] b false false seedGuards = recorded 3 b (writes false false) ∧
    submit [free] b false false broad = .error (.guard (.touched 0 2)) ∧
    submit [taken] b false false seedGuards = .error (.guard (.touched 1 2)) ∧
    submit [taken] b false false = recorded 3 b [] := by
  have kept := (seed_guard_iff a b true true).2.2.2.mpr ⟨rfl, rfl⟩
  exact ⟨rfl, kept, (maximal_seed_guard a b (preservesSeed a b)).mp
    (fun _ _ h => h) true true kept, rfl, rfl, (serial_pair a b true false false false).2⟩

/-- At the interrupt after the first complete turn both stock and claim
    are visible. A disjoint contender still cannot cross its declared read. -/
theorem interrupted_guard (a b : RetryKey) :
    let first := record 2 a (writes false false)
    let guard : Guard := ⟨claims, ⟨[1], some [2], rfl⟩, 1⟩
    submit [] a false false = recorded 2 a (writes false false) ∧
    submit [] b true true [guard] = recorded 2 b (writes true true) ∧
    submit [first] b true true [] = recorded 3 b (writes true true) ∧
    submit [first] b true true [guard] = .error (.guard (.touched 0 2)) ∧
    rowsAt [first] stock (iid false) = some 1 ∧
    rowsAt [first] claims (iid false) = some 10 ∧
    rowsAt [first] stock (iid true) = some 2 ∧
    rowsAt [first] claims (iid true) = none := by
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- Even the full row image and the ordered winner list forget which
    claim went with which debit. The two prefixes distinguish the pairing. -/
theorem crossed_claims (a b : RetryKey) :
    let l := record 2 a (writes false false)
    let r := record 2 a (writes false true)
    let ls := [l, record 3 b (writes true true)]
    let rs := [r, record 3 b (writes true false)]
    (submit [] a false false = recorded 2 a (writes false false) ∧
      submit [l] b true true = recorded 3 b (writes true true)) ∧
    (submit [] a false true = recorded 2 a (writes false true) ∧
      submit [r] b true false = recorded 3 b (writes true false)) ∧
    rowsAt ls = rowsAt rs ∧ winners ls = winners rs ∧
    rowsAt [l] claims (iid false) = some 10 ∧ rowsAt [r] claims (iid false) = none := by
  intro l r ls rs
  refine ⟨serial_pair a b false false true true, serial_pair a b false true true false,
    ?_, rfl, rfl, rfl⟩
  funext t k
  let before := rowsAt [] t k
  change (if t = claims ∧ k = iid true then some 10 else
           if t = stock ∧ k = iid true then some 1 else
           if t = claims ∧ k = iid false then some 10 else
           if t = stock ∧ k = iid false then some 1 else before) =
         (if t = claims ∧ k = iid false then some 10 else
           if t = stock ∧ k = iid true then some 1 else
           if t = claims ∧ k = iid true then some 10 else
           if t = stock ∧ k = iid false then some 1 else before)
  by_cases c : t = claims
  · have away : t ≠ stock := fun eq => (show claims ≠ stock by decide) (c.symm.trans eq)
    simp only [away, false_and, ite_false]
    exact same_value _ _ _ _
  · simp only [c, false_and, ite_false]

#print axioms guarded_selection_iff
#print axioms guarded_pair_iff
#print axioms guarded_exchange_iff
#print axioms seed_guard_iff
#print axioms maximal_seed_guard
#print axioms broad_guard_denies
#print axioms interrupted_guard
#print axioms crossed_claims

#print axioms serial_pair
#print axioms original_winner
#print axioms neither_point_suffices
#print axioms shared_claim
#print axioms exchange
#print axioms validated_pair
#print axioms guarded_contender
#print axioms claim_phantom

end RTDB.Transaction.ClaimPair
