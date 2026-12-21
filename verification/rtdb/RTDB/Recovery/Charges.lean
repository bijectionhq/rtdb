import RTDB.Recovery.Tail

set_option autoImplicit false

/-!
The byte account of a replay candidate.

This language allows the owner to release any retained prefix and to
try a group at a finite byte limit. It observes overflow, cancellation
and the current byte count. The account does not expose a frame count.
For an owner who can release only whole segments, the last result gives
the smaller quotient: one sum per segment.

The language concerns accounting after permission to release. It does
not grant permission to trim a physical log.
-/

namespace RTDB.Recovery.Charges

inductive Request where
  | bytes
  | trim (count : Nat)
  | replay (charges : List Nat) (commit : Bool)

inductive Reply where
  | bytes (held : Nat)
  | trimmed
  | accepted
  | canceled
  | overflow
  deriving DecidableEq

/-- Try each charge in order. A failure returns no intermediate queue. -/
def add (limit : Nat) : List Nat → List Nat → Option (List Nat)
  | held, [] => some held
  | held, x :: xs =>
    if held.sum + x ≤ limit then add limit (held ++ [x]) xs else none

theorem add_exact {limit : Nat} (held group : List Nat) (fits : held.sum ≤ limit) :
    add limit held group =
      if held.sum + group.sum ≤ limit then some (held ++ group) else none := by
  induction group generalizing held with
  | nil => simp [add, fits]
  | cons x xs ih =>
    rw [add]
    split
    · rename_i room
      rw [ih _ (by simpa using room)]
      simp [Nat.add_assoc]
      rfl
    · rename_i full
      have over : ¬ held.sum + (x :: xs).sum ≤ limit := by rw [List.sum_cons]; omega
      simp only [over, ↓reduceIte]

def step (limit : Nat) (held : List Nat) : Request → Reply × List Nat
  | .bytes => (.bytes held.sum, held)
  | .trim n => (.trimmed, held.drop n)
  | .replay group commit =>
    match add limit held group with
    | none => (.overflow, held)
    | some next => if commit then (.accepted, next) else (.canceled, held)

def run (limit : Nat) : List Nat → List Request → List Reply
  | _, [] => []
  | held, q :: qs =>
    let (answer, next) := step limit held q
    answer :: run limit next qs

def Future (limit : Nat) (a b : List Nat) : Prop :=
  ∀ qs, run limit a qs = run limit b qs

variable {limit : Nat} {a b : List Nat}

theorem canceled (limit : Nat) (held group : List Nat) :
    (step limit held (.replay group false)).2 = held := by
  simp only [step]
  split <;> rfl

theorem retry (limit : Nat) (held group : List Nat) (qs : List Request) :
    (run limit held (.replay group false :: qs)).tail = run limit held qs := by
  simp only [run, List.tail_cons, canceled]

theorem released (held : List Nat) (n : Nat) :
    (held.take n).sum + (held.drop n).sum = held.sum := by
  rw [← List.sum_append, List.take_append_drop]

theorem preserved (fits : a.sum ≤ limit) (q : Request) :
    (step limit a q).2.sum ≤ limit := by
  cases q with
  | bytes => exact fits
  | trim n =>
    change (a.drop n).sum ≤ limit
    have := released a n
    omega
  | replay group commit =>
    simp only [step, add_exact _ _ fits]
    by_cases total : a.sum + group.sum ≤ limit
    · cases commit <;> simp [total, fits]
    · simp [total, fits]

theorem Future.bytes (h : Future limit a b) : a.sum = b.sum := by
  simpa [run, step] using h [.bytes]

theorem Future.trim (h : Future limit a b) (n : Nat) :
    Future limit (a.drop n) (b.drop n) := by
  intro qs
  exact (List.cons.inj (h (.trim n :: qs))).2

/-- A zero charge cannot be deleted just because every current suffix
sum is unchanged. One unit of new work makes that zero observable. -/
theorem empty_distinct (positive : 0 < limit) (x : Nat) (xs : List Nat) :
    ¬ Future limit [] (x :: xs) := by
  intro h
  have same := h.bytes
  simp only [List.sum_nil, List.sum_cons] at same
  have zero : xs.sum = 0 := by omega
  have first : x = 0 := by omega
  have trace := h [.replay [1] true, .trim 1, .bytes]
  simp [run, step, add, first, zero, Nat.succ_le_of_lt positive] at trace

/-- The state is forced by byte observations alone, even at a finite
capacity and even when trailing zero charges hide the queue length. -/
theorem future_iff (positive : 0 < limit) :
    Future limit a b ↔ a = b := by
  refine ⟨?_, fun same _ => by rw [same]⟩
  intro h
  induction a generalizing b with
  | nil =>
    cases b with
    | nil => rfl
    | cons x xs => exact False.elim (empty_distinct positive x xs h)
  | cons x xs ih =>
    cases b with
    | nil => exact False.elim (empty_distinct positive x xs (fun qs => (h qs).symm))
    | cons y ys =>
      have tails : xs = ys := ih (h.trim 1)
      subst ys
      have total := h.bytes
      simp only [List.sum_cons, Nat.add_right_cancel_iff] at total
      rw [total]

/-- Every fitting queue is reachable by a single committed group.
Any implementation answering all continuations must distinguish them. -/
theorem minimum (positive : 0 < limit) {Code : Type}
    (store : List Nat → Code) (read : Code → List Request → List Reply)
    (correct : ∀ xs : List Nat, xs.sum ≤ limit → ∀ qs,
      read (store xs) qs = (run limit [] (.replay xs true :: qs)).tail)
    (left : a.sum ≤ limit) (right : b.sum ≤ limit) (same : store a = store b) :
    a = b := by
  apply (future_iff positive).mp
  intro qs
  have trace := (correct a left qs).symm.trans ((congrArg (fun code => read code qs) same).trans (correct b right qs))
  simpa [run, step, add_exact [] _ (Nat.zero_le limit), left, right] using trace

/-- At zero capacity a legal queue contains only zero charges. No
successful future write can expose the length of that queue. -/
theorem zero_capacity (left : a.sum ≤ 0) (right : b.sum ≤ 0) : Future 0 a b := by
  intro qs
  induction qs generalizing a b with
  | nil => rfl
  | cons q qs ih =>
    have same : (step 0 a q).1 = (step 0 b q).1 := by
      cases q with
      | bytes => simp [step, Nat.eq_zero_of_le_zero left, Nat.eq_zero_of_le_zero right]
      | trim => rfl
      | replay group commit =>
        simp only [step, add_exact _ _ left, add_exact _ _ right,
          Nat.eq_zero_of_le_zero left, Nat.eq_zero_of_le_zero right]
        by_cases room : 0 + group.sum ≤ 0 <;> simp only [room, ↓reduceIte] <;> cases commit <;> rfl
    simp only [run, same, ih (preserved left q) (preserved right q)]

theorem quotient (left : a.sum ≤ limit) (right : b.sum ≤ limit) :
    Future limit a b ↔ limit = 0 ∨ a = b := by
  cases limit with
  | zero => exact ⟨fun _ => .inl rfl, fun _ => zero_capacity left right⟩
  | succ n => simp [future_iff (Nat.succ_pos n)]

def vector {n m : Nat} (table : Fin n → Fin (m + 1)) : List Nat :=
  List.ofFn (fun i => (table i).val)

private theorem bounded {n m : Nat} (table : Fin n → Fin (m + 1)) :
    (vector table).sum ≤ n * m := by
  induction n with
  | zero => simp [vector]
  | succ n ih =>
    rw [vector, List.ofFn_succ, List.sum_cons, Nat.succ_mul, Nat.add_comm]
    exact Nat.add_le_add (ih (fun i => table i.succ)) (Nat.le_of_lt_succ (table 0).isLt)

/-- There are (m + 1)^n independent assignments of n charges bounded
by m. Whenever they fit, every one needs a different representation. -/
theorem finite_lower_bound {n m : Nat} (positive : 0 < limit) (room : n * m ≤ limit)
    {Code : Type} (store : List Nat → Code) (read : Code → List Request → List Reply)
    (correct : ∀ xs : List Nat, xs.sum ≤ limit → ∀ qs,
      read (store xs) qs = (run limit [] (.replay xs true :: qs)).tail) :
    Function.Injective (fun table : Fin n → Fin (m + 1) => store (vector table)) := by
  intro x y same
  have eq := minimum positive store read correct
    (Nat.le_trans (bounded x) room) (Nat.le_trans (bounded y) room) same
  funext i
  have slot := congrArg (fun xs => xs[i.val]?) eq
  apply Fin.ext
  simpa [vector, List.getElem?_eq_getElem, i.isLt] using slot

/-- The recovered charge list is indexed by the authenticated physical
ordinal. Subsequent trim, retry and refusal observations coincide. -/
theorem recovered {E : Type} (charge : Nat → E → Nat) (log : List E)
    (epoch target expected : Nat) (reads : List (Tail.Read E)) (out : List (Nat × E))
    (auth : Tail.Authentic log reads) (scanned : Tail.scan target expected reads = .ok out)
    (limit : Nat) (prior : List Nat) (qs : List Request) :
    run limit prior (.replay (out.map fun p => charge p.1 p.2) true :: qs) =
      run limit prior (.replay ((_root_.Logkeeper.Fold.Fold.inOrder log epoch expected
        (target + 1 - expected)).map fun d => charge d.position d.entry) true :: qs) := by
  rw [← (Tail.scan_inOrder log epoch target reads expected out auth scanned).2, List.map_map]
  rfl

/-! ## Restricting trim to whole segments -/

abbrev Segments := List (List Nat)

def totals (held : Segments) : List Nat := held.map List.sum

theorem flattened (held : Segments) : held.flatten.sum = (totals held).sum := by
  induction held with
  | nil => rfl
  | cons x xs ih => simp [totals] at ih ⊢; exact ih

inductive SegmentRequest where
  | bytes
  | trim (count : Nat)
  | replay (group : Segments) (commit : Bool)

def reduce : SegmentRequest → Request
  | .bytes => .bytes
  | .trim n => .trim n
  | .replay group commit => .replay (totals group) commit

def expand : Request → SegmentRequest
  | .bytes => .bytes
  | .trim n => .trim n
  | .replay group commit => .replay (group.map (fun x => [x])) commit

private theorem roundtrip (qs : List Request) : (qs.map expand).map reduce = qs := by
  induction qs with
  | nil => rfl
  | cons q qs ih =>
    rw [List.map_cons, List.map_cons, ih]
    cases q <;> simp [expand, reduce, totals, Function.comp_def]

/-- The uncompressed owner checks every frame. A trim can remove only
entire segments, and no query returns the length of a segment. -/
def segmentStep (limit : Nat) (held : Segments) : SegmentRequest → Reply × Segments
  | .bytes => (.bytes held.flatten.sum, held)
  | .trim n => (.trimmed, held.drop n)
  | .replay group commit =>
    match add limit held.flatten group.flatten with
    | none => (.overflow, held)
    | some _ => if commit then (.accepted, held ++ group) else (.canceled, held)

def segmentRun (limit : Nat) : Segments → List SegmentRequest → List Reply
  | _, [] => []
  | held, q :: qs =>
    let (answer, next) := segmentStep limit held q
    answer :: segmentRun limit next qs

theorem segment_step (held : Segments) (q : SegmentRequest) (fits : (totals held).sum ≤ limit) :
    let (answer, next) := segmentStep limit held q
    (answer, totals next) = step limit (totals held) (reduce q) := by
  cases q with
  | bytes => simp [step, reduce, segmentStep, flattened]
  | trim n => simp [step, reduce, segmentStep, totals]
  | replay group commit =>
    have enough : held.flatten.sum ≤ limit := by rw [flattened]; exact fits
    simp only [step, reduce, segmentStep, add_exact _ _ fits, add_exact _ _ enough, flattened]
    by_cases room : (totals held).sum + (totals group).sum ≤ limit <;>
      simp only [room, ↓reduceIte] <;> cases commit <;> simp [totals]

theorem segment_run (held : Segments) (qs : List SegmentRequest) (fits : (totals held).sum ≤ limit) :
    segmentRun limit held qs = run limit (totals held) (qs.map reduce) := by
  induction qs generalizing held with
  | nil => rfl
  | cons q qs ih =>
    have projected := segment_step held q fits
    have remaining := preserved fits (reduce q)
    cases h : segmentStep limit held q with
    | mk answer next =>
      rw [h] at projected
      change (answer, totals next) = _ at projected
      rw [← projected] at remaining
      rw [segmentRun, h, List.map_cons, run, ← projected]
      exact congrArg (answer :: ·) (ih next remaining)

/-- One byte sum per segment is sufficient and necessary with whole
segment trims. Each segment may itself contain any number of frames. -/
theorem segment_iff (positive : 0 < limit) (xs ys : Segments)
    (left : (totals xs).sum ≤ limit) (right : (totals ys).sum ≤ limit) :
    (∀ qs, segmentRun limit xs qs = segmentRun limit ys qs) ↔ totals xs = totals ys := by
  constructor
  · intro same
    apply (future_iff positive).mp
    intro qs
    have tested := same (qs.map expand)
    rw [segment_run _ _ left, segment_run _ _ right, roundtrip] at tested
    exact tested
  · intro eq qs
    rw [segment_run _ _ left, segment_run _ _ right, eq]

theorem splits_matter :
    (∀ qs, segmentRun 3 [[1, 2]] qs = segmentRun 3 [[2, 1]] qs) ∧
    ¬ Future 3 [1, 2] [2, 1] := by
  refine ⟨(segment_iff (by decide : 0 < 3) _ _ (by decide) (by decide)).mpr rfl, ?_⟩
  rw [future_iff (by decide : 0 < 3)]
  decide

end RTDB.Recovery.Charges
