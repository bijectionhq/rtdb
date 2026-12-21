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

/-! ## Exact space for a known number of retained frames -/

/-- Pascal's recurrence for the number of ordered charge lists at
a fixed length and aggregate byte cap. Equivalently, choose the positions
of the `n` separators among `n + b` slots, leaving the slack after the
last separator. -/
def states : Nat → Nat → Nat
  | 0, _ => 1
  | _ + 1, 0 => 1
  | n + 1, b + 1 => states n (b + 1) + states (n + 1) b
termination_by n b => n + b
decreasing_by all_goals omega

def factorial : Nat → Nat
  | 0 => 1
  | n + 1 => (n + 1) * factorial n

/-- The state count is exactly the binomial coefficient (n+b choose n),
stated without division or rounding. -/
theorem binomial (n b : Nat) :
    states n b * factorial n * factorial b = factorial (n + b) := by
  induction n generalizing b with
  | zero => simp [states, factorial]
  | succ n shorter =>
    induction b with
    | zero => simp [states, factorial]
    | succ b smaller =>
      calc
        _ = (n + 1) * (states n (b + 1) * factorial n * factorial (b + 1)) +
            (b + 1) * (states (n + 1) b * factorial (n + 1) * factorial b) := by
          rw [states, Nat.add_mul _ _ (factorial (n + 1)), Nat.add_mul _ _ (factorial (b + 1))]
          simp only [factorial]
          ac_rfl
        _ = (n + 1 + (b + 1)) * factorial (n + 1 + b) := by
          rw [shorter, smaller, show n + (b + 1) = n + 1 + b by omega, ← Nat.add_mul]
        _ = _ := by rw [show n + 1 + (b + 1) = n + 1 + b + 1 by omega, factorial]

theorem states_positive (n b : Nat) : 0 < states n b := by
  induction n generalizing b with
  | zero => simp [states]
  | succ n ih =>
    cases b with
    | zero => simp [states]
    | succ b => rw [states]; exact Nat.add_pos_left (ih _) _

/-- Zero at the front selects the first block. A positive charge selects
the second block, paying one unit before encoding the rest. -/
def rank : Nat → List Nat → Nat
  | 0, _ => 0
  | _ + 1, [] => 0
  | b + 1, 0 :: xs => rank (b + 1) xs
  | b + 1, (x + 1) :: xs => states xs.length (b + 1) + rank b (x :: xs)
termination_by b xs => b + xs.length
decreasing_by all_goals simp only [List.length_cons]; omega

private def bump : List Nat → List Nat
  | [] => []
  | x :: xs => (x + 1) :: xs

/-- Invert the branch decision from the code alone. No table of lists
or bound on an individual charge is supplied. -/
def decode : Nat → Nat → Nat → List Nat
  | 0, _, _ => []
  | n + 1, 0, _ => List.replicate (n + 1) 0
  | n + 1, b + 1, i =>
    if i < states n (b + 1) then 0 :: decode n (b + 1) i
    else bump (decode (n + 1) b (i - states n (b + 1)))
termination_by n b _ => n + b
decreasing_by all_goals omega

private theorem only_zeros (xs : List Nat) (zero : xs.sum ≤ 0) :
    List.replicate xs.length 0 = xs := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    rw [List.sum_cons] at zero
    have h : x = 0 := by omega
    rw [List.length_cons, List.replicate_succ, ih (by omega), h]

theorem ranked (n b : Nat) (xs : List Nat) (len : xs.length = n) (fits : xs.sum ≤ b) :
    rank b xs < states n b ∧ decode n b (rank b xs) = xs := by
  induction n generalizing b xs with
  | zero =>
    have empty := List.length_eq_zero_iff.mp len
    cases b <;> simp [empty, rank, states, decode]
  | succ n shorter =>
    induction b generalizing xs with
    | zero =>
      have zero := only_zeros xs fits
      rw [len] at zero
      simp only [rank, states, decode, Nat.zero_lt_succ, true_and, zero]
    | succ b smaller =>
      cases xs with
      | nil => cases len
      | cons x xs =>
        simp only [List.length_cons, Nat.succ.injEq] at len
        rw [List.sum_cons] at fits
        cases x with
        | zero =>
          obtain ⟨index, back⟩ := shorter (b + 1) xs len (by omega)
          rw [rank, states, decode, ite_eq_left index, back]
          exact ⟨by omega, rfl⟩
        | succ x =>
          obtain ⟨index, back⟩ := smaller (x :: xs) (by simp [len]) (by rw [List.sum_cons]; omega)
          rw [rank, len, states, decode, ite_eq_right (by omega), Nat.add_sub_cancel_left, back, bump]
          exact ⟨by omega, rfl⟩

theorem decoded (n b i : Nat) (valid : i < states n b) :
    (decode n b i).length = n ∧ (decode n b i).sum ≤ b ∧ rank b (decode n b i) = i := by
  induction n generalizing b i with
  | zero =>
    rw [states] at valid
    have only : i = 0 := by omega
    cases b <;> simp [only, decode, rank]
  | succ n shorter =>
    induction b generalizing i with
    | zero =>
      rw [states] at valid
      have only : i = 0 := by omega
      simp [decode, rank, only]
    | succ b smaller =>
      rw [states] at valid
      rw [decode]
      split
      · rename_i low
        obtain ⟨len, fits, back⟩ := shorter (b + 1) i low
        simp [rank, len, fits, back]
      · rename_i high
        obtain ⟨len, fits, back⟩ := smaller (i - states n (b + 1)) (by omega)
        cases h : decode (n + 1) b (i - states n (b + 1)) with
        | nil => rw [h] at len; cases len
        | cons x xs =>
          rw [h] at len fits back
          simp only [List.length_cons, Nat.succ.injEq] at len
          rw [List.sum_cons] at fits
          simp only [bump, List.length_cons, List.sum_cons, rank, len, back]
          exact ⟨True.intro, by omega, Nat.add_sub_of_le (Nat.le_of_not_gt high)⟩

private theorem fit_codes {slots width : Nat} (pack : Fin slots → Fin width)
    (injective : Function.Injective pack) : slots ≤ width := by
  induction slots generalizing width with
  | zero => exact Nat.zero_le _
  | succ slots ih =>
    cases width with
    | zero => exact False.elim (Nat.not_lt_zero _ (pack 0).isLt)
    | succ width =>
      -- Remove the image of zero, shifting exactly the larger codes down.
      let first := (pack 0).val
      let code (i : Fin slots) := (pack i.succ).val
      have separate (i : Fin slots) : code i ≠ first := by
        intro same
        have impossible : i.succ = 0 := injective (Fin.ext same)
        exact Fin.succ_ne_zero i impossible
      let skip (i : Fin slots) : Fin width :=
        ⟨if code i < first then code i else code i - 1, by
          have low : first < width + 1 := (pack 0).isLt
          have high : code i < width + 1 := (pack i.succ).isLt
          have ne := separate i
          split <;> omega⟩
      apply Nat.succ_le_succ
      refine ih skip ?_
      intro i j same
      have eq := congrArg Fin.val same
      have ni := separate i
      have nj := separate j
      simp only [skip] at eq
      have value : code i = code j := by split at eq <;> split at eq <;> omega
      exact Fin.succ_inj.mp (injective (Fin.ext value))

/-- A positive minimum charge is written as `floor + 1`. -/
def Above (floor : Nat) (xs : List Nat) : Prop :=
  ∀ x ∈ xs, floor < x

private theorem above_cons {floor x : Nat} {xs : List Nat} :
    Above floor (x :: xs) ↔ floor < x ∧ Above floor xs := by
  simp [Above]

/-- Every pair with equal length or positive charges is distinguished
by releasing some prefix and observing just the remaining byte count.
The probe does not need to append another frame. -/
theorem suffix_unique {a b : List Nat}
    (shape : a.length = b.length ∨ (Above 0 a ∧ Above 0 b))
    (same : ∀ n, (a.drop n).sum = (b.drop n).sum) : a = b := by
  induction a generalizing b with
  | nil =>
    cases b with
    | nil => rfl
    | cons y ys =>
      rcases shape with len | positive
      · cases len
      · have before := same 0
        rw [List.drop_zero, List.drop_zero, List.sum_nil, List.sum_cons] at before
        have first := (above_cons.mp positive.2).1
        omega
  | cons x xs ih =>
    cases b with
    | nil =>
      rcases shape with len | positive
      · cases len
      · have before := same 0
        rw [List.drop_zero, List.drop_zero, List.sum_nil, List.sum_cons] at before
        have first := (above_cons.mp positive.1).1
        omega
    | cons y ys =>
      have tails : xs = ys := by
        apply ih
        · rcases shape with len | positive
          · exact .inl (Nat.succ.inj len)
          · exact .inr ⟨(above_cons.mp positive.1).2, (above_cons.mp positive.2).2⟩
        · intro n
          exact same (n + 1)
      subst ys
      have total := same 0
      simp only [List.drop_zero, List.sum_cons, Nat.add_right_cancel_iff] at total
      rw [total]

private theorem pad (xs : List Nat) (k n : Nat) :
    ((xs ++ List.replicate k 0).drop n).sum = (xs.drop n).sum := by
  rw [List.drop_append, List.sum_append, List.drop_replicate]
  simp

/-- With no count and zero charges, these two-step observations lose
exactly the trailing zeros. Padding to a common length is canonical
for comparing any pair. -/
theorem suffix_iff :
    (∀ n, (a.drop n).sum = (b.drop n).sum) ↔
      a ++ List.replicate b.length 0 = b ++ List.replicate a.length 0 := by
  constructor
  · intro same
    apply suffix_unique (.inl (by simp [Nat.add_comm]))
    intro n
    rw [pad, pad, same n]
  · intro padded n
    rw [← pad a b.length n, padded, pad]

/-- A one-time representation of any permitted initial queue. A decoder
answers arbitrary continuations after reading it. No space or time bound
is imposed on the decoder's working memory. -/
def RepresentsWhen (allowed : List Nat → Prop) (b width : Nat) : Prop :=
  ∃ (store : List Nat → Fin width) (read : Fin width → List Request → List Reply),
    ∀ xs : List Nat, allowed xs → xs.sum ≤ b → ∀ qs, read (store xs) qs = run b xs qs

def Represents (n b width : Nat) : Prop :=
  RepresentsWhen (fun xs => xs.length = n) b width

/-- Store enough only to answer the two-step probes. -/
def SuffixCode (allowed : List Nat → Prop) (b width : Nat) : Prop :=
  ∃ (store : List Nat → Fin width) (read : Fin width → Nat → Nat),
    ∀ xs : List Nat, allowed xs → xs.sum ≤ b → ∀ n, read (store xs) n = (xs.drop n).sum

theorem RepresentsWhen.suffix {allowed : List Nat → Prop} {b width : Nat}
    (full : RepresentsWhen allowed b width) : SuffixCode allowed b width := by
  obtain ⟨store, read, correct⟩ := full
  let bytes : List Reply → Nat
    | [.trimmed, .bytes n] => n
    | _ => 0
  refine ⟨store, fun i n => bytes (read i [.trim n, .bytes]), ?_⟩
  intro xs domain fits n
  exact congrArg bytes (correct xs domain fits [.trim n, .bytes])

/-- The same finite enumeration gives an upper bound for complete
continuations and a matching lower bound for two-step probes. -/
private theorem exact_sizes (allowed : List Nat → Prop) (b width slots : Nat)
    (encode : List Nat → Nat) (restore : Nat → List Nat) (pos : 0 < slots)
    (shape : ∀ x y, allowed x → allowed y →
      x.length = y.length ∨ (Above 0 x ∧ Above 0 y))
    (pack : ∀ xs, allowed xs → xs.sum ≤ b → encode xs < slots ∧ restore (encode xs) = xs)
    (unpack : ∀ i, i < slots → allowed (restore i) ∧ (restore i).sum ≤ b ∧ encode (restore i) = i) :
    (RepresentsWhen allowed b width ↔ slots ≤ width) ∧
    (SuffixCode allowed b width ↔ slots ≤ width) := by
  have lower : SuffixCode allowed b width → slots ≤ width := by
    rintro ⟨store, read, correct⟩
    refine fit_codes (fun i : Fin slots => store (restore i.val)) ?_
    intro i j same
    obtain ⟨li, fi, ri⟩ := unpack i i.isLt
    obtain ⟨lj, fj, rj⟩ := unpack j j.isLt
    have equal : restore i = restore j := by
      apply suffix_unique (shape _ _ li lj)
      intro n
      exact (correct _ li fi n).symm.trans
        ((congrArg (fun code => read code n) same).trans (correct _ lj fj n))
    exact Fin.ext (ri.symm.trans ((congrArg encode equal).trans rj))
  have upper : slots ≤ width → RepresentsWhen allowed b width := by
    intro room
    have nonempty := Nat.lt_of_lt_of_le pos room
    let store (xs : List Nat) : Fin width :=
      if fits : encode xs < width then ⟨encode xs, fits⟩ else ⟨0, nonempty⟩
    refine ⟨store, fun i => run b (restore i.val), ?_⟩
    intro xs domain fits qs
    obtain ⟨bound, back⟩ := pack xs domain fits
    simp [store, Nat.lt_of_lt_of_le bound room, back]
  exact ⟨⟨fun h => lower h.suffix, upper⟩, ⟨lower, fun h => (upper h).suffix⟩⟩

/-- The known-length count is forced even without count observations,
replay, cancellation or overflow. -/
theorem length_codes (n b width : Nat) :
    (Represents n b width ↔ states n b ≤ width) ∧
    (SuffixCode (fun xs => xs.length = n) b width ↔ states n b ≤ width) :=
  exact_sizes (fun xs => xs.length = n) b width (states n b) (rank b) (decode n b)
    (states_positive n b) (fun _ _ l r => .inl (l.trans r.symm)) (ranked n b) (decoded n b)

/-- An exact code-space bound at any cap, including zero. -/
theorem exact_codes (n b width : Nat) : Represents n b width ↔ states n b ≤ width :=
  (length_codes _ _ _).1

theorem bit_budget (n b bits : Nat) :
    Represents n b (2 ^ bits) ↔ states n b ≤ 2 ^ bits :=
  exact_codes _ _ _

/-- A byte limit alone gives no finite code when zero-charge frames
are allowed and the frame count is not supplied separately. -/
theorem unbounded (positive : 0 < limit) (width : Nat) (store : List Nat → Fin width)
    (read : Fin width → List Request → List Reply)
    (correct : ∀ xs : List Nat, xs.sum ≤ limit → ∀ qs, read (store xs) qs = run limit xs qs) :
    False := by
  apply Nat.not_succ_le_self width
  refine fit_codes (fun i : Fin (width + 1) => store (List.replicate i.val 0)) ?_
  intro i j same
  have eq : Future limit (List.replicate i.val 0) (List.replicate j.val 0) := by
    intro qs
    rw [← correct _ (by simp), ← correct _ (by simp)]
    exact congrArg (fun code => read code qs) same
  apply Fin.ext
  simpa using congrArg List.length ((future_iff positive).mp eq)

/-- Count all queues with no supplied length, aggregate cap `b` and
minimum charge `floor + 1`. The first block is empty or starts above
that minimum. Lowering its first charge pays back a byte. The second
block starts at the minimum and pays for that entire charge. -/
def queues (floor : Nat) : Nat → Nat
  | 0 => 1
  | b + 1 => queues floor b + if floor ≤ b then queues floor (b - floor) else 0
termination_by b => b
decreasing_by all_goals omega

theorem queues_positive (floor b : Nat) : 0 < queues floor b := by
  induction b with
  | zero => rw [queues]; exact Nat.zero_lt_one
  | succ b ih => rw [queues]; exact Nat.add_pos_left ih _

def rankAbove (floor : Nat) : Nat → List Nat → Nat
  | 0, _ => 0
  | _ + 1, [] => 0
  | b + 1, x :: xs =>
    if x = floor + 1 then queues floor b + rankAbove floor (b - floor) xs
    else rankAbove floor b ((x - 1) :: xs)
termination_by b _ => b
decreasing_by all_goals omega

def decodeAbove (floor : Nat) : Nat → Nat → List Nat
  | 0, _ => []
  | b + 1, i =>
    if i < queues floor b then bump (decodeAbove floor b i)
    else (floor + 1) :: decodeAbove floor (b - floor) (i - queues floor b)
termination_by b _ => b
decreasing_by all_goals omega

theorem rankedAbove (floor b : Nat) (xs : List Nat) (legal : Above floor xs)
    (fits : xs.sum ≤ b) :
    rankAbove floor b xs < queues floor b ∧
    decodeAbove floor b (rankAbove floor b xs) = xs := by
  induction b using Nat.strongRecOn generalizing xs with
  | ind b ih =>
    cases b with
    | zero =>
      cases xs with
      | nil => rw [queues, rankAbove, decodeAbove]; exact ⟨Nat.zero_lt_one, rfl⟩
      | cons x xs =>
        have head := (above_cons.mp legal).1
        rw [List.sum_cons] at fits
        omega
    | succ b =>
      cases xs with
      | nil =>
        rw [rankAbove]
        refine ⟨queues_positive _ _, ?_⟩
        obtain ⟨_, empty⟩ := ih b (by omega) [] (by simp [Above]) (by simp)
        have zero : rankAbove floor b [] = 0 := by cases b <;> rw [rankAbove]
        rw [zero] at empty
        rw [decodeAbove, ite_eq_left (queues_positive floor b), empty, bump]
      | cons x xs =>
        obtain ⟨head, tail⟩ := above_cons.mp legal
        rw [List.sum_cons] at fits
        by_cases min : x = floor + 1
        · have enough : floor ≤ b := by omega
          obtain ⟨index, back⟩ := ih (b - floor) (by omega) xs tail (by omega)
          rw [rankAbove, ite_eq_left min, queues, ite_eq_left enough,
            decodeAbove, ite_eq_right (by omega), Nat.add_sub_cancel_left, back, min]
          exact ⟨by omega, rfl⟩
        · have smaller : Above floor ((x - 1) :: xs) := above_cons.mpr ⟨by omega, tail⟩
          obtain ⟨index, back⟩ := ih b (by omega) _ smaller (by rw [List.sum_cons]; omega)
          rw [rankAbove, ite_eq_right min, queues, decodeAbove, ite_eq_left index, back, bump]
          rw [Nat.sub_add_cancel (by omega : 1 ≤ x)]
          exact ⟨by omega, rfl⟩

theorem decodedAbove (floor b i : Nat) (valid : i < queues floor b) :
    Above floor (decodeAbove floor b i) ∧ (decodeAbove floor b i).sum ≤ b ∧
    rankAbove floor b (decodeAbove floor b i) = i := by
  induction b using Nat.strongRecOn generalizing i with
  | ind b ih =>
    cases b with
    | zero =>
      rw [queues] at valid
      have only : i = 0 := by omega
      simp [decodeAbove, Above, rankAbove, only]
    | succ b =>
      rw [queues] at valid
      rw [decodeAbove]
      split
      · rename_i low
        obtain ⟨legal, fits, index⟩ := ih b (by omega) i low
        cases h : decodeAbove floor b i with
        | nil =>
          rw [h] at index
          have zero : rankAbove floor b [] = 0 := by cases b <;> rw [rankAbove]
          rw [zero] at index
          simp [bump, Above, rankAbove, index.symm]
        | cons x xs =>
          rw [h] at legal fits index
          obtain ⟨head, tail⟩ := above_cons.mp legal
          rw [List.sum_cons] at fits
          rw [bump, above_cons, List.sum_cons, rankAbove, ite_eq_right (by omega),
            Nat.add_sub_cancel, index]
          exact ⟨⟨by omega, tail⟩, by omega, rfl⟩
      · rename_i high
        have enough : floor ≤ b := by
          by_cases h : floor ≤ b
          · exact h
          · rw [ite_eq_right h] at valid
            omega
        rw [ite_eq_left enough] at valid
        obtain ⟨legal, fits, index⟩ :=
          ih (b - floor) (by omega) (i - queues floor b) (by omega)
        rw [above_cons, List.sum_cons, rankAbove, ite_eq_left rfl, index]
        exact ⟨⟨by omega, legal⟩, by omega, by omega⟩

/-- All lengths are allowed. The positive minimum makes both the
state count and the decoder finite at every capacity. -/
theorem minimum_codes (floor b width : Nat) :
    (RepresentsWhen (Above floor) b width ↔ queues floor b ≤ width) ∧
    (SuffixCode (Above floor) b width ↔ queues floor b ≤ width) := by
  have positive (xs : List Nat) (h : Above floor xs) : Above 0 xs :=
    fun x mem => Nat.lt_of_le_of_lt (Nat.zero_le floor) (h x mem)
  exact exact_sizes (Above floor) b width (queues floor b)
    (rankAbove floor b) (decodeAbove floor b) (queues_positive floor b)
    (fun _ _ l r => .inr ⟨positive _ l, positive _ r⟩) (rankedAbove floor b) (decodedAbove floor b)

theorem one_byte (b : Nat) : queues 0 b = 2 ^ b := by
  induction b with
  | zero => rw [queues, Nat.pow_zero]
  | succ b ih =>
    rw [queues, ite_eq_left (Nat.zero_le b), Nat.sub_zero, ih, Nat.pow_succ]
    omega

private theorem bits_order (i j : Nat) : 2 ^ i ≤ 2 ^ j ↔ i ≤ j := by
  refine ⟨?_, Nat.pow_le_pow_right (by decide)⟩
  intro le
  apply Nat.le_of_not_gt
  intro gt
  have larger : 2 ^ (j + 1) ≤ 2 ^ i := Nat.pow_le_pow_right (by decide) gt
  have positive : 0 < 2 ^ j := Nat.pow_pos (by decide)
  rw [Nat.pow_succ] at larger
  omega

/-- With every positive charge permitted, a budget of b bytes requires
and suffices for b bits of initial state, even without a frame count. -/
theorem positive_budget (b bits : Nat) :
    (RepresentsWhen (Above 0) b (2 ^ bits) ↔ b ≤ bits) ∧
    (SuffixCode (Above 0) b (2 ^ bits) ↔ b ≤ bits) := by
  rw [(minimum_codes _ _ _).1, (minimum_codes _ _ _).2, one_byte,
    bits_order]
  exact ⟨Iff.rfl, Iff.rfl⟩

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

/-- The budget depends on the number of segments when only whole
segments may be released, even with no bound on frames per segment. -/
theorem segment_codes (n b width : Nat) :
    (∃ (store : Segments → Fin width) (read : Fin width → List SegmentRequest → List Reply),
      ∀ xs : Segments, xs.length = n → xs.flatten.sum ≤ b → ∀ qs,
        read (store xs) qs = segmentRun b xs qs) ↔ states n b ≤ width := by
  rw [← exact_codes]
  constructor
  · rintro ⟨store, read, correct⟩
    let single (xs : List Nat) : Segments := xs.map (fun x => [x])
    have proj (xs : List Nat) : totals (single xs) = xs := by
      simp [single, totals, Function.comp_def]
    refine ⟨fun xs => store (single xs), fun code qs => read code (qs.map expand), ?_⟩
    intro xs len fits qs
    have le : (totals (single xs)).sum ≤ b := by rw [proj]; exact fits
    change read (store (single xs)) (qs.map expand) = _
    rw [correct (single xs) (by simp [single, len]) (by rw [flattened]; exact le),
      segment_run _ _ le, proj, roundtrip]
  · rintro ⟨store, read, correct⟩
    refine ⟨fun xs => store (totals xs), fun code qs => read code (qs.map reduce), ?_⟩
    intro xs len fits qs
    rw [flattened] at fits
    change read (store (totals xs)) (qs.map reduce) = _
    rw [correct (totals xs) (by simp [totals, len]) fits, segment_run _ _ fits]

theorem splits_matter :
    (∀ qs, segmentRun 3 [[1, 2]] qs = segmentRun 3 [[2, 1]] qs) ∧
    ¬ Future 3 [1, 2] [2, 1] := by
  refine ⟨(segment_iff (by decide : 0 < 3) _ _ (by decide) (by decide)).mpr rfl, ?_⟩
  rw [future_iff (by decide : 0 < 3)]
  decide

end RTDB.Recovery.Charges
