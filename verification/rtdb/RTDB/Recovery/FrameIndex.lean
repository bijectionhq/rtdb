import RTDB.Recovery.RootChain

/-!
Resident digest evidence in a fixed database. Positions start at one.
The contract observes exact contiguous reads and the decision to accept
an authenticated candidate, including a historical reread on takeover.
Run boundaries, allocation and the schedule of keeper reads are hidden.
-/

namespace RTDB.Recovery.FrameIndex

variable {D : Type}

abbrev Index (D : Type) := Nat → Option D

inductive Event (D : Type) where
  | bind (position : Nat) (digest : D)
  | trim (floor : Nat)

def retire (s : Index D) (floor : Nat) : Index D :=
  fun p => if floor ≤ p then s p else none

def chunk (s : Index D) (p : Nat) : Nat → Option (List D)
  | 0 => some []
  | n + 1 => do
    let d ← s p
    let rest ← chunk s (p + 1) n
    return d :: rest

theorem chunk_complete (s : Index D) (p n : Nat) :
    (chunk s p n).isSome = true ↔ ∀ i < n, (s (p + i)).isSome = true := by
  induction n generalizing p with
  | zero => simp [chunk]
  | succ n ih =>
    have parts : (∀ i < n + 1, (s (p + i)).isSome = true) ↔
        (s p).isSome = true ∧ ∀ i < n, (s (p + 1 + i)).isSome = true := by
      constructor
      · intro all
        exact ⟨all 0 (by omega), fun i hi => by
          rw [show p + 1 + i = p + (i + 1) by omega]
          exact all (i + 1) (by omega)⟩
      · rintro ⟨h, rest⟩ (_ | i) hi
        · exact h
        · rw [show p + i.succ = p + 1 + i by omega]
          exact rest i (by omega)
    rw [parts, ← ih (p + 1)]
    cases h : s p <;> cases t : chunk s (p + 1) n <;> simp [chunk, h, t]

theorem chunk_order {s : Index D} {p n : Nat} {xs : List D} (read : chunk s p n = some xs) :
    xs.length = n ∧ ∀ i < n, s (p + i) = xs[i]? := by
  induction n generalizing p xs with
  | zero => simp [chunk] at read; subst xs; simp
  | succ n ih =>
    cases h : s p with
    | none => simp [chunk, h] at read
    | some d =>
      cases t : chunk s (p + 1) n with
      | none => simp [chunk, h, t] at read
      | some ds =>
        simp [chunk, h, t] at read
        subst xs
        obtain ⟨len, order⟩ := ih t
        refine ⟨by simp [len], ?_⟩
        rintro (_ | i) hi
        · simpa using h
        · rw [show p + i.succ = p + 1 + i by omega]
          simpa using order i (by omega)

open RTDB.Multi.RootChain

/-- Every complete read has the exact fold of the named interval. -/
theorem linked (link : D → D → D) (evidence : Nat → D) (s : Index D) (seed : D) (first n : Nat)
    (available : ∀ p, first ≤ p → p < first + n → s p = some (evidence p)) :
    (chunk s first n).map (fun xs => xs.foldl link seed) =
      some (linkN link evidence seed first n) := by
  induction n generalizing first seed with
  | zero => rfl
  | succ n ih =>
    have start := available first (Nat.le_refl _) (by omega)
    have rest := ih (link seed (evidence first)) (first + 1)
      (fun p low high => available p (by omega) (by omega))
    cases h : chunk s (first + 1) n <;> simp [chunk, start, h, linkN] at rest ⊢
    exact rest

/-- Only the winning checkpoint chain crosses the retirement boundary.
The physical read can start above every reclaimed position, and the
result agrees with linking from the original seed through the target. -/
theorem recovered_chain (link : D → D → D) (evidence : Nat → D) (s : Index D) (seed : D)
    {base through target : Nat} (start : base ≤ through + 1) (advance : through ≤ target)
    (available : ∀ p, through < p → p ≤ target → s p = some (evidence p)) :
    let checkpoint := chainThrough link evidence seed base through
    let kept := retire s (through + 1)
    (chunk kept (through + 1) (target - through)).map (fun xs => xs.foldl link checkpoint) =
      some (chainThrough link evidence seed base target) := by
  intro checkpoint kept
  rw [linked link evidence kept checkpoint (through + 1) (target - through) (by
    intro p low high
    simpa [kept, retire, low] using available p low (by omega))]
  have compose := chains_compose link evidence seed base (through + 1) (target + 1)
    (by omega) start (by omega)
  simp only [Nat.add_sub_cancel] at compose
  have count : target + 1 - (through + 1) = target - through := by omega
  rw [← compose]
  simp only [chainThrough, count, checkpoint]

variable [DecidableEq D]

def accepts (s : Index D) (p : Nat) (d : D) : Bool :=
  decide (0 < p ∧ (s p = none ∨ s p = some d))

def step (s : Index D) : Event D → Index D
  | .trim floor => retire s floor
  | .bind p d => fun q => if p = q ∧ accepts s p d then some d else s q

def run (s : Index D) (events : List (Event D)) := events.foldl step s

def empty : Index D := fun _ => none

/-- The first observation in delivery order, before checking later
duplicates or contradictions. -/
def firstAt (p : Nat) : List (Event D) → Option D
  | [] => none
  | .trim _ :: rest => firstAt p rest
  | .bind q d :: rest => if q = p then some d else firstAt p rest

/-- Once a position is bound, no later observation can substitute another
digest until the position is retired. The rest of the history is arbitrary. -/
theorem first_wins (s : Index D) (events : List (Event D)) (p : Nat) (positive : 0 < p)
    (kept : ∀ f, Event.trim f ∈ events → f ≤ p) :
    run s events p = (s p <|> firstAt p events) := by
  induction events generalizing s with
  | nil => cases h : s p <;> simp [run, firstAt, h]
  | cons e rest ih =>
    change run (step s e) rest p = _
    rw [ih _ (fun f mem => kept f (List.mem_cons_of_mem _ mem))]
    cases e with
    | trim f => simp [step, retire, kept f (by simp), firstAt]
    | bind q d =>
      by_cases equal : q = p
      · subst q
        cases h : s p with
        | none => simp [step, accepts, firstAt, positive, h]
        | some old =>
          by_cases same : old = d <;> simp [step, accepts, firstAt, positive, h, same]
      · simp [step, firstAt, equal]

/-- A pickup in any order, with interrupted retirements below the
checkpoint, suffices if the first observed digest of each required slot
is genuine. Later attempts may even present conflicting bytes. -/
theorem chain_from_observations (link : D → D → D) (evidence : Nat → D) (seed : D)
    (events : List (Event D)) {base through target : Nat}
    (start : base ≤ through + 1) (advance : through ≤ target)
    (kept : ∀ f, Event.trim f ∈ events → f ≤ through + 1)
    (first : ∀ p, through < p → p ≤ target → firstAt p events = some (evidence p)) :
    let checkpoint := chainThrough link evidence seed base through
    let live := retire (run empty events) (through + 1)
    (chunk live (through + 1) (target - through)).map (fun xs => xs.foldl link checkpoint) =
      some (chainThrough link evidence seed base target) := by
  apply recovered_chain link evidence (run empty events) seed start advance
  intro p lo hi
  rw [first_wins empty events p (by omega) (fun f mem => Nat.le_trans (kept f mem) lo)]
  exact first p lo hi

def Agrees (floor : Nat) (s t : Index D) : Prop :=
  ∀ p, floor ≤ p → s p = t p

def Future (floor : Nat) (s t : Index D) : Prop :=
  ∀ events p, floor ≤ p →
    (∀ d, accepts (run s events) p d = accepts (run t events) p d) ∧
    (∀ n, chunk (run s events) p n = chunk (run t events) p n)

theorem Agrees.run {floor : Nat} {s t : Index D} (a : Agrees floor s t)
    (events : List (Event D)) : Agrees floor (run s events) (run t events) := by
  induction events generalizing s t with
  | nil => exact a
  | cons e es ih =>
    apply ih
    intro p hp
    cases e with
    | trim f => simp [step, retire, a p hp]
    | bind q d =>
      by_cases h : q = p
      · subst q; simp [step, accepts, a p hp]
      · simp [step, h, a p hp]

theorem Agrees.future {floor : Nat} {s t : Index D} (a : Agrees floor s t) :
    Future floor s t := by
  intro events p hp
  have same := a.run events
  refine ⟨fun d => by simp [accepts, same p hp], ?_⟩
  intro n
  induction n generalizing p with
  | zero => rfl
  | succ n ih => simp only [chunk, same p hp, ih (p + 1) (by omega)]

/-- In fact the Boolean decision alone distinguishes every binding if
two distinct candidate values are permitted at each visible position. -/
theorem decisions_iff {a b : D} (distinct : a ≠ b) {floor : Nat} (positive : 0 < floor)
    (s t : Index D) :
    (∀ p, floor ≤ p → ∀ d, accepts s p d = accepts t p d) ↔ Agrees floor s t := by
  refine ⟨?_, fun same p hp d => by simp [accepts, same p hp]⟩
  intro probes p hp
  have pos : 0 < p := by omega
  have ha := probes p hp a
  have hb := probes p hp b
  cases l : s p with
  | none =>
    cases r : t p with
    | none => rfl
    | some y =>
      simp [accepts, pos, l, r] at ha hb
      exact (distinct (ha.symm.trans hb)).elim
  | some x =>
    cases r : t p with
    | none =>
      simp [accepts, pos, l, r] at ha hb
      exact (distinct (ha.symm.trans hb)).elim
    | some y =>
      have hx := probes p hp x
      simp [accepts, pos, l, r] at hx
      exact congrArg some hx.symm

theorem future_iff (floor : Nat) (s t : Index D) : Future floor s t ↔ Agrees floor s t := by
  refine ⟨?_, Agrees.future⟩
  intro observations p hp
  have one := (observations [] p hp).2 1
  cases l : s p <;> cases r : t p <;> simp [run, chunk, l, r] at one ⊢
  exact one

theorem retirement_iff (floor : Nat) (s t : Index D) :
    retire s floor = retire t floor ↔ Future floor s t := by
  rw [future_iff]
  constructor
  · intro eq p hp
    simpa [retire, hp] using congrFun eq p
  · intro same
    funext p
    by_cases h : floor ≤ p
    · simp [retire, h, same p h]
    · simp [retire, h]

/-- Recreating an older run after a newer run cannot change whether an
interval is resident. The physical arrangement is not an observation. -/
theorem distinct_bindings_commute {p q : Nat} (different : p ≠ q) (x y : D) (s : Index D)
    (rest : List (Event D)) :
    run s (.bind p x :: .bind q y :: rest) = run s (.bind q y :: .bind p x :: rest) := by
  have swap : step (step s (.bind p x)) (.bind q y) = step (step s (.bind q y)) (.bind p x) := by
    funext i
    by_cases h : p = i
    · subst i; simp [step, accepts, different, different.symm]
    · simp [step, accepts, different, different.symm, h]
  simp only [run, List.foldl_cons, swap]

/-- Opening the same checkpoint can hide a distinction from all future
suffix reads. An independently permitted historical comparison reveals it. -/
theorem same_tail_different_takeover :
    let left := run empty [.bind 4 true, .bind 5 true]
    let right := run empty [.bind 5 true]
    Future 5 left right ∧ accepts left 4 false = false ∧ accepts right 4 false = true := by
  intro left right
  refine ⟨Agrees.future ?_, rfl, rfl⟩
  intro p hp
  simp [left, right, run, step, accepts, empty, show 4 ≠ p by omega]

/-- Construct all sparse assignments to the first n physical positions. -/
def fill : (n : Nat) → (Fin n → Option D) → List (Event D)
  | 0, _ => []
  | n + 1, table =>
    fill n (fun i => table i.castSucc) ++
      match table (Fin.last n) with
      | none => []
      | some d => [.bind (n + 1) d]

theorem filled (n : Nat) (table : Fin n → Option D) (p : Nat) :
    run empty (fill n table) (p + 1) = if h : p < n then table ⟨p, h⟩ else none := by
  induction n generalizing p with
  | zero => simp [fill, run, empty]
  | succ n ih =>
    let initial : Fin n → Option D := fun i => table i.castSucc
    have prior := ih initial p
    have fresh := ih initial n
    simp only [Nat.lt_irrefl, ↓reduceDIte] at fresh
    rw [fill, run, List.foldl_append]
    by_cases same : p = n
    · subst p
      cases h : table (Fin.last n) <;>
        simp [Fin.last, initial, run, step, accepts] at h fresh ⊢ <;> simp [fresh, h]
    · cases h : table (Fin.last n) <;>
        simp only [List.foldl_nil, List.foldl_cons, step, Nat.succ.injEq, Ne.symm same,
          false_and, ↓reduceIte] <;>
        rw [show List.foldl step empty (fill n (fun i => table i.castSucc)) (p + 1) =
          _ from prior] <;>
        split <;> split <;> first | rfl | omega

def tableOf (n : Nat) (s : Index D) (i : Fin n) : Option D := s (i.val + 1)

theorem finite_sufficient {s : Index D} {n : Nat} (bounded : ∀ p > n, s p = none) :
    Future 1 s (run empty (fill n (tableOf n s))) := by
  apply Agrees.future
  intro p hp
  cases p with
  | zero => omega
  | succ i =>
    rw [filled]
    split
    · rfl
    · exact bounded _ (by omega)

/-- No implementation of the candidate decision can collapse any two
assignments, even when it exposes no digest bytes to its caller. -/
theorem finite_lower_bound {a b : D} (distinct : a ≠ b) (n : Nat) {Code : Type}
    (store : List (Event D) → Code) (probe : Code → Nat → D → Bool)
    (correct : ∀ table : Fin n → Option D, ∀ p, 1 ≤ p → ∀ d,
      probe (store (fill n table)) p d = accepts (run empty (fill n table)) p d) :
    Function.Injective (fun table => store (fill n table)) := by
  intro left right same
  change store (fill n left) = store (fill n right) at same
  have agrees : Agrees 1 (run empty (fill n left)) (run empty (fill n right)) := by
    apply (decisions_iff distinct (by decide : 0 < 1) _ _).mp
    intro p hp d
    rw [← correct left p hp d, ← correct right p hp d, same]
  funext i
  have slot := agrees (i.val + 1) (by omega)
  simpa [filled, i.isLt] using slot

end RTDB.Recovery.FrameIndex
