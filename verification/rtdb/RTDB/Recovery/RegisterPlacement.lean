import RTDB.Recovery.Charges

set_option autoImplicit false

/-!
A checkpoint splits registers by family. Its two page bodies preserve
order within each page and forget the interleaving across pages. Here a
frame's value includes its schema identity and body.
-/

namespace RTDB.Recovery.RegisterPlacement

variable {K V : Type}

/-- The top page is false. Name-bearing registers go on the schema page. -/
def page (named : K → Bool) (side : Bool) (xs : List (K × V)) : List (K × V) :=
  xs.filter fun f => named f.1 == side

def join (named : K → Bool) (xs : List (K × V)) : List (K × V) :=
  page named false xs ++ page named true xs

def Same (named : K → Bool) (xs ys : List (K × V)) : Prop :=
  ∀ side, page named side xs = page named side ys

variable (named : K → Bool)

private theorem projected (s t : Bool) (xs : List (K × V)) :
    page named s (page named t xs) = if s = t then page named s xs else [] := by
  induction xs with
  | nil => simp [page]
  | cons x xs ih =>
    unfold page at *
    cases s <;> cases t <;> cases h : named x.1 <;> simp_all [-List.filter_eq_nil_iff]

theorem joined (xs : List (K × V)) : Same named (join named xs) xs := by
  intro side
  unfold join
  have append (a b : List (K × V)) :
      page named side (a ++ b) = page named side a ++ page named side b :=
    List.filter_append a b
  rw [append, projected, projected]
  cases side <;> simp

private theorem join_perm (xs : List (K × V)) : (join named xs).Perm xs := by
  induction xs with
  | nil => exact List.Perm.refl []
  | cons x xs ih =>
    unfold join page at *
    rw [List.filter_cons, List.filter_cons]
    cases h : named x.1 with
    | false => exact ih.cons x
    | true => exact (List.perm_middle).trans (ih.cons x)

/-- A valid checkpoint family set stays valid for every interleaving. -/
def Admitted (allow : K → Prop) (xs : List (K × V)) : Prop :=
  (xs.map Prod.fst).Nodup ∧ ∀ x ∈ xs, allow x.1

theorem admission {xs ys : List (K × V)} {allow : K → Prop}
    (valid : Admitted allow xs) (same : Same named xs ys) : Admitted allow ys := by
  have eq : join named xs = join named ys := by unfold join; rw [same false, same true]
  have perm := (join_perm named xs).symm.trans (eq.symm ▸ join_perm named ys)
  exact ⟨(perm.map Prod.fst).nodup_iff.mp valid.1,
    fun x mem => valid.2 x (perm.mem_iff.mpr mem)⟩

section Observations

variable [DecidableEq K]

def read (key : K) (xs : List (K × V)) : Option (K × V) :=
  xs.find? fun f => f.1 == key

private theorem read_page (key : K) (xs : List (K × V)) :
    read key (page named (named key) xs) = read key xs := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    by_cases h : x.1 = key
    · simp [page, read, h]
    · unfold page read at *
      by_cases side : named x.1 = named key <;> simp [h, side, ih]

theorem reads {xs ys : List (K × V)} (same : Same named xs ys) (key : K) :
    read key xs = read key ys := by
  rw [← read_page named key xs, same, read_page]

/-- Every family query survives, even if a malformed input repeats a key. -/
theorem restored (xs : List (K × V)) (key : K) : read key (join named xs) = read key xs :=
  reads named (joined named xs) key

def erase (key : K) (xs : List (K × V)) : List (K × V) :=
  xs.filter fun f => f.1 != key

private theorem erased (key : K) (side : Bool) (xs : List (K × V)) :
    page named side (erase key xs) = erase key (page named side xs) := by
  simp [page, erase, List.filter_filter, Bool.and_comm]

inductive Request (K V : Type) where
  | get (key : K)
  | image (side : Bool)
  | put (key : K) (value : V)
  | remove (key : K)
  | recover

def run : List (K × V) → List (Request K V) → List (List (K × V))
  | _, [] => []
  | xs, .get k :: qs => (read k xs).toList :: run xs qs
  | xs, .image s :: qs => page named s xs :: run xs qs
  | xs, .put k v :: qs => run ((k, v) :: erase k xs) qs
  | xs, .remove k :: qs => run (erase k xs) qs
  | xs, .recover :: qs => run (join named xs) qs

def Future (xs ys : List (K × V)) : Prop :=
  ∀ qs, run named xs qs = run named ys qs

/-- Family lookup and changes are always available. Only page
inspection depends on which physical views the caller receives. -/
def visible (expose : Bool → Prop) : Request K V → Prop
  | .image s => expose s
  | _ => True

def Restricted (expose : Bool → Prop) (xs ys : List (K × V)) : Prop :=
  ∀ qs, (∀ q ∈ qs, visible expose q) → run named xs qs = run named ys qs

private theorem read_erase (target key : K) (xs : List (K × V)) :
    read target (erase key xs) = if target = key then none else read target xs := by
  induction xs with
  | nil => simp [erase, read]
  | cons x xs ih =>
    unfold read erase at *
    by_cases h : x.1 = key
    · by_cases eq : target = key
      · simp [eq, h] at ih ⊢
      · simp [h, Ne.symm eq, ih, eq]
    · by_cases hit : x.1 = target
      · simp [← hit, h]
      · simp [hit, h, ih]

/-- Partial physical observation retains exactly the family answers
and the order of the exposed pages. -/
theorem partial_quotient (expose : Bool → Prop) (xs ys : List (K × V)) :
    Restricted named expose xs ys ↔
      (∀ key, read key xs = read key ys) ∧
      (∀ side, expose side → page named side xs = page named side ys) := by
  constructor
  · intro future
    constructor
    · intro key
      have eq := future [.get key] (by simp [visible])
      cases a : read key xs <;> cases b : read key ys <;> simp [run, a, b] at eq ⊢
      exact eq
    · intro side shown
      simpa [run] using future [.image side] (by simp [visible, shown])
  · rintro ⟨answers, pages⟩ qs allowed
    induction qs generalizing xs ys with
    | nil => rfl
    | cons q qs ih =>
      have rest : ∀ r ∈ qs, visible expose r := fun r mem => allowed r (List.mem_cons_of_mem q mem)
      have permitted := allowed q List.mem_cons_self
      cases q with
      | get key => rw [run, run, answers key, ih _ _ answers pages rest]
      | image side => rw [run, run, pages side permitted, ih _ _ answers pages rest]
      | put key value =>
        rw [run, run]
        apply ih _ _ _ _ rest
        · intro target
          have eq : read target (erase key xs) = read target (erase key ys) := by
            rw [read_erase, read_erase, answers]
          unfold read at eq ⊢
          simp only [List.find?_cons, eq]
        · intro side shown
          have eq : page named side (erase key xs) = page named side (erase key ys) := by
            rw [erased, erased, pages side shown]
          unfold page at eq ⊢
          simp only [List.filter_cons, eq]
      | remove key =>
        rw [run, run]
        apply ih _ _ _ _ rest
        · intro target
          rw [read_erase, read_erase, answers]
        · intro side shown
          rw [erased, erased, pages side shown]
      | recover =>
        rw [run, run]
        apply ih _ _ _ _ rest
        · intro target
          rw [restored, restored, answers]
        · intro side shown
          rw [joined named xs side, joined named ys side, pages side shown]

/-- Hiding both page bodies leaves just the partial map from
families to frames, even in the presence of recurring recovery. -/
theorem logical (xs ys : List (K × V)) :
    Restricted named (fun _ => False) xs ys ↔ ∀ key, read key xs = read key ys := by
  simp [partial_quotient]

private theorem found {xs : List (K × V)} (unique : (xs.map Prod.fst).Nodup) (x : K × V) :
    x ∈ xs ↔ read x.1 xs = some x := by
  constructor
  · intro mem
    induction xs with
    | nil => contradiction
    | cons y ys ih =>
      rw [List.map_cons, List.nodup_cons] at unique
      rcases List.mem_cons.mp mem with eq | tail
      · subst y
        simp [read]
      · have diff : y.1 ≠ x.1 := fun same =>
          unique.1 (same.symm ▸ List.mem_map_of_mem tail)
        have hit := ih unique.2 tail
        unfold read at hit ⊢
        simp [diff, hit]
  · exact List.mem_of_find?_eq_some

/-- Key order alone suffices to lay out all complete frames when
the logical map is available. The payload type needs no equality test. -/
theorem materialize {xs : List (K × V)} (unique : (xs.map Prod.fst).Nodup) :
    (xs.map Prod.fst).filterMap (fun key => read key xs) = xs := by
  have gather (ys : List (K × V)) (subset : ys ⊆ xs) :
      (ys.map Prod.fst).filterMap (fun key => read key xs) = ys := by
    induction ys with
    | nil => rfl
    | cons y ys ih =>
      have hit := (found unique y).mp (subset List.mem_cons_self)
      have rest := ih (fun _ mem => subset (List.mem_cons_of_mem _ mem))
      rw [List.map_cons, List.filterMap_cons, hit, rest]
  exact gather xs (fun _ mem => mem)

private theorem order {F : Type} {xs ys : List F}
    (left : xs.Nodup) (right : ys.Nodup)
    (members : ∀ x, x ∈ xs ↔ x ∈ ys) : xs.Perm ys := by
  induction xs generalizing ys with
  | nil =>
    cases ys with
    | nil => exact List.Perm.refl []
    | cons y ys => exact False.elim (List.not_mem_nil ((members y).mpr List.mem_cons_self))
  | cons x xs ih =>
    obtain ⟨before, after, cut⟩ :=
      List.mem_iff_append.mp ((members x).mp List.mem_cons_self)
    have move : ys.Perm (x :: (before ++ after)) := cut.symm ▸ List.perm_middle
    have remaining := move.nodup_iff.mp right
    rw [List.nodup_cons] at left remaining
    refine List.Perm.trans (List.Perm.cons x (ih left.2 remaining.2 ?_)) move.symm
    intro y
    have here := (members y).trans move.mem_iff
    constructor
    · intro hy
      rcases List.mem_cons.mp (here.mp (List.mem_cons_of_mem _ hy)) with key | tail
      · exact False.elim (left.1 (key ▸ hy))
      · exact tail
    · intro hy
      rcases List.mem_cons.mp (here.mpr (List.mem_cons_of_mem _ hy)) with key | tail
      · exact False.elim (remaining.1 (key ▸ hy))
      · exact tail

/-- Among entries with unique families, hiding physical pages
identifies exactly the permutations. -/
theorem logical_perm {xs ys : List (K × V)}
    (left : (xs.map Prod.fst).Nodup) (right : (ys.map Prod.fst).Nodup) :
    Restricted named (fun _ => False) xs ys ↔ xs.Perm ys := by
  rw [logical]
  constructor
  · intro same
    have members (x : K × V) : x ∈ xs ↔ x ∈ ys := by
      rw [found left, found right, same]
    have keys : (xs.map Prod.fst).Perm (ys.map Prod.fst) := by
      apply order left right
      intro key
      simp only [List.mem_map, members]
    have order := keys.filterMap (fun key => read key xs)
    rw [materialize left, show (fun key => read key xs) = (fun key => read key ys) from
      funext same, materialize right] at order
    exact order
  · intro perm key
    cases a : read key xs with
    | some x =>
      have m := perm.mem_iff.mp (List.mem_of_find?_eq_some a)
      have k : x.1 = key := beq_iff_eq.mp (List.find?_some (p := fun y : K × V => y.1 == key) a)
      exact k ▸ ((found right x).mp m).symm
    | none =>
      cases b : read key ys with
      | none => rfl
      | some x =>
        have m := perm.mem_iff.mpr (List.mem_of_find?_eq_some b)
        have k : x.1 = key := beq_iff_eq.mp (List.find?_some (p := fun y : K × V => y.1 == key) b)
        have hit : read key xs = some x := k ▸ (found left x).mp m
        rw [hit] at a
        contradiction

/-- A single exposed page restores the order of its own registers
without revealing any ordering on the other page. -/
theorem one_page {xs ys : List (K × V)}
    (left : (xs.map Prod.fst).Nodup) (right : (ys.map Prod.fst).Nodup) (side : Bool) :
    Restricted named (fun s => s = side) xs ys ↔
      xs.Perm ys ∧ page named side xs = page named side ys := by
  rw [← logical_perm named left right, logical, partial_quotient]
  simp

/-- Two ordered page bodies form the exact state for this interface.
No cross-page ordering metadata is needed under repeated recovery,
replacement, erasure and inspection. -/
theorem quotient (xs ys : List (K × V)) : Future named xs ys ↔ Same named xs ys := by
  constructor
  · intro future side
    simpa [run] using future [.image side]
  · intro same qs
    exact (partial_quotient named (fun _ => True) xs ys).mpr
      ⟨reads named same, fun side _ => same side⟩ qs (by intro q _; cases q <;> trivial)

/-- Swapping top registers is observable exactly when the caller
can inspect the top page. -/
theorem one_page_witness (expose : Bool → Prop) :
    let a := [(0, 0), (1, 1), (2, 2)]
    let b := [(1, 1), (0, 0), (2, 2)]
    Restricted (fun key => key == 2) expose a b ↔ ¬ expose false := by
  intro a b
  let named := fun key : Nat => key == 2
  have perm : a.Perm b := List.Perm.swap _ _ _
  have family := (logical named a b).mp
    ((logical_perm named (xs := a) (ys := b) (by decide) (by decide)).mpr perm)
  rw [partial_quotient]
  constructor
  · intro observed visible
    have same := observed.2 false visible
    exact (by decide : page named false a ≠ page named false b) same
  · intro hidden
    refine ⟨family, ?_⟩
    intro side visible
    cases side
    · exact False.elim (hidden visible)
    · rfl

/-- Omitting unique-family admission would invalidate permutation
invariance, even for a reader with no physical page access. -/
theorem duplicate :
    let a := [(false, 0), (false, 1)]
    let b := [(false, 1), (false, 0)]
    a.Perm b ∧ ¬ Restricted id (fun _ => False) a b := by
  intro a b
  refine ⟨List.Perm.swap _ _ _, fun same => ?_⟩
  have eq := (logical id a b).mp same false
  exact (by decide : read false a ≠ read false b) eq

end Observations

/-- Record which page supplied each slot. This reveals no family,
descriptor or payload beyond what the two pages already contain. -/
def mask (xs : List (K × V)) : List Bool := xs.map fun f => named f.1

private def bump : List Nat → List Nat
  | [] => []
  | n :: ns => (n + 1) :: ns

/-- Count schema registers before each successive top register.
The page lengths determine the trailing count. -/
def gaps : List Bool → List Nat
  | [] => []
  | false :: rest => 0 :: gaps rest
  | true :: rest => bump (gaps rest)

theorem shape (xs : List (K × V)) :
    (gaps (mask named xs)).length = (page named false xs).length ∧
    (gaps (mask named xs)).sum ≤ (page named true xs).length := by
  induction xs with
  | nil => simp [mask, gaps, page]
  | cons x xs ih =>
    unfold mask page at *
    cases h : named x.1 with
    | false => simpa [h, gaps] using ih
    | true =>
      simp [h, gaps] at ih ⊢
      cases parts : gaps (List.map (fun f : K × V => named f.1) xs) with
      | nil => rw [parts] at ih; simp [bump, ← ih.1]
      | cons n ns =>
        rw [parts] at ih
        refine ⟨ih.1, ?_⟩
        rw [bump, List.sum_cons, Nat.succ_add]
        exact Nat.succ_le_succ ih.2

/-- Interleave fixed pages according to successive gap lengths. -/
def weave {F : Type} : List F → List F → List Nat → List F
  | [], schema, _ => schema
  | top, schema, [] => top ++ schema
  | x :: top, schema, n :: ns =>
    schema.take n ++ x :: weave top (schema.drop n) ns

theorem recover (xs : List (K × V)) :
    weave (page named false xs) (page named true xs) (gaps (mask named xs)) = xs := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    have len := (shape named xs).1
    have split (side : Bool) : page named side (x :: xs) =
        if named x.1 == side then x :: page named side xs else page named side xs :=
      List.filter_cons
    have first : mask named (x :: xs) = named x.1 :: mask named xs := rfl
    rw [split, split, first]
    cases h : named x.1 with
    | false => simp [gaps, weave, ih]
    | true =>
      cases top : page named false xs <;> cases g : gaps (mask named xs) <;>
        simp [top, g, gaps, bump, weave, -Nat.right_eq_add, -Nat.left_eq_add] at len ih ⊢
      all_goals exact ih

/-- A page contains only the families assigned to it. -/
def On (side : Bool) (xs : List (K × V)) : Prop :=
  ∀ x ∈ xs, named x.1 = side

theorem on_page (side : Bool) (xs : List (K × V)) :
    On named side (page named side xs) := by
  intro x mem
  exact beq_iff_eq.mp (List.mem_filter.mp mem).2

private theorem schema_only {xs : List (K × V)} (ok : On named true xs) :
    page named false xs = [] ∧ page named true xs = xs ∧
    mask named xs = List.replicate xs.length true := by
  induction xs with
  | nil => simp [page, mask]
  | cons x xs ih =>
    have head := ok x (by simp)
    obtain ⟨a, b, m⟩ := ih (fun y hy => ok y (by simp [hy]))
    unfold page mask at *
    rw [List.filter_cons, List.filter_cons, a, b, List.map_cons, m]
    simp [head, List.replicate_succ]

private theorem trailing (n : Nat) : gaps (List.replicate n true) = [] := by
  induction n with
  | zero => rfl
  | succ n ih => rw [List.replicate_succ, gaps, ih, bump]

private theorem stride (n : Nat) (rest : List Bool) :
    gaps (List.replicate n true ++ false :: rest) = n :: gaps rest := by
  induction n with
  | zero => rfl
  | succ n ih => rw [List.replicate_succ, List.cons_append, gaps, ih, bump]

/-- Every length-bounded charge vector gives a real interleaving,
with exactly the specified page contents and the same vector back. -/
theorem packed (top schema : List (K × V))
    (top_ok : On named false top) (schema_ok : On named true schema)
    (q : List Nat) (len : q.length = top.length) (fits : q.sum ≤ schema.length) :
    page named false (weave top schema q) = top ∧
    page named true (weave top schema q) = schema ∧
    gaps (mask named (weave top schema q)) = q := by
  induction top generalizing schema q with
  | nil =>
    have empty : q = [] := List.length_eq_zero_iff.mp len
    obtain ⟨a, b, m⟩ := schema_only named schema_ok
    rw [weave, empty, a, b, m, trailing]
    exact ⟨rfl, rfl, rfl⟩
  | cons x xs ih =>
    cases q with
    | nil => exact False.elim (Nat.succ_ne_zero _ len.symm)
    | cons n ns =>
      simp only [List.length_cons, Nat.succ.injEq] at len
      rw [List.sum_cons] at fits
      have head := top_ok x (by simp)
      have left : On named true (schema.take n) :=
        fun y hy => schema_ok y (List.mem_of_mem_take hy)
      have right : On named true (schema.drop n) :=
        fun y hy => schema_ok y (List.mem_of_mem_drop hy)
      obtain ⟨a, b, m⟩ := schema_only named left
      obtain ⟨ta, tb, tm⟩ := ih (schema.drop n) (fun y hy => top_ok y (by simp [hy])) right ns len
        (by rw [List.length_drop]; omega)
      have take : (schema.take n).length = n := by rw [List.length_take]; omega
      rw [take] at m
      rw [weave]
      refine ⟨?_, ?_, ?_⟩
      · unfold page at a ta ⊢
        rw [List.filter_append, a, List.nil_append, List.filter_cons, ta]
        simp [head]
      · unfold page at b tb ⊢
        rw [List.filter_append, b, List.filter_cons, tb]
        simp [head]
      · unfold mask at m tm ⊢
        rw [List.map_append, m, List.map_cons, head, stride, tm]

/-- Side information for a reader that already has these two pages.
Width counts available codewords. Arbitrary decoding work is allowed. -/
def Code {A : Type} (top schema : List (K × V)) (width : Nat) (observe : List (K × V) → A) : Prop :=
  ∃ (store : List (K × V) → Fin width) (read : Fin width → A),
    ∀ xs, page named false xs = top → page named true xs = schema → read (store xs) = observe xs

/-- If one order is admitted, restricting the code to admitted orders
does not shrink the required alphabet for any observation. -/
theorem valid_codes {xs : List (K × V)} {allow : K → Prop}
    (valid : Admitted allow xs) (width : Nat) {A : Type} (observe : List (K × V) → A) :
    (∃ (store : List (K × V) → Fin width) (read : Fin width → A),
      ∀ ys, Admitted allow ys → Same named xs ys → read (store ys) = observe ys) ↔
    Code named (page named false xs) (page named true xs) width observe := by
  constructor
  · rintro ⟨store, read, correct⟩
    refine ⟨store, read, ?_⟩
    intro ys top schema
    have same : Same named xs ys := by
      intro side
      cases side
      · exact top.symm
      · exact schema.symm
    exact correct ys (admission named valid same) same
  · rintro ⟨store, read, correct⟩
    exact ⟨store, read, fun ys _ same => correct ys (same false).symm (same true).symm⟩

private theorem lower (top schema : List (K × V))
    (top_ok : On named false top) (schema_ok : On named true schema) (width : Nat)
    (code : Code named top schema width (mask named)) :
    Charges.states top.length schema.length ≤ width := by
  obtain ⟨store, read, correct⟩ := code
  apply (Charges.length_codes _ _ _).2.mp
  refine ⟨fun q => store (weave top schema q), fun i n => ((gaps (read i)).drop n).sum, ?_⟩
  intro q len fits n
  obtain ⟨a, b, m⟩ := packed named top schema top_ok schema_ok q len fits
  change ((gaps (read (store (weave top schema q)))).drop n).sum = _
  rw [correct _ a b, m]

private theorem upper (top schema : List (K × V)) (width : Nat)
    (room : Charges.states top.length schema.length ≤ width) :
    Code named top schema width id := by
  have pos := Nat.lt_of_lt_of_le (Charges.states_positive _ _) room
  let slot (i : Nat) : Fin width := if h : i < width then ⟨i, h⟩ else ⟨0, pos⟩
  refine ⟨fun xs => slot (Charges.rank schema.length (gaps (mask named xs))),
    fun i => weave top schema (Charges.decode top.length schema.length i.val), ?_⟩
  intro xs top_eq schema_eq
  subst top schema
  obtain ⟨len, fits⟩ := shape named xs
  obtain ⟨bound, back⟩ := Charges.ranked _ _ _ len fits
  simp [slot, Nat.lt_of_lt_of_le bound room, back, recover]

/-- Observing just the source page of each slot forces as many
codewords as recovering the entire original list. The common bound
is the binomial coefficient by `Charges.binomial`. -/
theorem exact_codes (top schema : List (K × V))
    (top_ok : On named false top) (schema_ok : On named true schema) (width : Nat) :
    (Code named top schema width (mask named) ↔ Charges.states top.length schema.length ≤ width) ∧
    (Code named top schema width id ↔ Charges.states top.length schema.length ≤ width) := by
  have weaker : Code named top schema width id → Code named top schema width (mask named) := by
    rintro ⟨store, read, correct⟩
    exact ⟨store, fun i => mask named (read i),
      fun xs t s => congrArg (mask named) (correct xs t s)⟩
  have small := lower named top schema top_ok schema_ok width
  have large := upper named top schema width
  exact ⟨⟨small, fun h => weaker (large h)⟩, ⟨fun h => small (weaker h), large⟩⟩

theorem bit_budget (xs : List (K × V)) (bits : Nat) :
    Code named (page named false xs) (page named true xs) (2 ^ bits) id ↔
      Charges.states (page named false xs).length (page named true xs).length ≤ 2 ^ bits :=
  (exact_codes named _ _ (on_page named false xs) (on_page named true xs) _).2

/-- Two checkpoint orders with equal future behavior. A slot-origin
question separates them and one additional bit is necessary and enough. -/
theorem mixed :
    let a := [(false, 0), (true, 1)]
    let b := [(true, 1), (false, 0)]
    Future id a b ∧ mask id a ≠ mask id b ∧
      ¬ Code id (page id false a) (page id true a) 1 (mask id) ∧
      Code id (page id false a) (page id true a) 2 id := by
  intro a b
  refine ⟨(quotient id a b).mpr ?_, ?_, ?_, ?_⟩
  · intro side
    cases side <;> rfl
  · decide
  · rw [(exact_codes id _ _ (on_page id false a) (on_page id true a) _).1]
    change ¬Charges.states 1 1 ≤ 1
    simp [Charges.states]
  · rw [(exact_codes id _ _ (on_page id false a) (on_page id true a) _).2]
    change Charges.states 1 1 ≤ 2
    simp [Charges.states]

end RTDB.Recovery.RegisterPlacement
