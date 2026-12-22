import Init.Data.RArray
import Init.Data.Nat.Bitwise.Lemmas
import Init.Omega

/-!
A clausal refutation checker that the kernel evaluates by itself.

`bv_decide` ends in `verifyBVExpr`, which the kernel cannot reduce: its parser and its AIG builder recurse on
well-founded relations. It therefore asserts the compiled result as an axiom. This checker takes its place.

* A *stream* is a sequence of bits, `Nat → Bool`. One stream carries one word, one carry chain or one truth value.
* A *template* is one clause for each `j < count`. Its literals read bit `offset + step * j` of a stream.
* A clause is a pair of `Nat` masks, the variables it asserts and those it denies, so that one unit propagation is a
  few `Nat` bit operations, which the kernel computes on machine words.

`refute` takes streams for which every template holds, and a chain of reverse unit propagations to the empty clause.
-/
set_option autoImplicit false

namespace RTDB.Bits
open Lean (RArray)

abbrev Stream := Nat → Bool

structure Lit where
  sign : Bool
  stream : Nat
  offset : Nat
  step : Nat

structure Template where
  count : Nat
  lits : List Lit

/-- The variables a clause asserts and the variables it denies. -/
structure Clause where
  pos : Nat
  neg : Nat

/-- The clauses that a step propagates, in order: an earlier step's, or one instance of a template. -/
inductive Hints
  | done
  | step (index : Nat) (rest : Hints)
  | gate (template bit : Nat) (rest : Hints)

def Lit.bit (l : Lit) (j : Nat) : Nat := Nat.add l.offset (Nat.mul l.step j)

def Lit.Holds (V : RArray Stream) (j : Nat) (l : Lit) : Prop := V.get l.stream (l.bit j) = l.sign

def AnyHolds (V : RArray Stream) (j : Nat) : List Lit → Prop
  | [] => False
  | l :: ls => l.Holds V j ∨ AnyHolds V j ls

def Template.Holds (V : RArray Stream) (t : Template) : Prop := ∀ j, j < t.count → AnyHolds V j t.lits

def AllHold (V : RArray Stream) (T : RArray Template) : Prop :=
  RArray.rec (motive := fun _ => Prop) (fun t => t.Holds V) (fun _ _ _ a b => a ∧ b) T

theorem AllHold.get {V : RArray Stream} {T : RArray Template} (h : AllHold V T) (i : Nat) : (T.get i).Holds V := by
  induction T with
  | leaf t => exact h
  | branch p l r hl hr =>
    show Template.Holds V (Bool.rec (l.get i) (r.get i) (Nat.ble p i))
    cases Nat.ble p i
    · exact hl h.1
    · exact hr h.2

/-! ## Variables -/

def place (width : Nat) (l : Lit) (j : Nat) : Nat := Nat.add (Nat.mul (l.bit j) width) l.stream

def value (width : Nat) (V : RArray Stream) (v : Nat) : Bool := V.get (v % width) (v / width)

theorem value_place {width : Nat} (V : RArray Stream) {l : Lit} (h : l.stream < width) (j : Nat) :
    value width V (place width l j) = V.get l.stream (l.bit j) := by
  have hm : place width l j % width = l.stream := by
    show (l.bit j * width + l.stream) % width = l.stream
    rw [Nat.mul_add_mod_self_right, Nat.mod_eq_of_lt h]
  have hd : place width l j / width = l.bit j := by
    show (l.bit j * width + l.stream) / width = l.bit j
    rw [Nat.mul_comm, Nat.mul_add_div (by omega), Nat.div_eq_of_lt h, Nat.add_zero]
  rw [value, hm, hd]

def Clause.Holds (val : Nat → Bool) (c : Clause) : Prop :=
  ∃ v, (c.pos.testBit v = true ∧ val v = true) ∨ (c.neg.testBit v = true ∧ val v = false)

noncomputable def instantiate (width j : Nat) (ls : List Lit) : Clause :=
  List.rec ⟨0, 0⟩ (fun l _ c =>
    let m := Nat.pow 2 (place width l j)
    Bool.rec ⟨c.pos, Nat.lor c.neg m⟩ ⟨Nat.lor c.pos m, c.neg⟩ l.sign) ls

noncomputable def streamsBelow (width : Nat) (ls : List Lit) : Bool :=
  List.rec true (fun l _ ok => Bool.rec false ok (Nat.ble (Nat.succ l.stream) width)) ls

theorem instantiate_holds {width : Nat} {V : RArray Stream} {j : Nat} {ls : List Lit}
    (below : streamsBelow width ls = true) (h : AnyHolds V j ls) :
    (instantiate width j ls).Holds (value width V) := by
  induction ls with
  | nil => exact h.elim
  | cons l ls ih =>
    have hb : l.stream < width ∧ streamsBelow width ls = true := by
      change Bool.rec false (streamsBelow width ls) (Nat.ble (Nat.succ l.stream) width) = true at below
      cases hw : Nat.ble (Nat.succ l.stream) width with
      | false => rw [hw] at below; cases below
      | true => rw [hw] at below; exact ⟨Nat.le_of_ble_eq_true hw, below⟩
    show Clause.Holds _ (Bool.rec
      ⟨(instantiate width j ls).pos, (instantiate width j ls).neg ||| 2 ^ place width l j⟩
      ⟨(instantiate width j ls).pos ||| 2 ^ place width l j, (instantiate width j ls).neg⟩ l.sign)
    rcases h with h | h
    · refine ⟨place width l j, ?_⟩
      have hv := value_place V hb.1 j
      rw [show V.get l.stream (l.bit j) = l.sign from h] at hv
      cases hs : l.sign <;> rw [hs] at hv <;> simp [hv, Nat.testBit_or, Nat.testBit_two_pow_self]
    · obtain ⟨v, hv⟩ := ih hb.2 h
      refine ⟨v, ?_⟩
      cases l.sign <;> rcases hv with ⟨a, b⟩ | ⟨a, b⟩ <;> simp [a, b, Nat.testBit_or]

/-! ## Unit propagation -/

/-- An assignment as two masks: every variable of `t` is true and every variable of `f` is false. -/
def Agrees (val : Nat → Bool) (t f : Nat) : Prop :=
  (∀ v, t.testBit v = true → val v = true) ∧ (∀ v, f.testBit v = true → val v = false)

/-- The variables of `c` that `m` leaves open. -/
def without (c m : Nat) : Nat := Nat.xor c (Nat.land c m)

theorem testBit_without (c m v : Nat) : (without c m).testBit v = (c.testBit v && !m.testBit v) := by
  show (c ^^^ (c &&& m)).testBit v = _
  rw [Nat.testBit_xor, Nat.testBit_and]
  cases c.testBit v <;> cases m.testBit v <;> rfl

def single (m : Nat) : Bool := Nat.beq m (Nat.pow 2 (Nat.log2 m))

theorem eq_of_single {m v w : Nat} (h : single m = true) (hv : m.testBit v = true) (hw : m.testBit w = true) :
    v = w := by
  have e : m = 2 ^ m.log2 := Nat.eq_of_beq_eq_true h
  rw [e, Nat.testBit_two_pow] at hv hw
  have hv := of_decide_eq_true hv
  have hw := of_decide_eq_true hw
  omega

/-- Propagate one clause, then go on with the assignment it forces. A clause with nothing open is the conflict. -/
noncomputable def propagate (c : Clause) (t f : Nat) (next : Nat → Nat → Bool) : Bool :=
  let p := without c.pos f
  let n := without c.neg t
  Bool.rec
    (Bool.rec false (Bool.rec false (next (Nat.lor t p) f) (single p)) (Nat.beq n 0))
    (Bool.rec (Bool.rec false (next t (Nat.lor f n)) (single n)) true (Nat.beq n 0))
    (Nat.beq p 0)

theorem propagate_sound {val : Nat → Bool} {c : Clause} {t f : Nat} {next : Nat → Nat → Bool}
    (hc : c.Holds val) (ha : Agrees val t f) (hn : ∀ t f, Agrees val t f → next t f = true → False)
    (h : propagate c t f next = true) : False := by
  have split : (∃ v, (without c.pos f).testBit v = true ∧ val v = true) ∨
      (∃ v, (without c.neg t).testBit v = true ∧ val v = false) := by
    obtain ⟨v, ⟨a, b⟩ | ⟨a, b⟩⟩ := hc
    · refine .inl ⟨v, ?_, b⟩
      rw [testBit_without, a]
      cases hf : f.testBit v with
      | false => rfl
      | true => rw [ha.2 v hf] at b; cases b
    · refine .inr ⟨v, ?_, b⟩
      rw [testBit_without, a]
      cases hf : t.testBit v with
      | false => rfl
      | true => rw [ha.1 v hf] at b; cases b
  unfold propagate at h
  dsimp only at h
  cases hp : Nat.beq (without c.pos f) 0 with
  | true =>
    have p0 := Nat.eq_of_beq_eq_true hp
    rcases split with ⟨v, hv, _⟩ | ⟨v, hv, bv⟩
    · rw [p0, Nat.zero_testBit] at hv; cases hv
    cases hq : Nat.beq (without c.neg t) 0 with
    | true => rw [Nat.eq_of_beq_eq_true hq, Nat.zero_testBit] at hv; cases hv
    | false =>
      cases hs : single (without c.neg t) with
      | false => simp only [hp, hq, hs] at h; cases h
      | true =>
        simp only [hp, hq, hs] at h
        refine hn _ _ ⟨ha.1, fun w hw => ?_⟩ h
        have hw : (f ||| without c.neg t).testBit w = true := hw
        rw [Nat.testBit_or, Bool.or_eq_true] at hw
        exact hw.elim (ha.2 w) fun hw => eq_of_single hs hv hw ▸ bv
  | false =>
    cases hq : Nat.beq (without c.neg t) 0 with
    | false => simp only [hp, hq] at h; cases h
    | true =>
      have n0 := Nat.eq_of_beq_eq_true hq
      rcases split with ⟨v, hv, bv⟩ | ⟨v, hv, _⟩
      · cases hs : single (without c.pos f) with
        | false => simp only [hp, hq, hs] at h; cases h
        | true =>
          simp only [hp, hq, hs] at h
          refine hn _ _ ⟨fun w hw => ?_, ha.2⟩ h
          have hw : (t ||| without c.pos f).testBit w = true := hw
          rw [Nat.testBit_or, Bool.or_eq_true] at hw
          exact hw.elim (ha.1 w) fun hw => eq_of_single hs hv hw ▸ bv
      · rw [n0, Nat.zero_testBit] at hv; cases hv

/-- Whether the hints, propagated in order from an assignment, reach a conflict. Step `i` reads only earlier steps. -/
noncomputable def conflict (width : Nat) (T : RArray Template) (C : RArray Clause) (i : Nat) (hs : Hints) :
    Nat → Nat → Bool :=
  Hints.rec (fun _ _ => false)
    (fun k _ next t f => Bool.rec false (propagate (C.get k) t f next) (Nat.ble (Nat.succ k) i))
    (fun g j _ next t f => Bool.rec false (propagate (instantiate width j (T.get g).lits) t f next)
      (Nat.ble (Nat.succ j) (T.get g).count))
    hs

noncomputable def allBelow (width : Nat) (T : RArray Template) : Bool :=
  RArray.rec (fun t => streamsBelow width t.lits) (fun _ _ _ a b => Bool.rec false b a) T

theorem allBelow_get {width : Nat} {T : RArray Template} (h : allBelow width T = true) (i : Nat) :
    streamsBelow width (T.get i).lits = true := by
  induction T with
  | leaf t => exact h
  | branch p l r hl hr =>
    change Bool.rec false (allBelow width r) (allBelow width l) = true at h
    show streamsBelow width (Template.lits (Bool.rec (l.get i) (r.get i) (Nat.ble p i))) = true
    cases ha : allBelow width l with
    | false => rw [ha] at h; cases h
    | true =>
      rw [ha] at h
      cases Nat.ble p i
      · exact hl ha
      · exact hr h

theorem conflict_sound {width : Nat} {V : RArray Stream} {T : RArray Template} {C : RArray Clause} {i : Nat}
    (hT : AllHold V T) (hw : allBelow width T = true) (hC : ∀ k, k < i → (C.get k).Holds (value width V))
    (hs : Hints) (t f : Nat) (ha : Agrees (value width V) t f) (h : conflict width T C i hs t f = true) : False := by
  induction hs generalizing t f with
  | done => cases h
  | step k rest ih =>
    change Bool.rec false (propagate (C.get k) t f (conflict width T C i rest)) (Nat.ble (Nat.succ k) i) = true at h
    cases hk : Nat.ble (Nat.succ k) i with
    | false => rw [hk] at h; cases h
    | true => rw [hk] at h; exact propagate_sound (hC k (Nat.le_of_ble_eq_true hk)) ha ih h
  | gate g j rest ih =>
    change Bool.rec false (propagate (instantiate width j (T.get g).lits) t f (conflict width T C i rest))
      (Nat.ble (Nat.succ j) (T.get g).count) = true at h
    cases hj : Nat.ble (Nat.succ j) (T.get g).count with
    | false => rw [hj] at h; cases h
    | true =>
      rw [hj] at h
      exact propagate_sound
        (instantiate_holds (allBelow_get hw g) (hT.get g j (Nat.le_of_ble_eq_true hj))) ha ih h

/-- Every step's clause follows: denying it leads the step's hints to a conflict. -/
noncomputable def steps (width : Nat) (T : RArray Template) (C : RArray Clause) (hs : List Hints) : Nat → Bool :=
  List.rec (fun _ => true)
    (fun h _ rest i => Bool.rec false (rest (Nat.succ i)) (conflict width T C i h (C.get i).neg (C.get i).pos)) hs

theorem steps_sound {width : Nat} {V : RArray Stream} {T : RArray Template} {C : RArray Clause}
    (hT : AllHold V T) (hw : allBelow width T = true) (hs : List Hints) (i : Nat)
    (hC : ∀ k, k < i → (C.get k).Holds (value width V)) (h : steps width T C hs i = true) :
    ∀ k, k < i + hs.length → (C.get k).Holds (value width V) := by
  induction hs generalizing i with
  | nil => exact hC
  | cons s hs ih =>
    change Bool.rec false (steps width T C hs (Nat.succ i))
      (conflict width T C i s (C.get i).neg (C.get i).pos) = true at h
    cases hc : conflict width T C i s (C.get i).neg (C.get i).pos with
    | false => rw [hc] at h; cases h
    | true =>
      rw [hc] at h
      have here : (C.get i).Holds (value width V) := by
        refine Classical.byContradiction fun no => ?_
        refine conflict_sound hT hw hC s _ _ ⟨fun v hv => ?_, fun v hv => ?_⟩ hc
        · cases hb : value width V v with
          | true => rfl
          | false => exact (no ⟨v, .inr ⟨hv, hb⟩⟩).elim
        · cases hb : value width V v with
          | false => rfl
          | true => exact (no ⟨v, .inl ⟨hv, hb⟩⟩).elim
      have := ih (i + 1) (fun k hk => by
        rcases Nat.lt_succ_iff_lt_or_eq.mp hk with hk | rfl
        · exact hC k hk
        · exact here) h
      simpa [Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using this

/-- What the kernel evaluates: the templates name streams below `width`, every step follows, and step `last` is the
empty clause. -/
noncomputable def refutes (width last : Nat) (T : RArray Template) (C : RArray Clause) (hs : List Hints) : Bool :=
  Bool.rec false (Bool.rec false (Bool.rec false (Bool.rec false (steps width T C hs 0)
    (Nat.beq (C.get last).pos 0)) (Nat.beq (C.get last).neg 0)) (Nat.ble (Nat.succ last) (List.length hs)))
    (allBelow width T)

theorem refute {width last : Nat} {V : RArray Stream} {T : RArray Template} {C : RArray Clause} {hs : List Hints}
    (hT : AllHold V T) (h : refutes width last T C hs = true) : False := by
  unfold refutes at h
  cases hw : allBelow width T with
  | false => rw [hw] at h; cases h
  | true =>
  cases hl : Nat.ble (Nat.succ last) (List.length hs) with
  | false => simp only [hw, hl] at h; cases h
  | true =>
  cases hn : Nat.beq (C.get last).neg 0 with
  | false => simp only [hw, hl, hn] at h; cases h
  | true =>
  cases hp : Nat.beq (C.get last).pos 0 with
  | false => simp only [hw, hl, hn, hp] at h; cases h
  | true =>
  simp only [hw, hl, hn, hp] at h
  obtain ⟨v, hv⟩ := steps_sound hT hw hs 0 (fun _ hk => absurd hk (Nat.not_lt_zero _)) h last
    (by have := Nat.le_of_ble_eq_true hl; omega)
  rw [Nat.eq_of_beq_eq_true hn, Nat.eq_of_beq_eq_true hp, Nat.zero_testBit] at hv
  exact hv.elim (nomatch ·.1) (nomatch ·.1)

end RTDB.Bits
