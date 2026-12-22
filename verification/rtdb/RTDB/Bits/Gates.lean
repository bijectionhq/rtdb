import RTDB.Bits.Refute
import Std.Tactic.BVDecide.Bitblast.BVExpr.Basic

/-!
The templates of each bit-vector operation, and why they hold.

Each lemma reads its operands and its result as streams and states one bit equation for all positions at once, so an
operation costs a few templates at any width. An adder adds its carry chain as a stream, a comparison its borrow
chain, and an equality the stream that says how far two words agree.
-/
set_option autoImplicit false

namespace RTDB.Bits
open Lean (RArray)

/-- Stream `s` carries the bits of `x`, and `false` above them. -/
def Reads {w : Nat} (V : RArray Stream) (s : Nat) (x : BitVec w) : Prop := ∀ i, V.get s i = x.getLsbD i

/-- Stream `s` carries one truth value. -/
def Says (V : RArray Stream) (s : Nat) (b : Bool) : Prop := ∀ i, V.get s i = b

def Each (V : RArray Stream) : List Template → Prop
  | [] => True
  | t :: ts => t.Holds V ∧ Each V ts

/-- Bit `offset + step * j` of a stream. -/
structure Ref where
  stream : Nat
  offset : Nat
  step : Nat

def Ref.lit (r : Ref) (sign : Bool) : Lit := ⟨sign, r.stream, r.offset, r.step⟩

def Ref.read (r : Ref) (V : RArray Stream) (j : Nat) : Bool := V.get r.stream (Nat.add r.offset (Nat.mul r.step j))

theorem Ref.read_step (V : RArray Stream) (s o j : Nat) : Ref.read ⟨s, o, 1⟩ V j = V.get s (o + j) := by
  show V.get s (o + 1 * j) = _
  rw [Nat.one_mul]

theorem Ref.read_bit (V : RArray Stream) (s o j : Nat) : Ref.read ⟨s, o, 0⟩ V j = V.get s o := by
  show V.get s (o + 0 * j) = _
  rw [Nat.zero_mul, Nat.add_zero]

/-! ## Templates of one bit equation -/

def always (n : Nat) (o : Ref) (sign : Bool) : List Template := [⟨n, [o.lit sign]⟩]

theorem always_each {V : RArray Stream} {n : Nat} {o : Ref} {sign : Bool} (h : ∀ j, j < n → o.read V j = sign) :
    Each V (always n o sign) :=
  ⟨fun j hj => .inl (h j hj), trivial⟩

def copies (n : Nat) (o a : Ref) (sign : Bool) : List Template :=
  [⟨n, [o.lit false, a.lit sign]⟩, ⟨n, [o.lit true, a.lit (!sign)]⟩]

theorem copies_each {V : RArray Stream} {n : Nat} {o a : Ref} {sign : Bool}
    (h : ∀ j, j < n → o.read V j = (a.read V j == sign)) : Each V (copies n o a sign) :=
  ⟨fun j hj => (by decide : ∀ s o a : Bool, o = (a == s) → o = false ∨ a = s ∨ False) _ _ _ (h j hj),
    fun j hj => (by decide : ∀ s o a : Bool, o = (a == s) → o = true ∨ a = (!s) ∨ False) _ _ _ (h j hj), trivial⟩

/-- `o = (a == sign && b == sign) == sign`: conjunction for `true`, disjunction for `false`. -/
def both (n : Nat) (o a b : Ref) (sign : Bool) : List Template :=
  [⟨n, [o.lit (!sign), a.lit sign]⟩, ⟨n, [o.lit (!sign), b.lit sign]⟩,
    ⟨n, [o.lit sign, a.lit (!sign), b.lit (!sign)]⟩]

theorem both_each {V : RArray Stream} {n : Nat} {o a b : Ref} {sign : Bool}
    (h : ∀ j, j < n → o.read V j = ((a.read V j == sign && b.read V j == sign) == sign)) :
    Each V (both n o a b sign) :=
  ⟨fun j hj => (by decide : ∀ s o a b : Bool, o = ((a == s && b == s) == s) → o = (!s) ∨ a = s ∨ False)
      _ _ _ _ (h j hj),
    fun j hj => (by decide : ∀ s o a b : Bool, o = ((a == s && b == s) == s) → o = (!s) ∨ b = s ∨ False)
      _ _ _ _ (h j hj),
    fun j hj => (by decide : ∀ s o a b : Bool, o = ((a == s && b == s) == s) → o = s ∨ a = (!s) ∨ b = (!s) ∨ False)
      _ _ _ _ (h j hj), trivial⟩

/-- `o = ((a ^^ b) == sign)`. -/
def differs (n : Nat) (o a b : Ref) (sign : Bool) : List Template :=
  [⟨n, [o.lit (!sign), a.lit true, b.lit true]⟩, ⟨n, [o.lit (!sign), a.lit false, b.lit false]⟩,
    ⟨n, [o.lit sign, a.lit true, b.lit false]⟩, ⟨n, [o.lit sign, a.lit false, b.lit true]⟩]

theorem differs_each {V : RArray Stream} {n : Nat} {o a b : Ref} {sign : Bool}
    (h : ∀ j, j < n → o.read V j = ((a.read V j ^^ b.read V j) == sign)) : Each V (differs n o a b sign) :=
  ⟨fun j hj => (by decide : ∀ s o a b : Bool, o = ((a ^^ b) == s) → o = (!s) ∨ a = true ∨ b = true ∨ False)
      _ _ _ _ (h j hj),
    fun j hj => (by decide : ∀ s o a b : Bool, o = ((a ^^ b) == s) → o = (!s) ∨ a = false ∨ b = false ∨ False)
      _ _ _ _ (h j hj),
    fun j hj => (by decide : ∀ s o a b : Bool, o = ((a ^^ b) == s) → o = s ∨ a = true ∨ b = false ∨ False)
      _ _ _ _ (h j hj),
    fun j hj => (by decide : ∀ s o a b : Bool, o = ((a ^^ b) == s) → o = s ∨ a = false ∨ b = true ∨ False)
      _ _ _ _ (h j hj), trivial⟩

/-- `o = a ^^ b ^^ c`. -/
def sum (n : Nat) (o a b c : Ref) : List Template :=
  [⟨n, [o.lit false, a.lit true, b.lit true, c.lit true]⟩, ⟨n, [o.lit false, a.lit true, b.lit false, c.lit false]⟩,
    ⟨n, [o.lit false, a.lit false, b.lit true, c.lit false]⟩, ⟨n, [o.lit false, a.lit false, b.lit false, c.lit true]⟩,
    ⟨n, [o.lit true, a.lit false, b.lit true, c.lit true]⟩, ⟨n, [o.lit true, a.lit true, b.lit false, c.lit true]⟩,
    ⟨n, [o.lit true, a.lit true, b.lit true, c.lit false]⟩, ⟨n, [o.lit true, a.lit false, b.lit false, c.lit false]⟩]

theorem sum_each {V : RArray Stream} {n : Nat} {o a b c : Ref}
    (h : ∀ j, j < n → o.read V j = (a.read V j ^^ (b.read V j ^^ c.read V j))) : Each V (sum n o a b c) := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, trivial⟩ <;> intro j hj <;> have h := h j hj <;>
    simp only [AnyHolds, Lit.Holds, Lit.bit, Ref.lit] <;> simp only [Ref.read] at h <;> rw [h] <;>
    generalize V.get a.stream _ = x <;> generalize V.get b.stream _ = y <;> generalize V.get c.stream _ = z <;>
    revert x y z <;> decide

/-- `o` is the majority of `a`, of `b == sign` and of `c`. -/
def majority (n : Nat) (o a b c : Ref) (sign : Bool) : List Template :=
  [⟨n, [o.lit false, a.lit true, b.lit sign]⟩, ⟨n, [o.lit false, a.lit true, c.lit true]⟩,
    ⟨n, [o.lit false, b.lit sign, c.lit true]⟩, ⟨n, [o.lit true, a.lit false, b.lit (!sign)]⟩,
    ⟨n, [o.lit true, a.lit false, c.lit false]⟩, ⟨n, [o.lit true, b.lit (!sign), c.lit false]⟩]

theorem majority_each {V : RArray Stream} {n : Nat} {o a b c : Ref} {sign : Bool}
    (e : ∀ j, j < n → o.read V j = Bool.atLeastTwo (a.read V j) (b.read V j == sign) (c.read V j)) :
    Each V (majority n o a b c sign) := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, trivial⟩ <;> intro j hj <;> have h := e j hj <;> clear e hj <;>
    simp only [AnyHolds, Lit.Holds, Lit.bit, Ref.lit] <;> simp only [Ref.read] at h <;> rw [h] <;>
    generalize V.get a.stream _ = x <;> generalize V.get b.stream _ = y <;> generalize V.get c.stream _ = z <;>
    clear h <;> revert sign x y z <;> decide

/-- `o = if c then a else b`. -/
def chosen (n : Nat) (o c a b : Ref) : List Template :=
  [⟨n, [o.lit false, c.lit false, a.lit true]⟩, ⟨n, [o.lit true, c.lit false, a.lit false]⟩,
    ⟨n, [o.lit false, c.lit true, b.lit true]⟩, ⟨n, [o.lit true, c.lit true, b.lit false]⟩]

theorem chosen_each {V : RArray Stream} {n : Nat} {o c a b : Ref}
    (h : ∀ j, j < n → o.read V j = bif c.read V j then a.read V j else b.read V j) : Each V (chosen n o c a b) := by
  refine ⟨?_, ?_, ?_, ?_, trivial⟩ <;> intro j hj <;> have h := h j hj <;>
    simp only [AnyHolds, Lit.Holds, Lit.bit, Ref.lit] <;> simp only [Ref.read] at h <;> rw [h] <;>
    generalize V.get a.stream _ = x <;> generalize V.get b.stream _ = y <;> generalize V.get c.stream _ = z <;>
    revert x y z <;> decide

/-- `o = (e && a == b)`. -/
def agrees (n : Nat) (o e a b : Ref) : List Template :=
  [⟨n, [o.lit false, e.lit true]⟩, ⟨n, [o.lit false, a.lit true, b.lit false]⟩,
    ⟨n, [o.lit false, a.lit false, b.lit true]⟩, ⟨n, [o.lit true, e.lit false, a.lit true, b.lit true]⟩,
    ⟨n, [o.lit true, e.lit false, a.lit false, b.lit false]⟩]

theorem agrees_each {V : RArray Stream} {n : Nat} {o e a b : Ref}
    (h : ∀ j, j < n → o.read V j = (e.read V j && a.read V j == b.read V j)) : Each V (agrees n o e a b) := by
  refine ⟨?_, ?_, ?_, ?_, ?_, trivial⟩ <;> intro j hj <;> have h := h j hj <;>
    simp only [AnyHolds, Lit.Holds, Lit.bit, Ref.lit] <;> simp only [Ref.read] at h <;> rw [h] <;>
    generalize V.get a.stream _ = x <;> generalize V.get b.stream _ = y <;> generalize V.get e.stream _ = z <;>
    revert x y z <;> decide

/-! ## Bitwise operations -/

section Words
variable {V : RArray Stream} {w o a b c : Nat}

theorem not_each {x : BitVec w} (ho : Reads V o (~~~x)) (ha : Reads V a x) :
    Each V (copies w ⟨o, 0, 1⟩ ⟨a, 0, 1⟩ false) :=
  copies_each fun j hj => by simp [Ref.read_step, ho _, ha _, hj]

theorem and_each {x y : BitVec w} (ho : Reads V o (x &&& y)) (ha : Reads V a x) (hb : Reads V b y) :
    Each V (both w ⟨o, 0, 1⟩ ⟨a, 0, 1⟩ ⟨b, 0, 1⟩ true) :=
  both_each fun j _ => by simp [Ref.read_step, ho _, ha _, hb _]

theorem or_each {x y : BitVec w} (ho : Reads V o (x ||| y)) (ha : Reads V a x) (hb : Reads V b y) :
    Each V (both w ⟨o, 0, 1⟩ ⟨a, 0, 1⟩ ⟨b, 0, 1⟩ false) :=
  both_each fun j _ => by
    simp only [Ref.read_step, ho _, ha _, hb _, BitVec.getLsbD_or]
    cases x.getLsbD (0 + j) <;> cases y.getLsbD (0 + j) <;> rfl

theorem xor_each {x y : BitVec w} (ho : Reads V o (x ^^^ y)) (ha : Reads V a x) (hb : Reads V b y) :
    Each V (differs w ⟨o, 0, 1⟩ ⟨a, 0, 1⟩ ⟨b, 0, 1⟩ true) :=
  differs_each fun j _ => by simp [Ref.read_step, ho _, ha _, hb _]

/-! ## Constants, by runs of equal bits -/

noncomputable def isRun (v off m : Nat) (sign : Bool) : Bool :=
  Nat.beq (Nat.mod (Nat.shiftRight v off) (Nat.pow 2 m)) (Bool.rec 0 (Nat.sub (Nat.pow 2 m) 1) sign)

theorem run_each {x : BitVec w} {off m : Nat} {sign : Bool} (ho : Reads V o x)
    (h : isRun x.toNat off m sign = true) : Each V (always m ⟨o, off, 1⟩ sign) :=
  always_each fun j hj => by
    rw [Ref.read_step, ho, BitVec.getLsbD]
    have e : x.toNat >>> off % 2 ^ m = Bool.rec 0 (2 ^ m - 1) sign := Nat.eq_of_beq_eq_true h
    have t := congrArg (·.testBit j) e
    simp only [Nat.testBit_mod_two_pow, hj, decide_true, Bool.true_and, Nat.testBit_shiftRight] at t
    rw [t]
    cases sign
    · exact Nat.zero_testBit j
    · show (2 ^ m - 1).testBit j = true
      rw [Nat.testBit_two_pow_sub_one]
      exact decide_eq_true hj

/-! ## Moves -/

theorem shiftLeft_zeros {n : Nat} {x : BitVec w} {y : BitVec n} {k z : Nat} (ho : Reads V o (x <<< y))
    (hk : y.toNat = k) (hz : Nat.ble z k = true) : Each V (always z ⟨o, 0, 1⟩ false) :=
  always_each fun j hj => by
    have := Nat.le_of_ble_eq_true hz
    simp only [Ref.read_step, ho _, BitVec.getLsbD_shiftLeft', hk, Nat.zero_add]
    simp [show j < k by omega]

theorem shiftLeft_each {n : Nat} {x : BitVec w} {y : BitVec n} {k m : Nat} (ho : Reads V o (x <<< y))
    (ha : Reads V a x) (hk : y.toNat = k) (hm : Nat.ble (k + m) w = true) :
    Each V (copies m ⟨o, k, 1⟩ ⟨a, 0, 1⟩ true) :=
  copies_each fun j hj => by
    have := Nat.le_of_ble_eq_true hm
    simp only [Ref.read_step, ho _, ha _, BitVec.getLsbD_shiftLeft', hk, Nat.zero_add]
    simp [show k + j < w by omega]

theorem shiftRight_each {n : Nat} {x : BitVec w} {y : BitVec n} {k m : Nat} (ho : Reads V o (x >>> y))
    (ha : Reads V a x) (hk : y.toNat = k) : Each V (copies m ⟨o, 0, 1⟩ ⟨a, k, 1⟩ true) :=
  copies_each fun j _ => by
    simp only [Ref.read_step, ho _, ha _, BitVec.ushiftRight_eq', hk, BitVec.getLsbD_ushiftRight, Nat.zero_add]
    simp

theorem shiftRight_zeros {n : Nat} {x : BitVec w} {y : BitVec n} {k s m : Nat} (ho : Reads V o (x >>> y))
    (hk : y.toNat = k) (hs : Nat.ble w (k + s) = true) : Each V (always m ⟨o, s, 1⟩ false) :=
  always_each fun j _ => by
    have := Nat.le_of_ble_eq_true hs
    simp only [Ref.read_step, ho _, BitVec.ushiftRight_eq', hk, BitVec.getLsbD_ushiftRight]
    exact BitVec.getLsbD_of_ge _ _ (by omega)

theorem sshiftRight_each {x : BitVec w} {k m : Nat} (ho : Reads V o (x.sshiftRight k)) (ha : Reads V a x)
    (hm : Nat.ble (k + m) w = true) : Each V (copies m ⟨o, 0, 1⟩ ⟨a, k, 1⟩ true) :=
  copies_each fun j hj => by
    have := Nat.le_of_ble_eq_true hm
    simp only [Ref.read_step, ho _, ha _, BitVec.getLsbD_sshiftRight, Nat.zero_add]
    simp [show ¬ w ≤ j by omega, show k + j < w by omega]

theorem sshiftRight_signs {x : BitVec w} {k s m : Nat} (ho : Reads V o (x.sshiftRight k)) (ha : Reads V a x)
    (hs : Nat.ble w (k + s) = true) (hm : Nat.ble (s + m) w = true) :
    Each V (copies m ⟨o, s, 1⟩ ⟨a, Nat.sub w 1, 0⟩ true) :=
  copies_each fun j hj => by
    have := Nat.le_of_ble_eq_true hs
    have := Nat.le_of_ble_eq_true hm
    simp only [Ref.read_step, Ref.read_bit, ho _, ha _, BitVec.getLsbD_sshiftRight]
    simp only [show ¬ w ≤ s + j by omega, show ¬ k + (s + j) < w by omega, decide_false, Bool.not_false,
      Bool.true_and, ite_false, beq_true, BitVec.msb_eq_getLsbD_last]
    rfl

theorem extract_each {l s m : Nat} {x : BitVec w} (ho : Reads V o (x.extractLsb' s l)) (ha : Reads V a x)
    (hm : Nat.ble m l = true) : Each V (copies m ⟨o, 0, 1⟩ ⟨a, s, 1⟩ true) :=
  copies_each fun j hj => by
    have := Nat.le_of_ble_eq_true hm
    simp only [Ref.read_step, ho _, ha _, BitVec.getLsbD_extractLsb', Nat.zero_add]
    simp [show j < l by omega]

theorem extract_zeros {l s k m : Nat} {x : BitVec w} (ho : Reads V o (x.extractLsb' s l))
    (hk : Nat.ble w (s + k) = true) : Each V (always m ⟨o, k, 1⟩ false) :=
  always_each fun j _ => by
    have := Nat.le_of_ble_eq_true hk
    simp only [Ref.read_step, ho _, BitVec.getLsbD_extractLsb']
    rw [BitVec.getLsbD_of_ge x _ (by omega), Bool.and_false]

theorem append_low {l r : Nat} {x : BitVec l} {y : BitVec r} (ho : Reads V o (x ++ y)) (hb : Reads V b y) :
    Each V (copies r ⟨o, 0, 1⟩ ⟨b, 0, 1⟩ true) :=
  copies_each fun j hj => by
    simp only [Ref.read_step, ho _, hb _, BitVec.getLsbD_append, Nat.zero_add]
    simp [hj]

theorem append_high {l r : Nat} {x : BitVec l} {y : BitVec r} (ho : Reads V o (x ++ y)) (ha : Reads V a x) :
    Each V (copies l ⟨o, r, 1⟩ ⟨a, 0, 1⟩ true) :=
  copies_each fun j _ => by
    simp only [Ref.read_step, ho _, ha _, BitVec.getLsbD_append, Nat.zero_add]
    simp [show ¬ r + j < r by omega]

theorem replicate_each {n k s : Nat} {x : BitVec w} (ho : Reads V o (x.replicate n)) (ha : Reads V a x)
    (hs : w * k = s) (hk : Nat.ble (Nat.succ k) n = true) : Each V (copies w ⟨o, s, 1⟩ ⟨a, 0, 1⟩ true) :=
  copies_each fun j hj => by
    subst hs
    have h : w * (k + 1) ≤ w * n := Nat.mul_le_mul_left w (Nat.le_of_ble_eq_true hk)
    rw [Nat.mul_add, Nat.mul_one] at h
    simp only [Ref.read_step, ho _, ha _, BitVec.getLsbD_replicate, Nat.zero_add]
    rw [Nat.mul_add_mod, Nat.mod_eq_of_lt hj]
    simp [show w * k + j < w * n by omega]

/-! ## Addition and comparison -/

theorem carry_start {x y : BitVec w} {start : Bool} (hc : ∀ i, V.get c i = BitVec.carry i x y start) :
    Each V (always 1 ⟨c, 0, 1⟩ start) :=
  always_each fun j hj => by
    obtain rfl : j = 0 := by omega
    rw [Ref.read_step, hc, BitVec.carry_zero]

theorem carry_each {x y : BitVec w} {start : Bool} (hc : ∀ i, V.get c i = BitVec.carry i x y start)
    (ha : Reads V a x) (hb : Reads V b y) : Each V (majority w ⟨c, 1, 1⟩ ⟨a, 0, 1⟩ ⟨b, 0, 1⟩ ⟨c, 0, 1⟩ true) :=
  majority_each fun j _ => by
    simp only [Ref.read_step, Nat.add_comm 1 j, hc _, ha _, hb _, BitVec.carry_succ, Nat.zero_add, beq_true]

theorem borrow_each {x y : BitVec w} {start : Bool} (hc : ∀ i, V.get c i = BitVec.carry i x (~~~y) start)
    (ha : Reads V a x) (hb : Reads V b y) : Each V (majority w ⟨c, 1, 1⟩ ⟨a, 0, 1⟩ ⟨b, 0, 1⟩ ⟨c, 0, 1⟩ false) :=
  majority_each fun j hj => by
    simp only [Ref.read_step, Nat.add_comm 1 j, hc _, ha _, hb _, BitVec.carry_succ, Nat.zero_add, beq_false,
      BitVec.getLsbD_not, hj, decide_true, Bool.true_and]

theorem add_each {x y : BitVec w} (ho : Reads V o (x + y)) (ha : Reads V a x) (hb : Reads V b y)
    (hc : ∀ i, V.get c i = BitVec.carry i x y false) :
    Each V (sum w ⟨o, 0, 1⟩ ⟨a, 0, 1⟩ ⟨b, 0, 1⟩ ⟨c, 0, 1⟩) :=
  sum_each fun j hj => by
    simp only [Ref.read_step, ho _, ha _, hb _, hc _, Nat.zero_add, BitVec.getLsbD_add hj]

theorem ult_each {x y : BitVec w} (ho : Says V o (x.ult y)) (hc : ∀ i, V.get c i = BitVec.carry i x (~~~y) true) :
    Each V (copies 1 ⟨o, 0, 1⟩ ⟨c, w, 1⟩ false) :=
  copies_each fun j hj => by
    obtain rfl : j = 0 := by omega
    simp only [Ref.read_step, ho _, hc _, Nat.add_zero, BitVec.ult_eq_not_carry, beq_false]

/-- Whether two words agree on their first `i` bits. -/
def agreeing (x y : BitVec w) (i : Nat) : Bool :=
  Nat.rec true (fun k r => r && x.getLsbD k == y.getLsbD k) i

theorem agreeing_iff (x y : BitVec w) (i : Nat) :
    agreeing x y i = true ↔ ∀ k, k < i → x.getLsbD k = y.getLsbD k := by
  induction i with
  | zero => exact ⟨fun _ _ hk => absurd hk (Nat.not_lt_zero _), fun _ => rfl⟩
  | succ i ih =>
    show (agreeing x y i && x.getLsbD i == y.getLsbD i) = true ↔ _
    rw [Bool.and_eq_true, ih, beq_iff_eq]
    refine ⟨fun h k hk => ?_, fun h => ⟨fun k hk => h k (Nat.lt_succ_of_lt hk), h i (Nat.lt_succ_self i)⟩⟩
    rcases Nat.lt_succ_iff_lt_or_eq.mp hk with hk | rfl
    · exact h.1 k hk
    · exact h.2

theorem agreeing_start {x y : BitVec w} (hc : ∀ i, V.get c i = agreeing x y i) : Each V (always 1 ⟨c, 0, 1⟩ true) :=
  always_each fun j hj => by
    obtain rfl : j = 0 := by omega
    rw [Ref.read_step, hc]
    rfl

theorem agreeing_each {x y : BitVec w} (hc : ∀ i, V.get c i = agreeing x y i) (ha : Reads V a x) (hb : Reads V b y) :
    Each V (agrees w ⟨c, 1, 1⟩ ⟨c, 0, 1⟩ ⟨a, 0, 1⟩ ⟨b, 0, 1⟩) :=
  agrees_each fun j _ => by
    simp only [Ref.read_step, Nat.add_comm 1 j, hc _, ha _, hb _, Nat.zero_add]
    rfl

theorem beq_each {x y : BitVec w} (ho : Says V o (x == y)) (hc : ∀ i, V.get c i = agreeing x y i) :
    Each V (copies 1 ⟨o, 0, 1⟩ ⟨c, w, 1⟩ true) :=
  copies_each fun j hj => by
    obtain rfl : j = 0 := by omega
    simp only [Ref.read_step, ho _, hc _, Nat.add_zero, beq_true]
    rw [Bool.eq_iff_iff, beq_iff_eq, agreeing_iff]
    exact ⟨fun h _ _ => h ▸ rfl, fun h => BitVec.eq_of_getLsbD_eq fun i hi => h i hi⟩

/-! ## Truth values -/

theorem bit_each {x : BitVec w} {i : Nat} (ho : Says V o (x.getLsbD i)) (ha : Reads V a x) :
    Each V (copies 1 ⟨o, 0, 1⟩ ⟨a, i, 1⟩ true) :=
  copies_each fun j hj => by
    obtain rfl : j = 0 := by omega
    simp [Ref.read_step, ho _, ha _]

theorem truth_each {p sign : Bool} (ho : Says V o p) (h : p = sign) : Each V (always 1 ⟨o, 0, 1⟩ sign) :=
  always_each fun j _ => by rw [Ref.read_step, ho, h]

theorem bnot_each {p : Bool} (ho : Says V o (!p)) (ha : Says V a p) :
    Each V (copies 1 ⟨o, 0, 1⟩ ⟨a, 0, 1⟩ false) :=
  copies_each fun j _ => by simp [Ref.read_step, ho _, ha _]

theorem band_each {p q : Bool} (ho : Says V o (p && q)) (ha : Says V a p) (hb : Says V b q) :
    Each V (both 1 ⟨o, 0, 1⟩ ⟨a, 0, 1⟩ ⟨b, 0, 1⟩ true) :=
  both_each fun j _ => by simp [Ref.read_step, ho _, ha _, hb _]

theorem bor_each {p q : Bool} (ho : Says V o (p || q)) (ha : Says V a p) (hb : Says V b q) :
    Each V (both 1 ⟨o, 0, 1⟩ ⟨a, 0, 1⟩ ⟨b, 0, 1⟩ false) :=
  both_each fun j _ => by
    simp only [Ref.read_step, ho _, ha _, hb _]
    cases p <;> cases q <;> rfl

theorem bxor_each {p q : Bool} (ho : Says V o (p ^^ q)) (ha : Says V a p) (hb : Says V b q) :
    Each V (differs 1 ⟨o, 0, 1⟩ ⟨a, 0, 1⟩ ⟨b, 0, 1⟩ true) :=
  differs_each fun j _ => by simp [Ref.read_step, ho _, ha _, hb _]

theorem bbeq_each {p q : Bool} (ho : Says V o (p == q)) (ha : Says V a p) (hb : Says V b q) :
    Each V (differs 1 ⟨o, 0, 1⟩ ⟨a, 0, 1⟩ ⟨b, 0, 1⟩ false) :=
  differs_each fun j _ => by
    simp only [Ref.read_step, ho _, ha _, hb _]
    cases p <;> cases q <;> rfl

theorem cond_each {d p q : Bool} (ho : Says V o (bif d then p else q)) (hc : Says V c d) (ha : Says V a p)
    (hb : Says V b q) : Each V (chosen 1 ⟨o, 0, 1⟩ ⟨c, 0, 1⟩ ⟨a, 0, 1⟩ ⟨b, 0, 1⟩) :=
  chosen_each fun j _ => by simp only [Ref.read_step, ho _, ha _, hb _, hc _]

end Words
end RTDB.Bits
