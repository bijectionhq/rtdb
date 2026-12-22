import RTDB.Bits.Tactic

/-!
Codec laws at the bit level, each closed by `bv_kernel`.

The definitions follow `rust/crates/value/src/{varint,float_bits,big_endian}.rs`, on `BitVec` instead of machine
integers. No link area binds them to that source: Verus proves the source against its own specs, and these laws
restate the same facts for Lean models to use.
-/
set_option autoImplicit false

namespace RTDB.Bits.Codec

/-! ## ZigZag -/

/-- `varint::zigzag`: a negative number is `2 * (-1 - n) + 1`, any other is `2 * n`. -/
def zigzag {w : Nat} (n : BitVec w) : BitVec w :=
  bif n.msb then ((~~~n) <<< 1) ||| 1 else n <<< 1

/-- `varint::unzigzag`. -/
def unzigzag {w : Nat} (code : BitVec w) : BitVec w :=
  bif code.getLsbD 0 then ~~~(code >>> 1) else code >>> 1

theorem unzigzag_zigzag_64 (n : BitVec 64) : unzigzag (zigzag n) = n := by
  unfold unzigzag zigzag; bv_kernel

theorem zigzag_unzigzag_64 (code : BitVec 64) : zigzag (unzigzag code) = code := by
  unfold unzigzag zigzag; bv_kernel

theorem unzigzag_zigzag_128 (n : BitVec 128) : unzigzag (zigzag n) = n := by
  unfold unzigzag zigzag; bv_kernel

theorem zigzag_unzigzag_128 (code : BitVec 128) : zigzag (unzigzag code) = code := by
  unfold unzigzag zigzag; bv_kernel

/-- The form without a branch, `(n << 1) ^ (n >> 127)`, is the same code. -/
theorem zigzag_shift_128 (n : BitVec 128) : zigzag n = (n <<< 1) ^^^ n.sshiftRight 127 := by
  unfold zigzag; bv_kernel

/-! ## Binary64 order keys -/

def isNaN (bits : BitVec 64) : Bool := (0x7ff0000000000000#64).ult (bits &&& 0x7fffffffffffffff#64)

/-- `float_bits::key`. -/
def floatKey (bits : BitVec 64) : BitVec 64 :=
  bif isNaN bits then 0xffffffffffffffff#64
  else bif bits.getLsbD 63 then ~~~bits else bits ^^^ 0x8000000000000000#64

/-- One key per value: the zeros stay apart and every NaN is one value. -/
theorem floatKey_classes (a b : BitVec 64) :
    (floatKey a == floatKey b) = (a == b || (isNaN a && isNaN b)) := by
  unfold floatKey isNaN; bv_kernel

theorem floatKey_nan_last (a b : BitVec 64) (ha : isNaN a = false) (hb : isNaN b = true) :
    (floatKey a).ult (floatKey b) = true := by
  unfold floatKey; unfold isNaN at *; bv_kernel

theorem floatKey_positive (a b : BitVec 64) (ha : isNaN a = false) (hb : isNaN b = false)
    (sa : a.getLsbD 63 = false) (sb : b.getLsbD 63 = false) : (floatKey a).ult (floatKey b) = a.ult b := by
  unfold floatKey; unfold isNaN at *; bv_kernel

theorem floatKey_negative (a b : BitVec 64) (ha : isNaN a = false) (hb : isNaN b = false)
    (sa : a.getLsbD 63 = true) (sb : b.getLsbD 63 = true) : (floatKey a).ult (floatKey b) = b.ult a := by
  unfold floatKey; unfold isNaN at *; bv_kernel

theorem floatKey_signs (a b : BitVec 64) (ha : isNaN a = false) (hb : isNaN b = false)
    (sa : a.getLsbD 63 = true) (sb : b.getLsbD 63 = false) : (floatKey a).ult (floatKey b) = true := by
  unfold floatKey; unfold isNaN at *; bv_kernel

/-- Flipping the sign bit turns the signed order into the unsigned one. -/
theorem signFlip_order_64 (a b : BitVec 64) :
    (a ^^^ 0x8000000000000000#64).ult (b ^^^ 0x8000000000000000#64) = a.slt b := by
  bv_kernel

/-! ## Big-endian words -/

theorem bigEndian_value_bytes (n : BitVec 64) :
    n.extractLsb' 56 8 ++ n.extractLsb' 48 8 ++ n.extractLsb' 40 8 ++ n.extractLsb' 32 8 ++
      n.extractLsb' 24 8 ++ n.extractLsb' 16 8 ++ n.extractLsb' 8 8 ++ n.extractLsb' 0 8 = n := by
  bv_kernel

/-- Words order as their first byte and then as the rest, so by induction as their bytes. -/
theorem bigEndian_order (a b : BitVec 8) (x y : BitVec 56) :
    (a ++ x).ult (b ++ y) = (a.ult b || (a == b && x.ult y)) := by
  bv_kernel

/-! ## Base-128 groups -/

theorem group_split_64 (n : BitVec 64) : ((n >>> 7) <<< 7) ||| (n &&& 127) = n := by bv_kernel

theorem group_split_128 (n : BitVec 128) : ((n >>> 7) <<< 7) ||| (n &&& 127) = n := by bv_kernel

/-- `128 + n % 128` sets the continuation bit and keeps the group. -/
theorem continued_group (g : BitVec 7) : 128#8 + (0#1 ++ g) = 1#1 ++ g := by bv_kernel

/-! ## Prefix freedom -/

/-- A field whose bytes all continue but the last. Every base-128 field has this shape. -/
inductive Terminated : List (BitVec 8) → Prop
  | last (b : BitVec 8) (stops : b.getLsbD 7 = false) : Terminated [b]
  | more (b : BitVec 8) (goes : b.getLsbD 7 = true) {bs : List (BitVec 8)} (rest : Terminated bs) :
      Terminated (b :: bs)

/-- Two fields that begin one byte string are the same field with the same rest: none is a strict prefix of
another. -/
theorem Terminated.prefix_free {a b s t : List (BitVec 8)} (ha : Terminated a) (hb : Terminated b)
    (h : a ++ s = b ++ t) : a = b ∧ s = t := by
  induction ha generalizing b with
  | last x hx =>
    cases hb with
    | last y hy =>
      have h : x :: s = y :: t := h
      obtain ⟨e, r⟩ := List.cons.inj h
      exact ⟨by rw [e], r⟩
    | @more y hy bs hbs =>
      have h : x :: s = y :: (bs ++ t) := h
      rw [(List.cons.inj h).1, hy] at hx
      cases hx
  | @more x hx as _ ih =>
    cases hb with
    | last y hy =>
      have h : x :: (as ++ s) = y :: t := h
      rw [(List.cons.inj h).1, hy] at hx
      cases hx
    | @more y hy bs hbs =>
      have h : x :: (as ++ s) = y :: (bs ++ t) := h
      obtain ⟨e, r⟩ := List.cons.inj h
      obtain ⟨same, rest⟩ := ih hbs r
      exact ⟨by rw [e, same], rest⟩

end RTDB.Bits.Codec
