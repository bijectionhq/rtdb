/-!
# Integer division and remainder

SQL's integer `/` truncates toward zero and `%` is the remainder of that quotient, with the dividend's sign (spec
`sql.allium`, Casts and arithmetic). Rust `rtdb_value::division::{quotient, remainder}` decide both (Verus area
`division`), and link area `division` proves their contract `truncates` equal to the definition here.

* `truncates a b q`: `q` leaves a remainder `a - b * q` that has the dividend's sign, or is zero, and is smaller than
  the divisor in size. It fixes the quotient (`truncates_unique`), and `quotient` is it (`quotient_truncates`), so the
  Rust quotient is `quotient`.
* `remainder a b = a - b * quotient a b` (`division_identity`).
* `quotient_within`: a quotient is no larger in size than its dividend, so narrowing it to the operands' width refuses
  only `MIN / -1` (`Controls.min_by_minus_one`).
* `Controls.floored_differs`: the floored rule, whose remainder takes the divisor's sign, answers `-7 / 2 = -4`.
-/

namespace RTDB.Query.Arithmetic

/-- `q` truncates `a / b`. Rust `division::truncates`. -/
def truncates (a b q : Int) : Prop :=
  b ≠ 0 ∧ (0 ≤ a → 0 ≤ a - b * q) ∧ (a < 0 → a - b * q ≤ 0) ∧
    (0 < b → -b < a - b * q ∧ a - b * q < b) ∧ (b < 0 → b < a - b * q ∧ a - b * q < -b)

/-- The quotient truncated toward zero: the quotient of the sizes, negative when the signs differ. -/
def quotient (a b : Int) : Int :=
  if a < 0 then (if b < 0 then ((a.natAbs / b.natAbs : Nat) : Int) else -((a.natAbs / b.natAbs : Nat) : Int))
  else (if b < 0 then -((a.natAbs / b.natAbs : Nat) : Int) else ((a.natAbs / b.natAbs : Nat) : Int))

/-- The remainder of the truncated quotient: SQL `%`. -/
def remainder (a b : Int) : Int := a - b * quotient a b

/-- The size of an integer. -/
def size (x : Int) : Int := if x < 0 then -x else x

theorem division_identity (a b : Int) : a = b * quotient a b + remainder a b := by
  unfold remainder
  omega

/-- The truncated quotient truncates. -/
theorem quotient_truncates (a b : Int) (h : b ≠ 0) : truncates a b (quotient a b) := by
  have hb : 0 < b.natAbs := Int.natAbs_pos.mpr h
  have split : (b.natAbs : Int) * ((a.natAbs / b.natAbs : Nat) : Int) + ((a.natAbs % b.natAbs : Nat) : Int) =
      (a.natAbs : Int) := by
    exact_mod_cast Nat.div_add_mod a.natAbs b.natAbs
  have small : ((a.natAbs % b.natAbs : Nat) : Int) < (b.natAbs : Int) := by
    exact_mod_cast Nat.mod_lt a.natAbs hb
  unfold truncates quotient
  generalize a.natAbs / b.natAbs = Q at split ⊢
  generalize a.natAbs % b.natAbs = R at split small
  by_cases ca : a < 0 <;> by_cases cb : b < 0
  · rw [if_pos ca, if_pos cb]
    have ea : (a.natAbs : Int) = -a := Int.ofNat_natAbs_of_nonpos (by omega)
    have eb : (b.natAbs : Int) = -b := Int.ofNat_natAbs_of_nonpos (by omega)
    rw [ea, eb] at split
    rw [eb] at small
    rw [Int.neg_mul] at split
    generalize b * (Q : Int) = P at split ⊢
    exact ⟨h, fun _ => by omega, fun _ => by omega, fun _ => ⟨by omega, by omega⟩, fun _ => ⟨by omega, by omega⟩⟩
  · rw [if_pos ca, if_neg cb]
    have ea : (a.natAbs : Int) = -a := Int.ofNat_natAbs_of_nonpos (by omega)
    have eb : (b.natAbs : Int) = b := Int.natAbs_of_nonneg (by omega)
    rw [ea, eb] at split
    rw [eb] at small
    rw [Int.mul_neg]
    generalize b * (Q : Int) = P at split ⊢
    exact ⟨h, fun _ => by omega, fun _ => by omega, fun _ => ⟨by omega, by omega⟩, fun _ => ⟨by omega, by omega⟩⟩
  · rw [if_neg ca, if_pos cb]
    have ea : (a.natAbs : Int) = a := Int.natAbs_of_nonneg (by omega)
    have eb : (b.natAbs : Int) = -b := Int.ofNat_natAbs_of_nonpos (by omega)
    rw [ea, eb] at split
    rw [eb] at small
    rw [Int.neg_mul] at split
    rw [Int.mul_neg]
    generalize b * (Q : Int) = P at split ⊢
    exact ⟨h, fun _ => by omega, fun _ => by omega, fun _ => ⟨by omega, by omega⟩, fun _ => ⟨by omega, by omega⟩⟩
  · rw [if_neg ca, if_neg cb]
    have ea : (a.natAbs : Int) = a := Int.natAbs_of_nonneg (by omega)
    have eb : (b.natAbs : Int) = b := Int.natAbs_of_nonneg (by omega)
    rw [ea, eb] at split
    rw [eb] at small
    generalize b * (Q : Int) = P at split ⊢
    exact ⟨h, fun _ => by omega, fun _ => by omega, fun _ => ⟨by omega, by omega⟩, fun _ => ⟨by omega, by omega⟩⟩

/-- Truncation fixes the quotient: two quotients a step apart leave remainders a whole divisor apart. -/
theorem truncates_unique (a b q q' : Int) (h : truncates a b q) (h' : truncates a b q') : q = q' := by
  suffices below : ∀ q q', truncates a b q → truncates a b q' → ¬ q < q' by
    rcases Int.lt_trichotomy q q' with lt | eq | gt
    · exact absurd lt (below q q' h h')
    · exact eq
    · exact absurd gt (below q' q h' h)
  intro q q' hq hq' lt
  obtain ⟨nz, s1, s2, s3, s4⟩ := hq
  obtain ⟨_, t1, t2, t3, t4⟩ := hq'
  have hd : 0 ≤ q' - (q + 1) := by omega
  by_cases pos : 0 < b
  · have m := Int.mul_nonneg (Int.le_of_lt pos) hd
    rw [Int.mul_sub, Int.mul_add, Int.mul_one] at m
    have r := s3 pos
    have r' := t3 pos
    generalize b * q = P at *
    generalize b * q' = P' at *
    by_cases ha : 0 ≤ a
    · have x := s1 ha
      have y := t1 ha
      omega
    · have x := s2 (by omega)
      have y := t2 (by omega)
      omega
  · have neg : b < 0 := by omega
    have m := Int.mul_nonneg (by omega : (0 : Int) ≤ -b) hd
    rw [Int.neg_mul, Int.mul_sub, Int.mul_add, Int.mul_one] at m
    have r := s4 neg
    have r' := t4 neg
    generalize b * q = P at *
    generalize b * q' = P' at *
    by_cases ha : 0 ≤ a
    · have x := s1 ha
      have y := t1 ha
      omega
    · have x := s2 (by omega)
      have y := t2 (by omega)
      omega

/-- The remainder has the dividend's sign, or is zero, and is smaller than the divisor in size. -/
theorem remainder_truncates (a b : Int) (h : b ≠ 0) :
    (0 ≤ a → 0 ≤ remainder a b) ∧ (a < 0 → remainder a b ≤ 0) ∧ remainder a b < size b ∧ -size b < remainder a b := by
  obtain ⟨_, s1, s2, s3, s4⟩ := quotient_truncates a b h
  unfold remainder size
  by_cases cb : b < 0
  · rw [if_pos cb]
    have r := s4 cb
    exact ⟨s1, s2, by omega, by omega⟩
  · rw [if_neg cb]
    have r := s3 (by omega)
    exact ⟨s1, s2, by omega, by omega⟩

/-- A quotient is no larger in size than its dividend. -/
theorem quotient_within (a b : Int) : -size a ≤ quotient a b ∧ quotient a b ≤ size a := by
  have le : ((a.natAbs / b.natAbs : Nat) : Int) ≤ (a.natAbs : Int) := by
    exact_mod_cast Nat.div_le_self a.natAbs b.natAbs
  unfold quotient size
  generalize a.natAbs / b.natAbs = Q at le ⊢
  by_cases ca : a < 0
  · have ea : (a.natAbs : Int) = -a := Int.ofNat_natAbs_of_nonpos (by omega)
    rw [ea] at le
    rw [if_pos ca, if_pos ca]
    by_cases cb : b < 0
    · rw [if_pos cb]
      exact ⟨by omega, by omega⟩
    · rw [if_neg cb]
      exact ⟨by omega, by omega⟩
  · have ea : (a.natAbs : Int) = a := Int.natAbs_of_nonneg (by omega)
    rw [ea] at le
    rw [if_neg ca, if_neg ca]
    by_cases cb : b < 0
    · rw [if_pos cb]
      exact ⟨by omega, by omega⟩
    · rw [if_neg cb]
      exact ⟨by omega, by omega⟩

namespace Controls

/-- The floored rule is another rule: it answers `-7 / 2 = -4` and `-7 % 2 = 1`, where SQL answers `-3` and `-1`. -/
theorem floored_differs :
    quotient (-7) 2 = -3 ∧ remainder (-7) 2 = -1 ∧ quotient 7 (-2) = -3 ∧ remainder 7 (-2) = 1 ∧
      Int.fdiv (-7) 2 = -4 ∧ Int.fmod (-7) 2 = 1 := by
  decide

/-- `MIN / -1` of BIGINT is `2^63`, outside BIGINT: the one quotient narrowing refuses. `MIN % -1` is `0`. -/
theorem min_by_minus_one :
    quotient (-9223372036854775808) (-1) = 9223372036854775808 ∧
      remainder (-9223372036854775808) (-1) = 0 := by
  decide

end Controls

end RTDB.Query.Arithmetic
