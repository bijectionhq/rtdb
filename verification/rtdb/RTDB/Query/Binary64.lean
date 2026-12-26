import RTDB.Query.Relational

/-!
# Binary64 on its bits

`Relational` states the two binary64 relations over an abstract carrier, `Extended α` with a finite order `key` and a
numeric form `num`. This module instantiates them on the 64 bits Rust stores and proves that the carrier's relations
are the orders of the bit-level words RTDB compares.

* `decode` reads bits as a value of the carrier: a NaN (a magnitude above infinity's), an infinity (infinity's
  magnitude, by sign), or a finite value carrying its bits.
* `word` is the order word (Rust `float_bits::key`, Verus spec `key_of`, arithmetic form `word_of`), and `numeric`
  the numeric form that identifies the zeros (Rust `float_bits::numeric`, `number_of`). Link area `float_bits` proves
  the Verus arithmetic specs equal to these definitions, and Verus `float_bits::arithmetic` proves them equal to the
  bitwise specs the production functions ensure.
* `keyRelation_decode`: the key relation of the decoded values is the order of their words, so Rust
  `scalar_order::floats` (the order of two `key` words, link `scalar_order`'s `int_order`) is `keyRelation`.
* `sqlRelation_decode`: SQL's order of two numbers is the order of the words of their numeric forms, which is Rust
  `scalar_order::floats` over `float_bits::numeric`.
* `numeric_adjacent`: the premise of `Relational.numeric_coarsens_key` holds on the bits, because the numeric form
  moves negative zero's word to positive zero's, its successor, and no other word (`word_numeric_lift`).
  `bits_numeric_coarsens_key` is the law on the bits with no premise left.
* `zeros_apart_as_keys` and `zeros_equal_in_sql` show the two orders differ on the zeros, so the law is not vacuous.
  `nan_greatest` shows a NaN above a number.
* `scaled` reads a finite value exactly: `±significand * 2^place` is the value times `2^1074`, an integer
  (`field`, `fraction`, `significand`, `place`). `intFloat` orders an integer against bits with nothing rounded (Rust
  `scalar_order::int_float`, spec `int_float_order`, link area `float_bits`): `intFloat_decode` states it over the
  decoded value, `intFloat_eq_iff` says an integer ties a finite value exactly when it is that value, and
  `exact_above_2_53` is the control: `2^53 + 1` rounds to the double `2^53`, yet orders above it.
-/

namespace RTDB.Query.Binary64

open RTDB.Query.Relational

/-- The bits without the sign bit (bit 63). Rust `float_bits::magnitude_of`. -/
def magnitude (bits : Nat) : Nat :=
  if bits < 9223372036854775808 then bits else bits - 9223372036854775808

/-- A NaN: a magnitude above infinity's, `0x7ff0_0000_0000_0000`. Rust `float_bits::not_number`. -/
def isNan (bits : Nat) : Prop := magnitude bits > 9218868437227405312

instance (bits : Nat) : Decidable (isNan bits) :=
  inferInstanceAs (Decidable (magnitude bits > 9218868437227405312))

/-- The order word: every NaN the greatest word, a sign-clear value above every sign-set one, sign-set values in
reverse. Rust `float_bits::word_of`. -/
def word (bits : Nat) : Nat :=
  if isNan bits then 18446744073709551615
  else if bits < 9223372036854775808 then bits + 9223372036854775808
  else 18446744073709551615 - bits

/-- The numeric form: negative zero (`0x8000_0000_0000_0000`) is zero, and every NaN the quiet NaN.
Rust `float_bits::number_of`. -/
def numeric (bits : Nat) : Nat :=
  if isNan bits then 9221120237041090560 else if bits = 9223372036854775808 then 0 else bits

/-- What bits denote in the carrier of `Relational`: a NaN, an infinity by its sign, or a finite value. -/
def decode (bits : Nat) : Extended Nat :=
  if isNan bits then .nan
  else if magnitude bits = 9218868437227405312 then (if bits < 9223372036854775808 then .posInf else .negInf)
  else .finite bits

/-- The finite order: two values by their words. -/
def key (a b : Nat) : Ordering := byValue (word a) (word b)

/-- Identifying the zeros on words: negative zero's word moves up to positive zero's, its successor. -/
def lift (w : Nat) : Nat := if w = 9223372036854775807 then 9223372036854775808 else w

theorem compare_is_byValue (m n : Nat) : compare m n = byValue m n := by
  unfold byValue
  by_cases h : m < n
  · rw [ite_eq_left h]
    exact Nat.compare_eq_lt.mpr h
  · rw [ite_eq_right h]
    by_cases g : n < m
    · rw [ite_eq_left g]
      exact Nat.compare_eq_gt.mpr g
    · rw [ite_eq_right g]
      exact Nat.compare_eq_eq.mpr (by omega)

theorem magnitude_low {a : Nat} (low : a < 9223372036854775808) : magnitude a = a := ite_eq_left low

theorem magnitude_high {a : Nat} (high : ¬ a < 9223372036854775808) :
    magnitude a = a - 9223372036854775808 := ite_eq_right high

theorem word_nan {a : Nat} (n : isNan a) : word a = 18446744073709551615 := by
  unfold word
  rw [ite_eq_left n]

theorem word_low {a : Nat} (n : ¬ isNan a) (low : a < 9223372036854775808) :
    word a = a + 9223372036854775808 := by
  unfold word
  rw [ite_eq_right n, ite_eq_left low]

theorem word_high {a : Nat} (n : ¬ isNan a) (high : ¬ a < 9223372036854775808) :
    word a = 18446744073709551615 - a := by
  unfold word
  rw [ite_eq_right n, ite_eq_right high]

theorem decode_nan {a : Nat} (n : isNan a) : decode a = .nan := by
  unfold decode
  rw [ite_eq_left n]

theorem decode_inf {a : Nat} (n : ¬ isNan a) (inf : magnitude a = 9218868437227405312) :
    decode a = if a < 9223372036854775808 then .posInf else .negInf := by
  unfold decode
  rw [ite_eq_right n, ite_eq_left inf]

theorem decode_finite {a : Nat} (n : ¬ isNan a) (fin : ¬ magnitude a = 9218868437227405312) :
    decode a = .finite a := by
  unfold decode
  rw [ite_eq_right n, ite_eq_right fin]

/-- Geometry constants and measurement results identify the zeros and retain signed finite values. -/
def canonicalFinite (bits : Nat) : Option Nat :=
  if magnitude bits < 9218868437227405312 then some (numeric bits) else none

theorem canonicalFinite_decodes {bits stored : Nat} (admitted : canonicalFinite bits = some stored) :
    decode bits = .finite bits ∧ stored = numeric bits := by
  unfold canonicalFinite at admitted
  split at admitted
  · rename_i finite
    exact ⟨decode_finite (Nat.not_lt_of_ge (Nat.le_of_lt finite)) (Nat.ne_of_lt finite),
      (Option.some.inj admitted).symm⟩
  · contradiction

/-- A spatial distance is finite and has a clear sign after identifying both encodings of zero. -/
def finiteNonnegative (bits : Nat) : Prop :=
  magnitude bits < 9218868437227405312 ∧ numeric bits < 9223372036854775808

/-- A zero radius identifies the pole independently of the sign of zero. -/
def numericZero (bits : Nat) : Prop := numeric bits = 0

/-- Latitude compares above the equator only for a non-NaN with a positive numeric sign and nonzero value. -/
def strictlyPositive (bits : Nat) : Prop :=
  ¬ isNan bits ∧ 0 < numeric bits ∧ numeric bits < 9223372036854775808

/-- A strict comparison with zero includes positive infinity and excludes both zeros. -/
theorem strictlyPositive_iff (bits : Nat) :
    strictlyPositive bits ↔ 0 < bits ∧ bits ≤ 9218868437227405312 := by
  unfold strictlyPositive
  by_cases nan : isNan bits
  · simp only [nan, not_true_eq_false, false_and, false_iff]
    unfold isNan magnitude at nan
    split at nan <;> omega
  · rw [and_iff_right nan]
    unfold numeric
    rw [ite_eq_right nan]
    unfold isNan magnitude at nan
    split at nan <;> split <;> omega

/-- Unlike a search radius, a coordinate frame's scale cannot vanish. -/
def finitePositive (bits : Nat) : Prop :=
  finiteNonnegative bits ∧ ¬ numericZero bits

theorem finitePositive_iff (bits : Nat) :
    finitePositive bits ↔ finiteNonnegative bits ∧ strictlyPositive bits := by
  constructor
  · rintro ⟨finite, nonzero⟩
    exact ⟨finite, Nat.not_lt_of_ge (Nat.le_of_lt finite.1), Nat.pos_of_ne_zero nonzero, finite.2⟩
  · rintro ⟨finite, _, positive, _⟩
    exact ⟨finite, Nat.ne_of_gt positive⟩

theorem finiteNonnegative_decodes {bits : Nat} (valid : finiteNonnegative bits) :
    decode bits = .finite bits := by
  exact decode_finite (Nat.not_lt_of_ge (Nat.le_of_lt valid.1)) (Nat.ne_of_lt valid.1)

/-- On nonnegative finite words, magnitudes order the numbers and identify the zeros.
Only the distance bound can be zero. -/
def vectorDomain (recallBits bound : Nat) : Prop :=
  finiteNonnegative recallBits ∧ 0 < magnitude recallBits ∧ magnitude recallBits ≤ 4607182418800017408 ∧
    finiteNonnegative bound ∧ magnitude bound ≤ 4611686018427387904

theorem vector_report_decodes {recallBits bound : Nat} (valid : vectorDomain recallBits bound) :
    decode recallBits = .finite recallBits ∧ decode bound = .finite bound ∧ 0 < magnitude recallBits :=
  ⟨finiteNonnegative_decodes valid.1, finiteNonnegative_decodes valid.2.2.2.1, valid.2.1⟩

/-- Both encounter models limit the radius to 100,000,000 metres (binary64 word 0x4197d78400000000). -/
def encounterRadius (bits : Nat) : Prop :=
  finiteNonnegative bits ∧ magnitude bits ≤ 4726483295884279808

theorem encounterRadius_decodes {bits : Nat} (valid : encounterRadius bits) :
    decode bits = .finite bits :=
  finiteNonnegative_decodes valid.1

/-- Simplification bounds both input dimensions, including empty runs.
The tolerance is at most 100,000 metres (binary64 word 0x40f86a0000000000). -/
def simplificationRequest (points runs limit bits : Nat) : Prop :=
  points ≤ 10000 ∧ runs ≤ 10000 ∧ 2 ≤ limit ∧ limit ≤ 10000 ∧
    finiteNonnegative bits ∧ magnitude bits ≤ 4681608360884174848

theorem simplification_fits {points runs limit bits : Nat}
    (valid : simplificationRequest points runs limit bits) :
    decode bits = .finite bits ∧ (points + runs) * 64 ≤ 1280000 ∧ min points 2 ≤ limit := by
  obtain ⟨p, r, slots, _, finite, _⟩ := valid
  exact ⟨finiteNonnegative_decodes finite, by omega, Nat.le_trans (Nat.min_le_right _ _) slots⟩

/-- The two ends coincide on a singleton and neither exists on an empty run. -/
def trajectoryEndpoints (points : Nat) : Nat := min points 2

theorem trajectory_endpoint_bounds (runs : List Nat) :
    (runs.map trajectoryEndpoints).sum ≤ runs.sum ∧
      (runs.map trajectoryEndpoints).sum ≤ 2 * runs.length := by
  induction runs with
  | nil => simp
  | cons n rest ih =>
    simp only [List.map_cons, List.sum_cons, List.length_cons]
    have points : trajectoryEndpoints n ≤ n := Nat.min_le_left _ _
    have ends : trajectoryEndpoints n ≤ 2 := Nat.min_le_right _ _
    omega

/-- Inclusive spans share the split vertex, which is never a candidate of either child. -/
def candidateCount (first last : Int) : Int := max (last - first - 1) 0

def hasCandidate (first last : Int) : Prop := 0 < candidateCount first last

def sourceIndex (first offset : Int) : Int := first + offset + 1

theorem initial_candidates (points : Nat) :
    candidateCount 0 ((points : Int) - 1) + trajectoryEndpoints points = points ∧
      (hasCandidate 0 ((points : Int) - 1) ↔ 3 ≤ points) := by
  simp only [hasCandidate, candidateCount, trajectoryEndpoints, Int.max_def, Nat.min_def]
  (repeat' split) <;> omega

theorem split_candidates (first last winner slot : Int)
    (splitAt : 0 ≤ winner ∧ winner < candidateCount first last)
    (valid : 0 ≤ slot ∧ slot < candidateCount first last) :
    let pivot := sourceIndex first winner
    let point := sourceIndex first slot
    (slot = winner ↔ point = pivot) ∧
    (slot < winner ↔ slot < candidateCount first pivot) ∧
    (winner < slot ↔
      0 ≤ slot - winner - 1 ∧ slot - winner - 1 < candidateCount pivot last ∧
        sourceIndex pivot (slot - winner - 1) = point) := by
  simp only [sourceIndex, candidateCount] at *
  have parent : 0 < last - first - 1 := by
    rw [Int.max_def] at splitAt
    split at splitAt <;> omega
  rw [Int.max_eq_left (Int.le_of_lt parent)] at splitAt valid
  simp only [Int.max_def]
  (repeat' split) <;> omega

/-- In descending order the first excess score has zero-based rank equal to the free slots. -/
def toleranceRank (above slots : Nat) : Option Nat :=
  if above ≤ slots then none else some slots

theorem trajectory_cutoff (runs : List Nat) (above interior limit : Nat)
    (fit : (runs.map trajectoryEndpoints).sum ≤ limit) (count : above ≤ interior) :
    let mandatory := (runs.map trajectoryEndpoints).sum
    match toleranceRank above (limit - mandatory) with
    | none => mandatory + above ≤ limit
    | some rank => mandatory + rank = limit ∧ rank < above ∧ rank < interior := by
  by_cases enough : above ≤ limit - (runs.map trajectoryEndpoints).sum
  · simp only [toleranceRank, ite_eq_left enough]
    omega
  · simp only [toleranceRank, ite_eq_right enough]
    omega

/-- Fixed-latitude separation also limits the absolute reference latitude to 90 degrees. -/
def fixedLatitudeMetric (latitude radius : Nat) : Prop :=
  magnitude latitude ≤ 4636033603912859648 ∧ encounterRadius radius

theorem fixedLatitudeMetric_decodes {latitude radius : Nat} (valid : fixedLatitudeMetric latitude radius) :
    decode latitude = .finite latitude ∧ decode radius = .finite radius := by
  have finite : magnitude latitude < 9218868437227405312 := Nat.lt_of_le_of_lt valid.1 (by decide)
  exact ⟨decode_finite (Nat.not_lt_of_ge (Nat.le_of_lt finite)) (Nat.ne_of_lt finite),
    encounterRadius_decodes valid.2⟩

/-- Longitude is irrelevant when the four fixes share one signed polar latitude. -/
def commonPole (a b c d : Nat) : Prop :=
  magnitude a = 4636033603912859648 ∧ b = a ∧ c = a ∧ d = a

theorem commonPole_is_symmetric {a b c d radius : Nat}
    (same : commonPole a b c d) (valid : encounterRadius radius) :
    commonPole c d a b ∧ fixedLatitudeMetric a radius := by
  obtain ⟨pole, rfl, rfl, rfl⟩ := same
  exact ⟨⟨pole, rfl, rfl, rfl⟩, Nat.le_of_eq pole, valid⟩

/-- The supplied precision has a clear sign bit. The rounded difference can have either sign. -/
def contactBand (delta precision : Nat) : Prop :=
  precision < 9218868437227405312 ∧ magnitude delta ≤ precision

theorem contactBand_decodes {delta precision : Nat} (near : contactBand delta precision) :
    decode delta = .finite delta := by
  have finite := Nat.lt_of_le_of_lt near.2 near.1
  exact decode_finite (Nat.not_lt_of_ge (Nat.le_of_lt finite)) (Nat.ne_of_lt finite)

theorem minus_zero_is_number : ¬ isNan 9223372036854775808 := by
  unfold isNan magnitude
  decide

theorem zero_is_number : ¬ isNan 0 := by
  unfold isNan magnitude
  decide

theorem quiet_is_nan : isNan 9221120237041090560 := by
  unfold isNan magnitude
  decide

theorem word_zero : word 0 = 9223372036854775808 := by
  rw [word_low zero_is_number (by decide)]

/-- The word of a numeric form: positive zero's for negative zero, else the value's own. -/
theorem word_numeric (a : Nat) :
    word (numeric a) = if a = 9223372036854775808 then 9223372036854775808 else word a := by
  by_cases n : isNan a
  · have z : ¬ a = 9223372036854775808 := by
      intro z
      subst z
      exact minus_zero_is_number n
    rw [ite_eq_right z, word_nan n]
    unfold numeric
    rw [ite_eq_left n]
    exact word_nan quiet_is_nan
  · have form : numeric a = if a = 9223372036854775808 then 0 else a := by
      unfold numeric
      rw [ite_eq_right n]
    rw [form]
    by_cases z : a = 9223372036854775808
    · rw [ite_eq_left z, ite_eq_left z, word_zero]
    · rw [ite_eq_right z, ite_eq_right z]

/-- Only negative zero has the word just below positive zero's. -/
theorem word_minus_zero (a : Nat) : word a = 9223372036854775807 ↔ a = 9223372036854775808 := by
  by_cases n : isNan a
  · rw [word_nan n]
    constructor
    · intro h
      omega
    · intro z
      subst z
      exact absurd n minus_zero_is_number
  · have small : ¬ magnitude a > 9218868437227405312 := n
    by_cases low : a < 9223372036854775808
    · rw [word_low n low]
      constructor <;> intro h <;> omega
    · have m := magnitude_high low
      rw [word_high n low]
      constructor <;> intro h <;> omega

/-- The numeric form acts on words as `lift`. -/
theorem word_numeric_lift (a : Nat) : word (numeric a) = lift (word a) := by
  rw [word_numeric a]
  unfold lift
  by_cases z : a = 9223372036854775808
  · rw [ite_eq_left z, ite_eq_left ((word_minus_zero a).mpr z)]
  · rw [ite_eq_right z, ite_eq_right (fun e => z ((word_minus_zero a).mp e))]

/-- The class of the decoded value fixes its word, or the band of finite words, and the same of its numeric form. -/
theorem decode_cases (a : Nat) :
    (isNan a ∧ decode a = .nan ∧ word a = 18446744073709551615) ∨
    (¬ isNan a ∧ decode a = .posInf ∧ word a = 18442240474082181120 ∧
      word (numeric a) = 18442240474082181120) ∨
    (¬ isNan a ∧ decode a = .negInf ∧ word a = 4503599627370495 ∧ word (numeric a) = 4503599627370495) ∨
    (¬ isNan a ∧ decode a = .finite a ∧ 4503599627370495 < word a ∧ word a < 18442240474082181120 ∧
      4503599627370495 < word (numeric a) ∧ word (numeric a) < 18442240474082181120) := by
  by_cases n : isNan a
  · exact Or.inl ⟨n, decode_nan n, word_nan n⟩
  · have small : ¬ magnitude a > 9218868437227405312 := n
    have wn := word_numeric a
    by_cases low : a < 9223372036854775808
    · have m := magnitude_low low
      have w := word_low n low
      have z : ¬ a = 9223372036854775808 := by omega
      rw [ite_eq_right z] at wn
      by_cases inf : magnitude a = 9218868437227405312
      · refine Or.inr (Or.inl ⟨n, ?_, ?_, ?_⟩)
        · rw [decode_inf n inf, ite_eq_left low]
        · omega
        · omega
      · refine Or.inr (Or.inr (Or.inr ⟨n, decode_finite n inf, ?_, ?_, ?_, ?_⟩)) <;> omega
    · have m := magnitude_high low
      have w := word_high n low
      by_cases inf : magnitude a = 9218868437227405312
      · have z : ¬ a = 9223372036854775808 := by omega
        rw [ite_eq_right z] at wn
        refine Or.inr (Or.inr (Or.inl ⟨n, ?_, ?_, ?_⟩))
        · rw [decode_inf n inf, ite_eq_right low]
        · omega
        · omega
      · by_cases z : a = 9223372036854775808
        · rw [ite_eq_left z] at wn
          refine Or.inr (Or.inr (Or.inr ⟨n, decode_finite n inf, ?_, ?_, ?_, ?_⟩)) <;> omega
        · rw [ite_eq_right z] at wn
          refine Or.inr (Or.inr (Or.inr ⟨n, decode_finite n inf, ?_, ?_, ?_, ?_⟩)) <;> omega

/-- The key relation of decoded bits is the order of their words: Rust `scalar_order::floats`. -/
theorem keyRelation_decode (a b : Nat) :
    keyRelation key (decode a) (decode b) = byValue (word a) (word b) := by
  rcases decode_cases a with ⟨_, da, _⟩ | ⟨_, da, _, _⟩ | ⟨_, da, _, _⟩ | ⟨_, da, _, _, _, _⟩ <;>
  rcases decode_cases b with ⟨_, db, _⟩ | ⟨_, db, _, _⟩ | ⟨_, db, _, _⟩ | ⟨_, db, _, _, _, _⟩ <;>
  rw [da, db] <;>
  first
  | rfl
  | (show compare _ _ = _
     rw [compare_is_byValue]
     unfold byValue
     by_cases h1 : word a < word b <;> by_cases h2 : word b < word a <;>
       simp [h1, h2, Extended.rank] <;> omega)

/-- SQL's order of two decoded numbers is the order of the words of their numeric forms. -/
theorem sqlRelation_decode (a b : Nat) (na : ¬ isNan a) (nb : ¬ isNan b) :
    sqlRelation key numeric (decode a) (decode b) = byValue (word (numeric a)) (word (numeric b)) := by
  rcases decode_cases a with ⟨_, da, _⟩ | ⟨_, da, _, _⟩ | ⟨_, da, _, _⟩ | ⟨_, da, _, _, _, _⟩ <;>
  rcases decode_cases b with ⟨_, db, _⟩ | ⟨_, db, _, _⟩ | ⟨_, db, _, _⟩ | ⟨_, db, _, _, _, _⟩ <;>
  rw [da, db] <;>
  first
  | exact absurd ‹isNan a› na
  | exact absurd ‹isNan b› nb
  | rfl
  | (show compare _ _ = _
     rw [compare_is_byValue]
     unfold byValue
     by_cases h1 : word (numeric a) < word (numeric b) <;>
       by_cases h2 : word (numeric b) < word (numeric a) <;>
       simp [h1, h2, Extended.rank] <;> omega)

theorem lift_cases (w : Nat) :
    (w = 9223372036854775807 ∧ lift w = 9223372036854775808) ∨ (w ≠ 9223372036854775807 ∧ lift w = w) := by
  unfold lift
  by_cases e : w = 9223372036854775807
  · exact Or.inl ⟨e, ite_eq_left e⟩
  · exact Or.inr ⟨e, ite_eq_right e⟩

/-- Moving one word up to its successor changes no strict decision. -/
theorem lift_adjacent (x y : Nat) (strict : byValue (lift x) (lift y) ≠ .eq) :
    byValue x y = byValue (lift x) (lift y) := by
  have hx := lift_cases x
  have hy := lift_cases y
  unfold byValue at strict ⊢
  by_cases h1 : x < y <;> by_cases h2 : y < x <;> by_cases h3 : lift x < lift y <;>
    by_cases h4 : lift y < lift x <;> simp [h1, h2, h3, h4] at strict ⊢ <;> omega

/-- The premise of `Relational.numeric_coarsens_key` holds on the bits. -/
theorem numeric_adjacent : NumericAdjacent key numeric := by
  intro a b strict
  show byValue (word a) (word b) = byValue (word (numeric a)) (word (numeric b))
  have strict' : byValue (word (numeric a)) (word (numeric b)) ≠ .eq := strict
  rw [word_numeric_lift a, word_numeric_lift b] at strict' ⊢
  exact lift_adjacent (word a) (word b) strict'

/-- The law on the bits, with no premise: a strict SQL decision is the key relation's. -/
theorem bits_numeric_coarsens_key (a b : Nat) (strict : sqlRelation key numeric (decode a) (decode b) ≠ .eq) :
    keyRelation key (decode a) (decode b) = sqlRelation key numeric (decode a) (decode b) :=
  numeric_coarsens_key key numeric numeric_adjacent (decode a) (decode b) strict

/-- Non-vacuity: negative zero precedes positive zero as a key. -/
theorem zeros_apart_as_keys : keyRelation key (decode 9223372036854775808) (decode 0) = .lt := by
  rw [keyRelation_decode]
  decide

/-- Non-vacuity: the zeros are equal in SQL. -/
theorem zeros_equal_in_sql : sqlRelation key numeric (decode 9223372036854775808) (decode 0) = .eq := by
  rw [sqlRelation_decode _ _ minus_zero_is_number zero_is_number]
  decide

/-- Non-vacuity: a NaN is above a number. -/
theorem nan_greatest : keyRelation key (decode 0) (decode 9221120237041090560) = .lt := by
  rw [keyRelation_decode]
  decide

/-! ## Integers against binary64, exactly -/

/-- The exponent field: the magnitude's bits above its 52 fraction bits. Rust `float_bits::field_of`. -/
def field (bits : Nat) : Nat := magnitude bits / 4503599627370496

/-- The fraction: the magnitude's low 52 bits. Rust `float_bits::fraction_of`. -/
def fraction (bits : Nat) : Nat := magnitude bits - field bits * 4503599627370496

/-- The significand: the fraction under the hidden bit, which a zero field lacks. Rust `float_bits::significand_of`. -/
def significand (bits : Nat) : Nat :=
  if field bits = 0 then fraction bits else fraction bits + 4503599627370496

/-- The place of the significand's lowest bit, counted from `2^-1074`. Rust `float_bits::place_of`. -/
def place (bits : Nat) : Nat := if field bits = 0 then 0 else field bits - 1

/-- `2^k`. Rust `float_bits::scale`. -/
def scale (k : Nat) : Nat := 2 ^ k

/-- A finite value times `2^1074`, which is an integer: the exact value. Rust `float_bits::scaled_of`. -/
def scaled (bits : Nat) : Int :=
  if bits < 9223372036854775808 then (significand bits : Int) * (scale (place bits) : Int)
  else -((significand bits : Int) * (scale (place bits) : Int))

/-- The order of an integer and a binary64 value: a NaN above every integer, an infinity beyond every integer, and a
finite value by its exact value. Rust `scalar_order::int_float_order`, the contract of `scalar_order::int_float`. -/
def intFloat (n : Int) (bits : Nat) : Ordering :=
  if isNan bits then .lt
  else if magnitude bits = 9218868437227405312 then (if bits < 9223372036854775808 then .lt else .gt)
  else byValue (n * (scale 1074 : Int)) (scaled bits)

/-- The order of an integer and a decoded value. -/
def against (n : Int) : Extended Nat → Ordering
  | .nan => .lt
  | .posInf => .lt
  | .negInf => .gt
  | .finite bits => byValue (n * (scale 1074 : Int)) (scaled bits)

/-- `intFloat` is the order of the integer against the decoded value. -/
theorem intFloat_decode (n : Int) (bits : Nat) : intFloat n bits = against n (decode bits) := by
  unfold intFloat decode
  by_cases nan : isNan bits
  · rw [ite_eq_left nan, ite_eq_left nan] <;> rfl
  · rw [ite_eq_right nan, ite_eq_right nan]
    by_cases inf : magnitude bits = 9218868437227405312
    · rw [ite_eq_left inf, ite_eq_left inf]
      by_cases low : bits < 9223372036854775808
      · rw [ite_eq_left low, ite_eq_left low] <;> rfl
      · rw [ite_eq_right low, ite_eq_right low] <;> rfl
    · rw [ite_eq_right inf, ite_eq_right inf] <;> rfl

/-- An integer ties a finite value exactly when it is that value: nothing is rounded. -/
theorem intFloat_eq_iff (n : Int) (bits : Nat) (number : ¬ isNan bits)
    (bounded : magnitude bits ≠ 9218868437227405312) :
    intFloat n bits = .eq ↔ n * (scale 1074 : Int) = scaled bits := by
  unfold intFloat
  rw [ite_eq_right number, ite_eq_right bounded]
  generalize n * (scale 1074 : Int) = a
  generalize scaled bits = b
  unfold byValue
  by_cases h1 : a < b <;> by_cases h2 : b < a <;> simp [h1, h2] <;> omega

/-- A NaN is above every integer, as it is above every number in the key relation. -/
theorem intFloat_nan (n : Int) (bits : Nat) (nan : isNan bits) : intFloat n bits = .lt := by
  unfold intFloat
  rw [ite_eq_left nan]

set_option exponentiation.threshold 2048 in
set_option maxRecDepth 4096 in
/-- Control: `2^53 + 1` rounds to the double `2^53` (bits `0x4340_0000_0000_0000`), so an order through binary64
would tie them; `intFloat` orders it above, and `2^53` itself equal. The least subnormal (bits `1`) is above zero. -/
theorem exact_above_2_53 :
    intFloat 9007199254740993 4845873199050653696 = .gt ∧
      intFloat 9007199254740992 4845873199050653696 = .eq ∧
      intFloat 9007199254740991 4845873199050653696 = .lt ∧
      intFloat 0 1 = .lt := by
  decide

end RTDB.Query.Binary64
