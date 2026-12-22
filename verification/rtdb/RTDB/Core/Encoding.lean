import Std

set_option autoImplicit false

/-!
Count observable states of a nonempty finite domain with explicit
ranking and unranking. A representation has a total encoder and a
decoder that sees only the code. A function-valued observation lets
the reader select any future query or continuation after encoding.
-/

namespace RTDB.Core.Encoding

variable {X Y A : Type} {n width : Nat}

theorem bits_order (i j : Nat) : 2 ^ i ≤ 2 ^ j ↔ i ≤ j := by
  refine ⟨?_, Nat.pow_le_pow_right (by decide)⟩
  intro le
  apply Nat.le_of_not_gt
  intro gt
  have larger : 2 ^ (j + 1) ≤ 2 ^ i := Nat.pow_le_pow_right (by decide) gt
  have positive : 0 < 2 ^ j := Nat.pow_pos (by decide)
  rw [Nat.pow_succ] at larger
  omega

def Fits (legal : X → Prop) (observe : X → A) (width : Nat) : Prop :=
  ∃ (store : X → Fin width) (read : Fin width → A),
    ∀ x, legal x → read (store x) = observe x

/-- Collapse observations by applying a fixed function after decoding. -/
theorem Fits.map {legal : X → Prop} {observe : X → A} (code : Fits legal observe width)
    (f : A → Y) : Fits legal (fun x => f (observe x)) width := by
  obtain ⟨store, read, correct⟩ := code
  exact ⟨store, fun i => f (read i), fun x h => congrArg f (correct x h)⟩

/-- A nonempty finite domain indexed without holes. Out-of-domain
arguments to rank and decode have no specified meaning. -/
structure Ranking (legal : X → Prop) (n : Nat) where
  rank : X → Nat
  decode : Nat → X
  positive : 0 < n
  packed : ∀ x, legal x → rank x < n ∧ decode (rank x) = x
  unpacked : ∀ i, i < n → legal (decode i) ∧ rank (decode i) = i

theorem fit_codes {slots width : Nat} (pack : Fin slots → Fin width)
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

/-- Finitely many witnesses can be assembled by induction, even when
their values are histories with no decidable equality. -/
private theorem samples {k : Nat} {admits : Fin k → Y → Prop}
    (each : ∀ i, ∃ y, admits i y) : ∃ f : Fin k → Y, ∀ i, admits i (f i) := by
  induction k with
  | zero => exact ⟨Fin.elim0, fun i => Fin.elim0 i⟩
  | succ k ih =>
    obtain ⟨head, first⟩ := each 0
    obtain ⟨tail, rest⟩ := ih (admits := fun i => admits i.succ) fun i => each i.succ
    refine ⟨Fin.cases head tail, ?_⟩
    intro i
    cases i using Fin.cases with
    | zero => exact first
    | succ i => exact rest i

namespace Ranking

variable {legal : X → Prop} (book : Ranking legal n)

include book

/-- Any observation can be read from a sufficiently large code. -/
theorem fits (observe : X → A) (room : n ≤ width) : Fits legal observe width := by
  have pos := Nat.lt_of_lt_of_le book.positive room
  let store (x : X) : Fin width :=
    if h : book.rank x < width then ⟨book.rank x, h⟩ else ⟨0, pos⟩
  refine ⟨store, fun i => observe (book.decode i.val), ?_⟩
  intro x ok
  obtain ⟨bound, back⟩ := book.packed x ok
  simp [store, Nat.lt_of_lt_of_le bound room, back]

/-- Count a finite quotient of histories directly, including when
the history domain is infinite. The projection need only classify
observational equivalence. The reader can recover every answer by
running it on one representative of the decoded class. -/
theorem quotient_iff {allowed : Y → Prop} (project : Y → X) (observe : Y → A)
    (into : ∀ y, allowed y → legal (project y))
    (onto : ∀ x, legal x → ∃ y, allowed y ∧ project y = x)
    (same : ∀ y z, allowed y → allowed z → (observe y = observe z ↔ project y = project z)) :
    Fits allowed observe width ↔ n ≤ width := by
  obtain ⟨sample, valid⟩ := samples
    (admits := fun i : Fin n => fun y => allowed y ∧ project y = book.decode i.val)
    fun i => onto _ (book.unpacked _ i.isLt).1
  constructor
  · rintro ⟨store, read, correct⟩
    refine fit_codes (fun i => store (sample i)) ?_
    intro i j equal
    have left := valid i
    have right := valid j
    have eq := (same _ _ left.1 right.1).mp
      ((correct _ left.1).symm.trans ((congrArg read equal).trans (correct _ right.1)))
    have decode := left.2.symm.trans (eq.trans right.2)
    exact Fin.ext ((book.unpacked _ i.isLt).2.symm.trans
      ((congrArg book.rank decode).trans (book.unpacked _ j.isLt).2))
  · intro room
    let representative (x : X) :=
      if h : book.rank x < n then sample ⟨book.rank x, h⟩ else sample ⟨0, book.positive⟩
    obtain ⟨store, read, correct⟩ := book.fits (fun x => observe (representative x)) room
    refine ⟨store ∘ project, read, ?_⟩
    intro y ok
    have legal' := into y ok
    obtain ⟨bound, back⟩ := book.packed _ legal'
    have rep := valid ⟨book.rank (project y), bound⟩
    apply (correct _ legal').trans
    simp only [representative, bound, dite_true]
    exact (same _ _ rep.1 ok).mpr (rep.2.trans back)

/-- A reader already expressed on the quotient only needs to
separate its legal values. -/
theorem image_iff {allowed : Y → Prop} (project : Y → X) (observe : X → A)
    (into : ∀ y, allowed y → legal (project y))
    (onto : ∀ x, legal x → ∃ y, allowed y ∧ project y = x)
    (separate : ∀ x y, legal x → legal y → observe x = observe y → x = y) :
    Fits allowed (fun y => observe (project y)) width ↔ n ≤ width :=
  book.quotient_iff project (fun y => observe (project y)) into onto fun y z hy hz =>
    ⟨separate _ _ (into y hy) (into z hz), congrArg observe⟩

/-- Every legal index needs a different code if observations separate
the domain. The representation need not use the exhibited ranking. -/
theorem exact (observe : X → A)
    (separate : ∀ x y, legal x → legal y → observe x = observe y → x = y) :
    Fits legal observe width ↔ n ≤ width :=
  book.image_iff id observe (fun _ ok => ok) (fun x ok => ⟨x, ok, rfl⟩) separate

/-- Transport a ranking along inverse constructions on legal inputs. -/
def transport (allowed : Y → Prop) (project : Y → X) (expand : X → Y)
    (into : ∀ y, allowed y → legal (project y) ∧ expand (project y) = y)
    (onto : ∀ x, legal x → allowed (expand x) ∧ project (expand x) = x) :
    Ranking allowed n where
  rank y := book.rank (project y)
  decode i := expand (book.decode i)
  positive := book.positive
  packed y ok := by
    obtain ⟨valid, back⟩ := into y ok
    obtain ⟨bound, same⟩ := book.packed _ valid
    exact ⟨bound, (congrArg expand same).trans back⟩
  unpacked i bound := by
    obtain ⟨valid, same⟩ := book.unpacked i bound
    obtain ⟨ok, back⟩ := onto _ valid
    exact ⟨ok, (congrArg book.rank back).trans same⟩

end Ranking
end RTDB.Core.Encoding
