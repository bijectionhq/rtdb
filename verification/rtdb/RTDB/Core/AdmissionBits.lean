import RTDB.Core.AdmissionQuotient

/-!
For each n, a single order map admits 2^n distinguishable histories of
length n+1 at the same floor and final stamp. One probe per variable slot
is sufficient. The only decisions used are durable refusals. The word
decoder here is specific to this family.
-/
set_option autoImplicit false

namespace RTDB.Core.Resolve.Retained.AdmissionBits
open RTDB.Core.Resolve.Retained

variable {A : Type}

def ticket (i : Nat) : Slot := ⟨none, none, none, false, List.replicate i 0, none⟩

theorem ticket_eq (i j : Nat) : ticket i = ticket j ↔ i = j := by
  refine ⟨fun h => ?_, congrArg _⟩
  simpa [ticket] using congrArg (fun k : Slot => k.ticket.length) h

def issue (A : Type) : Orders A :=
  fun p => some (admissionTurn A (ticket (p-1)) (p-1) 0)

def put (A : Type) (i : Nat) := admissionProbe A (ticket i) i 0

def samples (A : Type) (w : Nat) : Nat → List (Event A)
  | 0 => []
  | i+1 => samples A w i ++ [if w.testBit i then .tx (put A i) else .restore 0 0]

theorem samples_length (w n : Nat) : (samples A w n).length = n := by
  induction n <;> simp [samples, *]

private def Below (s : State A) (i : Nat) : Prop :=
  s.lastTx = none ∨ ∃ p ≤ i, s.lastTx = some (p, 0)

private theorem add (s : State A) (i : Nat) (head : Below s i) (free : admissible s (ticket i)) :
    Serialized (issue A) s [.tx (put A i)] := by
  have cut : acceptsCut s.lastTx i 0 := by
    rcases head with h | ⟨p, le, h⟩
    · rw [h]; trivial
    · rw [h]; exact ⟨le, Int.le_refl _, fun _ => rfl⟩
  exact (admission_probe_iff s (ticket i) i 0).mpr ⟨free, cut⟩

theorem samples_spec (A : Type) (w n : Nat) :
    let es := samples A w n
    let s := project es
    Serialized (issue A) (project []) es ∧ s.floor = none ∧
    (s.lastTx = none ∨ ∃ p ≤ n, s.lastTx = some (p, 0)) ∧
    ∀ j, admissible s (ticket j) ↔ n ≤ j ∨ w.testBit j = false := by
  induction n with
  | zero =>
    exact ⟨trivial, rfl, Or.inl rfl, fun j =>
      ⟨fun _ => Or.inl (Nat.zero_le _), fun _ => ⟨rfl, rfl⟩⟩⟩
  | succ i ih =>
    obtain ⟨prior, floor, head, bits⟩ := ih
    let s := project (samples A w i)
    have free : admissible s (ticket i) := (bits i).mpr (.inl (Nat.le_refl _))
    dsimp only [samples]
    rw [serialized_append]
    simp only [project, List.foldl_append, List.foldl_cons, List.foldl_nil]
    cases bit : w.testBit i with
    | false =>
      change (_ ∧ Serialized _ s [.restore 0 0]) ∧ (step s (.restore 0 0)).floor = none ∧
        Below (step s (.restore 0 0)) (i+1) ∧ ∀ j,
          admissible (step s (.restore 0 0)) (ticket j) ↔ _
      refine ⟨⟨prior, trivial, trivial⟩, floor, ?_, fun j => ?_⟩
      · rcases head with h | ⟨p, le, h⟩
        · exact Or.inl h
        · exact Or.inr ⟨p, Nat.le_succ_of_le le, h⟩
      · have kept : admissible (step s (.restore 0 0)) (ticket j) ↔ admissible s (ticket j) := by
          simp [step, redact, admissible]
        rw [kept, bits]
        by_cases same : i = j
        · subst j; simp [bit]
        · have shift : i ≤ j ↔ i+1 ≤ j := by omega
          simp [shift]
    | true =>
      change (_ ∧ Serialized _ s [.tx (put A i)]) ∧ (step s (.tx (put A i))).floor = none ∧
        Below (step s (.tx (put A i))) (i+1) ∧ ∀ j,
          admissible (step s (.tx (put A i))) (ticket j) ↔ _
      refine ⟨⟨prior, add s i head free⟩, ?_, ?_, fun j => ?_⟩
      · rw [step, ite_eq_left (show admissible s (put A i).request.slot from free)]
        exact floor
      · rw [step, ite_eq_left (show admissible s (put A i).request.slot from free)]
        exact Or.inr ⟨i+1, Nat.le_refl _, rfl⟩
      · rw [admissible_after_tx (x := put A i) free]
        change admissible s (ticket j) ∧ ticket i ≠ ticket j ↔ _
        rw [bits, ne_eq, ticket_eq]
        by_cases same : i = j
        · subst j; simp [bit]
        · have shift : i ≤ j ↔ i+1 ≤ j := by omega
          simp [same, shift]

/-- The extra slot fixes a common final stamp even for the empty word. -/
def history (A : Type) (n : Nat) (w : Fin (2 ^ n)) :=
  samples A w.val n ++ [.tx (put A n)]

theorem history_spec (A : Type) (n : Nat) (w : Fin (2 ^ n)) :
    let es := history A n w
    let s := project es
    Serialized (issue A) (project []) es ∧ es.length = n + 1 ∧ s.floor = none ∧
    s.lastTx = some (n+1, 0) ∧ ∀ j, admissible s (ticket j) ↔
      (n ≤ j ∨ w.val.testBit j = false) ∧ n ≠ j := by
  obtain ⟨prior, floor, head, bits⟩ := samples_spec A w.val n
  let s := project (samples A w.val n)
  have free : admissible s (put A n).request.slot := (bits n).mpr (.inl (Nat.le_refl _))
  have app : project (history A n w) = step s (.tx (put A n)) := by
    simp [project, history, List.foldl_append, s]
  dsimp only
  rw [app]
  refine ⟨(serialized_append _ _ _ _).mpr ⟨prior, add s n head free⟩,
    by simp [history, samples_length], ?_, ?_, fun j => ?_⟩
  · rw [step, ite_eq_left free]; exact floor
  · rw [step, ite_eq_left free]; rfl
  · rw [admissible_after_tx free]
    change admissible s (ticket j) ∧ ticket n ≠ ticket j ↔ _
    rw [bits, ne_eq, ticket_eq]

def probe (A : Type) (n : Nat) (w : Fin (2 ^ n)) (j : Fin n) :=
  Serialized (fun _ => some (admissionTurn A (ticket j.val) (n+1) 0))
    (project (history A n w)) [.tx (admissionProbe A (ticket j.val) (n+1) 0)]

theorem probe_iff (A : Type) (n : Nat) (w : Fin (2 ^ n)) (j : Fin n) :
    probe A n w j ↔ w.val.testBit j.val = false := by
  obtain ⟨_, _, _, head, bits⟩ := history_spec A n w
  unfold probe
  rw [admission_probe_iff, head, bits]
  simp [acceptsCut, Nat.not_le_of_lt j.isLt, Nat.ne_of_gt j.isLt]

/-- Agreement on these n probes alone determines the original word. -/
theorem distinguish (A : Type) {n : Nat} {w v : Fin (2 ^ n)}
    (same : ∀ j, probe A n w j ↔ probe A n v j) : w = v := by
  apply Fin.ext
  apply Nat.eq_of_testBit_eq
  intro i
  by_cases live : i < n
  · have eq := same ⟨i, live⟩
    rw [probe_iff, probe_iff] at eq
    change (w.val.testBit i = false ↔ v.val.testBit i = false) at eq
    cases l : w.val.testBit i <;> cases r : v.val.testBit i <;> simp [l, r] at eq ⊢
  · have le : 2^n ≤ 2^i := Nat.pow_le_pow_right (by decide) (Nat.le_of_not_gt live)
    rw [Nat.testBit_lt_two_pow (Nat.lt_of_lt_of_le w.isLt le),
      Nat.testBit_lt_two_pow (Nat.lt_of_lt_of_le v.isLt le)]

/-- Even a representation that reconstructs its answers by replay needs
at least 2^n distinguishable pre-query states. -/
theorem lower_bound (A S : Type) (n : Nat) (retain : List (Event A) → S)
    (answer : S → Fin n → Prop)
    (correct : ∀ w j, answer (retain (history A n w)) j ↔ probe A n w j) :
    ∀ w v, retain (history A n w) = retain (history A n v) → w = v := by
  intro w v eq
  apply distinguish A
  intro j
  rw [← correct, ← correct, eq]

private def mask (s : State A) : Nat → Nat
  | 0 => 0
  | j+1 => if admissible s (ticket j) then mask s j else mask s j ||| 2 ^ j

private theorem bit (s : State A) (n i : Nat) :
    (mask s n).testBit i = true ↔ i < n ∧ ¬ admissible s (ticket i) := by
  induction n with
  | zero => simp [mask]
  | succ n ih =>
    rw [mask]
    by_cases same : n = i
    · subst n
      by_cases ok : admissible s (ticket i) <;> simp [ok, ih]
    · have shift : i < n+1 ↔ i < n := by omega
      split <;> simp [ih, shift, same]

/-- Retention reads just the n named eligibility decisions and emits
one bounded word. Its input contains no history code or original word. -/
def encode (n : Nat) (s : State A) : Fin (2 ^ n) :=
  ⟨mask s n % (2 ^ n), Nat.mod_lt _ (Nat.pow_pos (by decide))⟩

theorem encode_history (A : Type) (n : Nat) (w : Fin (2 ^ n)) :
    encode n (project (history A n w)) = w := by
  obtain ⟨_, _, _, _, keys⟩ := history_spec A n w
  apply Fin.ext
  apply Nat.eq_of_testBit_eq
  intro i
  simp only [encode, Nat.testBit_mod_two_pow]
  by_cases live : i < n
  · have eq := bit (project (history A n w)) n i
    simp [keys, live, Nat.not_le_of_lt live, Nat.ne_of_gt live] at eq
    simpa [live] using eq
  · have le : 2^n ≤ 2^i := Nat.pow_le_pow_right (by decide) (Nat.le_of_not_gt live)
    simp [live, Nat.testBit_lt_two_pow (Nat.lt_of_lt_of_le w.isLt le)]

/-- Replaying the word is one sufficient decoder for every schedule.
The lower bound already holds for the much smaller probe language. -/
theorem schedules (n : Nat) (w : Fin (2 ^ n)) (orders : Orders A) (es : List (Event A)) :
    let s := project (history A n w)
    Serialized orders (project (history A n (encode n s))) es ↔ Serialized orders s es := by
  dsimp only
  rw [encode_history]

/-- A finite representation correct for the named probes alone already
requires at least one separate state per word. -/
theorem finite_lower (A : Type) (n m : Nat) (retain : List (Event A) → Fin m)
    (answer : Fin m → Fin n → Prop)
    (correct : ∀ w j, answer (retain (history A n w)) j ↔ probe A n w j) :
    2^n ≤ m := by
  let code := fun w => retain (history A n w)
  have different : ((List.finRange (2^n)).map code).Nodup :=
    List.Pairwise.map code
      (fun w v ne eq => ne (lower_bound A _ n retain answer correct w v eq))
      (List.nodup_finRange _)
  have covered : (List.finRange (2^n)).map code ⊆ List.finRange m :=
    fun {x} _ => List.mem_finRange x
  simpa using different.length_le_of_subset covered

/-- Exact fixed-width capacity for all mixed schedules after a family
history. The answer function has access only to the retained word, the
future orders and the offered events. -/
theorem bit_capacity (A : Type) (n bits : Nat) :
    (∃ (retain : List (Event A) → Fin (2^bits))
       (answer : Fin (2^bits) → Orders A → List (Event A) → Prop),
      ∀ w orders es, answer (retain (history A n w)) orders es ↔
        Serialized orders (project (history A n w)) es) ↔ n ≤ bits := by
  constructor
  · rintro ⟨retain, answer, correct⟩
    have many := finite_lower A n _ retain
      (fun code j => answer code (fun _ => some (admissionTurn A (ticket j.val) (n+1) 0))
        [.tx (admissionProbe A (ticket j.val) (n+1) 0)])
      (fun w _ => correct w _ _)
    exact Nat.le_of_not_gt fun lt =>
      Nat.not_lt_of_ge many (Nat.pow_lt_pow_right (by decide) lt)
  · intro enough
    let write := fun (es : List (Event A)) =>
      (encode n (project es)).castLE (Nat.pow_le_pow_right (by decide) enough)
    let read := fun (code : Fin (2^bits)) =>
      (⟨code.val % (2^n), Nat.mod_lt _ (Nat.pow_pos (by decide))⟩ : Fin (2^n))
    refine ⟨write, fun code orders es =>
      Serialized orders (project (history A n (read code))) es, ?_⟩
    intro w orders es
    have roundtrip : read (write (history A n w)) = w := by
      unfold write
      rw [encode_history]
      exact Fin.ext (Nat.mod_eq_of_lt w.isLt)
    simp only [roundtrip]

end RTDB.Core.Resolve.Retained.AdmissionBits
