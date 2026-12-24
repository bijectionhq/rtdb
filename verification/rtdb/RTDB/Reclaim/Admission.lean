import RTDB.Reclaim.Kernel
import RTDB.Core.Encoding

set_option autoImplicit false

/-!
Physical admission of one immutable object before retirement settlement.
A bucket number names one nonempty provider destination. Absent reads
project to the initial register. The first successful admission creates
revision one. A probe may install the initial register without an edit.
-/

namespace RTDB.Reclaim.Admission

open Kernel.Reservation
open RTDB.Core.Encoding

abbrev State := Gate × Option Nat

def start : State := (.available 0 0, none)

inductive Edit where
  | admit
  | send
  | answer
  | ship (bucket : Nat)
  | close

/-- A proposal against one observed register. A stale conditional
replacement does not perform the proposed transition. -/
def propose (limit : Nat) (edit : Edit) : State → Option State
  | (.closed, _) => none
  | (.available revision debt, target) =>
    match edit with
    | .admit =>
      if revision + debt < limit then some (.available (revision + 1) debt, target) else none
    | .send =>
      if revision + debt + 2 ≤ limit then some (.available (revision + 1) (debt + 1), target) else none
    | .answer =>
      if 0 < debt ∧ revision < limit then some (.available (revision + 1) (debt - 1), target) else none
    | .ship bucket =>
      if revision + debt < limit then registerTransfer bucket (.available revision debt, target)
      else none
    | .close => if debt = 0 then some (.closed, target) else none

/-- One successful edit per revision. A selected bucket required at
least one edit independent of all outstanding creates. -/
def cost : Option Nat → Nat
  | none => 0
  | some _ => 1

def Valid (limit : Nat) : State → Prop
  | (.available revision debt, target) =>
    debt + cost target ≤ revision ∧ revision + debt ≤ limit
  | (.closed, target) => cost target ≤ limit

inductive Issued (limit : Nat) : State → Prop where
  | initial : Issued limit start
  | install {a b} (prior : Issued limit a) (edit : Edit) (cas : propose limit edit a = some b) :
    Issued limit b

variable {limit revision debt : Nat} {target : Option Nat} {a b : State} {edit : Edit}

/-- Forget the finite guard to reuse the existing transfer and
sampled-revision laws for arbitrary successful operations. -/
theorem gate (cas : propose limit edit a = some b) : CustodyChange a b := by
  obtain ⟨g, t⟩ := a
  cases g with
  | closed => simp [propose] at cas
  | available r n =>
    cases edit <;> simp only [propose] at cas <;> split at cas <;> try contradiction
    · cases Option.some.inj cas
      exact .ordinary (.admit _ _)
    · cases Option.some.inj cas
      exact .ordinary (.send _ _)
    · rename_i ok
      cases Option.some.inj cas
      cases n with
      | zero => exact False.elim (Nat.lt_irrefl 0 ok.1)
      | succ n => exact .ordinary (.answer _ _)
    · exact .ship cas
    · rename_i quiet
      cases Option.some.inj cas
      subst n
      exact .ordinary (.close _)

theorem sound (ok : Valid limit a) (cas : propose limit edit a = some b) : Valid limit b := by
  obtain ⟨g, t⟩ := a
  cases g with
  | closed => simp [propose] at cas
  | available r n =>
    simp only [Valid] at ok
    cases edit <;> simp only [propose, registerTransfer] at cas <;>
      repeat' first | split at cas | contradiction
    all_goals cases Option.some.inj cas
    all_goals simp only [Valid, cost] at ok ⊢
    all_goals first | constructor <;> omega | omega

theorem Issued.valid (issued : Issued limit a) : Valid limit a := by
  induction issued with
  | initial => simp [Valid, start, cost]
  | install _ _ cas ih => exact sound ih cas

private theorem admissions (bound : revision ≤ limit) :
    Issued limit (.available revision 0, none) := by
  induction revision with
  | zero => exact .initial
  | succ r ih =>
    exact .install (ih (by omega)) .admit (by simp [propose, show r < limit by omega])

private theorem issueOpen (ok : Valid limit (.available revision debt, target)) :
    Issued limit (.available revision debt, target) := by
  simp only [Valid] at ok
  induction debt generalizing revision with
  | zero =>
    cases target with
    | none => exact admissions (by omega)
    | some bucket =>
      simp only [cost] at ok
      cases revision with
      | zero => exact False.elim (by omega)
      | succ r =>
        exact .install (admissions (limit := limit) (revision := r) (by omega)) (.ship bucket)
          (by simp [propose, registerTransfer, show r < limit by omega])
  | succ n ih =>
    cases revision with
    | zero => exact False.elim (by omega)
    | succ r =>
      exact .install (ih (revision := r) (by constructor <;> omega)) .send
        (by simp [propose, show r + n + 2 ≤ limit by omega])

/-- The arithmetic validator recognizes precisely the reachable
records at any finite limit, including zero and exact exhaustion. -/
theorem reachable : Issued limit a ↔ Valid limit a := by
  refine ⟨Issued.valid, ?_⟩
  obtain ⟨g, t⟩ := a
  cases g with
  | available => exact issueOpen
  | closed =>
    intro bound
    have issued : Issued limit (.available (cost t) 0, t) := issueOpen (by
      simp only [Valid] at bound ⊢
      constructor <;> omega)
    exact .install issued .close (by simp [propose])

/-- A register with unanswered sends may also close where no reader takes
what they store: no key opens it, or each reader asks for the name after
it read the object (`late_untaken`). That close stays within the limit, like every other. -/
theorem abandoned (issued : Issued limit (.available revision debt, target)) :
    Issued limit (.closed, target) := by
  have ok := issued.valid
  apply reachable.mpr
  simp only [Valid] at ok ⊢
  omega

/-- The answer to a send that outlived the close is refused, so its
upload is never published. -/
theorem late_answer : propose limit .answer (.closed, target) = none := rfl

/-- Attempt a repeated edit until the first refusal. The empty
sequence returns its starting state. -/
def batch (limit : Nat) (edit : Edit) : Nat → State → Option State
  | 0, s => some s
  | n + 1, s => (propose limit edit s).bind (batch limit edit n)

theorem drain_exact (r : Nat) (within : r ≤ limit) (n : Nat) :
    batch limit .answer n (.available r n, target) =
      if r + n ≤ limit then some (.available (r + n) 0, target) else none := by
  induction n generalizing r with
  | zero => simp [batch, within]
  | succ n ih =>
    by_cases room : r < limit
    · simp only [batch, propose, Nat.zero_lt_succ, room, and_self, ite_true, Nat.add_sub_cancel,
        Option.bind_some, ih _ room]
      rw [show r + 1 + n = r + (n + 1) by omega]
    · simp [batch, propose, room, show ¬r + (n + 1) ≤ limit by omega]

/-- A send fits exactly when all resulting replies could be recorded.
This includes the final revision, where even the send cannot fit. -/
theorem capacity :
    (propose limit .send (.available revision debt, target)).isSome =
      (batch limit .answer (debt + 1) (.available (revision + 1) (debt + 1), target)).isSome := by
  by_cases room : revision < limit
  · rw [drain_exact _ room]
    simp only [propose]
    split <;> split <;> first | rfl | omega
  · simp [batch, propose, show ¬ revision + debt + 2 ≤ limit by omega,
      show ¬ revision + 1 < limit by omega]

/-- With one slot left, a create would fit by itself and strand its
answer. A non-sending admission can still use that slot. -/
theorem last (r : Nat) :
    propose (r + 1) .admit (.available r 0, target) = some (.available (r + 1) 0, target) ∧
    propose (r + 1) .send (.available r 0, target) = none ∧
    propose (r + 1) .answer (.available (r + 1) 1, target) = none := by
  simp [propose]

/-- Index the trace by delivered successes, with a stutter for any
uninstalled proposal, refused request or step at a different name. -/
def advance (limit : Nat) (s : State) : Option Edit → State
  | none => s
  | some e => (propose limit e s).getD s

theorem advance_step (limit : Nat) (s : State) (event : Option Edit) :
    CustodyChange s (advance limit s event) := by
  have stay : CustodyChange s s := .ordinary (.unchanged _)
  cases event with
  | none => exact stay
  | some e =>
    simp only [advance]
    cases cas : propose limit e s with
    | none => exact stay
    | some next => exact gate cas

/-- No later event opens a closed name again. -/
theorem closed_stays {history : Nat → State} {event : Nat → Option Edit}
    (run : ∀ t, history (t + 1) = advance limit (history t) (event t))
    {t last : Nat} (order : t ≤ last) (closed : (history t).1 = .closed) :
    (history last).1 = .closed := by
  induction order with
  | refl => exact closed
  | @step i _ ih =>
    show (history (i + 1)).1 = .closed
    obtain ⟨dest, same⟩ : ∃ dest, history i = (.closed, dest) := ⟨(history i).2, Prod.ext ih rfl⟩
    rw [run, same]
    cases event i <;> rfl

/-- A reader takes the object that it read only where the name is open when
it asks for it. -/
def Takes (history : Nat → State) (asked : Nat) : Prop := (history asked).1 ≠ .closed

/-- An object that arrives after the close is read after the close, so a
reader that asks after its read never takes it. -/
theorem late_untaken {history : Nat → State} {event : Nat → Option Edit}
    (run : ∀ t, history (t + 1) = advance limit (history t) (event t))
    {close arrived read asked : Nat} (closed : (history close).1 = .closed)
    (late : close ≤ arrived) (seen : arrived ≤ read) (after : read ≤ asked) :
    ¬ Takes history asked := fun takes =>
  takes (closed_stays run (Nat.le_trans late (Nat.le_trans seen after)) closed)

private theorem fixed {s t : State} (change : CustodyChange s t)
    (same : s.1 = t.1) : s = t := by
  cases change with
  | ordinary => exact Prod.ext same rfl
  | ship cas =>
    obtain ⟨g, dest⟩ := s
    cases g with
    | closed => simp [registerTransfer] at cas
    | available r n =>
      simp only [registerTransfer] at cas
      split at cas
      · cases Option.some.inj cas
        exact False.elim ((Nat.ne_of_lt (Nat.lt_succ_self r)) (Gate.available.inj same).1)
      · contradiction

/-- A successful close compares the observed revision with that of a
quiescent open register. Even if the provider derives comparison tags
from contents, no different debt or bucket could have intervened. -/
theorem stale_probe (history : Nat → State) (event : Nat → Option Edit)
    (run : ∀ t, history (t + 1) = advance limit (history t) (event t))
    {sample last : Nat} (order : sample ≤ last)
    (old : (history sample).1 = .available revision debt)
    (compared : (history last).1 = .available revision 0) :
    debt = 0 ∧ ∀ t, sample ≤ t → t ≤ last → history t = history sample := by
  have steps (t : Nat) : CustodyChange (history t) (history (t + 1)) := by
    rw [run]
    exact advance_step _ _ _
  have edits (t : Nat) : Change (history t).1 (history (t + 1)).1 := (steps t).gate
  have stable (t : Nat) (lo : sample ≤ t) (hi : t ≤ last) :
      (history t).1 = .available revision debt := by
    rcases same_revision_debt (state := fun i => (history i).1) edits lo old with same | higher
    · exact same
    have impossible := revision_floor (state := fun i => (history i).1)
      edits hi (floor := revision + 1) higher
    simp [compared, AtLeast] at impossible
    exact False.elim (Nat.not_succ_le_self _ impossible)
  refine ⟨(Gate.available.inj ((stable last order (Nat.le_refl _)).symm.trans compared)).2, ?_⟩
  intro t lo hi
  induction lo with
  | refl => rfl
  | @step i prior ih =>
    have inside := Nat.le_trans (Nat.le_succ i) hi
    have unchanged := fixed (steps i) ((stable i prior inside).trans (stable _ (Nat.le.step prior) hi).symm)
    exact unchanged.symm.trans (ih inside)

/-- An attempted retry answers its own send only if it was admitted.
A refused attempt leaves the register unchanged. -/
def retry (limit : Nat) (s : State) : State :=
  ((propose limit .send s).bind (propose limit .answer)).getD s

def repeatRetry (limit : Nat) (s : State) : Nat → State
  | 0 => s
  | n + 1 => retry limit (repeatRetry limit s n)

/-- An unanswered send still blocks closing after any number of
fully answered retries, including a suffix of capacity refusals. -/
theorem lost (blocked : 0 < debt) (count : Nat) :
    propose limit .close (repeatRetry limit (.available revision debt, target) count) = none := by
  have pending (k : Nat) : ∃ r, repeatRetry limit (.available revision debt, target) k =
      (.available r debt, target) := by
    induction k with
    | zero => exact ⟨revision, rfl⟩
    | succ k ih =>
      obtain ⟨r, before⟩ := ih
      rw [repeatRetry, before]
      by_cases fits : r + debt + 2 ≤ limit
      · exact ⟨r + 2, by simp [retry, propose, fits, show r + 1 < limit by omega]⟩
      · exact ⟨r, by simp [retry, propose, fits]⟩
  obtain ⟨r, same⟩ := pending count
  rw [same]
  simp [propose, Nat.ne_of_gt blocked]

/-! ## Information in a reachable local open record

The only probes ask whether a run of k admissions or a run of k
definite replies could fit. They interrogate the transition, without
authorizing a caller to invent replies. Neither counter is returned.
-/

abbrev Pair := Nat × Nat

def localOpen (limit : Nat) (p : Pair) : Prop :=
  Issued limit (.available p.1 p.2, none)

theorem legal (limit : Nat) (p : Pair) :
    localOpen limit p ↔ p.2 ≤ p.1 ∧ p.1 + p.2 ≤ limit := by
  simp [localOpen, reachable, Valid, cost]

def probe (limit : Nat) (p : Pair) (k : Nat) : Bool × Bool :=
  let initial : State := (.available p.1 p.2, none)
  ((batch limit .answer k initial).isSome, (batch limit .admit k initial).isSome)

private theorem answer_run (r n : Nat) (room : r + n ≤ limit) (k : Nat) :
    (batch limit .answer k (.available r n, target)).isSome = decide (k ≤ n) := by
  induction k generalizing r n with
  | zero => simp [batch]
  | succ k ih =>
    cases n with
    | zero => simp [batch, propose]
    | succ n =>
      have fits : r < limit := by omega
      simp only [batch, propose, Nat.zero_lt_succ, fits, and_self, ite_true, Nat.add_sub_cancel,
        Option.bind_some, Nat.succ_le_succ_iff]
      exact ih _ _ (by omega)

private theorem admit_run (r n : Nat) (room : r + n ≤ limit) (k : Nat) :
    (batch limit .admit k (.available r n, target)).isSome = decide (k ≤ limit - (r + n)) := by
  induction k generalizing r with
  | zero => simp [batch]
  | succ k ih =>
    by_cases fits : r + n < limit
    · simp only [batch, propose, fits, ite_true, Option.bind_some]
      rw [ih _ (by omega)]
      apply decide_eq_decide.mpr
      constructor <;> omega
    · simp [batch, propose, fits, show ¬k + 1 ≤ limit - (r + n) by omega]

theorem probe_exact {p : Pair} (ok : localOpen limit p) (k : Nat) :
    probe limit p k = (decide (k ≤ p.2), decide (k ≤ limit - (p.1 + p.2))) := by
  have room := ((legal _ _).mp ok).2
  simp only [probe, answer_run _ _ room, admit_run _ _ room]

/-- Admission refusals determine remaining capacity. Reply refusals
determine outstanding debt. Together they recover the whole record. -/
theorem distinguish {x y : Pair} (hx : localOpen limit x) (hy : localOpen limit y) :
    probe limit x = probe limit y ↔ x = y := by
  refine ⟨?_, congrArg (probe limit)⟩
  intro same
  have agree (k : Nat) := (probe_exact hx k).symm.trans ((congrFun same k).trans (probe_exact hy k))
  have a := congrArg Prod.fst (agree x.2)
  have b := congrArg Prod.fst (agree y.2)
  have c := congrArg Prod.snd (agree (limit - (x.1 + x.2)))
  have d := congrArg Prod.snd (agree (limit - (y.1 + y.2)))
  simp only [Nat.le_refl, decide_true, Bool.true_eq, decide_eq_true_eq] at a b c d
  have l := ((legal _ _).mp hx).2
  have r := ((legal _ _).mp hy).2
  exact Prod.ext (by omega) (by omega)

private def rectangle (m : Nat) (pos : 0 < m) :
    Ranking (fun p : Pair => p.1 < m ∧ p.2 < m + 1) (m * (m + 1)) where
  rank p := p.2 + (m + 1) * p.1
  decode i := (i / (m + 1), i % (m + 1))
  positive := Nat.mul_pos pos (Nat.succ_pos m)
  packed p ok := by
    obtain ⟨x, y⟩ := p
    have low : x < m := ok.1
    have high : y < m + 1 := ok.2
    have row : (y + (m + 1) * x) / (m + 1) = x := by
      rw [Nat.add_mul_div_left _ _ (Nat.succ_pos m), Nat.div_eq_of_lt high, Nat.zero_add]
    have cell : (y + (m + 1) * x) % (m + 1) = y := by
      rw [Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt high]
    exact ⟨(Nat.div_lt_iff_lt_mul (Nat.succ_pos m)).mp (by rw [row]; exact low), Prod.ext row cell⟩
  unpacked i bound :=
    ⟨⟨(Nat.div_lt_iff_lt_mul (Nat.succ_pos m)).mpr bound, Nat.mod_lt i (Nat.succ_pos m)⟩,
      Nat.mod_add_div i (m + 1)⟩

private def place (m : Nat) (p : Pair) : Pair :=
  if p.1 < m then (p.2, p.1 + 1) else (2 * m - 1 - p.1, p.2)

private def unpack (m : Nat) (p : Pair) : Pair :=
  if p.1 < p.2 then (p.2 - 1, p.1) else (2 * m - 1 - p.1, p.2)

/-- Split the legal triangle at revision m. Lower revisions fill the
cells strictly above the diagonal. Reflecting the higher revisions
fills the diagonal and every remaining cell. -/
def records (m : Nat) (pos : 0 < m) :
    Ranking (localOpen (2 * m - 1)) (m * (m + 1)) := by
  refine (rectangle m pos).transport _ (place m) (unpack m) ?_ ?_
  · rintro ⟨r, n⟩ ok
    rw [legal] at ok
    simp only at ok
    by_cases low : r < m
    · simp [place, unpack, low, show n < r + 1 by omega]
      repeat' first | apply And.intro | omega
    · simp [place, unpack, low, show ¬2 * m - 1 - r < n by omega]
      repeat' first | apply And.intro | omega
  · rintro ⟨x, y⟩ ok
    simp only at ok
    rw [legal]
    by_cases small : x < y
    · simp [place, unpack, small, show y - 1 < m by omega]
      repeat' first | apply And.intro | omega
    · simp [place, unpack, small, show ¬2 * m - 1 - x < m by omega]
      repeat' first | apply And.intro | omega

theorem exact_codes (m width : Nat) (pos : 0 < m) :
    Fits (localOpen (2 * m - 1)) (probe (2 * m - 1)) width ↔ m * (m + 1) ≤ width :=
  (records m pos).exact _ fun _ _ hx hy => (distinguish hx hy).mp

/-- Two 64-bit counters encode exactly 2^63 · (2^63 + 1) observable
local open states, with a least fixed-width budget of 127 bits. -/
theorem counter_bits (bits : Nat) :
    Fits (localOpen (2 ^ 64 - 1)) (probe (2 ^ 64 - 1)) (2 ^ bits) ↔ 127 ≤ bits := by
  rw [show 2 ^ 64 - 1 = 2 * 2 ^ 63 - 1 by decide, exact_codes _ _ (by decide)]
  constructor
  · intro enough
    apply Nat.le_of_not_gt
    intro small
    have bound := (bits_order bits 126).mpr (Nat.le_of_lt_succ small)
    omega
  · intro enough
    have bound := (bits_order 127 bits).mpr enough
    omega

end RTDB.Reclaim.Admission
