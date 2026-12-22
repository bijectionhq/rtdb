import RTDB.Reclaim.CatalogInventory

set_option autoImplicit false

/-!
A publication may meet a permanent refusal after a predecessor uploaded
an orphan and collection closed its name. Child keys expose their ordinal.
Top keys expose no counter, so even a top-only publication may need to
move repeatedly. A different immutable winner is a separate, final answer.
-/

namespace RTDB.Reclaim.CatalogRetry

open CatalogInventory

/-- Only names in the destination directory are relevant. Other objects
can add work to the scan without consuming a child ordinal. -/
inductive Key (α : Type) where
  | child (ordinal : Nat)
  | top (name : α)
  | other
  deriving DecidableEq

def mark {α : Type} : Key α → Nat
  | .child i => i + 1
  | _ => 0

/-- The scan is needed only after the first terminal refusal. Its input
counter already includes the original, possibly unwritten preparation. -/
structure Plan where
  base : Nat
  width : Nat
  observed : Nat

def plan {α : Type} (base width : Nat) (rows : List (Key α)) : Plan :=
  ⟨base, width, least rows (base + width) mark⟩

namespace Plan

def step (p : Plan) := max 1 p.width

def start (p : Plan) : Nat → Nat
  | 0 => p.base
  | i + 1 => max (p.start i + p.step) p.observed

def finish (p : Plan) (i : Nat) := p.start i + p.width

/-- Translated intervals are disjoint, cover every observed child and
advance the top counter strictly, including when the width is zero. -/
def Allowed (p : Plan) (previous next : Nat) :=
  previous + p.width ≤ next ∧ p.observed ≤ next ∧ previous < next

variable {p : Plan} {i j bound : Nat}

theorem least_start :
    p.start (i + 1) ≤ bound ↔ p.Allowed (p.start i) bound := by
  rw [start, step, ← Nat.add_max_add_left, Nat.max_le, Nat.max_le]
  exact ⟨fun ⟨⟨lt, room⟩, seen⟩ => ⟨room, seen, lt⟩, fun ⟨room, seen, lt⟩ => ⟨⟨lt, room⟩, seen⟩⟩

theorem next (p : Plan) (i : Nat) : p.Allowed (p.start i) (p.start (i + 1)) :=
  least_start.mp (Nat.le_refl _)

/-- A different schedule may leave extra holes but cannot reclaim a
slot by moving one of its earlier attempts farther ahead. -/
theorem optimal (x : Nat → Nat) (initial : p.base ≤ x 0)
    (legal : ∀ i, p.Allowed (x i) (x (i + 1))) (k : Nat) : p.start k ≤ x k := by
  induction k with
  | zero => exact initial
  | succ k ih =>
    obtain ⟨space, seen, growth⟩ := legal k
    exact least_start.mpr ⟨Nat.le_trans (Nat.add_le_add_right ih _) space, seen,
      Nat.lt_of_le_of_lt ih growth⟩

theorem offset (p : Plan) (i : Nat) :
    p.start (i + 1) = max (p.base + p.step) p.observed + i * p.step := by
  induction i with
  | zero => simp [start]
  | succ i ih =>
    rw [start, ih, Nat.succ_mul, ← Nat.add_assoc]
    exact Nat.max_eq_left (by omega)

theorem grows (earlier : i < j) : p.start i < p.start j := by
  induction j with
  | zero => omega
  | succ j ih =>
    rcases Nat.eq_or_lt_of_le (Nat.le_of_lt_succ earlier) with rfl | lt
    · exact (next p i).2.2
    · exact Nat.lt_trans (ih lt) (next p j).2.2

theorem disjoint (earlier : i < j) : p.finish i ≤ p.start j := by
  have h := (next p i).1
  unfold finish
  rcases Nat.eq_or_lt_of_le earlier with eq | lt
  · rw [← eq]
    exact h
  · exact Nat.le_trans h (Nat.le_of_lt (grows lt))

theorem launched (earlier : i < j) : p.finish i < p.finish j :=
  Nat.add_lt_add_right (grows earlier) _

end Plan

variable {α : Type} {rows : List (Key α)} {p : Plan} {base width i j cap : Nat}

/-- A shifted attempt cannot meet another listed child. The listing
also covers earlier attempts outside the selected source image. -/
theorem clears {ordinal : Nat} (listed : Key.child ordinal ∈ rows) :
    ordinal < (plan base width rows).start (i + 1) := by
  have charged := (covers (rows := rows) (floor := base + width) (x := mark)).2 _ listed
  exact Nat.le_trans charged (Plan.next (plan base width rows) i).2.1

/-- A preparation need not materialize every ordinal. The interval
overapproximates possible child addresses and contains no top key. -/
def Uses (p : Plan) (tag : Nat → α) (i : Nat) : Key α → Prop
  | .child k => p.start i ≤ k ∧ k < p.finish i
  | .top a => tag (p.finish i) = a
  | .other => False

/-- Opaque names for genuinely different top images must differ. The
storage assumption is restricted to this publication and legal counts. -/
def Distinct (tag : Nat → α) (cap : Nat) :=
  ∀ a b, a < b → b ≤ cap → tag a ≠ tag b

variable {tag : Nat → α} {key : Key α}

theorem separate (distinct : Distinct tag cap) (earlier : i < j)
    (room : p.finish j ≤ cap) (left : Uses p tag i key) (right : Uses p tag j key) : False := by
  cases key with
  | other => exact left
  | child k =>
    have h := p.disjoint earlier
    exact Nat.not_lt_of_ge (Nat.le_trans h right.1) left.2
  | top a => exact distinct _ _ (p.launched earlier) room (left.trans right.symm)

/-- Each permanent refusal needs a different row. Duplicate rows and
rows bearing names from unrelated cuts cannot help an adversary. -/
theorem paid {count : Nat} (distinct : Distinct tag cap)
    (blocked : ∀ k, k < count → p.finish k ≤ cap ∧ ∃ x ∈ rows, Uses p tag k x) :
    count ≤ rows.length := by
  induction count generalizing rows with
  | zero => exact Nat.zero_le _
  | succ k ih =>
    obtain ⟨room, x, mem, chosen⟩ := blocked k (Nat.lt_succ_self k)
    obtain ⟨prior, post, rfl⟩ := List.append_of_mem mem
    have earlier : k ≤ (prior ++ post).length := by
      apply ih
      intro i lt
      obtain ⟨fits, y, found, active⟩ := blocked i (Nat.lt_succ_of_lt lt)
      have ne : y ≠ x := fun eq => separate distinct lt room (eq ▸ active) chosen
      refine ⟨fits, y, ?_, active⟩
      simp only [List.mem_append, List.mem_cons] at found
      exact List.mem_append.mpr (found.imp_right (fun rest => rest.resolve_left ne))
    simp only [List.length_append, List.length_cons] at earlier ⊢
    omega

inductive Reply (α : Type) where
  | written
  | conflict
  | retired (key : Key α)

inductive Stop where
  | written
  | conflict
  | full
  | changed
  deriving DecidableEq

/-- Only a permanent refusal permits another attempt. The count of
observed rows bounds retries even when the listing is unstable. -/
def run (p : Plan) (cap : Nat) (answers : Nat → Reply α) (i fuel : Nat) : Nat × Stop :=
  match answers i with
  | .written => (i, .written)
  | .conflict => (i, .conflict)
  | .retired _ =>
    if cap < p.finish (i + 1) then (i, .full)
    else match fuel with
      | 0 => (i, .changed)
      | k + 1 => run p cap answers (i + 1) k

variable {answers : Nat → Reply α} {fuel : Nat} {out : Nat × Stop}

def Reason (p : Plan) (cap : Nat) (answers : Nat → Reply α) (last i : Nat) (s : Stop) : Prop :=
  match s with
  | .written => answers i = .written
  | .conflict => answers i = .conflict
  | .full => (∃ x, answers i = .retired x) ∧ cap < p.finish (i + 1)
  | .changed => (∃ x, answers i = .retired x) ∧ p.finish (i + 1) ≤ cap ∧ i = last

structure Trace (p : Plan) (cap : Nat) (answers : Nat → Reply α) (i last : Nat)
    (out : Nat × Stop) : Prop where
  lower : i ≤ out.1
  upper : out.1 ≤ last
  room : p.finish out.1 ≤ cap
  prior : ∀ k, i ≤ k → k < out.1 → ∃ x, answers k = .retired x
  final : Reason p cap answers last out.1 out.2

private theorem immediate {last : Nat} {s : Stop} (bound : i ≤ last)
    (room : p.finish i ≤ cap)
    (reason : Reason p cap answers last i s) :
    Trace p cap answers i last (i, s) :=
  ⟨Nat.le_refl _, bound, room, fun _ lo hi => False.elim (Nat.not_lt_of_ge lo hi), reason⟩

private theorem Trace.earlier {last : Nat} (h : Trace p cap answers (i + 1) last out)
    (first : answers i = .retired key) : Trace p cap answers i last out := by
  refine ⟨Nat.le_trans (Nat.le_succ _) h.lower, h.upper, h.room, ?_, h.final⟩
  intro k lo hi
  rcases Nat.eq_or_lt_of_le lo with rfl | lt
  · exact ⟨_, first⟩
  · exact h.prior _ lt hi

theorem trace (room : p.finish i ≤ cap) (fuel : Nat) :
    Trace p cap answers i (i + fuel) (run p cap answers i fuel) := by
  induction fuel generalizing i with
  | zero =>
    rw [run]
    cases h : answers i with
    | written | conflict => exact immediate (Nat.le_refl _) room h
    | retired x =>
      dsimp only
      split
      · exact immediate (Nat.le_refl _) room ⟨⟨_, h⟩, by assumption⟩
      · exact immediate (Nat.le_refl _) room ⟨⟨_, h⟩, by omega, rfl⟩
  | succ k ih =>
    rw [run]
    cases h : answers i with
    | written | conflict => exact immediate (Nat.le_add_right _ _) room h
    | retired x =>
      dsimp only
      split
      · exact immediate (Nat.le_add_right _ _) room ⟨⟨_, h⟩, by assumption⟩
      · rw [Nat.add_succ, ← Nat.succ_add]
        exact (ih (i := i + 1) (by omega)).earlier h

/-- A terminal reply supplies just its actual key, membership in the
inventory and use in that preparation. No progress is presumed. -/
def Accounted (p : Plan) (cap : Nat) (tag : Nat → α) (rows : List (Key α))
    (answers : Nat → Reply α) :=
  ∀ k x, p.finish k ≤ cap → answers k = .retired x → x ∈ rows ∧ Uses p tag k x

theorem Plan.monotone (le : i ≤ j) : p.finish i ≤ p.finish j := by
  rcases Nat.eq_or_lt_of_le le with rfl | lt
  · exact Nat.le_refl _
  · exact Nat.le_of_lt (p.launched lt)

theorem Trace.charged (h : Trace p cap answers 0 fuel out)
    (distinct : Distinct tag cap) (accounted : Accounted p cap tag rows answers)
    (final : ∃ x, answers out.1 = .retired x) : out.1 + 1 ≤ rows.length := by
  apply paid (p := p) distinct
  intro i lt
  have le := Nat.le_of_lt_succ lt
  have fits := Nat.le_trans (p.monotone le) h.room
  obtain ⟨x, refusal⟩ : ∃ x, answers i = .retired x := by
    rcases Nat.eq_or_lt_of_le le with eq | before
    · exact eq.symm ▸ final
    · exact h.prior _ (Nat.zero_le _) before
  exact ⟨fits, x, accounted i x fits refusal⟩

theorem Trace.stable (h : Trace p cap answers 0 rows.length out)
    (distinct : Distinct tag cap) (accounted : Accounted p cap tag rows answers) :
    out.2 ≠ .changed := by
  intro changed
  have reason := h.final
  rw [changed, Reason] at reason
  obtain ⟨terminal, _, last⟩ := reason
  have charged := h.charged distinct accounted terminal
  omega

/-- If every possible extra attempt fits, the only other outcome on a
stable inventory is an actual conflict. Such conflicts never retry. -/
theorem progress
    (distinct : Distinct tag cap) (accounted : Accounted p cap tag rows answers)
    (room : p.finish rows.length ≤ cap) :
    let result := run p cap answers 0 rows.length
    (result.2 = .written ∧ answers result.1 = .written) ∨
    (result.2 = .conflict ∧ answers result.1 = .conflict) := by
  have initial := Nat.le_trans (p.monotone (Nat.zero_le _)) room
  have checked := trace (answers := answers) initial rows.length
  rw [Nat.zero_add] at checked
  generalize result : run p cap answers 0 rows.length = out at checked ⊢
  have why := checked.final
  cases stop : out.2 with
  | written =>
    rw [stop, Reason] at why
    exact .inl ⟨stop, why⟩
  | conflict =>
    rw [stop, Reason] at why
    exact .inr ⟨stop, why⟩
  | full =>
    rw [stop, Reason] at why
    have fits := Nat.le_trans (p.monotone (checked.charged distinct accounted why.1)) room
    exact False.elim (Nat.not_lt_of_ge fits why.2)
  | changed => exact False.elim (checked.stable distinct accounted stop)

/-- A listing of only opaque top keys leaves the counter at the end of
the original preparation. Every candidate before index n is retired. -/
def plain (base width : Nat) : Plan := ⟨base, width, base + width⟩

def orphans (p : Plan) (n : Nat) : List (Key Nat) :=
  (List.range n).map fun i => .top (p.finish i)

def lost (p : Plan) (n i : Nat) : Reply Nat :=
  if i < n then .retired (.top (p.finish i)) else .written

theorem plain_finish (base width n : Nat) :
    (plain base width).finish n = base + n * max 1 width + width := by
  cases n with
  | zero => simp [Plan.finish, Plan.start, plain]
  | succ n =>
    rw [Plan.finish, Plan.offset]
    simp only [plain, Plan.step, Nat.succ_mul]
    rw [Nat.max_eq_left (Nat.add_le_add_left (Nat.le_max_right 1 width) base)]
    omega

theorem listed (base width n : Nat) :
    let p := plain base width
    (orphans p n).length = n ∧ plan base width (orphans p n) = p := by
  dsimp only
  constructor
  · simp [orphans]
  · have eq : least (orphans (plain base width) n) (base + width) mark = base + width := by
      refine Nat.le_antisymm (least_le.mpr ⟨Nat.le_refl _, ?_⟩) covers.1
      intro key mem
      obtain ⟨_, _, rfl⟩ := List.mem_map.mp mem
      exact Nat.zero_le _
    rw [plan, eq]
    rfl

theorem charged_tops (p : Plan) (cap n : Nat) :
    Distinct id cap ∧ Accounted p cap id (orphans p n) (lost p n) := by
  refine ⟨fun _ _ lt _ => Nat.ne_of_lt lt, ?_⟩
  intro i x _ h
  unfold lost at h
  split at h
  · rename_i earlier
    cases h
    exact ⟨List.mem_map.mpr ⟨i, List.mem_range.mpr earlier, rfl⟩, rfl⟩
  · cases h

private theorem lost_prefix {n : Nat} (room : p.finish n ≤ cap) (bound : i + fuel ≤ n) :
    run p cap (lost p n) i fuel = (i + fuel, if i + fuel < n then .changed else .written) := by
  induction fuel generalizing i with
  | zero =>
    rw [run, lost]
    by_cases earlier : i < n
    · have fits := Nat.le_trans (p.monotone (show i + 1 ≤ n from earlier)) room
      simp only [Nat.add_zero, ite_eq_left earlier, ite_eq_right (Nat.not_lt_of_ge fits)]
    · simp only [Nat.add_zero, ite_eq_right earlier]
  | succ k ih =>
    have earlier : i < n := by omega
    have fits := Nat.le_trans (p.monotone (show i + 1 ≤ n from earlier)) room
    rw [run, lost, ite_eq_left earlier]
    dsimp only
    rw [ite_eq_right (Nat.not_lt_of_ge fits)]
    have eq : i + 1 + k = i + (k + 1) := by omega
    rw [ih (i := i + 1) (by omega), eq]

/-- Every retry may be necessary. Merely storing opaque top names can
force this cost even for a checkpoint containing no new children. -/
theorem tight {n : Nat} (room : base + n * max 1 width + width ≤ cap) :
    let p := plain base width
    let blocked := orphans p n
    blocked.length = n ∧ plan base width blocked = p ∧
    Distinct id cap ∧ Accounted p cap id blocked (lost p n) ∧
    run p cap (lost p n) 0 n = (n, .written) ∧
    ∀ k, k < n → run p cap (lost p n) 0 k = (k, .changed) := by
  have fits : (plain base width).finish n ≤ cap := by rw [plain_finish]; exact room
  have inventory := listed base width n
  have stable := charged_tops (plain base width) cap n
  refine ⟨inventory.1, inventory.2, stable.1, stable.2, ?_, ?_⟩
  · simpa only [Nat.zero_add, Nat.lt_irrefl, ite_false] using
      lost_prefix (i := 0) (fuel := n) fits (by omega)
  · intro k lt
    simpa only [Nat.zero_add, ite_eq_left lt] using lost_prefix (i := 0) (fuel := k) fits (by omega)

/-- No reachable conflict may be passed over to try a different name. -/
theorem Trace.fatal (h : Trace p cap answers 0 fuel out)
    (collision : answers i = .conflict) : out.1 ≤ i := by
  apply Nat.le_of_not_gt
  intro later
  obtain ⟨_, closed⟩ := h.prior _ (Nat.zero_le _) later
  rw [collision] at closed
  cases closed

/-- Full means even a competing sequence of disjoint preparations
could not make room for this many retries under the same observations. -/
theorem Trace.full (h : Trace p cap answers 0 fuel out) (stopped : out.2 = .full)
    (x : Nat → Nat) (initial : p.base ≤ x 0)
    (legal : ∀ i, p.Allowed (x i) (x (i + 1))) :
    cap < x (out.1 + 1) + p.width := by
  have reason := h.final
  rw [stopped, Reason] at reason
  exact Nat.lt_of_lt_of_le reason.2 (Nat.add_le_add_right (p.optimal x initial legal _) _)

/-- Closing the last possible top also witnesses actual exhaustion.
All earlier tops were legal; no inaccessible placeholder was invented. -/
theorem last (fits : p.finish i ≤ cap) (limit : cap < p.finish (i + 1)) :
    run p cap (lost p (i + 1)) 0 (i + 1) = (i, Stop.full) := by
  have t := trace (answers := lost p (i + 1))
    (Nat.le_trans (p.monotone (Nat.zero_le _)) fits) (i + 1)
  rw [Nat.zero_add] at t
  generalize result : run p cap (lost p (i + 1)) 0 (i + 1) = answer at t ⊢
  have le : answer.1 ≤ i := by
    apply Nat.le_of_not_gt
    intro beyond
    exact Nat.not_lt_of_ge (Nat.le_trans (p.monotone beyond) t.room) limit
  have final := t.final
  cases stop : answer.2 with
  | written | conflict =>
    rw [stop, Reason, lost, ite_eq_left (Nat.lt_succ_of_le le)] at final
    cases final
  | full =>
    rw [stop, Reason] at final
    have eq : answer.1 = i := by
      rcases Nat.eq_or_lt_of_le le with eq | lt
      · exact eq
      · exact False.elim (Nat.not_lt_of_ge (Nat.le_trans (p.monotone lt) fits) final.2)
    exact Prod.ext eq stop
  | changed =>
    rw [stop, Reason] at final
    exact False.elim (Nat.not_lt_of_ge le (Nat.le_of_eq final.2.2.symm))

/-- If two different counters have the same physical top key, a
single listed row can permanently refuse two different attempts. -/
theorem shared_top :
    let rows := [Key.top 0]
    let p := plan 0 0 rows
    let blocked := fun (_ : Nat) => Reply.retired (Key.top 0)
    Accounted p 2 (fun _ => 0) rows blocked ∧ p.finish rows.length ≤ 2 ∧
    run p 2 blocked 0 rows.length = (1, .changed) := by
  refine ⟨?_, by decide, by decide⟩
  intro i x _ h
  cases h
  exact ⟨List.mem_cons_self, rfl⟩

/-- Both the address space and the observed rows bound the extra
attempts, even if a concurrent close invalidates the inventory. -/
theorem Plan.charged (p : Plan) (n : Nat) :
    p.base + n * p.step + p.width ≤ p.finish n := by
  cases n with
  | zero => simp [Plan.finish, Plan.start]
  | succ n =>
    rw [Plan.finish, Plan.offset, Nat.succ_mul]
    omega

theorem Plan.count (p : Plan) (n : Nat) : n ≤ p.finish n := by
  have positive : 1 ≤ p.step := Nat.le_max_left _ _
  have bound := Nat.mul_le_mul_left n positive
  rw [Nat.mul_one] at bound
  have := p.charged n
  omega

theorem Trace.cost (h : Trace p cap answers 0 fuel out) :
    out.1 ≤ fuel ∧ p.base + out.1 * p.step + p.width ≤ cap :=
  ⟨h.upper, Nat.le_trans (p.charged out.1) h.room⟩

/-- A saturating counter above the namespace capacity cannot truncate
a useful retry, even for an inventory with more rows than it can count. -/
theorem Trace.saturated {maximum : Nat} (h : Trace p cap answers 0 (min maximum rows.length) out)
    (wide : cap ≤ maximum) (distinct : Distinct tag cap)
    (accounted : Accounted p cap tag rows answers) : out.2 ≠ .changed := by
  intro changed
  have why := h.final
  rw [changed, Reason] at why
  obtain ⟨terminal, fits, exhausted⟩ := why
  have row := h.charged distinct accounted terminal
  have slot := Nat.le_trans (p.count (out.1 + 1)) (Nat.le_trans fits wide)
  exact Nat.not_lt_of_ge (Nat.le_of_eq exhausted.symm) (Nat.le_min.mpr ⟨slot, row⟩)

/-- Even distinct top keys do not suffice if a concurrent close is
absent from the inventory. The bounded failure is then observable. -/
theorem raced :
    let rows := [Key.top 0]
    let p := plan 0 0 rows
    let blocked := fun (i : Nat) => Reply.retired (Key.top i)
    Distinct (id : Nat → Nat) 2 ∧ ¬ Accounted p 2 id rows blocked ∧
    run p 2 blocked 0 rows.length = (1, .changed) := by
  refine ⟨fun _ _ lt _ => Nat.ne_of_lt lt, ?_, by decide⟩
  intro accounted
  have member := (accounted 1 (.top 1) (by decide) rfl).1
  exact (by decide : Key.top 1 ∉ [Key.top 0]) member
end RTDB.Reclaim.CatalogRetry
