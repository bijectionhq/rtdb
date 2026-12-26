import RTDB.Transaction.SeriesInstant

set_option autoImplicit false

namespace RTDB.Read.SeriesInstant

open RTDB.Transaction.SeriesInstant

/-- Edits can age out even before the next ordered raise of the history floor. -/
def editFloor (history edits : Nat) : Nat := max history edits

theorem signed_edit_retained (history edits atVersion : Nat) (signed : Option Nat) :
    (editFloor history edits ≤ atVersion ∧ ∃ first, signed = some first ∧ first ≤ atVersion) ↔
      history ≤ atVersion ∧ edits ≤ atVersion ∧ ∃ first, signed = some first ∧ first ≤ atVersion := by
  simp [editFloor, Nat.max_le, and_assoc]

def consultIds (place hasPrefix : Bool) : Prop :=
  place = true ∧ hasPrefix = false

def addressMatches (place : Bool) (hit : Option Bool) (listed : Bool) : Prop :=
  place = true ∧ (hit = some true ∨ (hit = none ∧ listed = true))

def sameAddress (sameTable selected : Bool) : Prop :=
  sameTable = true ∧ selected = true

def checkExtent (span agrees : Bool) : Prop :=
  span = true → agrees = false

def editDisturbs (relevant : Bool) (first last : Int) (masked : Bool) : Prop :=
  relevant = true ∧ (first = last → masked = false)

theorem explicit_id_lookup (place listed : Bool)
    (selected : addressMatches place none listed) :
    consultIds place false ∧ listed = true := by
  simp [addressMatches] at selected
  exact ⟨⟨selected.1, rfl⟩, selected.2⟩

theorem replay_candidate {sameTable selected span agrees relevant masked : Bool} {first last : Int}
    (address : sameAddress sameTable selected) (inspect : checkExtent span agrees)
    (edit : editDisturbs relevant first last masked) :
    sameTable = true ∧ selected = true ∧ relevant = true ∧
      (span = true → agrees = false) ∧ (masked = true → first ≠ last) := by
  refine ⟨address.1, address.2, edit.1, inspect, ?_⟩
  intro hidden point
  have exposed := edit.2 point
  simp [hidden] at exposed

namespace Sampling

/-- Every sample has a value slot, and no slot lies beyond the frame. -/
def columnAligned (entries samples : Nat) : Prop :=
  ∀ i : Nat, i < entries ↔ i < samples

/-- A positive stride and a nonempty half-open interval precede alignment. -/
def gridRange (lo hi stride : Int) : Prop :=
  0 < stride ∧ ∃ t : Int, lo ≤ t ∧ t < hi

/-- Clipping an admitted frame at either end still leaves the same index interval in each column. -/
theorem clipped_column (entries samples first stop i : Nat)
    (aligned : columnAligned entries samples) (within : stop ≤ samples) (hit : first ≤ i ∧ i < stop) :
    first ≤ i ∧ i < entries :=
  ⟨hit.1, (aligned i).mpr (Nat.lt_of_lt_of_le hit.2 within)⟩

/-- Two grid candidates at the same phase cannot both be first in a nonempty interval. -/
theorem unique_first (lo hi stride a b : Int) (valid : gridRange lo hi stride)
    (left : lo ≤ a ∧ a < hi ∧ a - stride < lo)
    (right : lo ≤ b ∧ b < hi ∧ b - stride < lo)
    (separated : a = b ∨ a + stride ≤ b ∨ b + stride ≤ a) :
    a = b ∧ a < b + stride := by
  have positive := valid.1
  rcases separated with equal | later | earlier
  · omega
  · omega
  · omega

def advances (prior : Option Int) (sample : Int) : Prop :=
  match prior with
  | none => True
  | some previous => previous < sample

def due (instant sample : Int) : Prop := instant ≤ sample

/-- After draining through the previous sample, the new readings form a disjoint interval
that includes the incoming sample itself. -/
theorem drain_partition (previous sample instant : Int)
    (step : advances (some previous) sample) :
    (due instant sample ↔ due instant previous ∨ (previous < instant ∧ instant ≤ sample)) ∧
      ¬ (due instant previous ∧ previous < instant) ∧
      (due sample sample ∧ ¬ due sample previous) := by
  change previous < sample at step
  unfold due
  refine ⟨?_, ?_, ?_, ?_⟩ <;> omega

end Sampling

namespace Range

variable {α : Type}

/-- Entries include origin and attachments. A vacancy is an observed none.
Both sides have already resolved edits and policy at their respective cuts. -/
def agrees (a b : Int → Option α) (lo hi : Int) : Prop :=
  ∀ i, lo ≤ i → i ≤ hi → a i = b i

theorem split_join (a b : Int → Option α) (lo mid hi : Int)
    (left : lo ≤ mid) (right : mid ≤ hi) :
    agrees a b lo hi ↔ agrees a b lo (mid - 1) ∧ agrees a b mid hi := by
  constructor
  · intro h
    exact ⟨fun i l r => h i l (by omega), fun i l r => h i (by omega) r⟩
  · rintro ⟨l, r⟩ i low high
    by_cases h : i < mid
    · exact l i low (by omega)
    · exact r i (by omega) high

def depends (a : Int → Option α) (attached : α → Prop) (lo hi : Int) : Prop :=
  ∃ i x, lo ≤ i ∧ i ≤ hi ∧ a i = some x ∧ attached x

theorem custody_join (a : Int → Option α) (attached : α → Prop) (lo mid hi : Int)
    (left : lo ≤ mid) (right : mid ≤ hi) :
    depends a attached lo hi ↔
      depends a attached lo (mid - 1) ∨ depends a attached mid hi := by
  constructor
  · rintro ⟨i, x, l, r, hx, hu⟩
    by_cases h : i < mid
    · exact Or.inl ⟨i, x, l, by omega, hx, hu⟩
    · exact Or.inr ⟨i, x, by omega, r, hx, hu⟩
  · rintro (⟨i, x, l, r, hx, hu⟩ | ⟨i, x, l, r, hx, hu⟩)
    · exact ⟨i, x, l, by omega, hx, hu⟩
    · exact ⟨i, x, by omega, r, hx, hu⟩

/-- A point replacement and a span removal are the same overwrite law.
Only the surviving exterior can still distinguish the old maps. -/
def overwrite (a : Int → Option α) (first last : Int) (value : Option α) (i : Int) :=
  if first ≤ i ∧ i ≤ last then value else a i

theorem update (a b : Int → Option α) (first last lo hi : Int) (value : Option α) :
    agrees (overwrite a first last value) (overwrite b first last value) lo hi ↔
      ∀ i, lo ≤ i → i ≤ hi → ¬ (first ≤ i ∧ i ≤ last) → a i = b i := by
  constructor
  · intro h i l r outside
    simpa [overwrite, outside] using h i l r
  · intro h i l r
    by_cases inside : first ≤ i ∧ i ≤ last
    · simp [overwrite, inside]
    · simpa [overwrite, inside] using h i l r inside

theorem missed_seam :
    let a := fun _ : Int => (none : Option Nat)
    let b := fun i : Int => if i = 0 then some 1 else (none : Option Nat)
    agrees a b (-1) (-1) ∧ agrees a b 1 1 ∧ ¬ agrees a b (-1) 1 := by
  dsimp only
  refine ⟨?_, ?_, ?_⟩
  · intro i l r
    simp [show i ≠ 0 by omega]
  · intro i l r
    simp [show i ≠ 0 by omega]
  · intro h
    have impossible := h 0 (by decide) (by decide)
    simp at impossible

/-- A nonempty run carries one exact attachment set. The stored expiry is a
lower bound on every finite expiry. The label guard covers the whole run,
including the unrestricted and place-governed cases. -/
theorem admitted_run (rows : List α) (nonempty : rows ≠ [])
    (allowed live : α → Bool) (expiry : α → Option Int)
    (units : α → Nat → Prop) (common : Nat → Prop)
    (now floor : Int) (before : now < floor)
    (labels : ∀ x ∈ rows, allowed x = true)
    (lifetimes : ∀ x ∈ rows, live x = true)
    (bound : ∀ x ∈ rows, ∀ t, expiry x = some t → floor ≤ t)
    (same : ∀ x ∈ rows, units x = common)
    (openUnit : Nat → Prop) (unclosed : ∀ u, common u → openUnit u) :
    let visible := fun x => allowed x && live x &&
      (match expiry x with | none => true | some t => decide (now < t))
    rows.filter visible = rows ∧
      (∀ u, (∃ x ∈ rows.filter visible, units x u) ↔ common u) ∧
      (∀ x ∈ rows, ∀ u, units x u → openUnit u) := by
  intro visible
  have keep : rows.filter visible = rows := by
    apply List.filter_eq_self.mpr
    intro x hx
    cases h : expiry x with
    | none => simp [visible, labels x hx, lifetimes x hx, h]
    | some t =>
      have lower := bound x hx t h
      simp [visible, labels x hx, lifetimes x hx, h, show now < t by omega]
  rw [keep]
  refine ⟨rfl, ?_, ?_⟩
  · intro u
    constructor
    · rintro ⟨x, hx, hu⟩
      simpa only [same x hx] using hu
    · intro hu
      obtain ⟨x, hx⟩ := List.exists_mem_of_ne_nil rows nonempty
      exact ⟨x, hx, by rw [same x hx]; exact hu⟩
  · intro x hx u hu
    apply unclosed u
    simpa only [same x hx] using hu

/-- Once a real selected anchor has been located, the prefix cannot
change either delivery or the single visible lookahead. -/
theorem anchored_page (prior page rest : List α) (anchor next : α) :
    let selected := prior ++ (anchor :: (page ++ (next :: rest)))
    let remaining := selected.drop (prior.length + 1)
    remaining.take page.length = page ∧ remaining.drop page.length = next :: rest := by
  have skip : ∀ xs : List α, (xs ++ (anchor :: (page ++ (next :: rest)))).drop
      (xs.length + 1) = page ++ (next :: rest) := by
    intro xs
    induction xs with
    | nil => rfl
    | cons x xs ih => exact ih
  dsimp only
  rw [skip]
  clear skip
  induction page with
  | nil => exact ⟨rfl, rfl⟩
  | cons x xs ih =>
    exact ⟨congrArg (List.cons x) ih.1, ih.2⟩

/-- Recording must include units on both sides of the delivered page,
including any tail past the lookahead. -/
theorem page_custody (prior page rest : List α) (attached : α → Prop) :
    (∃ x ∈ prior ++ (page ++ rest), attached x) ↔
      (∃ x ∈ prior, attached x) ∨ (∃ x ∈ page, attached x) ∨ (∃ x ∈ rest, attached x) := by
  constructor
  · rintro ⟨x, hx, hu⟩
    rcases List.mem_append.mp hx with before | later
    · exact Or.inl ⟨x, before, hu⟩
    rcases List.mem_append.mp later with here | after
    · exact Or.inr (Or.inl ⟨x, here, hu⟩)
    · exact Or.inr (Or.inr ⟨x, after, hu⟩)
  · rintro (⟨x, hx, hu⟩ | ⟨x, hx, hu⟩ | ⟨x, hx, hu⟩)
    · exact ⟨x, List.mem_append.mpr (Or.inl hx), hu⟩
    · exact ⟨x, List.mem_append.mpr (Or.inr (List.mem_append.mpr (Or.inl hx))), hu⟩
    · exact ⟨x, List.mem_append.mpr (Or.inr (List.mem_append.mpr (Or.inr hx))), hu⟩

/-- The gap walk consults a committed entry only outside the union of masks.
The staged stream starts from vacancy, even when its last image is withheld. -/
def splice (t : Int) (old : Option α) (ops : List (Op α)) : Option α :=
  if ops.any (covers t) then ops.foldl (applyOp t) none else old

theorem untouched (t : Int) (old : Option α) (ops : List (Op α))
    (miss : ops.any (covers t) = false) :
    ops.foldl (applyOp t) old = old := by
  induction ops with
  | nil => rfl
  | cons op ops ih =>
    cases h : covers t op with
    | true => simp [h] at miss
    | false =>
      have skip : applyOp t old op = old := by simp [applyOp, h]
      rw [List.foldl_cons, skip]
      exact ih (by simpa [h] using miss)

theorem splice_exact (t : Int) (old : Option α) (ops : List (Op α)) :
    splice t old ops = ops.foldl (applyOp t) old := by
  unfold splice
  cases h : ops.any (covers t) with
  | true => exact masked_base t ops none old h
  | false => exact (untouched t old ops h).symm

/-- Only the surviving gaps require equality of committed images.
The converse uses the empty continuation, before any policy hides a row. -/
theorem future_gaps (a b : Int → Option α) (lo hi : Int) (ops : List (Op α)) :
    (∀ later : List (Op α), agrees
      (fun t => later.foldl (applyOp t) (splice t (a t) ops))
      (fun t => later.foldl (applyOp t) (splice t (b t) ops)) lo hi) ↔
    ∀ t, lo ≤ t → t ≤ hi → ops.any (covers t) = false → a t = b t := by
  constructor
  · intro equal t l r miss
    simpa [splice, miss] using equal [] t l r
  · intro gaps later t l r
    cases h : ops.any (covers t) with
    | true => simp [splice, h]
    | false => simp [splice, h, gaps t l r h]

/-- Recover a retained prefix, replay its suffix and any further committed
history, then project staged starts and apply policy only to the winner. -/
theorem splice_reload (t : Int) (old : Option α)
    (initial suffix future : List (Commit α)) (ops : List (Op α))
    (policy : Option α → Option α) :
    policy (splice t ((history t).run future
      ((history t).run suffix ((history t).run initial old))) ops) =
    policy (ops.foldl (applyOp t) ((history t).run ((initial ++ suffix) ++ future) old)) := by
  rw [splice_exact, checkpoint t old (initial ++ suffix) future, checkpoint t old initial suffix]

theorem splice_at_cut (t : Int) (v : Logkeeper.Catalog.CutView.View)
    (s : List (Commit α)) (hf : v.floor ≤ v.cut) (hh : v.cut ≤ v.head)
    (ops : List (Op α)) :
    (live t v s).map (fun old => splice t old ops) =
      some (ops.foldl (applyOp t) (((history t).readCut Commit.version v.cut s) none)) := by
  rw [live_at_cut t v s hf hh, Option.map_some, splice_exact]

theorem put_source (t : Int) (ops : List (Op α)) (old : Option α) (x : α)
    (winner : ops.foldl (applyOp t) old = some x) :
    old = some x ∨ ∃ at_, Op.put at_ x ∈ ops := by
  induction ops generalizing old with
  | nil => exact Or.inl winner
  | cons op ops ih =>
    rw [List.foldl_cons] at winner
    rcases ih _ winner with h | ⟨k, hk⟩
    · by_cases hit : covers t op = true
      · cases op with
        | put k row =>
          have eq : row = x := by simpa [applyOp, hit] using h
          subst row
          exact Or.inr ⟨k, List.mem_cons.mpr (Or.inl rfl)⟩
        | point k => simp [applyOp, hit] at h
        | span l r => simp [applyOp, hit] at h
      · exact Or.inl (by simpa [applyOp, hit] using h)
    · exact Or.inr ⟨k, List.mem_cons.mpr (Or.inr hk)⟩

/-- Recipe custody already includes the units of every surviving staged
image, so only visible committed gaps can add another dependency. -/
theorem splice_custody (a : Int → Option α) (ops : List (Op α))
    (lo hi : Int) (visible attached : α → Prop) :
    let recipe := ∃ k x, Op.put k x ∈ ops ∧ attached x
    (recipe ∨ depends (fun t => splice t (a t) ops) (fun x => visible x ∧ attached x) lo hi) ↔
    (recipe ∨ ∃ t x, lo ≤ t ∧ t ≤ hi ∧ ops.any (covers t) = false ∧
      a t = some x ∧ visible x ∧ attached x) := by
  intro recipe
  constructor
  · rintro (held | ⟨t, x, l, r, hx, hv, hu⟩)
    · exact Or.inl held
    cases mask : ops.any (covers t) with
    | false => exact Or.inr ⟨t, x, l, r, mask, by simpa [splice, mask] using hx, hv, hu⟩
    | true =>
      have won : ops.foldl (applyOp t) none = some x := by simpa [splice, mask] using hx
      rcases put_source t ops none x won with impossible | ⟨k, hk⟩
      · cases impossible
      · exact Or.inl ⟨k, x, hk, hu⟩
  · rintro (held | ⟨t, x, l, r, mask, hx, hv, hu⟩)
    · exact Or.inl held
    · exact Or.inr ⟨t, x, l, r, by simpa [splice, mask] using hx, hv, hu⟩

/-- Resolve an ambiguous branch in signed order. Either child may be
empty after policy. Its sibling still contributes the original sequence
and all of its attachments, even beyond the delivery frontier. -/
theorem refine_policy (left right : List α) (keep : α → Bool) (attached : α → Prop) :
    (left ++ right).filter keep = left.filter keep ++ right.filter keep ∧
    ((∃ x ∈ (left ++ right).filter keep, attached x) ↔
      (∃ x ∈ left.filter keep, attached x) ∨ (∃ x ∈ right.filter keep, attached x)) := by
  rw [List.filter_append]
  refine ⟨rfl, ?_⟩
  simpa using (page_custody (left.filter keep) (right.filter keep) [] attached)

/-- A common closed attachment eliminates every member, regardless of
the remaining policy. An expiry minimum alone gives no such witness. -/
theorem closed_run (rows : List α) (keep : α → Bool)
    (units : α → Nat → Prop) (common openUnit : Nat → Prop)
    (same : ∀ x ∈ rows, units x = common)
    (allowed : ∀ x, keep x = true → ∀ u, units x u → openUnit u)
    (u : Nat) (member : common u) (closed : ¬ openUnit u) :
    rows.filter keep = [] := by
  apply List.filter_eq_nil_iff.mpr
  intro x hx kept
  apply closed
  apply allowed x kept u
  rw [same x hx]
  exact member

/-- The prior union comes from the staged recipe and already visited
visible gaps. Within the same mask only new units require a lookup.
A failed run contributes nothing to this union. -/
theorem reuse_open (a : Int → Option α) (ops : List (Op α)) (lo hi : Int)
    (visible : α → Prop) (units : α → Nat → Prop) (openUnit next : Nat → Prop)
    (recipeOpen : ∀ k x, Op.put k x ∈ ops → ∀ u, units x u → openUnit u)
    (visibleOpen : ∀ x, visible x → ∀ u, units x u → openUnit u) :
    let held := fun u => (∃ k x, Op.put k x ∈ ops ∧ units x u) ∨
      depends (fun t => splice t (a t) ops) (fun x => visible x ∧ units x u) lo hi
    (∀ u, next u → ¬ held u → openUnit u) ↔ (∀ u, held u ∨ next u → openUnit u) := by
  intro held
  constructor
  · intro fresh u member
    by_cases prior : held u
    · rcases (splice_custody a ops lo hi visible (fun x => units x u)).mp prior with
        ⟨k, x, put, hu⟩ | ⟨_, x, _, _, _, _, shown, hu⟩
      · exact recipeOpen k x put u hu
      · exact visibleOpen x shown u hu
    · exact fresh u (member.resolve_left prior) prior
  · intro allOpen u hu _
    exact allOpen u (Or.inr hu)

/-- An unbounded child prevents pruning. Otherwise the branch deadline
is the later of its two child deadlines, independent of labels and units. -/
def later : Option Int → Option Int → Option Int
  | some a, some b => some (max a b)
  | _, _ => none

def elapsed (now : Int) (deadline : Option Int) : Prop :=
  ∃ t, deadline = some t ∧ t ≤ now

theorem later_elapsed (now : Int) (a b : Option Int) :
    elapsed now (later a b) ↔ elapsed now a ∧ elapsed now b := by
  cases a <;> cases b <;> simp [elapsed, later, Int.max_le]

theorem expired_branch (now : Int) (a b : Option Int) (left right : List α)
    (keep : α → Bool) (la : elapsed now a → left.filter keep = [])
    (rb : elapsed now b → right.filter keep = []) (done : elapsed now (later a b)) :
    (left ++ right).filter keep = [] := by
  obtain ⟨l, r⟩ := (later_elapsed now a b).mp done
  simp [List.filter_append, la l, rb r]

theorem expiry_minimum_is_not_uniform :
    ([5, 6] : List Nat).filter (fun endTime => decide (5 < endTime)) = [6] := by
  decide

/-- A withheld equal-start replacement is observably different from
discarding the replacement before masking the committed start. -/
theorem withheld_winner :
    let showRow := fun x : Option Nat => if x = some 2 then none else x
    showRow (splice 3 (some 1) [.put 3 2]) ≠ showRow (splice 3 (some 1) []) := by
  decide

end Range

/-- The order on the selected map is the order of its signed microsecond keys. -/
def predecessor (present : Int → Prop) (t x : Int) : Prop :=
  present x ∧ x ≤ t ∧ ∀ y, present y → y ≤ t → y ≤ x

def horizon (present : Int → Prop) (t x : Int) : Prop :=
  present x ∧ t < x ∧ ∀ y, present y → t < y → x ≤ y

/-- The start a step of a walk takes from a window of instants, both ends included. Going back it is the predecessor of
the last instant, and going forward the horizon of the instant before the first. None is taken where the window holds none. -/
def nearestIn (present : Int → Prop) : Option (Int × Int) → Bool → Option Int → Prop
  | none, _, none => True
  | none, _, some _ => False
  | some (lo, hi), _, none => ∀ i, present i → ¬ (lo ≤ i ∧ i ≤ hi)
  | some (lo, hi), true, some x => predecessor (fun i => lo ≤ i ∧ present i) hi x
  | some (lo, hi), false, some x => horizon (fun i => i ≤ hi ∧ present i) (lo - 1) x

/-- A new visible start wins precisely when no strictly closer start blocks it.
Equality counts because replacing a start changes its origin. -/
theorem insertion_predecessor (p : Int → Prop) (t x : Int) :
    predecessor (fun y => y = x ∨ p y) t x ↔
      x ≤ t ∧ ¬ ∃ y, p y ∧ x < y ∧ y ≤ t := by
  constructor
  · intro h
    refine ⟨h.2.1, ?_⟩
    rintro ⟨y, hy, hx, ht⟩
    have := h.2.2 y (Or.inr hy) ht
    omega
  · rintro ⟨ht, gap⟩
    refine ⟨Or.inl rfl, ht, ?_⟩
    rintro y (rfl | hy) hyt
    · exact Int.le_refl _
    · have : ¬ x < y := fun h => gap ⟨y, hy, h, hyt⟩
      omega

theorem insertion_horizon (p : Int → Prop) (t x : Int) :
    horizon (fun y => y = x ∨ p y) t x ↔
      t < x ∧ ¬ ∃ y, p y ∧ t < y ∧ y < x := by
  constructor
  · intro h
    refine ⟨h.2.1, ?_⟩
    rintro ⟨y, hy, ht, hx⟩
    have := h.2.2 y (Or.inr hy) ht
    omega
  · rintro ⟨ht, gap⟩
    refine ⟨Or.inl rfl, ht, ?_⟩
    rintro y (rfl | hy) hyt
    · exact Int.le_refl _
    · have : ¬ y < x := fun h => gap ⟨y, hy, hyt, h⟩
      omega

theorem predecessor_unique {p : Int → Prop} {t x y : Int}
    (a : predecessor p t x) (b : predecessor p t y) : x = y :=
  Int.le_antisymm (b.2.2 x a.1 a.2.1) (a.2.2 y b.1 b.2.1)

theorem horizon_unique {p : Int → Prop} {t x y : Int}
    (a : horizon p t x) (b : horizon p t y) : x = y :=
  Int.le_antisymm (a.2.2 y b.1 b.2.1) (b.2.2 x a.1 a.2.1)

/-- The policy includes the staged reduction, expiry, closure and reader labels.
The outer option represents cut refusal and never supplies a vacant input. -/
theorem present_at_cut {α : Type} (v : Logkeeper.Catalog.CutView.View)
    (s : List (Commit α)) (policy : Int → Option α → Prop)
    (hf : v.floor ≤ v.cut) (hh : v.cut ≤ v.head) (t x : Int) :
    let visible := fun i => ∃ a, live i v s = some a ∧ policy i a
    let folded := fun i => policy i (((history i).readCut Commit.version v.cut s) none)
    (predecessor visible t x ∨ horizon visible t x) ↔
      (predecessor folded t x ∨ horizon folded t x) := by
  have eq : (fun i => ∃ a, live i v s = some a ∧ policy i a) =
      (fun i => policy i (((history i).readCut Commit.version v.cut s) none)) := by
    funext i
    simp [live_at_cut i v s hf hh]
  dsimp only
  rw [eq]

theorem same_first_page_can_hide_changed_horizon :
    predecessor (fun x => x = 5 ∨ x = 20) 10 5 ∧
    predecessor (fun x => x = 5 ∨ x = 15 ∨ x = 20) 10 5 ∧
    horizon (fun x => x = 5 ∨ x = 20) 10 20 ∧
    ¬ horizon (fun x => x = 5 ∨ x = 15 ∨ x = 20) 10 20 := by
  unfold predecessor horizon
  constructor
  · exact ⟨Or.inl rfl, by decide, by intro y h hy; omega⟩
  constructor
  · exact ⟨Or.inl rfl, by decide, by intro y h hy; omega⟩
  constructor
  · exact ⟨Or.inr rfl, by decide, by intro y h hy; omega⟩
  · intro h
    have := h.2.2 15 (Or.inr (Or.inl rfl)) (by decide)
    omega

/-- A chain is restricted to creations at or before the cut.
Admission masks the previous slot at every replacement, and masks are monotone.
Even if the newest slot is itself masked, filtering cannot reveal an older slot. -/
theorem latest_slot {created masked : Nat → Prop} {last : Nat}
    (member : created last) (latest : ∀ v, created v → v ≤ last)
    (replaced : ∀ v, created v → v < last → masked v) (v : Nat) :
    (created v ∧ ¬ masked v) ↔ (v = last ∧ ¬ masked last) := by
  constructor
  · rintro ⟨hv, live⟩
    have le := latest v hv
    have ge : ¬ v < last := fun lt => live (replaced v hv lt)
    have eq : v = last := by omega
    exact ⟨eq, eq ▸ live⟩
  · rintro ⟨rfl, live⟩
    exact ⟨member, live⟩

/-- Encode physical (block, slot) identities by naturals. For a fixed start,
count all submitted probes, including bits for unrelated starts, and
observe whether the physical tail was removed. -/
def maskRepair (tail : Nat) : List Nat → Bool × Nat
  | [] => (false, 0)
  | slot :: rest =>
    let next := maskRepair tail rest
    (decide (slot = tail) || next.1, next.2 + 1)

theorem maskRepair_work (tail : Nat) (bits : List Nat) :
    ((maskRepair tail bits).1 = true ↔ tail ∈ bits) ∧
    (maskRepair tail bits).2 = bits.length := by
  induction bits with
  | nil => simp [maskRepair]
  | cons slot rest ih =>
    simp [maskRepair, ih.1, ih.2, show slot = tail ↔ tail = slot from eq_comm]

theorem repaired_latest_slot {created masked : Nat → Prop} {last : Nat}
    (member : created last) (latest : ∀ v, created v → v ≤ last)
    (replaced : ∀ v, created v → v < last → masked v)
    (physical : Nat → Nat) (bits : List Nat) (v : Nat) :
    (created v ∧ ¬ (masked v ∨ physical v ∈ bits)) ↔
      (v = last ∧ ¬ masked last ∧ (maskRepair (physical last) bits).1 ≠ true) := by
  rw [latest_slot (masked := fun w => masked w ∨ physical w ∈ bits) member latest
    (fun w hw lt => Or.inl (replaced w hw lt)) v]
  simp only [not_or, ne_eq, (maskRepair_work (physical last) bits).1]

/-- After rejecting a candidate, the next reverse probe loses no visible predecessor. -/
theorem seek_before (p : Int → Prop) (t k x : Int) (le : k ≤ t)
    (gap : ∀ y, k ≤ y → y ≤ t → ¬ p y) :
    predecessor p t x ↔ predecessor p (k - 1) x := by
  have below : ∀ y, p y → y ≤ t → y ≤ k - 1 := by
    intro y hy ht
    have : ¬ k ≤ y := fun h => gap y h ht hy
    omega
  constructor
  · intro h
    exact ⟨h.1, below x h.1 h.2.1, fun y hy hyt => h.2.2 y hy (by omega)⟩
  · intro h
    have hx := h.2.1
    exact ⟨h.1, by omega, fun y hy hyt => h.2.2 y hy (below y hy hyt)⟩

/-- The strict horizon advances past an invisible run, including its last key. -/
theorem seek_after (p : Int → Prop) (t k x : Int) (le : t ≤ k)
    (gap : ∀ y, t < y → y ≤ k → ¬ p y) :
    horizon p t x ↔ horizon p k x := by
  have above : ∀ y, p y → t < y → k < y := by
    intro y hy ht
    have : ¬ y ≤ k := fun h => gap y ht h hy
    omega
  constructor
  · intro h
    exact ⟨h.1, above x h.1 h.2.1, fun y hy hty => h.2.2 y hy (by omega)⟩
  · intro h
    have hx := h.2.1
    exact ⟨h.1, by omega, fun y hy hty => h.2.2 y hy (above y hy hty)⟩

end RTDB.Read.SeriesInstant
