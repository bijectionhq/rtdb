import RTDB.Writer.Frontier

/-!
Count the extra states to retain when readers already know the head.
The domain is the space of writer views with a fixed head and signed
ordering predecessor. It does not assert reachability of every view
under a particular publication or recovery protocol.
-/

set_option autoImplicit false

namespace RTDB.Writer.Frontier

open RTDB.Core RTDB.Core.History.Time RTDB.Writer.Sequencer

abbrev Head := Nat × Option Int

/-- A decision at a positive position supplies the last decision clock. -/
def Possible (h : Head) : Prop :=
  ∀ t, h.2 = some t → 0 < h.1 ∧ tMin ≤ t

def Fixed (h : Head) (s : View) : Prop := s.head = h ∧ s.Signed

/-- The non-exhausted values of the earliest available tick. -/
def ticks (h : Head) : Nat :=
  if h.1 + 1 < 2 ^ 63 then (tMax - earliest h.2).toNat else 0

/-- Both an adjacent and a non-adjacent decision are possible only when
    the head includes a decision and at least two positions. -/
def variableGap (h : Head) : Bool := h.2.isSome && decide (1 < h.1)

def slots (h : Head) : Nat :=
  1 + ticks h + if variableGap h then ticks h else 0

private def primary (h : Head) : Nat := if h.2.isSome then h.1 else 0

/-- Zero is exhaustion. The first interval uses the latest possible
    decision and a second interval, when present, uses a trailing gap. -/
def rank (h : Head) (c : Code) : Nat :=
  match c.ready with
  | none => 0
  | some (t, a) =>
    1 + (t - earliest h.2).toNat + if a = decide (primary h = h.1) then 0 else ticks h

private def position (h : Head) (i : Nat) : Nat :=
  if i ≤ ticks h then primary h else 1

private def tick (h : Head) (i : Nat) : Int :=
  if i = 0 then tMax else earliest h.2 + ↑(if i ≤ ticks h then i - 1 else i - 1 - ticks h)

def decode (h : Head) (i : Nat) : Code :=
  ⟨h, if i = 0 then none else some (tick h i, decide (position h i = h.1))⟩

private theorem adjacency (s : View) :
    s.cut.position = primary s.head ∨
      (variableGap s.head ∧ s.cut.position ≠ s.head.1 ∧ primary s.head = s.head.1) := by
  simp [View.head, primary, variableGap, previousOf]
  grind

/-- The rank is a sufficient encoding for every view, even with no
    constraint on the witness or restore clock. -/
theorem rank_correct (s : View) :
    rank s.head s.code < slots s.head ∧ decode s.head (rank s.head s.code) = s.code := by
  have above : earliest s.head.2 ≤ earliest s.clock := by
    simp only [View.head, View.clock, grantPredecessor, earliest_max]
    grind
  simp only [View.code, encode]
  split
  next room =>
    have fits : 1 + (earliest s.clock - earliest s.head.2).toNat ≤ ticks s.head := by
      rw [ticks, ite_eq_left room.1]
      omega
    rcases adjacency s with same | ⟨alt, apart, primaryEq⟩
    · simp [rank, decode, slots, tick, position, same]
      grind
    · have extra := alt
      simp only [variableGap, Bool.and_eq_true, decide_eq_true_eq] at extra
      simp [rank, decode, slots, tick, position, apart, primaryEq, alt]
      grind
  · simp [rank, decode, slots]; omega

private theorem second {h : Head} {i : Nat} (fits : i < slots h) (later : ticks h < i) :
    h.2.isSome ∧ 1 < h.1 := by
  unfold slots variableGap at fits
  grind

private theorem bounds {h : Head} {i : Nat} (fits : i < slots h) :
    earliest h.2 ≤ tick h i ∧ tick h i ≤ tMax ∧
    (i ≠ 0 → h.1 + 1 < 2 ^ 63 ∧ tick h i < tMax) := by
  have above := earliest_range h.2
  simp only [slots, tick, ticks] at *
  grind

theorem decode_rank {h : Head} {i : Nat} (fits : i < slots h) : rank h (decode h i) = i := by
  by_cases zero : i = 0
  · simp [decode, rank, zero]
  by_cases first : i ≤ ticks h
  · simp [decode, rank, tick, position, first, zero]
    omega
  · obtain ⟨prior, more⟩ := second fits (Nat.lt_of_not_ge first)
    simp [decode, rank, tick, position, first, zero, primary, prior, Nat.ne_of_lt more]
    omega

/-- A fixed head admits a canonical view for each code. The marker is
    absent and only the witness, decision and applied positions vary. -/
def sample (h : Head) (i : Nat) : View :=
  ⟨⟨position h i, h.2.getD tMin⟩, h.1,
     representative (tick h i - tMin).toNat, none⟩

private theorem sample_head {h : Head} {i : Nat} (possible : Possible h) (fits : i < slots h) :
    (sample h i).head = h := by
  have extra := second fits
  rcases h with ⟨p, last⟩
  cases last <;>
    simp [sample, View.head, position, primary, previousOf, Possible] at * <;> grind

theorem sample_correct {h : Head} {i : Nat} (possible : Possible h) (fits : i < slots h) :
    Fixed h (sample h i) ∧ (sample h i).code = decode h i := by
  have head := sample_head possible fits
  obtain ⟨lo, hi, room⟩ := bounds fits
  have range := earliest_range h.2
  have index : (tick h i - tMin).toNat < 2 ^ 64 := by
    unfold tMin tMax at *
    omega
  have previous : previousOf (sample h i).cut = h.2 := congrArg Prod.snd head
  have clock : earliest (sample h i).clock = tick h i := by
    simp only [View.clock, grantPredecessor, previous, earliest_max]
    simp only [sample, earliest_representative index]
    have first : earliest none = tMin := by decide
    rw [first]
    grind
  refine ⟨⟨head, signed_of_bounds ?_ ?_ ?_⟩, ?_⟩
  · cases e : h.2 with
    | none => simp [sample, e]
    | some t => simpa [sample, e] using (possible t e).2
  · intro t h
    simp [sample, representative] at h
    grind
  · intro t h
    cases h
  · simp only [View.code, encode, head, clock, decode]
    by_cases zero : i = 0
    · simp [tick, zero]
    · rw [ite_eq_right zero, ite_eq_left (room zero)]
      rfl

/-- Exact number of additional states at a known head. The reader can
    choose every action after encoding the view. -/
theorem capacity_iff {h : Head} (possible : Possible h) (width : Nat) :
    Encoding.Fits (Fixed h) View.run width ↔ slots h ≤ width := by
  constructor
  · rintro ⟨store, read, correct⟩
    refine Encoding.fit_codes (fun i : Fin (slots h) => store (sample h i.val)) ?_
    intro i j equal
    obtain ⟨left, li⟩ := sample_correct possible i.isLt
    obtain ⟨right, rj⟩ := sample_correct possible j.isLt
    have same := (correct _ left).symm.trans ((congrArg read equal).trans (correct _ right))
    have code := (futures_iff left.2 right.2).mp (congrFun same)
    rw [li, rj] at code
    exact Fin.ext ((decode_rank i.isLt).symm.trans
      ((congrArg (rank h) code).trans (decode_rank j.isLt)))
  · intro enough
    have positive : 0 < width := by unfold slots at enough; omega
    let store (s : View) : Fin width :=
      if fits : rank h s.code < width then ⟨rank h s.code, fits⟩ else ⟨0, positive⟩
    refine ⟨store, fun i => (decode h i.val).run, ?_⟩
    intro s fixed
    obtain ⟨fits, decoded⟩ := rank_correct s
    rw [fixed.1] at fits decoded
    funext actions
    simp only [store, dite_eq_left (Nat.lt_of_lt_of_le fits enough), decoded, run_correct fixed.2]

/-- At position two with a decision at the first possible clock tick,
    retaining the active clock alone is one bit short. -/
theorem sixty_five_bits (bits : Nat) :
    Encoding.Fits (Fixed (2, some tMin)) View.run (2 ^ bits) ↔ 65 ≤ bits := by
  rw [capacity_iff (by intro t h; cases h; exact ⟨by decide, Int.le_refl _⟩)]
  have count : slots (2, some tMin) = 2 ^ 65 - 3 := by decide
  rw [count]
  constructor
  · intro fits
    apply Nat.le_of_not_gt
    intro tooFew
    have small := (Encoding.bits_order bits 64).mpr (by omega)
    omega
  · intro enough
    have := (Encoding.bits_order 65 bits).mpr enough
    omega

/-- A head with no decision needs no gap bit. Either kind of exhaustion
    can make every further distinction disappear. -/
theorem endpoints :
    slots (0, none) = 2 ^ 64 ∧
    slots (1, some tMin) = 2 ^ 64 - 1 ∧
    slots (2 ^ 63 - 1, some tMin) = 1 ∧
    slots (2, some (tMax - 1)) = 1 := by decide

/-- Uniform bound on the extra code, with equality at the head used
    above. A real decision consumes at least the minimum clock tick. -/
theorem slots_bound {h : Head} (possible : Possible h) : slots h ≤ 2 ^ 65 - 3 := by
  have above := earliest_range h.2
  unfold slots ticks
  by_cases both : variableGap h = true
  · have prior := both
    simp [variableGap] at prior
    obtain ⟨t, ht⟩ := Option.isSome_iff_exists.mp prior.1
    have low := (possible t ht).2
    have strict : tMin < earliest h.2 := by
      rw [ht]
      simp [earliest, stepPast, Option.elim, tMin, tMax, Int.max_def, Int.min_def] at *
      grind
    rw [ite_eq_left both]
    simp only [tMin, tMax] at *
    grind
  · rw [ite_eq_right both]
    simp only [tMin, tMax] at *
    grind

theorem uniform_bits (bits : Nat) :
    (∀ h, Possible h → Encoding.Fits (Fixed h) View.run (2 ^ bits)) ↔ 65 ≤ bits := by
  constructor
  · intro all
    exact (sixty_five_bits bits).mp
      (all (2, some tMin) (by intro t h; cases h; exact ⟨by decide, Int.le_refl _⟩))
  · intro room h possible
    apply (capacity_iff possible _).mpr
    have total := slots_bound possible
    have := (Encoding.bits_order 65 bits).mpr room
    omega

/-- Even a raw view before checking the head never needs more bits. -/
theorem slots_fit (h : Head) : slots h < 2 ^ 65 := by
  have above := earliest_range h.2
  simp only [slots, ticks, tMin, tMax] at *
  grind

/-- Only the head and the current index cross a command boundary. -/
def compact (s : View) := (s.head, rank s.head s.code)

def update (state : Head × Nat) (action : Action) : Answer × (Head × Nat) :=
  let (reply, c) := (decode state.1 state.2).step action
  (reply, c.head, rank c.head c)

theorem update_correct {s : View} (signed : s.Signed) (action : Action) :
    update (compact s) action = ((s.step action).1, compact (s.step action).2) ∧
      (update (compact s) action).2.2 < slots (update (compact s) action).2.1 ∧
      (update (compact s) action).2.2 < 2 ^ 65 := by
  have step := (step_correct signed action).2
  simp only [update, compact, (rank_correct s).2, step]
  have bound := (rank_correct (s.step action).2).1
  exact ⟨rfl, bound, Nat.lt_trans bound (slots_fit _)⟩

theorem online {s : View} (signed : s.Signed) (actions : List Action) :
    run update (compact s) actions = s.run actions := by
  unfold View.run
  induction actions generalizing s with
  | nil => rfl
  | cons action rest ih =>
    simp only [run, (update_correct signed action).1, ih (step_correct signed action).1]

end RTDB.Writer.Frontier
