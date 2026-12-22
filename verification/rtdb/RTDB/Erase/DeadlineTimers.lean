import Std

/-!
# A deadline that the live head names has a timer

A timer outlives its deadline, so several readers clear timers that the head does not name: the review of an erase, a
restore's reconciliation, a write that ended the deadline, and the timer's own fire. A restore can name the same event
again. A clear judged before that must not take the timer the restore relies on.

The state is one deadline event. `timer` holds the identity of the write its register was last given. A publisher arms
the timer first, over the head version it read, and then swaps that version. A reviewer lists the timer, reads a head
that does not name the event, and ends the judgement in one of two ways. It moves the head (`fence`), or it knows that no
publisher had armed over the head it read (`quiet`), because each of them holds a reservation that the read shows. It then
clears the timer at the write it listed. Every party can stop after any step.

Premises from the code: a register's write identity never returns, and a head swap succeeds only at the version it names.
-/

namespace RTDB.Erase.DeadlineTimers

/-- What the code promises: a clear compares the listed write, an arm writes also where the timer stands, and a clear that
no reservation protects follows a head move. -/
structure Rules where
  compares : Bool
  writes : Bool
  fences : Bool

def sound : Rules := ⟨true, true, true⟩

inductive Review where
  | idle
  | listed (write : Nat)
  | read (write version : Nat)
  | judged (write : Nat)

def Review.write : Review → Option Nat
  | .idle => none
  | .listed write => some write
  | .read write _ => some write
  | .judged write => some write

structure State where
  version : Nat
  named : Bool
  timer : Option Nat
  fresh : Nat
  /-- The head version each publisher armed over. -/
  armed : Nat → Option Nat
  reviews : Nat → Review

def start : State := ⟨0, false, none, 0, fun _ => none, fun _ => .idle⟩

def set {α : Type} (values : Nat → α) (at_ : Nat) (value : α) : Nat → α :=
  fun other => if other = at_ then value else values other

def Rules.arm (rules : Rules) (timer : Option Nat) (fresh : Nat) : Option Nat :=
  match rules.writes, timer with
  | false, some write => some write
  | _, _ => some fresh

def Rules.clear (rules : Rules) (timer : Option Nat) (write : Nat) : Option Nat :=
  if rules.compares = true ∧ timer ≠ some write then timer else none

inductive Step (rules : Rules) (s : State) : State → Prop where
  | arm (publisher : Nat) : Step rules s { s with
      timer := rules.arm s.timer s.fresh, fresh := s.fresh + 1, armed := set s.armed publisher (some s.version) }
  /-- An arm with no publication: a reconciliation repeats one, or a claim or a back-off re-times the item. -/
  | touch : Step rules s { s with timer := rules.arm s.timer s.fresh, fresh := s.fresh + 1 }
  | publish (publisher : Nat) (current : s.armed publisher = some s.version) :
      Step rules s { s with named := true, version := s.version + 1 }
  /-- Any other head move: it ends the deadline or leaves it. -/
  | move (keeps : Bool) : Step rules s { s with named := s.named && keeps, version := s.version + 1 }
  | list (reviewer write : Nat) (stored : s.timer = some write) :
      Step rules s { s with reviews := set s.reviews reviewer (.listed write) }
  | read (reviewer write : Nat) (known : s.reviews reviewer = .listed write) (absent : s.named = false) :
      Step rules s { s with reviews := set s.reviews reviewer (.read write s.version) }
  | fence (reviewer write version : Nat) (known : s.reviews reviewer = .read write version)
      (current : rules.fences = true → version = s.version) :
      Step rules s { s with reviews := set s.reviews reviewer (.judged write), version := s.version + 1 }
  | quiet (reviewer write : Nat) (known : s.reviews reviewer = .listed write) (absent : s.named = false)
      (unreserved : ∀ publisher, s.armed publisher ≠ some s.version) :
      Step rules s { s with reviews := set s.reviews reviewer (.judged write) }
  | clear (reviewer write : Nat) (known : s.reviews reviewer = .judged write) :
      Step rules s { s with timer := rules.clear s.timer write, reviews := set s.reviews reviewer .idle }
  | stop (reviewer : Nat) : Step rules s { s with reviews := set s.reviews reviewer .idle }

inductive Reached (rules : Rules) : State → Prop where
  | start : Reached rules start
  | next {before after : State} (rest : Reached rules before) (step : Step rules before after) : Reached rules after

theorem set_cases {α : Type} {values : Nat → α} {at_ other : Nat} {value found : α}
    (held : set values at_ value other = found) : value = found ∨ values other = found := by
  unfold set at held
  split at held
  · exact Or.inl held
  · exact Or.inr held

theorem sound_arm (timer : Option Nat) (fresh : Nat) : sound.arm timer fresh = some fresh := by
  cases timer <;> rfl

theorem sound_clear {timer : Option Nat} {write : Nat} (other : timer ≠ some write) : sound.clear timer write = timer := by
  unfold Rules.clear
  exact ite_eq_left ⟨rfl, other⟩

theorem clear_keeps {rules : Rules} {timer : Option Nat} {write left : Nat} (held : rules.clear timer write = some left) :
    timer = some left := by
  unfold Rules.clear at held
  split at held
  · exact held
  · exact absurd held (by simp)

/-- The timer is stored, and no reviewer is about to clear the write it holds. -/
def Safe (timer : Option Nat) (reviews : Nat → Review) : Prop :=
  ∃ write, timer = some write ∧ ∀ reviewer, reviews reviewer ≠ .judged write

theorem safe_set {timer : Option Nat} {reviews : Nat → Review} {reviewer : Nat} {review : Review}
    (safe : Safe timer reviews) (unjudged : ∀ write, review ≠ .judged write) : Safe timer (set reviews reviewer review) := by
  obtain ⟨write, stored, free⟩ := safe
  refine ⟨write, stored, fun other held => ?_⟩
  rcases set_cases held with new | old
  · exact unjudged write new
  · exact free other old

structure Kept (s : State) : Prop where
  timer_old : ∀ write, s.timer = some write → write < s.fresh
  review_old : ∀ reviewer write, (s.reviews reviewer).write = some write → write < s.fresh
  armed_old : ∀ publisher version, s.armed publisher = some version → version ≤ s.version
  read_old : ∀ reviewer write version, s.reviews reviewer = .read write version →
    version ≤ s.version ∧ (version = s.version → s.named = false)
  safe : (s.named = true ∨ ∃ publisher, s.armed publisher = some s.version) → Safe s.timer s.reviews

theorem Kept.fresh_safe {s : State} (kept : Kept s) : Safe (sound.arm s.timer s.fresh) s.reviews := by
  refine ⟨s.fresh, sound_arm _ _, fun reviewer held => ?_⟩
  have old := kept.review_old reviewer s.fresh (by simp [held, Review.write])
  exact Nat.lt_irrefl _ old

theorem Kept.fresh_old {s : State} (kept : Kept s) :
    (∀ write, sound.arm s.timer s.fresh = some write → write < s.fresh + 1)
      ∧ (∀ reviewer write, (s.reviews reviewer).write = some write → write < s.fresh + 1) := by
  refine ⟨fun write held => ?_, fun reviewer write held => Nat.lt_succ_of_lt (kept.review_old reviewer write held)⟩
  rw [sound_arm] at held
  injection held with same
  omega

theorem Kept.review_set {s : State} (kept : Kept s) {reviewer : Nat} {review : Review}
    (old : ∀ write, review.write = some write → write < s.fresh) (other write : Nat)
    (held : (set s.reviews reviewer review other).write = some write) : write < s.fresh := by
  rcases set_cases (rfl : set s.reviews reviewer review other = set s.reviews reviewer review other) with new | kept_
  · rw [← new] at held
    exact old write held
  · rw [← kept_] at held
    exact kept.review_old other write held

/-- After a move, nothing was armed over the new version and nothing was read at it. -/
theorem Kept.unarmed {s : State} (kept : Kept s) : ¬ ∃ publisher, s.armed publisher = some (s.version + 1) := by
  rintro ⟨publisher, held⟩
  have := kept.armed_old publisher _ held
  omega

theorem kept_step {before after : State} (kept : Kept before) (step : Step sound before after) : Kept after := by
  cases step with
  | arm publisher =>
      refine ⟨kept.fresh_old.1, kept.fresh_old.2, fun other version held => ?_, kept.read_old, fun _ => kept.fresh_safe⟩
      rcases set_cases held with new | old
      · injection new with same
        exact Nat.le_of_eq same.symm
      · exact kept.armed_old other version old
  | touch => exact ⟨kept.fresh_old.1, kept.fresh_old.2, kept.armed_old, kept.read_old, fun _ => kept.fresh_safe⟩
  | publish publisher current =>
      refine ⟨kept.timer_old, kept.review_old, fun other version held => Nat.le_succ_of_le (kept.armed_old other version held),
        fun reviewer write version held => ?_, fun _ => kept.safe (Or.inr ⟨publisher, current⟩)⟩
      have old := (kept.read_old reviewer write version held).1
      exact ⟨Nat.le_succ_of_le old, fun same => absurd (same : version = before.version + 1) (by omega)⟩
  | move keeps =>
      refine ⟨kept.timer_old, kept.review_old, fun other version held => Nat.le_succ_of_le (kept.armed_old other version held),
        fun reviewer write version held => ?_, fun need => ?_⟩
      · have old := (kept.read_old reviewer write version held).1
        exact ⟨Nat.le_succ_of_le old, fun same => absurd (same : version = before.version + 1) (by omega)⟩
      · rcases need with named | armed
        · have both : (before.named && keeps) = true := named
          rw [Bool.and_eq_true] at both
          exact kept.safe (Or.inl both.1)
        · exact absurd armed kept.unarmed
  | list reviewer write stored =>
      refine ⟨kept.timer_old, kept.review_set (fun found held => ?_), kept.armed_old, fun other found version held => ?_,
        fun need => safe_set (kept.safe need) (fun _ => by simp)⟩
      · injection (held : some write = some found) with same
        exact same ▸ kept.timer_old write stored
      · rcases set_cases held with new | old
        · cases new
        · exact kept.read_old other found version old
  | read reviewer write known absent =>
      refine ⟨kept.timer_old, kept.review_set (fun found held => ?_), kept.armed_old, fun other found version held => ?_,
        fun need => safe_set (kept.safe need) (fun _ => by simp)⟩
      · injection (held : some write = some found) with same
        exact same ▸ kept.review_old reviewer write (by simp [known, Review.write])
      · rcases set_cases held with new | old
        · injection new with _ same
          exact ⟨Nat.le_of_eq same.symm, fun _ => absent⟩
        · exact kept.read_old other found version old
  | fence reviewer write version known current =>
      have absent : before.named = false := (kept.read_old reviewer write version known).2 (current rfl)
      refine ⟨kept.timer_old, kept.review_set (fun found held => ?_),
        fun other found held => Nat.le_succ_of_le (kept.armed_old other found held),
        fun other found seen held => ?_, fun need => ?_⟩
      · injection (held : some write = some found) with same
        exact same ▸ kept.review_old reviewer write (by simp [known, Review.write])
      · rcases set_cases held with new | old
        · cases new
        · have earlier := (kept.read_old other found seen old).1
          exact ⟨Nat.le_succ_of_le earlier, fun _ => absent⟩
      · rcases need with named | armed
        · exact absurd (absent.symm.trans named) Bool.false_ne_true
        · exact absurd armed kept.unarmed
  | quiet reviewer write known absent unreserved =>
      refine ⟨kept.timer_old, kept.review_set (fun found held => ?_), kept.armed_old, fun other found version held => ?_,
        fun need => ?_⟩
      · injection (held : some write = some found) with same
        exact same ▸ kept.review_old reviewer write (by simp [known, Review.write])
      · rcases set_cases held with new | old
        · cases new
        · exact kept.read_old other found version old
      · rcases need with named | ⟨publisher, armed⟩
        · exact absurd (absent.symm.trans named) Bool.false_ne_true
        · exact absurd armed (unreserved publisher)
  | clear reviewer write known =>
      refine ⟨fun found held => kept.timer_old found (clear_keeps held), kept.review_set (fun found held => ?_),
        kept.armed_old, fun other found version held => ?_, fun need => ?_⟩
      · exact absurd (held : (none : Option Nat) = some found) (by simp)
      · rcases set_cases held with new | old
        · cases new
        · exact kept.read_old other found version old
      · have held : Safe before.timer before.reviews := kept.safe need
        have other : before.timer ≠ some write := by
          obtain ⟨stored, same, free⟩ := held
          intro listed
          rw [same] at listed
          injection listed with equal
          exact free reviewer (by rw [equal]; exact known)
        show Safe (sound.clear before.timer write) _
        rw [sound_clear other]
        exact safe_set held (fun _ => by simp)
  | stop reviewer =>
      refine ⟨kept.timer_old, kept.review_set (fun found held => ?_), kept.armed_old, fun other found version held => ?_,
        fun need => safe_set (kept.safe need) (fun _ => by simp)⟩
      · exact absurd (held : (none : Option Nat) = some found) (by simp)
      · rcases set_cases held with new | old
        · cases new
        · exact kept.read_old other found version old

theorem kept_start : Kept start := by
  refine ⟨fun _ held => ?_, fun _ _ held => ?_, fun _ _ held => ?_, fun _ _ _ held => ?_, fun need => ?_⟩
  · exact absurd (held : (none : Option Nat) = some _) (by simp)
  · exact absurd (held : (none : Option Nat) = some _) (by simp)
  · exact absurd (held : (none : Option Nat) = some _) (by simp)
  · exact absurd (held : Review.idle = .read _ _) (by simp)
  · rcases need with named | ⟨_, armed⟩
    · exact absurd (named : false = true) Bool.false_ne_true
    · exact absurd (armed : (none : Option Nat) = some _) (by simp)

/-- In every order of the steps, and wherever a party stops, a deadline that the live head names has a timer. -/
theorem a_named_deadline_has_a_timer {s : State} (reached : Reached sound s) (named : s.named = true) :
    ∃ write, s.timer = some write := by
  have kept : Kept s := by
    clear named
    induction reached with
    | start => exact kept_start
    | next _ step ih => exact kept_step ih step
  obtain ⟨write, stored, _⟩ := kept.safe (Or.inl named)
  exact ⟨write, stored⟩

def Loses (rules : Rules) : Prop := ∃ s, Reached rules s ∧ s.named = true ∧ s.timer = none

theorem sound_loses_nothing : ¬ Loses sound := by
  rintro ⟨s, reached, named, gone⟩
  obtain ⟨write, stored⟩ := a_named_deadline_has_a_timer reached named
  rw [gone] at stored
  cases stored

/-- The reported history: a review lists the timer of an ended deadline and moves the head, a restore arms the same event
and names it, and then the review clears. -/
theorem reported_history {rules : Rules} (loses : rules.clear (rules.arm (rules.arm none 0) 1) 0 = none)
    (first : rules.arm none 0 = some 0) : Loses rules := by
  have h1 := Reached.next (Reached.start (rules := rules)) .touch
  have h2 := Reached.next h1 (.list 0 0 first)
  have h3 := Reached.next h2 (.read 0 0 rfl rfl)
  have h4 := Reached.next h3 (.fence 0 0 0 rfl (fun _ => rfl))
  have h5 := Reached.next h4 (.arm 0)
  have h6 := Reached.next h5 (.publish 0 rfl)
  exact ⟨_, Reached.next h6 (.clear 0 0 rfl), rfl, loses⟩

theorem a_clear_that_compares_nothing_loses_a_timer : Loses ⟨false, true, true⟩ := reported_history rfl rfl

/-- The comparison alone does not help while an arm that finds the timer writes nothing. -/
theorem a_silent_arm_loses_a_timer : Loses ⟨true, false, true⟩ := reported_history rfl rfl

/-- A publisher without a reservation arms, a reviewer lists that write and reads the head, and the publication lands. -/
theorem an_unmoved_head_loses_a_timer : Loses ⟨true, true, false⟩ := by
  have h1 := Reached.next (Reached.start (rules := ⟨true, true, false⟩)) (.arm 0)
  have h2 := Reached.next h1 (.list 0 0 rfl)
  have h3 := Reached.next h2 (.read 0 0 rfl rfl)
  have h4 := Reached.next h3 (.publish 0 rfl)
  have h5 := Reached.next h4 (.fence 0 0 0 rfl (fun fenced => absurd (fenced : false = true) Bool.false_ne_true))
  exact ⟨_, Reached.next h5 (.clear 0 0 rfl), rfl, rfl⟩

/-!
## The fired entry

A fired slot that nothing claimed has no timer. The pool finds it by a fired entry, whose keys follow the rules of a timer:
the publisher of the slot records it first, every record writes, and it is forgotten at the write it was listed at. So an
entry's key is a second register of the same model. Its `named` says that the head holds the slot fired. An entry has one
key for each order it is read in, and each key is such a register.
-/

inductive Slot where
  | absent
  | armed
  | fired

/-- One deadline event over one head: its slot, its timer and its fired entry. -/
structure Pool where
  slot : Slot
  timer : State
  entry : State

/-- The head decides both registers' `named` by the one slot it holds. -/
structure Fits (p : Pool) : Prop where
  armed : p.timer.named = true ↔ p.slot = .armed
  fired : p.entry.named = true ↔ p.slot = .fired

/-- A turn moves either register by its own steps, or both when the head moves. -/
def Moves (before after : State) : Prop := after = before ∨ Step sound before after

inductive Turns : Pool → Prop where
  | start : Turns ⟨.absent, DeadlineTimers.start, DeadlineTimers.start⟩
  | next {before after : Pool} (rest : Turns before) (timer : Moves before.timer after.timer)
      (entry : Moves before.entry after.entry) (fits : Fits after) : Turns after

theorem Moves.reached {before after : State} (moves : Moves before after) (reached : Reached sound before) :
    Reached sound after := by
  rcases moves with same | step
  · rw [same]
    exact reached
  · exact Reached.next reached step

theorem Turns.reached {p : Pool} (turns : Turns p) : Reached sound p.timer ∧ Reached sound p.entry ∧ Fits p := by
  induction turns with
  | start =>
      refine ⟨Reached.start, Reached.start, ⟨fun named => ?_, fun slot => ?_⟩, ⟨fun named => ?_, fun slot => ?_⟩⟩
      · exact absurd (named : false = true) Bool.false_ne_true
      · exact absurd (slot : Slot.absent = .armed) (by simp)
      · exact absurd (named : false = true) Bool.false_ne_true
      · exact absurd (slot : Slot.absent = .fired) (by simp)
  | next _ timer entry fits ih => exact ⟨timer.reached ih.1, entry.reached ih.2.1, fits⟩

/-- A slot that the head names is found by the pool: an armed one by its timer, a fired one by its entry. -/
theorem a_named_slot_is_found {p : Pool} (turns : Turns p) :
    (p.slot = .armed → ∃ write, p.timer.timer = some write) ∧ (p.slot = .fired → ∃ write, p.entry.timer = some write) := by
  obtain ⟨timer, entry, fits⟩ := turns.reached
  exact ⟨fun armed => a_named_deadline_has_a_timer timer (fits.armed.mpr armed),
    fun fired => a_named_deadline_has_a_timer entry (fits.fired.mpr fired)⟩

end RTDB.Erase.DeadlineTimers
