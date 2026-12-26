import Std

namespace RTDB.Erase.Keys

inductive KeyState where
  | absent | live | destroyed
  deriving DecidableEq

inductive CreateKey where
  | provision | alreadyLive | refuseDestroyed
  deriving DecidableEq

inductive DestroyKey where
  | writeTombstone | alreadyDestroyed
  deriving DecidableEq

def create : KeyState → CreateKey
  | .absent => .provision
  | .live => .alreadyLive
  | .destroyed => .refuseDestroyed

def destroy : KeyState → DestroyKey
  | .absent | .live => .writeTombstone
  | .destroyed => .alreadyDestroyed

def decode_state (tag : Nat) : KeyState :=
  match tag with
  | 0 => .absent
  | 1 => .live
  | _ => .destroyed

def creation_tag (tag : Nat) : Nat :=
  match create (decode_state tag) with
  | .provision => 0
  | .alreadyLive => 1
  | .refuseDestroyed => 2

def destruction_tag (tag : Nat) : Nat :=
  match destroy (decode_state tag) with
  | .writeTombstone => 0
  | .alreadyDestroyed => 1

def context_suffix (domain : UInt8) (bytes : List UInt8) : List UInt8 := domain :: bytes

def applyCreate (before : KeyState) : KeyState :=
  match create before with
  | .provision => .live
  | .alreadyLive | .refuseDestroyed => before

def applyDestroy (before : KeyState) : KeyState :=
  match destroy before with
  | .writeTombstone => .destroyed
  | .alreadyDestroyed => before

inductive Op where
  | create | destroy

def step (op : Op) (state : KeyState) : KeyState :=
  match op with
  | .create => applyCreate state
  | .destroy => applyDestroy state

theorem step_fn_sound (op : Op) (state : KeyState) :
    (step op state = .live ↔ op = .create ∧ state ≠ .destroyed) ∧
    (step op state = .destroyed ↔ op = .destroy ∨ state = .destroyed) := by
  cases op <;> cases state <;> simp [step, applyCreate, applyDestroy, create, destroy]

theorem key_never_recreated (operations : List Op) :
    operations.foldl (fun state op => step op state) .destroyed = .destroyed := by
  induction operations with
  | nil => rfl
  | cons op tail ih =>
      have closed := (step_fn_sound op .destroyed).2.mpr (Or.inr rfl)
      simpa only [List.foldl_cons, closed] using ih

theorem pending_create_cannot_reopen_destroyed_slot :
    destroy .absent = .writeTombstone ∧
    create (applyDestroy .absent) = .refuseDestroyed := by
  exact ⟨rfl, rfl⟩

theorem destroyed_mirrors_reject_delayed_creation
    (primary secondary : KeyState) (primaryWrites secondaryWrites : List Op) :
    primaryWrites.foldl (fun state op => step op state) (applyDestroy primary) = .destroyed ∧
    secondaryWrites.foldl (fun state op => step op state) (applyDestroy secondary) = .destroyed := by
  have destroyed (state : KeyState) : applyDestroy state = .destroyed := by
    cases state <;> rfl
  simpa only [destroyed] using
    And.intro (key_never_recreated primaryWrites) (key_never_recreated secondaryWrites)

/-- `key_state::regional` reports a generation destroyed: the serving slot was read as a tombstone and so was the
recovery slot. An unread recovery slot is `none`. -/
def reportsDestroyed (serving : KeyState) (recovery : Option KeyState) : Prop :=
  serving = .destroyed ∧ recovery = some .destroyed

/-- **A generation reported destroyed opens in neither region afterwards**, whatever creations were still in flight. -/
theorem reported_destruction_is_final {serving : KeyState} {recovery : Option KeyState}
    (reported : reportsDestroyed serving recovery) (servingWrites recoveryWrites : List Op) :
    servingWrites.foldl (fun state op => step op state) serving = .destroyed ∧
    ∃ slot, recovery = some slot ∧ recoveryWrites.foldl (fun state op => step op state) slot = .destroyed := by
  obtain ⟨rfl, rfl⟩ := reported
  exact ⟨key_never_recreated servingWrites, .destroyed, rfl, key_never_recreated recoveryWrites⟩

/-! ## A database's dense series

`DatabaseKeys::destroy_series` tombstones generation 1, then destroys 1, 2, ... up to the first generation it reads as
absent. `DatabaseKeys::create` makes generation `g` after reading its predecessor present, and returns only where
generation 1 is live afterwards. -/

/-- A mint carries no retirement capability. A destructive call must carry one. -/
def permitsChange (ending retiring : Bool) : Prop :=
  (ending = false ∧ retiring = false) ∨ (ending = true ∧ retiring = true)

def ownsSeries (service series : Bool) : Prop :=
  service = true ∧ series = true

theorem a_series_call_cannot_both_create_and_destroy (retiring : Bool) :
    ¬ (permitsChange false retiring ∧ permitsChange true retiring) := by
  cases retiring <;> simp [permitsChange]

theorem a_retirement_must_own_both_coordinates (service series : Bool)
    (foreign : service = false ∨ series = false) : ¬ ownsSeries service series := by
  rcases foreign with h | h <;> simp [ownsSeries, h]

/-- The slots of one series over time, numbered from 1. -/
structure Series where
  slot : Nat → Nat → KeyState
  /-- A tombstone is never replaced (`key_never_recreated`). -/
  ended : ∀ g t u, slot g t = .destroyed → t ≤ u → slot g u = .destroyed
  /-- A slot never becomes empty again. -/
  kept : ∀ g t u, slot g t ≠ .absent → t ≤ u → slot g u ≠ .absent
  /-- `create` reads the predecessor before it makes a generation. -/
  dense : ∀ g t, 1 ≤ g → slot (g + 1) t ≠ .absent → slot g t ≠ .absent

theorem Series.dense_below (s : Series) {g h t : Nat} (first : 1 ≤ g) (le : g ≤ h) (present : s.slot h t ≠ .absent) :
    s.slot g t ≠ .absent := by
  induction h with
  | zero => omega
  | succ h ih =>
    rcases Nat.eq_or_lt_of_le le with rfl | lt
    · exact present
    · exact ih (by omega) (s.dense h t (by omega) present)

/-- **No generation a mint returned outlives its series.** Generation 1 is destroyed at `fenced`. The walk then reads
`stop` as absent at `read`, and every generation below it is destroyed at `finished`. A mint that made `g` at `made` and
saw generation 1 live at `checked` made it before the fence, so the walk met it. -/
theorem no_returned_generation_outlives_its_series (s : Series) {fenced read finished stop g made checked : Nat}
    (fence : s.slot 1 fenced = .destroyed) (after : fenced ≤ read) (absent : s.slot stop read = .absent)
    (positive : 1 ≤ stop) (walked : ∀ h, 1 ≤ h → h < stop → s.slot h finished = .destroyed)
    (first : 1 ≤ g) (minted : s.slot g made ≠ .absent) (order : made ≤ checked) (live : s.slot 1 checked = .live) :
    s.slot g finished = .destroyed := by
  have early : checked < fenced := by
    refine Nat.lt_of_not_le fun late => ?_
    rw [s.ended 1 fenced checked fence late] at live
    exact KeyState.noConfusion live
  refine walked g first (Nat.lt_of_not_le fun past => ?_)
  exact s.dense_below positive past (s.kept g made read minted (by omega)) absent

/-- **Without the fence a late mint survives.** The walk reads generation 1 as absent at 1 and stops. A writer that is
still opening mints it at 2. -/
theorem a_walk_without_the_fence_misses_a_late_mint :
    let slot : Nat → Nat → KeyState := fun g t => if g = 1 ∧ 2 ≤ t then .live else .absent
    slot 1 1 = .absent ∧ slot 1 2 = .live ∧ ∀ t, slot 1 t ≠ .destroyed := by
  refine ⟨by simp, by simp, fun t => ?_⟩
  by_cases late : 2 ≤ t <;> simp [late]

end RTDB.Erase.Keys
