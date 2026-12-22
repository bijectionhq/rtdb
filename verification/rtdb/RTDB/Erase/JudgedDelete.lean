import Std

/-!
# A deletion that lands late removes only what was judged

A pass reads what a name holds, judges that nothing needs it, and deletes it. The delete can land at any later time. By then
the name can hold something else: a database leaves a pool and comes back, and the pool stores its records under the same
names again.

The state is a store of names. Each write has an identity that no other write has. `needed` says that somebody relies on
what a name holds now. A pass lists a name with the write it holds, then judges that the name is not needed, then its delete
lands. Every pass can stop after any step, for as long as it likes.

Rules, and what they stand for in the code:

* `compares`: the delete names the listed write (`RegisterStore::delete_tagged`, where each write has a tag of its own).
* `once`: a name is written once and never again, so a delete by name alone is enough.
* `rewrites`: a new user of a name writes it, also where the same bytes stand. The other choice is to find the object there
  and rely on it without a write.
* `listsFirst`: the pass lists before it judges.

`a_needed_object_is_stored` needs one of the first two rules and both of the others. Each control drops one rule.

Users: the hold on a pool's segments (`ControlRecords::hold_pool_segments`, `KeeperReleases::release_holds`).
-/

namespace RTDB.Erase.JudgedDelete

structure Rules where
  compares : Bool
  once : Bool
  rewrites : Bool
  listsFirst : Bool

/-- A delete is bound to what was judged: by the write it names, or because the name is never used again. -/
structure Rules.Sound (rules : Rules) : Prop where
  bound : rules.compares = true ∨ rules.once = true
  rewrites : rules.rewrites = true
  listsFirst : rules.listsFirst = true

inductive Pass where
  | idle
  | listed (name write : Nat)
  /-- The pass judged before it listed. -/
  | early (name : Nat)
  | judged (name write : Nat)

structure State where
  stored : Nat → Option Nat
  written : Nat → Bool
  needed : Nat → Bool
  fresh : Nat
  passes : Nat → Pass

def start : State := ⟨fun _ => none, fun _ => false, fun _ => false, 0, fun _ => .idle⟩

def set {α : Type} (values : Nat → α) (at_ : Nat) (value : α) : Nat → α :=
  fun other => if other = at_ then value else values other

theorem set_same {α : Type} (values : Nat → α) (at_ : Nat) (value : α) : set values at_ value at_ = value := by
  simp [set]

theorem set_other {α : Type} (values : Nat → α) {at_ other : Nat} (value : α) (apart : other ≠ at_) :
    set values at_ value other = values other := by
  simp [set, apart]

/-- What a name holds after a delete that was judged on `write`. -/
def Rules.remove (rules : Rules) (held : Option Nat) (write : Nat) : Option Nat :=
  if rules.compares = true ∧ held ≠ some write then held else none

inductive Step (rules : Rules) (s : State) : State → Prop where
  | put (name : Nat) (unused : rules.once = true → s.written name = false) : Step rules s { s with
      stored := set s.stored name (some s.fresh), written := set s.written name true,
      needed := set s.needed name true, fresh := s.fresh + 1 }
  | reuse (name write : Nat) (held : s.stored name = some write) (silent : rules.rewrites = false) :
      Step rules s { s with needed := set s.needed name true }
  | leave (name : Nat) : Step rules s { s with needed := set s.needed name false }
  | list (pass name write : Nat) (held : s.stored name = some write) :
      Step rules s { s with passes := set s.passes pass (.listed name write) }
  | judge (pass name write : Nat) (known : s.passes pass = .listed name write) (free : s.needed name = false) :
      Step rules s { s with passes := set s.passes pass (.judged name write) }
  | early (pass name : Nat) (late : rules.listsFirst = false) (free : s.needed name = false) :
      Step rules s { s with passes := set s.passes pass (.early name) }
  | listLate (pass name write : Nat) (known : s.passes pass = .early name) (held : s.stored name = some write) :
      Step rules s { s with passes := set s.passes pass (.judged name write) }
  | land (pass name write : Nat) (known : s.passes pass = .judged name write) :
      Step rules s { s with stored := set s.stored name (rules.remove (s.stored name) write) }

inductive Reach (rules : Rules) : State → Prop where
  | start : Reach rules start
  | step {s t : State} (past : Reach rules s) (next : Step rules s t) : Reach rules t

structure Holds (rules : Rules) (s : State) : Prop where
  aged : ∀ name write, s.stored name = some write → write < s.fresh ∧ s.written name = true
  known : ∀ pass name write, s.passes pass = .listed name write ∨ s.passes pass = .judged name write →
    write < s.fresh ∧ s.written name = true
  onTime : ∀ pass name, s.passes pass ≠ .early name
  free : ∀ pass name write, s.passes pass = .judged name write → s.needed name = true →
    rules.once = false ∧ s.stored name ≠ some write
  kept : ∀ name, s.needed name = true → s.stored name ≠ none

theorem holds_start (rules : Rules) : Holds rules start where
  aged := by intro name write held; simp [start] at held
  known := by intro pass name write seen; simp [start] at seen
  onTime := by intro pass name; simp [start]
  free := by intro pass name write judged; simp [start] at judged
  kept := by intro name needed; simp [start] at needed

theorem holds_step {rules : Rules} (sound : rules.Sound) {s t : State} (h : Holds rules s) (next : Step rules s t) :
    Holds rules t := by
  cases next with
  | put name unused =>
    refine ⟨?_, ?_, h.onTime, ?_, ?_⟩
    · intro other write held
      show write < s.fresh + 1 ∧ set s.written name true other = true
      have held : set s.stored name (some s.fresh) other = some write := held
      by_cases same : other = name
      · rw [same, set_same] at held
        have : s.fresh = write := Option.some.inj held
        rw [same, set_same]
        exact ⟨by omega, rfl⟩
      · rw [set_other _ _ same] at held
        have old := h.aged other write held
        rw [set_other _ _ same]
        exact ⟨by omega, old.2⟩
    · intro pass other write seen
      show write < s.fresh + 1 ∧ set s.written name true other = true
      have old := h.known pass other write seen
      refine ⟨by omega, ?_⟩
      by_cases same : other = name
      · rw [same, set_same]
      · rw [set_other _ _ same]; exact old.2
    · intro pass other write judged needed
      show rules.once = false ∧ set s.stored name (some s.fresh) other ≠ some write
      have old := h.known pass other write (Or.inr judged)
      by_cases same : other = name
      · have used : s.written name = true := by rw [← same]; exact old.2
        rw [same, set_same]
        refine ⟨?_, ?_⟩
        · cases once : rules.once with
          | false => rfl
          | true =>
            have clean := unused once
            rw [used] at clean
            exact absurd clean (by decide)
        · intro equal
          have : s.fresh = write := Option.some.inj equal
          omega
      · have needed : set s.needed name true other = true := needed
        rw [set_other _ _ same] at needed
        rw [set_other _ _ same]
        exact h.free pass other write judged needed
    · intro other needed
      show set s.stored name (some s.fresh) other ≠ none
      by_cases same : other = name
      · rw [same, set_same]; exact Option.some_ne_none _
      · have needed : set s.needed name true other = true := needed
        rw [set_other _ _ same] at needed
        rw [set_other _ _ same]
        exact h.kept other needed
  | reuse name write held silent => rw [sound.rewrites] at silent; exact absurd silent (by decide)
  | leave name =>
    refine ⟨h.aged, h.known, h.onTime, ?_, ?_⟩
    · intro pass other write judged needed
      have needed : set s.needed name false other = true := needed
      by_cases same : other = name
      · rw [same, set_same] at needed; exact absurd needed (by decide)
      · rw [set_other _ _ same] at needed; exact h.free pass other write judged needed
    · intro other needed
      have needed : set s.needed name false other = true := needed
      by_cases same : other = name
      · rw [same, set_same] at needed; exact absurd needed (by decide)
      · rw [set_other _ _ same] at needed; exact h.kept other needed
  | list pass name write held =>
    refine ⟨h.aged, ?_, ?_, ?_, h.kept⟩
    · intro other at_ found seen
      show found < s.fresh ∧ s.written at_ = true
      have seen : set s.passes pass (.listed name write) other = .listed at_ found ∨
        set s.passes pass (.listed name write) other = .judged at_ found := seen
      by_cases same : other = pass
      · rw [same, set_same] at seen
        cases seen with
        | inl equal =>
          injection equal with named wrote
          rw [← named, ← wrote]
          exact h.aged name write held
        | inr equal => cases equal
      · rw [set_other _ _ same] at seen
        exact h.known other at_ found seen
    · intro other at_ equal
      have equal : set s.passes pass (.listed name write) other = .early at_ := equal
      by_cases same : other = pass
      · rw [same, set_same] at equal; cases equal
      · rw [set_other _ _ same] at equal; exact h.onTime other at_ equal
    · intro other at_ found judged needed
      have judged : set s.passes pass (.listed name write) other = .judged at_ found := judged
      by_cases same : other = pass
      · rw [same, set_same] at judged; cases judged
      · rw [set_other _ _ same] at judged; exact h.free other at_ found judged needed
  | judge pass name write known free =>
    refine ⟨h.aged, ?_, ?_, ?_, h.kept⟩
    · intro other at_ found seen
      show found < s.fresh ∧ s.written at_ = true
      have seen : set s.passes pass (.judged name write) other = .listed at_ found ∨
        set s.passes pass (.judged name write) other = .judged at_ found := seen
      by_cases same : other = pass
      · rw [same, set_same] at seen
        cases seen with
        | inl equal => cases equal
        | inr equal =>
          injection equal with named wrote
          rw [← named, ← wrote]
          exact h.known pass name write (Or.inl known)
      · rw [set_other _ _ same] at seen
        exact h.known other at_ found seen
    · intro other at_ equal
      have equal : set s.passes pass (.judged name write) other = .early at_ := equal
      by_cases same : other = pass
      · rw [same, set_same] at equal; cases equal
      · rw [set_other _ _ same] at equal; exact h.onTime other at_ equal
    · intro other at_ found judged needed
      have judged : set s.passes pass (.judged name write) other = .judged at_ found := judged
      by_cases same : other = pass
      · rw [same, set_same] at judged
        injection judged with named _
        have needed : s.needed at_ = true := needed
        rw [← named, free] at needed
        exact absurd needed (by decide)
      · rw [set_other _ _ same] at judged; exact h.free other at_ found judged needed
  | early pass name late free => rw [sound.listsFirst] at late; exact absurd late (by decide)
  | listLate pass name write known held => exact absurd known (h.onTime pass name)
  | land pass name write known =>
    have untouched : s.needed name = true → rules.remove (s.stored name) write = s.stored name := by
      intro needed
      have safe := h.free pass name write known needed
      have compares : rules.compares = true := by
        cases sound.bound with
        | inl yes => exact yes
        | inr once => rw [safe.1] at once; exact absurd once (by decide)
      unfold Rules.remove
      exact ite_eq_left ⟨compares, safe.2⟩
    have less : ∀ left, rules.remove (s.stored name) write = some left → s.stored name = some left := by
      intro left held
      unfold Rules.remove at held
      split at held
      · exact held
      · cases held
    refine ⟨?_, h.known, h.onTime, ?_, ?_⟩
    · intro other left held
      have held : set s.stored name (rules.remove (s.stored name) write) other = some left := held
      by_cases same : other = name
      · rw [same, set_same] at held
        rw [same]
        exact h.aged name left (less left held)
      · rw [set_other _ _ same] at held; exact h.aged other left held
    · intro other at_ found judged needed
      show rules.once = false ∧ set s.stored name (rules.remove (s.stored name) write) at_ ≠ some found
      have old := h.free other at_ found judged needed
      by_cases same : at_ = name
      · rw [same] at old
        have needed : s.needed name = true := by rw [← same]; exact needed
        rw [same, set_same, untouched needed]
        exact old
      · rw [set_other _ _ same]; exact old
    · intro other needed
      show set s.stored name (rules.remove (s.stored name) write) other ≠ none
      by_cases same : other = name
      · have needed : s.needed name = true := by rw [← same]; exact needed
        rw [same, set_same, untouched needed]
        exact h.kept name needed
      · rw [set_other _ _ same]; exact h.kept other needed

theorem holds {rules : Rules} (sound : rules.Sound) {s : State} (reach : Reach rules s) : Holds rules s := by
  induction reach with
  | start => exact holds_start rules
  | step _ next past => exact holds_step sound past next

/-- Whatever passes were stopped, and whenever their deletes land, what somebody relies on is stored. -/
theorem a_needed_object_is_stored {rules : Rules} (sound : rules.Sound) {s : State} (reach : Reach rules s) (name : Nat)
    (needed : s.needed name = true) : s.stored name ≠ none :=
  (holds sound reach).kept name needed

/-- With a comparison, a delete removes the write that was judged and nothing else. -/
theorem a_landing_removes_only_what_was_judged {rules : Rules} (compares : rules.compares = true) (held : Option Nat)
    (write : Nat) (changed : rules.remove held write ≠ held) : held = some write := by
  by_cases same : held = some write
  · exact same
  · exact absurd (ite_eq_left ⟨compares, same⟩) changed

/-! ## Controls -/

/-- The rules lose something: a name that somebody relies on can be empty. -/
def Loses (rules : Rules) : Prop := ∃ s, Reach rules s ∧ ∃ name, s.needed name = true ∧ s.stored name = none

/-- The late release of a pool-segment hold: the database leaves, a pass judges that, the database comes back and leaves
again under the same name, and the delete by name lands. -/
theorem a_delete_by_a_reused_name_loses : Loses ⟨false, false, true, true⟩ :=
  ⟨_, .step (.step (.step (.step (.step (.step .start
    (.put 0 (fun on => absurd on (by decide)))) (.leave 0)) (.list 0 0 0 rfl)) (.judge 0 0 0 rfl rfl))
    (.put 0 (fun on => absurd on (by decide)))) (.land 0 0 0 rfl), 0, rfl, rfl⟩

/-- The hold as it was: a second leaving found the record there and wrote nothing. A comparison alone does not help then. -/
theorem a_silent_reuse_loses : Loses ⟨true, false, false, true⟩ :=
  ⟨_, .step (.step (.step (.step (.step (.step .start
    (.put 0 (fun on => absurd on (by decide)))) (.leave 0)) (.list 0 0 0 rfl)) (.judge 0 0 0 rfl rfl))
    (.reuse 0 0 rfl rfl)) (.land 0 0 0 rfl), 0, rfl, rfl⟩

/-- A pass that checks first and lists afterwards lists the new object, and takes it at its own write. -/
theorem a_listing_after_the_judgement_loses : Loses ⟨true, false, true, false⟩ :=
  ⟨_, .step (.step (.step (.step .start
    (.early 0 0 rfl rfl)) (.put 0 (fun on => absurd on (by decide)))) (.listLate 0 0 0 rfl rfl)) (.land 0 0 0 rfl), 0, rfl, rfl⟩

end RTDB.Erase.JudgedDelete
