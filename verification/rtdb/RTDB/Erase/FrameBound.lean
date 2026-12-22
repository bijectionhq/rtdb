import Std

/-!
# The bound on the log frames an erase covers

A member's log and the issuer's log have separate clocks, and nothing orders an append in one against an erase in the
other. A member therefore learns of an erase at the version its history resolves it at, which can be later than a root
it already published past the erase's time. Until then it accepts frames that carry a closed unit.

`frame_bound::BoundingRoot::judge` accepts a root only when its time reaches the erase's and its image has reached that
version. `reflecting_root_bounds` proves every covered frame lies at or below such a root, and `destroyed_below_bound`
carries it to the drop journal. `time_alone_leaves_a_covered_frame` and `reflection_alone_leaves_a_covered_frame` show
that neither condition suffices by itself.
-/

namespace RTDB.Erase.FrameBound

/-- A frame of a member's log: where it lies, the version and time it committed at, and whether it carries a unit the
erase closed. -/
structure Frame where
  position : Nat
  version : Nat
  time : Int
  carries : Bool

/-- What an erase at `erased` covers in a member's log. A closed unit is covered whatever its time. -/
def Covered (erased : Int) (f : Frame) : Prop := f.time ≤ erased ∨ f.carries = true

/-- A published root: the position and time it covers, the version of its image, and the version its history orders the
erase at. -/
structure Root where
  through : Nat
  time : Int
  version : Nat
  ordered : Option Nat

/-- `frame_bound::BoundingRoot::judge`. -/
def Root.Bounds (erased : Int) (r : Root) : Prop :=
  erased ≤ r.time ∧ ∃ resolved, r.ordered = some resolved ∧ resolved ≤ r.version

/-- `frame_bound::reflected`: the version from which an image holds nothing the erase covers. -/
def reflectedAt (version : Nat) (ordered : Option Nat) : Option Nat :=
  match ordered with
  | some at_ => if at_ ≤ version then some at_ else none
  | none => none

/-- Log order: a frame past the root commits at a later version and time than the root covers. -/
def Root.Precedes (r : Root) (log : List Frame) : Prop :=
  ∀ f ∈ log, r.through < f.position → r.version < f.version ∧ r.time < f.time

/-- A member refuses a frame that carries a closed unit after the version it resolved the erase at. -/
def Root.Refuses (r : Root) (log : List Frame) : Prop :=
  ∀ f ∈ log, f.carries = true → ∀ resolved, r.ordered = some resolved → f.version ≤ resolved

/-- **A reflecting root bounds every covered frame**, the ones appended after it included. -/
theorem reflecting_root_bounds {erased : Int} {r : Root} {log : List Frame}
    (hr : r.Bounds erased) (order : r.Precedes log) (refuses : r.Refuses log) :
    ∀ f ∈ log, Covered erased f → f.position ≤ r.through := by
  intro f hf hcov
  obtain ⟨htime, resolved, hat, hle⟩ := hr
  refine Nat.le_of_not_lt fun hlt => ?_
  obtain ⟨hversion, hlater⟩ := order f hf hlt
  cases hcov with
  | inl early => omega
  | inr carries =>
    have := refuses f hf carries resolved hat
    omega

/-- The bound production records is never below the root, so once every frame at or below it is destroyed no covered
frame is readable. -/
theorem destroyed_below_bound {erased : Int} {r : Root} {log : List Frame} {first : Nat} {destroyed : Frame → Prop}
    (hr : r.Bounds erased) (order : r.Precedes log) (refuses : r.Refuses log)
    (dropped : ∀ f ∈ log, f.position ≤ max r.through first → destroyed f) :
    ∀ f ∈ log, Covered erased f → destroyed f := by
  intro f hf hcov
  exact dropped f hf (Nat.le_trans (reflecting_root_bounds hr order refuses f hf hcov) (Nat.le_max_left ..))

/-- A closed log bounds every frame it held when its head was read. Later frames belong to a writer that opened under the
published mark, so they carry no closed unit and commit past the witnessed time. -/
theorem closed_log_bounds {erased : Int} {log : List Frame} {ends : Nat}
    (later : ∀ f ∈ log, ends < f.position → erased < f.time ∧ f.carries = false) :
    ∀ f ∈ log, Covered erased f → f.position ≤ ends := by
  intro f hf hcov
  refine Nat.le_of_not_lt fun hlt => ?_
  obtain ⟨htime, hclean⟩ := later f hf hlt
  cases hcov with
  | inl early => omega
  | inr carries => rw [hclean] at carries; exact Bool.noConfusion carries

/-- **Time alone is no bound.** The member published through 5 at time 20, then committed a frame carrying the unit at
position 6, then resolved the erase of time 10 at version 7. The root is past the erase in time and the log order and
the refusal both hold, yet a covered frame lies above it. -/
theorem time_alone_leaves_a_covered_frame :
    (10 : Int) ≤ (⟨5, 20, 5, some 7⟩ : Root).time
      ∧ (⟨5, 20, 5, some 7⟩ : Root).Precedes [⟨6, 6, 21, true⟩]
      ∧ (⟨5, 20, 5, some 7⟩ : Root).Refuses [⟨6, 6, 21, true⟩]
      ∧ Covered 10 ⟨6, 6, 21, true⟩ ∧ ¬ 6 ≤ (⟨5, 20, 5, some 7⟩ : Root).through := by
  refine ⟨by decide, ?_, ?_, Or.inr rfl, by decide⟩
  · intro f hf _
    obtain rfl := List.mem_singleton.mp hf
    exact ⟨by decide, by decide⟩
  · intro f hf _ resolved hat
    obtain rfl := List.mem_singleton.mp hf
    obtain rfl := Option.some.inj hat
    decide

/-- **Reflection alone is no bound.** A member whose clock lags resolves the erase of time 10 at version 5 and time 6,
then commits a version at time 8, which the erase covers by time. -/
theorem reflection_alone_leaves_a_covered_frame :
    (⟨5, 6, 5, some 5⟩ : Root).Precedes [⟨6, 6, 8, false⟩]
      ∧ (⟨5, 6, 5, some 5⟩ : Root).Refuses [⟨6, 6, 8, false⟩]
      ∧ Covered 10 ⟨6, 6, 8, false⟩ ∧ ¬ 6 ≤ (⟨5, 6, 5, some 5⟩ : Root).through := by
  refine ⟨?_, ?_, Or.inl (by decide), by decide⟩
  · intro f hf _
    obtain rfl := List.mem_singleton.mp hf
    exact ⟨by decide, by decide⟩
  · intro f hf carries
    obtain rfl := List.mem_singleton.mp hf
    exact Bool.noConfusion carries

end RTDB.Erase.FrameBound
