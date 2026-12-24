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

`frame_bound::ordered` gives that version. A history that does not share the erase with its issuer hides the rows it
inherited from its mask on, and ends the rows of its own line that carry the unit at its resolution.
`an_ordered_image_holds_no_row` needs both, and `a_mask_alone_leaves_an_own_row` and
`a_resolution_alone_leaves_an_inherited_row` show why.

A fork that trained a learned model before it knew of the erase takes it with an erase of its own before its mask.
`a_reflecting_root_is_past_every_removal` proves that the ledger of the fork names every such model where a root counts, and
`a_root_from_before_the_mask_leaves_a_model` shows why an earlier root does not.

The premise `Root.Refuses` is about what a frame carries, so refusing the write alone does not give it.
`recorded_requests_refuse` takes it from the form of the record, which keeps the arm its answer judged and no other part.
`a_whole_request_leaves_a_covered_frame` shows that a record of the whole request breaks it, for a request refused unread
and for the arm that was not selected. `an_unread_binding_leaves_a_covered_frame` shows that the premise `Judged` is needed for
both answers of a full bound: the refusal that keeps the denied arm, and the alternative whose frame names the denied scopes.
`a_kept_denied_arm_is_destroyed` covers the arm that a full bound keeps: an erase resolved after it bounds its frame, though no
stored row has the unit. `a_bound_from_stored_rows_misses_a_denied_arm` shows that a bound taken from the rows does not.
`an_admitted_existing_unit_is_open` gives `Judged` for a unit that must exist, and `a_passed_conflict_leaves_a_covered_frame`
shows that a closure marker alone does not.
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

/-- `frame_bound::ordered`: the version that orders an erase at `position` of its issuer's log on another history. -/
def orderedAt (shared : Bool) (position : Nat) (mask : Option Nat) (byUnit : Bool) (resolution : Option Nat) :
    Option Nat :=
  if shared then some position
  else if byUnit then
    match mask, resolution with
    | some masked, some resolved => some (max masked resolved)
    | _, _ => none
  else mask

/-- A row that carries a unit the erase closed, on a history that does not share the erase: the version that wrote it, and
whether the history inherited it or wrote it on its own line. -/
structure UnitRow where
  version : Nat
  inherited : Bool

/-- An image at `at_` still holds the row. An inherited row leaves with the mask, and a row of the own line with the
resolution. -/
def StillHeld (mask resolution : Option Nat) (at_ : Nat) (row : UnitRow) : Prop :=
  row.version ≤ at_ ∧ ∀ ended, (if row.inherited then mask else resolution) = some ended → at_ < ended

/-- **An image that reached the version of the order holds no row under a closed unit.** -/
theorem an_ordered_image_holds_no_row {position version from_ : Nat} {mask resolution : Option Nat} {row : UnitRow}
    (h : reflectedAt version (orderedAt false position mask true resolution) = some from_) :
    ¬ StillHeld mask resolution version row := by
  intro still
  have held := still.2
  cases mask with
  | none => cases resolution <;> cases h
  | some masked =>
    cases resolution with
    | none => cases h
    | some resolved =>
      have reached : max masked resolved ≤ version := by
        have h' : (if max masked resolved ≤ version then some (max masked resolved) else none) = some from_ := h
        split at h'
        · assumption
        · cases h'
      cases line : row.inherited
      · have := held resolved (by simp [line])
        omega
      · have := held masked (by simp [line])
        omega

/-- **The mask alone leaves a row of the own line.** The fork writes row 7, records the parent's mask at 12 and stops. A
root is cut there without a writer. The mask reads as reflected, and the root still holds the row. -/
theorem a_mask_alone_leaves_an_own_row :
    reflectedAt 12 (some 12) = some 12 ∧ StillHeld (some 12) none 12 ⟨7, false⟩
      ∧ reflectedAt 12 (orderedAt false 5 (some 12) true none) = none := by
  refine ⟨by decide, ⟨by decide, ?_⟩, by decide⟩
  intro ended h
  simp at h

/-- The resolution alone leaves an inherited row, until the mask is recorded. -/
theorem a_resolution_alone_leaves_an_inherited_row :
    reflectedAt 12 (some 12) = some 12 ∧ StillHeld none (some 12) 12 ⟨3, true⟩
      ∧ reflectedAt 12 (orderedAt false 5 none true (some 12)) = none := by
  refine ⟨by decide, ⟨by decide, ?_⟩, by decide⟩
  intro ended h
  simp at h

/-- `frame_bound::EraseTurn`: where a member's history orders one erase of its lineage. -/
structure Turn where
  mask : Nat
  distance : Nat
  position : Nat

/-- `frame_bound::takes_before`: whether one erase took its learned models before another could. -/
def takesBefore (other erase : Turn) : Bool :=
  decide (other.mask < erase.mask ∨ (other.mask = erase.mask ∧
    (other.distance < erase.distance ∨ (other.distance = erase.distance ∧ other.position < erase.position))))

/-- A learned model of a fork: the version that staged it, and the position at which an erase of the fork's own took it. -/
structure TakenModel where
  staged : Nat
  taken : Option Nat

/-- The order of the fork's writer: a model from before the mask is taken before the mask is recorded. A later model was
trained behind the mask. -/
def TakesFirst (mask : Nat) (models : List TakenModel) : Prop :=
  ∀ m ∈ models, m.staged < mask → ∃ at_, m.taken = some at_ ∧ at_ < mask

/-- **A root that counts lies past the removal of every model that missed the erase**, and the review waits for each of those
removals. A model that no erase took is from after the mask, so a fork that took none holds none. -/
theorem a_reflecting_root_is_past_every_removal {version position distance mask from_ : Nat} {models : List TakenModel}
    (first : TakesFirst mask models)
    (h : reflectedAt version (orderedAt false position (some mask) false none) = some from_) :
    ∀ m ∈ models, m.staged < mask →
      ∃ at_, m.taken = some at_ ∧ at_ < version ∧ takesBefore ⟨at_, 0, at_⟩ ⟨mask, distance, position⟩ = true := by
  intro m hm missed
  obtain ⟨at_, took, below⟩ := first m hm missed
  have reached : mask ≤ version := by
    have h' : (if mask ≤ version then some mask else none) = some from_ := h
    split at h'
    · assumption
    · cases h'
  exact ⟨at_, took, by omega, by simp [takesBefore, below]⟩

/-- **A root from before the fork knew of the erase proves nothing.** The fork trains a model at 7, publishes a root at 10
after the erase of position 5, takes the model at 11 and records the mask at 12. The order of the writer holds, and the root
still names the model. -/
theorem a_root_from_before_the_mask_leaves_a_model :
    TakesFirst 12 [⟨7, some 11⟩] ∧ ¬ (11 : Nat) ≤ 10
      ∧ reflectedAt 10 (orderedAt false 5 (some 12) false none) = none := by
  refine ⟨?_, by decide, by decide⟩
  intro m hm _
  obtain rfl := List.mem_singleton.mp hm
  exact ⟨11, rfl, by decide⟩

/-- Two erases never wait for each other. -/
theorem no_two_erases_wait {first second : Turn} (h : takesBefore first second = true) : takesBefore second first = false := by
  simp only [takesBefore, decide_eq_true_eq, decide_eq_false_iff_not] at *
  omega

/-- Log order: a frame past the root commits at a later version and time than the root covers. -/
def Root.Precedes (r : Root) (log : List Frame) : Prop :=
  ∀ f ∈ log, r.through < f.position → r.version < f.version ∧ r.time < f.time

/-- No frame carries a closed unit after the version the member resolved the erase at. `recorded_requests_refuse` supplies
it. -/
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

/-- The two arms of a request. -/
inductive Arm where
  | primary
  | alternative

/-- A request, by the units each arm writes content under. An erase only names the units it closes, so it is not here. -/
structure Request where
  primary : List Nat
  alternative : List Nat

def Request.units (q : Request) : Arm → List Nat
  | .primary => q.primary
  | .alternative => q.alternative

/-- `recorded::Answered`: the arm that was applied, the arm a bound had no room for, or a refusal that keeps none. An
alternative chosen because the primary did not fit is apart, since its frame names the scopes the primary had no room in. -/
inductive Answered where
  | applied (arm : Arm)
  | full (arm : Arm)
  | unfit
  | refused

/-- The arms an answer says something of. -/
def Answered.names : Answered → Arm → Prop
  | .applied arm, other | .full arm, other => other = arm
  | .unfit, _ => True
  | .refused, _ => False

/-- `recorded::Recorded::of` with the outcome of its frame: the units under which a frame holds content. A commitment holds
none, and a scope of the primary counts as content under each of its units. -/
def Request.kept (q : Request) : Answered → List Nat
  | .applied arm => q.units arm
  | .full arm => q.units arm
  | .unfit => q.primary ++ q.alternative
  | .refused => []

/-- A recorded decision. -/
structure Decision where
  position : Nat
  version : Nat
  time : Int
  request : Request
  answered : Answered

/-- The frame of a decision, whose record keeps what its answer judged. -/
def Decision.frame (unit : Nat) (d : Decision) : Frame :=
  ⟨d.position, d.version, d.time, decide (unit ∈ d.request.kept d.answered)⟩

/-- The frame of a decision whose record keeps the whole request. -/
def Decision.wholeFrame (unit : Nat) (d : Decision) : Frame :=
  ⟨d.position, d.version, d.time, decide (unit ∈ d.request.primary ++ d.request.alternative)⟩

/-- `judge::materialize`: an arm that is applied, or that reaches the bounds, had its closed units read first, at the same
version, those its bindings name included. It says nothing of a refusal that read no arm, nor of an arm that was not
selected for another reason than its fit. -/
def Judged (unit resolved : Nat) (d : Decision) : Prop :=
  ∀ arm, d.answered.names arm → resolved < d.version → unit ∉ d.request.units arm

/-- **The form of the record gives the premise.** -/
theorem recorded_requests_refuse {r : Root} {unit : Nat} {log : List Decision}
    (judged : ∀ d ∈ log, ∀ resolved, r.ordered = some resolved → Judged unit resolved d) :
    r.Refuses (log.map (Decision.frame unit)) := by
  intro f hf carries resolved hat
  obtain ⟨d, hd, rfl⟩ := List.mem_map.mp hf
  have unread := judged d hd resolved hat
  have held : unit ∈ d.request.kept d.answered := of_decide_eq_true carries
  refine Nat.le_of_not_lt fun later => ?_
  cases answer : d.answered with
  | applied arm => rw [answer] at held; exact unread arm (by rw [answer]; rfl) later held
  | full arm => rw [answer] at held; exact unread arm (by rw [answer]; rfl) later held
  | unfit =>
    rw [answer] at held
    rcases List.mem_append.mp held with first | second
    · exact unread .primary (by rw [answer]; trivial) later first
    · exact unread .alternative (by rw [answer]; trivial) later second
  | refused => rw [answer] at held; simp [Request.kept] at held

/-- **A record of the whole request breaks the premise.** The member resolves the erase of time 10 at version 12 and
publishes a root there. At 20 it refuses a late request for the unit without reading an arm, or applies the primary arm of
a request whose alternative names the unit. Each decision is judged as production judges it, and each whole frame lies
above the bound. -/
theorem a_whole_request_leaves_a_covered_frame :
    let root : Root := ⟨12, 20, 12, some 12⟩
    let refused : Decision := ⟨20, 20, 30, ⟨[7], []⟩, .refused⟩
    let unselected : Decision := ⟨20, 20, 30, ⟨[1], [7]⟩, .applied .primary⟩
    root.Bounds 10
      ∧ (Judged 7 12 refused ∧ Covered 10 (refused.wholeFrame 7) ∧ ¬ (refused.wholeFrame 7).position ≤ root.through)
      ∧ (Judged 7 12 unselected ∧ Covered 10 (unselected.wholeFrame 7) ∧ ¬ (unselected.wholeFrame 7).position ≤ root.through) := by
  refine ⟨⟨by decide, 12, rfl, by decide⟩, ⟨?_, Or.inr (by decide), by decide⟩, ⟨?_, Or.inr (by decide), by decide⟩⟩
  · intro arm answer _
    exact answer.elim
  · intro arm answer _
    obtain rfl : arm = .primary := answer
    simp [Request.units]

/-- **A full bound asked before the bindings are read breaks the premise.** A write is planned under unit 7, the member
resolves the erase of the unit at version 12, the bound fills, and the write is ordered at version 20. The pass that read no
binding answers for the bound. The refusal keeps the arm, and the alternative's frame names the scope, above the bound. -/
theorem an_unread_binding_leaves_a_covered_frame :
    let root : Root := ⟨12, 20, 12, some 12⟩
    let full : Decision := ⟨20, 20, 30, ⟨[7], [1]⟩, .full .primary⟩
    let unfit : Decision := ⟨20, 20, 30, ⟨[7], [1]⟩, .unfit⟩
    root.Bounds 10
      ∧ (¬ Judged 7 12 full ∧ Covered 10 (full.frame 7) ∧ ¬ (full.frame 7).position ≤ root.through)
      ∧ (¬ Judged 7 12 unfit ∧ Covered 10 (unfit.frame 7) ∧ ¬ (unfit.frame 7).position ≤ root.through) := by
  refine ⟨⟨by decide, 12, rfl, by decide⟩, ⟨?_, Or.inr (by decide), by decide⟩, ⟨?_, Or.inr (by decide), by decide⟩⟩
  · intro judged
    exact judged .primary rfl (by decide) (by decide)
  · intro judged
    exact judged .primary trivial (by decide) (by decide)

/-- **An erase reaches the arm a full bound kept.** The frame of the refusal carries every unit of the arm, and any root that
bounds a later erase of one of them lies at or above it, so the frames destroyed for that erase include it. No row is asked. -/
theorem a_kept_denied_arm_is_destroyed {erased : Int} {r : Root} {unit first : Nat} {log : List Decision}
    {destroyed : Frame → Prop} (hr : r.Bounds erased) (order : r.Precedes (log.map (Decision.frame unit)))
    (judged : ∀ d ∈ log, ∀ resolved, r.ordered = some resolved → Judged unit resolved d)
    (dropped : ∀ f ∈ log.map (Decision.frame unit), f.position ≤ max r.through first → destroyed f)
    {d : Decision} (hd : d ∈ log) {arm : Arm} (answer : d.answered = .full arm) (held : unit ∈ d.request.units arm) :
    destroyed (d.frame unit) :=
  destroyed_below_bound hr order (recorded_requests_refuse judged) dropped _ (List.mem_map.mpr ⟨d, hd, rfl⟩)
    (Or.inr (decide_eq_true (by rw [answer]; exact held)))

/-- A bound taken from stored rows: the last position that wrote a row under the unit. A refusal writes none. -/
def storedRowBound (unit : Nat) (log : List Decision) : Nat :=
  log.foldl (fun bound d => match d.answered with
    | .applied arm => if unit ∈ d.request.units arm then max bound d.position else bound
    | _ => bound) 0

/-- **A bound from stored rows misses the denied arm.** A full bound keeps an arm under unit 7 at version 8, while the unit is
open. The member resolves its erase at version 12 and publishes a root there. The root covers the frame, and no row does. -/
theorem a_bound_from_stored_rows_misses_a_denied_arm :
    let root : Root := ⟨12, 20, 12, some 12⟩
    let full : Decision := ⟨8, 8, 15, ⟨[7], [1]⟩, .full .primary⟩
    root.Bounds 10 ∧ Judged 7 12 full ∧ Covered 10 (full.frame 7)
      ∧ (full.frame 7).position ≤ root.through ∧ ¬ (full.frame 7).position ≤ storedRowBound 7 [full] := by
  refine ⟨⟨by decide, 12, rfl, by decide⟩, ?_, Or.inr (by decide), by decide, by decide⟩
  intro _ _ later
  exact absurd later (by decide)

/-- What the decision reads of a binding point: the live unit, and whether the closure marker of the named unit is there. A
marker is retired in time, so its absence shows nothing. -/
structure Point where
  live : Option Nat
  marker : Bool

/-- `judge::require_open_bindings` for `BindingIntent::Existing`. -/
def Point.admitsExisting (p : Point) (unit : Nat) : Bool := !p.marker && p.live == some unit

/-- The same pass where it leaves a conflict to the pass that binds. -/
def Point.passesConflict (p : Point) : Bool := !p.marker && p.live.isSome

/-- **An existing unit that is admitted is open.** The premise is `ErasedUnitsStayClosed`: a closed unit is live nowhere. -/
theorem an_admitted_existing_unit_is_open {p : Point} {unit : Nat} {closed : Prop}
    (ended : closed → p.live ≠ some unit) (admitted : p.admitsExisting unit = true) : ¬ closed := by
  intro erased
  simp [Point.admitsExisting] at admitted
  exact ended erased admitted.2

/-- **A conflict passed over breaks the premise.** Unit 7 is erased, the member resolves the erase at version 12, the
marker is retired and unit 8 becomes live at the point. A write that needs unit 7 is ordered at version 20 while its bound is
full. The pass that leaves the conflict alone lets the bound answer, and the frame that keeps the arm lies above the bound. -/
theorem a_passed_conflict_leaves_a_covered_frame :
    let point : Point := ⟨some 8, false⟩
    let root : Root := ⟨12, 20, 12, some 12⟩
    let full : Decision := ⟨20, 20, 30, ⟨[7], [1]⟩, .full .primary⟩
    point.passesConflict = true ∧ point.admitsExisting 7 = false
      ∧ root.Bounds 10 ∧ Covered 10 (full.frame 7) ∧ ¬ (full.frame 7).position ≤ root.through :=
  ⟨by decide, by decide, ⟨by decide, 12, rfl, by decide⟩, Or.inr (by decide), by decide⟩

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
