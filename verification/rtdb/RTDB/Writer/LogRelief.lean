import RTDB.Writer.LogHeadroom

/-!
# Releasing retained log under pressure

`LogLoad::relief` (rust/crates/writer/src/pipeline/log_pressure.rs) picks the next step from the applied prefix, and
`Writer::run` runs it and asks again. The link area `log_relief` binds `relief` here to the contract of
`log_pressure/relief_step.rs`. `Load` keeps its byte comparisons as facts: `full` is
`segment >= roll_bytes(quota)`, `share` is `segment >= max(quota / 16, 1)`, and `heavy` is
`retained >= roll_bytes(quota)`.

`after` is what a step does when its checkpoint completes and nothing holds the sealed segments. It leaves the three
comparisons alone: a fresh segment holds upkeep only (`work = false`), and no decision reads them without work or a
sealed segment, so no bound on the upkeep's size is assumed.

* `settles`: six steps leave no step but the probe, so the path ends.
* `releases`: pressure on a segment worth rolling ends with no sealed segment and no work in the log.
* `client_admitted`: then a client append that fits the ceiling beside the upkeep is admitted.
* `held_rolls_only_full`: while a sealed segment is held, only a full segment rolls. A roll leaves no work, so none
  follows it before new work fills the next segment.
* `Log.step_safe`: every step keeps each acknowledged position in the log or under a published root. A roll moves
  neither, and a drop reaches only below the root.

`WriterCore::next_relief` also runs `probe` for a quiet writer that this decision gives no step, once per flush age. `probe`
leaves the load as it is here, so the results stand; that its answer sets `crowded` is Logkeeper's.

A step that fails, a drop that is refused, and writes admitted between steps are outside `after`. `ReliefSchedule` repeats
such a step after a delay; that it is run again is an assumption on the writer's clock, not a result here.
-/

namespace RTDB.Writer.LogRelief

/-- With a quota, an empty segment never carries a share, even below sixteen bytes. -/
def hasShare (segment : Nat) (quota : Option Nat) : Bool :=
  match quota with
  | none => true
  | some bytes => decide (max 1 (bytes / 16) ≤ segment)

/-- With no threshold, byte pressure alone cannot make a root due. -/
def reachesDue (bytes : Nat) (threshold : Option Nat) : Bool :=
  match threshold with
  | none => false
  | some limit => decide (limit ≤ bytes)

/-- Reuse a measurement only for the exact interval of sealed records it counted. -/
def cachedBelow (savedFloor savedBase bytes floor base : Nat) : Option Nat :=
  if savedFloor = floor ∧ savedBase = base then some bytes else none

def watchesUncovered (noted : Bool) (segment : Nat) (threshold : Option Nat) : Bool :=
  noted || reachesDue segment threshold

/-- The pause and the deadline are retained together for a retry of the same step at the same place. -/
def retryRun {Run : Type} (run : Run) (sameStep : Bool)
    (previous current : Nat × Nat × Option Nat) : Option Run :=
  if sameStep ∧ previous = current then some run else none

/-- A future deadline delays precisely one unchanged action.
Publishing a root, dropping a segment or changing the requested action releases that delay. -/
theorem retry_delay (deadline now : Nat) (sameStep : Bool)
    (previous current : Nat × Nat × Option Nat) (future : now < deadline) :
    now < (retryRun deadline sameStep previous current).getD now ↔
      sameStep = true ∧ previous = current := by
  unfold retryRun
  split <;> simp_all

/-- For a fixed history of record charges, reusing a count has the same watch decision as recounting. -/
theorem watched_after_cache_hit (count : Nat → Nat → Nat) (savedFloor savedBase floor base below retained : Nat)
    (noted : Bool) (threshold : Option Nat)
    (hit : cachedBelow savedFloor savedBase (count savedFloor savedBase) floor base = some below) :
    watchesUncovered noted (retained - below) threshold =
      watchesUncovered noted (retained - count floor base) threshold := by
  unfold cachedBelow at hit
  split at hit
  · rename_i same
    rcases same with ⟨rfl, rfl⟩
    rw [Option.some.inj hit]
  · contradiction

/-- A noted head needs a covering published root, even when its position is zero. -/
def pressureFlushed (noted published : Option Nat) : Bool :=
  match noted with
  | none => true
  | some head =>
    match published with
    | none => false
    | some through => decide (head ≤ through)

/-- `LogLoad`. `below` is its `sealed`. -/
structure Load where
  work : Bool
  below : Bool
  cut : Bool
  live : Bool
  flushed : Bool
  crowded : Bool
  noted : Bool
  full : Bool
  share : Bool
  heavy : Bool
  deriving DecidableEq, Repr

/-- `Relief`. -/
inductive Step where
  | publish
  | cut
  | roll
  | drop
  | probe
  deriving DecidableEq, Repr

def Load.pressed (l : Load) : Bool := l.noted || l.crowded

/-- Measuring evidence is outside the relief path and never blocks another cut. -/
def rollReady (step : Option Step) (elapsed : Bool) : Bool :=
  if step = some .roll then elapsed else false

theorem a_deferred_roll_allows_a_cut (step : Option Step) (deadline now : Nat) (sameStep : Bool)
    (previous current : Nat × Nat × Option Nat) (future : now < deadline) :
    rollReady step (decide ((retryRun deadline sameStep previous current).getD now ≤ now)) = true ↔
      step = some .roll ∧ ¬ (sameStep = true ∧ previous = current) := by
  have delays := retry_delay deadline now sameStep previous current future
  rw [← delays, Nat.not_lt]
  by_cases rolling : step = some .roll <;> simp [rollReady, rolling]

/-- `LogLoad::due`. -/
def Load.due (l : Load) : Bool := l.work && l.full

/-- `LogLoad::worth_rolling`. -/
def Load.worth (l : Load) : Bool := l.work && (l.crowded || l.share)

/-- `LogLoad::relief`. -/
def relief (l : Load) : Option Step :=
  if l.cut then
    if l.pressed || l.due || l.below then some .publish else none
  else if l.pressed && (l.due || l.worth) && l.live && !l.flushed then some .cut
  else if l.due then some .roll
  else if l.below && (l.pressed || l.heavy) then some .drop
  else if l.pressed && l.worth then some .roll
  else if l.crowded then some .probe
  else none

/-- Clearing a pending cut alone cannot credit it with publishing newer live rows. -/
theorem projected_cut (l : Load) (pressure : l.pressed = true)
    (eligible : (l.due || l.worth) = true) (live : l.live = true) (pending : l.flushed = false) :
    relief { l with cut := false } = some .cut := by
  have hp : ({ l with cut := false } : Load).pressed = true := pressure
  have he : (({ l with cut := false } : Load).due || ({ l with cut := false } : Load).worth) = true := eligible
  unfold relief
  rw [hp, he]
  simp [live, pending]

/-- A live segment eligible for relief under pressure cannot skip a new cut
unless a published root reaches the noted head. -/
theorem skipped_cut_has_root (l : Load) (head : Nat) (published : Option Nat)
    (measured : l.flushed = pressureFlushed (some head) published)
    (pressure : l.pressed = true) (eligible : (l.due || l.worth) = true) (live : l.live = true)
    (skipped : relief { l with cut := false } ≠ some .cut) :
    ∃ through, published = some through ∧ head ≤ through := by
  have covered : l.flushed = true := by
    cases h : l.flushed with
    | false => exact False.elim (skipped (projected_cut l pressure eligible live h))
    | true => rfl
  rw [measured] at covered
  cases published with
  | none => simp [pressureFlushed] at covered
  | some through =>
    exact ⟨through, rfl, by simpa [pressureFlushed] using covered⟩

/-- The step completes, and no hold keeps a covered segment. A roll's boundary cut freezes every live row. -/
def after (l : Load) : Step → Load
  | .publish => { l with cut := false, flushed := true }
  | .cut => { l with cut := true, live := false }
  | .roll => { l with below := true, cut := true, live := false, work := false }
  | .drop => { l with below := false }
  | .probe => l

def next (l : Load) : Load :=
  match relief l with
  | some s => after l s
  | none => l

def steps : Nat → Load → Load
  | 0, l => l
  | n + 1, l => steps n (next l)

/-- The path ends: after a pending cut, an early cut, its root, the roll, the boundary root and the drop, nothing but the
probe of crowded keepers is left. -/
theorem settles (l : Load) :
    relief (steps 6 l) = none ∨ relief (steps 6 l) = some .probe := by
  rcases l with ⟨work, below, cut, live, flushed, crowded, noted, full, share, heavy⟩
  cases work <;> cases below <;> cases cut <;> cases live <;> cases flushed <;> cases crowded <;> cases noted <;>
    cases full <;> cases share <;> cases heavy <;> first | exact .inl rfl | exact .inr rfl

/-- Pressure on a segment worth rolling releases every sealed segment, the one that held the work included. -/
theorem releases (l : Load) (pressed : l.pressed = true) (worth : l.worth = true) :
    (steps 6 l).below = false ∧ (steps 6 l).work = false := by
  revert pressed worth
  rcases l with ⟨work, below, cut, live, flushed, crowded, noted, full, share, heavy⟩
  cases work <;> cases below <;> cases cut <;> cases live <;> cases flushed <;> cases crowded <;> cases noted <;>
    cases full <;> cases share <;> cases heavy <;> decide

theorem releases_at_share (l : Load) (segment : Nat) (quota : Option Nat)
    (pressed : l.pressed = true) (work : l.work = true)
    (measured : l.share = hasShare segment quota) (enough : hasShare segment quota = true) :
    (steps 6 l).below = false ∧ (steps 6 l).work = false := by
  apply releases l pressed
  simp [Load.worth, work, measured, enough]

/-- With only `upkeep` bytes left, a client append that fits beside them is admitted, so it is not refused forever. -/
theorem client_admitted (T upkeep bytes : Nat) (fits : upkeep + bytes ≤ LogHeadroom.ceiling T .client) :
    LogHeadroom.run T upkeep [(.client, bytes)] = some (upkeep + bytes) := by
  simp only [LogHeadroom.run, ite_eq_left fits]

/-- While a sealed segment stays, a segment that is not full does not roll, whatever the pressure. -/
theorem held_rolls_only_full (l : Load) (held : l.below = true) (rolls : relief l = some .roll) : l.due = true := by
  revert held rolls
  rcases l with ⟨work, below, cut, live, flushed, crowded, noted, full, share, heavy⟩
  cases work <;> cases below <;> cases cut <;> cases live <;> cases flushed <;> cases crowded <;> cases noted <;>
    cases full <;> cases share <;> cases heavy <;> decide

theorem held_roll_reaches_threshold (l : Load) (segment : Nat) (threshold : Option Nat)
    (measured : l.full = reachesDue segment threshold)
    (held : l.below = true) (rolls : relief l = some .roll) :
    ∃ limit, threshold = some limit ∧ limit ≤ segment := by
  have due := held_rolls_only_full l held rolls
  cases threshold with
  | none => simp [Load.due, measured, reachesDue] at due
  | some limit =>
    simp [Load.due, measured, reachesDue] at due
    exact ⟨limit, rfl, due.2⟩

/-- A roll with a retained sealed segment always inspects the active segment for work. -/
theorem held_roll_is_watched (l : Load) (segment : Nat) (threshold : Option Nat)
    (measured : l.full = reachesDue segment threshold)
    (held : l.below = true) (rolls : relief l = some .roll) :
    watchesUncovered l.noted segment threshold = true := by
  obtain ⟨limit, rfl, enough⟩ := held_roll_reaches_threshold l segment threshold measured held rolls
  simp [watchesUncovered, reachesDue, enough]

/-- No roll follows a roll before new work arrives. -/
theorem no_roll_without_work (l : Load) (idle : l.work = false) : relief l ≠ some .roll := by
  revert idle
  rcases l with ⟨work, below, cut, live, flushed, crowded, noted, full, share, heavy⟩
  cases work <;> cases below <;> cases cut <;> cases live <;> cases flushed <;> cases crowded <;> cases noted <;>
    cases full <;> cases share <;> cases heavy <;> decide

/-- Where acknowledged records are kept: the log from `floor` through `head`, and the published root through `root`.
`base` is the first position of the active segment. -/
structure Log where
  floor : Nat
  base : Nat
  head : Nat
  root : Nat

/-- Every acknowledged position is in the log or under the root. -/
def Log.Safe (g : Log) : Prop := ∀ p, p ≤ g.head → p ≤ g.root ∨ g.floor ≤ p

/-- What a step may do to the log. -/
inductive Log.Moves : Log → Log → Prop where
  /-- Appends: the commit of any record, a cut and a Beacon included. -/
  | append (g : Log) (n : Nat) : Moves g { g with head := g.head + n }
  /-- The fresh segment starts after the head the fence recovered. -/
  | roll (g : Log) : Moves g { g with base := g.head + 1 }
  /-- A newer root covers more. -/
  | publish (g : Log) (through : Nat) (newer : g.root ≤ through) : Moves g { g with root := through }
  /-- `drop_covered` releases sealed segments that the root covers, and never the active segment. A drop can stop after any
  record, so `to` can lie inside a segment. `RTDB.System.Multi.PartialDrop.the_log_begins_under_the_root` gives `covered`. -/
  | drop (g : Log) (to : Nat) (under : to ≤ g.base) (covered : to ≤ g.root + 1) : Moves g { g with floor := to }

/-- No step of the relief path loses an acknowledged record. -/
theorem Log.step_safe {g h : Log} (safe : g.Safe) (moves : Log.Moves g h) (fresh : g.floor ≤ g.head + 1) : h.Safe := by
  cases moves with
  | append n =>
    intro p _
    by_cases old : p ≤ g.head
    · exact safe p old
    · exact .inr (by show g.floor ≤ p; omega)
  | roll => exact safe
  | publish through newer =>
    intro p le
    rcases safe p le with under | kept
    · exact .inl (Nat.le_trans under newer)
    · exact .inr kept
  | drop to under covered =>
    intro p _
    show p ≤ g.root ∨ to ≤ p
    omega

end RTDB.Writer.LogRelief
