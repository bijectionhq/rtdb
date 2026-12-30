import RTDB.Writer.LogHeadroom

/-!
# Releasing retained log under pressure

`LogLoad::relief` (rust/crates/writer/src/pipeline/log_pressure.rs) picks the next step from the applied prefix, and
`Writer::run` runs it and asks again. The link area `log_relief` binds `relief` here to the contract of
`log_pressure/relief_step.rs`. `Load` keeps its byte comparisons as facts: `full` is
`uncovered >= due_bytes(quota)`, `share` is `uncovered >= max(quota / 16, 1)`, and `heavy` is
`retained >= due_bytes(quota)`.

`after` is what a step does when it completes and nothing holds the covered prefix. It leaves the three
comparisons alone: after a root covers the work, `work = false`, and no decision reads them without work or
covered records to trim, so no bound on upkeep's size is assumed.

* `settles`: five steps leave no relief step, so the path ends.
* `releases`: pressure on uncovered work worth a root ends with nothing left to trim and no uncovered work in the log.
* `client_admitted`: then a client append that fits the ceiling beside the upkeep is admitted.
* `no_root_without_work`: no cut or root runs when there is no uncovered work.
* `Log.step_safe`: every step keeps each acknowledged position in the log or under a published root.

A step that fails, a trim that is refused, and writes admitted between steps are outside `after`. `ReliefSchedule` repeats
such a step after a delay; that it is run again is an assumption on the writer's clock, not a result here.
-/

namespace RTDB.Writer.LogRelief

/-- With a quota, zero uncovered bytes never carry a share, even below sixteen bytes. -/
def hasShare (uncovered : Nat) (quota : Option Nat) : Bool :=
  match quota with
  | none => true
  | some bytes => decide (max 1 (bytes / 16) ≤ uncovered)

/-- With no threshold, byte pressure alone cannot make a root due. -/
def reachesDue (bytes : Nat) (threshold : Option Nat) : Bool :=
  match threshold with
  | none => false
  | some limit => decide (limit ≤ bytes)

/-- Reuse a measurement only for the exact interval of covered records it counted. -/
def cachedBelow (savedFloor savedEnd bytes floor end_ : Nat) : Option Nat :=
  if savedFloor = floor ∧ savedEnd = end_ then some bytes else none

def watchesUncovered (noted : Bool) (uncovered : Nat) (threshold : Option Nat) : Bool :=
  noted || reachesDue uncovered threshold

/-- The pause and the deadline are retained together for a retry of the same step at the same floor and root. -/
def retryRun {Run : Type} (run : Run) (sameStep : Bool)
    (previous current : Nat × Option Nat) : Option Run :=
  if sameStep ∧ previous = current then some run else none

/-- A future deadline delays precisely one unchanged action.
Publishing a root, trimming the log or changing the requested action releases that delay. -/
theorem retry_delay (deadline now : Nat) (sameStep : Bool)
    (previous current : Nat × Option Nat) (future : now < deadline) :
    now < (retryRun deadline sameStep previous current).getD now ↔
      sameStep = true ∧ previous = current := by
  unfold retryRun
  split <;> simp_all

/-- For a fixed history of record charges, reusing a count has the same watch decision as recounting. -/
theorem watched_after_cache_hit (count : Nat → Nat → Nat) (savedFloor savedEnd floor end_ below retained : Nat)
    (noted : Bool) (threshold : Option Nat)
    (hit : cachedBelow savedFloor savedEnd (count savedFloor savedEnd) floor end_ = some below) :
    watchesUncovered noted (retained - below) threshold =
      watchesUncovered noted (retained - count floor end_) threshold := by
  unfold cachedBelow at hit
  split at hit
  · rename_i same
    rcases same with ⟨rfl, rfl⟩
    rw [Option.some.inj hit]
  · contradiction

/-- `LoadFacts`. -/
structure Load where
  work : Bool
  trims : Bool
  cut : Bool
  live : Bool
  noted : Bool
  full : Bool
  share : Bool
  heavy : Bool
  deriving DecidableEq, Repr

/-- `Relief` steps returned by `relief`. (`Measure` is only added by the caller when `relief` is `none`.) -/
inductive Step where
  | publish
  | cut
  | root
  | trim
  deriving DecidableEq, Repr

/-- `due`. -/
def Load.due (l : Load) : Bool := l.work && l.full

/-- `worth`. -/
def Load.worth (l : Load) : Bool := l.work && l.share

/-- `relief`. -/
def relief (l : Load) : Option Step :=
  if l.cut then
    if l.noted || l.due || l.trims then some .publish else none
  else if l.trims && (l.noted || l.heavy) then some .trim
  else if l.due || (l.noted && l.worth) then
    if l.live then some .cut else some .root
  else none

/-- Clearing a pending cut when no trim is owed and live work is due or worth a root under pressure calls for a cut. -/
theorem projected_cut (l : Load) (noTrim : l.trims = false)
    (eligible : (l.due || (l.noted && l.worth)) = true) (live : l.live = true) :
    relief { l with cut := false } = some .cut := by
  unfold relief
  simp [noTrim, Load.due, Load.worth] at eligible ⊢
  simp [eligible, live]

/-- The step completes, and no hold keeps covered records. Publishing a pending cut or an empty root covers the
uncovered work; a cut freezes live rows into a pending publication; a trim releases covered records. -/
def after (l : Load) : Step → Load
  | .publish => { l with cut := false, trims := true, work := false }
  | .cut => { l with cut := true, live := false }
  | .root => { l with trims := true, work := false }
  | .trim => { l with trims := false }

def next (l : Load) : Load :=
  match relief l with
  | some s => after l s
  | none => l

def steps : Nat → Load → Load
  | 0, l => l
  | n + 1, l => steps n (next l)

/-- The path ends: after publishing any pending cut, trimming, cutting/rooting uncovered work, publishing, and
trimming, no relief step remains. -/
theorem settles (l : Load) :
    relief (steps 5 l) = none := by
  rcases l with ⟨work, trims, cut, live, noted, full, share, heavy⟩
  cases work <;> cases trims <;> cases cut <;> cases live <;> cases noted <;>
    cases full <;> cases share <;> cases heavy <;> rfl

/-- Pressure on uncovered work worth a root releases every covered prefix and covers the work. -/
theorem releases (l : Load) (noted : l.noted = true) (worth : l.worth = true) :
    (steps 5 l).trims = false ∧ (steps 5 l).work = false := by
  revert noted worth
  rcases l with ⟨work, trims, cut, live, noted, full, share, heavy⟩
  cases work <;> cases trims <;> cases cut <;> cases live <;> cases noted <;>
    cases full <;> cases share <;> cases heavy <;> decide

theorem releases_at_share (l : Load) (uncovered : Nat) (quota : Option Nat)
    (noted : l.noted = true) (work : l.work = true)
    (measured : l.share = hasShare uncovered quota) (enough : hasShare uncovered quota = true) :
    (steps 5 l).trims = false ∧ (steps 5 l).work = false := by
  apply releases l noted
  simp [Load.worth, work, measured, enough]

/-- With only `upkeep` bytes left, a client append that fits beside them is admitted, so it is not refused forever. -/
theorem client_admitted (T upkeep bytes : Nat) (fits : upkeep + bytes ≤ LogHeadroom.ceiling T .client) :
    LogHeadroom.run T upkeep [(.client, bytes)] = some (upkeep + bytes) := by
  simp only [LogHeadroom.run, ite_eq_left fits]

/-- No cut or root runs when there is no uncovered work. -/
theorem no_root_without_work (l : Load) (idle : l.work = false) :
    relief l ≠ some .cut ∧ relief l ≠ some .root := by
  revert idle
  rcases l with ⟨work, trims, cut, live, noted, full, share, heavy⟩
  cases work <;> cases trims <;> cases cut <;> cases live <;> cases noted <;>
    cases full <;> cases share <;> cases heavy <;> decide

/-- Where acknowledged records are kept: the log from `floor` through `head`, and the published root through `root`. -/
structure Log where
  floor : Nat
  head : Nat
  root : Nat

/-- Every acknowledged position is in the log or under the root. -/
def Log.Safe (g : Log) : Prop := ∀ p, p ≤ g.head → p ≤ g.root ∨ g.floor ≤ p

/-- What a step may do to the log. -/
inductive Log.Moves : Log → Log → Prop where
  /-- Appends: the commit of any record, a cut and a root included. -/
  | append (g : Log) (n : Nat) : Moves g { g with head := g.head + n }
  /-- A newer root covers more. -/
  | publish (g : Log) (through : Nat) (newer : g.root ≤ through) : Moves g { g with root := through }
  /-- Trimming advances the floor only within what the published root covers. -/
  | trim (g : Log) (to : Nat) (covered : to ≤ g.root + 1) : Moves g { g with floor := to }

/-- No step of the relief path loses an acknowledged record. -/
theorem Log.step_safe {g h : Log} (safe : g.Safe) (moves : Log.Moves g h) (fresh : g.floor ≤ g.head + 1) : h.Safe := by
  cases moves with
  | append n =>
    intro p _
    by_cases old : p ≤ g.head
    · exact safe p old
    · exact .inr (by show g.floor ≤ p; omega)
  | publish through newer =>
    intro p le
    rcases safe p le with under | kept
    · exact .inl (Nat.le_trans under newer)
    · exact .inr kept
  | trim to covered =>
    intro p _
    show p ≤ g.root ∨ to ≤ p
    omega

end RTDB.Writer.LogRelief
