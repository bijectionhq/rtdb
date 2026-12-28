import Std

/-! The writer decides over observed flags and counts.
The caller supplies the predecessor coordinates and the loss bound. -/

namespace RTDB.Writer.Burst

def nonemptyWindow (slots : Nat) : Nat :=
  max 1 slots

def mutationCost (records : Nat) : Nat :=
  max 1 records

def appendIdle (in_flight unclaimed : Bool) : Prop :=
  in_flight = false ∧ unclaimed = false

def deadlineMustWait (deadlines in_flight : Bool) : Prop :=
  deadlines = true ∧ in_flight = true

def burstDrained (preparing unclaimed staged refresh : Bool) : Prop :=
  preparing = false ∧ unclaimed = false ∧ staged = false ∧ refresh = false

def intakeOpen (allows pending barrier held : Bool) : Prop :=
  allows = true ∧ pending = false ∧ barrier = false ∧ held = false

def canFill (queued limit : Nat) (full barrier priority : Bool) : Prop :=
  queued < limit ∧ full = false ∧ barrier = false ∧ priority = false

def joinsBurst (erases validationOnly ticketed : Bool) : Prop :=
  erases = false ∧ validationOnly = false ∧ ticketed = false

def bypassesRefresh (pinned individual batchable : Bool) : Prop :=
  pinned = false ∧ individual = false ∧ batchable = true

def refreshPriority (held active_batches : Bool) : Prop :=
  held = true ∨ active_batches = true

def startRefresh (active pending : Bool) : Prop :=
  active = false ∧ pending = true

def oversizedCopies (record_too_large reads_too_long : Bool) : Prop :=
  record_too_large = true ∨ reads_too_long = true

def waitForCopies (too_large reserve_lent : Bool) : Prop :=
  too_large = false ∧ reserve_lent = true

def installedTail (installed : Nat) : Option Nat :=
  if installed = 0 then none else some (installed - 1)

def stopAtPinned (missed pinned : Bool) : Prop :=
  missed = true ∧ pinned = true

def waveMasks (missed repays held : Bool) : Prop :=
  missed = false ∧ repays = true ∧ held = true

def waveCapacity (requests room : Nat) : Nat :=
  min requests room

def needsStagedVersions (index : Nat) (checks_versions : Bool) : Prop :=
  index ≠ 0 ∧ checks_versions = true

def repairCharge (charged bytes : Nat) : Nat :=
  max charged bytes

def needsReadTask (missing replay : Bool) : Prop :=
  missing = true ∨ replay = true

def rebaseLocally (same_cut needs_task : Bool) : Prop :=
  same_cut = false ∧ needs_task = false

def eraseRoom (closing removals : Nat) : Nat :=
  min (closing + removals) (2 ^ 64 - 1)

def completeAttempt (replayed suspended : Bool) : Prop :=
  replayed = false ∧ suspended = false

def retainedCut (proposed current : Nat) (loss : Option Nat) : Nat :=
  min (max proposed current) (loss.getD 0)

def samePredecessor (through time expected_through expected_at : Nat) : Prop :=
  through = expected_through ∧ time = expected_at

def mustReprepare (exact ordered : Bool) : Prop :=
  exact = false ∧ ordered = true

def jobHeadMatches (head through : Nat) (same_meta : Bool) : Prop :=
  head = through ∧ same_meta = true

def boundaryMatches (base first sealed last : Nat) : Prop :=
  base = first ∧ sealed = last

theorem positive_admission (slots records : Nat) :
    0 < nonemptyWindow slots ∧ 0 < mutationCost records := by
  unfold nonemptyWindow mutationCost
  omega

theorem drained_is_idle {preparing unclaimed staged refresh : Bool}
    (empty : burstDrained preparing unclaimed staged refresh) :
    appendIdle false unclaimed ∧ staged = false ∧ refresh = false :=
  ⟨⟨rfl, empty.2.1⟩, empty.2.2⟩

theorem active_refresh_cannot_restart (pending : Bool) : ¬ startRefresh true pending := by
  simp [startRefresh]

theorem deadline_excludes_idle {deadlines flight : Bool}
    (wait : deadlineMustWait deadlines flight) (unclaimed : Bool) :
    ¬ appendIdle flight unclaimed := by
  exact fun idle => Bool.noConfusion (wait.2.symm.trans idle.1)

theorem barrier_blocks_both (allows pending held full priority : Bool) (queued limit : Nat) :
    ¬ intakeOpen allows pending true held ∧ ¬ canFill queued limit full true priority := by
  simp [intakeOpen, canFill]

theorem priority_blocks_fill {held batches priority : Bool}
    (observed : priority = true ↔ refreshPriority held batches)
    (busy : held = true ∨ batches = true) (queued limit : Nat) (full barrier : Bool) :
    ¬ canFill queued limit full barrier priority := by
  have high := observed.mpr busy
  simp [canFill, high]

theorem publication_waits (pinned batchable : Bool) :
    ¬ bypassesRefresh pinned true batchable := by
  simp [bypassesRefresh]

theorem serial_work_cannot_bypass {erases validationOnly ticketed batchable : Bool}
    (observed : batchable = true ↔ joinsBurst erases validationOnly ticketed)
    (serial : erases = true ∨ validationOnly = true ∨ ticketed = true) (pinned individual : Bool) :
    ¬ bypassesRefresh pinned individual batchable := by
  intro bypass
  have admitted := observed.mp bypass.2.2
  unfold joinsBurst at admitted
  grind

theorem oversized_never_waits {record reads large : Bool}
    (observed : large = true ↔ oversizedCopies record reads)
    (excess : record = true ∨ reads = true) (lent : Bool) : ¬ waitForCopies large lent := by
  have oversized := observed.mpr excess
  simp [waitForCopies, oversized]

theorem wave_tail {requests room : Nat} (positive : 0 < waveCapacity requests room) :
    ∃ i, installedTail (waveCapacity requests room) = some i ∧ i < requests ∧ i < room := by
  unfold installedTail
  rw [ite_eq_right (by omega)]
  refine ⟨_, rfl, ?_⟩
  unfold waveCapacity at *
  omega

theorem first_needs_no_staging (checks : Bool) : ¬ needsStagedVersions 0 checks := by
  simp [needsStagedVersions]

theorem repair_preserves_both (charged bytes : Nat) :
    charged ≤ repairCharge charged bytes ∧ bytes ≤ repairCharge charged bytes := by
  unfold repairCharge
  omega

theorem no_local_replay {task : Bool} (same missing suspended : Bool)
    (observed : task = true ↔ needsReadTask missing true) :
    ¬ rebaseLocally same task ∧ ¬ completeAttempt true suspended := by
  have needs := observed.mpr (Or.inr rfl)
  simp [rebaseLocally, needs, completeAttempt]

theorem pinned_miss_stops : stopAtPinned true true := ⟨rfl, rfl⟩

theorem a_wave_cannot_cross_a_pinned_miss {missed pinned repays held : Bool}
    (stop : stopAtPinned missed pinned) : ¬ waveMasks missed repays held := by
  simp [waveMasks, stop.1]

theorem erase_room_exact (closing removals : Nat) :
    eraseRoom closing removals = closing + removals ↔ closing + removals < 2 ^ 64 := by
  unfold eraseRoom
  omega

theorem retention_bounds (p c cap : Nat) :
    retainedCut p c none = 0 ∧ retainedCut p c (some cap) ≤ cap ∧
    (c ≤ cap → c ≤ retainedCut p c (some cap)) := by
  simp only [retainedCut, Option.getD]
  omega

theorem predecessor_time_matters (p t other : Nat) (changed : t ≠ other) :
    ¬ samePredecessor p t p other := fun same => changed same.2

theorem exact_never_reprepares (ordered : Bool) : ¬ mustReprepare true ordered := by
  simp [mustReprepare]

theorem publication_coordinates {h t base first sealed last : Nat} {metadata : Bool}
    (job : jobHeadMatches h t metadata) (boundary : boundaryMatches base first sealed last) :
    metadata = true ∧ h = t ∧ base = first ∧ sealed = last := ⟨job.2, job.1, boundary⟩

end RTDB.Writer.Burst
