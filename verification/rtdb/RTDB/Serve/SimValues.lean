namespace RTDB.Serve.SimValues

def admissible (value : Nat) : Prop := value < 1001

/-- After the common prefix ends, only a longer trace can have an unmatched effect. -/
def endMismatch (common left right : Nat) : Option Nat :=
  if common < max left right then some common else none

theorem endpoints : admissible 0 ∧ admissible 1000 ∧ ¬ admissible 1001 := by
  unfold admissible
  omega

theorem prefix_agreement (left right : Nat) :
    endMismatch (min left right) left right = none ↔ left = right := by
  unfold endMismatch
  split <;> simp_all <;> omega

def pinId (draw : Nat) : Nat := draw % 18446744073709551616

theorem pin_id_low_word (high low : Nat) (bounded : low < 18446744073709551616) :
    pinId (high * 18446744073709551616 + low) = low := by
  unfold pinId
  omega

def samples (chance : Nat) : Prop := 0 < chance

def injects (chance draw : Nat) : Prop := chance > draw % 1000

theorem samples_iff_possible (chance : Nat) : samples chance ↔ ∃ draw, injects chance draw := by
  unfold samples injects
  constructor
  · intro positive
    exact ⟨0, by simpa using positive⟩
  · rintro ⟨draw, hit⟩
    exact Nat.lt_of_le_of_lt (Nat.zero_le _) hit

def reachable (cut running : Bool) : Prop := running = true ∧ cut = false

/-- Healing the link cannot replace a stopped session, and a restart cannot heal a cut. -/
theorem independent_barriers (cut running : Bool) :
    reachable cut running ↔ reachable cut true ∧ reachable false running := by
  cases cut <;> cases running <;> simp [reachable]

def stillRunning (running lostPower : Bool) : Prop :=
  running = true ∧ lostPower = false

def maintenanceCompleted (storageOK heldBack : Bool) : Prop :=
  heldBack = false ∧ storageOK = true

theorem maintenance_failure (storageOK heldBack : Bool) :
    ¬ maintenanceCompleted storageOK heldBack ↔ storageOK = false ∨ heldBack = true := by
  cases storageOK <;> cases heldBack <;> simp [maintenanceCompleted]

theorem power_loss_blocks_calls (running live cut : Bool)
    (step : live = true ↔ stillRunning running true) : ¬ reachable cut live := by
  intro connected
  have kept := step.mp connected.1
  simp [stillRunning] at kept

def liveAfterOpen (running succeeded : Bool) : Prop :=
  succeeded = true ∨ running = true

/-- Restart detaches the old session before opening the disk and leaves the link alone. -/
theorem restart_reachable (cut succeeded live : Bool)
    (step : live = true ↔ liveAfterOpen false succeeded) :
    reachable cut live ↔ succeeded = true ∧ cut = false := by
  simp [reachable, step, liveAfterOpen]

def answered (requestLost answerLost : Bool) : Prop :=
  requestLost = false ∧ answerLost = false

def callerAnswer (delivered ready : Bool) : Prop :=
  ready = true ∧ delivered = true

theorem caller_answer_iff (requestLost answerLost ready delivered : Bool)
    (route : delivered = true ↔ answered requestLost answerLost) :
    callerAnswer delivered ready ↔ ready = true ∧ requestLost = false ∧ answerLost = false := by
  simp only [callerAnswer, route, answered]

def executes (connected requestLost : Bool) : Prop :=
  requestLost = false ∧ connected = true

/-- Among requests that ran, the caller lacks an answer exactly when the return trip failed. -/
theorem executed_without_answer (connected requestLost answerLost : Bool) :
    executes connected requestLost ∧ ¬ answered requestLost answerLost ↔
      connected = true ∧ requestLost = false ∧ answerLost = true := by
  cases connected <;> cases requestLost <;> cases answerLost <;> simp [executes, answered]

theorem injection_endpoints (draw : Nat) : ¬ injects 0 draw ∧ injects 1000 draw := by
  unfold injects
  omega

theorem answer_requires_both_directions (cut running requestLost answerLost : Bool)
    (connected : reachable cut running) (reply : answered requestLost answerLost) :
    cut = false ∧ running = true ∧ requestLost = false ∧ answerLost = false :=
  ⟨connected.2, connected.1, reply⟩

def due (now deadline : Nat) : Prop := deadline ≤ now

def wakeThrough (now target : Nat) : Nat := max now target

def allocatable (seat : Nat) : Prop := seat + 1 ≤ 18446744073709551615

theorem wakes_exactly_due (now target deadline seat : Nat) (allocated : allocatable seat) :
    (deadline < wakeThrough now target ∨
      (deadline = wakeThrough now target ∧ seat < 18446744073709551615)) ↔
      due now deadline ∨ due target deadline := by
  unfold allocatable at allocated
  unfold wakeThrough due
  omega

theorem stays_due {now later deadline : Nat} (ready : due now deadline) (step : now ≤ later) :
    due later deadline := Nat.le_trans ready step

def wallRange (value : Int) : Int :=
  if value > 9223372036854775807 then 9223372036854775807
  else if value < -9223372036854775808 then -9223372036854775808
  else value

theorem wall_range_bounds (value : Int) :
    -9223372036854775808 ≤ wallRange value ∧ wallRange value ≤ 9223372036854775807 := by
  unfold wallRange
  split
  · omega
  · split <;> omega

end RTDB.Serve.SimValues
