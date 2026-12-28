namespace RTDB.Writer.MemoryEvidence

inductive Admission where
  | unavailable
  | regressed
  | conflict
  | ready

def admission (live matchesLog occupied : Bool) : Admission :=
  if live then
    if matchesLog then
      if occupied then .conflict else .ready
    else .regressed
  else .unavailable

def sameLog (local_request : Bool) (requested_head : Bool) : Prop :=
  local_request ∧ requested_head

def successor (head : Nat) (through : Nat) : Prop :=
  through = head + 1

def canInstall (adjacent : Bool) (later : Bool) (predecessor : Bool) : Prop :=
  adjacent ∧ later ∧ predecessor

def commitEffects (time : Option Int) (erases withheld : Bool) : Option (Bool × Option Int) :=
  time.map fun _ => (withheld, if erases then time else none)

def contribution (own namesKeys : Bool) : Nat × Nat :=
  ((!own).toNat, (!namesKeys).toNat)

def advanced (now prior : Nat × Nat) : Prop :=
  prior.1 < now.1 ∨ prior.2 < now.2

def sameEncoding (current leftFirst rightFirst : Bool) (prior : Option Bool) : Prop :=
  current ∧ leftFirst = rightFirst ∧ (leftFirst ∨ prior = some true)

theorem foreignLog (occupied : Bool) : admission true false occupied = .regressed := by
  rfl

theorem replayAdvances (head through : Nat) (next : successor head through) : head < through := by
  unfold successor at next
  omega

theorem settlesAtDecision (time : Option Int) (erases withheld redact : Bool) (stamp : Int) :
    commitEffects time erases withheld = some (redact, some stamp) ↔
      time = some stamp ∧ erases = true ∧ withheld = redact := by
  cases time <;> cases erases <;> simp [commitEffects, and_comm]

theorem settlement (own namesKeys : Bool) (i k : Nat) :
    let delta := contribution own namesKeys
    advanced (i + delta.1, k + delta.2) (i, k) ↔ ¬own ∨ ¬namesKeys := by
  cases own <;> cases namesKeys <;> simp [advanced, contribution]

theorem replacedBase (current : Bool) : ¬sameEncoding current false false (some false) := by
  simp [sameEncoding]

end RTDB.Writer.MemoryEvidence
