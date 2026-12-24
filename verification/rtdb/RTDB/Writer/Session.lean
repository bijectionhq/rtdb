import RTDB.Writer.Port
import RTDB.Read.Ack
import RTDB.Recovery.Readiness
import RTDB.Writer.BurstStep

/-!
# The session of a writer

`step` is what a writer does with one event. A serving writer sends a group of records while earlier groups are in flight.
`Phase.writable` holds the end of each of those groups, oldest first. The last end is the last position sent, and `State.applied`
is the last position applied. Whether a group goes is `BurstStep.maySend`, and what follows a failure is `BurstStep.holdsNone`:
the rules that the writer's own code is bound to (link area `burst_step`).

A group can reach the keepers in several packets, each taken whole (`append_group_ranges` in `log/src/segment_log.rs`). So the
log can end inside a group. The group then stays in flight until its own end is applied.

The model lets a failure be reported at any time. It does not say that a group reported as held nowhere stays out of the log.
Lean was not run on this file since the groups in flight came in.
-/

namespace RTDB.Writer.Session

inductive Phase where
  | follower
  | claiming (epoch : Nat) (expect : Option Nat) (requestedFloor : Nat)
  | install (epoch cover : Nat)
  | installed (epoch cover : Nat)
  /-- `flight` holds the ends of the groups sent and not yet applied, oldest first. -/
  | writable (epoch cover : Nat) (flight : List Nat)
  /-- The log may hold a group whose reply is unknown. Nothing is sent until a fresh read has settled the end. -/
  | recovering (epoch : Nat)
  | withdrawn
  | regressed
  deriving Repr, DecidableEq

structure State where
  phase : Phase
  seen : Nat
  applied : Nat
  deriving Repr, DecidableEq

/-- What the burst knows when it asks to send: the seat's gate, the bound on groups in flight, and whether the newest group
holds the next one back. -/
structure Burst where
  gate : Option BurstStep.SendGate := some .opened
  depth : Nat := 0
  held : Bool := false
  deriving Repr, DecidableEq

inductive Event where
  | claim (guard : Guard) (expect : Option Nat)
  | claimed (epoch cover : Nat)
  | ledgerInstalled (epoch : Nat)
  | applied (through : Nat)
  /-- One group of `more + 1` records, decided on the position `basis`. -/
  | submit (basis : Nat) (more : Nat := 0) (burst : Burst := {})
  /-- How the groups in flight ended, from the first one that failed on. -/
  | failed (ends : List BurstStep.Ended)
  | readBack (epoch through : Nat) (sameIdentity : Bool)
  | observe (epoch head appliedAtRequest : Nat) (linearizable : Bool)
  | regressed
  deriving Repr, DecidableEq

inductive Effect where
  | claim (epoch : Nat) (guard : Guard)
  | ledgerInstall (epoch : Nat)
  | readThrough (cover : Nat)
  | serve (cover : Nat)
  | append (epoch pos : Nat)
  | ack (through : Nat)
  | demote
  | stop
  deriving Repr, DecidableEq

def nextEpoch (seen : Nat) : Option Nat :=
  if seen < 2 ^ 64 - 1 then some (seen + 1) else none

def handoffOk (expect : Option Nat) (cover : Nat) : Bool :=
  match expect with
  | none => true
  | some p => decide (p = cover)

inductive ClaimAdmission where
  | displaced | handoffFenced | regressed | install
  deriving Repr, DecidableEq

def claimAdmission (epoch seen : Nat) (expect : Option Nat) (cover requestedFloor applied : Nat) :
    ClaimAdmission :=
  if epoch < seen then .displaced
  else if !handoffOk expect cover then .handoffFenced
  else if cover < requestedFloor then .regressed
  else if cover < applied then .displaced
  else .install

inductive Retry where
  | committed | resend (pos : Nat) | unknown
  deriving Repr, DecidableEq

def afterUnavailable (basis last head : Nat) (matchedThrough : Option Nat) (mine : Bool) : Retry :=
  match matchedThrough with
  | none => .unknown
  | some matched =>
    if last ≤ head ∧ matched = last then .committed
    else if mine = true ∧ matched = head ∧ basis ≤ head ∧ head < last then .resend (head + 1)
    else .unknown

/-- Whether a fresh round's answer is the claim of the writer at `epoch`: held under `tenure`, that very epoch, at a head
at or past `fenced`, the end its predecessor was sealed at. Production `recovery/cursor.rs` `holds` (link area
`writer_recovery`), which `cursor::claimed` takes; with `Schedule.recoveryAdmits` (`cursor::admits`) it decides the
`claimed` arm of `step` (`RTDB.Link.writer_recovery.claimed_installs`). -/
def claimHolds (epoch tenure fenced head : Nat) : Bool := decide (tenure = epoch ∧ fenced ≤ head)

def mayServe (installed : Option Nat) (epoch cover applied : Nat) : Bool :=
  decide (installed = some epoch ∧ cover = applied)

/-- `sent` is the last position sent, which is the applied one when nothing is in flight. -/
def mayAppend (installed : Option Nat) (epoch basis sent : Nat) : Bool :=
  decide (basis = sent ∧ installed = some epoch)

/-- The last position sent: the end of the newest group in flight, or the applied position. -/
def sentEnd (flight : List Nat) (applied : Nat) : Nat := flight.getLast?.getD applied

/-- The appends of one group: `count` records behind `basis`. -/
def appends (epoch basis : Nat) : Nat → List Effect
  | 0 => []
  | count + 1 => .append epoch (basis + 1) :: appends epoch (basis + 1) count

def installMatches (claimed installed : Nat) : Bool := decide (claimed = installed)

def canRetake (same whole custody : Bool) (applied basis : Nat) : Bool :=
  same && whole && custody && decide (applied = basis)

def canRefuse (uncertain whole : Bool) : Bool := !uncertain && whole

def ackIfApplied (last applied : Nat) (committed : Bool) : Bool :=
  Read.Ack.mayAcknowledge last last applied committed

def ready (s : State) (epoch cover : Nat) : State × List Effect :=
  match Recovery.Readiness.readiness s.applied cover true (some cover) cover true with
  | .writable _ => ({ s with phase := .writable epoch cover [] }, [.serve cover])
  | .regressed => ({ s with phase := .withdrawn }, [.stop])
  | _ => ({ s with phase := .installed epoch cover }, [.readThrough cover])

theorem ready_eq (s : State) (epoch cover : Nat) :
    ready s epoch cover =
      if s.applied = cover then ({ s with phase := .writable epoch cover [] }, [.serve cover])
      else if s.applied > cover then ({ s with phase := .withdrawn }, [.stop])
      else ({ s with phase := .installed epoch cover }, [.readThrough cover]) := by
  by_cases same : s.applied = cover
  · simp [ready, Recovery.Readiness.readiness, same]
  by_cases past : cover < s.applied
  · simp [ready, Recovery.Readiness.readiness, past, same]
  have reverse : cover ≠ s.applied := Ne.symm same
  have behind : s.applied < cover := by omega
  simp [ready, Recovery.Readiness.readiness, past, same, reverse, behind]

/-- What a fresh head does to a writer that waits for the end of its log. At its own epoch it replays through that head and
serves again. A head of a later epoch withdraws it. -/
def recovered (s : State) (own epoch head appliedAtRequest : Nat) (linearizable : Bool) : State × List Effect :=
  if linearizable && decide (head < appliedAtRequest) then
    ({ s with seen := max s.seen epoch, phase := .regressed }, [.stop])
  else if linearizable && decide (epoch = own) then
    ({ s with seen := max s.seen epoch, phase := .installed own head }, [.readThrough head])
  else if own < epoch then ({ s with seen := max s.seen epoch, phase := .withdrawn }, [.demote])
  else ({ s with seen := max s.seen epoch }, [])

def step (s : State) (event : Event) : State × List Effect :=
  match s.phase, event with
  | .regressed, _ => (s, [])
  | _, .regressed => ({ s with phase := .regressed }, [.stop])
  | .recovering own, .observe epoch head appliedAtRequest linearizable =>
    recovered s own epoch head appliedAtRequest linearizable
  | _, .observe epoch head appliedAtRequest linearizable =>
    let next := { s with seen := max s.seen epoch }
    if linearizable && decide (head < appliedAtRequest) then ({ next with phase := .regressed }, [.stop])
    else (next, [])
  | .follower, .claim guard expect | .withdrawn, .claim guard expect =>
    match nextEpoch s.seen with
    | none => (s, [])
    | some e => ({ s with phase := .claiming e expect s.applied, seen := e }, [.claim e guard])
  | .claiming e expect requestedFloor, .claimed epoch cover =>
    if e ≠ epoch then (s, [])
    else match claimAdmission epoch s.seen expect cover requestedFloor s.applied with
      | .displaced => ({ s with phase := .withdrawn }, [.demote])
      | .handoffFenced => ({ s with phase := .withdrawn }, [.stop])
      | .regressed => ({ s with phase := .regressed }, [.stop])
      | .install => ({ s with phase := .install epoch cover }, [.ledgerInstall epoch])
  | .install e cover, .ledgerInstalled epoch =>
    if e = epoch then ready s e cover else (s, [])
  | .installed e cover, .applied p => ready { s with applied := max s.applied p } e cover
  | .writable e cover flight, .applied p =>
    ({ s with applied := max s.applied p,
              phase := .writable e cover (flight.filter fun last => decide (max s.applied p < last)) }, [])
  | _, .applied p => ({ s with applied := max s.applied p }, [])
  | .writable epoch cover flight, .submit basis more burst =>
    if basis = sentEnd flight s.applied ∧ basis + more < 2 ^ 64 - 1 ∧
        BurstStep.maySend burst.gate flight.length burst.depth burst.held = true
    then ({ s with phase := .writable epoch cover (flight ++ [basis + more + 1]) }, appends epoch basis (more + 1))
    else (s, [])
  | .writable e cover flight, .failed ends =>
    if BurstStep.holdsNone ends = true
    then ({ s with phase := .writable e cover (flight.take (flight.length - ends.length)) }, [])
    else ({ s with phase := .recovering e }, [])
  | .writable e _ _, .readBack epoch through sameIdentity =>
    if e = epoch ∧ ackIfApplied through s.applied sameIdentity = true
    then (s, [.ack through]) else (s, [])
  | _, _ => (s, [])

@[simp] theorem sentEnd_nil (applied : Nat) : sentEnd [] applied = applied := rfl

@[simp] theorem sentEnd_append (flight : List Nat) (last applied : Nat) :
    sentEnd (flight ++ [last]) applied = last := by simp [sentEnd]

@[simp] theorem appends_one (epoch basis : Nat) : appends epoch basis 1 = [.append epoch (basis + 1)] := rfl

/-- A group sends its records at the positions behind its basis, and nothing else. -/
@[simp] theorem mem_appends {x : Effect} {epoch basis count : Nat} :
    x ∈ appends epoch basis count ↔ ∃ i, i < count ∧ x = .append epoch (basis + 1 + i) := by
  induction count generalizing basis with
  | zero =>
    constructor
    · intro there
      cases there
    · rintro ⟨i, within, _⟩
      exact absurd within (Nat.not_lt_zero i)
  | succ count ih =>
    constructor
    · intro there
      rcases List.mem_cons.mp there with first | later
      · exact ⟨0, Nat.succ_pos _, first⟩
      · obtain ⟨i, within, same⟩ := ih.mp later
        refine ⟨i + 1, Nat.succ_lt_succ within, ?_⟩
        rw [same, show basis + 1 + 1 + i = basis + 1 + (i + 1) by omega]
    · rintro ⟨i, within, same⟩
      cases i with
      | zero => exact List.mem_cons.mpr (.inl same)
      | succ i =>
        refine List.mem_cons.mpr (.inr (ih.mpr ⟨i, Nat.lt_of_succ_lt_succ within, ?_⟩))
        rw [same, show basis + 1 + (i + 1) = basis + 1 + 1 + i by omega]

private theorem recovered_cases (s : State) (own epoch head asked : Nat) (linearizable : Bool) :
    recovered s own epoch head asked linearizable =
        ({ s with seen := max s.seen epoch, phase := .regressed }, [.stop]) ∨
      recovered s own epoch head asked linearizable =
        ({ s with seen := max s.seen epoch, phase := .installed own head }, [.readThrough head]) ∨
      recovered s own epoch head asked linearizable =
        ({ s with seen := max s.seen epoch, phase := .withdrawn }, [.demote]) ∨
      recovered s own epoch head asked linearizable = ({ s with seen := max s.seen epoch }, []) := by
  unfold recovered
  split
  · exact .inl rfl
  · split
    · exact .inr (.inl rfl)
    · split
      · exact .inr (.inr (.inl rfl))
      · exact .inr (.inr (.inr rfl))

@[simp] theorem recovered_applied (s : State) (own epoch head asked : Nat) (linearizable : Bool) :
    (recovered s own epoch head asked linearizable).1.applied = s.applied := by
  rcases recovered_cases s own epoch head asked linearizable with h | h | h | h <;> rw [h]

@[simp] theorem recovered_seen (s : State) (own epoch head asked : Nat) (linearizable : Bool) :
    (recovered s own epoch head asked linearizable).1.seen = max s.seen epoch := by
  rcases recovered_cases s own epoch head asked linearizable with h | h | h | h <;> rw [h]

/-- A fresh head sends nothing, serves nothing and acknowledges nothing by itself. -/
private theorem recovered_effect {s : State} {own epoch head asked : Nat} {linearizable : Bool} {x : Effect}
    (there : x ∈ (recovered s own epoch head asked linearizable).2) :
    x = .stop ∨ x = .demote ∨ x = .readThrough head := by
  rcases recovered_cases s own epoch head asked linearizable with h | h | h | h <;> rw [h] at there
  · exact .inl (List.mem_singleton.mp there)
  · exact .inr (.inr (List.mem_singleton.mp there))
  · exact .inr (.inl (List.mem_singleton.mp there))
  · cases there

@[simp] theorem recovered_no_serve (s : State) (own epoch head asked cover : Nat) (linearizable : Bool) :
    Effect.serve cover ∉ (recovered s own epoch head asked linearizable).2 := by
  intro there
  rcases recovered_effect there with h | h | h <;> cases h

@[simp] theorem recovered_no_append (s : State) (own epoch head asked written pos : Nat) (linearizable : Bool) :
    Effect.append written pos ∉ (recovered s own epoch head asked linearizable).2 := by
  intro there
  rcases recovered_effect there with h | h | h <;> cases h

@[simp] theorem recovered_no_ack (s : State) (own epoch head asked through : Nat) (linearizable : Bool) :
    Effect.ack through ∉ (recovered s own epoch head asked linearizable).2 := by
  intro there
  rcases recovered_effect there with h | h | h <;> cases h

@[simp] theorem recovered_no_claim (s : State) (own epoch head asked claimed : Nat) (guard : Guard)
    (linearizable : Bool) :
    Effect.claim claimed guard ∉ (recovered s own epoch head asked linearizable).2 := by
  intro there
  rcases recovered_effect there with h | h | h <;> cases h

/-- The phase after a fresh head: a writer stays at its own epoch or serves nothing. -/
theorem recovered_phase (s : State) (own epoch head asked : Nat) (linearizable : Bool) :
    (recovered s own epoch head asked linearizable).1.phase = .regressed ∨
      (recovered s own epoch head asked linearizable).1.phase = .installed own head ∨
      (recovered s own epoch head asked linearizable).1.phase = .withdrawn ∨
      (recovered s own epoch head asked linearizable).1.phase = s.phase := by
  rcases recovered_cases s own epoch head asked linearizable with h | h | h | h <;> rw [h]
  · exact .inl rfl
  · exact .inr (.inl rfl)
  · exact .inr (.inr (.inl rfl))
  · exact .inr (.inr (.inr rfl))

/-- A group goes out behind the last position sent when the gate lets it. -/
theorem submit_sends {s : State} {epoch cover basis more : Nat} {flight : List Nat} {burst : Burst}
    (phase : s.phase = .writable epoch cover flight) (behind : sentEnd flight s.applied = basis)
    (room : basis + more < 2 ^ 64 - 1)
    (opened : BurstStep.maySend burst.gate flight.length burst.depth burst.held = true) :
    step s (.submit basis more burst) =
      ({ s with phase := .writable epoch cover (flight ++ [basis + more + 1]) }, appends epoch basis (more + 1)) := by
  simp only [step, phase]
  exact ite_eq_left ⟨behind.symm, room, opened⟩

/-- Whatever is sent follows the last position sent, through an open gate. -/
theorem sent_behind {s : State} {basis more epoch pos : Nat} {burst : Burst}
    (sent : Effect.append epoch pos ∈ (step s (.submit basis more burst)).2) :
    ∃ cover flight, s.phase = .writable epoch cover flight ∧ basis = sentEnd flight s.applied ∧
      basis + more < 2 ^ 64 - 1 ∧ BurstStep.maySend burst.gate flight.length burst.depth burst.held = true ∧
      basis < pos ∧ pos ≤ basis + more + 1 := by
  cases phase : s.phase with
  | writable own cover flight =>
    simp only [step, phase] at sent
    split at sent
    · next fits =>
      obtain ⟨i, within, same⟩ := mem_appends.mp sent
      cases same
      exact ⟨cover, flight, rfl, fits.1, fits.2.1, fits.2.2, by omega, by omega⟩
    · cases sent
  | _ => simp [step, phase] at sent

/-- Applying through `p` keeps every group whose end lies behind it. -/
theorem applied_keeps {s : State} {epoch cover p : Nat} {flight : List Nat}
    (phase : s.phase = .writable epoch cover flight) :
    step s (.applied p) =
      ({ s with applied := max s.applied p,
                phase := .writable epoch cover (flight.filter fun last => decide (max s.applied p < last)) }, []) := by
  simp only [step, phase]

theorem claim_fresh {seen epoch : Nat} (next : nextEpoch seen = some epoch) : seen < epoch := by
  unfold nextEpoch at next
  split at next <;> simp_all <;> omega

theorem handoff_exact {expect cover : Nat} (agrees : handoffOk (some expect) cover = true) :
    cover = expect := by simpa [handoffOk, eq_comm] using agrees

theorem unavailable_needs_matching_identity (basis last head : Nat) (mine : Bool) :
    afterUnavailable basis last head none mine = .unknown := rfl

theorem install_waits_for_matching_epoch (s : State) (epoch cover other : Nat)
    (phase : s.phase = .install epoch cover) (stale : epoch ≠ other) :
    step s (.ledgerInstalled other) = (s, []) := by simp [step, phase, stale]

theorem regression_stops (s : State) (event : Event) (stopped : s.phase = .regressed) :
    step s event = (s, []) := by cases event <;> simp [step, stopped]

end RTDB.Writer.Session
