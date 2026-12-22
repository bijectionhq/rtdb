import RTDB.Writer.Port
import RTDB.Read.Ack
import RTDB.Recovery.Readiness

namespace RTDB.Writer.Session

inductive Phase where
  | follower
  | claiming (epoch : Nat) (expect : Option Nat) (requestedFloor : Nat)
  | install (epoch cover : Nat)
  | installed (epoch cover : Nat)
  | writable (epoch cover : Nat)
  | withdrawn
  | regressed
  deriving Repr, DecidableEq

structure State where
  phase : Phase
  seen : Nat
  applied : Nat
  deriving Repr, DecidableEq

inductive Event where
  | claim (guard : Guard) (expect : Option Nat)
  | claimed (epoch cover : Nat)
  | ledgerInstalled (epoch : Nat)
  | applied (through : Nat)
  | submit (basis : Nat)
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

def mayAppend (installed : Option Nat) (epoch basis applied : Nat) : Bool :=
  decide (basis = applied ∧ installed = some epoch)

def installMatches (claimed installed : Nat) : Bool := decide (claimed = installed)

def canRetake (same whole custody : Bool) (applied basis : Nat) : Bool :=
  same && whole && custody && decide (applied = basis)

def canRefuse (uncertain whole : Bool) : Bool := !uncertain && whole

def ackIfApplied (last applied : Nat) (committed : Bool) : Bool :=
  Read.Ack.mayAcknowledge last last applied committed

def ready (s : State) (epoch cover : Nat) : State × List Effect :=
  match Recovery.Readiness.readiness s.applied cover true (some cover) cover true with
  | .writable _ => ({ s with phase := .writable epoch cover }, [.serve cover])
  | .regressed => ({ s with phase := .withdrawn }, [.stop])
  | _ => ({ s with phase := .installed epoch cover }, [.readThrough cover])

theorem ready_eq (s : State) (epoch cover : Nat) :
    ready s epoch cover =
      if s.applied = cover then ({ s with phase := .writable epoch cover }, [.serve cover])
      else if s.applied > cover then ({ s with phase := .withdrawn }, [.stop])
      else ({ s with phase := .installed epoch cover }, [.readThrough cover]) := by
  by_cases same : s.applied = cover
  · simp [ready, Recovery.Readiness.readiness, same]
  by_cases past : cover < s.applied
  · simp [ready, Recovery.Readiness.readiness, past, same]
  have reverse : cover ≠ s.applied := Ne.symm same
  have behind : s.applied < cover := by omega
  simp [ready, Recovery.Readiness.readiness, past, same, reverse, behind]

def step (s : State) (event : Event) : State × List Effect :=
  match s.phase, event with
  | .regressed, _ => (s, [])
  | _, .regressed => ({ s with phase := .regressed }, [.stop])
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
  | _, .applied p => ({ s with applied := max s.applied p }, [])
  | .writable epoch _, .submit basis =>
    if basis = s.applied ∧ basis < 2 ^ 64 - 1 then (s, [.append epoch (basis + 1)]) else (s, [])
  | .writable e _, .readBack epoch through sameIdentity =>
    if e = epoch ∧ ackIfApplied through s.applied sameIdentity = true
    then (s, [.ack through]) else (s, [])
  | _, _ => (s, [])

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
