import Std

namespace RTDB.Recovery.MultiBindings

structure RootIdentity where
  objectDigest : Nat
  foldDigest : Nat
  through : Nat
  deriving DecidableEq

structure InstalledCatalog where
  objectDigest : Nat
  foldDigest : Nat
  foldedThrough : Nat

def installs (named : RootIdentity) (opened : InstalledCatalog) : Prop :=
  opened.objectDigest = named.objectDigest ∧ opened.foldDigest = named.foldDigest ∧
    opened.foldedThrough ≤ named.through

theorem a_root_substitution_refuses_at_the_same_position {named : RootIdentity} {opened : InstalledCatalog}
    (changed : opened.objectDigest ≠ named.objectDigest ∨ opened.foldDigest ≠ named.foldDigest) :
    ¬ installs named opened := by
  intro installed
  rcases changed with top | fold
  · exact top installed.1
  · exact fold installed.2.1

theorem a_fold_cannot_install_past_its_published_cut {named : RootIdentity} {opened : InstalledCatalog}
    (ahead : named.through < opened.foldedThrough) : ¬ installs named opened :=
  fun installed => Nat.not_lt_of_ge installed.2.2 ahead

structure Frame where
  position : Nat
  epoch : Nat
  decodedRecord : Nat
  digest : Nat

def readback (expected : Frame) (hasDigest : Bool) (observed : Frame) : Prop :=
  observed.position = expected.position ∧
    if hasDigest then observed.digest = expected.digest
    else observed.epoch = expected.epoch ∧ observed.decodedRecord = expected.decodedRecord

theorem readback_checks_the_exact_position {expected observed : Frame} {hasDigest : Bool}
    (accepted : readback expected hasDigest observed) : observed.position = expected.position := accepted.1

theorem recorded_digest_excludes_another_frame {expected observed : Frame}
    (accepted : readback expected true observed) : observed.digest = expected.digest := accepted.2

theorem a_replay_without_byte_evidence_requires_the_same_epoch_and_record {expected observed : Frame}
    (accepted : readback expected false observed) :
    observed.epoch = expected.epoch ∧ observed.decodedRecord = expected.decodedRecord := accepted.2

structure WriterView where
  version : Nat
  segment : Nat
  epoch : Nat
  applied : Nat

def writerReady (won current : WriterView) (replayedThrough : Nat) (settled : Bool) : Prop :=
  current.version = won.version ∧ current.segment = won.segment ∧ current.epoch ≤ won.epoch ∧
    replayedThrough ≤ current.applied ∧ settled = true

theorem serving_requires_the_won_head_and_applied_prefix {won current : WriterView} {through settled}
    (ready : writerReady won current through settled) :
    current.version = won.version ∧ current.segment = won.segment ∧ through ≤ current.applied :=
  ⟨ready.1, ready.2.1, ready.2.2.2.1⟩

def mayCut (acked applied inFlight : Nat) (pendingTimed : Bool) : Prop :=
  acked = applied ∧ inFlight = 0 ∧ pendingTimed = false

theorem a_publish_cut_cannot_skip_a_pending_batch {acked applied inFlight : Nat} {pendingTimed : Bool}
    (blocked : acked ≠ applied ∨ inFlight ≠ 0 ∨ pendingTimed = true) :
    ¬ mayCut acked applied inFlight pendingTimed := by
  rintro ⟨synced, drained, settled⟩
  rcases blocked with early | queued | pending
  · exact early synced
  · exact queued drained
  · simp [pending] at settled

def canAcknowledge (stampMatches applied : Bool) (position durable folded : Nat) : Prop :=
  stampMatches = true ∧ applied = true ∧ position ≤ durable ∧ position ≤ folded

theorem an_unapplied_or_different_acknowledgement_is_refused
    {stampMatches applied : Bool} {position durable folded : Nat}
    (blocked : stampMatches = false ∨ applied = false ∨ folded < position) :
    ¬ canAcknowledge stampMatches applied position durable folded := by
  rintro ⟨same, accepted, _, foldedThrough⟩
  rcases blocked with identity | failed | early
  · simp [identity] at same
  · simp [failed] at accepted
  · exact Nat.not_lt_of_ge foldedThrough early

#print axioms a_root_substitution_refuses_at_the_same_position
#print axioms a_replay_without_byte_evidence_requires_the_same_epoch_and_record
#print axioms serving_requires_the_won_head_and_applied_prefix
#print axioms an_unapplied_or_different_acknowledgement_is_refused

end RTDB.Recovery.MultiBindings
