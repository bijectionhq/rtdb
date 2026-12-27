import Std

set_option autoImplicit false

/-!
# RTDB.Erase.ReplicaSettlement

When the frozen shipments of a key family are settled in both regions.

* `answer`: pending wins over any outage, and settled needs every region of every bucket settled.
* `settled_buckets`: a settled answer has every bucket's escrow irreversibly expired, its issued material settled and
  both regions settled. `pending_iff`: the answer is pending exactly when some bucket holds it.
* `Reads`: what each flag of a bucket owes to the authority that it was read from. `settled_releases`: with it, no
  material of the bucket outlives a settled answer.

Rust: `rtdb_dr_recovery::family_head::recovery::settlement::answer` (Verus area `key_state`), read by
`ReplicaSettlement::from_frozen_shipments`. No Link area equates the two definitions. `Reads` is the contract of
`ReplicaJournal::bucket_settlement`, a premise here.
-/

namespace RTDB.Erase.ReplicaSettlement

/-- One region's outcome for a bucket, with an outage's start in microseconds (`Regional`). -/
inductive Regional where
  | pending
  | unavailableSince (since : Int)
  | settled
  deriving DecidableEq, Repr

/-- What the journal read of one registered bucket (`Facts`). -/
structure Bucket where
  primary : Regional
  secondary : Regional
  escrowExpired : Bool
  issuedSettled : Bool
  deriving DecidableEq, Repr

inductive Answer where
  | pending
  | unavailable
  | settled
  deriving DecidableEq, Repr

/-- `Timestamp::MIN` and `Timestamp::MAX`. No outage starts at either. -/
def earliest : Int := -9223372036854775808
def latest : Int := 9223372036854775807

def Regional.isPending : Regional → Bool
  | .pending => true
  | .unavailableSince since => decide (since = earliest) || decide (since = latest)
  | .settled => false

def Regional.isSettled : Regional → Bool
  | .settled => true
  | _ => false

/-- A bucket that keeps the whole answer pending. -/
def Bucket.holds (b : Bucket) : Bool :=
  !(b.escrowExpired && b.issuedSettled) || b.primary.isPending || b.secondary.isPending

def answer (buckets : List Bucket) : Answer :=
  if buckets.any Bucket.holds = true then .pending
  else if buckets.all (fun b => b.primary.isSettled && b.secondary.isSettled) = true then .settled
  else .unavailable

theorem settled_buckets {buckets : List Bucket} (told : answer buckets = .settled) :
    ∀ b ∈ buckets, b.escrowExpired = true ∧ b.issuedSettled = true ∧ b.primary = .settled ∧ b.secondary = .settled := by
  intro b inside
  unfold answer at told
  split at told
  · cases told
  · rename_i free
    split at told
    · rename_i all
      have held : b.holds = false := by
        cases e : b.holds with
        | false => rfl
        | true => exact absurd (List.any_eq_true.mpr ⟨b, inside, e⟩) free
      have both := List.all_eq_true.mp all b inside
      clear all free inside told
      obtain ⟨primary, secondary, escrow, issued⟩ := b
      cases primary <;> cases secondary <;> cases escrow <;> cases issued <;>
        simp_all [Bucket.holds, Regional.isPending, Regional.isSettled]
    · cases told

theorem pending_iff (buckets : List Bucket) : answer buckets = .pending ↔ ∃ b ∈ buckets, b.holds = true := by
  unfold answer
  split
  · rename_i held
    exact ⟨fun _ => List.any_eq_true.mp held, fun _ => rfl⟩
  · rename_i free
    constructor
    · intro told
      split at told <;> cases told
    · exact fun some => absurd (List.any_eq_true.mpr some) free

/-- What the authorities hold of one bucket: when its tombstones are past undoing, when each issued key lease ends, and
whether both regional key buckets answer retired. -/
structure Material where
  expiresAt : Int
  leaseEnds : List Int
  retired : Prop

/-- What a bucket's flags owe to its material at the time `now` of the read. -/
structure Reads (m : Material) (now : Int) (b : Bucket) : Prop where
  expired : b.escrowExpired = true → m.expiresAt ≤ now
  lapsed : b.issuedSettled = true → ∀ ends ∈ m.leaseEnds, ends ≤ now
  seen : b.primary = .settled → b.secondary = .settled → m.retired

theorem settled_releases {buckets : List Bucket} {b : Bucket} {m : Material} {now : Int}
    (told : answer buckets = .settled) (inside : b ∈ buckets) (reads : Reads m now b) :
    m.expiresAt ≤ now ∧ (∀ ends ∈ m.leaseEnds, ends ≤ now) ∧ m.retired := by
  obtain ⟨escrow, issued, primary, secondary⟩ := settled_buckets told b inside
  exact ⟨reads.expired escrow, reads.lapsed issued, reads.seen primary secondary⟩

namespace Controls

/-- The answer without its escrow check. -/
def withoutEscrow (buckets : List Bucket) : Answer :=
  if buckets.any (fun b => !b.issuedSettled || b.primary.isPending || b.secondary.isPending) = true then .pending
  else if buckets.all (fun b => b.primary.isSettled && b.secondary.isSettled) = true then .settled
  else .unavailable

/-- It settles a bucket whose tombstones can still be undone. -/
theorem skipped_escrow_settles :
    withoutEscrow [⟨.settled, .settled, false, true⟩] = .settled ∧
      answer [⟨.settled, .settled, false, true⟩] = .pending := by decide

theorem outage_is_not_settled : answer [⟨.settled, .unavailableSince 5, true, true⟩] = .unavailable := by decide

theorem extreme_outage_is_pending :
    answer [⟨.settled, .unavailableSince latest, true, true⟩] = .pending ∧
      answer [⟨.unavailableSince earliest, .settled, true, true⟩] = .pending := by decide

end Controls

end RTDB.Erase.ReplicaSettlement
