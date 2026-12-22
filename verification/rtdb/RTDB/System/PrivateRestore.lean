import Logkeeper.PrivateView

set_option autoImplicit false

/-!
# What a private restore changes for everybody else

A restore works on a head that only it sees. The register object holds the parked base and the working head. An
ordinary read gets neither: RTDB refuses it as `Busy` (`restore::owns` without a turn). `observe_restore_basis` gets the
parked base. `Rested` lists the writes of RTDB that change nothing public. `LogCalls.Made` takes each of
them as an author of `Event.rest`.

`cancelled_restore_keeps` is about a restore that replaced its working head and then cancelled. What RTDB's code
checked is enough for Logkeeper's `Cancelled.keeps`: no committed record of the private segments is lost, because each
one is in the parked image. An append that reaches the private segment after the cancel changes nothing about that.

## The premises

| Premise of `PrivateView` | What supplies it |
| --- | --- |
| The working segment starts just above the parked base | `restore::installed`, which `private_seal` asks for every private Hot head (Verus `segment_collection`). Here `starts`. |
| A fence found the segment empty | `DatabaseLog::fence_restore` fences the segment, `RestoreFence` keeps the segment and its end together, and `restore::cancels` compares both with the head that the cancel replaces (link area `seat_ownership`). Here `fenced` and `checked`. |
| No head write that was prepared before the cancel lands after it | `commit_head` writes only over the tag of the object that the seal was judged on. The cancel installs another object: `revision::stamp` raises the revision, which never repeats, although the head version does. That a store compares the whole tag is the store's premise. |
| The view presents no checkpoint and deletes no key | Logkeeper refuses both on a handle with a register input (`InvalidBasis`), and RTDB's restore handle always has one (`DatabaseLog::for_restore`). |
| A move of the restore touches only its own segments | Read from the code, field `outside` of `Rested.restore`. The private writer draws its segment, and the restore's fence and the eraser's fence name that segment. No type says it. |

## A restore that publishes

Its execution has the working head as its register, from the claim on. The publication changes nothing in that
execution. In that time RTDB answers no ordinary read, and a read of the restore basis gets the parked base. Logkeeper's
`PublicReads` (86c985e5) proves that no public read goes back around such a restore. `PublishedRestore` derives what it
asks of RTDB.

Lean was not run on this file.
-/

namespace RTDB.System.PrivateRestore

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Ledger Built)
open _root_.Logkeeper.NativeMoves (Backed runCalls)
open _root_.Logkeeper.ReplacedWriter (CallsAt Chosen Vote Grounds)
open _root_.Logkeeper.PrivateView (SameSegment publicly rest_of_private Cancelled)

variable {W R D X : Type} {H : ChainHash D R} {d0 : D}

/-- A write of RTDB, or a move that it caused, after which every public observer finds the state as it was. -/
inductive Rested (s u : Sys Nat W R X) : Prop
  /-- `publish_birth` and `publish_last_restore`: evidence beside the same head at the same version. -/
  | evidence (same : u = s)
  /-- The claim, a private seal, a move of the private segments' keepers, writer or keys, and the cancel. `v` is the
  state that the restore sees, and `mine` are its segments. -/
  | restore (mine : Nat → Bool) (v : Sys Nat W R X) (outside : ∀ S, mine S = false → SameSegment s v S)
      (after : u = publicly mine s v)

theorem Rested.same {s u : Sys Nat W R X} (rested : Rested s u) : u = s := by
  cases rested with
  | evidence same => exact same
  | restore mine v outside after => exact after.trans (rest_of_private mine outside)

/-! ## The cancel -/

/-- `restore::cancels`. `held` is the segment and the first position of the working head that the cancel replaces, and
`fenced` those of the segment that the fence named. `stop` is the end that the fence found. -/
def cancels (held fenced : Nat × Nat) (stop : Nat) (sameGenesis sameWriter : Bool) : Bool :=
  decide (held.1 = fenced.1) && decide (held.2 = fenced.2) && decide (stop + 1 = held.2) && sameGenesis && sameWriter

theorem cancels_empty {held fenced : Nat × Nat} {stop : Nat} {sameGenesis sameWriter : Bool}
    (checked : cancels held fenced stop sameGenesis sameWriter = true) :
    fenced.1 = held.1 ∧ stop + 1 = held.2 := by
  simp only [cancels, Bool.and_eq_true, decide_eq_true_eq] at checked
  exact ⟨checked.1.1.1.1.symm, checked.1.1.2⟩

/-- The instant of a cancel that RTDB admitted. `S` with genesis `g` is the working segment, `named` the one that was
fenced, and `through` the end of the parked base. -/
structure Admitted (policy : _root_.Logkeeper.QuorumMeet.Policy) (v : _root_.Logkeeper.NativeRun.Trace Nat W R X)
    (c : CallsAt Nat Nat W R D X) (claim cancel through : Nat) (root : Nat → R) (S named : Nat)
    (g : Genesis Nat W) : Prop where
  order : claim ≤ cancel
  parked : (v.state claim).head = .cold through root
  hot : (v.state cancel).head = .hot S
  gen : (v.state cancel).gen S = some g
  width : g.members.length = policy.width
  starts : g.base = through + 1
  fenced : ∃ (stop first since : Nat) (votes : List (Vote Nat)) (sameGenesis sameWriter : Bool),
    cancels (S, g.base) (named, first) stop sameGenesis sameWriter = true ∧ Chosen policy g stop votes ∧
      ∀ w ∈ votes, c.fencedAt since cancel named w

theorem Admitted.cancelled {policy : _root_.Logkeeper.QuorumMeet.Policy}
    {v : _root_.Logkeeper.NativeRun.Trace Nat W R X} {c : CallsAt Nat Nat W R D X}
    {claim cancel through S named : Nat} {root : Nat → R} {g : Genesis Nat W}
    (admitted : Admitted policy v c claim cancel through root S named g) :
    Cancelled policy v c claim cancel through root S g := by
  obtain ⟨stop, first, since, votes, sameGenesis, sameWriter, checked, chosen, each⟩ := admitted.fenced
  obtain ⟨segment, empty⟩ := cancels_empty checked
  have segment : named = S := segment
  have empty : stop + 1 = g.base := empty
  have starts := admitted.starts
  have cut : stop = through := by omega
  subst cut
  subst segment
  exact ⟨admitted.order, admitted.parked, admitted.hot, admitted.gen, admitted.width, starts, since, votes, chosen, each⟩

/-- **A cancelled restore gives up no committed record.** `e` is the cancel or any later instant of the same keepers. -/
theorem cancelled_restore_keeps {policy : _root_.Logkeeper.QuorumMeet.Policy}
    {v : _root_.Logkeeper.NativeRun.Trace Nat W R X} {c : CallsAt Nat Nat W R D X} {G : Nat → Ledger Nat R X}
    {claim cancel through S named e : Nat} {root : Nat → R} {g : Genesis Nat W}
    (admitted : Admitted policy v c claim cancel through root S named g) (back : Backed H d0 v c)
    (b : Built H d0 v e G) (ground : Grounds H d0 (runCalls v G e c)) (later : cancel ≤ e) {T q : Nat}
    (installed : ∃ time, (v.state cancel).installed T = some time) (committed : Committed (v.state e) T q)
    (positive : 0 < q) : q ≤ through ∧ root q = (v.state e).log T q :=
  admitted.cancelled.keeps back b ground later installed committed positive

/-- Negative control: a fence of another private segment at the same base admits no cancel. -/
example : cancels (7, 5) (8, 5) 4 true true = false := by decide

/-- Negative control: a segment that holds the restore record admits no cancel. -/
example : cancels (7, 5) (7, 5) 5 true true = false := by decide

#print axioms Rested.same
#print axioms Admitted.cancelled
#print axioms cancelled_restore_keeps

end RTDB.System.PrivateRestore
