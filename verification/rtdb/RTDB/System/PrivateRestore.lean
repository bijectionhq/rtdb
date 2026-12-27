import RTDB.System.PrivateView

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

## A restore that is given up

If the working segment lost its keepers, no fence can show it empty. A declared loss can then put the base back without
one (`RestoreClaim::give_up`). The segment can hold the restore's record, and a quorum can even have committed it. So the
claim is weaker than for a cancel. `given_up_restore_keeps` says that every other committed record is in the parked image.
`given_up_restore_keeps_answers` adds the premise that nobody was told of a record of the working segment.

| Premise | What supplies it |
| --- | --- |
| No caller was answered that the restore was done (`unanswered`) | Read from the code. `restore_held` answers only after `expose_restore` has replaced the mark, and `give_up` writes over the marked object that it judged. A restore whose receipt is stored is refused before that. An error after the append says that the restore may have been applied. |
| The restore cannot finish later | Read from the code. The word that it was given up takes the restore's receipt key, which is written once, before the mark goes. The writer stores its receipt before it publishes evidence by position and before it parks. Without the mark, its handle can neither seal nor expose. |
| The record does not come back with its keepers | A reader follows the public head and its predecessors, and no public head ever named the working segment. The next segment has another id, and the archive names a pack by its segment. |
| The keepers are lost | An operator who may declare a loss says so. `DatabaseLog::hidden_restore` requires that word: `LossCertificate::verify` wants enough named members, a fence from every other one, and silence from the named ones. The theorem does not need the premise. If the word is wrong, only the restore is undone. |

A restore whose receipt is stored and whose head is not parked is not given up. A rewind is finished from that receipt
without its keepers (`ReceiptFinish`). A stamp waits for them.

## A database that is ended under a restore

A Drop can end the database while the restore stands (`DatabaseLog::hidden_base`). For everybody else that is the
ordinary End of the parked base. It needs no fence, whatever state the restore is in. `ended_restore_keeps_answers` says
that every record that a caller was told of is in the image at the cut of the End.

| Premise | What supplies it |
| --- | --- |
| No caller was told of a record above the base (`unanswered`) | As for a restore that is given up: only an exposure answers. The End replaces exactly the marked object that it was judged on (`restore::ends`), so no exposure came before it. |
| No exposure comes after it | Read from the code. Without the mark `expose_restore` answers Busy, and nothing marks a head that ended. |

## A restore that publishes

Its execution has the working head as its register, from the claim on. The publication changes nothing in that
execution. In that time RTDB answers no ordinary read, and a read of the restore basis gets the parked base.
`PublicView` proves that no public read goes back around such a restore. `PublishedRestore` derives what it
asks of RTDB.

Lean was not run on this file.
-/

namespace RTDB.System.PrivateRestore

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Ledger Built)
open _root_.Logkeeper.NativeMoves (Backed runCalls)
open _root_.Logkeeper.ReplacedWriter (CallsAt Chosen Vote Grounds)
open _root_.Logkeeper.PublicReads (history_kept)
open RTDB.System.PrivateView (SameSegment publicly rest_of_private Cancelled)

variable {W R D X : Type} {H : ChainHash D R} {d0 : D}

/-- A write of RTDB, or a move that it caused, after which every public observer finds the state as it was. -/
inductive Rested (s u : Sys Nat W R X) : Prop
  /-- `publish_birth` and `publish_last_restore`: evidence beside the same head at the same version. -/
  | evidence (same : u = s)
  /-- The claim, a private seal, a move of the private segments' keepers, writer or keys, the cancel, and the
  release after a declared loss. `v` is the state that the restore sees, and `mine` are its segments. -/
  | restore (mine : Nat → Bool) (v : Sys Nat W R X) (outside : ∀ S, mine S = false → SameSegment s v S)
      (after : u = publicly mine s v)

theorem Rested.same {s u : Sys Nat W R X} (rested : Rested s u) : u = s := by
  cases rested with
  | evidence same => exact same
  | restore mine v outside after => exact after.trans (rest_of_private mine outside)

/-- A public restore needs no further publication when a strictly later marker is visible.
An equal marker still needs its evidence checked. -/
def coveredMarker (last : Option Nat) (marker : Nat) : Prop :=
  ∃ latest, last = some latest ∧ marker < latest

theorem equal_marker_needs_evidence (marker : Nat) : ¬ coveredMarker (some marker) marker := by
  simp [coveredMarker]

theorem coverage_persists {first second marker : Nat} (covered : coveredMarker (some first) marker)
    (later : first ≤ second) : coveredMarker (some second) marker := by
  obtain ⟨latest, eq, lt⟩ := covered
  cases eq
  exact ⟨second, rfl, Nat.lt_of_lt_of_le lt later⟩

/-- A private read before fencing checks only the matching predecessor of a working turn.
Reading a later version settles the failed comparison without another fence. -/
def checksSeal (ending : Option Bool) (observed expected : Nat) : Prop :=
  ending = some false ∧ observed = expected

theorem later_readback {observed expected : Nat} (later : expected < observed) (ending : Option Bool) :
    ¬ checksSeal ending observed expected := by
  intro checked
  exact Nat.ne_of_lt later checked.2.symm

/-- A ticket selects one claim, but several private working images can have the same claim.
Publication also needs the retry and the exact head, including its pool and annex. -/
def selectedImage (held retry : Vector UInt8 32) (working expected : Nat)
    (samePool sameHead sameAnnex : Bool) : Prop :=
  held = retry ∧ working = expected ∧ samePool = true ∧ sameHead = true ∧ sameAnnex = true

theorem one_image_per_exposure {held first second : Vector UInt8 32} {working a b : Nat}
    (left : selectedImage held first working a true true true)
    (right : selectedImage held second working b true true true) :
    first = second ∧ a = b :=
  ⟨left.1.symm.trans right.1, left.2.1.symm.trans right.2.1⟩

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

/-! ## The release after a declared loss -/

/-- The instant at which a declared loss gave a restore up. `S` with genesis `g` is the working segment. There is no fence. -/
structure GivenUp (v : _root_.Logkeeper.NativeRun.Trace Nat W R X) (claim release through : Nat) (root : Nat → R)
    (S : Nat) (g : Genesis Nat W) : Prop where
  order : claim ≤ release
  parked : (v.state claim).head = .cold through root
  hot : (v.state release).head = .hot S
  gen : (v.state release).gen S = some g
  starts : g.base = through + 1

theorem release_keeps (hash : ChainInjective H) {a s u : Sys Nat W R X} (reach : Reachable H d0 a)
    {through S : Nat} {root : Nat → R} (parked : a.head = .cold through root) (view : Steps H d0 a s)
    (hot : s.head = .hot S) {g : Genesis Nat W} (gen : s.gen S = some g) (starts : g.base = through + 1)
    (late : Steps H d0 s u) {T time q : Nat} (installed : s.installed T = some time) (committed : Committed u T q)
    (positive : 0 < q) : (q ≤ through ∧ root q = u.log T q) ∨ (T = S ∧ g.base ≤ q) := by
  have first := (reachable_inv hash reach).head_ok
  unfold HeadOk at first
  rw [parked] at first
  obtain ⟨start, image, _⟩ := first
  have began : history a = a.hist := by unfold history; rw [parked]
  have reached := view.reachable reach
  have inv := reachable_inv hash reached
  have held : ∀ p, 0 < p → p ≤ through → root p = history s p := by
    intro p pos low
    rw [(history_kept hash reach view).2 p pos (by omega), began]
    exact image p pos low
  rcases inv.current_or_sealed installed with here | ⟨sr, closed⟩ | ⟨L, lost⟩
  · rw [hot] at here
    cases here
    by_cases low : q ≤ through
    · have now : history s = s.log S := by unfold history; rw [hot]
      have floor := inv.wlen_base S g gen
      refine .inl ⟨low, ?_⟩
      rw [held q positive low, now]
      exact (late.keeps_written gen (by omega)).1.symm
    · exact .inr ⟨rfl, by omega⟩
  · have ok := inv.head_ok
    unfold HeadOk at ok
    rw [hot] at ok
    obtain ⟨_, _, ⟨g', gen', base⟩, _⟩ := ok
    rw [gen] at gen'
    cases gen'
    obtain ⟨still, same, _⟩ := sealed_prefix_is_history hash reached closed late
    have within := (reachable_inv hash (late.reachable reached)).committed_le_E still committed
    obtain ⟨agrees, front⟩ := inv.history_agree closed
    have low : q ≤ through := by omega
    exact .inl ⟨low, (held q positive low).trans ((agrees q positive within).trans (same q positive within).symm)⟩
  · have final : s.head = .done := (inv.lost_ok T L lost).1
    rw [hot] at final
    cases final

/-- **A restore that is given up loses at most its own record.** Every committed record is in the parked image, or lies in
the working segment above it. `e` is the release or any later instant, so this covers keepers that come back. -/
theorem given_up_restore_keeps {v : _root_.Logkeeper.NativeRun.Trace Nat W R X} {c : CallsAt Nat Nat W R D X}
    {G : Nat → Ledger Nat R X} {claim release through S e : Nat} {root : Nat → R} {g : Genesis Nat W}
    (given : GivenUp v claim release through root S g) (back : Backed H d0 v c) (b : Built H d0 v e G)
    (later : release ≤ e) {T q : Nat} (installed : ∃ time, (v.state release).installed T = some time)
    (committed : Committed (v.state e) T q) (positive : 0 < q) :
    (q ≤ through ∧ root q = (v.state e).log T q) ∨ (T = S ∧ g.base ≤ q) := by
  obtain ⟨time, was⟩ := installed
  obtain ⟨time', there⟩ := (b.fits release later).is_installed was
  exact release_keeps (a := _root_.Logkeeper.NativeRun.dress (v.state claim) (G claim))
    (s := _root_.Logkeeper.NativeRun.dress (v.state release) (G release))
    (u := _root_.Logkeeper.NativeRun.dress (v.state e) (G e)) back.hash
    (b.reachable (Nat.le_trans given.order later)) given.parked (b.between given.order later) given.hot given.gen
    given.starts (b.between later (Nat.le_refl e)) there committed positive

/-- **No answered record is lost.** `answered T q` says that a caller was told of the record at `q` of `T`. -/
theorem given_up_restore_keeps_answers {v : _root_.Logkeeper.NativeRun.Trace Nat W R X} {c : CallsAt Nat Nat W R D X}
    {G : Nat → Ledger Nat R X} {claim release through S e : Nat} {root : Nat → R} {g : Genesis Nat W}
    (given : GivenUp v claim release through root S g) (back : Backed H d0 v c) (b : Built H d0 v e G)
    (later : release ≤ e) (answered : Nat → Nat → Prop) (unanswered : ∀ q, g.base ≤ q → ¬ answered S q) {T q : Nat}
    (told : answered T q) (installed : ∃ time, (v.state release).installed T = some time)
    (committed : Committed (v.state e) T q) (positive : 0 < q) : q ≤ through ∧ root q = (v.state e).log T q := by
  rcases given_up_restore_keeps given back b later installed committed positive with kept | ⟨same, above⟩
  · exact kept
  · rw [same] at told
    exact absurd told (unanswered q above)

/-! ## The End over a pending restore -/

/-- The instant at which the database ended under a restore. The view can stand anywhere but at an End of its own. -/
structure EndedOver (v : _root_.Logkeeper.NativeRun.Trace Nat W R X) (claim ending through : Nat) (root : Nat → R) :
    Prop where
  order : claim ≤ ending
  parked : (v.state claim).head = .cold through root
  open_ : (v.state ending).head ≠ .done

/-- The parked image has every committed record at or below its cut, on any segment that the view installed. -/
theorem base_keeps (hash : ChainInjective H) {a s u : Sys Nat W R X} (reach : Reachable H d0 a)
    {through : Nat} {root : Nat → R} (parked : a.head = .cold through root) (view : Steps H d0 a s)
    (open_ : s.head ≠ .done) (late : Steps H d0 s u) {T time q : Nat} (installed : s.installed T = some time)
    (committed : Committed u T q) (positive : 0 < q) (low : q ≤ through) : root q = u.log T q := by
  have first := (reachable_inv hash reach).head_ok
  unfold HeadOk at first
  rw [parked] at first
  obtain ⟨start, image, _⟩ := first
  have began : history a = a.hist := by unfold history; rw [parked]
  have reached := view.reachable reach
  have inv := reachable_inv hash reached
  have grown := (history_kept hash reach view).1
  have held : root q = history s q := by
    rw [(history_kept hash reach view).2 q positive (by omega), began]
    exact image q positive low
  rcases inv.current_or_sealed installed with here | ⟨sr, closed⟩ | ⟨L, lost⟩
  · have ok := inv.head_ok
    unfold HeadOk at ok
    rw [here] at ok
    obtain ⟨_, _, ⟨g, gen, base⟩, _⟩ := ok
    have now : history s = s.log T := by unfold history; rw [here]
    have floor := inv.wlen_base T g gen
    rw [held, now]
    exact (late.keeps_written gen (by omega)).1.symm
  · obtain ⟨still, same, _⟩ := sealed_prefix_is_history hash reached closed late
    have within := (reachable_inv hash (late.reachable reached)).committed_le_E still committed
    obtain ⟨agrees, _⟩ := inv.history_agree closed
    exact held.trans ((agrees q positive within).trans (same q positive within).symm)
  · exact absurd (inv.lost_ok T L lost).1 open_

/-- **An End under a restore loses no answered record.** `e` is the End or any later instant, so this covers a restore
that still runs, and keepers that come back. -/
theorem ended_restore_keeps_answers {v : _root_.Logkeeper.NativeRun.Trace Nat W R X} {c : CallsAt Nat Nat W R D X}
    {G : Nat → Ledger Nat R X} {claim ending through e : Nat} {root : Nat → R}
    (ended : EndedOver v claim ending through root) (back : Backed H d0 v c) (b : Built H d0 v e G) (later : ending ≤ e)
    (answered : Nat → Nat → Prop) (unanswered : ∀ T q, through < q → ¬ answered T q) {T q : Nat} (told : answered T q)
    (installed : ∃ time, (v.state ending).installed T = some time) (committed : Committed (v.state e) T q)
    (positive : 0 < q) : q ≤ through ∧ root q = (v.state e).log T q := by
  by_cases low : q ≤ through
  · obtain ⟨time, was⟩ := installed
    obtain ⟨time', there⟩ := (b.fits ending later).is_installed was
    exact ⟨low, base_keeps (a := _root_.Logkeeper.NativeRun.dress (v.state claim) (G claim))
      (s := _root_.Logkeeper.NativeRun.dress (v.state ending) (G ending))
      (u := _root_.Logkeeper.NativeRun.dress (v.state e) (G e)) back.hash
      (b.reachable (Nat.le_trans ended.order later)) ended.parked (b.between ended.order later) ended.open_
      (b.between later (Nat.le_refl e)) there committed positive low⟩
  · exact absurd told (unanswered T q (by omega))

/-- Negative control: a fence of another private segment at the same base admits no cancel. -/
example : cancels (7, 5) (8, 5) 4 true true = false := by decide

/-- Negative control: a segment that holds the restore record admits no cancel. -/
example : cancels (7, 5) (7, 5) 5 true true = false := by decide

#print axioms Rested.same
#print axioms Admitted.cancelled
#print axioms cancelled_restore_keeps
#print axioms given_up_restore_keeps
#print axioms given_up_restore_keeps_answers
#print axioms base_keeps
#print axioms ended_restore_keeps_answers

end RTDB.System.PrivateRestore
