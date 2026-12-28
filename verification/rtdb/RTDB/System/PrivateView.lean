import RTDB.Log.Contract
import Logkeeper.Ideal.PriorWriter
import Logkeeper.PublicReads

set_option autoImplicit false

/-!
# A private view of the head, and what its cancellation gives up

A restore works on a head that only it sees. The register object holds two heads: the parked base, which every other
reader sees, and the working head. The restore then publishes the working head, or cancels, which puts the base back.
The cancel can come after the working head was replaced, even several times.

Such a restore has two executions of Logkeeper's `NativeMoves`, over the same keepers and the same key home:

| Execution | Its register | The restore's own moves |
| --- | --- | --- |
| of the view | the working head | events like any others |
| of everybody else (`PublicView`) | the parked base | `Event.rest`: nothing public changed (`rest_of_private`) |

Logkeeper knows one register and one execution of it. The second view is RTDB's, so its laws are proved here over
Logkeeper's `Ideal` steps.

| Question | Theorem |
| --- | --- |
| What does a cancel give up? | `cancel_keeps`, `Cancelled.keeps`: no committed record. Each one is in the parked image, also if an append to the private segment lands after the cancel |
| Does the view's own history start from the base? | Logkeeper's `PublicReads.history_kept`: yes, a run never changes the history up to an earlier frontier |
| Is a record of a public segment the same in both? | `SameSegment.committed` |

## Premises

* `Cancelled.above`: the current working segment starts just above the parked base. RTDB checks it at every private
  seal (`restore::installed`), so a private roll can only leave an empty segment behind.
* `Cancelled.rows`: a fence of that segment found nothing in it (`restore::cancels`).
* HEAD-CAS: a head write that was prepared before the cancel does not land after it. The base comes back at its old
  version, so this rests on the tag of the register object, not on the version. A head write of the view that did land
  after the cancel would be an event of neither execution.
* That the view presents no checkpoint and deletes no key.

Lean was not run on this file.
-/

namespace RTDB.System.PrivateView

open _root_.Logkeeper
open _root_.Logkeeper.Ideal
open _root_.Logkeeper.ReplacedWriter
open _root_.Logkeeper.NativeRun (Ledger Built)
open _root_.Logkeeper.NativeMoves (Backed runCalls)
open _root_.Logkeeper.PublicReads (history_kept)

set_option linter.unusedSectionVars false
variable {K W R D X : Type} [DecidableEq K] {H : ChainHash D R} {d0 : D}

/-! ## The cancel -/

/-- **A cancel gives up no committed record.** The view started at the parked head `a` and stands in `s` at a hot
segment just above it, which a quorum fenced empty. Whatever is committed on any segment of the view, then or in
a later state `u` of its keepers, is a record of the parked image. -/
theorem cancel_keeps (hash : ChainInjective H) {a s u : Sys K W R X} (reach : Reachable H d0 a)
    {through S : Nat} {root : Nat → R} (parked : a.head = .cold through root) (view : Steps H d0 a s)
    (hot : s.head = .hot S) {g : Genesis K W} (gen : s.gen S = some g) (above : g.base = through + 1)
    {F : K → Bool} (cert : Cert s S F through) (late : Steps H d0 s u) {T time q : Nat}
    (installed : s.installed T = some time) (committed : Committed u T q) (positive : 0 < q) :
    q ≤ through ∧ root q = u.log T q := by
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
    have low := PriorWriter.ceiling cert late committed
    have now : history s = s.log S := by unfold history; rw [hot]
    have floor := inv.wlen_base S g gen
    refine ⟨low, ?_⟩
    rw [held q positive low, now]
    exact (late.keeps_written gen (by omega)).1.symm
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
    exact ⟨low, (held q positive low).trans ((agrees q positive within).trans (same q positive within).symm)⟩
  · have final : s.head = .done := (inv.lost_ok T L lost).1
    rw [hot] at final
    cases final

/-! ## In the two executions -/

/-- What the keepers, the key home and the writer hold of `S` is the same in both. -/
structure SameSegment (s v : Sys K W R X) (S : Nat) : Prop where
  gen : s.gen S = v.gen S
  log : s.log S = v.log S
  wlen : s.wlen S = v.wlen S
  wcommit : s.wcommit S = v.wcommit S
  acc : ∀ k, s.acc k S = v.acc k S
  aacc : ∀ k, s.aacc k S = v.aacc k S
  created : ∀ k, s.created k S = v.created k S
  trimBase : ∀ k, s.trimBase k S = v.trimBase k S
  gone : ∀ k, s.gone k S = v.gone k S
  fenced : ∀ k, s.fenced k S = v.fenced k S
  cseen : ∀ k, s.cseen k S = v.cseen k S
  dropped : s.dropped S = v.dropped S
  keys : s.keys S = v.keys S
  kmade : s.kmade S = v.kmade S
  keyExpected : s.keyExpected S = v.keyExpected S
  orphan : s.orphan S = v.orphan S
  erased : s.erased S = v.erased S

theorem SameSegment.committed {s v : Sys K W R X} {S : Nat} (same : SameSegment s v S) (p : Nat) :
    Committed s S p ↔ Committed v S p := by
  unfold Committed
  rw [same.gen]
  simp only [same.aacc]

/-- The public state after the keepers came to hold what they hold in `v`. The segments of the view (`mine`) stay
as they were, and so does all that a private move must not reach: the public register, the facts and the clock. -/
def publicly (mine : Nat → Bool) (s v : Sys K W R X) : Sys K W R X :=
  { s with
    gen := fun S => if mine S then s.gen S else v.gen S
    log := fun S => if mine S then s.log S else v.log S
    wlen := fun S => if mine S then s.wlen S else v.wlen S
    wcommit := fun S => if mine S then s.wcommit S else v.wcommit S
    acc := fun k S => if mine S then s.acc k S else v.acc k S
    aacc := fun k S => if mine S then s.aacc k S else v.aacc k S
    created := fun k S => if mine S then s.created k S else v.created k S
    trimBase := fun k S => if mine S then s.trimBase k S else v.trimBase k S
    gone := fun k S => if mine S then s.gone k S else v.gone k S
    fenced := fun k S => if mine S then s.fenced k S else v.fenced k S
    cseen := fun k S => if mine S then s.cseen k S else v.cseen k S
    dropped := fun S => if mine S then s.dropped S else v.dropped S
    keys := fun S => if mine S then s.keys S else v.keys S
    kmade := fun S => if mine S then s.kmade S else v.kmade S
    keyExpected := fun S => if mine S then s.keyExpected S else v.keyExpected S
    orphan := fun S => if mine S then s.orphan S else v.orphan S
    erased := fun S => if mine S then s.erased S else v.erased S }

theorem unchanged {α : Type} (mine : Nat → Bool) {f h : Nat → α} (same : ∀ S, mine S = false → f S = h S) :
    (fun S => if mine S then f S else h S) = f := by
  funext S
  cases here : mine S with
  | true => simp
  | false => simpa using (same S here).symm

theorem unchanged_at {α : Type} (mine : Nat → Bool) {f h : K → Nat → α}
    (same : ∀ S, mine S = false → ∀ k, f k S = h k S) :
    (fun k S => if mine S then f k S else h k S) = f := by
  funext k
  exact unchanged mine fun S out => same S out k

/-- **A move of the view is `Event.rest` for everybody else.** It changes only the working head and the view's own
segments, so the public state after it is the public state before it. -/
theorem rest_of_private (mine : Nat → Bool) {s v : Sys K W R X}
    (same : ∀ S, mine S = false → SameSegment s v S) : publicly mine s v = s := by
  unfold publicly
  rw [unchanged mine fun S out => (same S out).gen, unchanged mine fun S out => (same S out).log,
    unchanged mine fun S out => (same S out).wlen, unchanged mine fun S out => (same S out).wcommit,
    unchanged_at mine fun S out => (same S out).acc, unchanged_at mine fun S out => (same S out).aacc,
    unchanged_at mine fun S out => (same S out).created, unchanged_at mine fun S out => (same S out).trimBase,
    unchanged_at mine fun S out => (same S out).gone, unchanged_at mine fun S out => (same S out).fenced,
    unchanged_at mine fun S out => (same S out).cseen, unchanged mine fun S out => (same S out).dropped,
    unchanged mine fun S out => (same S out).keys, unchanged mine fun S out => (same S out).kmade,
    unchanged mine fun S out => (same S out).keyExpected, unchanged mine fun S out => (same S out).orphan,
    unchanged mine fun S out => (same S out).erased]

/-- A restore that claimed its view at `claim` and cancelled it at `cancel`. `v` is the execution of the view, and
`c` are its calls. `S` is the working segment at the cancel, however many the view had installed before it. -/
structure Cancelled (policy : QuorumMeet.Policy) (v : NativeRun.Trace K W R X) (c : CallsAt Nat K W R D X)
    (claim cancel through : Nat) (root : Nat → R) (S : Nat) (g : Genesis K W) : Prop where
  order : claim ≤ cancel
  parked : (v.state claim).head = .cold through root
  hot : (v.state cancel).head = .hot S
  gen : (v.state cancel).gen S = some g
  width : g.members.length = policy.width
  above : g.base = through + 1
  rows : ∃ since votes, Chosen policy g through votes ∧ ∀ w ∈ votes, c.fencedAt since cancel S w

/-- **What a cancelled view gives up: nothing.** `e` is the cancel or a later instant of the same keepers. -/
theorem Cancelled.keeps {policy : QuorumMeet.Policy} {v : NativeRun.Trace K W R X}
    {c : CallsAt Nat K W R D X} {G : Nat → Ledger K R X} {claim cancel through S e : Nat} {root : Nat → R}
    {g : Genesis K W} (over : Cancelled policy v c claim cancel through root S g) (back : Backed H d0 v c)
    (b : Built H d0 v e G) (ground : Grounds H d0 (runCalls v G e c)) (later : cancel ≤ e) {T q : Nat}
    (installed : ∃ time, (v.state cancel).installed T = some time) (committed : Committed (v.state e) T q)
    (positive : 0 < q) : q ≤ through ∧ root q = (v.state e).log T q := by
  obtain ⟨since, votes, chosen, each⟩ := over.rows
  obtain ⟨time, was⟩ := installed
  obtain ⟨time', there⟩ := (b.fits cancel later).is_installed was
  have gen : (inRun v G cancel).gen S = some g := over.gen
  have cert := NativeMoves.fence_cert_at ground later over.width gen chosen each
  exact cancel_keeps (a := inRun v G claim) (s := inRun v G cancel) (u := inRun v G e) back.hash
    (b.reachable (Nat.le_trans over.order later)) over.parked (b.between over.order later) over.hot gen
    over.above cert (b.between later (Nat.le_refl e)) there committed positive

end RTDB.System.PrivateView
