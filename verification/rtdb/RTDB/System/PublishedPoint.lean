import Logkeeper.LateWrites
import RTDB.System.LogCalls
import RTDB.System.Multi.RegisteredDrop

set_option autoImplicit false

/-!
# LK-16, carried into the drop

LK-16 (`spec/rtdb.allium`): every checkpoint that RTDB hands Logkeeper to rest on names a root that the root
register records as published. Logkeeper cannot see the register. It verifies that a checkpoint is certified
and that the public chain names it, and lets a segment go on that. `published_point` joins the two sides over
one execution: **when the key of an installed segment goes, every record that the segment had acknowledged
stays in a root that recovery can open.** The root is registered, covered, never released, and its object is
stored. That holds at every later instant until the host gives up the database's whole history.

The key is the deciding event. A keeper drops records only after it reads that the key is gone
(`OutsideMoves.dropped`, `ReclaimMoves.released`), so the bytes always go after it.

## Where the premises come from

| Premise | What supplies it |
| --- | --- |
| `Rested`, field `trim` | `TrimBasis` has private fields and one maker, `DatabaseLog::confirm_trim`. It takes a `TrimCut`, which only `Selected::basis` makes, from the register's own selection. `DatabaseLog::drop_covered_segment` and `authorize_pre_barrier_retirement` take the `TrimBasis`. So the checkpoint that Logkeeper gets is the one that the register selected. |
| `Rested`, field `cut` | `trim_cut::held` (Verus): the stored object holds exactly the checkpoint's cut. |
| `Rested`, field `reach` | Logkeeper's admission. `reach_of_dead` derives it from `Dead`, which is what `admit_retirement` checks, and `reach_of_ceiling` from `UnderCeiling`, which is what `admit_covered_keys` checks before a barrier. |
| `Kept` | The contract of `RootRegister::edited` for each edit (`RegisteredDrop.Move`), over the run of the register beside the log. |
| `Performed`, `Backed` | As `LogCalls` says. |

A deletion after the host gave up the history has no `Rested`. `EndedLog` authorizes it. It takes the stored
record `HistoryGivenUp`, which is written only after nothing holds the database. LK-16 protects nothing there.

## What this does not cover

* **The deletion after a final `End`.** `admit_ended_keys` takes no checkpoint. Its events are `finished` and
  `closed` of Logkeeper's `ReclaimMovesAt`. Nothing here says that the records are kept anywhere after one.
  `Owed` leaves it out by `givenUp`, because `EndedLog` authorizes the delete.
* **A puncture.** The model has no step for `SegmentLog::puncture_frame`. It takes a `TrimBasis` and checks its
  position against it, so `Rested.answered` applies to its cut, but no event of the execution is linked to it.
* **The other two uses in LK-16.** The checkpoint that a reseal hands over is
  `PublishedCheckpoint::newest_in`, which reads the register. The durable point of a loss is the newest root
  that the register publishes or a fork edge pins (`durable_point`). Neither destroys a record that a quorum
  can still serve, and no theorem here is about them.
* **Digests.** The register names a catalog and a root digest. The checkpoint of the model holds the image as
  a function. `cut` relates their positions. That the object which answers later holds the log is `images` of
  `Backed` for the checkpoint read from it, and `published_record` uses it there.

Lean was not run on this file.
-/

namespace RTDB.System.PublishedPoint

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Built one_ideal_run matched)
open _root_.Logkeeper.NativeMoves (Backed runCalls Since.here dead_in_run verified_later)
open _root_.Logkeeper.ReplacedWriter (CallsAt Dead UnderCeiling inRun)
open _root_.Logkeeper.RegisterElection (keepsPast)
open _root_.Logkeeper.Licence (Later)
open _root_.Logkeeper.Composition (RootRef)
open Multi.RecoveredImage (Store)
open Multi.RegisteredDrop (Entry Trim Past Passes Newest)
open WriterReplacement (Execution)
open LogCalls (Performed)

variable {W R D X : Type} {H : ChainHash D R} {d0 : D}
variable {E : Type} [DecidableEq E]

/-! ## The register beside the log -/

/-- `past n` is the root register, with its objects and its past, when event `n` of the execution happens.
`givenUp n` says that the host has recorded the end of the whole history. Until then only the register's own
moves change it. -/
structure Kept (past : Nat → Past E) (givenUp : Nat → Prop) : Prop where
  born : Later Passes Past.empty (past 0)
  moves : ∀ i j, i ≤ j → ¬ givenUp j → Later Passes (past i) (past j)
  final : ∀ i j, i ≤ j → givenUp i → givenUp j

/-- What the call that deleted the key of `S` at event `n` held: the `TrimBasis` that RTDB decided, and
Logkeeper's admission of its checkpoint. The register was read at `seen`, and the call left at `sent`. -/
inductive Rested (t : Execution W R X) (c : CallsAt Nat Nat W R D X) (past : Nat → Past E) (n S : Nat) : Prop
  | mk {A : Type} (point : Checkpoint D R) (named sent seen : Nat) (book : List (Entry E)) (store : Store A E)
      (ref : RootRef Nat E) (shown : c.presented point) (name : c.confirmed named sent point)
      (order : sent ≤ n)
      (reach : ∃ sr, (t.state n).sealed S = some sr ∧ sr.E ≤ point.through)
      (trim : Trim book store ref) (cut : ref.through = point.through)
      (read : ∀ e, e ∈ book → (past seen).shelf.registered e) (early : seen ≤ n)

/-- **LK-16 for deletions.** Each deletion of the key of an installed segment rests on a registered root,
unless the history was given up. A key that no head installed protects no acknowledged record. -/
def Owed (t : Execution W R X) (c : CallsAt Nat Nat W R D X) (past : Nat → Past E) (givenUp : Nat → Prop) :
    Prop :=
  ∀ n S, n < t.length → (t.state n).erased S = false → (t.state (n + 1)).erased S = true →
    ¬ givenUp n → Rested t c past n S

section
variable {policy : _root_.Logkeeper.QuorumMeet.Policy} {t : Execution W R X}
  {c : CallsAt Nat Nat W R D X} {Produces : LogCalls.Operation → Nat → Prop}
  {past : Nat → Past E} {givenUp : Nat → Prop} {n m S p : Nat}

omit [DecidableEq E] in
/-- The register answers for the whole segment at every later instant, whatever happened to the entry that
the drop was decided on. -/
theorem Rested.answered (rested : Rested t c past n S) (kept : Kept past givenUp) (later : n ≤ m)
    (held : ¬ givenUp m) :
    ∃ sr top, (t.state n).sealed S = some sr ∧ Newest (past m).shelf.registered top ∧
      (past m).shelf.stored top ∧ (past m).covered top.cut ∧ ¬ (past m).released top.cut ∧
      sr.E ≤ top.cut := by
  obtain ⟨point, _, _, seen, book, store, ref, _, _, _, ⟨sr, closed, reaches⟩, trim, cut, read, early⟩ :=
    rested
  have low : seen ≤ m := Nat.le_trans early later
  have open_ : ¬ givenUp seen := fun given => held (kept.final seen m low given)
  have made : Later Passes Past.empty (past seen) :=
    kept.born.trans (kept.moves 0 seen (Nat.zero_le seen) open_)
  obtain ⟨top, newest, stored, covered, alive, high⟩ :=
    Trim.root trim made read (kept.moves seen m low held)
  rw [cut] at high
  exact ⟨sr, top, closed, newest, stored, covered, alive, Nat.le_trans reaches high⟩

/-- A sealed segment had acknowledged nothing past its end. -/
theorem acknowledged_below (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c)
    (inside : n ≤ t.length) {sr : SealRec Nat} (closed : (t.state n).sealed S = some sr)
    (admitted : Committed (t.state n) S p) : p ≤ sr.E := by
  obtain ⟨G, b⟩ := one_ideal_run (performed.native back) back.hash n inside
  obtain ⟨sr', found, same⟩ := (b.fits n (Nat.le_refl n)).is_sealed closed
  have there : Committed (inRun t G n) S p := admitted
  have low := (reachable_inv back.hash (b.reachable (Nat.le_refl n))).committed_le_E found there
  omega

omit [DecidableEq E] in
/-- **The published point.** The key of `S` went at event `n`. Every position that a quorum had admitted on
`S` is, at every later instant `m`, at or below a covered root that was never released and whose object is
stored. -/
theorem published_point (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c)
    (kept : Kept past givenUp) (owed : Owed t c past givenUp) (inside : n < t.length)
    (before : (t.state n).erased S = false) (after : (t.state (n + 1)).erased S = true)
    (later : n ≤ m) (held : ¬ givenUp m) (admitted : Committed (t.state n) S p) :
    ∃ top, Newest (past m).shelf.registered top ∧ (past m).shelf.stored top ∧
      (past m).covered top.cut ∧ ¬ (past m).released top.cut ∧ p ≤ top.cut := by
  have rested := owed n S inside before after fun given => held (kept.final n m later given)
  obtain ⟨sr, top, closed, newest, stored, covered, alive, high⟩ := rested.answered kept later held
  exact ⟨top, newest, stored, covered, alive,
    Nat.le_trans (acknowledged_below performed back (Nat.le_of_lt inside) closed admitted) high⟩

/-- A checkpoint that reaches position `p` holds the record that segment `S` had acknowledged there. The
checkpoint can be read long after the segment is gone. `loss`: past a declared loss, the checkpoint is not
newer than what the loss kept. -/
theorem published_record (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c)
    (later : n ≤ m) (inside : m ≤ t.length) {sr : SealRec Nat} (closed : (t.state n).sealed S = some sr)
    (positive : 0 < p) (admitted : Committed (t.state n) S p) {point : Checkpoint D R} {named sent : Nat}
    (shown : c.presented point) (name : c.confirmed named sent point) (order : sent ≤ m)
    (loss : ∀ T L, (t.state m).lost T = some L → point.through ≤ L.through)
    (reaches : p ≤ point.through) : point.root p = (t.state n).log S p := by
  have native := performed.native back
  obtain ⟨G, b⟩ := one_ideal_run native back.hash m inside
  have last := Nat.le_refl m
  have ground := back.grounds native b inside
  have start := b.reachable later
  obtain ⟨sr', found, _⟩ := (b.fits n later).is_sealed closed
  have there : Committed (inRun t G n) S p := admitted
  have low := (reachable_inv back.hash start).committed_le_E found there
  obtain ⟨reach, still, same⟩ :=
    (b.between later last).keeps_birth back.hash start found (Agree.refl _ _)
  obtain ⟨early, run, good⟩ := ground.confirmed (a := inRun t G named) (s := inRun t G sent) shown
    (Since.here order name)
  have good := verified_later back.hash early (run.trans (b.between order last)) good (by
    intro T L lost
    obtain ⟨L', was, equal⟩ := matched ((b.fits m last).lost T) lost
    have through : L'.through = L.through := congrArg Prod.fst equal
    rw [← through]
    exact loss T L' was)
  have inv := reachable_inv back.hash reach
  have image := inv.verified_agree back.hash good p positive reaches
  have segment := (inv.history_agree still).1 p positive low
  have old := same p positive low
  exact image.trans (segment.trans old)

/-- Logkeeper's admission of one segment supplies `reach`. The delete left at `sent` and landed at `n`. -/
theorem reach_of_dead (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c)
    (inside : n ≤ t.length) {point : Checkpoint D R} {named read sent : Nat} (order : sent ≤ n)
    (shown : c.presented point) (name : c.confirmed named sent point)
    (dead : Dead policy c read sent S point) (made : (t.state sent).keys S ≠ .absent)
    (installed : ∃ time, (t.state n).installed S = some time) :
    ∃ sr, (t.state n).sealed S = some sr ∧ sr.E ≤ point.through := by
  have native := performed.native back
  obtain ⟨G, b⟩ := one_ideal_run native back.hash n inside
  have last := Nat.le_refl n
  have ground := back.grounds native b inside
  have run := b.between order last
  have judged := dead_in_run (G := G) back.homes order dead
  cases there : (inRun t G sent).installed S with
  | some time =>
    obtain ⟨sr, found, low⟩ := judged.sealed ground (b.reachable order) shown (Since.here order name)
      ⟨time, there⟩
    have still := (run.keeps_birth back.hash (b.reachable order) found (Agree.refl _ _)).2.1
    obtain ⟨sr', was, equal⟩ := matched ((b.fits n last).sealed S) still
    have ends : sr'.E = sr.E := congrArg Prod.fst equal
    exact ⟨sr', was, by omega⟩
  | none =>
    exfalso
    obtain ⟨h, version, saw, _, below⟩ := judged.other
    obtain ⟨_, since, _, rfl⟩ := ground.home.head _ _ h version saw
    rcases below with chained | ⟨e, expects, passed⟩
    · obtain ⟨time, was⟩ := ground.upheld.chained _ S chained
      have still := since.keeps_installed was
      have clash : (none : Option Nat) = some time := there.symm.trans still
      cases clash
    · obtain ⟨never, _⟩ := _root_.Logkeeper.LateWrites.decided_later run there made
        (ground.home.expects _ S e expects) (keepsPast since passed).2
      obtain ⟨time, was⟩ := installed
      obtain ⟨time', still⟩ := (b.fits n last).is_installed was
      have clash : (none : Option Nat) = some time' := never.symm.trans still
      cases clash

/-- The admission of the keys below a ceiling supplies `reach` too, although it reads no end of the segment. -/
theorem reach_of_ceiling (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c)
    (inside : n ≤ t.length) {point : Checkpoint D R} {named read sent : Nat} (order : sent ≤ n)
    (shown : c.presented point) (name : c.confirmed named sent point)
    (under : UnderCeiling c read sent S point) (made : (t.state sent).keys S ≠ .absent)
    (installed : ∃ time, (t.state n).installed S = some time) :
    ∃ sr, (t.state n).sealed S = some sr ∧ sr.E ≤ point.through :=
  reach_of_dead performed back inside order shown name
    (under.dead fun a b one other => Option.some.inj
      ((back.homes.expects sent S a one).symm.trans (back.homes.expects sent S b other)))
    made installed

end

#print axioms Rested.answered
#print axioms published_point
#print axioms published_record
#print axioms reach_of_dead
#print axioms reach_of_ceiling

end RTDB.System.PublishedPoint
