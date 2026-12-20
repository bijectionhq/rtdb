import Logkeeper.Fold
import Logkeeper.Settlement
import Logkeeper.Catalog

/-!
# One root lifecycle (RTDB Phase 21 lane 11, DST seam 1)

A root is one identity (`RootId`: the position it covers and its top page digest, Rust
`RootPublished::names_root_of`, `RegisteredRoot`) with one record that waits: a catalog
`Settlement.Writer` with two lines.

* `published` (line 0): its `RootPublish` landed. Every publication of the root carries the same
  evidence, `proof id` (the position it covers), so a re-publication is the same observation again.
* `covered` (line 1): its erase jobs ran or are armed.

"Withheld" (Rust `WriterRoot::Withheld`) is the record unwritten with the `covered` line pending: the
reason is the line, not a state beside the record. Retirement is not a verdict: it is the CutView floor
passing the root's position (`retired`), a reading of the live, monotone `readable_from`. The image a
root names is the Fold read at its cut (`CutView.read_admitted`), which no admitting floor changes.
Opening a segment is `Fold.clean` at the segment's floor: a cold-woken empty segment is the clean with
nothing retained after the checkpoint, served by the same `clean_reads`.

Every proof reads the shapes through their stated laws (`Settlement.Writer.step_absorbed`,
`tryWrite_of_record`, `Catalog.Writer.checkpoint`, `CutView.read_admitted`, `read_isSome_iff`,
`Fold.readCut_eq`, `Fold.clean_reads`); no shape definition is unfolded.

The DST histories these theorems close are stated in the coordination record `11-proof.md`
(H-REPUB, H-FLOOR, H-CUT, H-CRASH, H-RETIRE, H-OPEN); `Control` holds the countermodels.
-/

namespace RTDB.Writer.RootLife

/-- A root's identity: the position it covers and its top page digest. -/
structure RootId where
  through : Nat
  digest : Nat
  deriving DecidableEq, Repr

/-- The evidence a root's line is decided by: the position the root covers. -/
structure Proof where
  through : Nat
  deriving DecidableEq, Repr

/-- Every proof proves; its time is the position it covers. -/
def spec : Logkeeper.Settlement.Spec Proof := ⟨fun _ => true, fun p => p.through⟩

/-- The one record of one root. -/
abbrev Root := Logkeeper.Settlement.Writer RootId Proof

/-- The line its `RootPublish` decides. -/
def published : Nat := 0

/-- The line its erase coverage decides. -/
def covered : Nat := 1

/-- A root staged (its objects written): both lines open, nothing written. -/
def staged (id : RootId) : Root := Logkeeper.Settlement.Writer.start id 2

/-- The observation every publication of `id` makes. -/
def proof (id : RootId) : Logkeeper.Settlement.Verdict Proof := .decided ⟨id.through⟩

/-- Withheld: unwritten, with coverage still pending. -/
def Withheld (w : Logkeeper.Settlement.Writer RootId Proof) : Prop := w.record = none ∧ w.lines[covered]? = some .pending

theorem proof_not_revoked (id : RootId) : proof id ≠ .revoked := by
  simp [proof]

/-- **H-REPUB.** Publishing a root again is absorbed: the step is only `tryWrite`. -/
theorem republish_absorbed (w : Logkeeper.Settlement.Writer RootId Proof) (h : w.lines[published]? = some (proof w.statement)) :
    w.step spec published (proof w.statement) = w.tryWrite spec :=
  Logkeeper.Settlement.Writer.step_absorbed spec w published _ h
    (Logkeeper.Settlement.Verdict.join_idem _) (proof_not_revoked _)

/-- **H-REPUB, written root.** A published root re-published is the same record. -/
theorem republish_written (w : Logkeeper.Settlement.Writer RootId Proof) {r : Logkeeper.Settlement.Record RootId Proof}
    (hr : w.record = some r) (h : w.lines[published]? = some (proof w.statement)) :
    w.step spec published (proof w.statement) = w := by
  rw [republish_absorbed w h, Logkeeper.Settlement.Writer.tryWrite_of_record spec w hr]

/-- **H-CRASH.** A crash between observations is a prefix replay (`Catalog.Writer.checkpoint`): the
successor folds the log from the predecessor's record, and re-observing what landed is
`republish_absorbed`. -/
theorem crash_replay (w : Logkeeper.Settlement.Writer RootId Proof) (p q : List (Nat × Logkeeper.Settlement.Verdict Proof)) :
    w.run spec (p ++ q) = (w.run spec p).run spec q :=
  Logkeeper.Catalog.Writer.checkpoint spec w p q

/-- The image a root names, read at its cut under any admitting floor. -/
theorem image_at_floor {E M : Type} (F : Logkeeper.Fold.Fold E M) (at_ : E → Nat) (id : RootId)
    (floor head : Nat) (s : List E) (hf : floor ≤ id.through) (hh : id.through ≤ head) :
    Logkeeper.Catalog.CutView.read F at_ ⟨id.through, floor, head⟩ s = some (F.readCut at_ id.through s) :=
  Logkeeper.Catalog.CutView.read_admitted F at_ ⟨id.through, floor, head⟩ s hf hh

/-- **H-FLOOR.** A root's image does not depend on the floor: a floor raised by the root's own
publication, a `HistoryFloorRaised`, or the pruning and compaction a raise drives, reads the same
root. -/
theorem image_floor_free {E M : Type} (F : Logkeeper.Fold.Fold E M) (at_ : E → Nat) (id : RootId)
    (f g head : Nat) (s : List E) (hf : f ≤ id.through) (hg : g ≤ id.through) (hh : id.through ≤ head) :
    Logkeeper.Catalog.CutView.read F at_ ⟨id.through, f, head⟩ s =
      Logkeeper.Catalog.CutView.read F at_ ⟨id.through, g, head⟩ s :=
  (image_at_floor F at_ id f head s hf hh).trans (image_at_floor F at_ id g head s hg hh).symm

/-- **H-CUT.** Records applied after a root's cut (a transaction served while its boundary cut is
pending) do not move the image the root names. -/
theorem image_ignores_later {E M : Type} (F : Logkeeper.Fold.Fold E M) (at_ : E → Nat) (c : Nat)
    (s later : List E) (h : ∀ e ∈ later, c < at_ e) :
    F.readCut at_ c (s ++ later) = F.readCut at_ c s := by
  have hn : later.filter (fun e => decide (at_ e ≤ c)) = [] :=
    List.filter_eq_nil_iff.mpr (fun e he => by
      have := h e he
      simp
      omega)
  rw [Logkeeper.Fold.Fold.readCut_eq, Logkeeper.Fold.Fold.readCut_eq, List.filter_append, hn, List.append_nil]

/-- Retirement: the floor has passed the root's position. A reading, not a stored state. -/
def retired (floor : Nat) (id : RootId) : Bool := decide (id.through < floor)

/-- **H-RETIRE.** Retirement is monotone in the floor: no record merges it, so none can conflict. -/
theorem retired_mono {f g : Nat} (le : f ≤ g) (id : RootId) (h : retired f id = true) :
    retired g id = true := by
  simp only [retired, decide_eq_true_eq] at *
  omega

/-- A retired root's view is refused (`CutView.read_isSome_iff`). -/
theorem retired_refuses {E M : Type} (F : Logkeeper.Fold.Fold E M) (at_ : E → Nat) (id : RootId)
    (floor head : Nat) (s : List E) (h : retired floor id = true) :
    (Logkeeper.Catalog.CutView.read F at_ ⟨id.through, floor, head⟩ s).isSome = false := by
  have hlt : id.through < floor := by simpa [retired] using h
  cases hr : (Logkeeper.Catalog.CutView.read F at_ ⟨id.through, floor, head⟩ s).isSome with
  | false => rfl
  | true =>
    have hle := ((Logkeeper.Catalog.CutView.read_isSome_iff F at_ _ s).mp hr).1
    exact absurd hle (Nat.not_le.mpr hlt)

/-- **H-OPEN.** Opening a segment is one `Fold.clean`. A cold-woken segment with nothing after its
checkpoint (floor `log.length + 1`) serves the checkpoint read exactly as the uncleaned log does, so
publishing a root on it needs no special case. -/
theorem open_empty_serves {E M : Type} (F : Logkeeper.Fold.Fold E M) (log : List E) :
    F.readAt (F.clean log (log.length + 1)) log.length = Logkeeper.Fold.Fold.readLog F log log.length := by
  rw [F.clean_reads log (log.length + 1) log.length (Nat.succ_pos _) (by omega)]
  simp

/-! ## The read floor: a Fold of the log's witnessed record times (owner addendum 3)

`readable_from` is the fold of the floor events the log carries (Rust `FoldImage::fold_publish` of a
`RootPublish`'s witnessed `t_through` under its window, `FoldImage::fold_raise` of a
`HistoryFloorRaised`'s witnessed batch time). Its inputs are log entries only: no clock is read, so a
wall clock in 2026 or in 1970 cannot move it, and every replica folding the same log reaches the same
floor (`floor_checkpoint`). Its magnitude never reaches a root's identity (`image_floor_free`). -/

/-- A floor event: a root published through witnessed time `t_through` under history window `window`,
or the floor raised to witnessed time `t`. -/
inductive FloorEvent where
  | publish (t_through window : Nat)
  | raise (t : Nat)
  deriving DecidableEq, Repr

/-- One floor step: the floor rises to the event's instant and never falls. A window reaching before the
origin leaves the floor where it was (`t_through - window` is `0`): it admits everything, which is
exactly what such a window means. -/
def floorStep (f : Nat) : FloorEvent → Nat
  | .publish t w => max f (t - w)
  | .raise t => max f t

theorem floorStep_mono (f : Nat) (e : FloorEvent) : f ≤ floorStep f e := by
  cases e with
  | publish t w => exact Nat.le_max_left f (t - w)
  | raise t => exact Nat.le_max_left f t

/-- The live floor after the floor events `es`, from the opened root's floor `start`. -/
def floor (start : Nat) (es : List FloorEvent) : Nat := es.foldl floorStep start

/-- **Monotone** (`Fold.machine_invariant`): the live floor never falls below where it opened. -/
theorem floor_monotone (start : Nat) (es : List FloorEvent) : start ≤ floor start es :=
  Logkeeper.Fold.machine_invariant floorStep (fun f => start ≤ f)
    (fun f e hf => Nat.le_trans hf (floorStep_mono f e)) es start (Nat.le_refl start)

/-- **A replica agrees** (`Fold.machine_checkpoint`): the floor after a log is the floor after its
prefix, folded on with the rest. A replica opened at the prefix's root computes the writer's floor. -/
theorem floor_checkpoint (start : Nat) (p q : List FloorEvent) :
    floor start (p ++ q) = floor (floor start p) q :=
  Logkeeper.Fold.machine_checkpoint floorStep start p q

/-- A root the live floor has retired stays retired as the log goes on. -/
theorem retired_stays (start : Nat) (p q : List FloorEvent) (id : RootId)
    (h : retired (floor start p) id = true) : retired (floor start (p ++ q)) id = true := by
  rw [floor_checkpoint]
  exact retired_mono (floor_monotone (floor start p) q) id h

/- A slot stands for one root reference or one poll notification. Owner is the
allocation captured by the read, not a counter attached to the key. A clone
uses that allocation. Replacing the store or seat allocates another slot. -/
namespace Residence

abbrev Slots := Nat → Option Nat

def finish (slots : Slots) (owner value : Nat) : Slots :=
  fun observed => if observed = owner then some value else slots observed

/-- Arbitrarily many old completions, including ones racing the replacement. -/
theorem detached (old fresh : Nat) (apart : fresh ≠ old) (writes : List Nat) (slots : Slots) :
    (writes.foldl (fun s v => finish s old v) slots) fresh = slots fresh := by
  induction writes generalizing slots with
  | nil => rfl
  | cons v vs ih =>
    rw [List.foldl_cons, ih]
    simp [finish, apart]

theorem clone_observes (slots : Slots) (owner v : Nat) :
    finish slots owner v owner = some v := by simp [finish]

/-- An installation supplies the unseated profile. Only a seated verifier overrides it. -/
def effective (installed : Nat) (verifier : Option Nat) : Nat := verifier.getD installed

theorem reopen (installed old fresh : Nat) (apart : fresh ≠ old) (writes : List Nat) :
    effective installed none = installed ∧
    (writes.foldl (fun s v => finish s old v) (fun _ => none) : Slots) fresh = none :=
  ⟨rfl, detached old fresh apart writes (fun _ => none)⟩

theorem replacement (installed verifier : Nat) :
    effective installed (some verifier) = verifier := rfl

/-- Reusing the old allocation lets a delayed poll wake a cold replacement. -/
theorem shared_wakes : finish (fun _ => none) 0 41 0 ≠ none := by decide

theorem default_loses_profile : effective 0 none ≠ effective 1 none := by decide

end Residence

namespace Control

/-- The image-comparison rule the collapse deletes: a root's image carries the floor it was read under. -/
def floored (floor : Nat) (id : RootId) : Nat × RootId := (floor, id)

/-- Countermodel for `image_floor_free`'s reading: under the floored rule the same root, re-read after
its own publication raised the floor, is "another root", and the re-publication is refused
(c6204b4056, 43790e6e2a: `rtdb/multi-replay`). -/
theorem floored_refuses (id : RootId) : floored 1 id ≠ floored 2 id := by
  simp [floored]

/-- Countermodel for `image_ignores_later`'s hypothesis: an entry at or before the cut does move the image. -/
theorem earlier_moves : (fun (l : List Nat) => l.filter (fun e => decide (e ≤ 1))) ([0] ++ [1]) ≠ [0] := by
  decide

end Control

end RTDB.Writer.RootLife
