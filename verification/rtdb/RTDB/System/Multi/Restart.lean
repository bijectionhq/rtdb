import RTDB.Writer.Sequencer
import RTDB.Writer.Outcome
import RTDB.System.Multi.RecoveredImage
import RTDB.System.Multi.NativeHistory
import RTDB.System.Multi.RetirementA
import RTDB.Writer.Schedule
import Logkeeper.WriterView
import Logkeeper.WalRestart
import Logkeeper.Ideal.SealedRead

set_option autoImplicit false
set_option maxRecDepth 8192

namespace RTDB.System.Multi.Chosen

open Schedule (Entry W Frame fixed init verify replay advance Recorder)

/-! ## The surviving packet prefix

Use the free Fold so that a missing frame refuses the entire mapM.
An annotation that silently drops an unrecognized record would renumber the suffix.
The one-based keeper positions remain local to the installed history.
Only Frame.shift translates them to stream versions. -/

open _root_.Logkeeper.Ideal.WriterView (events read_steps read_admitted)

def surviving {K Wk R X : Type} [DecidableEq K] (s : _root_.Logkeeper.Ideal.Sys K Wk R X)
    (checkpoint cut : Nat) : List R :=
  ((events some (_root_.Logkeeper.Ideal.history s) cut).drop checkpoint).map Prod.snd

/-- Erase the position tags before evaluating a concrete history. This
avoids reducing the growing event prefix through each appended singleton. -/
private theorem surviving_eq {K Wk R X : Type} [DecidableEq K]
    (s : _root_.Logkeeper.Ideal.Sys K Wk R X) (checkpoint cut : Nat) :
    surviving s checkpoint cut =
      ((List.range cut).drop checkpoint).map (fun i => _root_.Logkeeper.Ideal.history s (i + 1)) := by
  have positions (h : Nat → R) :
      events some h cut = (List.range cut).map (fun i => (i + 1, h (i + 1))) := by
    induction cut with
    | zero => rfl
    | succ n ih =>
      rw [events, ih, List.range_succ, List.map_append]
      rfl
  rw [surviving, positions, ← List.map_drop, List.map_map]
  rfl

open _root_.Logkeeper.Ideal.WalRestart (Scan PrefixDecoder PowerLoss seen reopened open_restart beacon_restart)

/-- Local byte offsets and global record positions are distinct.
The opened chain retains every position at the requested cut, including
an undecodable row. Declaration of loss still blocks ideal_restart. -/
theorem open_positions {K Wk R D X : Type} [DecidableEq K] {H : D → R → D} {d0 : D}
    (s : _root_.Logkeeper.Ideal.Sys K Wk R X) (k : K) (S checkpoint cut : Nat)
    {old disk : Nat → UInt8} {through signed base floor : Nat}
    {synced : List Nat} {decode : (Nat → UInt8) → Option Scan} {scan : Scan}
    (released : signed ≤ through)
    (power : PowerLoss old disk through)
    (codec : PrefixDecoder decode old through synced)
    (read : decode disk = some scan)
    (stamp : floor ≤ seen base synced)
    (visible : seen base scan.notes ≤ s.cseen k S) :
    let t := reopened s k S (seen base scan.notes)
    _root_.Logkeeper.Ideal.Step H d0 s t ∧ signed ≤ scan.endPos ∧ floor ≤ t.cseen k S ∧
    surviving t checkpoint cut = surviving s checkpoint cut ∧
    (surviving t checkpoint cut).length = cut - checkpoint ∧ t.lost S = s.lost S := by
  intro t
  obtain ⟨bound, _, step, kept, _, _, _, same⟩ :=
    open_restart (H := H) (d0 := d0) s k S released power codec read stamp visible
  refine ⟨step, bound, kept, ?_, ?_, rfl⟩
  · unfold surviving
    unfold t
    rw [same]
  · rw [surviving_eq, List.length_map, List.length_drop, List.length_range]

/-- A lower page head still admits the next covered record. A duplicate,
a gap and a position above that page's own evidence are all rejected. -/
theorem page_restart_controls :
    let accepts := _root_.Logkeeper.Fold.Fold.admitsPagePosition 4
    accepts 15 13 11 11 = true ∧ accepts 12 13 12 12 = true ∧
    accepts 12 13 13 13 = false ∧ accepts 15 13 12 11 = false ∧
    accepts 15 13 12 13 = false := by decide

/-- At the committed cut, the surviving records in a later ideal state
decode to the actual emitted frames. The writer may already have restarted.
The opening is the acknowledged prefix and the recovered end is the cut.
The decoder is checked against the recorder from that opening, independently
of the state reached by submitting the entries. -/
theorem ideal_restart {K Wk R D X : Type} [DecidableEq K] {H : D → R → D} {d0 : D}
    (hinj : _root_.Logkeeper.Ideal.ChainInjective H) {s t : _root_.Logkeeper.Ideal.Sys K Wk R X}
    (reach : _root_.Logkeeper.Ideal.Reachable H d0 s) {S time : Nat} (hot : s.head = .hot S)
    (installed : s.installed S = some time) (v : _root_.Logkeeper.Catalog.CutView.View)
    (committed : _root_.Logkeeper.Ideal.Committed s S v.cut) (run : _root_.Logkeeper.Ideal.Steps H d0 s t)
    (unlost : t.lost S = none) (lo : v.floor ≤ v.cut)
    (start : W)
    (protectedHead : Schedule.recoveryAdmits start.base.rs.lsn (some v.cut) v.head = true)
    (seated : Schedule.Reachable fixed start) (empty : start.log = [])
    (entries : List Entry) (sent : Schedule.submitLog start entries = some (entries.foldl advance start))
    (offset : Nat) (frame : R → Option Frame)
    (decoded : (surviving t start.base.rs.lsn v.cut).mapM frame =
      some (((entries.foldl Recorder.record start.base).frames.drop start.base.frames.length).map
        (Frame.shift offset))) :
    let w := entries.foldl advance start
    (surviving s start.base.rs.lsn v.cut).mapM frame =
      some ((w.frames.drop start.base.frames.length).map (Frame.shift offset)) ∧
    w.log = entries ∧ replay verify start.base.rs entries = some w.rs := by
  have hi := ((Schedule.recovery_bounds _ _ _).mp protectedHead).2 v.cut rfl
  have stable := read_steps hinj reach hot installed some
    (_root_.Logkeeper.Fold.free (Nat × R)) v committed run unlost lo hi
  rw [read_admitted _ _ t v lo hi, read_admitted _ _ s v lo hi] at stable
  have same : events some (_root_.Logkeeper.Ideal.history t) v.cut =
      events some (_root_.Logkeeper.Ideal.history s) v.cut := Option.some.inj stable
  obtain ⟨reached, log, base, recEq⟩ := Schedule.refines seated entries (Schedule.submitted sent)
  rw [empty, List.nil_append] at log recEq
  have replica := Schedule.replay_total reached
  rw [base, log] at replica
  refine ⟨?_, log, replica⟩
  unfold surviving at decoded
  rw [same, ← recEq] at decoded
  exact decoded

/-- Project the writer log by its physical position.
Genesis and packet framing advance no position. A cut inside a packet
can be projected, but the restart reader must refuse it. -/
def throughCut (cut : Nat) (rs : Schedule.RS) : List Entry → List Entry
  | [] => []
  | e :: es =>
    if rs.lsn < cut then e :: throughCut cut (Schedule.absorb rs e) es else []

/-- Use recorder refinement instead of reducing every writer transition
to compare the two lists of frames. -/
private theorem recorded_frames {start : W} {entries : List Entry}
    (seated : Schedule.Reachable fixed start) (empty : start.log = [])
    (sent : Schedule.submitLog start entries = some (entries.foldl advance start)) :
    (entries.foldl advance start).frames = (entries.foldl Recorder.record start.base).frames := by
  have recEq := (Schedule.refines seated entries (Schedule.submitted sent)).2.2.2
  rw [empty, List.nil_append] at recEq
  exact congrArg Recorder.frames recEq

namespace Primary

open NativeHistory.Writes.Primary

/-- A packet header is a log entry but occupies no LSN.
The first twelve entries end at 13, before the claim and mark at 14 and 15. -/
def restartLog : List Entry := throughCut 13 live.base.rs live.log

def claimed : W := Schedule.step fixed old (.claim opening 0)

private theorem submitted :
    Schedule.submitLog claimed restartLog = some (restartLog.foldl advance claimed) :=
  Schedule.reconstruct_submits (after := 3) (offset := 40)
    (rows := (NativeHistory.frames.drop 3).take 10) (decode := some) rfl

private theorem decoded {R : Type} (row : Nat → R) (frame : R → Option Frame)
    (codec : ∀ p, frame (row p) = NativeHistory.atLsn p) :
    (surviving (NativeHistory.finalState row) 3 13).mapM frame =
      some (((restartLog.foldl Recorder.record claimed.base).frames.drop claimed.base.frames.length).map
        (Frame.shift 40)) := by
  rw [surviving_eq]
  change [row 4,row 5,row 6,row 7,row 8,row 9,row 10,row 11,row 12,row 13].mapM frame = _
  simp only [List.mapM_cons, codec] <;> rfl

theorem restart_frames {R : Type} (row : Nat → R) (frame : R → Option Frame)
    (codec : ∀ p, frame (row p) = NativeHistory.atLsn p) :
    (RetirementA.suffix row).mapM frame = some ((NativeHistory.frames.drop 3).take 10) := by
  have seated : Schedule.Reachable fixed claimed :=
    Schedule.reachable_step (w := old) ⟨oldEvents, rfl⟩ (.claim opening 0)
  have cut := ideal_restart NativeHistory.injective (NativeHistory.reachable row)
    (S := 2) rfl (NativeHistory.live_installed row) ⟨13, 3, 15⟩
    (NativeHistory.committed row)
    ((NativeHistory.extension row).trans
      (beacon_restart (NativeHistory.finalState row) 1 2 NativeHistory.liveGen
        rfl (by decide) ⟨rfl, rfl⟩ 13 [13, 14] [] rfl)) rfl (by decide)
    claimed (by decide) seated rfl restartLog submitted 40 frame (decoded row frame codec)
  rw [RetirementA.suffix_eq]
  have projected := cut.1
  rw [surviving_eq, recorded_frames seated rfl submitted] at projected
  exact projected

/-- The suffix contains the publication. Losing its header refuses decoding.
Reading the extended head as the old cut instead introduces two more records. -/
theorem missing_publication :
    let row := fun p => if p = 11 then none else NativeHistory.atLsn p
    (RetirementA.suffix row).mapM id = none ∧
    (surviving (NativeHistory.finalState row) 3 15).length = 12 ∧
    (surviving (NativeHistory.finalState row) 3 13).length = 10 := by
  intro row
  rw [RetirementA.suffix_eq]
  rw [surviving_eq, surviving_eq, List.length_map, List.length_map]
  exact ⟨rfl, rfl, rfl⟩

/-- The dropped key belongs to the predecessor. Read the committed
successor prefix through both controls across that effect. -/
theorem coverage_survives {R : Type} (row : Nat → R) :
    surviving (NativeHistory.keyDropped row) 3 12 = surviving (NativeHistory.coverageState row) 3 12 := by
  let v : _root_.Logkeeper.Catalog.CutView.View := ⟨12, 3, 12⟩
  have lo : v.floor ≤ v.cut := show 3 ≤ 12 by decide
  have hi : v.cut ≤ v.head := Nat.le_refl 12
  have stable := read_steps NativeHistory.injective (NativeHistory.coverage_reachable row)
    (show (NativeHistory.coverageState row).head = .hot 2 by rfl)
    (show (NativeHistory.coverageState row).installed 2 = some NativeHistory.installedAt by rfl) some
    (_root_.Logkeeper.Fold.free (Nat × R)) v (NativeHistory.coverage_committed row)
    (NativeHistory.release_steps row) rfl lo hi
  rw [read_admitted _ _ (NativeHistory.keyDropped row) v lo hi,
      read_admitted _ _ (NativeHistory.coverageState row) v lo hi] at stable
  have same : events some (_root_.Logkeeper.Ideal.history (NativeHistory.keyDropped row)) 12 =
      events some (_root_.Logkeeper.Ideal.history (NativeHistory.coverageState row)) 12 :=
    Option.some.inj stable
  unfold surviving
  rw [same]

/-- The continuation with an actual RootCovered section. Submit the
publication prefix to the writer, then replay the singleton Beacon that
carries the section. The same decoded controls reconstruct the retirement
winner after the key step, even if the register swap reply was lost. -/
theorem positioned_restart {R : Type} (row : Nat → R) (frame : R → Option Frame)
    (codec : ∀ p, 1 ≤ p → p ≤ 12 → frame (row p) = NativeHistory.coverageFrames[p - 1]?)
    (decode : R → Option NativePublication.Positioned.Section) (digest : Nat)
    (pub : decode (row 11) = some (.publish ⟨3, digest⟩ 43))
    (cov : decode (row 12) = some (.cover ⟨3, digest⟩ 11)) :
    let prefixLog := throughCut 11 live.base.rs live.log
    (surviving (NativeHistory.keyDropped row) 3 12).mapM frame =
      some (NativeHistory.coverageFrames.drop 3) ∧
    replay verify claimed.base.rs (prefixLog ++ [.beacon]) = some NativeHistory.coverageWriter.rs ∧
    ∃ r, NativePublication.Positioned.rebuild row
        (decode (_root_.Logkeeper.Ideal.history (NativeHistory.keyDropped row) 11))
        (decode (_root_.Logkeeper.Ideal.history (NativeHistory.keyDropped row) 12)) = some r ∧
      (r.localRoots 3).winner = some digest := by
  intro prefixLog
  have sent : Schedule.submitLog claimed prefixLog = some (prefixLog.foldl advance claimed) := rfl
  have seated : Schedule.Reachable fixed claimed :=
    Schedule.reachable_step (w := old) ⟨oldEvents, rfl⟩ (.claim opening 0)
  obtain ⟨reached, log, base, _⟩ := Schedule.refines seated prefixLog (Schedule.submitted sent)
  have replica := Schedule.replay_total reached
  rw [base, log] at replica
  refine ⟨?_, Schedule.replay_snoc (log := prefixLog) (e := .beacon) replica rfl, ?_⟩
  · rw [coverage_survives, surviving_eq]
    change [row 4,row 5,row 6,row 7,row 8,row 9,row 10,row 11,row 12].mapM frame = _
    simp only [List.mapM_cons, codec 4 (by decide) (by decide), codec 5 (by decide) (by decide),
      codec 6 (by decide) (by decide), codec 7 (by decide) (by decide), codec 8 (by decide) (by decide),
      codec 9 (by decide) (by decide), codec 10 (by decide) (by decide), codec 11 (by decide) (by decide),
      codec 12 (by decide) (by decide)] <;> rfl
  · obtain ⟨r, restored, gate, _⟩ := RetirementA.positioned_retirement row digest decode pub cov
    refine ⟨r, ?_, gate.promoted⟩
    change NativePublication.Positioned.rebuild row (decode (row 11)) (decode (row 12)) = _
    change ((decode (row 12)).bind fun control =>
      NativePublication.Positioned.rebuild row (decode (row 11)) (some control)) = _ at restored
    rw [cov] at restored ⊢
    exact restored

/-- A common payload supplies the header and the section to both readers.
Deleting only the section at 12 preserves the header projection but prevents
reconstruction from the known committed extent. -/
theorem positioned_payload :
    let sectionsAt : Nat → Option NativePublication.Positioned.Section := fun
      | 11 => some (.publish ⟨3, 37⟩ 43)
      | 12 => some (.cover ⟨3, 37⟩ 11)
      | _ => none
    let row := fun n => (NativeHistory.coverageFrames[n - 1]?, sectionsAt n)
    let missing := fun n => ((row n).1, if n = 12 then none else sectionsAt n)
    (surviving (NativeHistory.keyDropped row) 3 12).mapM Prod.fst =
      some (NativeHistory.coverageFrames.drop 3) ∧
    (NativePublication.Positioned.restore row Prod.snd).bind
      (fun r => (r.localRoots 3).winner) = some 37 ∧
    (∀ n, (missing n).1 = (row n).1) ∧
    NativePublication.Positioned.restore missing Prod.snd = none := by
  intro sectionsAt row missing
  have run := positioned_restart row Prod.fst (fun _ _ _ => rfl) Prod.snd 37 rfl rfl
  have restored := (NativePublication.Positioned.restore_exact row 37 Prod.snd rfl rfl).1
  refine ⟨run.1, ?_, fun _ => rfl, rfl⟩
  rw [restored] <;> rfl

end Primary

namespace Alternate

open NativeHistory.Writes.Alternate

theorem lost_runs : Schedule.Reachable fixed lost :=
  ⟨firstEvents ++ middleEvents,
    _root_.Logkeeper.Fold.machine_checkpoint (Schedule.step fixed) init firstEvents middleEvents⟩

/-- The replacement at 15 covers the recovered lost append at 11.
The restart ends at 17, before the claim and mark at 18 and 19. -/
def restartLog : List Entry := throughCut 17 live.base.rs live.log

def claimed : W := Schedule.step fixed lost (.claim taken 0)

private theorem submitted :
    Schedule.submitLog claimed restartLog = some (restartLog.foldl advance claimed) :=
  Schedule.reconstruct_submits (after := 11) (offset := 40)
    (rows := (NativeHistory.alternate.drop 11).take 6) (decode := some) rfl

private theorem decoded {R : Type} (row : Nat → R) (frame : R → Option Frame)
    (codec : ∀ p, frame (row p) = NativeHistory.alternateAt p) :
    (surviving (NativeHistory.Alt.finalState row) 11 17).mapM frame =
      some (((restartLog.foldl Recorder.record claimed.base).frames.drop claimed.base.frames.length).map
        (Frame.shift 40)) := by
  rw [surviving_eq]
  change [row 12,row 13,row 14,row 15,row 16,row 17].mapM frame = _
  simp only [List.mapM_cons, codec] <;> rfl

theorem restart_frames {R : Type} (row : Nat → R) (frame : R → Option Frame)
    (codec : ∀ p, frame (row p) = NativeHistory.alternateAt p) :
    (RetirementA.alternateSuffix row).mapM frame = some ((NativeHistory.alternate.drop 11).take 6) := by
  have seated : Schedule.Reachable fixed claimed := Schedule.reachable_step lost_runs (.claim taken 0)
  have cut := ideal_restart NativeHistory.injective (NativeHistory.Alt.reachable row)
    (S := 3) (time := NativeHistory.Alt.installedAt) rfl rfl ⟨17, 11, 19⟩
    (NativeHistory.Alt.committed row)
    ((NativeHistory.Alt.extension row).trans
      (beacon_restart (NativeHistory.Alt.finalState row) 1 3 NativeHistory.Alt.liveGen
        rfl (by decide) ⟨rfl, rfl⟩ 17 [17, 18] [] rfl)) rfl (by decide)
    claimed (by decide) seated rfl restartLog submitted 40 frame (decoded row frame codec)
  rw [RetirementA.alternateSuffix_eq]
  have projected := cut.1
  rw [surviving_eq, recorded_frames seated rfl submitted] at projected
  exact projected

end Alternate

end RTDB.System.Multi.Chosen

namespace RTDB.System.Multi.Restart

open _root_.Logkeeper.Composition
open RTDB.Core.Resolve
open RecoveredImage
open Schedule (Frame Table)

variable {R A : Type}

noncomputable section

/-- R projects the co-written material of one decision. The authorization
    includes recovery and deadline data. The sibling contributes only a receipt. -/
structure View (R A : Type) where
  material : List (Nat × R)
  rows : Directory A
  head : Nat
  lastTx : Nat × Core.Time
  owed : List Closure

def View.firstOrigin (v : View R A) := v.material.head?.map Prod.fst

/-- Faithful interpretation of four authenticated keyed bodies. This fixes no
    answer, retry key, store state, registration, or later disclosure right. -/
def Valid (row : Nat → R) (decode : R → Option (Retained.Tx A)) : Prop :=
  ∃ a b c d, decode (row 2) = some a ∧ decode (row 3) = some b ∧
    decode (row 12) = some c ∧ decode (row 13) = some d ∧
    a.pos = 42 ∧ a.time = 100 ∧ b.pos = 43 ∧ b.time = 120 ∧
    c.pos = 52 ∧ c.time = 200 ∧ d.pos = 53 ∧ d.time = 220 ∧
    (∃ x, a.decision = .applied x) ∧ (∃ y, c.decision = .applied y)

def transactions (decode : R → Option (Retained.Tx A)) (xs : List R) :=
  (xs.filterMap decode).map Retained.Event.tx

abbrev Tape (R : Type) := List (Frame × R)

def recordAt (row : Nat → R) (fs : List Frame) : Tape R :=
  fs.map fun f => (f, row f.lsn)

def writes (xs : Tape R) := xs.filterMap fun (f, r) => match f.kind with
  | .authorization | .terminal => some (f.version, r)
  | _ => none

def keyedFrames (xs : Tape R) := xs.filter fun x => match x.1.kind with
  | .authorization | .terminal | .sibling => true
  | _ => false

def receipts (decode : R → Option (Retained.Tx A)) (xs : Tape R) :=
  transactions decode ((keyedFrames xs).map Prod.snd)

def order (start : Nat) (xs : Tape R) := xs.foldl (fun _ x => x.1.version) start

def previous (start : Nat × Core.Time) (xs : Tape R) :=
  (keyedFrames xs).foldl (fun _ x => (x.1.version, Int.ofNat x.1.time)) start

/-- Historical comparison only. The reader never projects the old records. -/
def image (offset : Nat) (decode : R → Option (Retained.Tx A)) (xs : Tape R)
    (owed : List Closure) : View R A :=
  ⟨writes xs, directory (Retained.project (receipts decode xs)),
    order offset xs, previous (offset, 0) xs, owed⟩

def extend (decode : R → Option (Retained.Tx A)) (v : View R A) (xs : Tape R) : View R A :=
  ⟨v.material ++ writes xs, (receipts decode xs).foldl Directory.step v.rows,
    order v.head xs, previous v.lastTx xs, v.owed⟩

theorem extend_image (offset : Nat) (decode : R → Option (Retained.Tx A))
    (past tail : Tape R) (owed : List Closure) :
    extend decode (image offset decode past owed) tail = image offset decode (past ++ tail) owed := by
  have events : receipts decode (past ++ tail) = receipts decode past ++ receipts decode tail := by
    simp only [receipts, transactions, keyedFrames, List.filter_append, List.map_append, List.filterMap_append]
  simp only [extend, image, events]
  have resumed := directory_restart (receipts decode past) [] (receipts decode tail)
  simp only [List.append_nil, List.foldl_nil] at resumed
  rw [resumed]
  simp only [writes, order, previous, keyedFrames, List.filterMap_append, List.filter_append,
    Logkeeper.Fold.machine_checkpoint]

def uninterrupted (row : Nat → R) (decode : R → Option (Retained.Tx A)) (n : Nat) : View R A :=
  image 40 decode (recordAt row (NativeHistory.frames.take n)) []

def reached (row : Nat → R) (decode : R → Option (Retained.Tx A)) : View R A :=
  uninterrupted row decode 13

/-- X-1 symbolic commitment. The opener can compare these tokens, never
    recover a page, the covered records, or a request from a token. -/
structure Commitment (T : Type) where
  private mk ::
  private value : T

private def commit {T : Type} (x : T) : Commitment T := ⟨x⟩

structure Top (R A : Type) where
  files : List Table
  data : Commitment (List (Nat × R))
  retry : Commitment (Directory A)
  frontier : Nat
  lastTx : Nat × Core.Time

structure Object (R A : Type) where
  through : Nat
  frontier : Nat
  catalog : Commitment (Top R A)
  owed : List Closure

inductive Token (R A : Type) where
  | absent
  | chain (d : NativeHistory.Digest R)
  | object (digest : Commitment (Object R A))

def hashObject (o : Object R A) : Token R A := .object (commit o)

/-- Only a single lookup result is supplied, including the loss wrapper. -/
structure Lookup (R A : Type) where
  fetched : RootFetch Nat (Token R A) (Object R A)
  stored : RootWitness Nat (Token R A)
  loss : Option (List Nat)

structure Cut where
  sealed : Nat
  successor : Nat
  through : Nat
  offset : Nat

/-- Inputs left after the drop. The chain fields are commitments from the
    fenced predecessor and the surviving committed packet respectively.
    The frames annotation may be empty on entry to read. -/
structure Survives (R A : Type) where
  cut : Cut
  boundary : NativeHistory.Digest R
  tip : NativeHistory.Digest R
  request : RootWitness Nat (Token R A)
  lookup : Option (Lookup R A)
  register : Register (Commitment (Top R A))
  catalog : Option (Top R A)
  data : Option (List (Nat × R))
  retry : Option (Directory A)
  frames : List Frame
  records : List R

def policy (cut : Cut) (boundary : NativeHistory.Digest R) : RootPolicy Nat (Token R A) :=
  ⟨fun db evidence through digest =>
    db = 1 ∧ evidence = .sealed cut.sealed ∧ through = cut.through ∧ digest = .chain boundary, 3, 2⟩

/-- Neither stream has a new loss above the import. The declaration
    on the import was consumed at birth. A changed lookup needs a new check. -/
def Checked (s : Survives R A) (l : Lookup R A) (top : Top R A) : Prop :=
  RootWitness.Completed (policy s.cut s.boundary) hashObject .absent s.request l.stored l.loss l.fetched ∧
  l.loss = none ∧ s.request.ref.lastMasking = 0 ∧
  l.fetched.bytes.through = l.fetched.through ∧
  l.fetched.bytes.frontier = l.fetched.through + s.cut.offset ∧
  top.frontier = l.fetched.bytes.frontier ∧ commit top = l.fetched.bytes.catalog ∧
  s.register.winner = some l.fetched.bytes.catalog

open Classical

/-- A joint read asks for both pages. Other queries can need fewer pages.
    This is the promoted path after retirement. A protected pending base
    can still support replay before retirement (Protected.replay_from). -/
def checkPages (s : Survives R A) (l : Lookup R A) (top : Top R A)
    (data : List (Nat × R)) (retry : Directory A) : Option (View R A × List Table) :=
  if Checked s l top ∧ commit data = top.data ∧ commit retry = top.retry then
    some (⟨data, retry, top.frontier, top.lastTx, l.fetched.bytes.owed⟩, top.files)
  else none

def reopen (s : Survives R A) : Option (View R A × List Table) := do
  let l ← s.lookup
  let top ← s.catalog
  let data ← s.data
  let retry ← s.retry
  checkPages s l top data retry

/-- Packet authentication precedes this projection. A frame either starts a
    fresh packet or continues the previous signed extent to the same end. -/
def follows (cut : Cut) (head packet : Nat) (prior : Nat × Core.Time) (f : Frame) : Bool :=
  f.segment == cut.successor && f.lsn + cut.offset == f.version && f.version == head + 1 &&
    f.globalThrough == head && f.priorRow == prior.1 && Int.ofNat f.priorTime == prior.2 &&
    Decidable.decide (f.lsn ≤ f.packetEnd) && (packet + 1 == f.lsn || packet == f.packetEnd)

def decisionOK (decode : R → Option (Retained.Tx A)) (f : Frame) (r : R) : Bool :=
  match decode r with
  | none => false
  | some t =>
    t.pos == f.version && t.time == Int.ofNat f.time &&
      match f.kind with
      | .sibling => true
      | .authorization | .terminal => match t.decision with
        | .applied _ => true
        | _ => false
      | _ => false

/-- The expected controls come from the opened file descriptors. Each
    consumes order once, never installs its files or changes lastTx again.
    Keyed decisions may interleave after the boundary. -/
def ordered (cut : Cut) (decode : R → Option (Retained.Tx A)) (head packet : Nat)
    (prior : Nat × Core.Time) (expected : List Schedule.Kind) : Tape R → Bool
  | [] => expected.isEmpty && packet + cut.offset == head
  | (f,r) :: rest =>
    follows cut head packet prior f &&
      match f.kind with
      | .authorization | .terminal | .sibling =>
        Decidable.decide (cut.through + 1 < f.lsn) && decisionOK decode f r &&
          ordered cut decode f.version f.packetEnd (f.version, Int.ofNat f.time) expected rest
      | _ =>
        match expected with
        | [] => false
        | k :: ks => f.kind == k && Int.ofNat f.time == prior.2 &&
            ordered cut decode f.version f.packetEnd prior ks rest

def controls (cut : Cut) (v : View R A) (tables : List Table) :=
  [Schedule.Kind.boundary cut.through v.lastTx.1] ++
    (tables.map fun t => Schedule.Kind.publish t v.lastTx.1) ++
    [.rootPublish cut.through v.head]

def admitted (cut : Cut) (decode : R → Option (Retained.Tx A)) (base : View R A × List Table)
    (frames : List Frame) (records : List R) : Bool :=
  frames.length == records.length &&
    ordered cut decode base.1.head cut.through base.1.lastTx (controls cut base.1 base.2)
      (frames.zip records)

def settle (ledger : Ledger) (v : View R A) : View R A :=
  { v with owed := (maskedDebts 1 v.head ledger v.owed).2 }

def replayTail (cut : Cut) (decode : R → Option (Retained.Tx A)) (ledger : Ledger)
    (base : View R A × List Table) (frames : List Frame) (records : List R) : Option (View R A) :=
  if admitted cut decode base frames records then
    some (settle ledger (extend decode base.1 (frames.zip records)))
  else none

def resume (decode : R → Option (Retained.Tx A)) (ledger : Ledger)
    (s : Survives R A) : Option (View R A) :=
  (reopen s).bind fun base =>
  if s.records.foldl NativeHistory.link s.boundary = s.tip then
    replayTail s.cut decode ledger base s.frames s.records
  else none

/-- Operational entry. Decode headers from the authenticated suffix.
    s.frames is a history annotation and is replaced before any check. -/
def read (header : R → Option Frame) (decode : R → Option (Retained.Tx A))
    (ledger : Ledger) (s : Survives R A) : Option (View R A) := do
  let frames ← s.records.mapM header
  resume decode ledger { s with frames }

theorem read_eq (header : R → Option Frame) (decode : R → Option (Retained.Tx A))
    (ledger : Ledger) (s : Survives R A) (h : s.records.mapM header = some s.frames) :
    read header decode ledger s = resume decode ledger s := by
  unfold read
  rw [h] <;> rfl

/-- The mask reader's actual opened page supplies the inherited queue.
A successful restart removes a job exactly at a matching marked resolution
within the replayed logical frontier. The suffix need not be empty. -/
theorem read_debt (header : R → Option Frame) (decode : R → Option (Retained.Tx A))
    (ledger : Ledger) (s : Survives R A) (v : View R A)
    (success : read header decode ledger s = some v) :
    ∃ frames base, s.records.mapM header = some frames ∧
      reopen { s with frames := frames } = some base ∧
      v.owed = outstanding 1 v.head ledger base.1.owed ∧
      ∀ job ∈ base.1.owed, job ∉ v.owed ↔
        ∃ e ∈ ledger.entries, e.member = 1 ∧ e.version ≤ v.head ∧
          (∃ mark, ledger.marked 1 = some mark ∧ e.version ≤ mark) ∧
          (job.issuer, job.position) ∈ e.resolves := by
  cases headers : s.records.mapM header with
  | none => simp [read, headers] at success
  | some frames =>
    unfold read at success
    simp only [headers, Bind.bind, Option.bind_some] at success
    unfold resume at success
    cases opened : reopen { s with frames := frames } with
    | none => simp [opened] at success
    | some base =>
      simp only [opened, Option.bind_some] at success
      split at success
      · unfold replayTail at success
        split at success
        · have value := Option.some.inj success
          subst v
          exact ⟨frames, base, rfl, opened, rfl, fun _ held => discharge held⟩
        · contradiction
      · contradiction

/-- Neither the prefix nor its producer is an argument to resume.
    The historical side establishes what was written and the live side
    supplies only checked pages, decoded headers and readable records. -/
theorem decompose (decode : R → Option (Retained.Tx A)) (ledger : Ledger)
    (s : Survives R A) (past : Tape R) (owed : List Closure) (tables : List Table)
    (opened : reopen s = some (image s.cut.offset decode past owed, tables))
    (chain : s.records.foldl NativeHistory.link s.boundary = s.tip)
    (ok : admitted s.cut decode (image s.cut.offset decode past owed, tables)
      s.frames s.records = true) :
    resume decode ledger s = some (settle ledger
      (image s.cut.offset decode (past ++ s.frames.zip s.records) owed)) := by
  unfold resume
  rw [opened, Option.bind_some, ite_eq_left chain]
  unfold replayTail
  rw [ite_eq_left ok, extend_image]

/-- Historical construction of the files frozen at 43. The six descriptors
    are the file emissions of the producer, before the RootPublish record. -/
def files := Schedule.files ((NativeHistory.frames.take 3).flatMap fun f =>
  Schedule.predecessorChanges f.kind)

def frozen (row : Nat → R) (decode : R → Option (Retained.Tx A)) : View R A :=
  uninterrupted row decode 3

def catalogOf (tables : List Table) (v : View R A) : Top R A :=
  ⟨tables, commit v.material, commit v.rows, v.head, v.lastTx⟩

def topOf (v : View R A) := catalogOf files v

/-- The writer commits the frozen catalog before appending its publication. -/
def catalogDigest (row : Nat → R) (decode : R → Option (Retained.Tx A)) :=
  commit (topOf (frozen row decode))

def fetched (segment : Nat) (chain : NativeHistory.Digest R) (v : View R A)
    (point : Nat × Commitment (Top R A)) : Lookup R A :=
  let body : Object R A := ⟨point.1, v.head, point.2, v.owed⟩
  let key : RootRef Nat (Token R A) := ⟨1, point.1, .chain chain, hashObject body, 0⟩
  let witness : RootWitness Nat (Token R A) := ⟨key, .sealed segment, 0⟩
  ⟨⟨1, point.1, .chain chain, body, some key⟩, witness, none⟩

def fetchedAt (row : Nat → R) (v : View R A) :=
  fetched 1 (NativeHistory.root row).chain v

def objectAt (row : Nat → R) (v : View R A) : Lookup R A :=
  fetchedAt row v (NativePublication.prepare row (commit (topOf v))).point

/-- Take the result of the recorded durable put. A staged catalog has
    no such response. The request itself comes from the certified cut. -/
def lookupAt (row : Nat → R) (v : View R A) (stop : NativePublication.Stop) :=
  (NativePublication.record row (commit (topOf v)) stop).media.replay.map (fetchedAt row v)

def issue (row : Nat → R) (v : View R A) : Survives R A :=
  let cp := NativeHistory.root row
  let request : RootWitness Nat (Token R A) :=
    ⟨⟨1, cp.through, .chain cp.chain, hashObject ⟨cp.through, v.head, commit (topOf v), v.owed⟩, 0⟩, .sealed 1, 0⟩
  ⟨⟨1,2,3,40⟩, cp.chain, (NativeHistory.batch13 row).chain, request, lookupAt row v (.afterSwap [.current]),
   NativePublication.register row (commit (topOf v)), some (topOf v), some v.material, some v.rows,
   (NativeHistory.frames.drop 3).take 10, RetirementA.suffix row⟩

def emptyLedger : Ledger := ⟨fun _ => none, []⟩

/-- For the retry and work-queue readers of a prefix at a fixed head.
This does not compare the material table, packet checks or lastTx.
An empty ledger means no resolution was observed, never that a job
was paid. That observer can recover even order and multiplicity. -/
theorem retry_and_debt (v w : View R A) (head : v.head = w.head)
    (decode : R → Option (Retained.Tx A)) :
    (∀ (delta : Tape R) (ledger : Ledger),
      Logkeeper.Fold.guarded Directory.permits Directory.step v.rows (receipts decode delta) →
      Logkeeper.Fold.guarded Directory.permits Directory.step w.rows (receipts decode delta) ∧
      (settle ledger (extend decode v delta)).rows.joint =
        (settle ledger (extend decode w delta)).rows.joint ∧
      (settle ledger (extend decode v delta)).owed =
        (settle ledger (extend decode w delta)).owed) ↔
    v.rows.joint = w.rows.joint ∧ v.owed = w.owed := by
  constructor
  · intro all
    have same := (all [] emptyLedger (by exact True.intro)).2
    have keepAll {α : Type} (debts : List α) : debts.filter (fun _ => true) = debts :=
      List.filter_eq_self.mpr fun _ _ => rfl
    simpa [settle, extend, receipts, transactions, keyedFrames, maskedDebts,
      outstanding, emptyLedger, keepAll] using same
  · rintro ⟨answers, debts⟩ delta ledger legal
    obtain ⟨runs, reached⟩ := Logkeeper.Catalog.Factors.guarded_residual
      Directory.permits Directory.step Directory.probe answers legal
    exact ⟨runs, reached, by simp only [settle, extend, head, debts]⟩

/-- Even an empty table set expects a boundary and a publication.
The first accepted frame therefore identifies both predecessor coordinates.
This does not assume any frame can be fetched or admitted. -/
theorem admitted_predecessor {cut : Cut} {decode : R → Option (Retained.Tx A)}
    {v : View R A} {tables : List Table} {frames : List Frame} {records : List R}
    (ok : admitted cut decode (v, tables) frames records = true) :
    (frames.zip records).head?.map (fun pair =>
      (pair.1.globalThrough, pair.1.priorRow, Int.ofNat pair.1.priorTime)) =
        some (v.head, v.lastTx) := by
  unfold admitted at ok
  have check := (Bool.and_eq_true_iff.mp ok).2
  cases h : frames.zip records with
  | nil => simp [h, ordered, controls] at check
  | cons pair rest =>
    obtain ⟨f, r⟩ := pair
    simp only [h, ordered] at check
    have link := (Bool.and_eq_true_iff.mp check).1
    simp only [follows, Bool.and_eq_true, beq_iff_eq, and_assoc] at link
    exact congrArg some (Prod.ext link.2.2.2.1
      (Prod.ext link.2.2.2.2.1 link.2.2.2.2.2.1))

/-- After reopening and checking the chain, each takeover supplies its own
cut, catalog tables, frames, bodies and observed settlement ledger.
The final reader asks a directory continuation and reads the ordered queue
at the replay cut. Only singleton admission is compared. If both sides
reject every packet, no observer here can demand predecessor equality. -/
theorem replay_futures (v w : View R A) (decode : R → Option (Retained.Tx A)) :
    let run := fun (s : View R A) (e : Cut × List Table × List Frame × List R × Ledger) =>
      replayTail e.1 decode e.2.2.2.2 (s, e.2.1) e.2.2.1 e.2.2.2.1
    let ask := fun (s : View R A) q => some (s.rows.joint q, s.owed)
    Logkeeper.Catalog.Factors.future run ask (some v) =
      Logkeeper.Catalog.Factors.future run ask (some w) ↔
      v.rows.joint = w.rows.joint ∧ v.owed = w.owed ∧
      ∀ cut tables frames records,
        admitted cut decode (v, tables) frames records = true ↔
        admitted cut decode (w, tables) frames records = true := by
  intro run ask
  let ok := fun (s : View R A) (e : Cut × List Table × List Frame × List R × Ledger) =>
    admitted e.1 decode (s, e.2.1) e.2.2.1 e.2.2.2.1 = true
  let advance := fun (s : View R A) (e : Cut × List Table × List Frame × List R × Ledger) =>
    settle e.2.2.2.2 (extend decode s (e.2.2.1.zip e.2.2.2.1))
  have machine : run = Logkeeper.Fold.guardStep ok advance := rfl
  rw [machine, Logkeeper.Catalog.Factors.replace_iff]
  constructor
  · rintro ⟨rel, start, closed⟩
    have read := (closed v w start).1
    exact ⟨funext fun q => congrArg Prod.fst (Option.some.inj (read q)),
      congrArg Prod.snd (Option.some.inj (read ([], none))), fun cut tables frames records =>
        (closed v w start).2.1 (cut, tables, frames, records, emptyLedger)⟩
  · rintro ⟨answers, debts, accepts⟩
    refine ⟨fun s t => s.rows.joint = t.rows.joint ∧ s.owed = t.owed ∧
        ∀ e, ok s e ↔ ok t e,
      ⟨answers, debts, fun e => accepts e.1 e.2.1 e.2.2.1 e.2.2.2.1⟩, ?_⟩
    rintro s t ⟨rows, jobs, guards⟩
    refine ⟨fun q => by simp only [ask, rows, jobs], guards, ?_⟩
    intro e left
    have right := (guards e).mp left
    unfold ok at left right
    have coordinates := Option.some.inj
      ((admitted_predecessor left).symm.trans (admitted_predecessor right))
    have h : s.head = t.head := congrArg Prod.fst coordinates
    have prev : s.lastTx = t.lastTx := congrArg Prod.snd coordinates
    refine ⟨Directory.replay_joint rows (receipts decode (e.2.2.1.zip e.2.2.2.1)), ?_, ?_⟩
    · simp only [advance, settle, extend, h, jobs]
    · intro next
      simp only [ok, admitted, controls, advance, settle, extend, h, prev]

/-- A later ledger mark can distinguish equal masks and identical
receipt futures. Neither the version alone nor an entry for another
issuer can pay a job. -/
theorem delayed_payment (v : View R A) :
    let debt : Closure := ⟨3, 17, 100, 150, 5, [Vector.replicate 32 7]⟩
    let other := { debt with issuer := 4 }
    let left := { v with head := 49, owed := [debt] }
    let right := { v with head := 49, owed := [other] }
    let seen := fun mark => (⟨fun _ => some mark, [⟨1, 49, [(3, 17)]⟩]⟩ : Ledger)
    left.rows.joint = right.rows.joint ∧
    left.owed.flatMap Closure.units = right.owed.flatMap Closure.units ∧
    (settle (seen 48) left).owed.length = (settle (seen 48) right).owed.length ∧
    (settle (seen 49) (settle (seen 48) left)).owed = [] ∧
    (settle (seen 49) (settle (seen 48) right)).owed = [other] := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- Start with a covered application or refusal at a fresh slot.
Rebuild its occupancy directly, replay the next tape and settle the
independent queue. Even after another successful election suffix the
replacement retains all residual probes, including unreadable ones.
Slot legality here does not certify packet admission or material pages. -/
theorem masked_replacement (v : View R A) (s : Retained.State A) (tx : Retained.Tx A)
    (cap last : Core.Pos) (fresh : Retained.admissible s tx.request.slot)
    (undo : cap < tx.pos ∧ tx.pos ≤ last) (decode : R → Option (Retained.Tx A))
    (delta : Tape R) (ledger : Ledger) (path : List (Retained.Event A)) :
    let full := { v with rows := directory (Retained.step (Retained.step s (.tx tx)) (.restore cap last)) }
    let prior := directory (Retained.step s (.restore cap last))
    let small := { v with rows := { prior with
      lookup := fun k => if k = tx.request.slot then some ⟨tx.pos, tx.time, none⟩ else prior.lookup k } }
    let replay := fun w => settle ledger (extend decode w delta)
    Logkeeper.Fold.guarded Directory.permits Directory.step full.rows (receipts decode delta) →
      Logkeeper.Fold.guarded Directory.permits Directory.step small.rows (receipts decode delta) ∧
      (replay full).owed = (replay small).owed ∧
      ∀ actual, path.foldlM (Logkeeper.Fold.guardStep Directory.permits Directory.step)
        (replay full).rows = some actual →
        ∃ other, path.foldlM (Logkeeper.Fold.guardStep Directory.permits Directory.step)
          (replay small).rows = some other ∧ actual.joint = other.joint := by
  intro full prior small replay legal
  have rows : full.rows = small.rows := restored_slot s tx cap last fresh undo
  obtain ⟨allowed, same, debts⟩ := (retry_and_debt full small rfl decode).mpr
    ⟨congrArg Directory.joint rows, rfl⟩ delta ledger legal
  exact ⟨allowed, debts, fun _ ran => Directory.follow_joint same ran⟩

/-- The selected root already orders issuer and position strictly.
Filtering across a boundary preserves surviving order without an
additional sequence number or a second queue in the mask reader. -/
theorem surviving_order (db through : Nat) (ledger : Ledger)
    (before after : List Closure) (job : Closure)
    (unpaid : ledger.entries.any (pays db through ledger job) = false) :
    outstanding db through ledger (before ++ job :: after) =
      outstanding db through ledger before ++ job :: outstanding db through ledger after := by
  simp [outstanding, List.filter_append, unpaid]

/-- Both roots have strictly increasing issuer keys. After the same
local payment, the same units remain covered but different issuers
supply the first surviving job. -/
theorem queue_order (v : View R A) :
    let paid : Closure := ⟨2, 10, 90, 130, 1, [Vector.replicate 32 6]⟩
    let a : Closure := ⟨3, 17, 100, 150, 5, [Vector.replicate 32 7]⟩
    let b := { a with issuer := 4, units := [Vector.replicate 32 8] }
    let c := { a with issuer := 5 }
    let ledger : Ledger := ⟨fun _ => some 49, [⟨1, 49, [(2, 10)]⟩]⟩
    let jobs := fun xs => (settle ledger { v with head := 49, owed := xs }).owed
    (∀ unit, unit ∈ (jobs [paid, a, b]).flatMap Closure.units ↔
      unit ∈ (jobs [paid, b, c]).flatMap Closure.units) ∧
    (jobs [paid, a, b]).head? = some a ∧ (jobs [paid, b, c]).head? = some b := by
  refine ⟨?_, rfl, rfl⟩
  intro unit
  change unit ∈ [Vector.replicate 32 7, Vector.replicate 32 8] ↔
    unit ∈ [Vector.replicate 32 8, Vector.replicate 32 7]
  simp [or_comm]

def recover (row : Nat → R) (decode : R → Option (Retained.Tx A)) :=
  resume decode emptyLedger (issue row (frozen row decode))

theorem interrupted (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    let v := frozen row decode
    let digest := commit (topOf v)
    let pending := NativePublication.record row digest .unknownLanded
    lookupAt row v .beforePut = none ∧
    lookupAt row v .unknownMissing = some (objectAt row v) ∧
    lookupAt row v .unknownLanded = some (objectAt row v) ∧
    (pending.localRoots 3).protects digest ∧
    ¬ NativePublication.forkable (pending.localRoots 3) digest ∧
    ¬ NativePublication.publicationGate pending := by
  let digest := commit (topOf (frozen row decode))
  have branch := (NativePublication.interruptions row digest).2.2.2.1 .unknownLanded (by simp)
  exact ⟨rfl,rfl,rfl,branch.2⟩

/-- Consistency of a jointly issued object and register. This does not
    identify the writer image. The served history uses only frozen. -/
theorem promoted (row : Nat → R) (v : View R A) (frontier : v.head = 43) :
    Checked (issue row v) (objectAt row v) (topOf v) := by
  have check : (objectAt row v).stored.Checked (policy ⟨1,2,3,40⟩ (NativeHistory.root row).chain) :=
    ⟨Nat.le_refl _, Nat.zero_le _, rfl, rfl, rfl, rfl⟩
  refine ⟨⟨check, ?_, rfl, check, True.intro, rfl, rfl, rfl, rfl, rfl⟩,
    rfl, rfl, rfl, frontier, rfl, rfl, NativePublication.won row (commit (topOf v))⟩
  intro h
  cases h

theorem reopened (row : Nat → R) (v : View R A) (frontier : v.head = 43) :
    reopen (issue row v) = some (v, files) := by
  change checkPages (issue row v) (objectAt row v) (topOf v) v.material v.rows = _
  unfold checkPages
  have ok : Checked (issue row v) (objectAt row v) (topOf v) ∧
      commit v.material = (topOf v).data ∧ commit v.rows = (topOf v).retry :=
    ⟨promoted row v frontier, rfl, rfl⟩
  rw [ite_eq_left ok] <;> rfl

theorem maintenance (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    let v := frozen row decode
    let history := recordAt row ((NativeHistory.frames.drop 3).take 8)
    admitted ⟨1,2,3,40⟩ decode (v, files) history.unzip.1 history.unzip.2 = true ∧
    extend decode v history = { v with head := 51 } := by
  let v := frozen row decode
  refine ⟨rfl, ?_⟩
  change View.mk (v.material ++ []) v.rows 51 v.lastTx v.owed = _
  rw [List.append_nil]

private theorem suffix_bound (row : Nat → R) :
    (RetirementA.suffix row).foldl NativeHistory.link (NativeHistory.root row).chain =
      (NativeHistory.batch13 row).chain := by
  rw [RetirementA.suffix_eq]
  exact NativeHistory.suffix_chain row

theorem recovered (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode) :
    recover row decode = some (reached row decode) := by
  let past := recordAt row (NativeHistory.frames.take 3)
  let v := image 40 decode past []
  let s := issue row v
  have ok : admitted s.cut decode (v, files) s.frames s.records = true := by
    change admitted s.cut decode (v, files) s.frames (RetirementA.suffix row) = true
    rw [RetirementA.suffix_eq]
    obtain ⟨_,_,c,d,_,_,hc,hd,_,_,_,_,pc,tc,pd,td,_,x,hx⟩ := h
    let f : Frame := ⟨2,12,52,.terminal,43,120,51,200,13⟩
    let g : Frame := ⟨2,13,53,.sibling,52,200,52,220,13⟩
    change (decisionOK decode f (row 12) && (decisionOK decode g (row 13) && true)) = true
    simp only [decisionOK, hc, hd, pc, tc, pd, td, hx, f, g] <;> rfl
  have split : past ++ s.frames.zip s.records = recordAt row (NativeHistory.frames.take 13) := by
    change past ++ s.frames.zip (RetirementA.suffix row) = _
    rw [RetirementA.suffix_eq] <;> rfl
  have eq := decompose decode emptyLedger s past [] files (reopened row v rfl) (suffix_bound row) ok
  rw [split] at eq
  exact eq

/-- X-1 fixes the owner decoder before considering any substitute image.
    The historical derivation reads the applied control. Only the resulting
    register is carried into the post-retirement reader. -/
theorem bound_restart (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode)
    (decodeRoot : R → Option (Nat × Nat × Commitment (Top R A)))
    (names : NativePublication.Names row (catalogDigest row decode) decodeRoot) :
    NativePublication.fromRecord row decodeRoot = some (issue row (frozen row decode)).register ∧
    (NativePublication.fromRecord row decodeRoot).bind Register.winner = some (catalogDigest row decode) ∧
    recover row decode = some (reached row decode) := by
  obtain ⟨source, winner⟩ := NativePublication.bound row (catalogDigest row decode) decodeRoot names
  refine ⟨source, ?_, recovered row decode h⟩
  rw [source, Option.bind_some] <;> exact winner

theorem observations (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode)
    (q : Retained.Query) (duration : Nat) (available caughtUp : Bool) :
    (recover row decode).map (fun v =>
      (v.material, v.head, v.lastTx, v.owed, v.rows.observe q duration available caughtUp)) =
    some ([(42, row 2), (52, row 12)], 53, (53, 220), [],
      Retained.observe (Retained.project (transactions decode [row 2,row 3,row 12,row 13]))
        q duration available caughtUp) := by
  rw [recovered row decode h, ← observe_directory _ (coherent
    (transactions decode [row 2,row 3,row 12,row 13])) q duration available caughtUp] <;> rfl

/-! The second takeover leaves just the sibling's batch and receipt dirty.
    Earlier file work belongs to the protected image, not the new cut. -/

def AlternateValid (row : Nat → R) (decode : R → Option (Retained.Tx A)) : Prop :=
  ∃ a b c d, decode (row 2) = some a ∧ decode (row 4) = some b ∧
    decode (row 16) = some c ∧ decode (row 17) = some d ∧
    a.pos = 42 ∧ a.time = 100 ∧ b.pos = 44 ∧ b.time = 120 ∧
    c.pos = 56 ∧ c.time = 200 ∧ d.pos = 57 ∧ d.time = 220 ∧
    (∃ x, a.decision = .applied x) ∧ (∃ y, c.decision = .applied y)

def alternateImage (row : Nat → R) (decode : R → Option (Retained.Tx A)) (n : Nat) :=
  image 40 decode (recordAt row (NativeHistory.alternate.take n)) []

def alternateReached (row : Nat → R) (decode : R → Option (Retained.Tx A)) :=
  alternateImage row decode 17

def priorDigest (row : Nat → R) (decode : R → Option (Retained.Tx A)) :=
  let tables := Schedule.files ((NativeHistory.alternate.take 2).flatMap fun f =>
    Schedule.predecessorChanges f.kind)
  commit (catalogOf tables (alternateImage row decode 2))

def alternateFiles :=
  Schedule.files (((NativeHistory.alternate.take 11).drop 2).flatMap fun f =>
    Schedule.predecessorChanges f.kind)

def alternateTop (row : Nat → R) (decode : R → Option (Retained.Tx A)) :=
  catalogOf alternateFiles (alternateImage row decode 11)

def alternateDigest (row : Nat → R) (decode : R → Option (Retained.Tx A)) :=
  commit (alternateTop row decode)

def alternateIssue (row : Nat → R) (decode : R → Option (Retained.Tx A)) : Survives R A :=
  let v := alternateImage row decode 11
  let cp := NativeHistory.Alt.root row
  let prior := priorDigest row decode
  let digest := alternateDigest row decode
  let request : RootWitness Nat (Token R A) :=
    ⟨⟨1, cp.through, .chain cp.chain, hashObject ⟨cp.through, v.head, digest, v.owed⟩, 0⟩, .sealed 2, 0⟩
  ⟨⟨2,3,11,40⟩, cp.chain, (NativeHistory.Alt.batch17 row).chain, request,
    (NativePublication.alternateReplay row prior digest).map (fetched 2 cp.chain v),
    NativePublication.alternateRegister row prior digest, some (alternateTop row decode),
    some v.material, some v.rows, (NativeHistory.alternate.drop 11).take 6,
    RetirementA.alternateSuffix row⟩

def alternate (row : Nat → R) (decode : R → Option (Retained.Tx A)) (ledger : Ledger) :=
  resume decode ledger (alternateIssue row decode)

theorem alternate_reopened (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    reopen (alternateIssue row decode) = some (alternateImage row decode 11, alternateFiles) := by
  let s := alternateIssue row decode
  let v := alternateImage row decode 11
  let top := alternateTop row decode
  let l := fetched 2 s.boundary v (11, commit top)
  have check : l.stored.Checked (policy s.cut s.boundary) :=
    ⟨Nat.le_refl _, Nat.zero_le _, rfl, rfl, rfl, rfl⟩
  have ok : Checked s l top ∧ commit v.material = top.data ∧ commit v.rows = top.retry := by
    refine ⟨⟨⟨check, ?_, rfl, check, True.intro, rfl, rfl, rfl, rfl, rfl⟩,
      rfl, rfl, rfl, rfl, rfl, rfl, NativePublication.alternateWon row (priorDigest row decode)
        (commit top)⟩, rfl, rfl⟩
    intro h
    cases h
  change checkPages s l top v.material v.rows = _
  unfold checkPages
  rw [ite_eq_left ok] <;> rfl

theorem alternate_recovered (row : Nat → R) (decode : R → Option (Retained.Tx A))
    (h : AlternateValid row decode) (ledger : Ledger) :
    alternate row decode ledger = some (alternateReached row decode) := by
  let s := alternateIssue row decode
  let past := recordAt row (NativeHistory.alternate.take 11)
  let v := alternateImage row decode 11
  have chain : s.records.foldl NativeHistory.link s.boundary = s.tip := by
    change (RetirementA.alternateSuffix row).foldl NativeHistory.link s.boundary = s.tip
    rw [RetirementA.alternateSuffix_eq]
    exact NativeHistory.Alt.suffix_chain row
  have ok : admitted s.cut decode (v, alternateFiles) s.frames s.records = true := by
    change admitted s.cut decode (v, alternateFiles) s.frames (RetirementA.alternateSuffix row) = true
    rw [RetirementA.alternateSuffix_eq]
    obtain ⟨_,_,c,d,_,_,hc,hd,_,_,_,_,pc,tc,pd,td,_,x,hx⟩ := h
    let f : Frame := ⟨3,16,56,.terminal,44,120,55,200,16⟩
    let g : Frame := ⟨3,17,57,.sibling,56,200,56,220,17⟩
    change (decisionOK decode f (row 16) && (decisionOK decode g (row 17) && true)) = true
    simp only [decisionOK, hc, hd, pc, tc, pd, td, hx, f, g] <;> rfl
  have split : past ++ s.frames.zip s.records = recordAt row (NativeHistory.alternate.take 17) := by
    change past ++ s.frames.zip (RetirementA.alternateSuffix row) = _
    rw [RetirementA.alternateSuffix_eq] <;> rfl
  have eq := decompose decode ledger s past [] alternateFiles (alternate_reopened row decode) chain ok
  rw [split] at eq
  exact eq

theorem alternate_bound_restart (row : Nat → R) (decode : R → Option (Retained.Tx A))
    (h : AlternateValid row decode) (ledger : Ledger)
    (decodeRoot : R → Option (Nat × Nat × Commitment (Top R A)))
    (names : NativePublication.AlternateNames row (priorDigest row decode)
      (alternateDigest row decode) decodeRoot) :
    NativePublication.alternateFromRecord row decodeRoot = some (alternateIssue row decode).register ∧
    (NativePublication.alternateFromRecord row decodeRoot).bind Register.winner =
      some (alternateDigest row decode) ∧
    alternate row decode ledger = some (alternateReached row decode) := by
  obtain ⟨source, winner⟩ := NativePublication.alternateBound row (priorDigest row decode)
    (alternateDigest row decode) decodeRoot names
  refine ⟨source, ?_, alternate_recovered row decode h ledger⟩
  rw [source, Option.bind_some] <;> exact winner

theorem alternate_joint (row : Nat → R) (decode : R → Option (Retained.Tx A))
    (h : AlternateValid row decode) (ledger : Ledger)
    (header : R → Option Frame)
    (faithful : (RetirementA.alternateSuffix row).mapM header =
      some ((NativeHistory.alternate.drop 11).take 6)) :
    let s := alternateIssue row decode
    (NativeHistory.Alt.root row).Verified NativeHistory.link NativeHistory.seed
      (NativeHistory.Alt.applied row) ∧
    (NativeHistory.Alt.restart row).keys 1 = .deleted ∧
    (NativeHistory.Alt.restart row).keys 2 = .deleted ∧
    (NativeHistory.Alt.restart row).dropped 1 = true ∧
    (NativeHistory.Alt.restart row).dropped 2 = true ∧
    s.frames.map (fun f => (NativeHistory.Alt.restart row).log f.segment f.lsn) = s.records ∧
    read header decode ledger { s with frames := [] } = some (alternateReached row decode) := by
  let s := alternateIssue row decode
  refine ⟨NativeHistory.Alt.verified_applied row, rfl, rfl, rfl, rfl, ?_, ?_⟩
  · exact (NativeHistory.Alt.scheduled row).2.2.2.2.trans (RetirementA.alternateSuffix_eq row).symm
  · change read header decode ledger s = _
    rw [read_eq header decode ledger s faithful]
    exact alternate_recovered row decode h ledger

/-- The packet extent is available at the live log before replay.
    Looking up a position uses the signed range even where the commit
    advertised by an overlapping send trails the previous packet. -/
def packetEnd {D : Type} (packets : List (_root_.Logkeeper.Ideal.BatchSeal D)) (f : Frame) :=
  (packets.find? fun p => Decidable.decide (p.previousLast < f.lsn ∧ f.lsn ≤ p.last)).map
    fun p => p.last

open _root_.Logkeeper.Ideal.Export in
theorem packet_ends (row : Nat → R) :
    let first := (NativeHistory.frames.drop 3).take 10
    let second := (NativeHistory.alternate.drop 11).take 6
    PacketRun NativeHistory.link NativeHistory.seed ((NativeHistory.restart row).log 2)
      3 13 (NativeHistory.livePackets row) ∧
    first.mapM (packetEnd (NativeHistory.livePackets row)) = some (first.map Frame.packetEnd) ∧
    PacketRun NativeHistory.link NativeHistory.seed ((NativeHistory.Alt.restart row).log 3)
      11 17 (NativeHistory.Alt.livePackets row) ∧
    second.mapM (packetEnd (NativeHistory.Alt.livePackets row)) = some (second.map Frame.packetEnd) :=
  ⟨NativeHistory.live_run row, rfl, NativeHistory.Alt.live_run row, rfl⟩

theorem alternate_observations (row : Nat → R) (decode : R → Option (Retained.Tx A))
    (h : AlternateValid row decode) (ledger : Ledger)
    (q : Retained.Query) (duration : Nat) (available caughtUp : Bool) :
    (alternate row decode ledger).map (fun v =>
      (v.material, v.head, v.lastTx, v.owed, v.rows.observe q duration available caughtUp)) =
    some ([(42, row 2), (56, row 16)], 57, (57, 220), [],
      Retained.observe (Retained.project (transactions decode [row 2,row 4,row 16,row 17]))
        q duration available caughtUp) := by
  rw [alternate_recovered row decode h ledger, ← observe_directory _ (coherent
    (transactions decode [row 2,row 4,row 16,row 17])) q duration available caughtUp] <;> rfl

/-- Every body has one physical opening at its own position. X-1 is the
    correspondence between the owner's encoding and these frame fields. -/
theorem aligned (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    let s := issue row (frozen row decode)
    (s.frames.map some).zip s.records =
      [4,5,6,7,8,9,10,11,12,13].map fun p =>
        (NativeHistory.atLsn p, (NativeHistory.restart row).log 2 p) := by
  change (((NativeHistory.frames.drop 3).take 10).map some).zip (RetirementA.suffix row) = _
  rw [RetirementA.suffix_eq] <;> rfl

/-- The envelope verifier is specialized to the fence installed at this
    boundary. The history witness stays outside the reader argument. -/
theorem joint (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode) :
    let v := frozen row decode
    let s := issue row v
    (NativeHistory.root row).Verified NativeHistory.link NativeHistory.seed (NativeHistory.published row) ∧
    (NativeHistory.root row).evidence = .sealed 1 ∧
    s.boundary = (NativeHistory.root row).chain ∧
    Checked s (objectAt row v) (topOf v) ∧
    (NativeHistory.restart row).keys 1 = .deleted ∧
    (NativeHistory.restart row).dropped 1 = true ∧
    s.frames.map (fun f => (NativeHistory.restart row).log f.segment f.lsn) = s.records ∧
    s.records.foldl NativeHistory.link s.boundary = s.tip ∧
    resume decode emptyLedger s = some (uninterrupted row decode 13) ∧
    (recover row decode).map View.material = some [(42,row 2),(52,row 12)] := by
  refine ⟨NativeHistory.verified row, rfl, rfl, promoted row (frozen row decode) rfl, rfl, rfl, ?_,
    suffix_bound row, recovered row decode h, ?_⟩
  · exact (NativeHistory.scheduled row).2.2.2.2.trans (RetirementA.suffix_eq row).symm
  · rw [recovered row decode h] <;> rfl

/-- Projection of the two funded writes only. A permitted historical read
    also needs a retained lower bound and a cut reached by this reader. -/
def changesThrough (v : View R A) (floor requested : Nat) (permitted : Bool) :=
  if permitted = true ∧ 40 ≤ requested ∧ floor ≤ requested ∧ requested ≤ v.head then
    some (v.material.filter fun entry => decide (entry.1 ≤ requested))
  else none

theorem history_bounds (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode) :
    let read := fun floor cut grant =>
      (recover row decode).bind fun v => changesThrough v floor cut grant
    read 40 43 true = some [(42,row 2)] ∧
    read 40 52 true = some [(42,row 2),(52,row 12)] ∧
    read 44 43 true = none ∧ read 40 54 true = none ∧ read 40 53 false = none := by
  dsimp only
  rw [recovered row decode h]
  exact ⟨rfl,rfl,rfl,rfl,rfl⟩

theorem missing_pages (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    let s := issue row (frozen row decode)
    resume decode emptyLedger { s with data := none } = none ∧
    resume decode emptyLedger { s with retry := none } = none ∧
    resume decode emptyLedger { s with catalog := none } = none ∧
    resume decode emptyLedger { s with lookup := none } = none :=
  ⟨rfl, rfl, rfl, rfl⟩

private theorem refused (decode : R → Option (Retained.Tx A)) (s : Survives R A)
    (l : Lookup R A) (top : Top R A) (data : List (Nat × R)) (retry : Directory A)
    (bad : ¬ (Checked s l top ∧ commit data = top.data ∧ commit retry = top.retry)) :
    resume decode emptyLedger { s with
      lookup := some l, catalog := some top,
      data := some data, retry := some retry } = none := by
  have no : reopen { s with
      lookup := some l, catalog := some top,
      data := some data, retry := some retry } = none := by
    change checkPages s l top data retry = none
    unfold checkPages
    exact ite_eq_right bad
  unfold resume
  rw [no, Option.bind_none]

theorem substitutions (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    let v := frozen row decode
    let s := issue row v
    let l := objectAt row v
    resume decode emptyLedger { s with data := some [] } = none ∧
    resume decode emptyLedger { s with catalog := some { topOf v with frontier := 44 } } = none ∧
    resume decode emptyLedger { s with lookup := some { l with loss := some [1,2] } } = none ∧
    resume decode emptyLedger { s with lookup := some { l with stored :=
      { l.stored with evidence := .sealed 2 } } } = none ∧
    resume decode emptyLedger { s with register := ⟨[commit (topOf v)], none, []⟩ } = none := by
  let v := frozen row decode
  let s := issue row v
  let l := objectAt row v
  refine ⟨refused decode s l (topOf v) [] v.rows ?_,
    refused decode s l { topOf v with frontier := 44 } v.material v.rows ?_,
    refused decode s { l with loss := some [1,2] } (topOf v) v.material v.rows ?_,
    refused decode s { l with stored := { l.stored with evidence := .sealed 2 } }
      (topOf v) v.material v.rows ?_,
    refused decode { s with register := ⟨[commit (topOf v)], none, []⟩ }
      l (topOf v) v.material v.rows ?_⟩
  · intro h
    have eq : ([] : List (Nat × R)) = [(42,row 2)] := congrArg Commitment.value h.2.1
    cases eq
  · intro h
    exact (by decide : (44 : Nat) ≠ 43) h.1.2.2.2.2.2.1
  · intro h
    have bad : some [1,2] = (none : Option (List Nat)) := h.1.2.1
    cases bad
  · intro h
    have bad : (_root_.Logkeeper.Ideal.Evidence.sealed (D := Token R A) 2) = .sealed 1 :=
      h.1.1.2.2.2.1.2.2.2.1
    cases bad
  · intro h
    have bad : none = some l.fetched.bytes.catalog := h.1.2.2.2.2.2.2.2
    cases bad

/-- Even self-consistent substitute pages at the same frontier and with the
    same receipts must match the fetched catalog commitment. -/
theorem rival_catalog (row : Nat → R) (decode : R → Option (Retained.Tx A))
    (other : List (Nat × R)) (different : other ≠ [(42,row 2)]) :
    let v := frozen row decode
    let s := issue row v
    resume decode emptyLedger { s with
      data := some other,
      catalog := some { topOf v with data := commit other } } = none := by
  let v := frozen row decode
  refine refused decode (issue row v) (objectAt row v) { topOf v with data := commit other }
    other v.rows ?_
  intro h
  apply different
  exact congrArg (fun c : Commitment (Top R A) => c.value.data.value) h.1.2.2.2.2.2.2.1

/-- Even replacing the request, object and pages together cannot replace
    the register produced by the same applied control under the same decoder. -/
theorem reissued (row : Nat → R) (decode : R → Option (Retained.Tx A))
    (decodeRoot : R → Option (Nat × Nat × Commitment (Top R A)))
    (names : NativePublication.Names row (catalogDigest row decode) decodeRoot)
    (other : View R A) (different : other.material ≠ [(42,row 2)]) :
    ¬ NativePublication.Names row (commit (topOf other)) decodeRoot ∧
    (NativePublication.fromRecord row decodeRoot).bind (fun register =>
      resume decode emptyLedger { issue row other with register }) = none := by
  have ne : commit (topOf other) ≠ catalogDigest row decode := by
    intro eq
    exact different (congrArg (fun c : Commitment (Top R A) => c.value.data.value) eq)
  have unique := NativePublication.only_catalog row (catalogDigest row decode) decodeRoot names
    (commit (topOf other)) ne
  obtain ⟨source, winner⟩ := NativePublication.bound row (catalogDigest row decode) decodeRoot names
  refine ⟨unique.1, ?_⟩
  rw [source, Option.bind_some]
  let s := { issue row other with register := NativePublication.register row (catalogDigest row decode) }
  refine refused decode s (objectAt row other) (topOf other) other.material other.rows ?_
  intro ok
  have selected : (NativePublication.register row (catalogDigest row decode)).winner =
      some (commit (topOf other)) := ok.1.2.2.2.2.2.2.2
  exact ne (Option.some.inj (selected.symm.trans winner))

theorem broken_predecessor (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    let s := issue row (frozen row decode)
    let bad : Frame := ⟨2,4,44,.boundary 3 43,42,120,43,120,4⟩
    resume decode emptyLedger { s with frames := bad :: s.frames.drop 1 } = none := by
  let v := frozen row decode
  let s := issue row v
  let bad : Frame := ⟨2,4,44,.boundary 3 43,42,120,43,120,4⟩
  let changed := { s with frames := bad :: s.frames.drop 1 }
  have opened : reopen changed = some (v, files) := reopened row v rfl
  have bound : changed.records.foldl NativeHistory.link changed.boundary = changed.tip :=
    suffix_bound row
  change resume decode emptyLedger changed = none
  unfold resume
  rw [opened, Option.bind_some, ite_eq_left bound]
  change replayTail s.cut decode emptyLedger (v, files) changed.frames (RetirementA.suffix row) = none
  rw [RetirementA.suffix_eq] <;> rfl

theorem wrong_chain (decode : R → Option (Retained.Tx A)) (ledger : Ledger)
    (s : Survives R A) (wrong : s.records.foldl NativeHistory.link s.boundary ≠ s.tip) :
    resume decode ledger s = none := by
  unfold resume
  cases reopen s with
  | none => rfl
  | some base => rw [Option.bind_some, ite_eq_right wrong]

theorem omitted_control (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    let s := issue row (frozen row decode)
    resume decode emptyLedger { s with records := s.records.drop 1 } = none := by
  let v := frozen row decode
  let s := issue row v
  let changed := { s with records := s.records.drop 1 }
  have opened : reopen changed = some (v, files) := reopened row v rfl
  change resume decode emptyLedger changed = none
  unfold resume
  rw [opened, Option.bind_some]
  split
  · change replayTail s.cut decode emptyLedger (v, files) s.frames ((RetirementA.suffix row).drop 1) = none
    rw [RetirementA.suffix_eq] <;> rfl
  · rfl

/-- The catalog does not carry inherited erases. The independently supplied
    request names the entire root object, including its obligations. -/
theorem checked_obligations (s : Survives R A) (l : Lookup R A) (top : Top R A)
    (ok : Checked s l top) (body : Object R A) (named : s.request.ref.root = hashObject body) :
    l.fetched.bytes.owed = body.owed := by
  obtain ⟨_, _, _, _, _, _, _, _, digest, same⟩ := ok.1
  have bound : hashObject l.fetched.bytes = hashObject body :=
    digest.trans ((congrArg (fun r : RootRef Nat (Token R A) => r.root) same).trans named)
  exact congrArg (fun c : Commitment (Object R A) => c.value.owed) (Token.object.inj bound)

/-- A replacement with a self-consistent stored witness and the same catalog
    still fails against the original request, before any ledger discharge. -/
theorem changed_obligations (row : Nat → R) (decode : R → Option (Retained.Tx A))
    (v : View R A) (other : List Closure) (different : other ≠ v.owed) :
    let alt := { v with owed := other }
    (issue row alt).register = (issue row v).register ∧
    resume decode emptyLedger { issue row v with lookup := some (objectAt row alt) } = none := by
  let alt := { v with owed := other }
  refine ⟨rfl, refused decode (issue row v) (objectAt row alt) (topOf v) v.material v.rows ?_⟩
  intro ok
  exact different (checked_obligations (issue row v) (objectAt row alt) (topOf v) ok.1
    ⟨3, v.head, commit (topOf v), v.owed⟩ rfl)

/-! The cache is a prior reader result. The promotion evidence below is
    compared before using that result. D denotes binding identities for
    root objects, full journal publications and authenticated prefix tips. -/
structure Opening (D : Type) where
  object : D
  publication : D
  through : Nat
  depth : Nat
  mask : Nat
  owed : List Closure

structure Prefix (D : Type) where
  opening : Opening D
  head : Nat
  epoch : Nat
  tip : D
  applied : List (Nat × D)

/-- At the opening itself only exact root reuse is possible. Cross-root
    reuse needs an actual journal record strictly beyond the cut. -/
def Reusable {D : Type} (cached : Prefix D) (won : Opening D)
    (through epoch : Nat) (tip : D) : Prop :=
  won.through ≤ cached.head ∧ cached.head ≤ through ∧ cached.epoch ≤ epoch ∧
  cached.opening.mask = won.mask ∧ cached.opening.depth = won.depth ∧
  (cached.head = won.through ∨ cached.tip = tip) ∧
  (cached.opening = won ∨
    (cached.opening.owed = [] ∧ won.owed = [] ∧
      ∃ atPos, (atPos, won.publication) ∈ cached.applied ∧ won.through < atPos ∧ atPos ≤ cached.head))

def promote (cached : Prefix (Token R A)) (won : Opening (Token R A))
    (through epoch : Nat) (tip target : NativeHistory.Digest R)
    (decode : R → Option (Retained.Tx A)) (ledger : Ledger)
    (prefixView : View R A) (delta : Tape R) : Option (View R A) :=
  if Reusable cached won through epoch (.chain tip) ∧
      (delta.map Prod.snd).foldl NativeHistory.link tip = target then
    some (settle ledger (extend decode prefixView delta))
  else none

theorem wrong_delta (cached : Prefix (Token R A)) (won : Opening (Token R A))
    (through epoch : Nat) (tip target : NativeHistory.Digest R)
    (decode : R → Option (Retained.Tx A)) (ledger : Ledger)
    (v : View R A) (delta : Tape R)
    (wrong : (delta.map Prod.snd).foldl NativeHistory.link tip ≠ target) :
    promote cached won through epoch tip target decode ledger v delta = none := by
  unfold promote
  exact ite_eq_right fun h => wrong h.2

private theorem zipped_records (frames : List Frame) (records : List R)
    (same : frames.length = records.length) :
    (frames.zip records).map Prod.snd = records := by
  induction frames generalizing records with
  | nil => cases records <;> simp_all
  | cons f fs ih =>
    cases records with
    | nil => simp at same
    | cons r rs =>
      change r :: (fs.zip rs).map Prod.snd = r :: rs
      rw [ih rs (Nat.succ.inj same)]

/-- X-1 and the won branch identify the already validated common prefix.
    This theorem consumes a cache built by replay up to that prefix. No
    replay of the cached portion occurs in promote. -/
theorem warm_eq_cold (cached : Prefix (Token R A)) (won : Opening (Token R A))
    (through epoch : Nat) (tip : NativeHistory.Digest R)
    (allowed : Reusable cached won through epoch (.chain tip))
    (decode : R → Option (Retained.Tx A)) (ledger : Ledger) (s : Survives R A)
    (past warm delta : Tape R) (owed : List Closure) (tables : List Table)
    (opened : reopen s = some (image s.cut.offset decode past owed, tables))
    (chain : s.records.foldl NativeHistory.link s.boundary = s.tip)
    (ok : admitted s.cut decode (image s.cut.offset decode past owed, tables) s.frames s.records = true)
    (split : s.frames.zip s.records = warm ++ delta)
    (bound : (warm.map Prod.snd).foldl NativeHistory.link s.boundary = tip)
    (sameCut : order s.cut.offset (past ++ warm) = cached.head + s.cut.offset)
    (selected : won.through = s.cut.through)
    (carried : won.owed = owed)
    (endCut : order s.cut.offset (past ++ warm ++ delta) = through + s.cut.offset) :
    promote cached won through epoch tip s.tip decode ledger
      (extend decode (image s.cut.offset decode past owed) warm) delta = resume decode ledger s ∧
    won.through ≤ cached.head ∧
    s.cut.through + s.cut.offset ≤ order s.cut.offset (past ++ warm) ∧
    order s.cut.offset (past ++ warm ++ delta) = through + s.cut.offset ∧
    cached.opening.owed = owed := by
  refine ⟨?_, allowed.1, ?_, endCut, ?_⟩
  · have length : s.frames.length = s.records.length := by
      unfold admitted at ok
      simpa using (Bool.and_eq_true_iff.mp ok).1
    have bodies := zipped_records s.frames s.records length
    rw [split, List.map_append] at bodies
    have tail : (delta.map Prod.snd).foldl NativeHistory.link tip = s.tip := by
      rw [← bound, ← Logkeeper.Fold.machine_checkpoint, bodies, chain]
    unfold promote
    rw [ite_eq_left (And.intro allowed tail), decompose decode ledger s past owed tables opened chain ok,
      split, extend_image, extend_image, List.append_assoc]
  · rw [sameCut, ← selected]
    exact Nat.add_le_add_right allowed.1 _
  · rw [← carried]
    rcases allowed.2.2.2.2.2.2 with same | changed
    · rw [same]
    · exact changed.1.trans changed.2.1.symm

/-- A permitted reuse carries the selected root's original obligations.
    Read the current member ledger at the reached cut in either case. -/
theorem warm_debt {cached : Prefix (Token R A)} {won : Opening (Token R A)}
    {through epoch : Nat} {tip target : NativeHistory.Digest R}
    (allowed : Reusable cached won through epoch (.chain tip))
    (decode : R → Option (Retained.Tx A)) (ledger : Ledger)
    (v : View R A) (delta : Tape R) (held : v.owed = cached.opening.owed)
    (bound : (delta.map Prod.snd).foldl NativeHistory.link tip = target) :
    (promote cached won through epoch tip target decode ledger v delta).map View.owed =
      some (outstanding 1 (order v.head delta) ledger won.owed) := by
  have same : cached.opening.owed = won.owed := by
    rcases allowed.2.2.2.2.2.2 with exactRoot | changed
    · rw [exactRoot]
    · exact changed.1.trans changed.2.1.symm
  unfold promote
  rw [ite_eq_left (And.intro allowed bound), ← same, ← held] <;> rfl

theorem reuse_limits (debt : Closure) :
    let opening : Opening Nat := ⟨1,2,2,0,0,[]⟩
    let won : Opening Nat := ⟨3,4,11,0,0,[]⟩
    let cached : Prefix Nat := ⟨opening,15,3,7,[(15,4)]⟩
    Reusable cached won 17 4 7 ∧
    Reusable { cached with opening := { opening with owed := [debt] } }
      { opening with owed := [debt] } 17 4 7 ∧
    ¬ Reusable cached { won with mask := 1 } 17 4 7 ∧
    ¬ Reusable cached { won with depth := 1 } 17 4 7 ∧
    ¬ Reusable cached { won with owed := [debt] } 17 4 7 ∧
    ¬ Reusable { cached with opening := { opening with owed := [debt] } } won 17 4 7 ∧
    ¬ Reusable cached won 17 4 8 ∧
    ¬ Reusable { cached with applied := [(11,4)] } won 17 4 7 ∧
    ¬ Reusable { cached with applied := [(15,5)] } won 17 4 7 := by
  simp [Reusable, Opening.mk.injEq, Prod.mk.injEq]

section Example

open Multi.Record.ExampleA (req issued effect)
open NativeHistory (atLsn alternateAt)

def keyed (r : Option Frame) : Option (Retained.Tx Nat) := do
  let f ← r
  match NativeHistory.Interpretation.item f with
  | .tx t _ => some t
  | .control .. => none

private theorem valid_example : Valid atLsn keyed :=
  ⟨issued 2 42 100 90, issued 3 43 120 90, issued 12 52 200 190, issued 13 53 220 190,
    rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,⟨42,rfl⟩,⟨52,rfl⟩⟩

/-- The terminal at 12 and its sibling at 13 belong to one packet.
Removing the sibling from both sides preserves the lengths and all prior
controls. Only the packet end prevents accepting the truncated replay. -/
theorem split_packet :
    let base := (frozen atLsn keyed, files)
    let frames := (NativeHistory.frames.drop 3).take 10
    let records := RetirementA.suffix atLsn
    admitted ⟨1,2,3,40⟩ keyed base frames records = true ∧
    admitted ⟨1,2,3,40⟩ keyed base (frames.take 9) (records.take 9) = false ∧
    admitted ⟨1,2,3,40⟩ keyed ({ base.1 with head := 44 }, files) frames records = false ∧
    admitted ⟨1,2,3,40⟩ keyed ({ base.1 with lastTx := (43, 119) }, files) frames records = false := by
  dsimp only
  rw [RetirementA.suffix_eq]
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- On the frame projection every replay header is obtained from the
    surviving records. The two retained payloads project the original
    operations. Point authentication remains a separate read. -/
theorem projected :
    let s := issue atLsn (frozen atLsn keyed)
    let prefixItems := NativeHistory.Interpretation.items.take 13
    Record.Valid NativeHistory.Interpretation.producer (Retained.project [])
      NativeHistory.Interpretation.items ∧
    s.records.mapM id = some s.frames ∧
    (recover atLsn keyed).map View.rows =
      some (directory (Retained.project (prefixItems.map Record.Item.events).flatten)) ∧
    (recover atLsn keyed).map (fun v =>
      let writes := v.material.filterMap fun entry => entry.2.map NativeHistory.Interpretation.item
      (Record.writesAt (req 2).slot writes, Record.writesAt (req 12).slot writes)) =
        some ([effect 10, effect 20], [effect 11]) := by
  refine ⟨NativeHistory.Interpretation.valid, ?_, ?_, ?_⟩
  · exact Chosen.Primary.restart_frames atLsn id (fun _ => rfl)
  · rw [recovered atLsn keyed valid_example] <;> rfl
  · rw [recovered atLsn keyed valid_example] <;> rfl

theorem retries :
    let read := fun q available caughtUp =>
      (recover atLsn keyed).map fun v => v.rows.observe q 3600 available caughtUp
    read (.retry (req 2)) true true = some (.original 42 (.applied 42)) ∧
    read (.retry (req 12)) true true = some (.original 52 (.applied 52)) ∧
    read (.retry { req 2 with canonical := [9] }) true true = some .conflict ∧
    read (.retry (req 2)) false true = some .unavailable ∧
    read (.retry (req 12)) true false = some .behind ∧
    (recover atLsn keyed).map (fun v =>
      (v.rows.step (.restore 43 53)).observe (.retry (req 12)) 3600 true true) =
        some (.unverifiable 52) := by
  dsimp only
  rw [recovered atLsn keyed valid_example]
  exact ⟨rfl,rfl,rfl,rfl,rfl,rfl⟩

private theorem alternate_example : AlternateValid alternateAt keyed :=
  ⟨issued 2 42 100 90, issued 3 44 120 90, issued 12 56 200 190, issued 13 57 220 190,
    rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,⟨42,rfl⟩,⟨56,rfl⟩⟩

def firstRead := read id keyed emptyLedger { issue atLsn (frozen atLsn keyed) with frames := [] }
def secondRead := read id keyed emptyLedger { alternateIssue alternateAt keyed with frames := [] }

theorem both_readers :
    firstRead = some (reached atLsn keyed) ∧
    secondRead = some (alternateReached alternateAt keyed) := by
  constructor
  · change read id keyed emptyLedger (issue atLsn (frozen atLsn keyed)) = _
    refine (read_eq _ _ _ _ ?_).trans (recovered atLsn keyed valid_example)
    exact Chosen.Primary.restart_frames atLsn id (fun _ => rfl)
  · change read id keyed emptyLedger (alternateIssue alternateAt keyed) = _
    refine (read_eq _ _ _ _ ?_).trans (alternate_recovered alternateAt keyed alternate_example emptyLedger)
    exact Chosen.Alternate.restart_frames alternateAt id (fun _ => rfl)

/-- At the first interruption the new writer can read the stored image
    while the old segment is still available. The sibling landed during
    upload. Skipping the already installed files must not skip its receipt. -/
def interruptedBase (through : Nat) (lookup : Option (Nat × Commitment (Top R A)))
    (top : Top R A) (data : List (Nat × R)) (rows : Directory A) : Option (View R A × List Table) :=
  if lookup = some (through, commit top) ∧ top.data = commit data ∧ top.retry = commit rows then
    some (⟨data, rows, top.frontier, top.lastTx, []⟩, top.files)
  else none

theorem interleaved :
    let prior := priorDigest alternateAt keyed
    let tail := (NativeHistory.alternate.drop 2).take 9
    let records := tail.map fun f => (NativeHistory.Alt.published alternateAt).log 2 f.lsn
    let base := (alternateImage alternateAt keyed 2, files)
    interruptedBase 2 (NativePublication.interruptedReplay alternateAt prior)
      (catalogOf files base.1) base.1.material base.1.rows = some base ∧
    records.foldl NativeHistory.link (NativeHistory.Alt.firstRoot alternateAt).chain =
      (NativeHistory.Alt.batch11 alternateAt).chain ∧
    replayTail ⟨1,2,2,40⟩ keyed emptyLedger base tail records =
      some (alternateImage alternateAt keyed 11) ∧
    (alternateImage alternateAt keyed 11).lastTx = (44,120) ∧
    alternateFiles = [.batches, .receipts] ∧
    replayTail ⟨1,2,2,40⟩ keyed emptyLedger base (tail.take 8) (records.take 8) = none := by
  refine ⟨?_,rfl,?_,rfl,rfl,rfl⟩
  · unfold interruptedBase
    split
    · rfl
    · rename_i missing
      exact (missing ⟨rfl,rfl,rfl⟩).elim
  let past := recordAt alternateAt (NativeHistory.alternate.take 2)
  let tail := recordAt alternateAt ((NativeHistory.alternate.drop 2).take 9)
  change some (settle emptyLedger (extend keyed (image 40 keyed past []) tail)) = _
  rw [extend_image] <;> rfl

/-- On the second branch a follower stops at the applied publication
    before either split packet. It needs only 16 and 17 on resumption. -/
theorem alternate_warm :
    let s := alternateIssue alternateAt keyed
    let root : Opening (Token (Option Frame) Nat) :=
      ⟨s.request.ref.root, .chain s.boundary, s.cut.through, 0, s.request.ref.lastMasking, []⟩
    let tip := (NativeHistory.Alt.batch15 alternateAt).chain
    let cache : Prefix (Token (Option Frame) Nat) := ⟨root,15,3,.chain tip,[]⟩
    let warm := recordAt alternateAt ((NativeHistory.alternate.drop 11).take 4)
    let delta := recordAt alternateAt ((NativeHistory.alternate.drop 15).take 2)
    promote cache root 17 4 tip s.tip keyed emptyLedger
      (extend keyed (alternateImage alternateAt keyed 11) warm) delta = secondRead := by
  let s := alternateIssue alternateAt keyed
  let root : Opening (Token (Option Frame) Nat) :=
    ⟨s.request.ref.root, .chain s.boundary, s.cut.through, 0, s.request.ref.lastMasking, []⟩
  let tip := (NativeHistory.Alt.batch15 alternateAt).chain
  let cache : Prefix (Token (Option Frame) Nat) := ⟨root,15,3,.chain tip,[]⟩
  let past := recordAt alternateAt (NativeHistory.alternate.take 11)
  let warm := recordAt alternateAt ((NativeHistory.alternate.drop 11).take 4)
  let delta := recordAt alternateAt ((NativeHistory.alternate.drop 15).take 2)
  have allowed : Reusable cache root 17 4 (.chain tip) :=
    ⟨(by decide : 11 ≤ 15), (by decide : 15 ≤ 17), (by decide : 3 ≤ 4), rfl, rfl, .inr rfl, .inl rfl⟩
  have records : s.records = NativeHistory.Alt.suffix alternateAt :=
    RetirementA.alternateSuffix_eq alternateAt
  have chain : s.records.foldl NativeHistory.link s.boundary = s.tip := by
    rw [records]
    exact NativeHistory.Alt.suffix_chain alternateAt
  have ok : admitted s.cut keyed (image s.cut.offset keyed past [], alternateFiles)
      s.frames s.records = true := by rw [records] <;> rfl
  have split : s.frames.zip s.records = warm ++ delta := by rw [records] <;> rfl
  have result := (warm_eq_cold cache root 17 4 tip allowed keyed emptyLedger s past warm delta []
    alternateFiles (alternate_reopened alternateAt keyed) chain ok split rfl rfl rfl rfl rfl).1
  exact result.trans ((alternate_recovered alternateAt keyed alternate_example emptyLedger).trans
    both_readers.2.symm)

def selectedWrites (slot : Retained.Slot) (v : View (Option Frame) Nat) :=
  Record.writesAt slot (v.material.filterMap fun x => x.2.map NativeHistory.Interpretation.item)

/-- Every held slot agrees with the producer's accepted effects up to
    restart. The two later decisions are outside the reader's cut. -/
theorem by_slot (slot : Retained.Slot) :
    let expected := NativeHistory.Interpretation.selected slot
      (NativeHistory.Interpretation.order.take 4)
    firstRead.map (selectedWrites slot) = some expected ∧
    secondRead.map (selectedWrites slot) = some expected := by
  rw [both_readers.1, both_readers.2]
  let project := fun (version : Nat) => Record.writesAt slot
    ([.tx (issued 2 42 100 90) [effect 10,effect 20],
      .tx (issued 12 version 200 190) [effect 11]] : List (Record.Item Nat Nat Schedule.Kind))
  have ok (version : Nat) : project version = NativeHistory.Interpretation.selected slot
      (NativeHistory.Interpretation.order.take 4) := by
    by_cases first : (req 2).slot = slot <;> by_cases last : (req 12).slot = slot <;>
      simp [project, Record.writesAt, Record.operationsAt, issued,
        NativeHistory.Interpretation.selected, NativeHistory.Interpretation.order, first, last]
  exact ⟨congrArg some (ok 52), congrArg some (ok 56)⟩

def business (v : View (Option Frame) Nat) :=
  (selectedWrites (req 2).slot v, selectedWrites (req 12).slot v,
    [2,3,12,13].map fun k =>
      (v.rows.lookup (req k).slot).map fun e => (e.time, e.body.map Kept.fingerprint))

def response (v : View (Option Frame) Nat) :=
  (v.head, v.lastTx, v.material.map Prod.fst,
    [2,3,12,13].map fun k => v.rows.observe (.retry (req k)) 3600 true true)

/-- Compare the operation and scoped request projections. The local
    transaction positions and original answers deliberately remain visible. -/
theorem corresponding :
    Record.Valid NativeHistory.Interpretation.alternateProducer (Retained.project [])
      NativeHistory.Interpretation.alternateItems ∧
    firstRead.map business = secondRead.map business ∧
    secondRead.map business = some ([effect 10,effect 20], [effect 11],
      [some (100,some (req 2)), some (120,some (req 3)),
       some (200,some (req 12)), some (220,some (req 13))]) ∧
    firstRead.map response = some (53, (53,220), [42,52],
      [.original 42 (.applied 42), .original 43 (.applied 43),
       .original 52 (.applied 52), .original 53 (.applied 53)]) ∧
    secondRead.map response = some (57, (57,220), [42,56],
      [.original 42 (.applied 42), .original 44 (.applied 44),
       .original 56 (.applied 56), .original 57 (.applied 57)]) := by
  rw [both_readers.1, both_readers.2]
  let expected : List (Core.Op Nat) × List (Core.Op Nat) × List (Option (Core.Time × Option Retained.Request)) :=
    ([effect 10,effect 20], [effect 11],
      [some (100,some (req 2)), some (120,some (req 3)),
       some (200,some (req 12)), some (220,some (req 13))])
  have left : (some (reached atLsn keyed)).map business = some expected := rfl
  have right : (some (alternateReached alternateAt keyed)).map business = some expected := rfl
  exact ⟨NativeHistory.Interpretation.alternateValid, left.trans right.symm, right, rfl, rfl⟩

def later (v : View (Option Frame) Nat) (floor : Core.Time) (q : Retained.Query) :=
  (v.rows.step (.floor floor)).observe q 100 true true

theorem timed :
    firstRead.map (fun v => later v 299 (.retry (req 12))) = some (.original 52 (.applied 52)) ∧
    secondRead.map (fun v => later v 299 (.retry (req 12))) = some (.original 56 (.applied 56)) ∧
    firstRead.map (fun v => later v 300 (.retry (req 12))) = some .expired ∧
    secondRead.map (fun v => later v 300 (.retry (req 12))) = some .expired ∧
    secondRead.map (fun v => later v 300 (.status (req 12).slot)) = some (.original 56 (.applied 56)) ∧
    secondRead.map (fun v => later v 299 (.retry { req 12 with canonical := [9] })) = some .conflict ∧
    secondRead.bind (fun v => changesThrough v 40 52 true) = some [(42, alternateAt 2)] ∧
    secondRead.bind (fun v => changesThrough v 40 56 true) = some [(42, alternateAt 2),(56, alternateAt 16)] := by
  rw [both_readers.1, both_readers.2]
  exact ⟨rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl⟩

/-- Independently available evidence for the held decision. Only the
    public point supplies the proof. Only the protected read supplies a
    request or an answer. Missing evidence cannot be replaced by retry. -/
inductive Refusal where
  | stateUnavailable | missingOpening | wrongOpening | denied | masked

def disclose (answer : Option (View (Option Frame) Nat)) (slot : Retained.Slot)
    (point : Option RetirementA.PublicPoint) (expected : Nat) (allowed : Bool) :
    Except Refusal (Retained.Decision Nat) := do
  if !allowed then throw .denied
  let some v := answer | throw .stateUnavailable
  let some evidence := point | throw .missingOpening
  let some entry := v.rows.lookup slot | throw .stateUnavailable
  let some body := entry.body | throw .masked
  if evidence.opening.database != 1 || evidence.opening.commitment != expected ||
      evidence.opening.version != entry.pos || Int.ofNat evidence.opening.time != entry.time ||
      evidence.position + 40 != entry.pos then throw .wrongOpening
  return body.decision

theorem points (a b : Nat → RetirementA.PublicOpening)
    (ha : a 2 = ⟨1,42,100,101⟩) (hb : b 16 = ⟨1,56,200,201⟩) :
    let auth := (RetirementA.originalPoints a).head?.join
    let terminal := (RetirementA.alternatePoints b)[1]?.join
    disclose firstRead (req 2).slot auth 101 true = .ok (.applied 42) ∧
    disclose secondRead (req 12).slot terminal 201 true = .ok (.applied 56) ∧
    disclose secondRead (req 12).slot auth 101 true = .error .wrongOpening ∧
    disclose secondRead (req 12).slot none 201 true = .error .missingOpening ∧
    disclose secondRead (req 12).slot terminal 201 false = .error .denied ∧
    disclose (secondRead.map fun v => { v with rows := v.rows.step (.restore 51 57) })
      (req 12).slot terminal 201 true = .error .masked := by
  dsimp only
  rw [RetirementA.originalPoints_eq, RetirementA.alternatePoints_eq, both_readers.1, both_readers.2]
  rw [ha, hb]
  exact ⟨rfl,rfl,rfl,rfl,rfl,rfl⟩

theorem unavailable_state (point : RetirementA.PublicPoint) :
    let s := alternateIssue alternateAt keyed
    let ask := fun media => disclose (read id keyed emptyLedger media)
      (req 2).slot (some point) 101 true
    ask { s with data := none } = .error .stateUnavailable ∧
    ask { s with retry := none } = .error .stateUnavailable ∧
    ask { s with tip := .initial } = .error .stateUnavailable ∧
    ask { s with records := [none] } = .error .stateUnavailable := by
  let s := alternateIssue alternateAt keyed
  have ok : s.records.mapM id = some s.frames := by
    exact Chosen.Alternate.restart_frames alternateAt id (fun _ => rfl)
  have wrong : resume keyed emptyLedger { s with tip := .initial } = none := by
    apply wrong_chain
    change (RetirementA.alternateSuffix alternateAt).foldl NativeHistory.link s.boundary ≠ .initial
    rw [RetirementA.alternateSuffix_eq]
    intro bad
    cases bad
  dsimp only
  rw [read_eq id keyed emptyLedger { s with data := none } ok,
      read_eq id keyed emptyLedger { s with retry := none } ok,
      read_eq id keyed emptyLedger { s with tip := .initial } ok, wrong]
  exact ⟨rfl,rfl,rfl,rfl⟩

theorem missing_point (expected : Nat) :
    secondRead = some (alternateReached alternateAt keyed) ∧
    disclose secondRead (req 2).slot none expected true = .error .missingOpening := by
  rw [both_readers.2]
  exact ⟨rfl,rfl⟩

end Example

end

#print axioms admitted_predecessor
#print axioms replay_futures
#print axioms split_packet
#print axioms recovered
#print axioms bound_restart
#print axioms reissued
#print axioms observations
#print axioms changed_obligations
#print axioms alternate_bound_restart
#print axioms alternate_joint
#print axioms decompose
#print axioms joint
#print axioms projected
#print axioms points
#print axioms packet_ends
#print axioms by_slot
#print axioms corresponding
#print axioms alternate_warm
#print axioms interleaved
#print axioms unavailable_state

end RTDB.System.Multi.Restart

/-!
# The chosen histories are schedules

`NativeHistory`, `NativePublication` and `Restart` follow two chosen histories through Logkeeper's ideal system: the
primary one (`NativeHistory.frames`: import, two decisions, a successor writer's nonempty boundary, six files and its
root publication, four later decisions) and the alternate one (`NativeHistory.alternate`: a successor publication whose
reply is lost, a takeover that replaces it, later decisions). Each is one run of `RTDB.System.Multi.Schedule` under
`Schedule.fixed` (`NativeHistory.Writes.Primary`, `NativeHistory.Writes.Alternate`), so every `Schedule` law holds of
it, and the ideal-system evidence those modules carry is evidence about the same positions.

The native frames are not a second record placed against the run: they are the run's own record
(`Schedule.W.frames`, a view of the writer by `Schedule.recorderView`), shifted into the imported stream
(`Primary.embedding`, `Alternate.embedding`). Every native frame, the file publications and the dropped-sketch control
included, is the frame of one entry of the run, at the run's own position, and every entry of the run records one
frame. `evidence` binds the Logkeeper ideal system to every recorded position: the final ideal state is `Reachable`,
each position holds the record of its frame in the frame's segment, and the positions are `Committed`.

Phase 16's theorems keep their statements and proofs; this section adds the `Schedule` reading of them. Abstractions:
a successor writer (Logkeeper writers 2 and 3) is a `Schedule` claim of the image at its boundary's cut (X-1: equal
images are equal roots), all wall clocks are 0, and the takeover's opened image is the lost publication's replayed
image (`Alternate.taken_over`).
-/

namespace RTDB.System.Multi.Chosen

open Schedule (Entry Event Root W RS Frame fixed exec init verify replay opened)
open NativeHistory (link seed)

namespace Primary

open NativeHistory.Writes.Primary

theorem runs : Schedule.Reachable fixed live :=
  ⟨oldEvents ++ liveEvents false,
    _root_.Logkeeper.Fold.machine_checkpoint (Schedule.step fixed) init oldEvents (liveEvents false)⟩

/-- The native frames are the run's record, placed in the stream imported at 40, one at each position, and the record
    is what replaying the successor's log from its opening recomputes (`Schedule.frames_fold`): the predecessor's
    frames are the opening's, recomputed in turn from the predecessor's log. -/
theorem embedding :
    NativeHistory.frames = live.frames.map (Frame.shift 40) ∧
      live.frames = ((_root_.Logkeeper.Fold.machine Schedule.Recorder.record).run live.log live.base).frames ∧
      live.base.frames = old.frames ∧
      old.frames = ((_root_.Logkeeper.Fold.machine Schedule.Recorder.record).run old.log old.base).frames ∧
      live.frames.map Frame.lsn = List.range' 1 15 ∧
      live.base.rs = opened opening 0 true ∧ old.base = init.base :=
  ⟨rfl, Schedule.frames_fold (fx := fixed) rfl runs, rfl, Schedule.frames_fold (fx := fixed) rfl ⟨oldEvents, rfl⟩, rfl, rfl, rfl⟩

/-- The published root covers 3, the position its native `rootPublish` frame covers. -/
theorem covers :
    live.retained = [opening] ∧ opening.through = 3 ∧
      (NativeHistory.atLsn 11).map Frame.kind = some (.rootPublish 3 43) :=
  ⟨rfl, rfl, rfl⟩

/-- Logkeeper ideal-system evidence at every recorded position: the final state is reachable, every position holds
    its frame's record in the frame's segment, and the run is committed through its last position. -/
theorem evidence {R : Type} (row : Nat → R) :
    _root_.Logkeeper.Ideal.Reachable link seed (NativeHistory.finalState row) ∧
      NativeHistory.frames.map (fun f => (NativeHistory.finalState row).log f.segment f.lsn) =
        (List.range' 1 15).map row ∧
      _root_.Logkeeper.Ideal.Committed (NativeHistory.published row) 2 11 ∧
      _root_.Logkeeper.Ideal.Committed (NativeHistory.finalState row) 2 15 :=
  ⟨(NativeHistory.extension row).reachable (NativeHistory.reachable row), rfl,
    NativeHistory.published_committed row, (NativeHistory.dispatch row).2.1⟩

/-- `Schedule.replay_total` and `Schedule.opens_with_boundary` at both incarnations of the primary history. -/
theorem replays :
    replay verify old.base.rs old.log = some old.rs ∧ replay verify live.base.rs live.log = some live.rs ∧
      Schedule.opens live.base.rs.owed live.log = true :=
  ⟨Schedule.replay_total ⟨oldEvents, rfl⟩, Schedule.replay_total runs, Schedule.opens_with_boundary runs⟩

/-- `NativePublication.won` at the `Schedule` level: the promoted root is registered, and no basis candidate is
    withheld or unregistered. -/
theorem published :
    opening ∈ live.register ∧ live.withheld = [] ∧
      ∀ x, x ∈ Schedule.Candidates live → x ∈ live.register :=
  ⟨(by decide), rfl, fun x hx => Schedule.basis_published runs hx (by
    have empty : live.withheld = [] := rfl
    simp [empty])⟩

/-- `Restart.reopened` at the `Schedule` level: a reader opening the published root at the same clock replays the
    successor's log to the successor's own fold. -/
theorem reopened : replay verify (opened opening 0 false) live.log = some live.rs :=
  rfl

end Primary

namespace Alternate

open NativeHistory.Writes.Alternate

theorem runs : Schedule.Reachable fixed live := by
  refine ⟨firstEvents ++ middleEvents ++ liveEvents, ?_⟩
  unfold live lost first Schedule.exec
  simp only [_root_.Logkeeper.Fold.machine_run]
  exact _root_.Logkeeper.Fold.machine_checkpoint_three (Schedule.step fixed) init firstEvents middleEvents liveEvents

/-- The native frames are the run's record, through the lost publication and the takeover's two owed files, and each
    incarnation's record is what replaying its log from its opening recomputes (`Schedule.frames_fold`). -/
theorem embedding :
    NativeHistory.alternate = live.frames.map (Frame.shift 40) ∧
      live.frames = ((_root_.Logkeeper.Fold.machine Schedule.Recorder.record).run live.log live.base).frames ∧
      live.base.frames = lost.frames ∧
      lost.frames = ((_root_.Logkeeper.Fold.machine Schedule.Recorder.record).run lost.log lost.base).frames ∧
      lost.base.frames = first.frames ∧
      first.frames = ((_root_.Logkeeper.Fold.machine Schedule.Recorder.record).run first.log first.base).frames ∧
      live.frames.map Frame.lsn = List.range' 1 19 ∧
      lost.base.rs = opened middle 0 true ∧ live.base.rs = opened taken 0 true :=
  ⟨rfl, Schedule.frames_fold (fx := fixed) rfl runs, rfl, Schedule.frames_fold (fx := fixed) rfl lost_runs, rfl,
    Schedule.frames_fold (fx := fixed) rfl ⟨firstEvents, rfl⟩, rfl, rfl, rfl⟩

/-- Both roots cover the positions their native `rootPublish` frames cover: 2, and the lost publication at 11. -/
theorem covers :
    live.retained = [middle, taken] ∧ middle.through = 2 ∧ taken.through = 11 ∧
      (NativeHistory.alternateAt 11).map Frame.kind = some (.rootPublish 2 42) ∧
      (NativeHistory.alternateAt 15).map Frame.kind = some (.rootPublish 11 51) :=
  ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- Logkeeper evidence: the lost publication at 11 was committed (so it is `.lost`, not `.fault`), the takeover's
    replacement at 15 and the run through 19 are committed, every recorded position holds its frame's record, and
    the final state is reachable. -/
theorem evidence {R : Type} (row : Nat → R) :
    _root_.Logkeeper.Ideal.Reachable link seed (NativeHistory.Alt.finalState row) ∧
      NativeHistory.alternate.map (fun f => (NativeHistory.Alt.finalState row).log f.segment f.lsn) =
        (List.range' 1 19).map row ∧
      _root_.Logkeeper.Ideal.Committed (NativeHistory.Alt.published row) 2 11 ∧
      _root_.Logkeeper.Ideal.Committed (NativeHistory.Alt.applied row) 3 15 ∧
      _root_.Logkeeper.Ideal.Committed (NativeHistory.Alt.finalState row) 3 19 :=
  ⟨(NativeHistory.Alt.extension row).reachable (NativeHistory.Alt.reachable row), rfl,
    NativeHistory.Alt.published_committed row, NativeHistory.Alt.applied_committed row,
    (NativeHistory.Alt.dispatch row).2.1⟩

theorem replays :
    replay verify first.base.rs first.log = some first.rs ∧ replay verify lost.base.rs lost.log = some lost.rs ∧
      replay verify live.base.rs live.log = some live.rs ∧
      Schedule.opens lost.base.rs.owed lost.log = true ∧ Schedule.opens live.base.rs.owed live.log = true :=
  ⟨Schedule.replay_total ⟨firstEvents, rfl⟩, Schedule.replay_total lost_runs, Schedule.replay_total runs,
    Schedule.opens_with_boundary lost_runs, Schedule.opens_with_boundary runs⟩

/-- The lost reply leaves the first successor recovering with its retry armed, its publication landed. -/
theorem recovering :
    lost.phase = .recovering ∧ lost.armed = true ∧ lost.retained = [middle] ∧ lost.rs.stored = some middle :=
  ⟨rfl, Schedule.recovering_armed lost_runs rfl, rfl, rfl⟩

/-- `Restart.alternate_reopened` and `Restart.interleaved` at the `Schedule` level: replaying the first successor's
    log from the lost publication's root reaches the image the takeover opens. -/
theorem taken_over :
    (replay verify (opened middle 0 false) lost.log).map RS.current = some taken :=
  rfl

/-- The takeover records the image it opens, not the writer it replaces: opening the middle image, whose newest timed
    row is the authorization at 42, its boundary frame records 42, though the lost writer's own newest row is the
    sibling at 44; opening the replayed image it records 44. A recorder that carried the replaced writer's state across
    the takeover (the deleted private `NativeHistory.Writer`) records 44 for both. -/
theorem takeover_reads_the_image :
    lost.rs.stamp.row + 40 = 44 ∧
      (exec fixed lost [.claim middle 0, .boundaryCut]).frames.getLast?.map (fun f => (f.shift 40).priorRow) =
        some 42 ∧
      (exec fixed lost [.claim taken 0, .boundaryCut]).frames.getLast?.map (fun f => (f.shift 40).priorRow) =
        some 44 :=
  ⟨rfl, rfl, rfl⟩

/-- `NativePublication.takeover` at the `Schedule` level: the takeover withholds the lost publication's root with its
    own opening, promotion publishes only the replacement, and the lost root stays withheld, never registered. -/
theorem withheld :
    (exec fixed lost [.claim taken 0]).withheld = [taken, middle] ∧
      taken ∈ live.register ∧ middle ∉ live.register ∧ middle ∈ live.withheld ∧
      ∀ x, x ∈ Schedule.Candidates live → x ∈ live.register ∨ x ∈ live.withheld :=
  ⟨rfl, (by decide), (by decide), (by decide), fun _ hx => (Schedule.settled runs).withheld _ hx⟩

/-- `Restart.alternate_warm` at the `Schedule` level: a reader opening the replacement root replays the takeover's
    log to the takeover's own fold. -/
theorem reopened : replay verify (opened taken 0 false) live.log = some live.rs :=
  rfl

/-- The park branch's prefix: takeover, boundary cut at 12, the two owed files, the replacement root publication at
    15, promotion. -/
def promotedEvents : List Event :=
  ([.claim taken 0, .boundaryCut, .packet 2] : List Event) ++
    (Schedule.files (remaining.getD [])).map Event.file ++ ([.publish false, .promote taken] : List Event)

/-- `NativeHistory.Alt.cold` and `NativePublication.Park`: after the promotion the takeover parks, with or without
    the register's answer. -/
def parkEvents (registered : Bool) : List Event := promotedEvents ++ [.park registered]

def parked (registered : Bool) : W := exec fixed lost (parkEvents registered)

theorem parked_runs (registered : Bool) : Schedule.Reachable fixed (parked registered) := by
  have split (w : W) (before after : List Event) :
      exec fixed w (before ++ after) = exec fixed (exec fixed w before) after :=
    _root_.Logkeeper.Fold.machine_checkpoint (Schedule.step fixed) w before after
  obtain ⟨events, run⟩ := lost_runs
  have joined := split init events (parkEvents registered)
  rw [run] at joined
  unfold parked
  exact ⟨_, joined⟩

/-- The park branch is recorded. The park appends nothing (its head is past the position the takeover opened at, so
    it orders no beacon), so the run's record is exactly the native frames through the replacement root at 15, and
    the parked root is the image at the head, covering 15: the position the native cold seal names
    (`Alt.coldRoot`, `NativePublication.Park.identity`). Registration is its own step: a registered park registers
    the parked root, and a park stopped after the seal or the stored object leaves it unregistered
    (`NativePublication.Park.transition` `.sealed`, `.stored`). -/
theorem parked_placed {R : Type} (row : Nat → R) (registered : Bool) :
    (NativeHistory.alternate.filter fun f => decide (f.lsn ≤ 15)) =
        (parked registered).frames.map (Frame.shift 40) ∧
      (parked registered).log = (exec fixed lost promotedEvents).log ∧
      (parked registered).phase = .parked ∧
      (parked registered).parked = some (parked registered).rs.current ∧
      (parked registered).rs.current.through = 15 ∧
      (NativeHistory.Alt.coldRoot row).through = 15 ∧
      ((parked registered).rs.current ∈ (parked registered).register ↔ registered = true) := by
  cases registered <;> exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, by decide⟩

/-- `Schedule.replay_total` and the wake: the parked run replays, and a reader opening the parked root at the same
    clock replays nothing past it. -/
theorem parked_replays (registered : Bool) :
    replay verify (parked registered).base.rs (parked registered).log = some (parked registered).rs ∧
      Schedule.opens (parked registered).base.rs.owed (parked registered).log = true :=
  ⟨Schedule.replay_total (parked_runs registered), Schedule.opens_with_boundary (parked_runs registered)⟩

/-- Control: the park before placement (Phase 18's `Schedule.onPark`) published the head's root before parking. On
    this history that is a publication the native cold seal does not have: the run is one entry longer than the
    frames through 15, so it records a frame the native history does not have. The parked log is the boundary cut,
    the packet framing, the two owed files and the replacement publication. -/
theorem publishing_park_misplaced :
    let w := exec fixed lost promotedEvents
    ((w.lands fixed w.rs.current).parkOn w.rs.current true).log.length = (parked true).log.length + 1 ∧
      ((w.lands fixed w.rs.current).parkOn w.rs.current true).frames.length = (parked true).frames.length + 1 ∧
      (parked true).log.length = 5 := by
  decide

end Alternate

/-! ## A verified suffix drives the writer

A missing record must refuse reconstruction. Filtering a partial annotation
would move later entries into the gap. A frame need not identify a unique
writer event, so the expansion remains a candidate checked by the writer.
Packet and genesis annotations consume no physical position. -/

open Schedule (advance)
open _root_.Logkeeper.Ideal (Sys ChainInjective LostRec)

/-- The verified page determines the entire local interval, including
control records. No caller-supplied list of authenticated rows is needed. -/
theorem page_suffix {Wk R D X : Type} {H : D → R → D} {d0 : D}
    {s : Sys Nat Wk R X} (inj : ChainInjective H)
    (reached : _root_.Logkeeper.Ideal.Reachable H d0 s)
    (page : Log.Logkeeper.VerifiedPage H d0 s) :
    surviving s page.after (page.after + page.records.length) = page.records := by
  rw [surviving_eq]
  apply List.ext_getElem
  · simp
  · intro k _ inside
    rw [List.getElem_map, List.getElem_drop, List.getElem_range]
    exact (Log.Logkeeper.page_record_committed inj reached page k inside).1

/-- At every later observation either the original effective end was
lost or every covering suffix ending there drives the same checked
submission from the opening. The successful branch derives reachability,
the exact writer log, frame projection and replica replay. No successful
read, codec, opening or reply is manufactured after process loss. -/
theorem ideal_run_drives {Wk R D X : Type} {H : D → R → D} {d0 : D}
    {key : Wk → Nat} {states : Nat → Sys Nat Wk R X}
    (line : Log.Logkeeper.Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D)) (guardAt : Nat → Option Writer.Guard)
    {owner epoch p : Nat}
    (effective : ((line.prefixAt i).terminal inj route guardAt).effective owner epoch p) :
    ∃ S, (line.prefixAt i).tenure.ownerOf S = owner ∧
      (line.prefixAt i).tenure.epochOf S = epoch ∧
      ((∃ L : LostRec Nat R, (states j).lost S = some L ∧ L.through < p ∧
        (states j).frontier = L.through ∧
        ∀ z, ¬ ((line.prefixAt j).terminal inj route guardAt).ended z) ∨
       ∀ (page : Log.Logkeeper.VerifiedPage H d0 (states j)),
        page.after < p → page.after + page.records.length = p →
        ∀ (start result : W) (offset : Nat) (decode : R → Option Frame) (entries : List Entry),
        Schedule.Reachable fixed start →
        Schedule.reconstruct start page.after offset page.records decode entries = some result →
        ((states i).log S p, p) ∈ page.records.zipIdx (page.after + 1) ∧
        Schedule.Reachable fixed result ∧ result.log = entries ∧ result.base = start.base ∧
        replay verify start.base.rs entries = some result.rs ∧
        (surviving (states j) start.base.rs.lsn p).mapM decode =
          some ((result.frames.drop start.base.frames.length).map (Frame.shift offset))) := by
  obtain ⟨S, own, ep, outcome⟩ :=
    line.effective_survives_to_replay_page inj le route guardAt effective
  refine ⟨S, own, ep, ?_⟩
  rcases outcome with ⟨_, member⟩ | loss
  · right
    intro page lo last start result offset decode entries seated ok
    obtain ⟨reached, log, base, replica, origin, decoded, _⟩ :=
      Schedule.reconstructed seated ok
    refine ⟨member page lo (Nat.le_of_eq last.symm), reached, log, base, replica, ?_⟩
    rw [origin, ← last, page_suffix inj (line.prefixAt j).rooted.syncTrace.reachable page]
    exact decoded
  · exact Or.inl loss

/-- The same candidate succeeds on the original incarnation. Omitting
the publication, duplicating its successor or ending inside the packet
cannot be repaired by compacting the record list. -/
theorem noncontiguous_survivors :
    let rows := (NativeHistory.frames.drop 3).take 10
    let read := fun xs => Schedule.reconstruct Primary.claimed 3 40 xs some Primary.restartLog
    read rows = some (Primary.restartLog.foldl advance Primary.claimed) ∧
    read (rows.take 7 ++ rows.drop 8) = none ∧
    read (rows.take 7 ++ rows.drop 8 ++ rows.drop 9) = none ∧
    Schedule.reconstruct Primary.claimed 3 40 (rows.take 9) some
      (throughCut 12 Primary.claimed.base.rs Primary.restartLog) = none := by
  exact ⟨rfl, rfl, rfl, rfl⟩

end RTDB.System.Multi.Chosen

namespace RTDB.System.Multi.RecoveredImage

open _root_.Logkeeper.Ideal _root_.Logkeeper.Composition
open RTDB.Core.Resolve
open RTDB.Repr.Catalog
open RTDB.Writer.Outcome (Unsettled OrderCut afterSend unanswered_prefix)

variable {W B D X V A : Type} {H : D → B → D} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X}
  {line : Log.Logkeeper.Timeline H d0 key states} {src : Source B V A}
  {store : Store A D} {ref : RootRef Nat D} {m : Material}
  {i n j k : Nat} {xs ys : List (Chunk V A)}

/-- A failed installation has no directory answer. Pending includes an
occupied but masked key and a fingerprint conflict. Neither supplies a
recorded refusal stamp to the submitter. -/
theorem unanswered_inquiry (cut : OrderCut) (polled : cut ≠ .unpolled)
    (answer : Option (Retained.Observation A))
    (pending : ∀ p d, answer ≠ some (.original p d)) (later : List Unsettled) :
    (answer.map Retained.Observation.settlement).getD .pending = .pending ∧
    (cut.observation :: later).foldl afterSend .clean = .inDoubt := by
  refine ⟨?_, unanswered_prefix cut polled later⟩
  cases answer with
  | none => rfl
  | some observation =>
    cases observation with
    | original p d => exact False.elim (pending p d rfl)
    | _ => rfl

/-- The selected checkpoint has absorbed the request. Even if material
replay fails, no continuation of this ordered history grants that slot.
An actual retry answer takes its stamp from the opened directory. -/
theorem Suffix.interrupted_retry (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (request : Retained.Request) (duration : Nat) (available caughtUp : Bool)
    (tx : Retained.Tx A) (member : Retained.Event.tx tx ∈ events xs)
    (same : request.slot = tx.request.slot) :
    let opened := replay src read.view ys
    let answer := opened.map (fun p => p.2.observe (.retry request) duration available caughtUp)
    answer ≠ some .miss ∧
    (∀ p d, answer = some (.original p d) →
      request = tx.request ∧ p = tx.pos ∧ d = tx.decision ∧
      ((opened.bind fun image => image.2.lookup request.slot).map fun entry =>
        (entry.pos, entry.time)) = some (tx.pos, tx.time)) ∧
    ∀ (future : List (Retained.Event A)) (turn : Retained.Turn A) (next : Retained.Tx A),
      turn.request.slot = request.slot →
      Retained.judge (future.foldl Retained.step (Retained.project (events (xs ++ ys)))) turn ≠
        .append next := by
  obtain ⟨_, noMiss, origin⟩ := tail.absorbed pub binding read prior folded request duration
    available caughtUp tx member same
  have included : Retained.Event.tx tx ∈ events (xs ++ ys) := by
    rw [show events (xs ++ ys) = events xs ++ events ys by simp [events, List.flatten_append]]
    exact List.mem_append.mpr (.inl member)
  obtain ⟨body, held, _⟩ := absorbed_row _ (tail.run prior).journal.ordered tx included
  dsimp only
  refine ⟨noMiss, ?_, ?_⟩
  · intro p d hit
    obtain ⟨req, pos, decision⟩ := origin p d hit
    refine ⟨req, pos, decision, ?_⟩
    rw [(tail.installed pub binding read prior folded).2.1] at hit ⊢
    cases installed : materialize src (xs ++ ys) with
    | none => simp [installed] at hit
    | some _ => simp [directory, same, held, keep]
  · intro future turn next slot appended
    obtain ⟨_, _, req, _, _, _, _, _, fresh⟩ := Retained.judge_append _ _ _ appended
    have used := Retained.occupied_suffix (Retained.project (events (xs ++ ys))) tx.request.slot
      future (by simp [held])
    have vacant := fresh.1.2
    rw [← req, slot, same] at vacant
    cases row : (future.foldl Retained.step (Retained.project (events (xs ++ ys)))).rows tx.request.slot <;>
      simp [row] at used vacant

/-- A later successful order after cancellation has its own new occurrence.
An intervening writer may have occupied the key since an earlier miss, so
derive vacancy from the actual new order, never the previous inquiry. -/
theorem new_order_after_interruption (es : List (Retained.Event A))
    (legal : orderedEvents (Retained.project []) es)
    (turn : Retained.Turn A) (tx : Retained.Tx A)
    (made : Retained.judge (Retained.project es) turn = .append tx) :
    tx.request = turn.request ∧ turn.predecessor.pos < tx.pos ∧ tx.time = turn.assigned ∧
    (∀ old, Retained.Event.tx old ∈ es → tx.request.slot ≠ old.request.slot) ∧
    (∀ future : List (Retained.Event A), ¬ Retained.admissible
      (future.foldl Retained.step (Retained.step (Retained.project es) (.tx tx))) tx.request.slot) := by
  obtain ⟨_, _, req, _, stamp, _, _, _, fresh⟩ := Retained.judge_append _ _ _ made
  obtain ⟨_, _, _, _, _, afterHead⟩ := Retained.ordered_read _ _ _ made
  refine ⟨req.symm, afterHead, stamp.symm, ?_, fun future => Retained.not_fresh_again _ tx future fresh.1⟩
  intro old member same
  obtain ⟨body, found, _⟩ := absorbed_row es legal old member
  have vacant := fresh.1.2
  simp [same, found] at vacant

/-- At the serialized predecessor, the owner has reserved resources and
completed the route judgment. The sequencer supplies the actual position
and time. No append verdict or miss from a previous inquiry is supplied. -/
theorem granted_order (es : List (Retained.Event A))
    (legal : orderedEvents (Retained.project []) es)
    (turn : Retained.Turn A) (basis : StreamBasis) (p : Nat)
    (previous : Option Int) (floor : Int)
    (grant : RTDB.Writer.Sequencer.Grant) (decision : Retained.Decision A)
    (issued : RTDB.Writer.Sequencer.grantOne .aligned ⟨basis.offset⟩ .owner floor turn.grant p
      previous (RTDB.Writer.Sequencer.Request.observed floor false) = .ok grant)
    (timed : grant.time = .ok turn.assigned)
    (free : turn.pending.any (Retained.joins turn.request.slot) = false)
    (ready : turn.ready (Retained.project es) = true)
    (vacant : Retained.admissible (Retained.project es) turn.request.slot)
    (window : Retained.checkWindow (Retained.project es) turn = .valid)
    (route : turn.result = some decision) :
    let tx : Retained.Tx A := ⟨turn.request, turn.grant, turn.assigned, decision, turn.units, turn.sample⟩
    Retained.judge (Retained.project es) turn = .append tx ∧
    p + basis.offset = tx.pos ∧ grant.version = tx.pos ∧
    Core.History.Time.assign none previous (.observed floor) = .ok tx.time ∧ floor ≤ tx.time ∧
    (∀ old, Retained.Event.tx old ∈ es → tx.request.slot ≠ old.request.slot) ∧
    (∀ future : List (Retained.Event A), ¬ Retained.admissible
      (future.foldl Retained.step (Retained.step (Retained.project es) (.tx tx))) tx.request.slot) := by
  obtain ⟨aligned, version, _, stamp⟩ := RTDB.Writer.Sequencer.grantOne_ok issued
  have empty : (Retained.project es).rows turn.request.slot = none := by
    simpa using vacant.2
  have miss : Retained.observe (Retained.project es) (.retry turn.request)
      turn.retention true true = .miss := by
    simp [Retained.observe, Retained.Query.slot, vacant.1, empty]
  let tx : Retained.Tx A := ⟨turn.request, turn.grant, turn.assigned, decision, turn.units, turn.sample⟩
  have made : Retained.judge (Retained.project es) turn = .append tx := by
    simp [Retained.judge, free, ready, miss, window, route, tx]
  obtain ⟨_, _, _, unique, future⟩ := new_order_after_interruption es legal turn tx made
  have assigned := stamp.symm.trans timed
  exact ⟨made, RTDB.Writer.Sequencer.version_eq aligned, version, assigned,
    RTDB.Writer.Sequencer.observed_time_reaches_floor (observation := floor) (floor := floor)
      (previous := previous) (lead := none) assigned, unique, future⟩

/-- Single-packet burst. Physical observation fixes the sender and interval.
The decoder may fail. Only a matching applied occurrence yields a retry
answer, independently of whether the sender can still answer its waiter. -/
theorem packet_reply (line : Log.Logkeeper.Timeline H d0 key states)
    (inj : ChainInjective H) (le : i ≤ j)
    {M C : Type} {plainHash : _root_.Logkeeper.Plain.HashInput C D → D}
    {sealPayload : Nat → M → B} {authentic : W → Nat → BatchSeal D → Prop}
    {expected : AppendExpectationModel D} {inputs : List (_root_.Logkeeper.Plain.Input M C)}
    {batch : BatchSeal D} {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {clock : Nat → Int} {fact : Fact Nat}
    (collisionFree : ∀ a b, plainHash a = plainHash b → a = b)
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states i)
      (line.prefixAt i).tenure (line.prefixAt i).sync clock expected inputs batch links acks fact)
    (kept : (states j).lost expected.segment = none)
    {p : Nat} (lo : expected.atPos ≤ p) (hi : p ≤ expected.lastPos)
    (basis : StreamBasis) (decode : Nat → B → Option (Core.Framed V × Retained.Tx A))
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D)) (guardAt : Nat → Option RTDB.Writer.Guard)
    {claim : RTDB.Writer.Claim} (won : ((line.prefixAt j).terminal inj route guardAt).claimed claim)
    (applied : Nat) :
    let installed := claim.epoch
    let sender := (line.prefixAt i).tenure.epochOf expected.segment
    ∃ (group : RTDB.Writer.Outcome.Group) (h : p - expected.atPos < inputs.length),
      group.sender = sender ∧ group.basis + 1 = expected.atPos ∧ group.last = expected.lastPos ∧
      ((RTDB.Writer.Outcome.step group (RTDB.Writer.Outcome.begin group) (.committed installed applied)).2 = some .ack ↔
        installed = sender ∧ expected.lastPos ≤ applied) ∧
      (sender < installed → expected.lastPos ≤ claim.cover ∧
        (RTDB.Writer.Outcome.step group (RTDB.Writer.Outcome.begin group)
          (.committed installed applied)).2 ≠ some .ack) ∧
      appliedTx basis decode p (history (states j) p) =
        appliedTx basis decode p (sealPayload p (inputs[p - expected.atPos]'h).message) ∧
      ∀ frame tx, appliedTx basis decode p (history (states j) p) = some (frame, tx) →
        ∀ (prior : Retained.State A) (turn : Retained.Turn A) (duration : Nat),
          Retained.judge prior turn = .append tx →
          Retained.lapsed prior.floor tx.request.slot tx.time duration = false →
          basis.position tx.pos = some p ∧ turn.request = tx.request ∧
          turn.assigned = tx.time ∧ turn.sample = tx.admittedAt ∧
          Retained.observe (Retained.step prior (.tx tx)) (.retry turn.request)
            duration true true = .original tx.pos tx.decision := by
  have positive : 0 < expected.atPos := (ev.toOperationAckBinding expected.atPos (Nat.le_refl _) (Nat.le_trans lo hi)).pos_pos
  let group : RTDB.Writer.Outcome.Group := ⟨(line.prefixAt i).tenure.epochOf expected.segment,
    expected.atPos - 1, expected.lastPos, by omega⟩
  obtain ⟨h, same⟩ := observed_slot line inj le collisionFree ev kept lo hi basis decode
  refine ⟨group, h, rfl, by dsimp [group]; omega, rfl,
    RTDB.Writer.Outcome.installed_reply group claim.epoch applied, ?_, same, ?_⟩
  · intro later
    obtain ⟨bound, covered, _⟩ := line.packet_settlement inj le ev route guardAt won later
    refine ⟨Nat.le_trans (Nat.le_of_eq bound) covered, ?_⟩
    intro ack
    exact (Nat.ne_of_lt later) ((RTDB.Writer.Outcome.installed_reply group claim.epoch applied).mp ack).1.symm
  intro frame tx opened prior turn duration made live
  obtain ⟨_, _, req, _, stamp, _, _, sample, fresh⟩ := Retained.judge_append prior turn tx made
  obtain ⟨_, mapped, answer⟩ := applied_retry basis decode p _ frame tx opened prior duration fresh.1 live
  exact ⟨(basis.position_iff _ _).mpr mapped, req, stamp, sample, by rw [req]; exact answer⟩

theorem same_body_other_offset (basis : StreamBasis) (v p q : Nat)
    (first : basis.position v = some p) (different : p ≠ q) :
    basis.version q ≠ some v := by
  intro second
  exact different (Option.some.inj (first.symm.trans ((basis.position_iff q v).mpr second)))

private theorem opened_at {α β : Type} (f : α → Option β)
    {us : List α} {vs : List β} {u : α} {index : Nat}
    (read : us.mapM f = some vs) (slot : us[index]? = some u) :
    ∃ v, f u = some v ∧ vs[index]? = some v := by
  induction us generalizing vs index with
  | nil => simp at slot
  | cons a rest ih =>
    cases h : f a with
    | none => simp [List.mapM_cons, h] at read
    | some b =>
      cases more : rest.mapM f with
      | none => simp [List.mapM_cons, h, more] at read
      | some bs =>
        simp [List.mapM_cons, h, more] at read
        subst vs
        cases index with
        | zero =>
          have same : a = u := by simpa using slot
          subst u
          exact ⟨b, h, rfl⟩
        | succ k =>
          have tail : rest[k]? = some u := by simpa using slot
          simpa using ih (vs := bs) (index := k) more tail

/-- Select the opener of the installed Hot segment, including after a roll.
The historical claim set alone cannot identify the current tenure. -/
theorem hot_claim (line : Log.Logkeeper.Timeline H d0 key states) (inj : ChainInjective H)
    {stop current : Nat} (hot : (states stop).head = .hot current)
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D)) (guardAt : Nat → Option RTDB.Writer.Guard) :
    ∃ claim, ((line.prefixAt stop).terminal inj route guardAt).claimed claim ∧
      claim.epoch = (line.prefixAt stop).tenure.epochOf current := by
  have inv := reachable_inv inj (line.prefixAt stop).rooted.syncTrace.reachable
  have head := inv.head_ok
  unfold HeadOk at head
  rw [hot] at head
  obtain ⟨t, installed⟩ := head.1
  obtain ⟨first, birth, opens, won, _, _⟩ :=
    (line.prefixAt stop).tenure.segment_in_tenure current t installed
  obtain ⟨g, genesis⟩ := inv.inst_gen first birth won
  exact ⟨⟨(line.prefixAt stop).tenure.ownerOf first, (line.prefixAt stop).tenure.epochOf current,
    g.base - 1⟩, ⟨first, g, opens, rfl, genesis, rfl⟩, rfl⟩

/-- The installed tenure, including an in-place roll, fixes the fence.
An older append may still be effective at or below the opening cut. -/
theorem hot_fence (line : Log.Logkeeper.Timeline H d0 key states) (inj : ChainInjective H)
    {stop current : Nat} (hot : (states stop).head = .hot current)
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D))
    (guardAt : Nat → Option RTDB.Writer.Guard) :
    let log := (line.prefixAt stop).terminal inj route guardAt
    ∃ claim, log.claimed claim ∧ claim.epoch = (line.prefixAt stop).tenure.epochOf current ∧
      ∀ (attempt : RTDB.Writer.AppendAttempt) p,
        attempt.epoch < claim.epoch → log.appended attempt p → p ≤ claim.cover := by
  obtain ⟨claim, won, epoch⟩ := hot_claim line inj hot route guardAt
  refine ⟨claim, won, epoch, ?_⟩
  intro attempt p older applied
  let log := (line.prefixAt stop).terminal inj route guardAt
  exact (log.cover_bounds_earlier claim won attempt.owner attempt.epoch p older).2
    (log.appended_effective applied)

/-- Index the independently recovered prefix, even with no surviving sender
or acceptance replies. A control consumes its own position. A transaction
identifies the exact ordered input and the complete effect list. -/
theorem Run.retained_member (run : Run line src i n xs) (inj : ChainInjective H)
    {stop p : Nat} (seen : i ≤ stop)
    (retained : ∀ S L, (states stop).lost S = some L → n ≤ L.through)
    (positive : 0 < p) (covered : p ≤ n) :
    ∃ (frame : Core.Framed V) (item : Multi.Record.Item V A Command),
      openSlot src.basis src.openFrame (history (states stop) p, p) = some frame ∧
      frame.pos = p ∧ src.codec.read src.basis frame = some item ∧ xs.flatten[p - 1]? = some item ∧
      src.basis.position item.version = some p ∧
      ∀ tx ops, item = .tx tx ops →
        src.basis.position tx.pos = some p ∧ Multi.Record.writesAt tx.request.slot xs.flatten = ops ∧
        ∃ input, src.producer.input tx.pos = some input ∧ input.turn.request = tx.request ∧
          input.turn.sample = tx.admittedAt ∧ input.turn.assigned = tx.time ∧ input.selected = ops := by
  obtain ⟨frames, opened, parsed⟩ := run.retained_physical inj seen retained
  have slot : (historySlots (states stop) 0 n)[p - 1]? = some (history (states stop) p, p) := by
    have idx : p - 1 < (historySlots (states stop) 0 n).length := by
      simp only [historySlots, List.length_map, List.length_range', Nat.sub_zero]
      omega
    rw [List.getElem?_eq_getElem idx]
    simp [historySlots, List.getElem_range', show 1 + (p - 1) = p by omega]
  obtain ⟨frame, atSlot, found⟩ := opened_at _ opened slot
  obtain ⟨item, decoded, indexed⟩ := opened_at _ parsed found
  have inside := List.mem_of_getElem? indexed
  have pos : frame.pos = p := (openSlot_exact atSlot).1
  have mapped : src.basis.position item.version = some p := by
    apply (src.basis.position_iff _ _).mpr
    rw [← pos]
    cases item with
    | tx tx ops => exact (Multi.Record.transaction decoded).1
    | control version control =>
      cases h : src.basis.version frame.pos with
      | none => simp [Multi.Record.Codec.read, h] at decoded
      | some v =>
        have ok : src.codec.interpret v frame = some (.control version control) := by
          simpa [Multi.Record.Codec.read, h] using decoded
        unfold Multi.Record.Codec.interpret at ok
        split at ok
        all_goals try split at ok
        all_goals cases ok <;> rfl
  refine ⟨frame, item, atSlot, pos, decoded, indexed, mapped, ?_⟩
  intro tx ops eq
  subst item
  refine ⟨mapped, run.valid.writes inside, ?_⟩
  obtain ⟨front, back, split⟩ := List.append_of_mem inside
  have legal := run.valid
  rw [split] at legal
  obtain ⟨input, producer, _, _, made, sample, _, selected, _⟩ := Multi.Record.original legal
  obtain ⟨_, _, req, _, stamp, _⟩ := Retained.judge_append _ _ _ made
  exact ⟨input, producer, req, sample, stamp, selected⟩

theorem Run.physical_member (run : Run line src i n xs) (inj : ChainInjective H)
    {stop current p : Nat} (seen : i ≤ stop) (hot : (states stop).head = .hot current)
    (positive : 0 < p) (covered : p ≤ n) :
    ∃ (frame : Core.Framed V) (item : Multi.Record.Item V A Command),
      openSlot src.basis src.openFrame (history (states stop) p, p) = some frame ∧
      frame.pos = p ∧ src.codec.read src.basis frame = some item ∧ xs.flatten[p - 1]? = some item ∧
      src.basis.position item.version = some p ∧
      ∀ tx ops, item = .tx tx ops →
        src.basis.position tx.pos = some p ∧ Multi.Record.writesAt tx.request.slot xs.flatten = ops ∧
        ∃ input, src.producer.input tx.pos = some input ∧ input.turn.request = tx.request ∧
          input.turn.sample = tx.admittedAt ∧ input.turn.assigned = tx.time ∧ input.selected = ops := by
  refine run.retained_member inj seen ?_ positive covered
  intro S loss lost
  have done := ((reachable_inv inj (line.prefixAt stop).rooted.syncTrace.reachable).lost_ok S loss lost).1
  rw [hot] at done
  contradiction

/-- X-1 binds the certified source cut to this historical run.
Project its directory at birth, then allow arbitrary local controls and
restarts. An inherited decision has no positive local WAL position. -/
theorem Run.imported_retry (run : Run line src i n xs)
    {attempt : HistoryA.Transfer} {image : HistoryA.ImageBinding}
    {root owner signed stream}
    (opened : attempt.opening image root owner signed = some stream)
    (source : image.source = src.db) (cut : image.position = n)
    (version : src.basis.version image.position = some image.version)
    (inj : ChainInjective H) {stop p : Nat} (seen : i ≤ stop)
    (retained : ∀ S L, (states stop).lost S = some L → n ≤ L.through)
    (positive : 0 < p) (covered : p ≤ n)
    {tx : Retained.Tx A} {ops : List (Core.Op V)}
    (atSource : xs.flatten[p - 1]? = some (.tx tx ops))
    (warm delta : List (Retained.Event A)) (later : Retained.Tx A)
    (same : later.request.slot = tx.request.slot) :
    owner ≠ src.db ∧ tx.pos ≤ image.version ∧
    (∀ localSlot, 0 < localSlot → stream.position tx.pos ≠ some localSlot) ∧
    Multi.Record.writesAt tx.request.slot xs.flatten = ops ∧
    ¬ (delta.foldl Directory.step (warm.foldl Directory.step
      (directory (Retained.project (events xs))))).permits (.tx later) := by
  obtain ⟨distinct, aligned, _⟩ := HistoryA.transfer_coordinates opened
  obtain ⟨_, item, _, _, _, index, _, original⟩ :=
    run.retained_member inj seen retained positive covered
  have eq := Option.some.inj (index.symm.trans atSource)
  obtain ⟨mapped, writes, _⟩ := original tx ops eq
  have old := (src.basis.position_iff p tx.pos).mp mapped
  have before : tx.pos ≤ image.version := by
    rw [cut] at version
    unfold StreamBasis.version at old version
    split at old <;> try contradiction
    split at version <;> try contradiction
    have a := Option.some.inj old
    have b := Option.some.inj version
    rw [← a, ← b]
    exact Nat.add_le_add_right covered src.basis.offset
  refine ⟨source ▸ distinct, before, ?_, writes, ?_⟩
  · intro localSlot pos mappedLocal
    have birth := (stream.position_iff 0 image.version).mp aligned
    have localVersion := (stream.position_iff localSlot tx.pos).mp mappedLocal
    unfold StreamBasis.version at birth localVersion
    split at birth <;> try contradiction
    split at localVersion <;> try contradiction
    have a := Option.some.inj birth
    have b := Option.some.inj localVersion
    have lt : image.version < tx.pos := by
      rw [← a, ← b]
      exact Nat.add_lt_add_right pos stream.offset
    exact Nat.not_lt.mpr before lt
  · have member : Retained.Event.tx tx ∈ events xs := by
      unfold events
      exact List.mem_flatten.mpr ⟨[.tx tx],
        List.mem_map.mpr ⟨_, List.mem_of_getElem? atSource, rfl⟩, List.mem_cons_self⟩
    obtain ⟨_, row, _⟩ := absorbed_row _ run.journal.ordered tx member
    have occupied := Retained.occupied_suffix (Retained.project (events xs)) tx.request.slot
      (warm ++ delta) (by simp [row])
    rw [directory_restart, directory_permits, List.append_assoc, Retained.checkpoint (events xs)]
    change ¬ Retained.admissible ((warm ++ delta).foldl Retained.step
      (Retained.project (events xs))) later.request.slot
    rw [same]
    intro free
    have empty := free.2
    cases h : ((warm ++ delta).foldl Retained.step (Retained.project (events xs))).rows
      tx.request.slot
    · rw [h] at occupied; cases occupied
    · rw [h] at empty; cases empty

/-- Read the old effective slot through the actual recovered directory.
The terminal loss branch needs no opening of a discarded frame.
Neither a short prefix nor failed materialization grants a miss. -/
theorem Suffix.effective_inquiry (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    {sent stop owner epoch p : Nat} (inj : ChainInjective H) (later : sent ≤ stop) (seen : j ≤ stop)
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D))
    (guardAt : Nat → Option RTDB.Writer.Guard)
    (effective : ((line.prefixAt sent).terminal inj route guardAt).effective owner epoch p)
    (limit : k ≤ (states stop).frontier)
    (request : Retained.Request) (duration : Nat) (keys : List Retained.Slot) :
    let answer := (replay src read.view ys).map (fun pair =>
      pair.2.observe (.retry request) duration (keys.contains request.slot) (decide (p ≤ k)))
    ∃ S, (line.prefixAt sent).tenure.ownerOf S = owner ∧
      (line.prefixAt sent).tenure.epochOf S = epoch ∧
      (k < p → answer = (materialize src (xs ++ ys)).map (fun _ => Retained.Observation.behind)) ∧
      ((∃ loss, (states stop).lost S = some loss ∧ (states stop).frontier = loss.through ∧
        loss.through < p ∧ k < p) ∨
       (history (states stop) p = (states sent).log S p ∧
        (p ≤ k → ∃ frame item,
          openSlot src.basis src.openFrame ((states sent).log S p, p) = some frame ∧
          src.codec.read src.basis frame = some item ∧ (xs ++ ys).flatten[p - 1]? = some item ∧
          ∀ tx ops, item = .tx tx ops → request.slot = tx.request.slot →
            src.basis.position tx.pos = some p ∧
            Multi.Record.writesAt tx.request.slot (xs ++ ys).flatten = ops ∧
            (∃ input, src.producer.input tx.pos = some input ∧ input.turn.request = tx.request ∧
              input.selected = ops) ∧
            answer ≠ some .miss ∧
            ∀ q d, answer = some (.original q d) →
              request = tx.request ∧ q = tx.pos ∧ d = tx.decision))) := by
  dsimp only
  obtain ⟨S, own, ep, outcome⟩ :=
    line.effective_survives_to_replay_page inj later route guardAt effective
  refine ⟨S, own, ep, fun short => tail.short_read pub binding read prior folded
    (.retry request) duration (keys.contains request.slot) short, ?_⟩
  rcases outcome with ⟨same, _⟩ | ⟨loss, lost, above, frontier, _⟩
  · refine .inr ⟨same, ?_⟩
    intro covered
    have retained : ∀ seg loss, (states stop).lost seg = some loss → k ≤ loss.through := by
      intro seg loss lost
      exact Nat.le_trans limit (Nat.le_of_eq
        (loss_rpo inj (line.prefixAt stop).rooted.syncTrace.reachable lost).2.1)
    have positive : 0 < p := by
      obtain ⟨_, _, _, _, _, _, gen, base, _⟩ := effective
      exact Nat.le_trans (_root_.Logkeeper.Ideal.Export.gen_base_pos
        (line.prefixAt sent).rooted.syncTrace.reachable gen) base
    have run := tail.run prior
    obtain ⟨frame, item, opened, _, decoded, indexed, _, origin⟩ :=
      run.retained_member inj seen retained positive covered
    rw [same] at opened
    refine ⟨frame, item, opened, decoded, indexed, ?_⟩
    intro tx ops eq slot
    obtain ⟨mapped, writes, input, produced, req, _, _, selected⟩ := origin tx ops eq
    subst item
    have member : Retained.Event.tx tx ∈ events (xs ++ ys) := by
      unfold events
      exact List.mem_flatten.mpr ⟨[.tx tx],
        List.mem_map.mpr ⟨_, List.mem_of_getElem? indexed, rfl⟩, List.mem_cons_self⟩
    refine ⟨mapped, writes, ⟨input, produced, req, selected⟩, ?_⟩
    rw [tail.observe pub binding read prior folded]
    cases materialize src (xs ++ ys) with
    | none => simp
    | some _ =>
      simpa only [Option.map_some, ne_eq, Option.some.injEq] using
        absorbed_retry _ run.journal.ordered request duration (keys.contains request.slot)
          (decide (p ≤ k)) tx member slot
  · exact .inl ⟨loss, lost, frontier, above, Nat.lt_of_le_of_lt
      (Nat.le_trans limit (Nat.le_of_eq frontier)) above⟩

/-- Every recovered member maps back to the physical interval in order.
The right hand side counts neither transactions nor callbacks. -/
theorem Run.physical_order (run : Run line src i n xs) (inj : ChainInjective H)
    {stop current : Nat} (seen : i ≤ stop) (hot : (states stop).head = .hot current) :
    xs.flatten.map (fun item => src.basis.position item.version) =
      (List.range' 1 n).map some := by
  have size := run.slot_count
  apply List.ext_getElem
  · rw [List.length_map, List.length_map, List.length_range', size]
  intro k left right
  have bound : k < n := by simpa using right
  have inside : k < xs.flatten.length := by omega
  obtain ⟨_, item, _, _, _, indexed, mapped, _⟩ :=
    run.physical_member inj seen hot (p := k + 1) (by omega) (by omega)
  rw [Nat.add_sub_cancel, List.getElem?_eq_getElem inside] at indexed
  rw [List.getElem_map, List.getElem_map, List.getElem_range', Option.some.inj indexed, mapped]
  simp [Nat.add_comm]

/-- Historical evidence only. Every covered offset opens to an actual item,
including controls. The application arm retains all operations in order.
The applied endpoint is the run's physical end, never the queried slot. -/
theorem Run.packet_member (run : Run line src i n xs) (inj : ChainInjective H)
    {sent stop current : Nat} (later : sent ≤ stop) (seen : i ≤ stop)
    (hot : (states stop).head = .hot current)
    {M C : Type} {plainHash : _root_.Logkeeper.Plain.HashInput C D → D}
    {sealPayload : Nat → M → B} {authentic : W → Nat → BatchSeal D → Prop}
    {expected : AppendExpectationModel D} {inputs : List (_root_.Logkeeper.Plain.Input M C)}
    {batch : BatchSeal D} {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {clock : Nat → Int} {fact : Fact Nat}
    (collisionFree : ∀ a b, plainHash a = plainHash b → a = b)
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states sent)
      (line.prefixAt sent).tenure (line.prefixAt sent).sync clock expected inputs batch links acks fact)
    (offset : Fin inputs.length) (covered : expected.atPos + offset.val ≤ n)
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D)) (guardAt : Nat → Option RTDB.Writer.Guard) :
    let p := expected.atPos + offset.val
    let sender := (line.prefixAt sent).tenure.epochOf expected.segment
    let installed := (line.prefixAt stop).tenure.epochOf current
    ∃ (group : RTDB.Writer.Outcome.Group) (frame : Core.Framed V) (item : Multi.Record.Item V A Command),
      group.sender = sender ∧ group.basis + 1 = expected.atPos ∧ group.last = expected.lastPos ∧
      ((RTDB.Writer.Outcome.step group (RTDB.Writer.Outcome.begin group) (.committed installed n)).2 =
        some .ack ↔ installed = sender ∧ expected.lastPos ≤ n) ∧
      (∃ opener, (line.prefixAt stop).tenure.opener installed = some opener ∧
        ((states sent).installed opener = none → sender < installed ∧
          (RTDB.Writer.Outcome.step group (RTDB.Writer.Outcome.begin group)
            (.committed installed n)).2 ≠ some .ack)) ∧
      openSlot src.basis src.openFrame (sealPayload p (inputs[offset.val]'offset.isLt).message, p) = some frame ∧
      frame.pos = p ∧ src.codec.read src.basis frame = some item ∧ xs.flatten[p - 1]? = some item ∧
      ∀ tx ops, item = .tx tx ops →
        src.basis.position tx.pos = some p ∧ Multi.Record.writesAt tx.request.slot xs.flatten = ops ∧
        ∃ input, src.producer.input tx.pos = some input ∧ input.turn.request = tx.request ∧
          input.turn.sample = tx.admittedAt ∧ input.turn.assigned = tx.time ∧ input.selected = ops := by
  let p := expected.atPos + offset.val
  have lo : expected.atPos ≤ p := Nat.le_add_right _ _
  have hi : p ≤ expected.lastPos := by
    have last := ev.lastEq
    have bound := offset.isLt
    unfold p
    omega
  have positive : 0 < p := (ev.toOperationAckBinding p lo hi).pos_pos
  have kept : (states stop).lost expected.segment = none := by
    cases h : (states stop).lost expected.segment with
    | none => rfl
    | some loss =>
      have done := ((reachable_inv inj (line.prefixAt stop).rooted.syncTrace.reachable).lost_ok _ _ h).1
      rw [hot] at done
      contradiction
  obtain ⟨_, _, h, bytes⟩ := line.observedPosition inj later collisionFree ev kept lo hi
  have payload : history (states stop) p = sealPayload p (inputs[offset.val]'offset.isLt).message := by
    simpa [p] using bytes
  obtain ⟨frame, item, atSlot, pos, decoded, indexed, _, applied⟩ :=
    run.physical_member inj seen hot positive covered
  obtain ⟨claim, won, epoch⟩ := hot_claim line inj hot route guardAt
  obtain ⟨group, _, sender, first, last, gate, _⟩ :=
    packet_reply line inj later collisionFree ev kept lo hi src.basis
      (transactionDecoder src.basis src.openFrame src.codec.events) route guardAt won n
  obtain ⟨opener, opens, changed⟩ := line.replacement_claim inj later ev route guardAt won
  rw [epoch] at gate opens changed
  rw [payload] at atSlot
  refine ⟨group, frame, item, sender, first, last, gate, ⟨opener, opens, ?_⟩, atSlot,
    pos, decoded, indexed, applied⟩
  · intro fresh
    rcases changed with ⟨t, old⟩ | ⟨newer, _⟩
    · rw [fresh] at old
      contradiction
    · exact ⟨newer, fun ack => Nat.ne_of_lt newer (gate.mp ack).1.symm⟩

/-- The restarted observer has only the selected opening and actual page
bytes. The target is independent of page length. Failed opening, decoding
or materialization yields no directory observation. -/
def inquirePages (src : Source B V A) (ref : RootRef Nat D)
    (base : Option (Material × Directory A)) (bytes : List B)
    (request : Retained.Request) (duration target : Nat) (keys : List Retained.Slot) :
    Option (Retained.Observation A) := do
  let selected ← base
  let frames ← pageFrames src.basis src.openFrame ref.through bytes
  let items ← frames.mapM (src.codec.read src.basis)
  let result ← replay src selected [items]
  return result.2.observe (.retry request) duration (keys.contains request.slot)
    (decide (target ≤ ref.through + bytes.length))

/-- The two historical runs need not share page boundaries. The restart
does not receive either run, an assumed suffix, or a request match. -/
theorem ReadPages.inquiry {first last limit stop current : Nat} {bytes : List B}
    (pages : ReadPages H d0 states first last n bytes limit)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (whole : Run line src j (n + bytes.length) ys)
    (inj : ChainInjective H) (hot : (states stop).head = .hot current)
    (left : i ≤ stop) (right : j ≤ stop) (seen : last ≤ stop)
    (request : Retained.Request) (duration target : Nat) (keys : List Retained.Slot) :
    let answer := inquirePages src ref (some read.view) bytes request duration target keys
    let held := keys.contains request.slot
    let currentRead := decide (target ≤ n + bytes.length)
    ∃ delta, ys.flatten = xs.flatten ++ delta ∧
      materialize src ys = advance src (some m) delta ∧
      answer = (advance src (some m) delta).map (fun _ =>
        Retained.observe (Retained.project (events ys)) (.retry request) duration held currentRead) ∧
      (∀ pos d, answer = some (.original pos d) →
        ∃ tx, Retained.Event.tx tx ∈ events ys ∧ tx.request = request ∧ tx.pos = pos ∧ tx.decision = d) ∧
      ∀ tx ops, Multi.Record.Item.tx tx ops ∈ xs.flatten → request.slot = tx.request.slot →
        Multi.Record.writesAt request.slot ys.flatten = ops ∧ answer ≠ some .miss ∧
        ∃ front back, events ys = front ++ .tx tx :: back ∧
          answer = (advance src (some m) delta).map (fun _ =>
            if !currentRead then Retained.Observation.behind else
            if Retained.reached (Retained.project (events ys)).floor tx.request.slot.horizon then .expired else
            if !held then .unavailable else
            if Retained.lapsed (Retained.project (events ys)).floor tx.request.slot tx.time duration then .expired else
            if back.any (masks tx) then .unverifiable tx.pos else Retained.compareBody (.retry request) tx) := by
  intro answer held currentRead
  have cut : ref.through = n := by rw [pub.emitted]; exact pub.through
  obtain ⟨frames, delta, opened, parsed, split⟩ :=
    prior.extension whole inj hot left right (Nat.le_add_right _ _)
  have positions := pages.occurrences line inj seen (target := n + bytes.length) rfl (by
    intro S loss lost
    have done := ((reachable_inv inj (line.prefixAt stop).rooted.syncTrace.reachable).lost_ok _ _ lost).1
    rw [hot] at done
    contradiction)
  have decoded : pageFrames src.basis src.openFrame n bytes = some frames := by
    unfold pageFrames
    rw [positions]
    exact opened
  have joined : events ys = events xs ++ events [delta] := by
    unfold events
    rw [split]
    simp [List.flatten_append]
  have directoryEq : (events [delta]).foldl Directory.step read.view.2 =
      directory (Retained.project (events ys)) := by
    rw [pub.opened binding read]
    change (events [delta]).foldl Directory.step (directory (Retained.project (events xs))) = _
    rw [directory_suffix _ (coherent _), ← Retained.checkpoint, ← joined]
  have material : read.view.1 = m := by rw [pub.opened binding read]
  have result : answer = (advance src (some m) delta).map (fun _ =>
      Retained.observe (Retained.project (events ys)) (.retry request) duration held currentRead) := by
    unfold answer inquirePages
    rw [cut, decoded]
    simp only [Option.bind_eq_bind, Option.bind_some, parsed]
    unfold replay
    rw [List.foldl_cons, List.foldl_nil, material, directoryEq]
    cases advance src (some m) delta with
    | none => rfl
    | some _ => exact congrArg some (observe_directory _ (coherent _) _ _ _ _)
  have complete : materialize src ys = advance src (some m) delta := by
    rw [material_flat] at folded ⊢
    rw [split]
    unfold advance applyChunk at folded ⊢
    rw [List.foldl_append, folded]
  refine ⟨delta, split, complete, result, ?_, ?_⟩
  · intro pos d hit
    rw [result] at hit
    cases installed : advance src (some m) delta with
    | none => simp [installed] at hit
    | some _ =>
      rw [installed] at hit
      exact retry_origin _ _ _ _ _ (Option.some.inj hit)
  intro tx ops member same
  have full : Multi.Record.Item.tx tx ops ∈ ys.flatten := by
    rw [split]
    exact List.mem_append_left _ member
  have occurs : Retained.Event.tx tx ∈ events ys :=
    List.mem_flatten.mpr ⟨_, List.mem_map.mpr ⟨_, full, rfl⟩, List.mem_cons_self ..⟩
  have legal := whole.journal.ordered
  obtain ⟨front, back, parts, lookup⟩ := absorbed_lookup _ legal request duration held currentRead tx occurs same
  refine ⟨by rw [same]; exact whole.valid.writes full, ?_, front, back, parts, ?_⟩
  · rw [result]
    cases advance src (some m) delta with
    | none => simp
    | some _ => exact fun miss =>
        (absorbed_retry _ legal request duration held currentRead tx occurs same).1 (Option.some.inj miss)
  · rw [result, lookup]

/-- The denominator is the encoder input, including records without a receipt.
An unopened occurrence remains a hole at its physical position. -/
def packetMembers {α β : Type} (first : Nat) (inputs : List α) (items : List β) :=
  List.ofFn fun offset : Fin inputs.length =>
    let p := first + offset.val
    (p, inputs[offset.val]'offset.isLt, items[p - 1]?)

/-- A single verified packet fixes the entire ordered replay slice.
A later inquiry is conditional on actual opening and page evidence, independently
of whether any sender received a callback. -/
theorem Run.packet_members (run : Run line src i n xs) (inj : ChainInjective H)
    {sent stop current : Nat} (later : sent ≤ stop) (seen : i ≤ stop)
    (hot : (states stop).head = .hot current)
    {M C : Type} {plainHash : _root_.Logkeeper.Plain.HashInput C D → D}
    {sealPayload : Nat → M → B} {authentic : W → Nat → BatchSeal D → Prop}
    {expected : AppendExpectationModel D} {inputs : List (_root_.Logkeeper.Plain.Input M C)}
    {batch : BatchSeal D} {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {clock : Nat → Int} {fact : Fact Nat}
    (collisionFree : ∀ a b, plainHash a = plainHash b → a = b)
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states sent)
      (line.prefixAt sent).tenure (line.prefixAt sent).sync clock expected inputs batch links acks fact)
    (covered : expected.lastPos ≤ n)
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel D)) (guardAt : Nat → Option RTDB.Writer.Guard) :
    let domain := packetMembers expected.atPos inputs xs.flatten
    domain.length = inputs.length ∧ 0 < domain.length ∧
    ∀ offset : Fin inputs.length,
      let p := expected.atPos + offset.val
      ∃ (frame : Core.Framed V) (item : Multi.Record.Item V A Command),
        domain[offset.val]? = some (p, inputs[offset.val]'offset.isLt, some item) ∧
        openSlot src.basis src.openFrame (sealPayload p (inputs[offset.val]'offset.isLt).message, p) = some frame ∧
        frame.pos = p ∧ src.codec.read src.basis frame = some item ∧
        ∀ tx ops, item = .tx tx ops →
          src.basis.position tx.pos = some p ∧ Multi.Record.writesAt tx.request.slot xs.flatten = ops ∧
          (∃ input, src.producer.input tx.pos = some input ∧ input.turn.request = tx.request ∧
            input.turn.sample = tx.admittedAt ∧ input.turn.assigned = tx.time ∧ input.selected = ops) ∧
          ∀ {store : Store A D} {ref : RootRef Nat D} {m : Material}
            {j : Nat} {ys : List (Chunk V A)} {first last limit : Nat} {bytes : List B},
            ReadPages H d0 states first last n bytes limit →
            Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref →
            Binding store → ∀ read : Opened store ref, materialize src xs = some m →
            Run line src j (n + bytes.length) ys → j ≤ stop → last ≤ stop →
            ∀ (request : Retained.Request) (duration target : Nat) (keys : List Retained.Slot),
              request.slot = tx.request.slot →
              ref.db = src.db ∧ ref.through = n ∧
              Multi.Record.writesAt request.slot ys.flatten = ops ∧
              let answer := inquirePages src ref (some read.view) bytes request duration target keys
              answer ≠ some .miss ∧
              ∃ front back, events ys = front ++ .tx tx :: back ∧
                answer = (materialize src ys).map (fun _ =>
                  if !decide (target ≤ n + bytes.length) then Retained.Observation.behind else
                  if Retained.reached (Retained.project (events ys)).floor tx.request.slot.horizon then .expired else
                  if !(keys.contains request.slot) then .unavailable else
                  if Retained.lapsed (Retained.project (events ys)).floor tx.request.slot tx.time duration then .expired else
                  if back.any (masks tx) then .unverifiable tx.pos else Retained.compareBody (.retry request) tx) := by
  intro domain
  have size : domain.length = inputs.length := by simp [domain, packetMembers]
  refine ⟨size, by rw [size]; have h := ev.nonempty; omega, ?_⟩
  intro offset p
  have bound : expected.atPos + offset.val ≤ n := by
    have last := ev.lastEq
    have lt := offset.isLt
    omega
  obtain ⟨_, frame, item, _, _, _, _, _, opened, pos, decoded, indexed, applied⟩ :=
    run.packet_member inj later seen hot collisionFree ev offset bound route guardAt
  have inDomain : offset.val < domain.length := by rw [size]; exact offset.isLt
  refine ⟨frame, item, ?_, opened, pos, decoded, ?_⟩
  · rw [List.getElem?_eq_getElem inDomain]
    simp [domain, packetMembers, p, indexed]
  intro tx ops eq
  obtain ⟨mapped, writes, producer⟩ := applied tx ops eq
  refine ⟨mapped, writes, producer, ?_⟩
  intro store ref m j ys first last limit bytes pages pub binding read folded whole right seenPages request duration target keys same
  obtain ⟨delta, _, material, _, _, absorbed⟩ :=
    pages.inquiry pub binding read run folded whole inj hot seen right seenPages request duration target keys
  have member := List.mem_of_getElem? indexed
  rw [eq] at member
  refine ⟨by rw [pub.emitted] <;> rfl, by rw [pub.emitted]; exact pub.through, ?_⟩
  rw [material]
  exact absorbed tx ops member same

example : packetMembers 4 [10, 11] [0, 0, 0, 7, 7] = [(4, 10, some 7), (5, 11, some 7)] ∧
    packetMembers 4 [10, 11] [0, 0, 0, 7] ≠ [(4, 10, some 7)] ∧
    packetMembers 4 [10, 11] [0, 0, 0, 7, 8] ≠ [(5, 11, some 8), (4, 10, some 7)] := by decide

/-- Before any Run or Opened witness exists, distinguish the first failed
read from a directory answer, including a successfully observed miss. -/
theorem inquiry_failure (src : Source B V A) (ref : RootRef Nat D)
    (base : Option (Material × Directory A)) (bytes : List B)
    (request : Retained.Request) (duration target : Nat) (keys : List Retained.Slot) :
    inquirePages src ref base bytes request duration target keys = none ↔
      match base with
      | none => True
      | some selected =>
        match pageFrames src.basis src.openFrame ref.through bytes with
        | none => True
        | some frames =>
          match frames.mapM (src.codec.read src.basis) with
          | none => True
          | some items => replay src selected [items] = none := by
  cases base with
  | none => simp [inquirePages]
  | some selected =>
    cases opened : pageFrames src.basis src.openFrame ref.through bytes with
    | none => simp [inquirePages, opened]
    | some frames =>
      cases decoded : frames.mapM (src.codec.read src.basis) with
      | none => simp [inquirePages, opened, decoded]
      | some items =>
        cases installed : replay src selected [items] <;> simp [inquirePages, opened, decoded, installed]

theorem interrupted_pages (src : Source B V A) (ref : RootRef Nat D)
    (base : Option (Material × Directory A)) (bytes : List B)
    (request : Retained.Request) (duration target : Nat) (keys : List Retained.Slot)
    (failure : base = none ∨ pageFrames src.basis src.openFrame ref.through bytes = none) :
    inquirePages src ref base bytes request duration target keys = none := by
  rw [inquiry_failure]
  rcases failure with absent | bad
  · simp [absent]
  · cases base <;> simp [bad]

/-- A refusal stamp survives a lost callback. A stale page, absent point
read, changed second operation, restore, and expired key all withhold it. -/
theorem inquiry_boundaries (src : Source B V Nat) :
    let root : RootRef Nat Nat := ⟨1, 3, 5, 6, 0⟩
    let r : Retained.Request := ⟨⟨none, none, none, false, [5], some 130⟩,
      [7, 8], none, none, none, [], none, none⟩
    let tx : Retained.Tx Nat := ⟨r, 43, 120, .refused 9, [], 115⟩
    let ask := fun controls request target keys =>
      inquirePages src root (some (src.birth, directory (Retained.project (.tx tx :: controls))))
        [] request 10 target keys
    ask [] r 4 [r.slot] = some .behind ∧
    ask [] r 3 [] = some .unavailable ∧
    ask [] { r with canonical := [7, 9] } 3 [r.slot] = some .conflict ∧
    ask [.restore 42 43] r 3 [r.slot] = some (.unverifiable 43) ∧
    ask [.floor 130] r 3 [] = some .expired ∧
    ask [] r 3 [r.slot] = some (.original 43 (.refused 9)) := by
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

end RTDB.System.Multi.RecoveredImage

namespace RTDB.System.Multi.StreamBasis

/-- A reservation above the recovered frontier changes the next grant.
It cannot be forgotten to make the next physical position fit. -/
theorem contiguous_grant (basis : StreamBasis) (head reserved : Nat) :
    basis.resume head reserved = some (head + basis.offset, head + 1) ↔
      reserved ≤ head + basis.offset ∧ head + basis.offset < 18446744073709551615 := by
  constructor
  · intro resumed
    obtain ⟨_, decided, versioned⟩ := basis.resume_exact resumed
    unfold version at versioned
    split at versioned
    · omega
    · contradiction
  · rintro ⟨within, room⟩
    have mapped : basis.version head = some (head + basis.offset) := by
      simp [version, Nat.le_of_lt room]
    unfold resume
    simp only [mapped, Bind.bind, Option.bind_some]
    simp [Nat.max_eq_right within, room]

theorem boundary_grant (reserved : Nat) :
    let basis : StreamBasis := ⟨40, by decide⟩
    (basis.resume 7 reserved = some (47, 8) ↔ reserved ≤ 47) ∧
    basis.resume 7 48 = some (48, 9) := by
  intro basis
  exact ⟨by simpa [basis] using contiguous_grant basis 7 reserved, rfl⟩

end RTDB.System.Multi.StreamBasis

namespace RTDB.System.Multi.Schedule

open RTDB.Writer

/-- At the applied end, acknowledging the one covered key is sufficient
exactly when no other decision remains staged. -/
theorem settled_decision_prefix {K B : Type} [DecidableEq K]
    (w : W) (s : Window.State K B) (epoch : Nat) (key : K) (receipt : Window.Receipt B)
    (serving : w.phase = .serving) (next : s.position = w.rs.lsn + 1)
    (staged : s.staged key = some receipt) :
    ¬ HeldPrefix w s epoch epoch epoch w.rs.lsn (some epoch) ∧
    (HeldPrefix w (Window.acknowledge s key) epoch epoch epoch w.rs.lsn (some epoch) ↔
      ∀ k, k ≠ key → s.staged k = none) := by
  constructor
  · intro held
    have clear := held.2.2.2.2.2 key
    rw [staged] at clear
    contradiction
  constructor
  · intro held k other
    simpa [Window.acknowledge, staged, Window.update, other] using held.2.2.2.2.2 k
  · intro clear
    refine ⟨by simp [W.seatPhase, serving], rfl, Nat.le_refl _, rfl, ?_, ?_⟩
    · simp [Window.acknowledge, staged, next]
    · intro k
      by_cases same : k = key
      · simp [Window.acknowledge, staged, Window.update, same]
      · simp [Window.acknowledge, staged, Window.update, same, clear k same]

/-- A pending recovery cannot emit a transaction. The old writer may
still occupy its seat and have the whole applied prefix. -/
theorem pending_blocks_transaction {w : W} (reach : Reachable fixed w)
    (waiting : w.phase = .recovering) (d : Decision) :
    ¬ Appends (step fixed w (.retry .pending)) (.tx d) := by
  let pending := step fixed w (.retry .pending)
  have phase : pending.phase = .recovering := retry_progress reach waiting .pending
  intro sent
  have grows : (pending.onTx fixed d).log = pending.log ++ [.tx d] := sent.1
  have size := congrArg List.length grows
  simp [W.onTx, canAppend, phase] at size <;> omega

/-- A is the last applied decision before the continuing segment.
The window is an agreement projection of the applied decisions. The
boundary advances its physical cursor once without deciding a request.
Neither the root's publication nor a native receipt decoder is inferred
from this projection. The new claim is a separate event after revocation. -/
theorem settled_successor_admission {K B : Type} [DecidableEq K] [DecidableEq B]
    {prior : W} (reachable : Reachable fixed prior)
    (serving : prior.phase = .serving) (idle : prior.rolling = false)
    (s : Window.State K B) (a b : Window.Request K B) (wa wb : Window.Witness)
    (receipt : Window.Receipt B) (decided : Window.decideRequest s a wa = .decided receipt)
    (kind : Timed) (time : Nat) (stamp : receipt.time = Int.ofNat time)
    (atEnd : s.position = prior.rs.lsn + 1) (others : ∀ k, k ≠ a.key → s.staged k = none)
    (distinct : b.key ≠ a.key) (fresh : s.durable b.key = none)
    (ready : Window.pendingWindow b.window wb.lo = none)
    (group : Outcome.Group) (covered : group.last = s.position)
    (installed : Nat) (changed : installed ≠ group.sender)
    (successor wall : Nat) (nextKind : Timed) :
    let applied := step fixed prior (.tx (.at kind time))
    let w := step fixed applied .interrupt
    let staged := (Window.step s a wa).2
    let drained := Window.acknowledge staged a.key
    let fenced := step fixed w (.retry .revoked)
    let claimed := step fixed fenced (.claim w.rs.current wall)
    let opened := step fixed claimed .boundaryCut
    let window := { drained with position := drained.position + 1 }
    let next := Window.acknowledge (Window.step window b wb).2 b.key
    let d := Decision.at nextKind (Window.decidedReceipt window b wb).time.toNat
    replay verify w.base.rs (prior.log ++ [.tx (.at kind receipt.time.toNat)]) = some w.rs ∧
    staged.staged a.key = some receipt ∧
    Window.decideRequest staged a wb = .pending ∧
    ¬ Appends (step fixed w (.retry .pending)) (.tx d) ∧
    fenced.phase = .withdrawn ∧ claimed.rs.owed = true ∧
    opened.log = [.boundary] ∧ opened.rs.lsn = group.last + 1 ∧
    Outcome.afterSend .clean Outcome.OrderCut.published.observation = .inDoubt ∧
    Outcome.step group (Outcome.begin group) (.committed group.sender group.basis) =
      (.pending .committed, none) ∧
    Outcome.step group (.pending .committed) (.applied installed opened.rs.lsn) =
      (.finished .unknown, some .unknown) ∧
    Window.decideRequest window a wb = .answered receipt ∧
    HeldPrefix opened window successor successor successor opened.rs.lsn (some successor) ∧
    Window.decideRequest window b wb = .decided (Window.decidedReceipt window b wb) ∧
    (∀ (basis : StreamBasis) (reserved : Nat),
      basis.resume opened.rs.lsn reserved = some (opened.rs.lsn + basis.offset, group.last + 2) ↔
        reserved ≤ opened.rs.lsn + basis.offset ∧ opened.rs.lsn + basis.offset < 18446744073709551615) ∧
    Appends opened (.tx d) ∧
    HeldPrefix (step fixed opened (.tx d)) next successor successor successor
      (group.last + 2) (some successor) := by
  intro applied w staged drained fenced claimed opened window next d
  have allowed : canAppend fixed prior :=
    ⟨serving, Or.inl (serving_not_owed reachable (Or.inl ⟨serving, idle⟩))⟩
  have emitted : applied = prior.emit (.tx (.at kind time)) := by
    change prior.onTx fixed (.at kind time) = _
    rw [W.onTx, ite_eq_left allowed]
  have allowedAfter : canAppend fixed applied := by
    rw [emitted]
    exact allowed
  have interrupted : w = { applied with phase := .recovering, armed := fixed.backgroundRetry } := by
    change applied.onInterrupt fixed = _
    rw [W.onInterrupt, ite_eq_left allowedAfter]
  have reach : Reachable fixed w :=
    reachable_step (reachable_step reachable (.tx (.at kind time))) .interrupt
  have waiting : w.phase = .recovering := by rw [interrupted]
  have recorded : w.log = prior.log ++ [.tx (.at kind time)] := by rw [interrupted, emitted] <;> rfl
  have cursorEq : s.position = w.rs.lsn := by rw [interrupted, emitted]; exact atEnd
  have stagedEq : staged = Window.stageDecided s a.key receipt := by
    simp [staged, Window.step, decided]
  have entry := Window.a_decided_write_takes_one_position s a wa receipt decided
  have present : staged.staged a.key = some receipt := entry.2
  have cursor : staged.position = w.rs.lsn + 1 := entry.1.trans (congrArg Nat.succ cursorEq)
  have endEq : opened.rs.lsn = group.last + 1 := congrArg Nat.succ (covered.trans cursorEq).symm
  have reaches := reachable_step (reachable_step (reachable_step reach (.retry .revoked))
    (.claim w.rs.current wall)) .boundaryCut
  have aligned : HeldPrefix opened window successor successor successor opened.rs.lsn (some successor) := by
    let moved := { staged with position := staged.position + 1 }
    have movedEnd : moved.position = opened.rs.lsn + 1 := congrArg Nat.succ cursor
    have commute : window = Window.acknowledge moved a.key := by
      simp [window, drained, moved, Window.acknowledge, present]
    rw [commute]
    apply (settled_decision_prefix opened moved successor a.key receipt rfl movedEnd present).2.mpr
    intro k other
    simp [moved, stagedEq, Window.stageDecided, Window.update, other, others k other]
  have made : Window.decideRequest window b wb = .decided (Window.decidedReceipt window b wb) := by
    have unused : window.durable b.key = none := by
      have keep : staged.durable b.key = none := by rw [stagedEq]; exact fresh
      simp [window, drained, Window.acknowledge, present, Window.update, distinct, keep]
    simp [Window.decideRequest, aligned.2.2.2.2.2 b.key, unused, ready]
  have folded := replay_total reach
  rw [recorded] at folded
  refine ⟨by simpa [stamp] using folded, present, Window.a_key_being_decided_is_pending staged a wb receipt present,
    pending_blocks_transaction reach waiting d, retry_progress reach waiting .revoked, rfl, rfl, endEq,
    rfl, Outcome.commit_waits_for_apply group (first := group.basis + 1) (uncertain := false) group.nonempty,
    Outcome.replaced_during_apply group installed opened.rs.lsn changed,
    ?_, aligned, made, ?_, ⟨rfl, rfl⟩, ?_⟩
  · simpa only [window, drained, staged, Window.decideRequest, Window.decidedReceipt] using
      Window.an_acknowledged_retry_answers_its_receipt s a wa wb receipt decided
  · intro basis reserved
    rw [endEq]
    exact basis.contiguous_grant (group.last + 1) reserved
  · have result := (admission_then_apply aligned reaches rfl b wb _ d made).2.2
    rw [endEq] at result
    exact result

end RTDB.System.Multi.Schedule
