import RTDB.System.Multi.NativeHistory
import RTDB.System.Multi.NativePublication

set_option autoImplicit false

namespace RTDB.System.Multi.RetirementA

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export _root_.Logkeeper.Plain
open _root_.Logkeeper.Composition
open RecoveredImage

noncomputable section

/-! RTDB segment retirement, oldest-first drop admission, journal settlement,
    seal-pack evidence, and point-read routing on the corrected native recording
    (segment 1 sealed at 3 with packet 2–3, successor segment 2 base 4, six catalog
    files 5–10, RootPublish at 11, live terminal/sibling 12–13, claim/mark 14–15).

    Premises:
    - X-1: authenticated batch seals, collision-free Merkle/chain commitments,
      and faithful opening codecs (no plaintext or row payload bytes are inferred
      from a seal pack alone).
    - X-2: linearizable head observation and tagged root-register publication.
    - X-3: durable committed log history, root objects, pack objects, and ledger records.
    - X-4: explicit loss exclusion on the queried branch.
    - X-6: key-home custody, separate publication keys for archive packs (`packKey ≠ K_S`),
      and two-region key tombstone retirement for fresh operational reads only.
    No lease-lapse, real-time, or liveness claim is made here. -/

variable {R D : Type}

/-! ## Retirement ledger and oldest-first tail sweep -/

/-- Per-segment drop journal state (`reclaim-ledger/src/collection.rs`). -/
inductive LedgerState where
  | absent
  | pending
  | withdrawn
  | settled (leaseUntil : Nat)
  deriving DecidableEq

/-- Regional key-home tombstone observation for journal settlement. -/
inductive LedgerAck where
  | pending
  | retired (leaseUntil : Nat)
  deriving DecidableEq

def beginLedger : LedgerState → LedgerState
  | .settled u => .settled u
  | .absent | .pending | .withdrawn => .pending

def settleLedger : LedgerState → LedgerAck → LedgerState
  | .pending, .retired u => .settled u
  | .settled u, _ => .settled u
  | state, _ => state

theorem ledger_settlement (lease : Nat) :
    beginLedger .absent = .pending ∧
    settleLedger (beginLedger .absent) .pending = .pending ∧
    settleLedger (beginLedger .absent) (.retired lease) = .settled lease ∧
    settleLedger .absent (.retired lease) = .absent ∧
    settleLedger .withdrawn (.retired lease) = .withdrawn :=
  ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- A fenced segment eligible for oldest-first tail retirement. -/
structure TailSegment where
  id : Nat
  base : Nat
  «end» : Nat
  parked : Bool
  deriving DecidableEq

inductive StepDisposition where
  | dropped
  | stillNeeded
  | pending
  deriving DecidableEq

/-- `segment_log.rs::drop_covered`: attempts fenced tail segments oldest-first,
    stopping immediately at the first segment above `min cpThrough dropLimit`
    or whose drop returns `stillNeeded` or `pending`. -/
def dropTail (cpThrough dropLimit : Nat) (attempt : TailSegment → StepDisposition) :
    List TailSegment → List Nat
  | [] => []
  | seg :: rest =>
    if seg.«end» ≤ min cpThrough dropLimit then
      match attempt seg with
      | .dropped => seg.id :: dropTail cpThrough dropLimit attempt rest
      | .stillNeeded | .pending => []
    else []

theorem oldest_first_stops_at_blocked (cpThrough dropLimit : Nat)
    (attempt : TailSegment → StepDisposition) (older newer : TailSegment)
    (rest : List TailSegment)
    (blocked : older.«end» > min cpThrough dropLimit ∨
      attempt older = .stillNeeded ∨ attempt older = .pending) :
    dropTail cpThrough dropLimit attempt (older :: newer :: rest) = [] := by
  unfold dropTail
  split
  · rename_i covered
    rcases blocked with over | still | pend
    · omega
    · simp [still]
    · simp [pend]
  · rfl

theorem oldest_first_example :
    let older : TailSegment := ⟨1, 1, 3, false⟩
    let newer : TailSegment := ⟨2, 4, 11, false⟩
    let pendingOld : TailSegment → StepDisposition := fun s =>
      if s.id == 1 then .pending else .dropped
    let bothReady : TailSegment → StepDisposition := fun _ => .dropped
    dropTail 11 11 pendingOld [older, newer] = [] ∧
    dropTail 11 2 bothReady [older, newer] = [] ∧
    dropTail 11 11 bothReady [older, newer] = [1, 2] :=
  ⟨rfl, rfl, rfl⟩

/-- `cut_evidence.rs::below_archive_floor`: `through < recorded restorable floor`
    skips creating new archive packs for already-retired history. -/
def keepPackAdmitted (restorableFloor : Option Nat) (through : Nat) : Bool :=
  match restorableFloor with
  | none => true
  | some floor => decide (floor ≤ through)

theorem restorable_floor_gates_pack_creation :
    keepPackAdmitted none 3 = true ∧
    keepPackAdmitted (some 3) 3 = true ∧
    keepPackAdmitted (some 4) 3 = false :=
  ⟨rfl, rfl, rfl⟩

/-! ## Point-read routing and active-puncture race classification -/

/-- Domain-scoped key-home observation (`database_scope.rs::SegmentKeyState`). -/
inductive KeyHomeStatus where
  | live
  | missing
  | unsettled
  | tombstoned
  | inaccessible
  deriving DecidableEq

/-- Whether the point reader is pinned to an existing `HeadObservation` (`observed_frame_batch`)
    or unpinned (`retained_frame_batch` / `acknowledged_frame_batch`). -/
inductive NominationMode where
  | pinned
  | unpinned
  deriving DecidableEq

/-- Fresh `Hot` direct successor evidence inspected on active puncture
    (`commitment.rs::fenced_active_end_on_puncture`). -/
structure DirectSuccessor where
  sameDb : Bool
  predId : Nat
  predBase : Nat
  predEnd : Nat
  succBase : Nat
  verifiedContinuation : Bool
  deriving DecidableEq

/-- Result of reading the nominated segment from keepers. -/
inductive KeeperAnswer (R : Type) where
  | held (opening : R)
  | uncommitted
  | trimmed (trimBase : Nat)
  | notFound
  | declaredLoss
  | outage
  | punctured (key : KeyHomeStatus) (freshHead : Option DirectSuccessor)

/-- Archive pack lookup outcome for the fallback path:
    `none` = pack absent; `some none` = pack present but wrong genesis or tampered opening;
    `some (some r)` = verified opening matching the nominated genesis. -/
abbrev ArchiveOutcome (R : Type) := Option (Option R)

/-- Typed outcome of `cut_evidence` / `follower_cut_evidence` routing. -/
inductive PointOutcome (R : Type) where
  | held (opening : R)
  | uncommitted
  | releasedMissingPack
  | declaredLoss
  | failClosed

def fallbackArchive (kept : ArchiveOutcome R) : PointOutcome R :=
  match kept with
  | some (some r) => .held r
  | some none => .failClosed
  | none => .releasedMissingPack

/-- Resolves a stale active nomination (`segmentEnd = none`) on `Refusal::Punctured`
    for unpinned point readers only, matching `commitment.rs::fenced_active_end_on_puncture`. -/
def resolvedEndOnPuncture (mode : NominationMode) (segId segBase atPos : Nat)
    (segmentEnd : Option Nat) (freshHead : Option DirectSuccessor) : Option Nat :=
  match segmentEnd with
  | some e => some e
  | none =>
    match mode, freshHead with
    | .unpinned, some s =>
      if s.sameDb && s.predId == segId && s.predBase == segBase &&
          s.verifiedContinuation && decide (segBase ≤ atPos) &&
          decide (atPos ≤ s.predEnd) && decide (s.succBase = s.predEnd + 1) then
        some s.predEnd
      else none
    | _, _ => none

/-- Full point-read router distinguishing:
    1. archive-first (`belowLogFloor || !seated`), which answers a valid kept frame without
       querying live keepers or checking live loss (`cut_evidence.rs:136-140`),
    2. live keeper read and typed refusal classification (`database_scope.rs`, `commitment.rs`),
    3. fresh archive fallback with exact nominated genesis verification (`cut_evidence.rs:165-171`). -/
def routePointRead (belowLogFloor seated : Bool) (mode : NominationMode)
    (segId segBase atPos : Nat) (segmentEnd : Option Nat)
    (keeper : KeeperAnswer R) (kept : ArchiveOutcome R) : PointOutcome R :=
  if belowLogFloor || !seated then
    match kept with
    | some (some r) => .held r
    | some none => .failClosed
    | none => .releasedMissingPack
  else
    match keeper with
    | .held r => .held r
    | .uncommitted => .uncommitted
    | .trimmed trimBase =>
      if decide (atPos < trimBase) then fallbackArchive kept else .failClosed
    | .notFound =>
      match segmentEnd with
      | some e => if decide (e < atPos) then .uncommitted else .declaredLoss
      | none => .declaredLoss
    | .declaredLoss => .declaredLoss
    | .outage => .failClosed
    | .punctured key freshHead =>
      match resolvedEndOnPuncture mode segId segBase atPos segmentEnd freshHead, key with
      | none, _ => .failClosed
      | some _, .tombstoned => fallbackArchive kept
      | some _, .live => .declaredLoss
      | some _, .missing => .declaredLoss
      | some _, .unsettled => .failClosed
      | some _, .inaccessible => .failClosed

theorem point_race_controls (r : R) :
    let succ : DirectSuccessor := ⟨true, 1, 1, 3, 4, true⟩
    let race := routePointRead false true .unpinned 1 1 2 none
    -- Unpinned stale active stand after failover + two-region tombstone falls back to archive.
    race (.punctured .tombstoned (some succ)) (some (some r)) = .held r ∧
    -- Absent archive pack after drop refuses without fabricating evidence.
    race (.punctured .tombstoned (some succ)) none = .releasedMissingPack ∧
    -- Wrong genesis or tampered leaf in fallback archive pack fails closed.
    race (.punctured .tombstoned (some succ)) (some none) = .failClosed ∧
    -- Uncovered tombstone (live key) or absent key reports declared loss, never archive release.
    race (.punctured .live (some succ)) (some (some r)) = .declaredLoss ∧
    race (.punctured .missing (some succ)) (some (some r)) = .declaredLoss ∧
    -- One-region unsettled tombstone or inaccessible key home fails closed.
    race (.punctured .unsettled (some succ)) (some (some r)) = .failClosed ∧
    race (.punctured .inaccessible (some succ)) (some (some r)) = .failClosed ∧
    -- Actual active puncture with no successor still fails closed.
    race (.punctured .tombstoned none) (some (some r)) = .failClosed ∧
    -- Pinned `observed_frame_batch` does not re-read head and still fails closed.
    routePointRead false true .pinned 1 1 2 none (.punctured .tombstoned (some succ))
      (some (some r)) = .failClosed ∧
    -- `Refusal::NotFound` stays typed loss even if a pack exists.
    race .notFound (some (some r)) = .declaredLoss ∧
    -- Archive-first (`at < log_floor` or unseated) answers kept frame without live loss query.
    routePointRead true true .unpinned 1 1 2 none .declaredLoss (some (some r)) = .held r ∧
    routePointRead false false .unpinned 1 1 2 none .declaredLoss (some (some r)) = .held r :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-! ## Authenticated openings, archive pack, and surviving successor suffix -/

open Classical

/-- Original signed batch vector for predecessor segment 1, packet 2–3 (`batch3`).
    X-1 interprets `NativeHistory.signed` at the original writer signing event. -/
theorem oldVector (row : Nat → R) :
    PacketOpening.SignedVector NativeHistory.hash (NativeHistory.signed row)
      ⟨NativeHistory.oldGen.writer, 1, NativeHistory.oldGen.base⟩
      (NativeHistory.batch3 row) [row 2, row 3] :=
  ⟨NativeHistory.oldSigned row, rfl, by decide, rfl⟩

/-- Original signed batch vector for successor segment 2, packet 12–13 (`batch13`). -/
theorem liveVector (row : Nat → R) :
    PacketOpening.SignedVector NativeHistory.hash (NativeHistory.signed row)
      ⟨NativeHistory.liveGen.writer, 2, NativeHistory.liveGen.base⟩
      (NativeHistory.batch13 row) [row 12, row 13] :=
  ⟨NativeHistory.liveSigned row, rfl, by decide, rfl⟩

/-- Keyless seal-pack evidence built from segment 1 while `K_1` was live, and stored under a
    separate publication key (`packKey ≠ 1`). `Archive.cut` supplies the keyless opening and
    batch inclusion witness, not encrypted row payload bytes. -/
structure Pack (R : Type) where
  writer : Nat
  segment : Nat
  base : Nat
  packKey : Nat
  seal : BatchSeal (NativeHistory.Digest R)
  openings : List R

def Pack.Valid (row : Nat → R) (p : Pack R) : Prop :=
  p.writer = NativeHistory.oldGen.writer ∧
  p.segment = 1 ∧
  p.base = NativeHistory.oldGen.base ∧
  p.packKey ≠ 1 ∧
  PacketOpening.SignedVector NativeHistory.hash (NativeHistory.signed row)
    ⟨p.writer, p.segment, p.base⟩ p.seal p.openings

def pack (row : Nat → R) : Pack R :=
  ⟨NativeHistory.oldGen.writer, 1, NativeHistory.oldGen.base, 101,
   NativeHistory.batch3 row, [row 2, row 3]⟩

theorem pack_valid (row : Nat → R) : (pack row).Valid row :=
  ⟨rfl, rfl, rfl, by decide, oldVector row⟩

def archiveReadAt (row : Nat → R) (pos : Nat) : Option (Pack R) → Option R
  | none => none
  | some p =>
    if p.Valid row ∧ p.seal.previousLast < pos ∧ pos ≤ p.seal.last then
      p.openings[pos - (p.seal.previousLast + 1)]?
    else none

def archiveRead (row : Nat → R) (kept : Option (Pack R)) : Option R :=
  archiveReadAt row 2 kept

def archived (row : Nat → R) : Option R :=
  archiveRead row (some (pack row))

theorem missing (row : Nat → R) : archiveRead row none = none := rfl

theorem present (row : Nat → R) : archiveRead row (some (pack row)) = archived row := rfl

theorem archived_eq (row : Nat → R) : archived row = some (row 2) := by
  dsimp only [archived, archiveRead, archiveReadAt]
  have ok : (pack row).Valid row ∧ (pack row).seal.previousLast < 2 ∧ 2 ≤ (pack row).seal.last :=
    ⟨pack_valid row, (NativeHistory.old_held row).2.1, (NativeHistory.old_held row).2.2⟩
  rw [if_pos ok] <;> rfl

/-- Operational live read from a Logkeeper state. Requires the segment to be undropped,
    non-lost, with a live wrapping key `K_S`, and `p` within the segment's committed span. -/
def liveRead (s : Sys Nat Nat R Nat) (S p : Nat) : Option R :=
  match s.gen S, s.keys S, s.dropped S, s.lost S with
  | some g, .live _, false, none =>
    if g.base ≤ p ∧ Committed s S p then some (s.log S p) else none
  | _, _, _, _ => none

private theorem live_committed_le (row : Nat → R) {p : Nat} (hi : p ≤ 13) :
    Committed (NativeHistory.restart row) 2 p := by
  obtain ⟨g, hg, voters, hq, admits⟩ := NativeHistory.committed row
  exact ⟨g, hg, voters, hq, fun k hk yes => Nat.le_trans hi (admits k hk yes)⟩

private theorem liveRead_seg2 (row : Nat → R) {p : Nat} (lo : 4 ≤ p) (hi : p ≤ 13) :
    liveRead (NativeHistory.restart row) 2 p = some ((NativeHistory.restart row).log 2 p) := by
  unfold liveRead
  change (if (4 : Nat) ≤ p ∧ Committed (NativeHistory.restart row) 2 p
    then some ((NativeHistory.restart row).log 2 p) else none) = _
  rw [if_pos ⟨lo, live_committed_le row hi⟩]

theorem predecessor_liveRead_none (row : Nat → R) (p : Nat) :
    liveRead (NativeHistory.restart row) 1 p = none := rfl

def live (row : Nat → R) : Option R :=
  liveRead (NativeHistory.restart row) 2 12

theorem live_eq (row : Nat → R) : live row = some (row 12) :=
  liveRead_seg2 row (show 4 ≤ 12 by decide) (show 12 ≤ 13 by decide)

theorem declared_loss_refused (row : Nat → R) (rec : LostRec Nat R) :
    let lostSys : Sys Nat Nat R Nat :=
      { NativeHistory.restart row with
        lost := fun s => if s = 2 then some rec else (NativeHistory.restart row).lost s }
    liveRead lostSys 2 12 = none := rfl

private theorem filterMap_cons_some {α β : Type} (f : α → Option β) (a : α) (as : List α)
    (b : β) (h : f a = some b) : (a :: as).filterMap f = b :: as.filterMap f := by
  change (match f a with | none => as.filterMap f | some c => c :: as.filterMap f) = _
  rw [h]

/-- Surviving suffix read strictly from live successor segment 2 (`4..13`),
    never consulting retired predecessor segment 1 or ghost checkpoint history. -/
def suffix (row : Nat → R) : List R :=
  [4,5,6,7,8,9,10,11,12,13].filterMap (liveRead (NativeHistory.restart row) 2)

theorem suffix_eq (row : Nat → R) :
    suffix row = [row 4,row 5,row 6,row 7,row 8,row 9,row 10,row 11,row 12,row 13] := by
  unfold suffix
  rw [filterMap_cons_some _ 4 _ _ (liveRead_seg2 row (by decide) (by decide)),
      filterMap_cons_some _ 5 _ _ (liveRead_seg2 row (by decide) (by decide)),
      filterMap_cons_some _ 6 _ _ (liveRead_seg2 row (by decide) (by decide)),
      filterMap_cons_some _ 7 _ _ (liveRead_seg2 row (by decide) (by decide)),
      filterMap_cons_some _ 8 _ _ (liveRead_seg2 row (by decide) (by decide)),
      filterMap_cons_some _ 9 _ _ (liveRead_seg2 row (by decide) (by decide)),
      filterMap_cons_some _ 10 _ _ (liveRead_seg2 row (by decide) (by decide)),
      filterMap_cons_some _ 11 _ _ (liveRead_seg2 row (by decide) (by decide)),
      filterMap_cons_some _ 12 _ _ (liveRead_seg2 row (by decide) (by decide)),
      filterMap_cons_some _ 13 _ _ (liveRead_seg2 row (by decide) (by decide))] <;> rfl

/-- Archived point 2 opens through 01's exact signed opening at offset 0 of `batch3`.
    Note `NativeHistory.signed` covers segments 1–2 through 13 only; claim/mark at 14–15
    require separate extension signing membership. -/
theorem archived_position (row : Nat → R) :
    archived row = some (row 2) ∧
    ∃ path, PacketOpening.Position NativeHistory.link NativeHistory.seed
      NativeHistory.hash (NativeHistory.signed row)
      (NativeHistory.restart row) (NativeHistory.restart row)
      1 NativeHistory.oldGen (NativeHistory.oldPackets row)
      2 (NativeHistory.batch3 row) (row 2) path ∧ path.index = 0 := by
  obtain ⟨_, path, point⟩ := PacketOpening.sealed_position
    NativeHistory.injective (NativeHistory.reachable row) NativeHistory.free
    (NativeHistory.old_gen row) (NativeHistory.old_sealed row)
    (NativeHistory.old_run row) (NativeHistory.old_held row)
    (oldVector row) Steps.refl
  exact ⟨archived_eq row, path, point, point.offset⟩

/-- Live point 12 opens through 01's exact signed opening at offset 0 of `batch13`. -/
theorem live_position (row : Nat → R) :
    live row = some (row 12) ∧
    ∃ path, PacketOpening.Position NativeHistory.link NativeHistory.seed
      NativeHistory.hash (NativeHistory.signed row)
      (NativeHistory.restart row) (NativeHistory.restart row)
      2 NativeHistory.liveGen (NativeHistory.livePackets row)
      12 (NativeHistory.batch13 row) (row 12) path ∧ path.index = 0 := by
  obtain ⟨_, path, point⟩ := PacketOpening.live_position
    NativeHistory.injective (NativeHistory.reachable row) NativeHistory.free
    (NativeHistory.live_gen row) (NativeHistory.live_installed row)
    (NativeHistory.live_run row) (NativeHistory.live_held row)
    (NativeHistory.committed row) (liveVector row) Steps.refl
    (NativeHistory.live_kept row)
  exact ⟨live_eq row, path, point, point.offset⟩

/-! ## Pack tampering, sibling replay, and segment-local chain verification -/

/-- Changing the leaf at position 2 breaks the original batch Merkle root and is refused. -/
theorem wrong_leaf_refused (row : Nat → R) (bad : R) (diff : bad ≠ row 2) :
    archiveRead row (some { pack row with openings := [bad, row 3] }) = none := by
  dsimp only [archiveRead, archiveReadAt]
  refine if_neg ?_
  rintro ⟨⟨_, _, _, _, vec⟩, _, _⟩
  have eq := (oldVector row).unique NativeHistory.free vec
  exact diff (List.cons.inj eq).1.symm

/-- Changing the unrelated sibling at position 3 breaks the batch Merkle root and is refused. -/
theorem wrong_sibling_refused (row : Nat → R) (bad : R) (diff : bad ≠ row 3) :
    archiveRead row (some { pack row with openings := [row 2, bad] }) = none := by
  dsimp only [archiveRead, archiveReadAt]
  refine if_neg ?_
  rintro ⟨⟨_, _, _, _, vec⟩, _, _⟩
  have eq := (oldVector row).unique NativeHistory.free vec
  exact diff (List.cons.inj (List.cons.inj eq).2).1.symm

/-- A pack naming another segment, reusing segment 1's wrapping key `K_1`, or carrying a
    replaced plaintext root is refused even when tip, interval, and chain digests match. -/
theorem substituted_pack_refused (row : Nat → R) (otherRoot : NativeHistory.Digest R)
    (diffRoot : otherRoot ≠ (NativeHistory.batch3 row).plainRoot) :
    archiveRead row (some { pack row with segment := 2 }) = none ∧
    archiveRead row (some { pack row with packKey := 1 }) = none ∧
    archiveRead row (some { pack row with
      seal := { NativeHistory.batch3 row with plainRoot := otherRoot } }) = none := by
  refine ⟨?_, ?_, ?_⟩
  · dsimp only [archiveRead, archiveReadAt]
    refine if_neg ?_
    rintro ⟨⟨_, hseg, _, _, _⟩, _, _⟩
    exact (show (2 : Nat) ≠ 1 by decide) hseg
  · dsimp only [archiveRead, archiveReadAt]
    refine if_neg ?_
    rintro ⟨⟨_, _, _, hkey, _⟩, _, _⟩
    exact hkey rfl
  · dsimp only [archiveRead, archiveReadAt]
    refine if_neg ?_
    rintro ⟨⟨_, _, _, _, vec⟩, _, _⟩
    have mem : NativeHistory.signed row 1 1
        { NativeHistory.batch3 row with plainRoot := otherRoot } := vec.signed
    simp only [NativeHistory.signed, NativeHistory.oldPackets, NativeHistory.livePackets,
      List.map_cons, List.map_nil, List.cons_append, List.nil_append,
      List.mem_cons, List.not_mem_nil, or_false] at mem
    rcases mem with h | h | h | h | h | h
    · exact diffRoot (congrArg BatchSeal.plainRoot (batch_signature_binds_fields h).2)
    · exact (show (3 : Nat) ≠ 1 by decide) (congrArg BatchSeal.last (batch_signature_binds_fields h).2)
    · exact (show (1 : Nat) ≠ 2 by decide) (congrArg Prod.fst h)
    · exact (show (1 : Nat) ≠ 2 by decide) (congrArg Prod.fst h)
    · exact (show (1 : Nat) ≠ 2 by decide) (congrArg Prod.fst h)
    · exact (show (1 : Nat) ≠ 2 by decide) (congrArg Prod.fst h)

/-- Even with identical content, a valid path for sibling position 3 cannot replay at 2,
    and a valid path for sibling position 13 cannot replay at 12 (A1). -/
theorem sibling_path_rejected (row : Nat → R) :
    (∀ (v : R) (q : Path.Witness (NativeHistory.Digest R)),
      Path.Verifies NativeHistory.hash (NativeHistory.signed row)
        ⟨NativeHistory.oldGen.writer, 1, NativeHistory.oldGen.base⟩
        (NativeHistory.batch3 row) 3 v q →
      q.index ≠ 0 ∧
      ¬ Path.Verifies NativeHistory.hash (NativeHistory.signed row)
        ⟨NativeHistory.oldGen.writer, 1, NativeHistory.oldGen.base⟩
        (NativeHistory.batch3 row) 2 (row 2) q) ∧
    (∀ (v : R) (q : Path.Witness (NativeHistory.Digest R)),
      Path.Verifies NativeHistory.hash (NativeHistory.signed row)
        ⟨NativeHistory.liveGen.writer, 2, NativeHistory.liveGen.base⟩
        (NativeHistory.batch13 row) 13 v q →
      q.index ≠ 0 ∧
      ¬ Path.Verifies NativeHistory.hash (NativeHistory.signed row)
        ⟨NativeHistory.liveGen.writer, 2, NativeHistory.liveGen.base⟩
        (NativeHistory.batch13 row) 12 (row 12) q) := by
  obtain ⟨_, p2, pt2, idx2⟩ := archived_position row
  obtain ⟨_, p12, pt12, idx12⟩ := live_position row
  refine ⟨fun v q hq => ?_, fun v q hq => ?_⟩
  · have rej := pt2.reject_sibling (show (3 : Nat) ≠ 2 by decide) hq
    exact ⟨idx2 ▸ rej.1, rej.2⟩
  · have rej := pt12.reject_sibling (show (13 : Nat) ≠ 12 by decide) hq
    exact ⟨idx12 ▸ rej.1, rej.2⟩

/-- Segment-local chain projection (`chain_base(S)`) requires a real segment-local signature
    check and binds candidate packet bytes at both archived point 2 and live point 12. -/
theorem local_chain_verified (row : Nat → R)
    (seed1 seed2 : NativeHistory.Digest R)
    {check : Nat → Nat → BatchSeal (NativeHistory.Digest R) → Prop}
    (issued1 : check NativeHistory.oldGen.writer 1
      (PacketOpening.localSeal NativeHistory.link seed1
        ((NativeHistory.restart row).log 1) NativeHistory.oldGen.base (NativeHistory.batch3 row)))
    (issued2 : check NativeHistory.liveGen.writer 2
      (PacketOpening.localSeal NativeHistory.link seed2
        ((NativeHistory.restart row).log 2) NativeHistory.liveGen.base (NativeHistory.batch13 row))) :
    (∃ path, Path.Verifies NativeHistory.hash check
      ⟨NativeHistory.oldGen.writer, 1, NativeHistory.oldGen.base⟩
      (PacketOpening.localSeal NativeHistory.link seed1
        ((NativeHistory.restart row).log 1) NativeHistory.oldGen.base (NativeHistory.batch3 row))
      2 (row 2) path ∧ path.index = 0) ∧
    (∃ path, Path.Verifies NativeHistory.hash check
      ⟨NativeHistory.liveGen.writer, 2, NativeHistory.liveGen.base⟩
      (PacketOpening.localSeal NativeHistory.link seed2
        ((NativeHistory.restart row).log 2) NativeHistory.liveGen.base (NativeHistory.batch13 row))
      12 (row 12) path ∧ path.index = 0) := by
  obtain ⟨_, p2, pt2, idx2⟩ := archived_position row
  obtain ⟨_, p12, pt12, idx12⟩ := live_position row
  exact ⟨⟨p2, pt2.local_verified seed1 issued1, idx2⟩,
    ⟨p12, pt12.local_verified seed2 issued2, idx12⟩⟩

/-! ## Gated retirement of 02's `drop_steps` with 03's winner and operational absence -/

/-- All RTDB gates required before authorizing Logkeeper's `drop_steps` on a live writer's
    fenced predecessor (`flush.rs::drop_prepared_segments`, `segment_log.rs::drop_covered`,
    `cut_evidence.rs::drop_journalled_segment`). -/
structure LiveDropGate (row : Nat → R) (catalog : D) (s : Sys Nat Nat R Nat)
    (seg : TailSegment) (cp : Checkpoint (NativeHistory.Digest R) R) (reg : Register D)
    (readerFloor : Nat) (olderPending : Bool) (kept : Option (Pack R)) : Prop where
  sealed : ∃ sr, s.sealed seg.id = some sr ∧ sr.E = seg.«end»
  handoff : ∃ g, s.gen (seg.id + 1) = some g ∧ g.base = seg.«end» + 1
  verifiedCp : cp.Verified NativeHistory.link NativeHistory.seed s
  covered : seg.«end» ≤ cp.through
  promoted : reg.winner = some catalog
  readerCovered : seg.«end» ≤ readerFloor
  noOlderPending : olderPending = false
  keyLive : ∃ k, s.keys seg.id = .live k
  packReady : ∃ pk, kept = some pk ∧ pk.Valid row ∧ pk.segment = seg.id

/-- A parked (`Cold`) predecessor authorizes retirement from its own sealed checkpoint
    independently of a live writer's register winner, while still enforcing coverage,
    reader floor, oldest-first ordering, live key, and pre-drop pack publication. -/
structure ParkedDropGate (row : Nat → R) (s : Sys Nat Nat R Nat)
    (seg : TailSegment) (cp : Checkpoint (NativeHistory.Digest R) R)
    (readerFloor : Nat) (olderPending : Bool) (kept : Option (Pack R)) : Prop where
  isParked : seg.parked = true
  sealed : ∃ sr, s.sealed seg.id = some sr ∧ sr.E = seg.«end»
  verifiedCp : cp.Verified NativeHistory.link NativeHistory.seed s
  covered : seg.«end» ≤ cp.through
  readerCovered : seg.«end» ≤ readerFloor
  noOlderPending : olderPending = false
  keyLive : ∃ k, s.keys seg.id = .live k
  packReady : ∃ pk, kept = some pk ∧ pk.Valid row ∧ pk.segment = seg.id

theorem live_drop_admitted (row : Nat → R) (catalog : D) :
    LiveDropGate row catalog (NativeHistory.published row) ⟨1, 1, 3, false⟩
      (NativeHistory.root row) (NativePublication.register row catalog) 3 false (some (pack row)) :=
  ⟨⟨NativeHistory.«seal», rfl, rfl⟩, ⟨NativeHistory.liveGen, rfl, rfl⟩,
   NativeHistory.verified row, Nat.le_refl 3, NativePublication.won row catalog,
   Nat.le_refl 3, rfl, ⟨1, rfl⟩, ⟨pack row, rfl, pack_valid row, rfl⟩⟩

theorem parked_drop_independent (row : Nat → R) :
    ParkedDropGate row (NativeHistory.published row) ⟨1, 1, 3, true⟩
      (NativeHistory.root row) 3 false (some (pack row)) :=
  ⟨rfl, ⟨NativeHistory.«seal», rfl, rfl⟩, NativeHistory.verified row, Nat.le_refl 3,
   Nat.le_refl 3, rfl, ⟨1, rfl⟩, ⟨pack row, rfl, pack_valid row, rfl⟩⟩

/-- Withheld publication, lagging reader floor, pending older segment, or absent archive pack
    each block live retirement before Logkeeper's `drop_steps` is authorized. -/
theorem drop_refusals (row : Nat → R) (catalog : D) :
    (¬ LiveDropGate row catalog (NativeHistory.published row) ⟨1, 1, 3, false⟩
        (NativeHistory.root row)
        ((NativePublication.record row catalog (.afterSwap [.armed, .owed])).localRoots 3)
        3 false (some (pack row))) ∧
    (¬ LiveDropGate row catalog (NativeHistory.published row) ⟨1, 1, 3, false⟩
        (NativeHistory.root row) (NativePublication.register row catalog) 2 false (some (pack row))) ∧
    (¬ LiveDropGate row catalog (NativeHistory.published row) ⟨1, 1, 3, false⟩
        (NativeHistory.root row) (NativePublication.register row catalog) 3 true (some (pack row))) ∧
    (¬ LiveDropGate row catalog (NativeHistory.published row) ⟨1, 1, 3, false⟩
        (NativeHistory.root row) (NativePublication.register row catalog) 3 false none) := by
  refine ⟨?_, ?_, ?_, ?_⟩
  · intro g
    have hw := g.promoted
    change (none : Option D) = some catalog at hw
    cases hw
  · intro g
    have hr := g.readerCovered
    change (3 : Nat) ≤ 2 at hr
    omega
  · intro g
    have ho := g.noOlderPending
    cases ho
  · intro g
    obtain ⟨_, hnone, _, _⟩ := g.packReady
    cases hnone

/-- Coupled gated retirement, exact 03 winner at through 3 (polymorphic in catalog identity `D`),
    journal settlement, cryptographic erasure of segment 1 (`¬ SegmentOpenable` and `¬ Opens`),
    absence of any operational predecessor read, and surviving successor-only suffix `4..13`. -/
theorem retired_successor (row : Nat → R) (catalog : D) (lease : Nat) :
    LiveDropGate row catalog (NativeHistory.published row) ⟨1, 1, 3, false⟩
      (NativeHistory.root row) (NativePublication.register row catalog) 3 false (some (pack row)) ∧
    NativePublication.publicationGate (NativePublication.record row catalog (.afterSwap [.current])) ∧
    (NativePublication.register row catalog).winner = some catalog ∧
    Steps NativeHistory.link NativeHistory.seed (NativeHistory.published row) (NativeHistory.retired row) ∧
    Steps NativeHistory.link NativeHistory.seed (NativeHistory.retired row) (NativeHistory.restart row) ∧
    settleLedger (beginLedger .absent) (.retired lease) = .settled lease ∧
    (NativeHistory.restart row).keys 1 = .deleted ∧
    (NativeHistory.restart row).dropped 1 = true ∧
    (∀ p, ¬ SegmentOpenable (NativeHistory.restart row) 1 p) ∧
    (∀ T k (c : Cipher Nat), (NativeHistory.restart row).RecordOf 1 c →
      (NativeHistory.restart row).keys T = .live k → ¬ Opens k c) ∧
    (∀ p, liveRead (NativeHistory.restart row) 1 p = none) ∧
    (NativeHistory.restart row).keys 2 = .live 2 ∧
    (NativeHistory.restart row).dropped 2 = false ∧
    (NativeHistory.restart row).lost 2 = none ∧
    suffix row = [row 4,row 5,row 6,row 7,row 8,row 9,row 10,row 11,row 12,row 13] :=
  ⟨live_drop_admitted row catalog,
   rfl,
   NativePublication.won row catalog,
   NativeHistory.drop_steps row,
   NativeHistory.resume_steps row,
   rfl,
   rfl,
   rfl,
   fun _ => key_deleted_not_openable rfl,
   fun _ _ _ hc hk => ks_drop_erases (NativeHistory.reachable row) (.inl rfl) hc hk,
   predecessor_liveRead_none row,
   rfl,
   rfl,
   rfl,
   suffix_eq row⟩

/-- Concrete specialization to `NativeHistory.atLsn`: binds archived point 2 to the authorization
    frame, live point 12 to the terminal frame, and suffix `4..13` to the ten surviving successor
    frames, while the bounded checkpoint root holds `none` beyond physical position 3. -/
theorem concrete_atLsn_points :
    archived NativeHistory.atLsn = some (some ⟨1, 2, 42, .authorization, 40, 0, 41, 100, 3⟩) ∧
    live NativeHistory.atLsn = some (some ⟨2, 12, 52, .terminal, 43, 120, 51, 200, 13⟩) ∧
    suffix NativeHistory.atLsn = ((NativeHistory.frames.drop 3).take 10).map some ∧
    (NativeHistory.root NativeHistory.atLsn).root 12 = none ∧
    (NativeHistory.root NativeHistory.atLsn).root 15 = none := by
  refine ⟨archived_eq NativeHistory.atLsn, live_eq NativeHistory.atLsn, ?_, rfl, rfl⟩
  rw [suffix_eq NativeHistory.atLsn] <;> rfl

end

#print axioms suffix_eq
#print axioms archived_position
#print axioms live_position
#print axioms wrong_leaf_refused
#print axioms substituted_pack_refused
#print axioms sibling_path_rejected
#print axioms local_chain_verified
#print axioms drop_refusals
#print axioms retired_successor
#print axioms concrete_atLsn_points

end RTDB.System.Multi.RetirementA
