import Logkeeper.Settlement
import RTDB.System.Multi.NativeHistory

set_option autoImplicit false

namespace RTDB.System.Multi.RetirementA

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export _root_.Logkeeper.Plain
open _root_.Logkeeper.Composition
open RecoveredImage

noncomputable section

/-! RTDB segment retirement, oldest-first drop admission, journal settlement,
    derived seal-pack publication, and point-read routing on the corrected native
    recording (segment 1 sealed at 3 with packets 1 and 2–3, successor segment 2
    base 4, six catalog files 5–10, RootPublish at 11, live terminal/sibling 12–13,
    claim/mark 14–15).

    Premises, cited by id from the `spec/rtdb.allium` Premise ledger:
    - X-1 for authenticated batch seals, Merkle and chain commitments and the
      opening codecs (`Archive.cut` returns keyless openings, not encrypted row
      payload bytes).
    - X-2 for tagged root-register publication. Head observation is the LK-9
      reader rule, not an external premise.
    - X-3, through LK-4, for the committed log, and X-8 for root objects, pack
      objects, the manifest and the ledger.
    - X-9 for two-region key tombstones, for fresh operational reads only.
      `packKey ≠ K_S` is a hypothesis of this module, not an environment premise.
    - X-7 for the recorded lease deadline and reader floor.
    The queried branch carries no declared loss: a scope restriction of this
    module, not X-4. X-5 is not used, since these reads take no lease.
    No real-time lease-lapse or liveness claim is made. -/

variable {R D : Type}

/-! ## Retirement ledger, lease distinction, and oldest-first tail sweep -/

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

/-- Whether wall/witnessed time `now` has reached the recorded key-lease deadline.
    Dropping a segment and settling its journal does NOT imply lease expiry. -/
def leaseExpired (now leaseUntil : Nat) : Bool :=
  decide (leaseUntil ≤ now)

theorem ledger_settlement (lease : Nat) :
    beginLedger .absent = .pending ∧
    settleLedger (beginLedger .absent) .pending = .pending ∧
    settleLedger (beginLedger .absent) (.retired lease) = .settled lease ∧
    settleLedger .absent (.retired lease) = .absent ∧
    settleLedger .withdrawn (.retired lease) = .withdrawn ∧
    leaseExpired 50 90 = false ∧
    leaseExpired 90 90 = true :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- A fenced segment extent eligible for oldest-first tail retirement. -/
structure TailSegment where
  id : Nat
  base : Nat
  «end» : Nat
  deriving DecidableEq

inductive StepDisposition where
  | dropped
  | stillNeeded
  | pending
  deriving DecidableEq

/-- `segment_log.rs::drop_covered`: attempts fenced tail segments oldest-first,
    stopping at the first segment above `min cpThrough dropLimit` or returning
    `stillNeeded` / `pending`. -/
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

/-- Result of `segments.query(segment)` on an active-segment `Refusal::NotFound`
    (`database_scope.rs:2625-2633`). -/
inductive QueryAnswer where
  | committed (commitPos : Nat)
  | notFound
  | outage
  deriving DecidableEq

/-- Fresh `Hot` direct successor evidence inspected on unpinned active puncture
    (`commitment.rs::classify_active_puncture`). -/
structure DirectSuccessor where
  sameDb : Bool
  predId : Nat
  predBase : Nat
  predEnd : Nat
  succBase : Nat
  verifiedContinuation : Bool
  deriving DecidableEq

/-- Keeper response for a nominated segment read. -/
inductive KeeperAnswer (R : Type) where
  | held (opening : R)
  | uncommitted
  | trimmed (trimBase : Nat)
  | notFound (activeQuery : QueryAnswer)
  | declaredLoss
  | outage
  | punctured (key : KeyHomeStatus) (freshHead : Option DirectSuccessor)

/-- Archive pack lookup outcome: `none` = absent; `some none` = wrong genesis or tampered
    opening; `some (some r)` = verified opening matching nominated genesis (when nominated). -/
abbrev ArchiveOutcome (R : Type) := Option (Option R)

/-- Typed outcome of `cut_evidence` / `follower_cut_evidence` routing and pinned reads. -/
inductive PointOutcome (R : Type) where
  | held (opening : R)
  | uncommitted
  | releasedMissingPack
  | declaredLoss
  | failClosed

/-- What a point read can decide of the claim "position p is held" (`Logkeeper.Settlement`). -/
inductive PointDecision (R : Type) where
  | held (opening : R)
  | released
  deriving DecidableEq

/-- A point read in the settlement order. `uncommitted` and `failClosed` are not yet (`pending`): a reader polling
    ahead of the writer reads `uncommitted` and then `held`, and a decision there would join to `revoked`, a false
    incident (`PointOutcome.Control.uncommitted_as_a_decision_raises_a_false_incident`). `declaredLoss` is the top, which lane 03's
    loss frontier (`Settlement.Frontier.survives_iff`) bounds. The two pending arms stay distinct in `PointOutcome`
    because the router's statements name them (only `uncommitted` falls through to a late archive pack); they are one
    verdict and two reasons, not two decisions. -/
def PointOutcome.verdict : PointOutcome R → _root_.Logkeeper.Settlement.Verdict (PointDecision R)
  | .held r => .decided (.held r)
  | .uncommitted => .pending
  | .releasedMissingPack => .decided .released
  | .declaredLoss => .revoked
  | .failClosed => .pending

/-- A held read is raised by a later read only to the same opening or to a declared loss: never to `released`. -/
theorem PointOutcome.held_raised_only_by_loss [DecidableEq R] {r : R} {o : PointOutcome R}
    (h : _root_.Logkeeper.Settlement.Verdict.le (PointOutcome.verdict (.held r)) o.verdict) :
    o = .held r ∨ o = .declaredLoss := by
  rcases _root_.Logkeeper.Settlement.Verdict.decided_le h with e | e <;> cases o <;>
    simp_all [PointOutcome.verdict]

namespace PointOutcome.Control

/-- 06's hardest counterexample: `uncommitted` read as a decision (`absent`) joins with a later `held` to the top. -/
inductive Eager where
  | held (opening : Nat)
  | released
  | absent
  deriving DecidableEq

def eager : PointOutcome Nat → _root_.Logkeeper.Settlement.Verdict Eager
  | .held r => .decided (.held r)
  | .uncommitted => .decided .absent
  | .releasedMissingPack => .decided .released
  | .declaredLoss => .revoked
  | .failClosed => .pending

theorem uncommitted_as_a_decision_raises_a_false_incident :
    _root_.Logkeeper.Settlement.Verdict.join (eager .uncommitted) (eager (.held 3)) = .revoked ∧
      _root_.Logkeeper.Settlement.Verdict.join (PointOutcome.verdict (R := Nat) .uncommitted)
        (PointOutcome.verdict (.held 3)) = .decided (.held 3) := by
  decide

end PointOutcome.Control

/-- Resolves a stale active nomination (`segmentEnd = none`) on `Refusal::Punctured`
    for unpinned point readers only (`commitment.rs::classify_active_puncture`). -/
def resolvedEndOnPuncture (segId segBase atPos : Nat)
    (segmentEnd : Option Nat) (freshHead : Option DirectSuccessor) : Option Nat :=
  match segmentEnd with
  | some e => some e
  | none =>
    match freshHead with
    | some s =>
      if s.sameDb && s.predId == segId && s.predBase == segBase &&
          s.verifiedContinuation && decide (segBase ≤ atPos) &&
          decide (atPos ≤ s.predEnd) && decide (s.succBase = s.predEnd + 1) then
        some s.predEnd
      else none
    | none => none

/-- Pinned reader (`commitment.rs::observed_frame`): has NO fresh head read on active
    puncture and NO archive pack fallback route. -/
def classifyPinnedRead (atPos : Nat) (segmentEnd : Option Nat)
    (keeper : KeeperAnswer R) : PointOutcome R :=
  match keeper with
  | .held r => .held r
  | .uncommitted => .uncommitted
  | .trimmed trimBase =>
    if decide (atPos < trimBase) then .releasedMissingPack else .failClosed
  | .notFound activeQuery =>
    match segmentEnd with
    | some e => if decide (e < atPos) then .uncommitted else .declaredLoss
    | none =>
      match activeQuery with
      | .committed c => if decide (c < atPos) then .uncommitted else .declaredLoss
      | .notFound => .declaredLoss
      | .outage => .failClosed
  | .declaredLoss => .declaredLoss
  | .outage => .failClosed
  | .punctured key _ =>
    match segmentEnd, key with
    | none, _ => .failClosed
    | some _, .tombstoned => .releasedMissingPack
    | some _, .live => .declaredLoss
    | some _, .missing => .declaredLoss
    | some _, .unsettled => .failClosed
    | some _, .inaccessible => .failClosed

private def fallbackAfterNone (missOutcome : PointOutcome R) (lateKept : ArchiveOutcome R) :
    PointOutcome R :=
  match lateKept with
  | some (some r) => .held r
  | some none => .failClosed
  | none => missOutcome

/-- Unpinned point-evidence router matching `cut_evidence.rs:134-172` and `follower_cut_evidence`:
    1. Archive-first (`belowLogFloor || !seated`) checks `earlyKept`; on a miss (`none`) it
       continues rather than stopping, so a seated live read or later `lateKept` can answer.
    2. When seated, runs the unpinned live read (`commitment.rs::retained_frame` /
       `acknowledged_frame`) including `segments.query` on active `NotFound` and direct
       `Hot` successor resolution on active `Punctured`.
    3. Only `Uncommitted` and authentic `Released` (`Trimmed` / two-region `Dropped`) fall
       through to fresh `lateKept`; `Lost` and fail-closed errors never consult `lateKept`. -/
def routePointRead (belowLogFloor seated : Bool) (segId segBase atPos : Nat)
    (segmentEnd : Option Nat) (earlyKept : ArchiveOutcome R)
    (keeper : KeeperAnswer R) (lateKept : ArchiveOutcome R) : PointOutcome R :=
  match (if belowLogFloor || !seated then earlyKept else none) with
  | some (some r) => .held r
  | some none => .failClosed
  | none =>
    if !seated then
      fallbackAfterNone .releasedMissingPack lateKept
    else
      match keeper with
      | .held r => .held r
      | .uncommitted => fallbackAfterNone .uncommitted lateKept
      | .trimmed trimBase =>
        if decide (atPos < trimBase) then fallbackAfterNone .releasedMissingPack lateKept
        else .failClosed
      | .notFound activeQuery =>
        match segmentEnd with
        | some e =>
          if decide (e < atPos) then fallbackAfterNone .uncommitted lateKept
          else .declaredLoss
        | none =>
          match activeQuery with
          | .committed c =>
            if decide (c < atPos) then fallbackAfterNone .uncommitted lateKept
            else .declaredLoss
          | .notFound => .declaredLoss
          | .outage => .failClosed
      | .declaredLoss => .declaredLoss
      | .outage => .failClosed
      | .punctured key freshHead =>
        match resolvedEndOnPuncture segId segBase atPos segmentEnd freshHead, key with
        | none, _ => .failClosed
        | some _, .tombstoned => fallbackAfterNone .releasedMissingPack lateKept
        | some _, .live => .declaredLoss
        | some _, .missing => .declaredLoss
        | some _, .unsettled => .failClosed
        | some _, .inaccessible => .failClosed

theorem point_race_controls (r : R) :
    let succ : DirectSuccessor := ⟨true, 1, 1, 3, 4, true⟩
    let race := routePointRead (R := R) false true 1 1 2 none none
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
    -- Pinned `observed_frame` has no fresh head read and no archive fallback route.
    classifyPinnedRead (R := R) 2 none (.punctured .tombstoned (some succ)) = .failClosed ∧
    classifyPinnedRead (R := R) 2 (some 3) (.punctured .tombstoned (some succ)) = .releasedMissingPack ∧
    -- Active `NotFound` consults `segments.query`: above commit is uncommitted (can hit `lateKept`),
    -- at-or-below commit or `NotFound` is declared loss, query outage fails closed.
    race (.notFound (.committed 1)) none = .uncommitted ∧
    race (.notFound (.committed 1)) (some (some r)) = .held r ∧
    race (.notFound (.committed 2)) (some (some r)) = .declaredLoss ∧
    race (.notFound .notFound) (some (some r)) = .declaredLoss ∧
    race (.notFound .outage) (some (some r)) = .failClosed ∧
    -- Archive-first hit answers without querying live loss; archive-first miss continues to live/lateKept.
    routePointRead (R := R) true true 1 1 2 none (some (some r)) .declaredLoss none = .held r ∧
    routePointRead (R := R) true true 1 1 2 none none (.punctured .tombstoned (some succ))
      (some (some r)) = .held r ∧
    routePointRead (R := R) false false 1 1 2 none none .declaredLoss (some (some r)) = .held r :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-! ## Authenticated vectors, derived pre-drop pack, and archive manifest -/

open Classical

/-- Original signed batch vector for predecessor segment 1, singleton birth packet 1 (`batch1`). -/
theorem birthVector (row : Nat → R) :
    PacketOpening.SignedVector NativeHistory.hash (NativeHistory.signed row)
      ⟨NativeHistory.oldGen.writer, 1, NativeHistory.oldGen.base⟩
      (NativeHistory.batch1 row) [row 1] :=
  ⟨List.mem_cons_of_mem _ List.mem_cons_self, rfl, (show 1 - 0 ≤ 4096 by decide), rfl, NativeHistory.hashedVector _ _⟩

/-- Original signed batch vector for predecessor segment 1, packet 2–3 (`batch3`).
    X-1 interprets `NativeHistory.signed` at the original writer signing event. -/
theorem oldVector (row : Nat → R) :
    PacketOpening.SignedVector NativeHistory.hash (NativeHistory.signed row)
      ⟨NativeHistory.oldGen.writer, 1, NativeHistory.oldGen.base⟩
      (NativeHistory.batch3 row) [row 2, row 3] :=
  ⟨NativeHistory.oldSigned row, rfl, (show 3 - 1 ≤ 4096 by decide), rfl, NativeHistory.hashedVector _ _⟩

/-- Original signed batch vector for successor segment 2, packet 12–13 (`batch13`). -/
theorem liveVector (row : Nat → R) :
    PacketOpening.SignedVector NativeHistory.hash (NativeHistory.signed row)
      ⟨NativeHistory.liveGen.writer, 2, NativeHistory.liveGen.base⟩
      (NativeHistory.batch13 row) [row 12, row 13] :=
  ⟨NativeHistory.liveSigned row, rfl, (show 13 - 11 ≤ 4096 by decide), rfl, NativeHistory.hashedVector _ _⟩

abbrev Issued (R : Type) := Nat → Nat → BatchSeal (NativeHistory.Digest R) → Prop

/-- Pre-drop build of a seal pack slice from a sealed segment while its wrapping key `K_S` is
    still live (`cut_evidence.rs::keep_packs`). Binds every opening slot to `s.log S` and to
    the original signed batch vector before `dropKey` runs. -/
structure PreDropBuild (issued : Issued R) (s : Sys Nat Nat R Nat) (S : Nat) (g : Genesis Nat Nat)
    (first last : Nat) (batch : BatchSeal (NativeHistory.Digest R)) (openings : List R) : Prop where
  gen : s.gen S = some g
  keyLive : ∃ k, s.keys S = .live k
  sealed : ∃ sr, s.sealed S = some sr ∧ last ≤ sr.E
  span : g.base ≤ first ∧ first = batch.previousLast + 1 ∧ batch.last = last ∧ first ≤ last
  fromLog : ∀ (i : Nat) (hi : i < openings.length), openings[i]'hi = s.log S (first + i)
  vector : PacketOpening.SignedVector NativeHistory.hash issued
    ⟨g.writer, S, g.base⟩ batch openings

/-- Keyless seal-pack evidence built from segment 1 while `K_1` was live and stored under a
    separate publication key (`packKey ≠ 1`). `Archive.cut` supplies the keyless opening and
    batch inclusion witness, not encrypted row payload bytes. -/
structure Pack (R : Type) where
  writer : Nat
  segment : Nat
  base : Nat
  packKey : Nat
  batch : BatchSeal (NativeHistory.Digest R)
  openings : List R

def Pack.Valid (row : Nat → R) (p : Pack R) : Prop :=
  p.writer = NativeHistory.oldGen.writer ∧
  p.segment = 1 ∧
  p.base = NativeHistory.oldGen.base ∧
  p.packKey ≠ 1 ∧
  PacketOpening.SignedVector NativeHistory.hash (NativeHistory.signed row)
    ⟨p.writer, p.segment, p.base⟩ p.batch p.openings

/-- Pre-drop pack for birth packet 1–1 derived from `(NativeHistory.published row).log 1`. -/
def birthPack (row : Nat → R) : Pack R :=
  ⟨NativeHistory.oldGen.writer, 1, NativeHistory.oldGen.base, 100,
   NativeHistory.batch1 row, [(NativeHistory.published row).log 1 1]⟩

/-- Pre-drop pack for authorization+sibling packet 2–3 derived from `(NativeHistory.published row).log 1`. -/
def pack (row : Nat → R) : Pack R :=
  ⟨NativeHistory.oldGen.writer, 1, NativeHistory.oldGen.base, 101,
   NativeHistory.batch3 row,
   [(NativeHistory.published row).log 1 2, (NativeHistory.published row).log 1 3]⟩

theorem build_birthPack (row : Nat → R) :
    PreDropBuild (NativeHistory.signed row) (NativeHistory.published row) 1 NativeHistory.oldGen 1 1
      (birthPack row).batch (birthPack row).openings := by
  refine ⟨rfl, ⟨1, rfl⟩, ⟨NativeHistory.«seal», rfl, show 1 ≤ 3 by decide⟩,
    ⟨show 1 ≤ 1 by decide, rfl, rfl, show 1 ≤ 1 by decide⟩, ?_, birthVector row⟩
  intro i hi
  change i < 1 at hi
  have : i = 0 := by omega
  subst this
  rfl

theorem build_pack (row : Nat → R) :
    PreDropBuild (NativeHistory.signed row) (NativeHistory.published row) 1 NativeHistory.oldGen 2 3
      (pack row).batch (pack row).openings := by
  refine ⟨rfl, ⟨1, rfl⟩, ⟨NativeHistory.«seal», rfl, show 3 ≤ 3 by decide⟩,
    ⟨show 1 ≤ 2 by decide, rfl, rfl, show 2 ≤ 3 by decide⟩, ?_, oldVector row⟩
  intro i hi
  change i < 2 at hi
  have casesI : i = 0 ∨ i = 1 := by omega
  rcases casesI with rfl | rfl <;> rfl

theorem birthPack_valid (row : Nat → R) : (birthPack row).Valid row :=
  ⟨rfl, rfl, rfl, show (100 : Nat) ≠ 1 by decide, (build_birthPack row).vector⟩

theorem pack_valid (row : Nat → R) : (pack row).Valid row :=
  ⟨rfl, rfl, rfl, show (101 : Nat) ≠ 1 by decide, (build_pack row).vector⟩

/-- Archive publication entry (`cut_evidence.rs:616-619`, `seal_archive.rs`):
    pack object stored -> publication key names published -> manifest indexed,
    bounded below by `retiredThrough` (restorable floor expiry). -/
structure PublishedPack (R : Type) where
  objectStored : Bool
  keysPublished : Bool
  manifestIndexed : Bool
  retiredThrough : Nat
  first : Nat
  last : Nat
  data : Pack R

def PublishedPack.readableAt (pp : PublishedPack R) (pos : Nat) : Bool :=
  pp.objectStored && pp.keysPublished && pp.manifestIndexed &&
    decide (pp.retiredThrough < pos) && decide (pp.first ≤ pos) && decide (pos ≤ pp.last)

def publishedBirthPack (row : Nat → R) : PublishedPack R :=
  ⟨true, true, true, 0, 1, 1, birthPack row⟩

def publishedPack (row : Nat → R) : PublishedPack R :=
  ⟨true, true, true, 0, 2, 3, pack row⟩

/-- Complete manifest coverage of segment `seg`'s extent `[seg.base ..= seg.«end»]`:
    every physical position in the segment is readable from a published, valid pack
    for `seg` derived pre-drop from `s`. Prevents a partial slice (e.g. `batch1` alone)
    from authorizing a full segment drop. -/
def ManifestCovers (issued : Issued R) (s : Sys Nat Nat R Nat) (g : Genesis Nat Nat)
    (seg : TailSegment) (manifest : List (PublishedPack R)) : Prop :=
  s.gen seg.id = some g ∧ seg.base = g.base ∧ seg.base ≤ seg.«end» ∧
  ∀ p, seg.base ≤ p → p ≤ seg.«end» →
    ∃ pp ∈ manifest,
      pp.readableAt p = true ∧
      pp.data.segment = seg.id ∧
      pp.data.writer = g.writer ∧ pp.data.base = g.base ∧
      (∃ key, s.keys seg.id = .live key ∧ pp.data.packKey ≠ key) ∧
      PreDropBuild issued s seg.id g pp.first pp.last pp.data.batch pp.data.openings

theorem seg1_manifest_covers (row : Nat → R) :
    ManifestCovers (NativeHistory.signed row) (NativeHistory.published row) NativeHistory.oldGen ⟨1, 1, 3⟩
      [publishedBirthPack row, publishedPack row] := by
  refine ⟨rfl, rfl, show 1 ≤ 3 by decide, ?_⟩
  intro p lo hi
  have casesP (n : Nat) (_ : 1 ≤ n) (_ : n ≤ 3) : n = 1 ∨ n = 2 ∨ n = 3 := by omega
  rcases casesP p lo hi with rfl | rfl | rfl
  · exact ⟨publishedBirthPack row, List.mem_cons_self, rfl, rfl,
      rfl, rfl, ⟨1, rfl, show (100 : Nat) ≠ 1 by decide⟩, build_birthPack row⟩
  · exact ⟨publishedPack row, List.mem_cons_of_mem _ List.mem_cons_self, rfl, rfl,
      rfl, rfl, ⟨1, rfl, show (101 : Nat) ≠ 1 by decide⟩, build_pack row⟩
  · exact ⟨publishedPack row, List.mem_cons_of_mem _ List.mem_cons_self, rfl, rfl,
      rfl, rfl, ⟨1, rfl, show (101 : Nat) ≠ 1 by decide⟩, build_pack row⟩

/-- Neither shortening the nominated extent nor relabelling a signed
    packet supplies the original predecessor manifest. -/
theorem manifest_substitutions (row : Nat → R) :
    let covers := ManifestCovers (NativeHistory.signed row) (NativeHistory.published row) NativeHistory.oldGen
    let wrong := { publishedPack row with data := { pack row with base := 2 } }
    ¬ covers ⟨1, 2, 3⟩ [publishedPack row] ∧
    ¬ covers ⟨1, 1, 3⟩ [publishedBirthPack row, wrong] := by
  constructor
  · intro h
    exact (show (2 : Nat) ≠ 1 by decide) h.2.1
  · intro h
    obtain ⟨pp, mem, readable, _, _, base, _⟩ :=
      h.2.2.2 2 (show 1 ≤ 2 by decide) (show 2 ≤ 3 by decide)
    rcases List.mem_cons.mp mem with rfl | tail
    · change false = true at readable
      cases readable
    · rcases List.mem_cons.mp tail with rfl | empty
      · exact (show (2 : Nat) ≠ 1 by decide) base
      · cases empty

/-- Read-time point opening verifier parameterized by an arbitrary observed signature
    predicate `authentic` and keyless opening projection `project : R → O` (separating
    opening verification from full application payload bytes). -/
def verifyPointOpening {O : Type} (project : R → O)
    (authentic : Nat → Nat → BatchSeal (NativeHistory.Digest R) → Prop)
    (header : Path.PublicHeader Nat) (b : BatchSeal (NativeHistory.Digest R))
    (pos : Nat) (openings : List R) (path : Path.Witness (NativeHistory.Digest R)) :
    Option O :=
  if ∃ r, openings[pos - (b.previousLast + 1)]? = some r ∧
      Path.Verifies NativeHistory.hash authentic header b pos r path then
    (openings[pos - (b.previousLast + 1)]?).map project
  else none

def archiveReadAt (row : Nat → R) (pos : Nat) : Option (Pack R) → Option R
  | none => none
  | some p =>
    if p.Valid row ∧ p.batch.previousLast < pos ∧ pos ≤ p.batch.last then
      p.openings[pos - (p.batch.previousLast + 1)]?
    else none

/-- Reads position `pos` through a published manifest entry; refuses unindexed,
    key-unpublished, unstored, or floor-expired entries before verifying the pack. -/
def manifestReadAt (row : Nat → R) (pos : Nat) (pp : PublishedPack R) : Option R :=
  match pp.readableAt pos with
  | true => archiveReadAt row pos (some pp.data)
  | false => none

def archiveRead (row : Nat → R) (kept : Option (Pack R)) : Option R :=
  archiveReadAt row 2 kept

def archived (row : Nat → R) : Option R :=
  manifestReadAt row 2 (publishedPack row)

theorem missing (row : Nat → R) : archiveRead row none = none := rfl

theorem present (row : Nat → R) : archiveRead row (some (pack row)) = archived row := rfl

theorem archived_eq (row : Nat → R) : archived row = some (row 2) := by
  change (if (pack row).Valid row ∧ (pack row).batch.previousLast < 2 ∧ 2 ≤ (pack row).batch.last
    then (pack row).openings[2 - ((pack row).batch.previousLast + 1)]? else none) = some (row 2)
  have ok : (pack row).Valid row ∧ (pack row).batch.previousLast < 2 ∧ 2 ≤ (pack row).batch.last :=
    ⟨pack_valid row, (NativeHistory.old_held row).2.1, (NativeHistory.old_held row).2.2⟩
  rw [ite_eq_left ok] <;> rfl

/-- No pack is readable before object upload, key-name publication, or manifest indexing,
    nor after restorable-floor expiry (`retiredThrough ≥ pos`). -/
theorem publication_lifecycle_refusals (row : Nat → R) :
    manifestReadAt row 2 { publishedPack row with objectStored := false } = none ∧
    manifestReadAt row 2 { publishedPack row with keysPublished := false } = none ∧
    manifestReadAt row 2 { publishedPack row with manifestIndexed := false } = none ∧
    manifestReadAt row 2 { publishedPack row with retiredThrough := 2 } = none ∧
    archiveRead row (some (birthPack row)) = none := by
  refine ⟨rfl, rfl, rfl, rfl, ?_⟩
  dsimp only [archiveRead, archiveReadAt]
  refine ite_eq_right ?_
  rintro ⟨_, _, hle⟩
  change (2 : Nat) ≤ 1 at hle
  omega

/-! ## Operational live reads, surviving successor suffix, and 01 openings -/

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
  rw [ite_eq_left ⟨lo, live_committed_le row hi⟩]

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

/-- Keyless opening projection verified from the pre-drop pack under `PacketOpening.Position`. -/
theorem archived_opening_projected {O : Type} (row : Nat → R) (project : R → O) :
    ∃ path : Path.Witness (NativeHistory.Digest R), path.index = 0 ∧
      verifyPointOpening project (NativeHistory.signed row)
        ⟨NativeHistory.oldGen.writer, 1, NativeHistory.oldGen.base⟩
        (NativeHistory.batch3 row) 2 (pack row).openings path = some (project (row 2)) := by
  obtain ⟨_, path, point, idx⟩ := archived_position row
  refine ⟨path, idx, ?_⟩
  unfold verifyPointOpening
  have ok : ∃ r, (pack row).openings[2 - ((NativeHistory.batch3 row).previousLast + 1)]? = some r ∧
      Path.Verifies NativeHistory.hash (NativeHistory.signed row)
        ⟨NativeHistory.oldGen.writer, 1, NativeHistory.oldGen.base⟩
        (NativeHistory.batch3 row) 2 r path :=
    ⟨row 2, rfl, point.verified⟩
  rw [ite_eq_left ok] <;> rfl

/-! ## Pack tampering, sibling replay, and segment-local chain verification -/

theorem wrong_leaf_refused (row : Nat → R) (bad : R) (diff : bad ≠ row 2) :
    archiveRead row (some { pack row with openings := [bad, row 3] }) = none := by
  dsimp only [archiveRead, archiveReadAt]
  refine ite_eq_right ?_
  rintro ⟨⟨_, _, _, _, vec⟩, _, _⟩
  have eq := (oldVector row).unique NativeHistory.free vec
  exact diff (List.cons.inj eq).1.symm

theorem wrong_sibling_refused (row : Nat → R) (bad : R) (diff : bad ≠ row 3) :
    archiveRead row (some { pack row with openings := [row 2, bad] }) = none := by
  dsimp only [archiveRead, archiveReadAt]
  refine ite_eq_right ?_
  rintro ⟨⟨_, _, _, _, vec⟩, _, _⟩
  have eq := (oldVector row).unique NativeHistory.free vec
  exact diff (List.cons.inj (List.cons.inj eq).2).1.symm

theorem substituted_pack_refused (row : Nat → R) (otherRoot : NativeHistory.Digest R)
    (diffRoot : otherRoot ≠ (NativeHistory.batch3 row).plainRoot) :
    archiveRead row (some { pack row with segment := 2 }) = none ∧
    archiveRead row (some { pack row with packKey := 1 }) = none ∧
    archiveRead row (some { pack row with
      batch := { NativeHistory.batch3 row with plainRoot := otherRoot } }) = none := by
  refine ⟨?_, ?_, ?_⟩
  · dsimp only [archiveRead, archiveReadAt]
    refine ite_eq_right ?_
    rintro ⟨⟨_, hseg, _, _, _⟩, _, _⟩
    exact (show (2 : Nat) ≠ 1 by decide) hseg
  · dsimp only [archiveRead, archiveReadAt]
    refine ite_eq_right ?_
    rintro ⟨⟨_, _, _, hkey, _⟩, _, _⟩
    exact hkey rfl
  · dsimp only [archiveRead, archiveReadAt]
    refine ite_eq_right ?_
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

/-! ## Disjoint Hot vs Cold retirement gates, coupled dropTail, and race theorem -/

/-- Live-writer retirement gate (`flush.rs::drop_prepared_segments`, `segment_log.rs::drop_covered`,
    `CollectionRecords::drop_journalled_segment`): requires an actual installed `Hot` successor
    (`succId ≠ seg.id`, no `seg.id + 1` assumption), exact sealed predecessor `E = seg.end`,
    verified covering checkpoint backed by the promoted 03 register winner at `cp.through`,
    reader floor coverage, no older pending drop, live `K_S`, and complete pre-drop manifest
    coverage of `[seg.base ..= seg.end]`. -/
structure LiveDropGate (issued : Issued R) (catalog : D) (s : Sys Nat Nat R Nat)
    (seg : TailSegment) (gPred : Genesis Nat Nat) (succId : Nat)
    (cp : Checkpoint (NativeHistory.Digest R) R) (regAt : Nat → Register D)
    (readerFloor : Nat) (olderPending : Bool) (manifest : List (PublishedPack R)) : Prop where
  isHot : s.head = .hot succId
  distinctSucc : succId ≠ seg.id
  succInstalled : ∃ gSucc t, s.gen succId = some gSucc ∧ s.installed succId = some t ∧
    gSucc.base = seg.«end» + 1
  sealed : ∃ sr, s.sealed seg.id = some sr ∧ sr.E = seg.«end»
  cpEvidence : cp.evidence = .sealed seg.id
  cpExact : cp.through = seg.«end»
  verifiedCp : cp.Verified NativeHistory.link NativeHistory.seed s
  promoted : (regAt cp.through).winner = some catalog
  readerCovered : seg.«end» ≤ readerFloor
  noOlderPending : olderPending = false
  keyLive : ∃ k, s.keys seg.id = .live k
  manifestCovered : ManifestCovers issued s gPred seg manifest

/-- Parked (`Cold`) retirement gate: requires actual `Head.cold cp.through cp.root` provenance
    bound to the exact sealed segment and verified checkpoint, and the register's selection of
    the parked catalog at that cut. No publication or cover row is asked for. It still enforces
    reader floor, oldest-first order, live key, and complete pre-drop manifest coverage. -/
structure ParkedDropGate (issued : Issued R) (catalog : D) (s : Sys Nat Nat R Nat)
    (seg : TailSegment) (gPred : Genesis Nat Nat)
    (cp : Checkpoint (NativeHistory.Digest R) R) (regAt : Nat → Register D)
    (readerFloor : Nat) (olderPending : Bool) (manifest : List (PublishedPack R)) : Prop where
  isCold : s.head = .cold cp.through cp.root
  sealed : ∃ sr, s.sealed seg.id = some sr ∧ sr.E = seg.«end»
  cpEvidence : cp.evidence = .sealed seg.id
  cpExact : cp.through = seg.«end»
  verifiedCp : cp.Verified NativeHistory.link NativeHistory.seed s
  promoted : (regAt cp.through).winner = some catalog
  readerCovered : seg.«end» ≤ readerFloor
  noOlderPending : olderPending = false
  keyLive : ∃ k, s.keys seg.id = .live k
  manifestCovered : ManifestCovers issued s gPred seg manifest

/-- Live (`Hot`) and parked (`Cold`) drop authority are strictly disjoint on every state. -/
theorem hot_cold_gates_disjoint (row : Nat → R) (catalog parked : D) (s : Sys Nat Nat R Nat)
    (seg : TailSegment) (gPred : Genesis Nat Nat) (succId : Nat)
    (cp : Checkpoint (NativeHistory.Digest R) R) (regAt parkedAt : Nat → Register D)
    (readerFloor : Nat) (olderPending : Bool) (manifest : List (PublishedPack R))
    (hLive : LiveDropGate (NativeHistory.signed row) catalog s seg gPred succId cp regAt readerFloor olderPending manifest) :
    ¬ ParkedDropGate (NativeHistory.signed row) parked s seg gPred cp parkedAt readerFloor olderPending manifest := by
  intro hParked
  have eq := hLive.isHot.symm.trans hParked.isCold
  cases eq

/-- On the actual `Hot` recording `NativeHistory.published row`, the parked Cold gate is refused. -/
theorem hot_refuses_parked_gate (row : Nat → R) (parked : D)
    (seg : TailSegment) (gPred : Genesis Nat Nat)
    (cp : Checkpoint (NativeHistory.Digest R) R) (regAt : Nat → Register D)
    (readerFloor : Nat) (olderPending : Bool) (manifest : List (PublishedPack R)) :
    ¬ ParkedDropGate (NativeHistory.signed row) parked (NativeHistory.published row) seg gPred cp
        regAt readerFloor olderPending manifest := by
  intro hParked
  have eq : Head.hot 2 = Head.cold cp.through cp.root := hParked.isCold
  cases eq

theorem live_drop_admitted (row : Nat → R) (catalog : D) :
    LiveDropGate (NativeHistory.signed row) catalog (NativeHistory.published row) ⟨1, 1, 3⟩ NativeHistory.oldGen 2
      (NativeHistory.root row)
      (NativePublication.record row catalog (.afterSwap [.current])).localRoots
      3 false [publishedBirthPack row, publishedPack row] :=
  ⟨rfl, show (2 : Nat) ≠ 1 by decide, ⟨NativeHistory.liveGen, NativeHistory.installedAt, rfl, rfl, rfl⟩,
   ⟨NativeHistory.«seal», rfl, rfl⟩, rfl, rfl, NativeHistory.verified row,
   NativePublication.won row catalog, Nat.le_refl 3, rfl, ⟨1, rfl⟩, seg1_manifest_covers row⟩

/-- The extra committed control only extends segment 2. Transfer the
predecessor manifest by projecting its actual key, seal and log fields. -/
private theorem coverage_manifest (row : Nat → R) :
    ManifestCovers (NativeHistory.signed row) (NativeHistory.coverageState row) NativeHistory.oldGen
      ⟨1, 1, 3⟩ [publishedBirthPack row, publishedPack row] := by
  obtain ⟨gen, base, span, all⟩ := seg1_manifest_covers row
  refine ⟨gen, base, span, ?_⟩
  intro p lo hi
  obtain ⟨pack, mem, ready, seg, writer, start, key, build⟩ := all p lo hi
  exact ⟨pack, mem, ready, seg, writer, start, key,
    ⟨build.gen, build.keyLive, build.sealed, build.span, build.fromLog, build.vector⟩⟩

/-- Gate the first key effect on the reconstructed register. A partial
collection leaves the second effect available under the same checkpoint. -/
theorem positioned_retirement (row : Nat → R) (digest : Nat)
    (decode : R → Option NativePublication.Positioned.Section)
    (pub : decode (row 11) = some (.publish ⟨3, digest⟩ 43))
    (cov : decode (row 12) = some (.cover ⟨3, digest⟩ 11)) :
    ∃ r, NativePublication.Positioned.restore row decode = some r ∧
      LiveDropGate (NativeHistory.signed row) digest (NativeHistory.coverageState row)
        ⟨1, 1, 3⟩ NativeHistory.oldGen 2 (NativeHistory.root row) r.localRoots
        3 false [publishedBirthPack row, publishedPack row] ∧
      Steps NativeHistory.link NativeHistory.seed (NativeHistory.coverageState row) (NativeHistory.keyDropped row) ∧
      ∃ t, Step NativeHistory.link NativeHistory.seed (NativeHistory.keyDropped row) t ∧
        history t 11 = row 11 ∧ history t 12 = row 12 := by
  obtain ⟨rebuilt, gate, _⟩ := NativePublication.Positioned.restore_exact row digest decode pub cov
  exact ⟨_, rebuilt,
    ⟨rfl, show (2 : Nat) ≠ 1 by decide, ⟨NativeHistory.liveGen, NativeHistory.installedAt, rfl, rfl, rfl⟩,
      ⟨NativeHistory.«seal», rfl, rfl⟩, rfl, rfl, NativeHistory.coverage_verified row,
      gate, Nat.le_refl 3, rfl, ⟨1, rfl⟩, coverage_manifest row⟩,
    NativeHistory.release_steps row, NativeHistory.resume_release row⟩

/-- Withheld 03 publication, lagging reader floor, pending older segment, absent manifest,
    or a partial manifest covering only `batch1` (`1..1`, omitting `2..3`) each block live drop. -/
theorem drop_refusals (row : Nat → R) (catalog : D) :
    (¬ LiveDropGate (NativeHistory.signed row) catalog (NativeHistory.published row) ⟨1, 1, 3⟩ NativeHistory.oldGen 2
        (NativeHistory.root row)
        (NativePublication.record row catalog (.afterSwap [.armed, .owed])).localRoots
        3 false [publishedBirthPack row, publishedPack row]) ∧
    (¬ LiveDropGate (NativeHistory.signed row) catalog (NativeHistory.published row) ⟨1, 1, 3⟩ NativeHistory.oldGen 2
        (NativeHistory.root row)
        (NativePublication.record row catalog (.afterSwap [.current])).localRoots
        2 false [publishedBirthPack row, publishedPack row]) ∧
    (¬ LiveDropGate (NativeHistory.signed row) catalog (NativeHistory.published row) ⟨1, 1, 3⟩ NativeHistory.oldGen 2
        (NativeHistory.root row)
        (NativePublication.record row catalog (.afterSwap [.current])).localRoots
        3 true [publishedBirthPack row, publishedPack row]) ∧
    (¬ LiveDropGate (NativeHistory.signed row) catalog (NativeHistory.published row) ⟨1, 1, 3⟩ NativeHistory.oldGen 2
        (NativeHistory.root row)
        (NativePublication.record row catalog (.afterSwap [.current])).localRoots
        3 false []) ∧
    (¬ LiveDropGate (NativeHistory.signed row) catalog (NativeHistory.published row) ⟨1, 1, 3⟩ NativeHistory.oldGen 2
        (NativeHistory.root row)
        (NativePublication.record row catalog (.afterSwap [.current])).localRoots
        3 false [publishedBirthPack row]) := by
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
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
    obtain ⟨_, hmem, _⟩ := g.manifestCovered.2.2.2 2 (show 1 ≤ 2 by decide) (show 2 ≤ 3 by decide)
    cases hmem
  · intro g
    obtain ⟨pp, hmem, hread, _⟩ := g.manifestCovered.2.2.2 2 (show 1 ≤ 2 by decide) (show 2 ≤ 3 by decide)
    have hpp : pp = publishedBirthPack row := by
      rcases List.mem_cons.mp hmem with rfl | hnil
      · rfl
      · cases hnil
    subst hpp
    change false = true at hread
    cases hread

/-- Disposition of a single journalled drop attempt driven directly by gate admission
    and regional key-home acknowledgement (`CollectionRecords::drop_journalled_segment`). -/
def journalledDisposition (admitted : Prop) (prior : LedgerState) (ack : LedgerAck) :
    StepDisposition × LedgerState :=
  if admitted then
    let next := settleLedger (beginLedger prior) ack
    match next with
    | .settled _ => (.dropped, next)
    | _ => (.pending, next)
  else (.stillNeeded, prior)

theorem gated_tail_and_journal (row : Nat → R) (catalog : D) (lease : Nat) :
    let gate := LiveDropGate (NativeHistory.signed row) catalog (NativeHistory.published row) ⟨1, 1, 3⟩
      NativeHistory.oldGen 2 (NativeHistory.root row)
      (NativePublication.record row catalog (.afterSwap [.current])).localRoots
      3 false [publishedBirthPack row, publishedPack row]
    let seg1 : TailSegment := ⟨1, 1, 3⟩
    let seg2 : TailSegment := ⟨2, 4, 11⟩
    let settledRun := journalledDisposition gate .absent (.retired lease)
    let pendingRun := journalledDisposition gate .absent .pending
    let blockedRun := journalledDisposition False .absent (.retired lease)
    settledRun = (.dropped, .settled lease) ∧
    pendingRun = (.pending, .pending) ∧
    blockedRun = (.stillNeeded, .absent) ∧
    dropTail 11 11 (fun s => if s.id == 1 then pendingRun.1 else .dropped) [seg1, seg2] = [] ∧
    dropTail 11 11 (fun s => if s.id == 1 then settledRun.1 else .dropped) [seg1, seg2] = [1, 2] := by
  have hGate := live_drop_admitted row catalog
  have hSettled : journalledDisposition
      (LiveDropGate (NativeHistory.signed row) catalog (NativeHistory.published row) ⟨1, 1, 3⟩
        NativeHistory.oldGen 2 (NativeHistory.root row)
        (NativePublication.record row catalog (.afterSwap [.current])).localRoots
        3 false [publishedBirthPack row, publishedPack row])
      .absent (.retired lease) = (.dropped, .settled lease) := by
    unfold journalledDisposition
    rw [ite_eq_left hGate] <;> rfl
  have hPending : journalledDisposition
      (LiveDropGate (NativeHistory.signed row) catalog (NativeHistory.published row) ⟨1, 1, 3⟩
        NativeHistory.oldGen 2 (NativeHistory.root row)
        (NativePublication.record row catalog (.afterSwap [.current])).localRoots
        3 false [publishedBirthPack row, publishedPack row])
      .absent .pending = (.pending, .pending) := by
    unfold journalledDisposition
    rw [ite_eq_left hGate] <;> rfl
  have hBlocked : journalledDisposition False .absent (.retired lease) = (.stillNeeded, .absent) := by
    unfold journalledDisposition
    rw [ite_eq_right (show ¬ False from fun h => h)]
  refine ⟨hSettled, hPending, hBlocked, ?_, ?_⟩
  · rw [hPending] <;> rfl
  · rw [hSettled] <;> rfl

/-- Coupled retirement, 03 winner, gated `dropTail`/journal settlement, cryptographic erasure
    of segment 1 (`¬ SegmentOpenable`, `¬ Opens`), absence of operational predecessor reads,
    and surviving successor-only suffix `4..13` (polymorphic in `D`, no `DecidableEq`). -/
theorem retired_successor (row : Nat → R) (catalog : D) (lease : Nat) :
    LiveDropGate (NativeHistory.signed row) catalog (NativeHistory.published row) ⟨1, 1, 3⟩ NativeHistory.oldGen 2
      (NativeHistory.root row)
      (NativePublication.record row catalog (.afterSwap [.current])).localRoots
      3 false [publishedBirthPack row, publishedPack row] ∧
    NativePublication.publicationGate (NativePublication.record row catalog (.afterSwap [.current])) ∧
    (NativePublication.register row catalog).winner = some catalog ∧
    Steps NativeHistory.link NativeHistory.seed (NativeHistory.published row) (NativeHistory.retired row) ∧
    Steps NativeHistory.link NativeHistory.seed (NativeHistory.retired row) (NativeHistory.restart row) ∧
    journalledDisposition
      (LiveDropGate (NativeHistory.signed row) catalog (NativeHistory.published row) ⟨1, 1, 3⟩ NativeHistory.oldGen 2
        (NativeHistory.root row)
        (NativePublication.record row catalog (.afterSwap [.current])).localRoots
        3 false [publishedBirthPack row, publishedPack row])
      .absent (.retired lease) = (.dropped, .settled lease) ∧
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
   (gated_tail_and_journal row catalog lease).1,
   rfl,
   rfl,
   fun _ => key_deleted_not_openable rfl,
   fun _ _ _ hc hk => ks_drop_erases (NativeHistory.reachable row) (.inl rfl) hc hk,
   predecessor_liveRead_none row,
   rfl,
   rfl,
   rfl,
   suffix_eq row⟩

/-- Coupled active-puncture race theorem: starts with a stale unpinned active nomination
    (`segmentEnd = none`, archive initially absent), retires segment 1 under `LiveDropGate` +
    `drop_steps` + `publishedPack`, then routes the stale read through direct `Hot` successor
    verification and fresh archive lookup to `some (row 2)` tied to `PacketOpening.Position`,
    while missing pack refuses and tampered leaf fails closed. -/
theorem coupled_active_puncture_race (row : Nat → R) (catalog : D) (bad : R) (diff : bad ≠ row 2) :
    let succ : DirectSuccessor := ⟨true, 1, 1, 3, 4, true⟩
    let staleRead := routePointRead (R := R) false true 1 1 2 none none
      (.punctured .tombstoned (some succ))
    let keptValid : ArchiveOutcome R := some (manifestReadAt row 2 (publishedPack row))
    let keptTampered : ArchiveOutcome R :=
      some (archiveRead row (some { pack row with openings := [bad, row 3] }))
    LiveDropGate (NativeHistory.signed row) catalog (NativeHistory.published row) ⟨1, 1, 3⟩ NativeHistory.oldGen 2
      (NativeHistory.root row)
      (NativePublication.record row catalog (.afterSwap [.current])).localRoots
      3 false [publishedBirthPack row, publishedPack row] ∧
    (NativeHistory.restart row).keys 1 = .deleted ∧
    (NativeHistory.restart row).dropped 1 = true ∧
    staleRead keptValid = .held (row 2) ∧
    staleRead none = .releasedMissingPack ∧
    staleRead keptTampered = .failClosed ∧
    ∃ path, PacketOpening.Position NativeHistory.link NativeHistory.seed
      NativeHistory.hash (NativeHistory.signed row)
      (NativeHistory.restart row) (NativeHistory.restart row)
      1 NativeHistory.oldGen (NativeHistory.oldPackets row)
      2 (NativeHistory.batch3 row) (row 2) path ∧ path.index = 0 := by
  obtain ⟨hArch, path, pt, idx⟩ := archived_position row
  have hBad := wrong_leaf_refused row bad diff
  refine ⟨live_drop_admitted row catalog, rfl, rfl, ?_, rfl, ?_, path, pt, idx⟩
  · change fallbackAfterNone .releasedMissingPack (some (archived row)) = .held (row 2)
    rw [hArch] <;> rfl
  · change fallbackAfterNone .releasedMissingPack
      (some (archiveRead row (some { pack row with openings := [bad, row 3] }))) = .failClosed
    rw [hBad] <;> rfl

/-- Digest-specific binding through `NativePublication.Names`: derives the winning register
    from the committed `RootPublish` frame at `history (published row) 11` via `fromRecord`,
    feeds it into `LiveDropGate`, and excludes any rival catalog `other ≠ catalog`. -/
theorem named_retirement (row : Nat → R) (catalog other : D) (diff : other ≠ catalog)
    (decodeRoot : R → Option (Nat × Nat × D))
    (names : NativePublication.Names row catalog decodeRoot) :
    NativePublication.fromRecord row decodeRoot = some (NativePublication.register row catalog) ∧
    ¬ NativePublication.Names row other decodeRoot ∧
    (NativePublication.fromRecord row decodeRoot).bind Register.winner ≠ some other ∧
    LiveDropGate (NativeHistory.signed row) catalog (NativeHistory.published row) ⟨1, 1, 3⟩ NativeHistory.oldGen 2
      (NativeHistory.root row)
      (NativePublication.record row catalog (.afterSwap [.current])).localRoots
      3 false [publishedBirthPack row, publishedPack row] :=
  ⟨(NativePublication.bound row catalog decodeRoot names).1,
   (NativePublication.only_catalog row catalog decodeRoot names other diff).1,
   (NativePublication.only_catalog row catalog decodeRoot names other diff).2,
   live_drop_admitted row catalog⟩

/-- Concrete specialization to `NativeHistory.atLsn`: binds archived point 2 to the authorization
    frame, live point 12 to the terminal frame, suffix `4..13` to the surviving successor frames,
    `RootPublish` at 11 via `NativePublication.Names`, and confirms `(root atLsn)` is `none`
    beyond position 3. -/
theorem concrete_atLsn_points :
    let decodeAtLsn : Option Schedule.Frame → Option (Nat × Nat × Nat) := fun
      | some f => match f.kind with
        | .rootPublish through frontier => some (through, frontier, 43)
        | _ => none
      | none => none
    NativePublication.Names NativeHistory.atLsn 43 decodeAtLsn ∧
    NativePublication.fromRecord NativeHistory.atLsn decodeAtLsn =
      some (NativePublication.register NativeHistory.atLsn 43) ∧
    archived NativeHistory.atLsn = some (some ⟨1, 2, 42, .authorization, 40, 0, 41, 100, 3⟩) ∧
    live NativeHistory.atLsn = some (some ⟨2, 12, 52, .terminal, 43, 120, 51, 200, 13⟩) ∧
    suffix NativeHistory.atLsn = ((NativeHistory.frames.drop 3).take 10).map some ∧
    (NativeHistory.root NativeHistory.atLsn).root 12 = none ∧
    (NativeHistory.root NativeHistory.atLsn).root 15 = none := by
  let decodeAtLsn : Option Schedule.Frame → Option (Nat × Nat × Nat) := fun
    | some f => match f.kind with
      | .rootPublish through frontier => some (through, frontier, 43)
      | _ => none
    | none => none
  have hNames : NativePublication.Names NativeHistory.atLsn 43 decodeAtLsn := rfl
  refine ⟨hNames, (NativePublication.bound NativeHistory.atLsn 43 decodeAtLsn hNames).1,
    archived_eq NativeHistory.atLsn, live_eq NativeHistory.atLsn, ?_, rfl, rfl⟩
  rw [suffix_eq NativeHistory.atLsn] <;> rfl

/-! ## Projection at the evidence boundary

Here NativeHistory is instantiated on the public commitment domain alone.
X-1 interprets each value as the commitment of the encoded opening, including
the database bound by the issuer and the signed header coordinates.
The signature predicate denotes the verifier on supplied tokens.
The producer uses the schedule to prove those tokens were issued.
No application decoder, operation, grant or plaintext enters the reader. -/

set_option maxRecDepth 16384

structure PublicOpening where
  database : Nat
  version : Nat
  time : Nat
  commitment : Nat
  deriving DecidableEq

structure PublicPoint where
  segment : Nat
  writer : Nat
  base : Nat
  position : Nat
  previousLast : Nat
  last : Nat
  bound : Nat
  opening : PublicOpening
  deriving DecidableEq

abbrev PublicDigest := NativeHistory.Digest PublicOpening

def readPoint (auth : Issued PublicOpening) (S : Nat) (g : Genesis Nat Nat) (p : Nat)
    (b : BatchSeal PublicDigest) (path : Path.Witness PublicDigest)
    (selected : Option PublicOpening) : Option PublicPoint :=
  selected.bind fun o =>
    if b.last ≤ g.lastAllowed ∧ Path.Verifies NativeHistory.hash auth
        ⟨g.writer, S, g.base⟩ b p o path then
      some ⟨S, g.writer, g.base, p, b.previousLast, b.last, b.commit, o⟩
    else none

/-- Only the evidence owner uses the commitment vector to obtain siblings. -/
def selectedPath (b : BatchSeal PublicDigest) (p : Nat)
    (cs : List PublicOpening) : Path.Witness PublicDigest :=
  let i := p - (b.previousLast + 1)
  let leaves := (atPositions (b.previousLast + 1) cs).map fun e =>
    NativeHistory.hash (R := PublicOpening) (.leaf e.1 e.2)
  ⟨i, (Path.cache (NativeHistory.hash (R := PublicOpening)) leaves).siblings i⟩

def checkedPoint (auth : Issued PublicOpening) (S : Nat) (g : Genesis Nat Nat)
    (p : Nat) (b : BatchSeal PublicDigest) (cs : List PublicOpening)
    (selected : Option PublicOpening) : Option PublicPoint :=
  if PacketOpening.SignedVector NativeHistory.hash auth ⟨g.writer,S,g.base⟩ b cs ∧
      cs[p - (b.previousLast + 1)]? = selected then
    readPoint auth S g p b (selectedPath b p cs) selected
  else none

def archivePoint (auth : Issued PublicOpening) (S : Nat) (g : Genesis Nat Nat)
    (p : Nat) (pp : PublishedPack PublicOpening) : Option PublicPoint :=
  let pack := pp.data
  if pp.readableAt p && pack.segment == S && pack.writer == g.writer &&
      pack.base == g.base && pp.first == pack.batch.previousLast + 1 && pp.last == pack.batch.last then
    checkedPoint auth S g p pack.batch pack.openings
      pack.openings[p - (pack.batch.previousLast + 1)]?
  else none

def keeperPoint (auth : Issued PublicOpening) (s : Sys Nat Nat PublicOpening Nat)
    (S : Nat) (g : Genesis Nat Nat) (p : Nat)
    (b : BatchSeal PublicDigest) (cs : List PublicOpening) : Option PublicPoint :=
  if s.gen S = some g ∧ Committed s S b.last then
    checkedPoint auth S g p b cs (liveRead s S p)
  else none

section Point
variable {auth : Issued PublicOpening} {s : Sys Nat Nat PublicOpening Nat}
  {S p tip ti : Nat} {g : Genesis Nat Nat} {b : BatchSeal PublicDigest}
  {packets : List (BatchSeal PublicDigest)} {cs : List PublicOpening}
  {o : PublicOpening} {path : Path.Witness PublicDigest}

theorem point_from_packet
    (point : PacketOpening.Position NativeHistory.link NativeHistory.seed NativeHistory.hash
      auth s s S g packets p b o path)
    (vector : PacketOpening.SignedVector NativeHistory.hash auth ⟨g.writer,S,g.base⟩ b cs)
    (bounded : b.last ≤ g.lastAllowed) :
    checkedPoint auth S g p b cs (some o) =
      some ⟨S,g.writer,g.base,p,b.previousLast,b.last,b.commit,o⟩ := by
  obtain ⟨⟨idx, entry⟩, _, siblings, _⟩ := point.batch_agrees NativeHistory.free vector
  have offset := point.offset
  have same : path = selectedPath b p cs := by
    dsimp only [selectedPath]
    rw [← offset, ← siblings]
  have slot : cs[p - (b.previousLast + 1)]? = some o := by
    rw [List.getElem?_eq_getElem idx, entry]
  unfold checkedPoint
  rw [ite_eq_left ⟨vector,slot⟩, ← same]
  simp only [readPoint, Option.bind_some]
  rw [ite_eq_left ⟨bounded, point.verified⟩]

theorem point_refusals
    (point : PacketOpening.Position NativeHistory.link NativeHistory.seed NativeHistory.hash
      auth s s S g packets p b o path)
    (wrong : PublicOpening) (different : wrong ≠ o) (other : BatchSeal PublicDigest)
    (changed : other.commit ≠ b.commit) :
    readPoint auth S g p b path none = none ∧
    readPoint auth S g p b path (some wrong) = none ∧
    readPoint auth S g p b { path with index := path.index + 1 } (some o) = none ∧
    readPoint auth S g p other path (some o) ≠
      some ⟨S,g.writer,g.base,p,b.previousLast,b.last,b.commit,o⟩ := by
  refine ⟨rfl, ?_, ?_, ?_⟩
  · simp only [readPoint, Option.bind_some]
    exact ite_eq_right (fun h => different (point.unique _ _ h.2))
  · simp only [readPoint, Option.bind_some]
    exact ite_eq_right (fun h => Path.missing_index_control point.verified h.2)
  · intro equal
    simp only [readPoint, Option.bind_some] at equal
    split at equal
    · exact changed (congrArg PublicPoint.bound (Option.some.inj equal))
    · cases equal

theorem keeper_vector_refused
    (valid : PacketOpening.SignedVector NativeHistory.hash auth ⟨g.writer,S,g.base⟩ b cs)
    (other : List PublicOpening) (changed : other ≠ cs) :
    keeperPoint auth s S g p b other = none := by
  unfold keeperPoint
  split
  · unfold checkedPoint
    refine ite_eq_right ?_
    intro h
    exact changed (h.1.unique NativeHistory.free valid)
  · rfl

private theorem fromLive
    (reach : Reachable NativeHistory.link NativeHistory.seed s)
    (gen : s.gen S = some g) (installed : s.installed S = some ti)
    (run : PacketRun NativeHistory.link NativeHistory.seed (s.log S) (g.base - 1) tip packets)
    (held : PacketRun.Holds packets p b) (committed : Committed s S b.last)
    (vector : PacketOpening.SignedVector NativeHistory.hash auth ⟨g.writer,S,g.base⟩ b cs)
    (bounded : b.last ≤ g.lastAllowed) (unlost : s.lost S = none)
    (key : s.keys S = .live S) (kept : s.dropped S = false)
    (selected : ∀ i : p - (b.previousLast + 1) < cs.length, cs[p - (b.previousLast + 1)]'i = s.log S p) :
    keeperPoint auth s S g p b cs =
      some ⟨S,g.writer,g.base,p,b.previousLast,b.last,b.commit,s.log S p⟩ := by
  obtain ⟨i,q,pt⟩ := PacketOpening.live_position NativeHistory.injective reach NativeHistory.free
    gen installed run held committed vector Steps.refl unlost
  rw [selected i] at pt
  unfold keeperPoint
  rw [ite_eq_left ⟨gen, committed⟩]
  obtain ⟨m,hm,v,hv,admit⟩ := committed
  have here : Committed s S p :=
    ⟨m,hm,v,hv,fun k h y => Nat.le_trans held.2.2 (admit k h y)⟩
  have lo : g.base ≤ p := Nat.le_trans pt.accepted.1.1 held.2.1
  unfold liveRead
  rw [gen, key, kept, unlost]
  change checkedPoint auth S g p b cs (if g.base ≤ p ∧ Committed s S p then some (s.log S p) else none) = _
  rw [ite_eq_left ⟨lo,here⟩]
  exact point_from_packet pt vector bounded

end Point

open NativeHistory in
def originalPoints (row : Nat → PublicOpening) : List (Option PublicPoint) :=
  [archivePoint (signed row) 1 oldGen 2 (publishedPack row),
   keeperPoint (signed row) (restart row) 2 liveGen 12 (batch13 row) [row 12, row 13],
   keeperPoint (extendedSigned row) (finalState row) 2 liveGen 14 (batch14 row) [row 14],
   keeperPoint (extendedSigned row) (finalState row) 2 liveGen 15 (batch15 row) [row 15]]

open NativeHistory in
theorem originalPoints_eq (row : Nat → PublicOpening) :
    originalPoints row =
      [some ⟨1,1,1,2,1,3,1,row 2⟩, some ⟨2,2,4,12,11,13,11,row 12⟩,
       some ⟨2,2,4,14,13,14,13,row 14⟩, some ⟨2,2,4,15,14,15,14,row 15⟩] := by
  obtain ⟨_,_,pt,_⟩ := archived_position row
  have auth : archivePoint (signed row) 1 oldGen 2 (publishedPack row) =
      some ⟨1,1,1,2,1,3,1,row 2⟩ :=
    point_from_packet pt (oldVector row) (show 3 ≤ 7 by decide)
  have terminal := fromLive (reachable row) (live_gen row) (live_installed row) (live_run row)
    (live_held row) (committed row) (liveVector row) (show 13 ≤ 15 by decide)
    rfl rfl rfl (fun _ => rfl)
  have reach := (extension row).reachable (reachable row)
  have gen : (finalState row).gen 2 = some liveGen := rfl
  have installed : (finalState row).installed 2 = some installedAt := rfl
  have claim := fromLive (auth := extendedSigned row) (p := 14) (b := batch14 row)
    (cs := [row 14]) reach gen installed (extended_run row)
    ⟨List.mem_cons_of_mem _ List.mem_cons_self, show 13 < 14 by decide, Nat.le_refl 14⟩ (dispatch row).1
    ⟨claimSigned row, rfl, show 1 ≤ 4096 by decide, rfl, NativeHistory.hashedVector _ _⟩ (show 14 ≤ 15 by decide) rfl rfl rfl (fun _ => rfl)
  have mark := fromLive (auth := extendedSigned row) (p := 15) (b := batch15 row)
    (cs := [row 15]) reach gen installed (extended_run row)
    ⟨List.mem_cons_self, show 14 < 15 by decide, Nat.le_refl 15⟩ (dispatch row).2.1
    ⟨markSigned row, rfl, show 1 ≤ 4096 by decide, rfl, NativeHistory.hashedVector _ _⟩ (show 15 ≤ 15 by decide) rfl rfl rfl (fun _ => rfl)
  unfold originalPoints
  rw [auth, terminal, claim, mark] <;> rfl

open NativeHistory.Alt in
def alternatePack (row : Nat → R) : PublishedPack R :=
  ⟨true,true,true,0,2,2,⟨1,1,1,101,batch2 row,[(applied row).log 1 2]⟩⟩

open NativeHistory.Alt in
def alternatePoints (row : Nat → PublicOpening) : List (Option PublicPoint) :=
  [archivePoint (signed row) 1 NativeHistory.oldGen 2 (alternatePack row),
   keeperPoint (signed row) (restart row) 3 liveGen 16 (batch16 row) [row 16],
   keeperPoint (signed row) (finalState row) 3 liveGen 18 (batch18 row) [row 18],
   keeperPoint (signed row) (finalState row) 3 liveGen 19 (batch19 row) [row 19]]

private theorem earlierCommit {s : Sys Nat Nat R Nat} {S p last : Nat}
    (hi : p ≤ last) (committed : Committed s S last) : Committed s S p := by
  obtain ⟨g, gen, q, quorum, admit⟩ := committed
  exact ⟨g,gen,q,quorum,fun k h y => Nat.le_trans hi (admit k h y)⟩

open NativeHistory.Alt in
theorem alternatePoints_eq (row : Nat → PublicOpening) :
    alternatePoints row =
      [some ⟨1,1,1,2,1,2,1,row 2⟩, some ⟨3,3,12,16,15,16,15,row 16⟩,
       some ⟨3,3,12,18,17,18,17,row 18⟩, some ⟨3,3,12,19,18,19,18,row 19⟩] := by
  have old : (restart row).gen 1 = some NativeHistory.oldGen := rfl
  have fenced : (restart row).sealed 1 = some firstSeal := rfl
  have held : PacketRun.Holds (oldPackets row) 2 (batch2 row) :=
    ⟨List.mem_cons_self, show 1 < 2 by decide, Nat.le_refl 2⟩
  have vec : PacketOpening.SignedVector NativeHistory.hash (signed row)
      ⟨1,1,1⟩ (batch2 row) [row 2] :=
    ⟨authSigned row,rfl,show 1 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩
  obtain ⟨_,_,pt⟩ := PacketOpening.sealed_position NativeHistory.injective (reachable row)
    NativeHistory.free old fenced (old_run row) held vec Steps.refl
  have auth : archivePoint (signed row) 1 NativeHistory.oldGen 2 (alternatePack row) =
      some ⟨1,1,1,2,1,2,1,row 2⟩ := point_from_packet pt vec (show 2 ≤ 7 by decide)
  have gen : (restart row).gen 3 = some liveGen := rfl
  have installed : (restart row).installed 3 = some 63 := rfl
  have terminal := fromLive (auth := signed row) (p := 16) (b := batch16 row)
    (cs := [row 16]) (reachable row) gen installed (live_run row)
    ⟨List.mem_cons_of_mem _ List.mem_cons_self, show 15 < 16 by decide, Nat.le_refl 16⟩
    (earlierCommit (show 16 ≤ 17 by decide) (committed row))
    ⟨terminalSigned row,rfl,show 1 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩ (show 16 ≤ 23 by decide)
    rfl rfl rfl (fun _ => rfl)
  have reach := (extension row).reachable (reachable row)
  have finalGen : (finalState row).gen 3 = some liveGen := rfl
  have finalInstalled : (finalState row).installed 3 = some 63 := rfl
  have claim := fromLive (auth := signed row) (p := 18) (b := batch18 row)
    (cs := [row 18]) reach finalGen finalInstalled (extended_run row)
    ⟨List.mem_cons_of_mem _ List.mem_cons_self, show 17 < 18 by decide, Nat.le_refl 18⟩ (dispatch row).1
    ⟨claimSigned row,rfl,show 1 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩ (show 18 ≤ 23 by decide)
    rfl rfl rfl (fun _ => rfl)
  have mark := fromLive (auth := signed row) (p := 19) (b := batch19 row)
    (cs := [row 19]) reach finalGen finalInstalled (extended_run row)
    ⟨List.mem_cons_self, show 18 < 19 by decide, Nat.le_refl 19⟩ (dispatch row).2.1
    ⟨markSigned row,rfl,show 1 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩ (show 19 ≤ 23 by decide)
    rfl rfl rfl (fun _ => rfl)
  unfold alternatePoints
  rw [auth, terminal, claim, mark] <;> rfl

open NativeHistory.Alt in
theorem terminal_substitution (row : Nat → PublicOpening) (wrong : PublicOpening)
    (diff : wrong ≠ row 16) :
    keeperPoint (signed row) (restart row) 3 liveGen 16 (batch16 row) [] = none ∧
    keeperPoint (signed row) (restart row) 3 liveGen 16 (batch16 row) [wrong] = none := by
  have valid : PacketOpening.SignedVector NativeHistory.hash (signed row)
      ⟨liveGen.writer,3,liveGen.base⟩ (batch16 row) [row 16] :=
    ⟨terminalSigned row,rfl,show 1 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩
  exact ⟨keeper_vector_refused valid [] (by simp),
    keeper_vector_refused valid [wrong] (fun h => diff (List.cons.inj h).1)⟩

open NativeHistory.Alt in
def alternateSuffix (row : Nat → R) : List R :=
  [12,13,14,15,16,17].filterMap (liveRead (restart row) 3)

open NativeHistory.Alt in
theorem alternateSuffix_eq (row : Nat → R) :
    alternateSuffix row = [row 12,row 13,row 14,row 15,row 16,row 17] := by
  have read (p : Nat) (lo : 12 ≤ p) (hi : p ≤ 17) :
      liveRead (restart row) 3 p = some ((restart row).log 3 p) := by
    unfold liveRead
    change (if (12 : Nat) ≤ p ∧ Committed (restart row) 3 p then some ((restart row).log 3 p) else none) = _
    rw [ite_eq_left ⟨lo, earlierCommit hi (committed row)⟩]
  unfold alternateSuffix
  rw [filterMap_cons_some _ 12 _ _ (read 12 (by decide) (by decide)),
      filterMap_cons_some _ 13 _ _ (read 13 (by decide) (by decide)),
      filterMap_cons_some _ 14 _ _ (read 14 (by decide) (by decide)),
      filterMap_cons_some _ 15 _ _ (read 15 (by decide) (by decide)),
      filterMap_cons_some _ 16 _ _ (read 16 (by decide) (by decide)),
      filterMap_cons_some _ 17 _ _ (read 17 (by decide) (by decide))] <;> rfl

/-! Each pack is cut from its issuer before erasure.
The manifest uses increasing physical order while PacketRun puts the last packet first.
The packet slice represents a range inside a pack, even if several slices share a file and publication key. -/

def storedSlice (s : Sys Nat Nat R Nat) (S : Nat) (g : Genesis Nat Nat)
    (b : BatchSeal (NativeHistory.Digest R)) : PublishedPack R :=
  let first := b.previousLast + 1
  let openings := (List.range (b.last - b.previousLast)).map fun i => s.log S (first + i)
  ⟨true,true,true,0,first,b.last,⟨g.writer,S,g.base,100 + S,b,openings⟩⟩

def archiveRun (s : Sys Nat Nat R Nat) (S : Nat) (g : Genesis Nat Nat)
    (packets : List (BatchSeal (NativeHistory.Digest R))) :=
  packets.reverse.map (storedSlice s S g)

theorem manifest_of_run {s : Sys Nat Nat R Nat} {S : Nat} {g : Genesis Nat Nat}
    {issued : Issued R} {sr : SealRec Nat} {packets : List (BatchSeal (NativeHistory.Digest R))}
    (gen : s.gen S = some g) (fenced : s.sealed S = some sr) (key : s.keys S = .live S)
    (positive : 0 < g.base) (nonempty : g.base ≤ sr.E)
    (run : PacketRun NativeHistory.link NativeHistory.seed (s.log S) (g.base - 1) sr.E packets)
    (vectors : ∀ b ∈ packets, PacketOpening.SignedVector NativeHistory.hash issued
      ⟨g.writer,S,g.base⟩ b (storedSlice s S g b).data.openings) :
    ManifestCovers issued s g ⟨S,g.base,sr.E⟩ (archiveRun s S g packets) := by
  refine ⟨gen, rfl, nonempty, ?_⟩
  intro p lo hi
  change g.base ≤ p at lo
  obtain ⟨b, ⟨mem,lower,upper⟩, _⟩ := run.cover (p := p) (by omega) hi
  obtain ⟨accepted, covered, grows⟩ := run.bounds.2 b mem
  have base := accepted.1.1
  refine ⟨storedSlice s S g b, List.mem_map.mpr ⟨b,List.mem_reverse.mpr mem,rfl⟩,
    ?_, rfl, rfl, rfl, ⟨S,key,show 100 + S ≠ S by omega⟩,
    gen, ⟨S,key⟩, ⟨sr,fenced,covered⟩,
    ⟨show g.base ≤ b.previousLast + 1 by omega,rfl,rfl,grows⟩, ?_, vectors b mem⟩
  · have pos : 0 < p := by omega
    simp [PublishedPack.readableAt, storedSlice, pos, upper, show b.previousLast + 1 ≤ p from lower]
  · intro i h
    simp [storedSlice]

open NativeHistory.Alt in
def firstManifest (row : Nat → R) :=
  archiveRun (applied row) 1 NativeHistory.oldGen (oldPackets row)

open NativeHistory.Alt in
def middleManifest (row : Nat → R) :=
  archiveRun (applied row) 2 middleGen (middlePackets row)

open NativeHistory.Alt in
def parkPackets (row : Nat → R) := [batch15 row, batch14 row, batch12 row]

open NativeHistory.Alt in
def parkManifest (row : Nat → R) :=
  archiveRun (retired row) 3 liveGen (parkPackets row)

open NativeHistory.Alt in
theorem archive_before_park (row : Nat → R) :
    (retired row).head = .hot 3 ∧ (retired row).sealed 3 = none ∧
    (retired row).keys 3 = .live 3 ∧
    Steps NativeHistory.link NativeHistory.seed (retired row) (cold row) ∧
    (cold row).head = .cold (coldRoot row).through (coldRoot row).root ∧
    parkManifest row = archiveRun (cold row) 3 liveGen (parkPackets row) :=
  ⟨rfl,rfl,rfl,cold_steps row,rfl,rfl⟩

section AlternateRetirement
open NativeHistory.Alt

theorem alternate_manifests (row : Nat → R) :
    ManifestCovers (signed row) (applied row) NativeHistory.oldGen ⟨1,1,2⟩ (firstManifest row) ∧
    ManifestCovers (signed row) (applied row) middleGen ⟨2,3,11⟩ (middleManifest row) ∧
    alternatePack row ∈ firstManifest row := by
  refine ⟨?_, ?_, List.mem_cons_of_mem _ List.mem_cons_self⟩
  · apply manifest_of_run (s := applied row) (S := 1) (g := NativeHistory.oldGen) (issued := signed row) (sr := firstSeal) (packets := oldPackets row) rfl rfl rfl
      (show 0 < 1 by decide) (show 1 ≤ 2 by decide) (old_run row)
    intro b mem
    have issued : signed row 1 1 b := List.mem_append.mpr (.inr (List.mem_append.mpr
      (.inr (List.mem_map.mpr ⟨b,mem,rfl⟩))))
    simp only [oldPackets, List.mem_cons, List.not_mem_nil, or_false] at mem
    rcases mem with rfl | rfl <;> exact ⟨issued,rfl,show 1 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩
  · apply manifest_of_run (s := applied row) (S := 2) (g := middleGen) (issued := signed row) (sr := middleSeal) (packets := middlePackets row) rfl rfl rfl
      (show 0 < 3 by decide) (show 3 ≤ 11 by decide) (middle_run row)
    intro b mem
    have issued : signed row 2 2 b := List.mem_append.mpr (.inr (List.mem_append.mpr
      (.inl (List.mem_map.mpr ⟨b,mem,rfl⟩))))
    simp only [middlePackets, List.mem_cons, List.not_mem_nil, or_false] at mem
    rcases mem with rfl | rfl | rfl | rfl
    · exact ⟨issued,rfl,show 1 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩
    · exact ⟨issued,rfl,show 6 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩
    · exact ⟨issued,rfl,show 1 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩
    · exact ⟨issued,rfl,show 1 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩

private theorem parkRun (row : Nat → R) :
    PacketRun NativeHistory.link NativeHistory.seed ((cold row).log 3) 11 15 (parkPackets row) :=
  .append (batch15 row)
    (.append (batch14 row)
      (.append (batch12 row) .start (show 11 < 12 by decide) rfl rfl)
      (show 12 < 14 by decide) rfl rfl)
    (show 14 < 15 by decide) rfl rfl

theorem parked_manifest (row : Nat → R) :
    ManifestCovers (signed row) (cold row) liveGen ⟨3,12,15⟩ (parkManifest row) := by
  rw [(archive_before_park row).2.2.2.2.2]
  apply manifest_of_run (s := cold row) (S := 3) (g := liveGen) (issued := signed row) (sr := coldSeal) (packets := parkPackets row) rfl rfl rfl
    (show 0 < 12 by decide) (show 12 ≤ 15 by decide) (parkRun row)
  intro b mem
  have full : b ∈ extendedPackets row := List.mem_cons_of_mem _ (List.mem_cons_of_mem _
    (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ mem)))
  have issued : signed row 3 3 b := List.mem_append.mpr (.inl (List.mem_map.mpr ⟨b,full,rfl⟩))
  simp only [parkPackets, List.mem_cons, List.not_mem_nil, or_false] at mem
  rcases mem with rfl | rfl | rfl
  · exact ⟨issued,rfl,show 1 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩
  · exact ⟨issued,rfl,show 2 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩
  · exact ⟨issued,rfl,show 1 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩

/-- The immediate predecessor fixes the frontier.
An earlier segment additionally needs its own seal, adjacent installed successor
and complete manifest under the same live authority. -/
def hotTail (row : Nat → R) (prior catalog : D) (floor : Nat)
    (first middle : List (PublishedPack R)) : Prop :=
  LiveDropGate (signed row) catalog (applied row) ⟨2,3,11⟩ middleGen 3
    (root row) (NativePublication.alternateRoots row prior catalog) floor false middle ∧
  (applied row).sealed 1 = some firstSeal ∧ firstSeal.E + 1 = middleGen.base ∧
  (applied row).installed 2 = some firstSeal.time ∧ firstSeal.E ≤ (root row).through ∧
  ManifestCovers (signed row) (applied row) NativeHistory.oldGen ⟨1,1,2⟩ first

theorem alternate_retirement (row : Nat → R) (prior catalog : D)
    (decode : R → Option (Nat × Nat × D)) (names : NativePublication.AlternateNames row prior catalog decode)
    (lease : Nat) :
    let gate := hotTail row prior catalog 11 (firstManifest row) (middleManifest row)
    let attempt := fun ack => (journalledDisposition gate .absent ack).1
    let tail : List TailSegment := [⟨1,1,2⟩,⟨2,3,11⟩]
    NativePublication.alternateFromRecord row decode =
      some (NativePublication.alternateRegister row prior catalog) ∧
    gate ∧
    dropTail 11 11 (fun _ => attempt (.retired lease)) tail = [1,2] ∧
    dropTail 11 11 (fun _ => attempt .pending) tail = [] ∧
    ¬ hotTail row prior catalog 10 (firstManifest row) (middleManifest row) ∧
    ¬ hotTail row prior catalog 11 [] (middleManifest row) ∧
    Steps NativeHistory.link NativeHistory.seed (applied row) (retired row) ∧
    (retired row).keys 1 = .deleted ∧ (retired row).keys 2 = .deleted ∧
    (∀ p, liveRead (restart row) 1 p = none ∧ liveRead (restart row) 2 p = none) ∧
    alternateSuffix row = [row 12,row 13,row 14,row 15,row 16,row 17] := by
  intro gate attempt tail
  obtain ⟨fromRecord, won⟩ := NativePublication.alternateBound row prior catalog decode names
  obtain ⟨first,middle,_⟩ := alternate_manifests row
  have admitted : gate :=
    ⟨⟨rfl,show (3 : Nat) ≠ 2 by decide,⟨liveGen,installedAt,rfl,rfl,rfl⟩,⟨middleSeal,rfl,rfl⟩,
      rfl,rfl,verified_applied row,won,Nat.le_refl 11,rfl,⟨2,rfl⟩,middle⟩,
     rfl,rfl,rfl,show 2 ≤ 11 by decide,first⟩
  refine ⟨fromRecord,admitted,?_,?_,?_,?_,drop_steps row,rfl,rfl,fun _ => ⟨rfl,rfl⟩,alternateSuffix_eq row⟩
  · dsimp only [attempt, journalledDisposition]
    rw [ite_eq_left admitted] <;> rfl
  · dsimp only [attempt, journalledDisposition]
    rw [ite_eq_left admitted] <;> rfl
  · intro h
    exact (show ¬ (11 : Nat) ≤ 10 by decide) h.1.readerCovered
  · intro h
    obtain ⟨_,_,_,_,_,first⟩ := h
    obtain ⟨_,_,_,covers⟩ := first
    obtain ⟨_,m,_⟩ := covers 2 (show 1 ≤ 2 by decide) (Nat.le_refl 2)
    cases m

/-- The sealed head supplies authority. The matching fetched root is a
separate X-3 input. A successful seal reply alone cannot supply the object,
and neither supplies the register's selection of the parked catalog. -/
def parkedAdmission (row : Nat → R) (parked : D) (regAt : Nat → Register D) (got : Option (Checkpoint (NativeHistory.Digest R) R))
    (manifest : List (PublishedPack R)) : Prop :=
  got = some (coldRoot row) ∧
  ParkedDropGate (signed row) parked (cold row) ⟨3,12,15⟩ liveGen (coldRoot row) regAt 15 false manifest

/-- A park interrupted after its seal, with or without its stored object, leaves
the catalog pending. The Cold head and its checkpoint are the ones a finished
park has, and the last segment may not be dropped until the seal is registered. -/
theorem unregistered_park_keeps_segment (row : Nat → R) (prior catalog parked : D)
    (got : Option (Checkpoint (NativeHistory.Digest R) R)) (manifest : List (PublishedPack R)) :
    let book := (NativePublication.park row prior catalog parked).book
    ¬ parkedAdmission row parked (NativePublication.localAt (book .sealed)) got manifest ∧
    ¬ parkedAdmission row parked (NativePublication.localAt (book .stored)) got manifest := by
  intro book
  obtain ⟨_,_,atSeal,_,_,atStore,_⟩ := NativePublication.parkInterrupted row prior catalog parked
  refine ⟨fun h => ?_, fun h => ?_⟩
  · have bad : (none : Option D) = some parked := atSeal.symm.trans h.2.promoted
    cases bad
  · have bad : (none : Option D) = some parked := atStore.symm.trans h.2.promoted
    cases bad

def parkOpening (row : Nat → R) : PublishedPack R :=
  storedSlice (retired row) 3 liveGen (batch14 row)

theorem parked_point (row : Nat → PublicOpening) :
    parkOpening row ∈ parkManifest row ∧
    archivePoint (signed row) 3 liveGen 14 (parkOpening row) =
      some ⟨3,3,12,14,12,14,12,row 14⟩ ∧
    archivePoint (signed row) 2 middleGen 14 (parkOpening row) = none ∧
    archivePoint (signed row) 3 liveGen 14 { parkOpening row with manifestIndexed := false } = none := by
  have gen : (cold row).gen 3 = some liveGen := rfl
  have fenced : (cold row).sealed 3 = some coldSeal := rfl
  have held : PacketRun.Holds (parkPackets row) 14 (batch14 row) :=
    ⟨List.mem_cons_of_mem _ List.mem_cons_self, show 12 < 14 by decide, Nat.le_refl 14⟩
  have full : batch14 row ∈ extendedPackets row := List.mem_cons_of_mem _ (List.mem_cons_of_mem _
    (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ held.1)))
  have issued : signed row 3 3 (batch14 row) :=
    List.mem_append.mpr (.inl (List.mem_map.mpr ⟨_,full,rfl⟩))
  have vec : PacketOpening.SignedVector NativeHistory.hash (signed row)
      ⟨3,3,12⟩ (batch14 row) [row 13,row 14] :=
    ⟨issued,rfl,show 2 ≤ 4096 by decide,rfl, NativeHistory.hashedVector _ _⟩
  obtain ⟨_,_,point⟩ := PacketOpening.sealed_position NativeHistory.injective (cold_reachable row)
    NativeHistory.free gen fenced (parkRun row) held vec Steps.refl
  exact ⟨List.mem_cons_of_mem _ List.mem_cons_self, point_from_packet point vec
    (show 14 ≤ 23 by decide), rfl, rfl⟩

/-- Drop the last sealed segment only on the parked branch.
The two actual Logkeeper steps retain no decryption ability for this fresh reader. -/
theorem reached_park (row : Nat → PublicOpening) (prior catalog parked : D) (lease : Nat) :
    Reachable NativeHistory.link NativeHistory.seed (cold row) ∧
    (cold row).head = .cold 15 (coldRoot row).root ∧
    ¬ parkedAdmission row parked (NativePublication.parkedRoots row prior catalog parked) none (parkManifest row) ∧
    ¬ parkedAdmission row parked (NativePublication.parkedRoots row prior catalog parked)
      (some (root row)) (parkManifest row) ∧
    ¬ parkedAdmission row parked (NativePublication.parkedRoots row prior catalog parked) (some (coldRoot row)) [] ∧
    (NativePublication.parkedRegister row prior catalog parked).winner = some parked ∧
    journalledDisposition (parkedAdmission row parked (NativePublication.parkedRoots row prior catalog parked)
        (some (coldRoot row)) (parkManifest row))
      .absent (.retired lease) = (.dropped,.settled lease) ∧
    ∃ t, Steps NativeHistory.link NativeHistory.seed (cold row) t ∧
      t.keys 3 = .deleted ∧ t.dropped 3 = true ∧
      (∀ p, ¬ SegmentOpenable t 3 p) ∧ liveRead t 3 14 = none ∧
      archivePoint (signed row) 3 liveGen 14 (parkOpening row) =
        some ⟨3,3,12,14,12,14,12,row 14⟩ := by
  have admitted : parkedAdmission row parked (NativePublication.parkedRoots row prior catalog parked)
      (some (coldRoot row)) (parkManifest row) :=
    ⟨rfl,rfl,⟨coldSeal,rfl,rfl⟩,rfl,rfl,verified_cold row,
      NativePublication.parkedWon row prior catalog parked,Nat.le_refl 15,rfl,⟨3,rfl⟩,parked_manifest row⟩
  refine ⟨cold_reachable row,rfl,?_,?_,?_,NativePublication.parkedWon row prior catalog parked,?_,?_⟩
  · intro h
    cases h.1
  · intro h
    exact (show (11 : Nat) ≠ 15 by decide) (congrArg Checkpoint.through (Option.some.inj h.1))
  · intro h
    obtain ⟨_,m,_⟩ := h.2.manifestCovered.2.2.2 14 (show 12 ≤ 14 by decide) (show 14 ≤ 15 by decide)
    cases m
  · unfold journalledDisposition
    rw [ite_eq_left admitted] <;> rfl
  · have key := Step.dropKey (cold row) 3 (coldRoot row) coldSeal rfl (verified_cold row) (Nat.le_refl 15)
    have steps := (Steps.tail Steps.refl key).tail
      (.drop _ 3 (coldRoot row) coldSeal rfl ⟨rfl,coldSeal,rfl,rfl,rfl⟩ (Nat.le_refl 15) rfl)
    exact ⟨_,steps,rfl,rfl,fun _ => key_deleted_not_openable rfl,rfl,(parked_point row).2.1⟩

/-! A stale nomination may walk older genesis headers while they can still be fetched.
Each hop carries the exact verified successor relationship, from X-1 and X-2.
A released or lost intermediate provides no such relationship.
A pinned read never takes this input. -/

inductive Hop where
  | edge (successor : Nat) (link : DirectSuccessor)
  | released
  | loss
  | outage

def walkPuncture (target base p : Nat) (key : KeyHomeStatus) (late : ArchiveOutcome PublicPoint) :
    Nat → Nat → List Hop → PointOutcome PublicPoint
  | _, _, [] => .failClosed
  | _, _, .loss :: _ => .declaredLoss
  | _, _, .released :: _ | _, _, .outage :: _ => .failClosed
  | S, start, .edge successor edge :: rest =>
    if successor != S || edge.succBase != start || !edge.sameDb || !edge.verifiedContinuation ||
        edge.predEnd + 1 != start || decide (start ≤ p) then .failClosed
    else if edge.predId == target then
      routePointRead true true target base p none none (.punctured key (some edge)) late
    else walkPuncture target base p key late edge.predId edge.predBase rest

def afterFirstDrop (row : Nat → R) : Sys Nat Nat R Nat :=
  let s := applied row
  { s with
    keys := upd s.keys 1 .deleted, erased := upd s.erased 1 true,
    dropped := upd s.dropped 1 true, now := s.now + 2 }

theorem two_successors (row : Nat → PublicOpening) :
    let middle : Hop := .edge 3 ⟨true,2,middleGen.base,middleSeal.E,liveGen.base,true⟩
    let first : DirectSuccessor := ⟨true,1,1,firstSeal.E,middleGen.base,true⟩
    let late := some (archivePoint (signed row) 1 NativeHistory.oldGen 2 (alternatePack row))
    let read := fun key pack => walkPuncture 1 1 2 key pack 3 liveGen.base
    Steps NativeHistory.link NativeHistory.seed (applied row) (afterFirstDrop row) ∧
    (afterFirstDrop row).head = .hot 3 ∧ (afterFirstDrop row).keys 1 = .deleted ∧
    (afterFirstDrop row).keys 2 = .live 2 ∧
    (afterFirstDrop row).sealed 1 = some firstSeal ∧
    (afterFirstDrop row).installed 2 = some firstSeal.time ∧
    (afterFirstDrop row).sealed 2 = some middleSeal ∧
    (afterFirstDrop row).installed 3 = some middleSeal.time ∧
    read .tombstoned late [middle,.edge 2 first] = .held ⟨1,1,1,2,1,2,1,row 2⟩ ∧
    read .tombstoned none [middle,.edge 2 first] = .releasedMissingPack ∧
    read .tombstoned late [middle,.edge 4 first] = .failClosed ∧
    read .tombstoned late [.loss] = .declaredLoss ∧
    read .tombstoned late [.released] = .failClosed ∧
    read .tombstoned late [.outage] = .failClosed ∧
    read .unsettled late [middle,.edge 2 first] = .failClosed ∧
    classifyPinnedRead (R := PublicPoint) 2 none (.punctured .tombstoned (some first)) = .failClosed ∧
    Steps NativeHistory.link NativeHistory.seed (afterFirstDrop row) (retired row) ∧
    (retired row).keys 2 = .deleted ∧
    routePointRead true true 1 1 2 none late .declaredLoss none = .held ⟨1,1,1,2,1,2,1,row 2⟩ := by
  intro middle first late read
  have k := Step.dropKey (applied row) 1 (root row) firstSeal rfl (verified_applied row)
    (show 2 ≤ 11 by decide)
  have older : Steps NativeHistory.link NativeHistory.seed (applied row) (afterFirstDrop row) :=
    (Steps.tail Steps.refl k).tail (.drop _ 1 (root row) firstSeal rfl
      ⟨rfl,middleSeal,rfl,rfl,rfl⟩ (show 2 ≤ 11 by decide) rfl)
  have newer : Steps NativeHistory.link NativeHistory.seed (afterFirstDrop row) (retired row) :=
    (Steps.tail Steps.refl (.dropKey (afterFirstDrop row) 2 (root row) middleSeal rfl
      ⟨rfl,middleSeal,rfl,rfl,rfl⟩ (Nat.le_refl 11))).tail
      (.drop _ 2 (root row) middleSeal rfl ⟨rfl,middleSeal,rfl,rfl,rfl⟩ (Nat.le_refl 11) rfl)
  have point : late = some (some ⟨1,1,1,2,1,2,1,row 2⟩) := by
    have result := alternatePoints_eq row
    unfold alternatePoints at result
    exact congrArg some (List.cons.inj result).1
  refine ⟨older,rfl,rfl,rfl,rfl,rfl,rfl,rfl,?_,rfl,rfl,rfl,rfl,rfl,rfl,rfl,newer,rfl,?_⟩
  · rw [point] <;> rfl
  · rw [point] <;> rfl

end AlternateRetirement

end

#print axioms alternate_retirement
#print axioms parked_point
#print axioms unregistered_park_keeps_segment
#print axioms reached_park
#print axioms two_successors
#print axioms keeper_vector_refused
#print axioms terminal_substitution
#print axioms manifest_of_run
#print axioms alternate_manifests
#print axioms archive_before_park
#print axioms parked_manifest
#print axioms point_from_packet
#print axioms point_refusals
#print axioms originalPoints_eq
#print axioms alternatePoints_eq
#print axioms alternateSuffix_eq
#print axioms suffix_eq
#print axioms archived_position
#print axioms live_position
#print axioms archived_opening_projected
#print axioms publication_lifecycle_refusals
#print axioms wrong_leaf_refused
#print axioms substituted_pack_refused
#print axioms sibling_path_rejected
#print axioms local_chain_verified
#print axioms hot_cold_gates_disjoint
#print axioms hot_refuses_parked_gate
#print axioms drop_refusals
#print axioms gated_tail_and_journal
#print axioms retired_successor
#print axioms coupled_active_puncture_race
#print axioms named_retirement
#print axioms concrete_atLsn_points

end RTDB.System.Multi.RetirementA
