import RTDB.System.Multi.PhysicalRetirement
import RTDB.System.Multi.LawfulReclamation
import RTDB.System.Multi.UploadedSuccessor

set_option autoImplicit false

namespace RTDB.System.Multi.PhysicalRetirement

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.TrimRound (queryBound slot)
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Reclaim RTDB.Reclaim.Replacement
open RTDB.Repr.Catalog.Pages
open CheckpointMaterial
open SuccessorRun (through15 liveGen)
open LawfulReclamation (Authorization releasedGraph heldGraph)
open RetirementA (Issued PublishedPack ManifestCovers LiveDropGate journalledDisposition dropTail)

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {R : Type} {run : ProducedSuffix.Run R} {db : Core.Incarnation} {census : Reclaim.State}

def afterRelease (db : Core.Incarnation) : Reclaim.State :=
  { releasedGraph db with floor := (finished 0 11).floor }

/-- Transport the actual successful session operation across the writer
epoch update. The new reader retains the recovery suffix without replacing
the recovery root, restoring epoch one, or reviving the old reservation. -/
theorem seated_read (auth : Authorization run db census) :
    let s := afterRelease db
    Reclaim.apply s none (.retain (.session db) 2 (replayTarget 0)) = .error .belowFloor ∧
    ∃ next, Reclaim.apply s none (.retain (.session db) 2 (replayTarget 11)) = .ok next ∧
      next.epoch = some 2 ∧ next.floor = 11 ∧ ReaderDuty.Due next 2 db 11 ∧
      next.reach (.obj ⟨db, 11⟩) ∧ ∀ p, 11 < p → p ≤ 15 → next.reach (.pos p) := by
  intro s
  let before := installed ⟨db, 11⟩ 0 11 15
  have floor : s.floor = 11 := (LawfulReclamation.floor_projection auth.permission).2.2.2.1
  refine ⟨stale_reacquire (s := s) (after := 0) (by rw [floor]; decide) db 2 rfl rfl rfl, ?_⟩
  obtain ⟨next, take, live, obj, tail⟩ := auth.permission.handoff.acquire
  obtain ⟨inv, keeps, draftOk⟩ := apply_sound take
  have active : before.ended (.session db) = none := rfl
  have fresh : before.roots 2 = none := rfl
  have free : before.released 2 = none := rfl
  have valid : (replayTarget 11).valid before := by
    refine ⟨?_, by simp [replayTarget], by simp [replayTarget]⟩
    intro p same
    have eq : 12 = p := Option.some.inj same
    subst p
    exact Nat.lt_succ_self 11
  change draft before (.retain (.session db) 2 (replayTarget 11)) = .ok next at draftOk
  simp [draft, active, fresh, free, valid, recoveryOwner] at draftOk
  subst next
  let next := { before with roots := put 2 (some ⟨.session db, replayTarget 11⟩) before.roots }
  refine ⟨ReaderDuty.seat next 2, ?_, rfl, floor, live, obj, tail⟩
  refine apply_of_draft (s := s) (after := ReaderDuty.seat next 2)
    (op := .retain (.session db) 2 (replayTarget 11)) (epoch := none) rfl ?_ inv keeps
  have active' : s.ended (.session db) = none := active
  have fresh' : s.roots 2 = none := fresh
  have free' : s.released 2 = none := free
  have valid' : (replayTarget 11).valid s := valid
  simp [draft, active', fresh', free', valid', recoveryOwner] <;> rfl

variable [DecidableEq R]

/-- At the database boundary the caller supplies the observed live census.
A second early pin contradicts Authorization by competing_reader. -/
theorem authorized_path (auth : Authorization run db census)
    {disk : RootDisk Nat (List R) (RecoveredImage.Header (List R))}
    {policy : RootPolicy Nat (List R)} {noRoot : List R}
    (received : Transfer disk policy run.input.digest noRoot run.input.candidate run.input.object) :
    Steps HistoryA.hash [] (through15 run.input.row run.input.first run.input.data run.input.suffix)
      (survivor run.input) := by
  have bound : 6 ≤ run.input.candidate.ref.through :=
    Nat.le_trans (by decide : 6 ≤ 11) auth.eligible.2.2.2.2.1
  obtain ⟨one, erase, drop, _⟩ := ordered run.input auth.permission.handoff received bound
  exact ((Steps.tail Steps.refl one).tail erase).tail drop

/-- The same authorized reader projection admits two ideal continuations.
Restricting the query to the two voters would hide the dispatch obstruction.
Catching up the third member changes direct recovery at the old cut. -/
theorem authorized_round (auth : Authorization run db census)
    {disk : RootDisk Nat (List R) (RecoveredImage.Header (List R))}
    {policy : RootPolicy Nat (List R)} {noRoot : List R}
    (received : Transfer disk policy run.input.digest noRoot run.input.candidate run.input.object) :
    let x := run.input
    let s := through15 x.row x.first x.data x.suffix
    queryBound (slotReply s) [1, 2] 11 = some 11 ∧
    queryBound (slotReply s) liveGen.members 11 = none ∧
    Steps HistoryA.hash [] s (wipe x 2) ∧ ¬ SegmentOpenable (wipe x 2) 2 11 ∧
    ∃ ready lost, Steps HistoryA.hash [] s ready ∧
      queryBound (slotReply ready) liveGen.members 11 = some 11 ∧
      Steps HistoryA.hash [] ready lost ∧ history lost = history (wipe x 2) ∧
      lost.gone 2 2 = true ∧ SegmentOpenable lost 2 11 := by
  intro x s
  obtain ⟨_, _, _, _, missing⟩ := dispatch_gap x auth.permission.handoff received
  obtain ⟨created, ready, lost, create, _, _, accepts, _, bound, trim, erase, drop, loss,
    closed, same, gone, _, opened⟩ := caught_up x auth.permission.handoff received
  have original := (one_loss x auth.permission.handoff received 2 (by decide)).1
  refine ⟨rfl, missing (slotReply s) ?_, (authorized_path auth received).tail original, closed,
    ready, lost, (Steps.tail Steps.refl create).trans accepts, bound,
    (((Steps.tail Steps.refl trim).tail erase).tail drop).tail loss, same, gone, opened⟩
  intro k absent
  change s.created k 2 = false at absent
  simp [slotReply, slot, absent]

/-- LK-16 is an independent gate. Use the actual winner at six for the
journal and the current transfer through eleven for the ideal steps.
A delayed regional response stops the oldest-first sweep at the same
segment even when the sealed gate succeeds. No lease-expiry inference. -/
theorem journal_path (auth : Authorization run db census)
    {disk : RootDisk Nat (List R) (RecoveredImage.Header (List R))}
    {policy : RootPolicy Nat (List R)} {noRoot : List R}
    (received : Transfer disk policy run.input.digest noRoot run.input.candidate run.input.object)
    (readThrough lease : Nat) (issued : Issued R) (manifest : List (PublishedPack R))
    (packs : ManifestCovers issued
      (through15 run.input.row run.input.first run.input.data run.input.suffix)
      HistoryA.genesis ⟨1, 1, 6⟩ manifest) :
    let x := run.input
    let s := through15 x.row x.first x.data x.suffix
    let cp : Checkpoint (NativeHistory.Digest R) R :=
      ⟨6, chainTo NativeHistory.link NativeHistory.seed (s.log 1) 6, s.log 1, .sealed 1⟩
    let gate := fun graph => LiveDropGate issued (x.tag x.old) s ⟨1, 1, 6⟩ HistoryA.genesis
      2 cp (LawfulReclamation.book x).value.roots (min (trimBound graph) readThrough) false manifest
    let sweep := fun ack => dropTail 6 (min (trimBound (releasedGraph db)) readThrough)
      (fun _ => (journalledDisposition (gate (releasedGraph db)) .absent ack).1) [⟨1, 1, 6⟩]
    ¬ gate (heldGraph db) ∧ (gate (releasedGraph db) ↔ 6 ≤ readThrough) ∧
    (6 ≤ readThrough → sweep .pending = [] ∧ sweep (.retired lease) = [1] ∧
      Steps HistoryA.hash [] s (survivor x) ∧
      CheckpointCovers HistoryA.hash [] (survivor x) 11) := by
  intro x s cp gate sweep
  obtain ⟨held, gateIff, replies⟩ := LawfulReclamation.segment_gate auth.permission readThrough lease issued manifest packs
  refine ⟨held, gateIff, fun read => ?_⟩
  obtain ⟨pending, done⟩ := replies read
  change journalledDisposition (gate (releasedGraph db)) .absent .pending =
    (.pending, .pending) at pending
  change journalledDisposition (gate (releasedGraph db)) .absent (.retired lease) =
    (.dropped, .settled lease) at done
  have enough : 6 ≤ min 6 (min (trimBound (releasedGraph db)) readThrough) :=
    Nat.le_min.mpr ⟨Nat.le_refl _, (gateIff.mpr read).readerCovered⟩
  obtain ⟨one, erase, drop, _, _, cover, _⟩ := ordered x auth.permission.handoff received auth.permission.covered
  refine ⟨?_, ?_, ((Steps.tail Steps.refl one).tail erase).tail drop, cover⟩
  · simp [sweep, dropTail, enough, pending]
  · simp [sweep, dropTail, enough, done]

/-- The selected receiver supplies the actual header and partial file
decoder. One named wipe is charged to the original three members. A
protected object name alone supplies neither pages nor a decoded file. -/
theorem protected_read {P : Type} (auth : Authorization run db census)
    (mark₆ : Nat) (pending : List (UploadedSuccessor.Upload R))
    (keys : List (RootRef Nat (List R))) (policy : RootPolicy Nat (List R)) (noRoot : List R)
    (sample : _root_.Logkeeper.RegisterObservation.Scope Nat) (pin : Option (List R))
    (current : sample = RegisterObservation.scope run.input)
    (pinned : pin = none ∨ pin = some run.input.candidate.ref.root)
    (admits : policy.admits run.input.db run.input.candidate.evidence 11 run.input.seal.chain)
    (named : run.input.digest run.input.written ≠ noRoot) (received : run.input.candidate.ref ∈ keys)
    (decode : Bytes → Option P) (pages : Option (CheckpointPages Nat)) (objects : Nat → Option Bytes)
    (k : Nat) (member : k ∈ liveGen.members) :
    let x := run.input
    let winner := UploadedSuccessor.winner x
    let pointer := _root_.Logkeeper.RegisterObservation.observe
      (RegisterObservation.scope x) sample winner
      (fun _ => RegisterObservation.carried x.object pin) x.candidate.ref
    let d := receiver pointer (UploadedSuccessor.durable x mark₆ pending) keys
    let t := tree x.db 11 1 x.file
    let read := fun header => pages.bind fun media =>
      RootOpening.openAt x.tag x.hash x.enc decode x.db 11 x.base.mask (afterRelease db).floor
        winner media objects header
    Transfer d policy x.digest noRoot x.candidate x.object ∧
    Steps HistoryA.hash [] (through15 x.row x.first x.data x.suffix) (wipe x k) ∧
    (pages = none → RootOpening.selected d x.candidate.ref read = none) ∧
    (pages = some (checkpointPages x.hash x.enc t) → ∀ bytes, objects x.file.name = some bytes →
      (x.hash bytes ≠ x.file.digest → RootOpening.selected d x.candidate.ref read = none) ∧
      (x.hash bytes = x.file.digest → ∀ p, decode bytes = some p →
        Published.Opens d policy x.digest noRoot x.candidate read (t, [p]))) ∧
    ∃ next j, Reclaim.apply (afterRelease db) none (.retain (.session db) 2 (replayTarget 11)) =
        .ok next ∧ ReaderDuty.Due next 2 db 11 ∧ next.reach (.obj ⟨db, 11⟩) ∧
      j ∈ liveGen.members ∧ ∀ p, 11 < p → p ≤ 15 →
        next.reach (.pos p) ∧ MemberHolds (wipe x k) j 2 p ∧ SegmentOpenable (wipe x k) 2 p := by
  intro x winner pointer d t read
  have floor : (afterRelease db).floor = 11 := (LawfulReclamation.floor_projection auth.permission).2.2.2.1
  obtain ⟨transfer, absent, present⟩ := UploadedSuccessor.surviving_media x mark₆ pending keys
    policy noRoot run.decoded sample pin current pinned admits named received
    (afterRelease db).floor (Nat.le_of_eq floor) decode pages objects
  obtain ⟨loss, _, _, j, hj, tail⟩ := one_loss x auth.permission.handoff transfer k member
  obtain ⟨next, take, _, _, due, obj, reached⟩ := (seated_read auth).2
  exact ⟨transfer, (authorized_path auth transfer).tail loss, absent, present,
    next, j, take, due, obj, hj, fun p lo hi => ⟨reached p lo hi, tail p lo hi⟩⟩

open _root_.Logkeeper.Ideal.WalNamespace _root_.Logkeeper.Ideal.WalRestart
open _root_.Logkeeper.Keeper.Checkpoint

private theorem note_bound (notes : List Nat) (base : Nat) (start : base ≤ 14)
    (bound : ∀ n ∈ notes, n ≤ 14) : seen base notes ≤ 14 := by
  induction notes generalizing base with
  | nil => exact start
  | cons n rest ih =>
    exact ih (max base n) (Nat.max_le.mpr ⟨start, bound n List.mem_cons_self⟩)
      (fun m mem => bound m (List.mem_cons_of_mem _ mem))

/-- Lose voter two and reopen voter one. Its last append at fifteen
piggybacked fourteen. X-3 still has to identify the slot's captured and
opened notes, including any complete extra frames. No correspondence
between a WAL generation number and a database position is used. -/
theorem surviving_restart {State : Type} (auth : Authorization run db census)
    {disk : RootDisk Nat (List R) (RecoveredImage.Header (List R))}
    {policy : RootPolicy Nat (List R)} {noRoot : List R}
    (received : Transfer disk policy run.input.digest noRoot run.input.candidate run.input.object)
    {files : List (Segment State)} {old live : Segment State}
    (present : old ∈ files) (protectedName : live ∈ files)
    (pins : Pins) (cut floor feed : Nat)
    (lo : pins.base.bounds.1 < old.codec.generation) (hi : old.codec.generation ≤ cut)
    (later : cut < live.codec.generation)
    (floors : pins.edits.all (floorCovered pins.required) = true)
    (orderedFiles : files.Pairwise (fun a b => a.codec.generation < b.codec.generation))
    (noted : 14 ∈ files.flatMap Segment.synced)
    (captured : ∀ n ∈ (covered cut files).flatMap Segment.synced, n ≤ 14)
    (writes : protectedWrites (retained cut files))
    (isFloor : Nat → Bool) (heads : List SelectedHead)
    (check : Option (NamedCut × Nat × Nat))
    (reply : Option (NamedCut × (Nat × Nat) × List SelectedHead)) :
    let x := run.input
    let s := wipe x 2
    let reads := expectedReads pins (cut, floor, feed)
    let dir := fun stage tail => afterCleanup pins.base.bounds.1 cut stage floor feed pins
      (some reads) (keepUnconfirmed (.removed old.codec.generation tail)) files
    let final := dir .parentSynced (.barrier true)
    old ∈ dir .renamed (.barrier true) ∧ old ∈ dir .parentSynced .interrupted ∧
    old ∈ dir .parentSynced (.barrier false) ∧ old ∉ final ∧ live ∈ final ∧
    ∀ opened, reopenSelected isFloor reads.beforeUnlink.1 reads.beforeUnlink.2 heads check reply
        final = some opened → (∀ n ∈ opened, n ≤ 14) →
      let recovered := seen (seen 0 ((covered cut files).flatMap Segment.synced)) opened
      let t := reopened s 1 2 recovered
      Steps HistoryA.hash [] (through15 x.row x.first x.data x.suffix) t ∧
      t.cseen 1 2 = 14 ∧ CheckpointCovers HistoryA.hash [] t 11 ∧
      ¬ SegmentOpenable t 2 11 ∧ ∀ p, 12 ≤ p → p ≤ 15 →
        MemberHolds t 1 2 p ∧ SegmentOpenable t 2 p := by
  intro x s reads dir final
  have stamp : 14 ≤ seen 0 (files.flatMap Segment.synced) := by
    obtain ⟨left, right, eq⟩ := List.append_of_mem noted
    rw [eq, seen, List.foldl_append, List.foldl_cons]
    exact Nat.le_trans (Nat.le_max_right _ _)
      (seen_extends (max (left.foldl max 0) 14) [] right)
  obtain ⟨delay, interrupt, pending, gone, kept, boot⟩ :=
    retired_restart (H := HistoryA.hash) (d0 := []) s 1 2 0 14 present protectedName
      pins cut floor feed lo hi later floors orderedFiles stamp writes isFloor heads check reply
  refine ⟨delay, interrupt, pending, gone, kept, ?_⟩
  intro opened scan bounded recovered t
  have upper : recovered ≤ 14 := note_bound opened _ (note_bound _ 0 (Nat.zero_le _) captured) bounded
  have visible : s.cseen 1 2 = 14 := rfl
  obtain ⟨restart, lower⟩ := boot opened scan (Nat.le_trans upper (Nat.le_of_eq visible.symm))
  obtain ⟨loss, cover, direct, _⟩ := one_loss x auth.permission.handoff received 2 (by decide)
  have read : t.cseen 1 2 = recovered := rfl
  refine ⟨((authorized_path auth received).tail loss).tail restart,
    Nat.le_antisymm (Nat.le_trans (Nat.le_of_eq read) upper) lower, cover.step restart,
    fun bad => (direct.mp bad) rfl, ?_⟩
  intro p low high
  have holds : MemberHolds t 1 2 p := ⟨rfl, rfl, low, high⟩
  exact ⟨holds, rfl, ⟨2, rfl⟩, liveGen, rfl, 1, by decide, holds⟩

end
end RTDB.System.Multi.PhysicalRetirement
