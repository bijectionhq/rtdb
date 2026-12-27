import RTDB.System.Multi.CheckpointMaterial
import RTDB.System.Multi.RootPublication
import Logkeeper.Composition

set_option autoImplicit false

namespace RTDB.System.Multi.RootOpening

open _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootPolicy RootRef RootWitness)
open RTDB.Repr.Catalog.Pages
open CheckpointMaterial
open RecoveredImage (Header)

variable {D P : Type} [DecidableEq D]

/-- A file is addressed by the descriptor selected by the decoded catalog.
The object namespace, page codec and file reader belong to one lineage. -/
def readFile (hash : Bytes → Nat) (decode : Bytes → Option P)
    (files : Nat → Option Bytes) (f : Repr.Catalog.File) : Option P :=
  (files f.name).bind fun bytes => if hash bytes = f.digest then decode bytes else none

/-- Quiet owned checkpoint, with no sealed marker increase or inherited root.
The physical floor is for this opening, independent of receipt expiry.
The caller supplies the current register projection and the scoped store. -/
def openAt (tag : Nat → D) (hash : Bytes → Nat) (enc : Encoding)
    (decode : Bytes → Option P) (db through mask floor : Nat) (winner : Option D)
    (pages : CheckpointPages Nat) (files : Nat → Option Bytes) (header : Header D) :
    Option (Tree × List P) :=
  if header.through = through ∧ header.mask = mask ∧ mask ≤ through ∧ floor ≤ through ∧
      winner = some header.catalog ∧ tag (hash pages.top) = header.catalog then
    (restore hash enc (hash pages.top) pages).bind fun t =>
      if t.metadata = (db, through) then
        ((required t).mapM (readFile hash decode files)).map fun ps => (t, ps)
      else none
  else none

def openRegistered (hash : Bytes → Nat) (enc : Encoding)
    (decode : Bytes → Option P) := openAt (D := Nat) id hash enc decode

/-- This projection is for the single packed file only. -/
def ready (opened : Option (Tree × List P)) : Option P :=
  match opened with
  | some (_, [p]) => some p
  | _ => none

theorem ready_eq (t : Tree) (p : P) : ready (some (t, [p])) = some p := rfl

/-- The selected object's own header is the sole decoder input from the
register. Acceptance requires the transfer evidence below. -/
def selected (disk : Log.RootStore.RootDisk Nat D (Header D)) (ref : RootRef Nat D)
    (decode : Header D → Option P) : Option P :=
  (Log.RootStore.select disk ref ref).bind fun o => decode o.bytes

variable {tag : Nat → D} {hash : Bytes → Nat} {enc : Encoding}
  {db through mask floor : Nat} {winner : Option D} {pages : CheckpointPages Nat}
  {files : Nat → Option Bytes} {h : Header D} {f : Repr.Catalog.File}
  {decode : Bytes → Option P}

theorem stale_mask (stale : h.mask ≠ mask) :
    openAt tag hash enc decode db through mask floor winner pages files h = none := by
  simp [openAt, stale]

theorem retired (past : through < floor) :
    openAt tag hash enc decode db through mask floor winner pages files h = none := by
  simp [openAt, Nat.not_le.mpr past]

theorem superseded (lost : winner ≠ some h.catalog) :
    openAt tag hash enc decode db through mask floor winner pages files h = none := by
  simp [openAt, lost]

/-- The written catalog appears only in the proof. Neither a decoded
directory nor a canonical serialization of the fetched pages is assumed. -/
theorem successful {t actual : Tree} {ps : List P}
    (named : h.catalog = tag (rootDigest hash enc t))
    (faithful : tag (hash pages.top) = tag (rootDigest hash enc t) →
      hash pages.top = rootDigest hash enc t)
    (binding : DigestInjective hash (checkpointPages hash enc t) pages)
    (opened : openAt tag hash enc decode db through mask floor winner pages files h =
      some (actual, ps)) :
    actual = t ∧ t.metadata = (db, through) ∧
      (required t).mapM (readFile hash decode files) = some ps := by
  unfold openAt at opened
  split at opened
  next ok =>
    obtain ⟨got, restored, found⟩ := Option.bind_eq_some_iff.mp opened
    rw [faithful (ok.2.2.2.2.2.trans named)] at restored
    have same := restore_bound hash enc t pages binding restored
    subst got
    split at found
    next coordinates =>
      obtain ⟨items, read, pair⟩ := Option.map_eq_some_iff.mp found
      obtain ⟨rfl, rfl⟩ := Prod.mk.inj pair
      exact ⟨rfl, coordinates, read⟩
    · contradiction
  · contradiction

/-- Same names and cursor cannot substitute a different file under a
bound descriptor, even if the decoder accepts multiple byte encodings. -/
theorem sole_payload {t actual : Tree} {ps : List P} {bytes : Bytes} {p : P}
    (named : h.catalog = tag (rootDigest hash enc t))
    (faithful : tag (hash pages.top) = tag (rootDigest hash enc t) →
      hash pages.top = rootDigest hash enc t)
    (binding : DigestInjective hash (checkpointPages hash enc t) pages)
    (one : required t = [f]) (digest : f.digest = hash bytes)
    (bound : ∀ b, files f.name = some b → hash b = hash bytes → b = bytes)
    (encoded : decode bytes = some p)
    (opened : openAt tag hash enc decode db through mask floor winner pages files h =
      some (actual, ps)) :
    actual = t ∧ files f.name = some bytes ∧ ps = [p] := by
  obtain ⟨same, _, read⟩ := successful named faithful binding opened
  rw [one] at read
  cases found : files f.name with
  | none => simp [readFile, found] at read
  | some b =>
    by_cases valid : hash b = hash bytes
    · have eq := bound b found valid
      subst b
      refine ⟨same, rfl, ?_⟩
      simpa [readFile, found, digest, encoded] using read.symm
    · simp [readFile, found, digest, valid] at read

theorem read_written {t : Tree} {bytes : Bytes} {p : P}
    (cut : h.through = through) (current : h.mask = mask) (bounded : mask ≤ through)
    (held : floor ≤ through) (won : winner = some h.catalog)
    (named : h.catalog = tag (rootDigest hash enc t)) (coordinates : t.metadata = (db, through))
    (one : required t = [f]) (digest : f.digest = hash bytes)
    (kept : files f.name = some bytes) (encoded : decode bytes = some p) :
    openAt tag hash enc decode db through mask floor winner (checkpointPages hash enc t)
      files h = some (t, [p]) := by
  have checked : tag (hash (checkpointPages hash enc t).top) = h.catalog := named.symm
  unfold openAt
  have checks : h.through = through ∧ h.mask = mask ∧ mask ≤ through ∧ floor ≤ through ∧
      winner = some h.catalog ∧ tag (hash (checkpointPages hash enc t).top) = h.catalog :=
    ⟨cut, current, bounded, held, won, checked⟩
  simp only [checks]
  have restored := pages_roundtrip hash enc t
  unfold rootDigest at restored
  rw [restored]
  simp [coordinates, one, readFile, kept, digest, encoded]

theorem required_missing {t : Tree} (one : required t = [f])
    (missing : files f.name = none) (sketch : Nat × Nat) (held : Option Bytes) :
    openAt tag hash enc decode db through mask floor winner (checkpointPages hash enc t)
      files h = none ∧
    reconcileUnsealedSketch sketch.1 held sketch none = some (some sketch) := by
  refine ⟨?_, an_unreadable_sketch_page_keeps_its_announced_sealed_reference sketch held⟩
  have restored := pages_roundtrip hash enc t
  unfold rootDigest at restored
  simp [openAt, restored, one, readFile, missing]

variable {disk : Log.RootStore.RootDisk Nat D (Header D)} {policy : RootPolicy Nat D}
  {digest : Header D → D} {noRoot : D} {candidate : RootWitness Nat D}
  {obj : Log.RootStore.Object Nat D (Header D)}

/-- Upgrading evidence does not require the uploaded object to be rewritten. -/
theorem alternate {other : RootWitness Nat D} {reader : Header D → Option P} {p : P}
    (opened : Log.RootStore.Opens disk policy digest noRoot candidate reader p)
    (same : other.ref = candidate.ref) (valid : other.Checked policy) :
    Log.RootStore.Opens disk policy digest noRoot other reader p := by
  obtain ⟨o, found, complete, read⟩ := opened
  exact ⟨o, by rw [same]; exact found, complete.rewitness same valid, read⟩

theorem selected_ready {reader : Header D → Option (Tree × List P)} {t : Tree} {p : P}
    (opened : Log.RootStore.Opens disk policy digest noRoot candidate reader (t, [p])) :
    ready (selected disk candidate.ref reader) = some p := by
  obtain ⟨o, found, _, read⟩ := opened
  simp [selected, found, read, ready]

/-- Independently selected full reference and current catalog winner.
The correspondence of the uploaded header to its digest is local to these
two objects. In particular a catalog CAS cannot synthesize a certificate. -/
theorem opened_exact {t : Tree} {p : P} {bytes : Bytes}
    (transfer : Log.RootStore.Transfer disk policy digest noRoot candidate obj)
    (scope : candidate.ref.db = db) (position : candidate.ref.through = through)
    (frontier : candidate.ref.lastMasking = mask)
    (emitted : digest h = candidate.ref.root)
    (bindHeader : digest obj.bytes = digest h → obj.bytes = h)
    (cut : h.through = through) (current : h.mask = mask)
    (held : floor ≤ through) (won : winner = some h.catalog)
    (named : h.catalog = tag (rootDigest hash enc t)) (coordinates : t.metadata = (db, through))
    (one : required t = [f]) (fileDigest : f.digest = hash bytes)
    (kept : files f.name = some bytes) (encoded : decode bytes = some p) :
    Log.RootStore.Opens disk policy digest noRoot candidate
      (openAt tag hash enc decode candidate.ref.db candidate.ref.through
        candidate.ref.lastMasking floor winner (checkpointPages hash enc t) files) (t, [p]) := by
  apply transfer.opened
  have bounded := transfer.completed.1.2.1
  rw [position, frontier] at bounded
  rw [scope, position, frontier, bindHeader (transfer.lookup_exact.2.2.trans emitted.symm)]
  exact read_written cut current bounded held won named coordinates one fileDigest kept encoded

/-- The direct (no successor) projection uses the same descriptor check as
Cold.follow. A pending successor never permits fallback to the old bytes. -/
def directRead (store : Repr.Catalog.Cold.Storage) (db : Nat)
    (read : Header D → Option (Tree × List P)) (header : Header D) :
    Option (Tree × List P) :=
  (read header).bind fun result =>
    if (required result.1).all (fun file =>
        decide (Repr.Catalog.Cold.follow store db 0 file = .opened file)) then
      some result
    else none

/-- Two register writes per cut. An exact full reference is separately
selected. The register is read under the hold, after both promotions.
Only the caller's current lineage indexes the surviving media. -/
theorem pair_open {bytes : Bytes} {p : P}
    (lineage old mark : Nat)
    (trees : Nat → Option (CheckpointPages Nat))
    (objects : Nat → Nat → Option Bytes) (access : Nat → Repr.Catalog.Cold.Storage)
    (transfer : Log.RootStore.Transfer disk policy digest noRoot candidate obj)
    (scope : candidate.ref.db = db) (position : candidate.ref.through = 11)
    (frontier : candidate.ref.lastMasking = min mark 11) (held : floor ≤ 11)
    (fileDigest : f.digest = hash bytes) (kept : objects lineage f.name = some bytes)
    (encoded : decode bytes = some p)
    (allowed : (access lineage).permitted f.name = true)
    (direct : (access lineage).successor db f.name = none)
    (descriptor : (access lineage).metadata f.name = some f.descriptor) :
    let t := tree db 11 1 f
    let base := frozen hash enc t mark
    let written : Header D := ⟨base.through, base.frontier, base.mask, tag base.catalog, base.owed⟩
    let both := RootPublication.pair old base.catalog (tag old) written.catalog
    digest written = candidate.ref.root →
    (digest obj.bytes = digest written → obj.bytes = written) →
    winner = (both.value.roots 11).winner →
    trees lineage = some (checkpointPages hash enc t) →
    Log.RootStore.Opens disk policy digest noRoot candidate
      (directRead (access lineage) db (fun header => (trees lineage).bind fun media =>
        openAt tag hash enc decode candidate.ref.db candidate.ref.through
          candidate.ref.lastMasking floor winner media (objects lineage) header)) (t, [p]) := by
  intro t base written both emitted bindHeader now retained
  have won : winner = some written.catalog :=
    now.trans (RootPublication.both_slots old base.catalog (tag old) written.catalog).2.1
  have opened := opened_exact (h := written) (tag := tag) (hash := hash) (enc := enc)
    (t := t) (f := f) (files := objects lineage) transfer scope position frontier
    emitted bindHeader rfl rfl held won rfl rfl rfl fileDigest kept encoded
  obtain ⟨o, found, complete, read⟩ := opened
  refine ⟨o, found, complete, ?_⟩
  have one : required t = [f] := rfl
  have terminal : Repr.Catalog.Cold.follow (access lineage) db 0 f = .opened f := by
    simp [Repr.Catalog.Cold.follow, allowed, direct, Repr.Catalog.Cold.terminal, descriptor]
  simp [directRead, retained, read, one, terminal]

omit [DecidableEq D] in
theorem pending_patch (store : Repr.Catalog.Cold.Storage) (reader : Header D → Option (Tree × List P))
    {t : Tree} {p : P} {key : Nat} (read : reader h = some (t, [p])) (one : required t = [f])
    (moved : store.successor db f.name = some key) :
    directRead store db reader h = none := by
  cases allowed : store.permitted f.name <;>
    simp [directRead, read, one, Repr.Catalog.Cold.follow, allowed, moved]

/-- A substitution at the same name and cut with a different file digest
refuses even on independently fetched catalog pages. -/
theorem wrong_file {t : Tree} {header : Header Nat} {current : Option Nat}
    {original replacement : Bytes}
    (named : header.catalog = rootDigest hash enc t)
    (binding : DigestInjective hash (checkpointPages hash enc t) pages)
    (one : required t = [f]) (digestFile : f.digest = hash original)
    (replaced : files f.name = some replacement)
    (changed : hash replacement ≠ hash original) :
    openRegistered hash enc decode db through mask floor current pages files header = none := by
  cases opened : openRegistered hash enc decode db through mask floor current pages files header with
  | none => rfl
  | some result =>
    obtain ⟨actual, ps⟩ := result
    have read := (successful (tag := id) (h := header) (decode := decode)
      (winner := current) (db := db) (through := through) (mask := mask) (floor := floor)
      (files := files) named (fun eq => eq) binding opened).2.2
    rw [one] at read
    simp [readFile, replaced, digestFile, changed] at read

open RTDB.Core.Resolve
open RecoveredImage (directory)

/-- Both consumers take the same selected payload. The comparison history
does not enter the read path. Missing media yields no observation. -/
theorem selected_retry {A E : Type} {t : Tree} {reader : Header D → Option (Tree × List (Payload A E))}
    (fp : Retained.Request → Core.Digest) (es : List (Retained.Event A)) (effects : List E)
    (opened : Log.RootStore.Opens disk policy digest noRoot candidate reader (t, [pack fp es effects]))
    (r : Retained.Request) (duration : Nat) (available caughtUp : Bool)
    (separate : ∀ p time b, (directory (Retained.project es)).lookup r.slot = some ⟨p, time, some b⟩ →
      caughtUp = true → Retained.reached (Retained.project es).floor r.slot.horizon = false →
      available = true → Retained.lapsed (Retained.project es).floor r.slot time duration = false →
      r ≠ b.fingerprint → fp r ≠ fp b.fingerprint) :
    (ready (selected disk candidate.ref reader)).map (fun payload =>
      (payload.effects, RecoveredImage.Compact.retry payload.floor r.slot (fp r) duration available caughtUp
        (payload.lookup r.slot))) =
      some (effects, (directory (Retained.project es)).observe (.retry r) duration available caughtUp) := by
  rw [selected_ready opened, Option.map_some,
    retry_pack fp es effects r duration available caughtUp separate] <;> rfl

#print axioms wrong_file
#print axioms selected_retry
#print axioms successful
#print axioms sole_payload
#print axioms read_written
#print axioms stale_mask
#print axioms retired
#print axioms superseded
#print axioms required_missing
#print axioms alternate
#print axioms selected_ready
#print axioms opened_exact
#print axioms pair_open
#print axioms pending_patch

/-- Compare the full winning digest before projecting it to the catalog
model. No inverse to the writer's projection is needed. -/
def fromRegister (project : D → Nat) (hash : Bytes → Nat) (enc : Encoding)
    (decode : Bytes → Option P) (db through mask floor : Nat) (winner : Option D)
    (media : Option (CheckpointPages Nat)) (files : Nat → Option Bytes) (h : Header D) :=
  if winner = some h.catalog then
    media.bind fun pages =>
      openRegistered hash enc decode db through mask floor (winner.map project) pages files
        ⟨h.through, h.frontier, h.mask, project h.catalog, h.owed⟩
  else none

theorem projected_rival (project : D → Nat) (rival : D)
    (collision : project rival = project h.catalog) (distinct : rival ≠ h.catalog) :
    (some rival).map project = some (project h.catalog) ∧
    fromRegister project hash enc decode db through mask floor (some rival) (some pages) files h = none := by
  simp [fromRegister, collision, distinct]

open RecoveredImage (Source Store Chunk events)
open _root_.Logkeeper.Ideal (Sys)

variable {W B X V A E : Type} {H : _root_.Logkeeper.Ideal.ChainHash D B} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X} {line : Log.Logkeeper.Timeline H d0 key states}
  {src : Source B V A} {store : Store A D} {i : Nat}

/-- The guarded publication supplies the scope, emitted header, top digest
and winning slot. The physical read depends only on the current reference,
fixed codecs, register and retained media. The predecessor digest is
needed for the publication history only. Its retired file is never read. -/
theorem publication_open (project : D → Nat) (fp : Retained.Request → Core.Digest) (xs : List (Chunk V A))
    (effects : List E) (codec : Codec (Payload A E)) (lineage predecessorDigest : Nat)
    (trees : Nat → Option (CheckpointPages Nat)) (objects : Nat → Nat → Option Bytes)
    (access : Nat → Repr.Catalog.Cold.Storage)
    (transfer : Log.RootStore.Transfer disk store.policy store.hash store.noRoot candidate obj)
    (current : candidate.ref.lastMasking = mask) (held : floor ≤ 11)
    (valid : store.validHeader obj.bytes)
    (binding : ∀ a b, store.validHeader a → store.validHeader b → store.hash a = store.hash b → a = b) :
    let payload := pack fp (events xs) effects
    let outputFile := file hash codec 2 42 48 payload
    let t := tree src.db 11 1 outputFile
    let plan := RootPublication.single (rootDigest hash enc t)
    let snapshot := image predecessorDigest outputFile xs
    ∀ x : RootPublication.Publication line src store i plan snapshot candidate.ref,
    x.tag = project →
    winner = (store.register src.db 11).winner →
    trees lineage = some (checkpointPages hash enc t) →
    objects lineage 2 = some (codec.encode payload) →
    (access lineage).permitted 2 = true →
    (access lineage).successor src.db 2 = none →
    (access lineage).metadata 2 = some 2 →
    Log.RootStore.Opens disk store.policy store.hash store.noRoot candidate
      (directRead (access lineage) src.db
        (fromRegister project hash enc codec.decode src.db 11 mask floor winner
          (trees lineage) (objects lineage))) (t, [payload]) := by
  intro payload outputFile t plan snapshot x aligned now retained kept allowed direct descriptor
  let written := RecoveredImage.header store snapshot 11 x.frontier candidate.ref.lastMasking
  have emitted : store.hash written = candidate.ref.root :=
    (congrArg (fun ref : RootRef Nat D => ref.root) x.emitted).symm
  have same : obj.bytes = written :=
    binding _ _ valid x.canonical (transfer.lookup_exact.2.2.trans emitted.symm)
  have won : winner = some written.catalog := now.trans (RootPublication.published x).won
  have named : project written.catalog = rootDigest hash enc t := by
    rw [← aligned]
    exact x.named
  have bounded : mask ≤ 11 := current ▸ (show candidate.ref.lastMasking ≤ 11 from x.bounded)
  let projected : Header Nat :=
    ⟨written.through, written.frontier, written.mask, project written.catalog, written.owed⟩
  have read : openRegistered hash enc codec.decode src.db 11 mask floor (winner.map project)
      (checkpointPages hash enc t) (objects lineage) projected = some (t, [payload]) := by
    exact read_written (tag := id) (h := projected) (f := outputFile)
      (bytes := codec.encode payload) (winner := winner.map project) (t := t)
      (decode := codec.decode) (files := objects lineage) (hash := hash) (enc := enc)
      rfl current bounded held (by rw [won] <;> rfl)
      named rfl rfl rfl kept (codec.decode_encode payload)
  have terminal : Repr.Catalog.Cold.follow (access lineage) src.db 0 outputFile = .opened outputFile := by
    simp [Repr.Catalog.Cold.follow, outputFile, file, allowed, direct,
      Repr.Catalog.Cold.terminal, descriptor]
  have one : required t = [outputFile] := rfl
  apply transfer.opened
  rw [same]
  have decoded : fromRegister project hash enc codec.decode src.db 11 mask floor winner
      (trees lineage) (objects lineage) written = some (t, [payload]) := by
    unfold fromRegister
    split
    · rw [retained]
      exact read
    · contradiction
  simp [directRead, decoded, one, terminal]

#print axioms projected_rival
#print axioms publication_open

end RTDB.System.Multi.RootOpening
