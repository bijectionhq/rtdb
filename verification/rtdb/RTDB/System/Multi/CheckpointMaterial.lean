import RTDB.System.Multi.RecoveredRetry
import RTDB.Repr.Catalog.Pages
import RTDB.System.Multi.RecoveredImage
import RTDB.Writer.RootLife

set_option autoImplicit false

namespace RTDB.System.Multi.CheckpointMaterial

open RTDB.Core.Resolve
open RTDB.Repr.Catalog (File)
open RTDB.Repr.Catalog.Pages
open RTDB.System.Multi.RecoveredImage (Chunk Image Header events writePages)

abbrev Tree := Catalog (Nat × Nat) Nat Nat Nat Nat File
abbrev Encoding := Codecs (Nat × Nat) Nat Nat Nat Nat File Nat

/-- One packed table in this projection. Page names are in the catalog space,
separate from file names. The scalar is the last data version, not the log cut. -/
def tree (db through table : Nat) (f : File) : Tree :=
  ⟨(db, through), [⟨(table, f.last), 2 * through, [⟨0, 2 * through + 1, f⟩]⟩]⟩

def tables (t : Tree) := t.tables.map fun slot => slot.key.1

def required (t : Tree) := t.tables.flatMap fun slot => slot.value.map Entry.value

def identity (hash : Bytes → Nat) (enc : Encoding) (t : Tree) : Writer.RootLife.RootId :=
  ⟨t.metadata.2, rootDigest hash enc t⟩

/-- The mask is the observed last masking position clipped at the frozen physical tip.
The ordinary, unforked flush carries neither a parent pin nor inherited debt.
The certificate still binds the whole encoded object separately. -/
def frozen (hash : Bytes → Nat) (enc : Encoding) (t : Tree) (lastMasking : Nat) : Header Nat :=
  ⟨t.metadata.2, t.metadata.2 + 40, min lastMasking t.metadata.2, (identity hash enc t).digest, []⟩

/-- The boundary flush at logical 49 covers the predecessor through 46.
The second publication at 53 replaces that file and absorbs the adjacent
tail through 48. Both receipt positions survive in the catalog fold. -/
def predecessor (digest : Nat) : File := ⟨1, digest, 1, 42, 46, true⟩

def boundaryOutput (digest : Nat) : Repr.Catalog.Publication :=
  ⟨46, [], some ⟨0, 46⟩, [predecessor digest], none, none⟩

def before (digest : Nat) := Repr.Catalog.applyPublication {} 49 (boundaryOutput digest)

def output (f : File) : Repr.Catalog.Publication :=
  ⟨51, [1], some ⟨46, f.last⟩, [f], none, none⟩

def hot (old : Nat) (f : File) :=
  Repr.Catalog.applyPublication (before old) 53 (output f)

theorem admitted (old current : Nat) :
    let f : File := ⟨2, current, 2, 42, 48, true⟩
    Repr.Catalog.publish {} 49 (boundaryOutput old) = (before old, .applied) ∧
    Repr.Catalog.publish (before old) 53 (output f) = (hot old f, .applied) ∧
    (hot old f).life = [⟨predecessor old, 49, some 53⟩, ⟨f, 53, none⟩] ∧
    (hot old f).live = [f] :=
  ⟨rfl, rfl, rfl, rfl⟩

/-- A proof-side view of the one-file output, independent of any register.
Its receipt directory is richer than the comparison rows kept on media. -/
def image {V A : Type} (old : Nat) (f : File) (xs : List (Chunk V A)) : Image A :=
  ⟨⟨⟨hot old f, []⟩, [], []⟩,
    Retained.project (events xs)⟩

theorem closure {V A : Type} (xs : List (Chunk V A)) (db old : Nat) (f : File)
    (hash : Bytes → Nat) (enc : Encoding) (mark : Nat) (objects : Repr.Catalog.Cold.Objects) :
    let t := tree db 11 1 f
    let h := frozen hash enc t mark
    let s := image old f xs
    (identity hash enc t).through = 11 ∧ tables t = [1] ∧
    HistoryA.basis.version h.through = some h.frontier ∧ h.mask ≤ h.through ∧
    h.owed = s.material.owed ∧ s.material.pins = [] ∧
    restore hash enc h.catalog (checkpointPages hash enc t) = some t ∧
    required t = (writePages s).catalog.1.live ∧
    ∀ g, g ∈ required t ↔ Repr.Catalog.Cold.reachable objects s.material.catalog g := by
  intro t h s
  refine ⟨rfl, rfl, rfl, Nat.min_le_right _ _, rfl, rfl, pages_roundtrip hash enc t, rfl, ?_⟩
  intro g
  change g ∈ [f] ↔ g ∈ [f] ∨ ∃ key runs, (key, runs) ∈ ([] : List Repr.Catalog.Cold.Summary) ∧
    objects key = some runs ∧ g ∈ runs
  simp

/-- The suffix still contains the publication. The catalog recognizes
the incorporated record, while the strict material interpreter expects
a new application and cannot consume this duplicate as a fresh change. -/
theorem incorporated {V A : Type} (xs : List (Chunk V A)) (db old : Nat) (f : File) :
    let s := image old f xs
    Repr.Catalog.resumeCatalog (writePages s).catalog.1
      [(53, .publication (output f))] = s.material.catalog.hot ∧
    RecoveredImage.change db 1 s.material ⟨53, .catalog (.publication (output f))⟩ = none := by
  intro s
  have seen : Repr.Catalog.publish (hot old f) 53 (output f) =
      (hot old f, .alreadyApplied) :=
    Repr.Catalog.retry_idempotent (before old) 53 53 (output f) rfl
  constructor
  · change Repr.Catalog.resumeCatalog (Repr.Catalog.checkpoint (hot old f))
      [(53, .publication (output f))] = hot old f
    rw [Repr.Catalog.resumeCatalog, Repr.Catalog.checkpoint_roundtrip]
    exact congrArg Prod.fst seen
  · simp only [s, image, RecoveredImage.change, Repr.Catalog.step, seen] <;> rfl

/-- The active file suffices for this read projection. Reconstructing
the entire two-publication catalog additionally needs exactly the old
digest in this layout. A held predecessor can distinguish the histories. -/
theorem lifetime_boundary (a b current : Nat) :
    let f : File := ⟨2, current, 2, 42, 48, true⟩
    (hot a f).live = (hot b f).live ∧
    (Repr.Catalog.checkpoint (hot a f) = Repr.Catalog.checkpoint (hot b f) ↔ a = b) := by
  intro f
  refine ⟨rfl, ?_, ?_⟩
  · intro same
    have life : [Repr.Catalog.Life.mk (predecessor a) 49 (some 53), ⟨f, 53, none⟩] =
        [Repr.Catalog.Life.mk (predecessor b) 49 (some 53), ⟨f, 53, none⟩] :=
      congrArg Repr.Catalog.Checkpoint.life same
    have first : Repr.Catalog.Life.mk (predecessor a) 49 (some 53) =
        Repr.Catalog.Life.mk (predecessor b) 49 (some 53) :=
      (List.cons.inj life).1
    exact congrArg (fun entry : Repr.Catalog.Life => entry.file.digest) first
  · intro same
    rw [same]

/-- A held sketch can remain unreadable. The only required file in the
packed layout is still selected, even when its bytes are unavailable. -/
theorem held_sketch (db through table : Nat) (f : File) (sketch : Nat × Nat)
    (held : Option Bytes) (files : Nat → Option Bytes) (missing : files f.name = none) :
    reconcileUnsealedSketch sketch.1 held sketch none = some (some sketch) ∧
    (required (tree db through table f)).mapM (fun ref => files ref.name) = none := by
  refine ⟨an_unreadable_sketch_page_keeps_its_announced_sealed_reference sketch held, ?_⟩
  change [f].mapM (fun ref => files ref.name) = none
  simp [missing]

#print axioms admitted
#print axioms closure
#print axioms incorporated
#print axioms lifetime_boundary
#print axioms held_sketch

open RTDB.System.Multi.RecoveredImage

variable {A E : Type}

structure Payload (A E : Type) where
  floor : Option Core.Time
  receipts : List (Retained.Slot × Compact.Row A)
  effects : List E

private def findRow (key : Retained.Slot) :
    List (Retained.Slot × Compact.Row A) → Option (Compact.Row A)
  | [] => none
  | (slot, row) :: rest => if key = slot then some row else findRow key rest

def Payload.lookup (p : Payload A E) (key : Retained.Slot) := findRow key p.receipts

/-- Lookup always returns a stored row. A payload with duplicate slots
could also contain other rows hidden behind that first match. -/
theorem lookup_mem {p : Payload A E} {k : Retained.Slot} {v : Compact.Row A}
    (h : p.lookup k = some v) : (k, v) ∈ p.receipts := by
  unfold Payload.lookup at h
  generalize p.receipts = rows at h ⊢
  induction rows with
  | nil => cases h
  | cons pair rows ih =>
    rcases pair with ⟨key, row⟩
    rw [findRow] at h
    split at h
    · rename_i same
      exact List.mem_cons.mpr (.inl (Prod.ext same (Option.some.inj h).symm))
    · exact List.mem_cons.mpr (.inr (ih h))

private def collect (read : Retained.Slot → Option (Compact.Row A)) :
    List Retained.Slot → List (Retained.Slot × Compact.Row A)
  | [] => []
  | k :: ks => match read k with
    | none => collect read ks
    | some row => (k, row) :: collect read ks

private theorem find_collect (read : Retained.Slot → Option (Compact.Row A))
    (k : Retained.Slot) (ks : List Retained.Slot) :
    findRow k (collect read ks) = if k ∈ ks then read k else none := by
  induction ks with
  | nil => simp [collect, findRow]
  | cons key ks ih =>
    by_cases same : k = key
    · subst key
      cases h : read k <;> simp [collect, h, findRow, ih]
    · cases h : read key <;> simp [collect, h, findRow, ih, same]

private def slotOf : Retained.Event A → Option Retained.Slot
  | .tx tx => some tx.request.slot
  | .floor _ | .erase _ | .restore .. => none

/-- Enumerate touched slots once and sample their final state, preserving
a withdrawn row without carrying its old decision or admission sample. -/
def pack (fp : Retained.Request → Core.Digest) (es : List (Retained.Event A))
    (effects : List E) : Payload A E :=
  let d := directory (Retained.project es)
  ⟨d.floor, collect (fun k => (d.lookup k).map (Compact.project fp))
    (es.filterMap slotOf).eraseDups, effects⟩

theorem lookup_pack (fp : Retained.Request → Core.Digest) (es : List (Retained.Event A))
    (effects : List E) (k : Retained.Slot) :
    (pack fp es effects).lookup k =
      ((directory (Retained.project es)).lookup k).map (Compact.project fp) := by
  simp only [Payload.lookup, pack, find_collect]
  split
  · rfl
  · rename_i missing
    have empty : (Retained.project es).rows k = none := by
      apply absent_rows es (Retained.project []) k rfl
      intro tx member same
      exact missing (List.mem_eraseDups.mpr (List.mem_filterMap.mpr
        ⟨.tx tx, member, congrArg some same.symm⟩))
    simp [directory, empty]

private theorem collect_sound {read : Retained.Slot → Option (Compact.Row A)}
    {ks : List Retained.Slot} {k : Retained.Slot} {v : Compact.Row A}
    (h : (k, v) ∈ collect read ks) : read k = some v := by
  induction ks with
  | nil => cases h
  | cons key ks ih =>
    rw [collect] at h
    cases found : read key with
    | none => exact ih (by simpa [found] using h)
    | some row =>
      simp only [found, List.mem_cons] at h
      rcases h with same | tail
      · cases same
        exact found
      · exact ih tail

/-- In a packed checkpoint every membership witness is observable,
because each occurrence was sampled from the same final directory. -/
theorem mem_pack {fp : Retained.Request → Core.Digest} {es : List (Retained.Event A)}
    {effects : List E} {k : Retained.Slot} {v : Compact.Row A}
    (h : (k, v) ∈ (pack fp es effects).receipts) :
    (pack fp es effects).lookup k = some v := by
  rw [lookup_pack]
  simp only [pack] at h
  exact collect_sound h

theorem retry_pack (fp : Retained.Request → Core.Digest) (es : List (Retained.Event A))
    (effects : List E) (r : Retained.Request) (duration : Nat) (available caughtUp : Bool)
    (separate : ∀ p t b, (directory (Retained.project es)).lookup r.slot = some ⟨p, t, some b⟩ →
      caughtUp = true → Retained.reached (Retained.project es).floor r.slot.horizon = false →
      available = true → Retained.lapsed (Retained.project es).floor r.slot t duration = false →
      r ≠ b.fingerprint → fp r ≠ fp b.fingerprint) :
    Compact.retry (pack fp es effects).floor r.slot (fp r) duration available caughtUp
      ((pack fp es effects).lookup r.slot) =
      (directory (Retained.project es)).observe (.retry r) duration available caughtUp := by
  rw [lookup_pack]
  exact Compact.retry_eq fp _ r duration available caughtUp separate

def file (hash : Bytes → Nat) (codec : Codec (Payload A E)) (name first last : Nat)
    (p : Payload A E) : File :=
  ⟨name, hash (codec.encode p), name, first, last, true⟩

/-- Keeping every retry row is insufficient. A substitution with different
application effects cannot retain the same root under pairwise binding. -/
theorem substitution (hash : Bytes → Nat) (enc : Encoding) (codec : Codec (Payload A E))
    (db : Nat) (p q : Payload A E) (different : p.effects ≠ q.effects)
    (bindFile : hash (codec.encode p) = hash (codec.encode q) → codec.encode p = codec.encode q)
    (bindPages : DigestInjective hash
      (checkpointPages hash enc (tree db 11 1 (file hash codec 2 42 48 p)))
      (checkpointPages hash enc (tree db 11 1 (file hash codec 2 42 48 q)))) :
    identity hash enc (tree db 11 1 (file hash codec 2 42 48 p)) ≠
      identity hash enc (tree db 11 1 (file hash codec 2 42 48 q)) := by
  intro same
  have eq := root_digest_binds hash enc _ _ bindPages (congrArg Writer.RootLife.RootId.digest same)
  have files : [file hash codec 2 42 48 p] = [file hash codec 2 42 48 q] :=
    congrArg required eq
  have matchFile : file hash codec 2 42 48 p = file hash codec 2 42 48 q :=
    (List.cons.inj files).1
  exact different (congrArg Payload.effects
    (codec.encode_binds (bindFile (congrArg File.digest matchFile))))

#print axioms lookup_mem
#print axioms lookup_pack
#print axioms mem_pack
#print axioms retry_pack
#print axioms substitution

end RTDB.System.Multi.CheckpointMaterial
