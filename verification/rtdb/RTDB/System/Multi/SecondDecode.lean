import RTDB.System.Multi.ControlOpening
import RTDB.System.Multi.NativeSegment
import Logkeeper.RecoveredInterval

set_option autoImplicit false

/-!
See spec/writer.allium (recovery, writer claim) and llm-wiki kernel/{writes,authority}.

Decode the surviving control suffix of the second physical boot and derive the writer's reacquisition.
The opened image fixes its cut, its root digest, the stored digest of its last frame, the last transaction
version it covers and the epoch of the last claim it contains (`Anchor`).
The survivors above the cut are stored entries, each the keeper frame together with the entry's own
sections, exactly as the writer stored them (`Stored`).
`decode` is a function of those two arguments alone.
No owner map, control list, served head, epoch or logical history is an argument.

The schedule it accepts is the one the third writer wrote and the fourth election closed:
the Own cut through the image's last transaction, one or more tables, the publication of the image's
root, its cover naming the publication's position, then the next tenure's boundary (the empty carrier
with its boundary cut naming the sealed end, `FlushCut::Boundary`) and its claim.
Every record must sit at the next position, carry the previous record's stored digest as its header
link and belong to the database and tenure it claims; the claim must name an epoch above the image's.
In this model stored digests are positional (`HistoryA.digest n`), so the link check proves contiguity
of positions, not content identity: a table replaced consistently in frame and page still decodes
(`forgedTable`).
Content identity comes from the keeper's seal chain over the selected physical records
(`RecoveredInterval.select` over stored entries; `tampered` refuses the forged table); the decoder adds
the checks that the anchor and schedule can make.
The result (`Decoded`) carries every control effect: the Own version, the tables in flush order, the
published root and frontier, the publication and cover positions, the boundary and what it freezes, the
new epoch and the head with its digest.

`reacquire` turns a decoded suffix and the keeper's head reply into the next claim the rebooting writer
submits: one epoch above the decoded claim, handing off at the decoded head with its digest.
It refuses a register that has moved past the decoded epoch or a served head other than the decoded one.
The register write that makes the claim win is the keeper's (`Logkeeper.RegisterElection`); a second boot
computing the same claim is refused there, not here.
The head digest does not bind the claimed epoch, so `Next.link` cannot separate rival claims; the
register's conditional write is the only arbiter.

Production counterparts (rust/crates/log, tx): `predecessor` at the roll is the seal envelope's
`rolling_from` check (`Refusal::InvalidBasis`, definite), not the tenure's `epoch_predecessor`;
`epoch` on a claim is a fenced conflict; `staleRegister` and `otherHead` are a moved head, re-observed
and retried, then busy. `ordering`, `identity`, `malformed`, `missing` and `trailing` are entry decode
refusals of replay; within this model they have no separate production class (model-only labels).

Core frames alone cannot carry these effects (`frames_lose`, `no_frame_reader`): a publication, its cover
and the Own cut at one position and predecessor are the same Core frame, because Core has no arm for them.
That is a loss of the Core projection, not of the physical record.
The keeper's row is the stored entry, whose payload in production is the canonically encoded section list
sealed under the frame's header digest; the sections share their frame's position, bytes and lifetime.
The boot therefore decodes what Logkeeper's survivor reader selects from each segment's physical rows
(`fromSelection`, `fromMembers`), and section custody is derived from the seal chain (`custody`), not
assumed; the pair `frames_lose` exhibits is refused by the chain (`swappedSection`), and for the keeper
read a missing or trimmed section is a missing or trimmed page (`missingSection`, `trimmedSections`,
`lifetime`); RootPublish's root-object copy is outside this read (see Physical records).

`actual` decodes the actual 14–20 shape.
The separators change one physical fact each and name the refusal: a broken link at 14, a foreign tenure
at 15, a torn table at 16, cover before publication at 17, a foreign root at 17, a log ending at 17,
a page missing across the roll at 19, a duplicate at 18, a boundary cut naming another end at 19, an
older image's anchor, a stale claim at 20,
a register that moved on and a lagging served head.
`forgedTable` is the converse separator: what the decoder does not authenticate, which the seal chain
refuses (`tampered`).
-/

namespace RTDB.System.Multi.SecondDecode

open _root_.Logkeeper.Ideal (BatchSeal)
open _root_.RTDB.Writer.RootLife (RootId)
open NativeControl (Encoding Slot frame)
open ControlOpening (Section Entry project)
open ProducedSuffix (Control)

noncomputable section
open Classical

variable {V : Type}

/-! ## Inputs -/

/-- What the opened image fixes about the log above it. -/
structure Anchor where
  db : Nat
  /-- Last position the opened root covers. -/
  cut : Nat
  /-- Digest of the opened root through `cut`. -/
  root : Nat
  /-- Stored digest of the image's frame at `cut`. -/
  link : Core.Digest
  /-- Version of the last transaction at or below `cut`. -/
  through : Nat
  /-- Epoch of the last claim at or below `cut`: the tenure that writes above it. -/
  epoch : Nat

/-- One physical entry: the keeper frame and the entry's own sections, as stored. -/
abbrev Stored (V : Type) := Entry V

inductive Stage where
  | own | tables | publish | cover | boundary | claim
  deriving DecidableEq, Repr

inductive Refusal where
  /-- The frame does not link to the previous stored digest. -/
  | predecessor (pos : Nat)
  /-- Not the next position, or a control outside its place in the schedule. -/
  | ordering (pos : Nat)
  /-- Another database or tenure, or a claim not above the image's epoch. -/
  | epoch (pos : Nat)
  /-- An Own, publication or cover that does not name the image. -/
  | identity (pos : Nat)
  /-- Sections that are not one control matching the frame's carrier. -/
  | malformed (pos : Nat)
  /-- The log ends before this control. -/
  | missing (stage : Stage)
  /-- A record past the claim. -/
  | trailing (pos : Nat)
  deriving DecidableEq, Repr

structure Cursor where
  pos : Nat
  digest : Core.Digest

def Anchor.start (a : Anchor) : Cursor := ⟨a.cut, a.link⟩

/-! ## The decoder -/

/-- Position and predecessor of one record. -/
def step (c : Cursor) (x : Stored V) : Except Refusal Cursor :=
  if x.record.pos ≠ c.pos + 1 then .error (.ordering x.record.pos)
  else if x.record.header.prev ≠ c.digest then .error (.predecessor x.record.pos)
  else .ok ⟨x.record.pos, x.record.stored.digest⟩

/-- Database and tenure of one record. -/
def tenure (db epoch : Nat) (x : Stored V) : Except Refusal Unit :=
  if x.db = db ∧ x.epoch = epoch then .ok () else .error (.epoch x.record.pos)

/-- A record of the image's tenure at the next position. -/
def link (a : Anchor) (c : Cursor) (x : Stored V) : Except Refusal Cursor :=
  match step c x with
  | .error r => .error r
  | .ok c' => match tenure a.db a.epoch x with
    | .error r => .error r
    | .ok () => .ok c'

/-- The one control a record carries, checked against its frame's carrier. -/
def single (e : Encoding V) (x : Stored V) : Except Refusal Section :=
  match x.sections with
  | [s] => if x.record.stored.entry = s.carrier e x.record.pos then .ok s
      else .error (.malformed x.record.pos)
  | _ => .error (.malformed x.record.pos)

/-- The Own cut right above the image, through the image's last transaction. -/
def own (e : Encoding V) (a : Anchor) : List (Stored V) → Except Refusal (Cursor × Nat × List (Stored V))
  | [] => .error (.missing .own)
  | x :: xs => match link a a.start x with
    | .error r => .error r
    | .ok c => match single e x with
      | .error r => .error r
      | .ok (.own tx) => if tx = a.through then .ok (c, tx, xs) else .error (.identity x.record.pos)
      | .ok _ => .error (.ordering x.record.pos)

/-- Tables in flush order, closed by the publication of the image's root. -/
def tables (e : Encoding V) (a : Anchor) :
    Cursor → List (Nat × Repr.Catalog.Publication) → List (Stored V) →
      Except Refusal (Cursor × List (Nat × Repr.Catalog.Publication) × Nat × List (Stored V))
  | _, _, [] => .error (.missing .publish)
  | c, acc, x :: xs => match link a c x with
    | .error r => .error r
    | .ok c' => match single e x with
      | .error r => .error r
      | .ok (.table t p) => tables e a c' (acc ++ [(t, p)]) xs
      | .ok (.root (.publish id frontier)) =>
        if acc = [] then .error (.missing .tables)
        else if id ≠ ⟨a.cut, a.root⟩ then .error (.identity x.record.pos)
        else .ok (c', acc, frontier, xs)
      | .ok _ => .error (.ordering x.record.pos)

/-- The cover of the published root, naming the publication's position. -/
def cover (e : Encoding V) (a : Anchor) (c : Cursor) : List (Stored V) →
    Except Refusal (Cursor × List (Stored V))
  | [] => .error (.missing .cover)
  | x :: xs => match link a c x with
    | .error r => .error r
    | .ok c' => match single e x with
      | .error r => .error r
      | .ok (.root (.cover id at_)) =>
        if id ≠ ⟨a.cut, a.root⟩ then .error (.identity x.record.pos)
        else if at_ ≠ c.pos then .error (.ordering x.record.pos)
        else .ok (c', xs)
      | .ok _ => .error (.ordering x.record.pos)

/-- The epoch a writer claim frame names. -/
def claimed : Core.Entry V → Option Nat
  | .claim ⟨epoch, .writer⟩ => some epoch
  | _ => none

/-- The next tenure's boundary and claim, the last two records.
The boundary's frame is the empty carrier and its one section is the boundary cut, which must name the
sealed end it continues, the cover's position (`rtdb_tx::replay::cut`, `SegmentStart::boundary`).
The new epoch is read from the claim frame and must lie above the image's. -/
def opening (e : Encoding V) (a : Anchor) (c : Cursor) : List (Stored V) →
    Except Refusal (Nat × Option Nat × Nat × Cursor)
  | [] => .error (.missing .boundary)
  | x :: rest => match step c x with
    | .error r => .error r
    | .ok b =>
      if (claimed x.record.stored.entry).isSome then .error (.missing .boundary)
      else if x.record.stored.entry ≠ .batch ⟨e.time x.record.pos, [], none, none⟩ then
        .error (.malformed x.record.pos)
      else match x.sections with
      | [.boundary endLsn frozen] =>
        if endLsn ≠ c.pos then .error (.identity x.record.pos)
        else match rest with
        | [] => .error (.missing .claim)
        | y :: more => match step b y with
          | .error r => .error r
          | .ok h => match claimed y.record.stored.entry, y.sections with
            | some epoch, [] =>
              if epoch ≤ a.epoch then .error (.epoch y.record.pos)
              else match tenure a.db epoch x, tenure a.db epoch y with
                | .ok (), .ok () => match more with
                  | [] => .ok (b.pos, frozen, epoch, h)
                  | z :: _ => .error (.trailing z.record.pos)
                | .error r, _ => .error r
                | _, .error r => .error r
            | _, _ => .error (.missing .claim)
      | _ => .error (.malformed x.record.pos)

/-- Every control effect of the surviving suffix. -/
structure Decoded where
  /-- Version the Own cut freezes. -/
  own : Nat
  tables : List (Nat × Repr.Catalog.Publication)
  published : RootId
  frontier : Nat
  publishedAt : Nat
  /-- Position of the cover: the last record of the image's tenure, where the next election sealed it. -/
  coveredAt : Nat
  boundaryAt : Nat
  /-- Transaction the boundary cut freezes. -/
  frozen : Option Nat
  /-- Epoch of the claim above the cover. -/
  epoch : Nat
  head : Nat
  headDigest : Core.Digest

def decode (e : Encoding V) (a : Anchor) (xs : List (Stored V)) : Except Refusal Decoded :=
  match own e a xs with
  | .error r => .error r
  | .ok (c₁, tx, xs₁) => match tables e a c₁ [] xs₁ with
    | .error r => .error r
    | .ok (c₂, ts, frontier, xs₂) => match cover e a c₂ xs₂ with
      | .error r => .error r
      | .ok (c₃, xs₃) => match opening e a c₃ xs₃ with
        | .error r => .error r
        | .ok (b, frozen, epoch, h) =>
          .ok ⟨tx, ts, ⟨a.cut, a.root⟩, frontier, c₂.pos, c₃.pos, b, frozen, epoch, h.pos, h.digest⟩

/-! ## Reacquisition -/

/-- The claim the rebooting writer submits to the register.
`link` names the head it hands off from; it does not bind `epoch`, and rivals with the same `Next` are
told apart only by the register's conditional write. -/
structure Next where
  epoch : Nat
  handoff : Nat
  link : Core.Digest
  deriving DecidableEq

/-- `register` is the keeper's head reply: register epoch and served head. -/
def reacquire (d : Decoded) (register : Nat × Nat) : Except Refusal Next :=
  if register.1 ≠ d.epoch then .error (.epoch d.head)
  else if register.2 ≠ d.head then .error (.ordering d.head)
  else .ok ⟨d.epoch + 1, d.head, d.headDigest⟩

/-! ## What the writer stores -/

/-- A control entry: the keeper frame and its one section. -/
def control (e : Encoding V) (db epoch n : Nat) (prev : Slot V) (body : Control (Slot V)) : Stored V :=
  ⟨db, epoch, frame e n prev body, [project body]⟩

/-- The writer claim frame at `stop + 2`, linked to the boundary frame. -/
def claimFrame (stop epoch : Nat) (first : Core.Framed V) : Core.Framed V :=
  ⟨stop + 2, ⟨first.stored.digest, none⟩, ⟨.claim ⟨epoch, .writer⟩, HistoryA.digest (stop + 2)⟩⟩

/-- The next tenure's boundary at `stop + 1` (`NativeSegment.frame`), stored with its boundary cut
continuing the sealed end `stop` (`FlushCut::Boundary`, `cut_boundary`). -/
def boundary (e : Encoding V) (db epoch stop : Nat) (prev : Slot V) (frozen : Option Nat) : Stored V :=
  ⟨db, epoch, NativeSegment.frame e stop prev, [.boundary stop frozen]⟩

def claim (db epoch stop : Nat) (first : Core.Framed V) : Stored V :=
  ⟨db, epoch, claimFrame stop epoch first, []⟩

theorem control_record (e : Encoding V) (db epoch n : Nat) (prev : Slot V) (body : Control (Slot V)) :
    (control e db epoch n prev body).record = frame e n prev body := rfl

theorem boundary_record (e : Encoding V) (db epoch stop : Nat) (prev : Slot V) (frozen : Option Nat) :
    (boundary e db epoch stop prev frozen).record = NativeSegment.frame e stop prev := rfl

theorem claim_record (db epoch stop : Nat) (first : Core.Framed V) :
    (claim db epoch stop first).record = claimFrame stop epoch first := rfl

/-! ## The actual shape: Own at 14, tables 15 and 16, publication 17, cover 18, boundary 19, claim 20 -/

/-- The writer's inputs above the image at 13. `prev` is the image's frame at 13. -/
structure Suffix (V : Type) where
  prev : Slot V
  tip : Nat × BatchSeal (List (Slot V))
  t₁ : Nat
  p₁ : Repr.Catalog.Publication
  t₂ : Nat
  p₂ : Repr.Catalog.Publication
  frontier : Nat
  /-- Epoch of the next tenure's claim. -/
  next : Nat
  /-- Transaction the next tenure's boundary cut freezes (`live.frozen()` at the claim). -/
  frozen : Option Nat

namespace Suffix

variable (e : Encoding V) (a : Anchor) (s : Suffix V)

def f14 := frame e 14 s.prev (.cut s.tip)
def f15 := frame e 15 (some (s.f14 e)) (.table (s.t₁, s.p₁))
def f16 := frame e 16 (some (s.f15 e)) (.table (s.t₂, s.p₂))
def f17 := frame e 17 (some (s.f16 e)) (.sectionAt (.publish ⟨13, a.root⟩ s.frontier))
def f18 := frame e 18 (some (s.f17 e a)) (.sectionAt (.cover ⟨13, a.root⟩ 17))
def f19 := NativeSegment.frame e 18 (some (s.f18 e a))
def f20 := claimFrame 18 s.next (s.f19 e a)

def e14 := control e a.db a.epoch 14 s.prev (.cut s.tip)
def e15 := control e a.db a.epoch 15 (some (s.f14 e)) (.table (s.t₁, s.p₁))
def e16 := control e a.db a.epoch 16 (some (s.f15 e)) (.table (s.t₂, s.p₂))
def e17 := control e a.db a.epoch 17 (some (s.f16 e)) (.sectionAt (.publish ⟨13, a.root⟩ s.frontier))
def e18 := control e a.db a.epoch 18 (some (s.f17 e a)) (.sectionAt (.cover ⟨13, a.root⟩ 17))
def e19 := boundary e a.db s.next 18 (some (s.f18 e a)) s.frozen
def e20 := claim a.db s.next 18 (s.f19 e a)

/-- The seven stored entries, as the third and next writers stored them. -/
def stored : List (Stored V) :=
  [s.e14 e a, s.e15 e a, s.e16 e a, s.e17 e a, s.e18 e a, s.e19 e a, s.e20 e a]

/-- The keeper frames of the stored entries are the writer's native frames. -/
theorem frames : (s.stored e a).map Entry.record =
    [s.f14 e, s.f15 e, s.f16 e, s.f17 e a, s.f18 e a, s.f19 e a, s.f20 e a] := rfl

/-- What the image must satisfy for this suffix: cut 13, its frame's digest is the link of 14, the Own
names its last transaction, and the next claim lies above its epoch. -/
structure Fits : Prop where
  cut : a.cut = 13
  link : (s.prev.map fun f => f.stored.digest).getD (HistoryA.digest 0) = a.link
  through : s.tip.1 = a.through
  above : a.epoch < s.next

def decoded : Decoded :=
  ⟨a.through, [(s.t₁, s.p₁), (s.t₂, s.p₂)], ⟨13, a.root⟩, s.frontier, 17, 18, 19, s.frozen, s.next, 20,
    HistoryA.digest 20⟩

/-- The sections the writers stored with 14–20; the boundary carries its cut, the claim none. -/
def pages (p : Nat) : List Section :=
  if p = 14 then [.own s.tip.1]
  else if p = 15 then [.table s.t₁ s.p₁]
  else if p = 16 then [.table s.t₂ s.p₂]
  else if p = 17 then [.root (.publish ⟨13, a.root⟩ s.frontier)]
  else if p = 18 then [.root (.cover ⟨13, a.root⟩ 17)]
  else if p = 19 then [.boundary 18 s.frozen]
  else []

end Suffix

/-- The actual suffix decodes to its effects: Own through the image's last transaction at 14, both tables,
the image's root published at 17 and covered at 18, the boundary at 19, the new epoch and head 20. -/
theorem actual (e : Encoding V) (a : Anchor) (s : Suffix V) (fits : s.Fits a) :
    decode e a (s.stored e a) = .ok (s.decoded a) := by
  have fresh : ¬ s.next ≤ a.epoch := Nat.not_le.mpr fits.above
  simp [decode, own, tables, cover, opening, link, step, tenure, single, claimed,
    Anchor.start, Suffix.stored, Suffix.decoded, Suffix.e14, Suffix.e15, Suffix.e16, Suffix.e17,
    Suffix.e18, Suffix.e19, Suffix.e20, Suffix.f14, Suffix.f15, Suffix.f16, Suffix.f17,
    Suffix.f18, Suffix.f19, control, boundary, claim, claimFrame, frame, NativeControl.entry,
    NativeSegment.frame, project, Section.carrier, fits.cut, fits.link, fits.through, fresh]

/-- The rebooting writer claims one epoch above the decoded claim at the decoded head. -/
theorem reacquired (e : Encoding V) (a : Anchor) (s : Suffix V) (fits : s.Fits a) :
    (decode e a (s.stored e a)).bind (fun d => reacquire d (s.next, 20)) =
      .ok ⟨s.next + 1, 20, HistoryA.digest 20⟩ := by
  rw [actual e a s fits]
  simp [reacquire, Suffix.decoded, Except.bind]

/-! ## Physical records

The keeper's row is the stored entry itself, never a Core frame with a page beside it.
In production the continuing payload of a control is its canonically encoded section list
(`rtdb_tx::log_entry::encode_continuing`, refused when noncanonical by `rtdb_history::Entry::try_decode`), sealed
under the frame header digest (`SegmentLog::frame`) that the writer's packet seal commits to, and
reopened from the same bytes (`decode_record_frame`, `decode_continuing_body`).
A FlushCut (Own or boundary), RootCovered or CatalogPublish section is never stored apart from its
sealed frame: it lives at its frame's position, in its frame's bytes, for its frame's lifetime
(CatalogPublish's effects reach the catalog closure a later root names, its section bytes do not).
The whole sealed frame can have one more durable home: a certified recovery image's suffix copies the
retained frame bytes above its root verbatim (`image_export`, `ImageRecord.batch`), so a boot from such
an image reads the same physical rows from the image instead of the keeper.
RootPublish has two more: the root object it publishes carries the same encoded section
(`durable_roots::RootRef::encode`, `ImportedRoot::encode`), and a parked head carries those root bytes
(`RootRef::park`, `Next::Park`); `RootNamed::Publication` resolves a publication from the root object
without the frame.
This decoder reads the frame's copy and checks its root identity against the anchor, which the opened
image (that root object) supplies; the publication's frontier is checked against nothing else.
So the reader below is Logkeeper's survivor reader (`RecoveredInterval.select`) over physical rows,
and the custody of the sections this boot reads is keeper custody of those rows, derived from the seal
chain (`fromSelection`, `custody`), not a separate premise.
A root-object read of the publication without frame 17 is a different, unmodelled path, not this boot.
The remaining premises are the keeper's own: `ChainInjective` (collision resistance) and an
authentic newest seal per segment (X-1).
-/

section Physical

open _root_.Logkeeper.Ideal (ChainInjective chainTo Sys)
open _root_.Logkeeper.RecoveredInterval (select memberPages)

variable {D : Type}

/-- What the segment logs hold at 14–20: the entries the third and next writers appended.
Producer: the keeper's append of the writer's stored entry (`RecordLog::encode`). -/
structure Suffix.Written (e : Encoding V) (a : Anchor) (s : Suffix V) (log₃ log₄ : Nat → Stored V) :
    Prop where
  r14 : log₃ 14 = s.e14 e a
  r15 : log₃ 15 = s.e15 e a
  r16 : log₃ 16 = s.e16 e a
  r17 : log₃ 17 = s.e17 e a
  r18 : log₃ 18 = s.e18 e a
  r19 : log₄ 19 = s.e19 e a
  r20 : log₄ 20 = s.e20 e a

/-- The five records segment three keeps above the image. -/
theorem Suffix.Written.third {e : Encoding V} {a : Anchor} {s : Suffix V} {log₃ log₄ : Nat → Stored V}
    (w : s.Written e a log₃ log₄) :
    (List.range (18 - 13)).map (fun i => log₃ (13 + i + 1)) =
      [s.e14 e a, s.e15 e a, s.e16 e a, s.e17 e a, s.e18 e a] := by
  show [log₃ 14, log₃ 15, log₃ 16, log₃ 17, log₃ 18] = _
  rw [w.r14, w.r15, w.r16, w.r17, w.r18]

/-- The boundary and claim segment four keeps. -/
theorem Suffix.Written.fourth {e : Encoding V} {a : Anchor} {s : Suffix V} {log₃ log₄ : Nat → Stored V}
    (w : s.Written e a log₃ log₄) :
    (List.range (20 - 18)).map (fun i => log₄ (18 + i + 1)) = [s.e19 e a, s.e20 e a] := by
  show [log₄ 19, log₄ 20] = _
  rw [w.r19, w.r20]

/-- The boot decodes what the keeper selects from each segment's survivors: segment three over
(13, 18] and segment four over (18, 20], each under its own authentic newest seal.
No section function, page map or logical row is an argument; the rows are the selection's output. -/
theorem fromSelection [DecidableEq D] {H : D → Stored V → D} {d0 : D} (inj : ChainInjective H)
    (e : Encoding V) (a : Anchor) (s : Suffix V) (fits : s.Fits a) {log₃ log₄ : Nat → Stored V}
    (written : s.Written e a log₃ log₄)
    {anchor₃ anchor₄ : D} {seals₃ seals₄ : List (BatchSeal D)} {pages₃ pages₄ : Nat → Option (Stored V)}
    {rows₃ rows₄ : List (Stored V)} {b₃ b₄ : BatchSeal D}
    (chosen₃ : select H 13 anchor₃ 18 seals₃ pages₃ = some rows₃)
    (top₃ : b₃ ∈ seals₃) (ends₃ : b₃.last = 18) (authentic₃ : b₃.chain = chainTo H d0 log₃ 18)
    (chosen₄ : select H 18 anchor₄ 20 seals₄ pages₄ = some rows₄)
    (top₄ : b₄ ∈ seals₄) (ends₄ : b₄.last = 20) (authentic₄ : b₄.chain = chainTo H d0 log₄ 20) :
    decode e a (rows₃ ++ rows₄) = .ok (s.decoded a) := by
  obtain ⟨_, _, same₃⟩ := _root_.Logkeeper.RecoveredInterval.sound inj chosen₃ top₃ ends₃ authentic₃
  obtain ⟨_, _, same₄⟩ := _root_.Logkeeper.RecoveredInterval.sound inj chosen₄ top₄ ends₄ authentic₄
  rw [same₃, same₄, written.third, written.fourth]
  exact actual e a s fits

/-- Section custody, derived: every page a selection accepted holds exactly the sections the writer
stored at its position, the Own at 14, the tables at 15 and 16, the publication at 17, the cover at
18, the boundary cut continuing 18 at 19, and none at the claim. -/
theorem custody [DecidableEq D] {H : D → Stored V → D} {d0 : D} (inj : ChainInjective H)
    (e : Encoding V) (a : Anchor) (s : Suffix V) {log₃ log₄ : Nat → Stored V}
    (written : s.Written e a log₃ log₄)
    {anchor₃ anchor₄ : D} {seals₃ seals₄ : List (BatchSeal D)} {pages₃ pages₄ : Nat → Option (Stored V)}
    {rows₃ rows₄ : List (Stored V)} {b₃ b₄ : BatchSeal D}
    (chosen₃ : select H 13 anchor₃ 18 seals₃ pages₃ = some rows₃)
    (top₃ : b₃ ∈ seals₃) (ends₃ : b₃.last = 18) (authentic₃ : b₃.chain = chainTo H d0 log₃ 18)
    (chosen₄ : select H 18 anchor₄ 20 seals₄ pages₄ = some rows₄)
    (top₄ : b₄ ∈ seals₄) (ends₄ : b₄.last = 20) (authentic₄ : b₄.chain = chainTo H d0 log₄ 20) :
    ∀ p, 13 < p → p ≤ 20 →
      ((if p ≤ 18 then pages₃ p else pages₄ p).map Entry.sections) = some (s.pages a p) := by
  obtain ⟨_, held₃, _⟩ := _root_.Logkeeper.RecoveredInterval.sound inj chosen₃ top₃ ends₃ authentic₃
  obtain ⟨_, held₄, _⟩ := _root_.Logkeeper.RecoveredInterval.sound inj chosen₄ top₄ ends₄ authentic₄
  intro p lo hi
  have window : p = 14 ∨ p = 15 ∨ p = 16 ∨ p = 17 ∨ p = 18 ∨ p = 19 ∨ p = 20 := by omega
  rcases window with rfl | rfl | rfl | rfl | rfl | rfl | rfl
  · simp [held₃ 14 (by decide) (by decide), written.r14, Suffix.e14, control, project, Suffix.pages]
  · simp [held₃ 15 (by decide) (by decide), written.r15, Suffix.e15, control, project, Suffix.pages]
  · simp [held₃ 16 (by decide) (by decide), written.r16, Suffix.e16, control, project, Suffix.pages]
  · simp [held₃ 17 (by decide) (by decide), written.r17, Suffix.e17, control, project, Suffix.pages]
  · simp [held₃ 18 (by decide) (by decide), written.r18, Suffix.e18, control, project, Suffix.pages]
  · simp [held₄ 19 (by decide) (by decide), written.r19, Suffix.e19, boundary, Suffix.pages]
  · simp [held₄ 20 (by decide) (by decide), written.r20, Suffix.e20, claim, Suffix.pages]

/-- The positive construction on actual keeper state: one member of each segment that still holds
the interval, with the writers' packets over it, yields selections that decode to the effects.
It needs a member of segment three trimmed no further than 13 and accepted through 18, so it serves the
partial-trim branch only; after segment three is retired no member qualifies, and that boot reads a
replacement image instead. -/
theorem fromMembers {K W X : Type} [DecidableEq D] {H : D → Stored V → D} {d0 : D}
    (e : Encoding V) (a : Anchor) (s : Suffix V) (fits : s.Fits a)
    (st : Sys K W (Stored V) X) (k₃ k₄ : K) (S₃ S₄ : Nat) {packets₃ packets₄ : List (BatchSeal D)}
    (written : s.Written e a (st.log S₃) (st.log S₄))
    (run₃ : _root_.Logkeeper.Ideal.Export.PacketRun H d0 (st.log S₃) 13 18 packets₃)
    (present₃ : st.Present k₃ S₃) (base₃ : st.trimBase k₃ S₃ ≤ 13 + 1) (acc₃ : 18 ≤ st.acc k₃ S₃)
    (run₄ : _root_.Logkeeper.Ideal.Export.PacketRun H d0 (st.log S₄) 18 20 packets₄)
    (present₄ : st.Present k₄ S₄) (base₄ : st.trimBase k₄ S₄ ≤ 18 + 1) (acc₄ : 20 ≤ st.acc k₄ S₄) :
    select H 13 (chainTo H d0 (st.log S₃) 13) 18 packets₃ (memberPages st k₃ S₃) =
        some [s.e14 e a, s.e15 e a, s.e16 e a, s.e17 e a, s.e18 e a] ∧
      select H 18 (chainTo H d0 (st.log S₄) 18) 20 packets₄ (memberPages st k₄ S₄) =
        some [s.e19 e a, s.e20 e a] ∧
      decode e a ([s.e14 e a, s.e15 e a, s.e16 e a, s.e17 e a, s.e18 e a] ++ [s.e19 e a, s.e20 e a]) =
        .ok (s.decoded a) := by
  refine ⟨?_, ?_, actual e a s fits⟩
  · rw [_root_.Logkeeper.RecoveredInterval.member run₃ present₃ base₃ acc₃, written.third]
  · rw [_root_.Logkeeper.RecoveredInterval.member run₄ present₄ base₄ acc₄, written.fourth]

/-- One page carries the frame and its sections together: a member never holds a frame whose
sections it lost, and trimming removes both at once. -/
theorem lifetime {K W X : Type} (st : Sys K W (Stored V) X) (k : K) (S p : Nat) :
    ((memberPages st k S p).map Entry.record).isSome = ((memberPages st k S p).map Entry.sections).isSome := by
  cases memberPages st k S p <;> rfl

theorem trimmedSections {K W X : Type} {st : Sys K W (Stored V) X} {k : K} {S p : Nat}
    (below : p < st.trimBase k S) : (memberPages st k S p).map Entry.sections = none := by
  rw [_root_.Logkeeper.RecoveredInterval.memberPages_trimmed below]
  rfl

/-! ### Separators over physical records -/

/-- The obstruction's pair, physically: the cover's sections stored under the publication's frame at 17.
Both entries have the same Core frame (`frames_lose`), yet the authentic seal over the writer's records
refuses the selection through 18. -/
theorem swappedSection [DecidableEq D] {H : D → Stored V → D} {d0 : D} (inj : ChainInjective H)
    (e : Encoding V) (a : Anchor) (s : Suffix V) {log₃ log₄ : Nat → Stored V}
    (written : s.Written e a log₃ log₄) {anchor : D} {seals : List (BatchSeal D)}
    {pages : Nat → Option (Stored V)} {b : BatchSeal D}
    (top : b ∈ seals) (ends : b.last = 18) (authentic : b.chain = chainTo H d0 log₃ 18)
    (read : pages 17 = some ⟨a.db, a.epoch, (s.e17 e a).record, [.root (.cover ⟨13, a.root⟩ 17)]⟩) :
    (⟨a.db, a.epoch, (s.e17 e a).record, [.root (.cover ⟨13, a.root⟩ 17)]⟩ : Stored V).record =
        (s.e17 e a).record ∧
      select H 13 anchor 18 seals pages = none := by
  refine ⟨rfl, _root_.Logkeeper.RecoveredInterval.corrupt inj top ends authentic (by decide) (by decide)
    read ?_⟩
  rw [written.r17]
  intro same
  have := congrArg Entry.sections same
  simp [Suffix.e17, control, project] at this

/-- Any accepted page other than the writer's record, such as a table forged consistently in frame
and section (`forgedTable`) or a torn section, refuses the read: the seal chain supplies the content
identity the decoder does not check. -/
theorem tampered [DecidableEq D] {H : D → Stored V → D} {d0 : D} (inj : ChainInjective H)
    {log₃ : Nat → Stored V} {anchor : D} {seals : List (BatchSeal D)}
    {pages : Nat → Option (Stored V)} {b : BatchSeal D} {p : Nat} {r : Stored V}
    (top : b ∈ seals) (ends : b.last = 18) (authentic : b.chain = chainTo H d0 log₃ 18)
    (lo : 13 < p) (hi : p ≤ 18) (read : pages p = some r) (other : r ≠ log₃ p) :
    select H 13 anchor 18 seals pages = none :=
  _root_.Logkeeper.RecoveredInterval.corrupt inj top ends authentic lo hi read other

/-- In the keeper read, a section that did not survive is a page that did not survive: the whole read is
refused, whatever the frames of the neighbouring pages say. The publication's root-object copy is a
separate path this read does not consult. -/
theorem missingSection [DecidableEq D] {H : D → Stored V → D} {anchor : D}
    {seals : List (BatchSeal D)} {pages : Nat → Option (Stored V)} {p : Nat}
    (lo : 13 < p) (hi : p ≤ 18) (absent : pages p = none) :
    select H 13 anchor 18 seals pages = none :=
  _root_.Logkeeper.RecoveredInterval.missing lo hi absent

end Physical

/-! ## Obstruction: frames alone -/

/-- A publication, its cover and the Own cut at one position and predecessor are one Core frame. -/
theorem frames_lose (e : Encoding V) (n : Nat) (prev : Slot V) (id : RootId) (f p : Nat)
    (tip : Nat × BatchSeal (List (Slot V))) :
    frame e n prev (.sectionAt (.publish id f)) = frame e n prev (.sectionAt (.cover id p)) ∧
      frame e n prev (.sectionAt (.cover id p)) = frame e n prev (.cut tip) :=
  ⟨rfl, rfl⟩

/-- No reader of keeper frames tells a publication from its cover. -/
theorem no_frame_reader (e : Encoding V) (n : Nat) (prev : Slot V) (id : RootId) (f p : Nat) :
    ¬ ∃ read : Core.Framed V → Option Section,
      read (frame e n prev (.sectionAt (.publish id f))) = some (.root (.publish id f)) ∧
      read (frame e n prev (.sectionAt (.cover id p))) = some (.root (.cover id p)) := by
  rintro ⟨read, published, covered⟩
  have same : read (frame e n prev (.sectionAt (.cover id p))) = some (.root (.publish id f)) :=
    published
  have := same.symm.trans covered
  simp at this

/-! ## Separating histories: one physical fact each, on the actual suffix -/

section Separators

variable (e : Encoding V) (a : Anchor) (s : Suffix V)

/-- 14 does not link to the image's frame at 13. -/
theorem brokenLink (cut : a.cut = 13)
    (broken : (s.prev.map fun f => f.stored.digest).getD (HistoryA.digest 0) ≠ a.link) :
    decode e a (s.stored e a) = .error (.predecessor 14) := by
  simp [decode, own, link, step, Anchor.start, Suffix.stored, Suffix.e14, control, frame, cut, broken]

/-- 15 was stored by another tenure. -/
theorem foreignTenure (fits : s.Fits a) (other : Nat) (foreign : other ≠ a.epoch) :
    decode e a [s.e14 e a, ⟨a.db, other, s.f15 e, [project (V := V) (.table (s.t₁, s.p₁))]⟩, s.e16 e a,
      s.e17 e a, s.e18 e a, s.e19 e a, s.e20 e a] = .error (.epoch 15) := by
  simp [decode, own, tables, link, step, tenure, single, Anchor.start, Suffix.e14,
    Suffix.f14, Suffix.f15, control, frame, NativeControl.entry, project, Section.carrier,
    fits.cut, fits.link, fits.through, foreign]

/-- 16's stored section is not the table its frame carries: the record is torn.
Boot is refused whole; nothing past 15 is decoded. -/
theorem torn (fits : s.Fits a) (q : Repr.Catalog.Publication)
    (changed : NativeControl.publication e s.t₂ s.p₂ ≠ NativeControl.publication e s.t₂ q) :
    decode e a [s.e14 e a, s.e15 e a, ⟨a.db, a.epoch, s.f16 e, [project (V := V) (.table (s.t₂, q))]⟩,
      s.e17 e a, s.e18 e a, s.e19 e a, s.e20 e a] = .error (.malformed 16) := by
  simp [decode, own, tables, link, step, tenure, single, Anchor.start, Suffix.e14, Suffix.e15,
    Suffix.f14, Suffix.f15, Suffix.f16, control, frame, NativeControl.entry, project,
    Section.carrier, fits.cut, fits.link, fits.through, changed]

/-- What `decode` does not authenticate: the table at 15 replaced consistently in frame and page.
The forged suffix decodes, and the next frame's header is unchanged because stored digests are positional.
Content identity comes from the keeper's seal chain over the selected physical records (`tampered`). -/
theorem forgedTable (fits : s.Fits a) (t : Nat) (q : Repr.Catalog.Publication) :
    decode e a (({ s with t₁ := t, p₁ := q }).stored e a) = .ok (({ s with t₁ := t, p₁ := q }).decoded a) ∧
      (({ s with t₁ := t, p₁ := q }).f16 e).header = (s.f16 e).header :=
  ⟨actual e a { s with t₁ := t, p₁ := q } ⟨fits.cut, fits.link, fits.through, fits.above⟩, rfl⟩

/-- The cover is stored at 17, before the publication. -/
theorem swapped (fits : s.Fits a) :
    decode e a [s.e14 e a, s.e15 e a, s.e16 e a,
      control e a.db a.epoch 17 (some (s.f16 e)) (.sectionAt (.cover ⟨13, a.root⟩ 16)),
      s.e18 e a, s.e19 e a, s.e20 e a] = .error (.ordering 17) := by
  simp [decode, own, tables, link, step, tenure, single, Anchor.start, Suffix.e14, Suffix.e15,
    Suffix.e16, Suffix.f14, Suffix.f15, Suffix.f16, control, frame, NativeControl.entry, project,
    Section.carrier, fits.cut, fits.link, fits.through]

/-- 17 publishes a root other than the image's. -/
theorem wrongRoot (fits : s.Fits a) (other : Nat) (foreign : other ≠ a.root) :
    decode e a [s.e14 e a, s.e15 e a, s.e16 e a,
      control e a.db a.epoch 17 (some (s.f16 e)) (.sectionAt (.publish ⟨13, other⟩ s.frontier)),
      s.e18 e a, s.e19 e a, s.e20 e a] = .error (.identity 17) := by
  simp [decode, own, tables, link, step, tenure, single, Anchor.start, Suffix.e14, Suffix.e15,
    Suffix.e16, Suffix.f14, Suffix.f15, Suffix.f16, control, frame, NativeControl.entry, project,
    Section.carrier, fits.cut, fits.link, fits.through, foreign]

/-- The log ends at the publication: no cover survives. -/
theorem truncated (fits : s.Fits a) :
    decode e a [s.e14 e a, s.e15 e a, s.e16 e a, s.e17 e a] = .error (.missing .cover) := by
  simp [decode, own, tables, cover, link, step, tenure, single, Anchor.start, Suffix.e14,
    Suffix.e15, Suffix.e16, Suffix.e17, Suffix.f14, Suffix.f15, Suffix.f16, control, frame,
    NativeControl.entry, project, Section.carrier, fits.cut, fits.link, fits.through]

/-- The boundary page at 19 is missing across the roll: the claim is not the next position. -/
theorem gap (fits : s.Fits a) :
    decode e a [s.e14 e a, s.e15 e a, s.e16 e a, s.e17 e a, s.e18 e a, s.e20 e a] =
      .error (.ordering 20) := by
  simp [decode, own, tables, cover, opening, link, step, tenure, single, Anchor.start,
    Suffix.e14, Suffix.e15, Suffix.e16, Suffix.e17, Suffix.e18, Suffix.e20, Suffix.f14,
    Suffix.f15, Suffix.f16, Suffix.f17, Suffix.f18, Suffix.f19, control, claim, claimFrame, frame,
    NativeControl.entry, NativeSegment.frame, project, Section.carrier, fits.cut, fits.link,
    fits.through]

/-- The boundary cut at 19 names an end other than the sealed end 18 it continues.
Its Core frame is the actual boundary frame; only the section differs. -/
theorem foreignBoundary (fits : s.Fits a) (other : Nat) (moved : other ≠ 18) :
    decode e a [s.e14 e a, s.e15 e a, s.e16 e a, s.e17 e a, s.e18 e a,
      ⟨a.db, s.next, s.f19 e a, [.boundary other s.frozen]⟩, s.e20 e a] = .error (.identity 19) := by
  simp [decode, own, tables, cover, opening, link, step, tenure, single, claimed,
    Anchor.start, Suffix.e14, Suffix.e15, Suffix.e16, Suffix.e17, Suffix.e18,
    Suffix.e20, Suffix.f14, Suffix.f15, Suffix.f16, Suffix.f17, Suffix.f18,
    Suffix.f19, control, claim, claimFrame, frame, NativeControl.entry,
    NativeSegment.frame, project, Section.carrier, fits.cut, fits.link, fits.through, moved]

/-- The claim at 20 names an epoch not above the image's: the boot would copy authority. -/
theorem staleClaim (cut : a.cut = 13)
    (linked : (s.prev.map fun f => f.stored.digest).getD (HistoryA.digest 0) = a.link)
    (tip : s.tip.1 = a.through) (stale : s.next ≤ a.epoch) :
    decode e a (s.stored e a) = .error (.epoch 20) := by
  simp [decode, own, tables, cover, opening, link, step, tenure, single, claimed,
    Anchor.start, Suffix.stored, Suffix.e14, Suffix.e15, Suffix.e16, Suffix.e17, Suffix.e18,
    Suffix.e19, Suffix.e20, Suffix.f14, Suffix.f15, Suffix.f16, Suffix.f17, Suffix.f18,
    Suffix.f19, control, boundary, claim, claimFrame, frame, NativeControl.entry,
    NativeSegment.frame, project, Section.carrier, cut, linked, tip, stale]

/-- An older image (cut 3) offered at a boot whose surviving suffix starts at 14. -/
theorem staleAnchor (old : a.cut = 3) :
    decode e a (s.stored e a) = .error (.ordering 14) := by
  simp [decode, own, link, step, Anchor.start, Suffix.stored, Suffix.e14, control, frame, old]

/-- The cover at 18 is stored twice across the roll. -/
theorem duplicate (fits : s.Fits a) :
    decode e a [s.e14 e a, s.e15 e a, s.e16 e a, s.e17 e a, s.e18 e a, s.e18 e a, s.e19 e a,
      s.e20 e a] = .error (.ordering 18) := by
  simp [decode, own, tables, cover, opening, link, step, tenure, single, Anchor.start,
    Suffix.e14, Suffix.e15, Suffix.e16, Suffix.e17, Suffix.e18, Suffix.f14, Suffix.f15,
    Suffix.f16, Suffix.f17, control, frame, NativeControl.entry, project, Section.carrier,
    fits.cut, fits.link, fits.through]

/-- The register moved past the decoded claim: another boot already reacquired. -/
theorem staleRegister (d : Decoded) (later : Nat) (moved : later ≠ d.epoch) (head : Nat) :
    reacquire d (later, head) = .error (.epoch d.head) := by
  simp [reacquire, moved]

/-- The keeper serves a head other than the decoded one. -/
theorem otherHead (d : Decoded) (head : Nat) (moved : head ≠ d.head) :
    reacquire d (d.epoch, head) = .error (.ordering d.head) := by
  simp [reacquire, moved]

end Separators

end
end RTDB.System.Multi.SecondDecode
