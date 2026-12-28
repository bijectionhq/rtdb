import RTDB.System.Multi.ControlOpening
import RTDB.System.Multi.NativeSegment
import RTDB.Log.Contract
import Logkeeper.RecoveredInterval

set_option autoImplicit false

/-!
See spec/writer.allium (recovery) and llm-wiki kernel/{writes,authority}.

Decode the control records that survive above an opened image when the image's own tenure flushed them, and
derive the next writer's acquisition.
The opened image fixes its cut, its root digest, the stored digest of its last frame, the last transaction
version it covers and the epoch of the tenure that wrote above it (`Anchor`).
The survivors above the cut are stored records (`Stored`): placement, epoch, header, stored digest and one
sealed section list.
The keeper frame is not stored beside the sections; it is computed from them (`Stored.record`).
An opened pair of frame and sections enters only through `admit`, which compares the two and refuses a
disagreement as `malformed` before anything is decoded.
`admit_ok` is the preservation law: the admitted pairs are exactly the pairs of stored records, so the
decoder needs no second comparison (`carried`).
`decode` is a function of the anchor and the stored records alone.
No owner map, control list, served head, epoch or logical history is an argument.

A seat appends no record of its own. The first record of a tenure is its boundary, and the epoch of the
tenure is the epoch that this record carries (`opening`). A frame that claims a writer's epoch is no record
of the log, and admission refuses it (`noClaimRow`).

The schedule is the one that the image's tenure wrote and the next election closed: the Own cut through the
image's last transaction, one or more tables, the publication of the image's root and its cover naming the
publication's position (`settlement`), then the boundary of the next tenure, which names the sealed end
(`FlushCut::Boundary`). The number of tables is a parameter, and every position is computed from it.
`FourthDecode` composes the same two pieces in the other order.
Every record must sit at the next position, carry the previous record's stored digest as its header link
and belong to the database and tenure it claims; the boundary must carry an epoch above the image's.
In this model stored digests are positional (`HistoryA.digest n`), so the link check proves contiguity
of positions, not content identity: tables replaced consistently in frame and page still decode
(`forgedTable`).
Content identity comes from the keeper's seal chain over the selected physical records
(`RecoveredInterval.select` over stored entries; `tampered` refuses the forged table); the decoder adds
the checks that the anchor and schedule can make.
Production's frame digest hashes the record's salt and plaintext (`hiding_digest`), so it changes with the
content; the same decoder then refuses the replaced table at the next record's link (`relinked`).

`reacquire` turns a decoded suffix and the keeper's head reply into what the rebooting writer
submits: one epoch above the decoded one, handing off at the decoded head with its digest.
It refuses a register that has moved past the decoded epoch or a served head other than the decoded one.
The register write that makes the writer win is the keeper's (`Logkeeper.RegisterElection`); a second boot
computing the same request is refused there, not here.

Production counterparts (rust/crates/log, tx): `predecessor` at the roll is the seal envelope's
`rolling_from` check (`Refusal::InvalidBasis`, definite); `identity` at the boundary is
`replay/cut.rs` `opens` and `Misplaced::NotAdjacent`; `staleRegister` and `otherHead` are a moved head,
re-observed and retried, then busy. `malformed` from `admit` is the opening refusal of a frame whose signed
header disagrees with its body (`invalid_opening`, a plain-commitment fault), raised before replay.
`ordering`, `identity`, `malformed`, `missing` and `trailing` are entry decode refusals of replay; within
this model they have no separate production class (model-only labels).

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

The separators change one physical fact each and name the refusal.
`forgedTable` is the converse separator: what the decoder does not authenticate, which the seal chain
refuses (`tampered`).

Limits. A tenure that writes a decision after its boundary leaves rows that this decoder refuses as
`trailing`. It reads a suffix of controls only; customer rows are `WriterReplay`'s.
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
  /-- Epoch of the tenure that holds `cut`. -/
  epoch : Nat

/-- A table of a flush group. -/
abbrev Table := Nat × Repr.Catalog.Publication

/-- The Core entry a section list projects to. Own, publication, cover and boundary share the empty batch.
A list that is not one section is still a payload the decoder must refuse, so it is representable. -/
def carrier (e : Encoding V) (n : Nat) : List Section → Core.Entry V
  | [s] => s.carrier e n
  | _ => .batch ⟨e.time n, [], none, none⟩

/-- One physical record: placement, header, stored digest and the sealed sections.
The sections are the only copy of what the record says; the Core frame is computed from them (`record`). -/
structure Stored where
  db : Nat
  epoch : Nat
  pos : Nat
  header : Core.Header
  digest : Core.Digest
  sections : List Section

/-- The keeper frame of a stored record. -/
def Stored.record (e : Encoding V) (x : Stored) : Core.Framed V :=
  ⟨x.pos, x.header, ⟨carrier e x.pos x.sections, x.digest⟩⟩

/-- The opened pair of a stored record: its frame beside its sections. -/
def Stored.entry (e : Encoding V) (x : Stored) : Entry V :=
  ⟨x.db, x.epoch, x.record e, x.sections⟩

inductive Stage where
  | own | tables | publish | cover | boundary
  deriving DecidableEq, Repr

inductive Refusal where
  /-- The frame does not link to the previous stored digest. -/
  | predecessor (pos : Nat)
  /-- Not the next position, or a control outside its place in the schedule. -/
  | ordering (pos : Nat)
  /-- Another database or tenure, or a boundary not above the image's epoch. -/
  | epoch (pos : Nat)
  /-- An Own, publication or cover that does not name the image, or a boundary that names another end. -/
  | identity (pos : Nat)
  /-- An opened frame that disagrees with its sections (`admit`), or sections that are not one control. -/
  | malformed (pos : Nat)
  /-- The log ends before this control. -/
  | missing (stage : Stage)
  /-- A record past the last one of the schedule. -/
  | trailing (pos : Nat)
  deriving DecidableEq, Repr

structure Cursor where
  pos : Nat
  digest : Core.Digest

def Anchor.start (a : Anchor) : Cursor := ⟨a.cut, a.link⟩

/-! ## Admission of opened pairs -/

/-- The one comparison of a frame with its sections, before anything is decoded.
Production compares the signed header with the opened body at the same boundary
(`LogRecordProtection::open_payload`, `agrees_with_header`), and refuses there. -/
def admit (e : Encoding V) (x : Entry V) : Except Refusal Stored :=
  if x.record.stored.entry = carrier e x.record.pos x.sections then
    .ok ⟨x.db, x.epoch, x.record.pos, x.record.header, x.record.stored.digest, x.sections⟩
  else .error (.malformed x.record.pos)

/-- Admission in log order; the first disagreeing pair refuses the whole read. -/
def receive (e : Encoding V) : List (Entry V) → Except Refusal (List Stored)
  | [] => .ok []
  | x :: xs => match admit e x with
    | .error r => .error r
    | .ok y => match receive e xs with
      | .error r => .error r
      | .ok ys => .ok (y :: ys)

/-- Every stored record's own pair is admitted, and admission returns the record. -/
theorem admit_entry (e : Encoding V) (y : Stored) : admit e (y.entry e) = .ok y := by
  unfold admit
  exact ite_eq_left rfl

/-- Preservation: a pair is admitted exactly when it is the pair of the record it is admitted as.
Dropping the frame therefore loses nothing an admitted pair said, and `admit` refuses every other pair. -/
theorem admit_ok (e : Encoding V) {x : Entry V} {y : Stored} :
    admit e x = .ok y ↔ y.entry e = x := by
  constructor
  · intro h
    unfold admit at h
    split at h
    · rename_i agree
      cases h
      exact congrArg (fun c => (⟨x.db, x.epoch,
        ⟨x.record.pos, x.record.header, ⟨c, x.record.stored.digest⟩⟩, x.sections⟩ : Entry V))
        agree.symm
    · cases h
  · intro h
    rw [← h]
    exact admit_entry e y

/-- A read is admitted exactly when it is the pairs of the records it is admitted as. -/
theorem receive_ok (e : Encoding V) : ∀ {xs : List (Entry V)} {ys : List Stored},
    receive e xs = .ok ys ↔ ys.map (Stored.entry e) = xs := by
  intro xs
  induction xs with
  | nil =>
    intro ys
    cases ys <;> simp [receive]
  | cons x xs ih =>
    intro ys
    constructor
    · intro h
      cases hx : admit e x with
      | error r => exact absurd h (by simp [receive, hx])
      | ok y =>
        cases hs : receive e xs with
        | error r => exact absurd h (by simp [receive, hx, hs])
        | ok zs =>
          have same : y :: zs = ys := by simpa [receive, hx, hs] using h
          subst same
          exact congr (congrArg List.cons ((admit_ok e).mp hx)) (ih.mp hs)
    · intro h
      cases ys with
      | nil => simp at h
      | cons y zs =>
        simp only [List.map_cons, List.cons.injEq] at h
        simp [receive, (admit_ok e).mpr h.1, ih.mpr h.2]

/-- One pair that admission refuses refuses the read, whatever follows it. -/
theorem receive_refused (e : Encoding V) {bad : Entry V} {r : Refusal} (refused : admit e bad = .error r)
    (ys : List Stored) (rest : List (Entry V)) :
    receive e (ys.map (Stored.entry e) ++ bad :: rest) = .error r := by
  induction ys with
  | nil =>
    show receive e (bad :: rest) = .error r
    simp only [receive, refused]
  | cons y ys ih =>
    show receive e (y.entry e :: (ys.map (Stored.entry e) ++ bad :: rest)) = .error r
    simp only [receive, admit_entry, ih]

/-- A frame that claims an epoch for a writer, without a section, is no record of the log. -/
theorem noClaimRow (e : Encoding V) (db epoch n : Nat) (header : Core.Header) (digest : Core.Digest)
    (claim : Core.Claim) :
    admit e ⟨db, epoch, ⟨n, header, ⟨.claim claim, digest⟩⟩, []⟩ = .error (.malformed n) := by
  simp [admit, carrier]

/-- The comparison the decoder no longer makes, as a law of the stored record. -/
theorem carried (e : Encoding V) (y : Stored) (s : Section) (one : y.sections = [s]) :
    (y.record e).stored.entry = s.carrier e y.pos := by
  simp [Stored.record, one, carrier]

/-! ## The decoder -/

/-- Position and predecessor of one record. -/
def step (c : Cursor) (x : Stored) : Except Refusal Cursor :=
  if x.pos ≠ c.pos + 1 then .error (.ordering x.pos)
  else if x.header.prev ≠ c.digest then .error (.predecessor x.pos)
  else .ok ⟨x.pos, x.digest⟩

/-- Database and tenure of one record. -/
def tenure (db epoch : Nat) (x : Stored) : Except Refusal Unit :=
  if x.db = db ∧ x.epoch = epoch then .ok () else .error (.epoch x.pos)

/-- A record of the anchor's tenure at the next position. -/
def link (a : Anchor) (c : Cursor) (x : Stored) : Except Refusal Cursor :=
  match step c x with
  | .error r => .error r
  | .ok c' => match tenure a.db a.epoch x with
    | .error r => .error r
    | .ok () => .ok c'

/-- The one control a record carries. -/
def single (x : Stored) : Except Refusal Section :=
  match x.sections with
  | [s] => .ok s
  | _ => .error (.malformed x.pos)

/-- The Own cut right above the image, through the image's last transaction. -/
def own (a : Anchor) : List Stored → Except Refusal (Cursor × Nat × List Stored)
  | [] => .error (.missing .own)
  | x :: xs => match link a a.start x with
    | .error r => .error r
    | .ok c => match single x with
      | .error r => .error r
      | .ok (.own tx) => if tx = a.through then .ok (c, tx, xs) else .error (.identity x.pos)
      | .ok _ => .error (.ordering x.pos)

/-- Tables in flush order, closed by the publication of the image's root.
A group may be empty: a boundary that freezes no row still publishes its root. -/
def tables (a : Anchor) :
    Cursor → List Table → List Stored → Except Refusal (Cursor × List Table × Nat × List Stored)
  | _, _, [] => .error (.missing .publish)
  | c, acc, x :: xs => match link a c x with
    | .error r => .error r
    | .ok c' => match single x with
      | .error r => .error r
      | .ok (.table t p) => tables a c' (acc ++ [(t, p)]) xs
      | .ok (.root (.publish id frontier)) =>
        if id ≠ ⟨a.cut, a.root⟩ then .error (.identity x.pos) else .ok (c', acc, frontier, xs)
      | .ok _ => .error (.ordering x.pos)

/-- The cover of the published root, naming the publication's position. -/
def cover (a : Anchor) (c : Cursor) : List Stored → Except Refusal (Cursor × List Stored)
  | [] => .error (.missing .cover)
  | x :: xs => match link a c x with
    | .error r => .error r
    | .ok c' => match single x with
      | .error r => .error r
      | .ok (.root (.cover id at_)) =>
        if id ≠ ⟨a.cut, a.root⟩ then .error (.identity x.pos)
        else if at_ ≠ c.pos then .error (.ordering x.pos)
        else .ok (c', xs)
      | .ok _ => .error (.ordering x.pos)

/-- What one settled flush group says of the image's root. -/
structure Landed where
  tables : List Table
  frontier : Nat
  publishedAt : Nat
  /-- The cover: the last record of the group. -/
  cover : Cursor

/-- One flush group: its tables, the publication and the cover, all of the anchor's tenure. -/
def settlement (a : Anchor) (c : Cursor) (xs : List Stored) : Except Refusal (Landed × List Stored) :=
  match tables a c [] xs with
  | .error r => .error r
  | .ok (c₂, ts, frontier, ys) => match cover a c₂ ys with
    | .error r => .error r
    | .ok (c₃, zs) => .ok (⟨ts, frontier, c₂.pos, c₃⟩, zs)

/-- The boundary of the next tenure, the first record of its segment.
It carries one section, its cut, which must name the sealed end it continues (`replay/cut.rs` `opens`).
The tenure's epoch is the record's own and must lie above the image's. -/
def opening (a : Anchor) (c : Cursor) :
    List Stored → Except Refusal (Cursor × Option Nat × Nat × List Stored)
  | [] => .error (.missing .boundary)
  | x :: xs => match step c x with
    | .error r => .error r
    | .ok b => match x.sections with
      | [.boundary endLsn frozen] =>
        if endLsn ≠ c.pos then .error (.identity x.pos)
        else if x.db ≠ a.db ∨ x.epoch ≤ a.epoch then .error (.epoch x.pos)
        else .ok (b, frozen, x.epoch, xs)
      | _ => .error (.malformed x.pos)

/-- Every control effect of the surviving suffix. -/
structure Decoded where
  /-- Version the Own cut freezes. -/
  own : Nat
  tables : List Table
  published : RootId
  frontier : Nat
  publishedAt : Nat
  /-- Position of the cover: the last record of the image's tenure, where the next election sealed it. -/
  coveredAt : Nat
  /-- Transaction the boundary cut freezes. -/
  frozen : Option Nat
  /-- Epoch of the tenure that the boundary opens. -/
  epoch : Nat
  /-- Position of the boundary, the last record. -/
  head : Nat
  headDigest : Core.Digest

/-- An Own cut froze at least one row, so its group has a table. -/
def decode (a : Anchor) (xs : List Stored) : Except Refusal Decoded :=
  match own a xs with
  | .error r => .error r
  | .ok (c₁, tx, ys) => match settlement a c₁ ys with
    | .error r => .error r
    | .ok (l, zs) =>
      if l.tables = [] then .error (.missing .tables)
      else match opening a l.cover zs with
        | .error r => .error r
        | .ok (b, frozen, epoch, []) =>
          .ok ⟨tx, l.tables, ⟨a.cut, a.root⟩, l.frontier, l.publishedAt, l.cover.pos, frozen, epoch,
            b.pos, b.digest⟩
        | .ok (_, _, _, z :: _) => .error (.trailing z.pos)

/-! ### How the pieces compose -/

section Compose

variable {a : Anchor} {xs ys zs ws : List Stored} {c c₂ c₃ b : Cursor} {tx frontier epoch : Nat}
  {ts : List Table} {l : Landed} {frozen : Option Nat} {r : Refusal}

theorem settlement_ok (h₁ : tables a c [] xs = .ok (c₂, ts, frontier, ys))
    (h₂ : cover a c₂ ys = .ok (c₃, zs)) :
    settlement a c xs = .ok (⟨ts, frontier, c₂.pos, c₃⟩, zs) := by
  simp only [settlement, h₁, h₂]

theorem settlement_tables (h₁ : tables a c [] xs = .error r) : settlement a c xs = .error r := by
  simp only [settlement, h₁]

theorem settlement_cover (h₁ : tables a c [] xs = .ok (c₂, ts, frontier, ys))
    (h₂ : cover a c₂ ys = .error r) : settlement a c xs = .error r := by
  simp only [settlement, h₁, h₂]

theorem decode_ok (h₁ : own a xs = .ok (c, tx, ys)) (h₂ : settlement a c ys = .ok (l, zs))
    (flushed : l.tables ≠ []) (h₃ : opening a l.cover zs = .ok (b, frozen, epoch, [])) :
    decode a xs = .ok ⟨tx, l.tables, ⟨a.cut, a.root⟩, l.frontier, l.publishedAt, l.cover.pos, frozen,
      epoch, b.pos, b.digest⟩ := by
  simp only [decode, h₁, h₂, ite_eq_right flushed, h₃]

theorem decode_own (h₁ : own a xs = .error r) : decode a xs = .error r := by
  simp only [decode, h₁]

theorem decode_settlement (h₁ : own a xs = .ok (c, tx, ys)) (h₂ : settlement a c ys = .error r) :
    decode a xs = .error r := by
  simp only [decode, h₁, h₂]

theorem decode_empty (h₁ : own a xs = .ok (c, tx, ys)) (h₂ : settlement a c ys = .ok (l, zs))
    (none_ : l.tables = []) : decode a xs = .error (.missing .tables) := by
  simp only [decode, h₁, h₂, ite_eq_left none_]

theorem decode_opening (h₁ : own a xs = .ok (c, tx, ys)) (h₂ : settlement a c ys = .ok (l, zs))
    (flushed : l.tables ≠ []) (h₃ : opening a l.cover zs = .error r) : decode a xs = .error r := by
  simp only [decode, h₁, h₂, ite_eq_right flushed, h₃]

theorem decode_trailing {z : Stored} (h₁ : own a xs = .ok (c, tx, ys))
    (h₂ : settlement a c ys = .ok (l, zs)) (flushed : l.tables ≠ [])
    (h₃ : opening a l.cover zs = .ok (b, frozen, epoch, z :: ws)) :
    decode a xs = .error (.trailing z.pos) := by
  simp only [decode, h₁, h₂, ite_eq_right flushed, h₃]

end Compose

/-! ## Reacquisition -/

/-- What the rebooting writer submits to the register.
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

/-- The digest a record at the next position links to. -/
def linkOf (prev : Slot V) : Core.Digest :=
  (prev.map fun f => f.stored.digest).getD (HistoryA.digest 0)

/-- A record of one section after position `n`. -/
def placed (db epoch n : Nat) (prev : Core.Digest) (s : Section) : Stored :=
  ⟨db, epoch, n + 1, ⟨prev, none⟩, HistoryA.digest (n + 1), [s]⟩

/-- A control record at `n`: its one section under the frame header. -/
def control (db epoch n : Nat) (prev : Core.Digest) (body : Control (Slot V)) : Stored :=
  ⟨db, epoch, n, ⟨prev, none⟩, HistoryA.digest n, [project body]⟩

/-- The next tenure's boundary at `stop + 1`, continuing the sealed end `stop`
(`FlushCut::Boundary`, `cut_boundary`). -/
def boundary (db epoch stop : Nat) (prev : Core.Digest) (frozen : Option Nat) : Stored :=
  placed db epoch stop prev (.boundary stop frozen)

/-- The projected frame of a stored control is the writer's native frame. -/
theorem control_record (e : Encoding V) (db epoch n : Nat) (prev : Slot V) (body : Control (Slot V)) :
    (control db epoch n (linkOf prev) body).record e = frame e n prev body := by
  rcases body with ⟨_, _⟩ | _ | _ <;> rfl

theorem control_placed (db epoch n : Nat) (prev : Core.Digest) (body : Control (Slot V)) :
    control db epoch (n + 1) prev body = placed db epoch n prev (project body) := rfl

theorem boundary_record (e : Encoding V) (db epoch stop : Nat) (prev : Slot V) (frozen : Option Nat) :
    (boundary db epoch stop (linkOf prev) frozen).record e = NativeSegment.frame e stop prev := rfl

/-! ### The decoder on what is stored -/

section Rows

variable (a : Anchor) (n : Nat)

/-- The cursor after position `n` of a log with positional digests. -/
def after (n : Nat) : Cursor := ⟨n, HistoryA.digest n⟩

/-- The rows of a group's tables, after position `n`. -/
def tableRows (db epoch : Nat) : Nat → List Table → List Stored
  | _, [] => []
  | n, (t, p) :: ts =>
    placed db epoch n (HistoryA.digest n) (.table t p) :: tableRows db epoch (n + 1) ts

/-- The publication row after position `n`. -/
def publishRow (frontier : Nat) : Stored :=
  placed a.db a.epoch n (HistoryA.digest n) (.root (.publish ⟨a.cut, a.root⟩ frontier))

/-- The cover row after position `n`, where the publication is. -/
def coverRow : Stored :=
  placed a.db a.epoch n (HistoryA.digest n) (.root (.cover ⟨a.cut, a.root⟩ n))

/-- A flush group after position `n`. -/
def groupRows (ts : List Table) (frontier : Nat) : List Stored :=
  tableRows a.db a.epoch n ts ++
    [publishRow a (n + ts.length) frontier, coverRow a (n + ts.length + 1)]

theorem tables_rows (ts : List Table) : ∀ (n : Nat) (acc : List Table) (rest : List Stored),
    tables a (after n) acc (tableRows a.db a.epoch n ts ++ rest) =
      tables a (after (n + ts.length)) (acc ++ ts) rest := by
  induction ts with
  | nil =>
    intro n acc rest
    simp [tableRows]
  | cons x ts ih =>
    intro n acc rest
    obtain ⟨t, p⟩ := x
    have one : tables a (after n) acc (placed a.db a.epoch n (HistoryA.digest n) (.table t p) ::
        (tableRows a.db a.epoch (n + 1) ts ++ rest)) =
        tables a (after (n + 1)) (acc ++ [(t, p)]) (tableRows a.db a.epoch (n + 1) ts ++ rest) := by
      simp [tables, link, step, tenure, single, placed, after]
    have more := ih (n + 1) (acc ++ [(t, p)]) rest
    have len : n + 1 + ts.length = n + ((t, p) :: ts).length := by
      simp only [List.length_cons]
      omega
    have joined : acc ++ [(t, p)] ++ ts = acc ++ (t, p) :: ts := by simp
    rw [len, joined] at more
    exact one.trans more

theorem tables_publish (acc : List Table) (frontier : Nat) (rest : List Stored) :
    tables a (after n) acc (publishRow a n frontier :: rest) = .ok (after (n + 1), acc, frontier, rest) := by
  simp [tables, link, step, tenure, single, placed, publishRow, after]

theorem cover_row (rest : List Stored) :
    cover a (after n) (coverRow a n :: rest) = .ok (after (n + 1), rest) := by
  simp [cover, link, step, tenure, single, placed, coverRow, after]

theorem published (ts : List Table) (frontier : Nat) (rest : List Stored) :
    tables a (after n) [] (tableRows a.db a.epoch n ts ++ publishRow a (n + ts.length) frontier :: rest) =
      .ok (after (n + ts.length + 1), ts, frontier, rest) := by
  rw [tables_rows, List.nil_append]
  exact tables_publish a (n + ts.length) ts frontier rest

/-- A stored flush group decodes to its tables, root and positions, for any number of tables. -/
theorem settles (ts : List Table) (frontier : Nat) (rest : List Stored) :
    settlement a (after n) (groupRows a n ts frontier ++ rest) =
      .ok (⟨ts, frontier, n + ts.length + 1, after (n + ts.length + 1 + 1)⟩, rest) := by
  have shape : groupRows a n ts frontier ++ rest = tableRows a.db a.epoch n ts ++
      publishRow a (n + ts.length) frontier :: (coverRow a (n + ts.length + 1) :: rest) := by
    exact List.append_assoc (tableRows a.db a.epoch n ts)
      [publishRow a (n + ts.length) frontier, coverRow a (n + ts.length + 1)] rest
  rw [shape]
  exact settlement_ok (published a n ts frontier (coverRow a (n + ts.length + 1) :: rest))
    (cover_row a (n + ts.length + 1) rest)

/-- A stored boundary opens its tenure at the epoch it carries. -/
theorem opens (l : Core.Digest) {next : Nat} (above : a.epoch < next) (frozen : Option Nat)
    (rest : List Stored) :
    opening a ⟨n, l⟩ (boundary a.db next n l frozen :: rest) = .ok (after (n + 1), frozen, next, rest) := by
  have fresh : ¬ next ≤ a.epoch := Nat.not_le.mpr above
  simp [opening, step, boundary, placed, fresh, after]

end Rows

/-! ## The stored suffix: Own, any number of tables, publication, cover, and the next boundary -/

/-- The writers' inputs above the image. `prev` is the image's frame at its cut. -/
structure Suffix (V : Type) where
  prev : Slot V
  tip : Nat × BatchSeal (List (Slot V))
  tables : List Table
  frontier : Nat
  /-- Epoch of the next tenure. -/
  next : Nat
  /-- Transaction the next tenure's boundary cut freezes (`live.frozen()`). -/
  frozen : Option Nat

namespace Suffix

variable (e : Encoding V) (a : Anchor) (s : Suffix V)

/-- Where the group is published, one past its tables. -/
def publishedAt : Nat := a.cut + 1 + s.tables.length + 1

/-- The cover's position, where the image's tenure is sealed. -/
def sealedAt : Nat := a.cut + 1 + s.tables.length + 1 + 1

def ownRow : Stored := control a.db a.epoch (a.cut + 1) (linkOf s.prev) (.cut s.tip)

/-- The records of the image's tenure above the image. -/
def flushed : List Stored := s.ownRow a :: groupRows a (a.cut + 1) s.tables s.frontier

def boundaryRow : Stored :=
  boundary a.db s.next (s.sealedAt a) (HistoryA.digest (s.sealedAt a)) s.frozen

/-- The stored records, as the image's writer and the next one stored them. -/
def stored : List Stored := s.flushed a ++ [s.boundaryRow a]

/-- What the image must satisfy for this suffix: its frame's digest is the link of the Own, the Own names
its last transaction, a row was flushed, and the next tenure lies above its epoch. -/
structure Fits : Prop where
  link : linkOf s.prev = a.link
  through : s.tip.1 = a.through
  wrote : s.tables ≠ []
  above : a.epoch < s.next

def decoded : Decoded :=
  ⟨a.through, s.tables, ⟨a.cut, a.root⟩, s.frontier, s.publishedAt a, s.sealedAt a, s.frozen, s.next,
    s.sealedAt a + 1, HistoryA.digest (s.sealedAt a + 1)⟩

variable {a s}

theorem owned (link_ : linkOf s.prev = a.link) (tip : s.tip.1 = a.through) (rest : List Stored) :
    own a (s.ownRow a :: rest) = .ok (after (a.cut + 1), a.through, rest) := by
  simp [own, link, step, tenure, single, Anchor.start, ownRow, control, project, link_, tip, after]

theorem settled (rest : List Stored) :
    settlement a (after (a.cut + 1)) (groupRows a (a.cut + 1) s.tables s.frontier ++ rest) =
      .ok (⟨s.tables, s.frontier, s.publishedAt a, after (s.sealedAt a)⟩, rest) :=
  settles a (a.cut + 1) s.tables s.frontier rest

theorem flushed_append (rest : List Stored) : s.flushed a ++ rest =
    s.ownRow a :: (groupRows a (a.cut + 1) s.tables s.frontier ++ rest) := rfl

end Suffix

/-- The stored suffix decodes to its effects: Own through the image's last transaction, every table in
order, the image's root published and covered, the boundary's epoch and the head. -/
theorem actual (a : Anchor) (s : Suffix V) (fits : s.Fits a) :
    decode a (s.stored a) = .ok (s.decoded a) := by
  rw [Suffix.stored, Suffix.flushed_append]
  exact decode_ok (Suffix.owned fits.link fits.through _) (Suffix.settled [s.boundaryRow a]) fits.wrote
    (opens a (s.sealedAt a) (HistoryA.digest (s.sealedAt a)) fits.above s.frozen [])

/-- The rebooting writer acquires one epoch above the decoded one, at the decoded head. -/
theorem reacquired (a : Anchor) (s : Suffix V) (fits : s.Fits a) :
    (decode a (s.stored a)).bind (fun d => reacquire d (s.next, s.sealedAt a + 1)) =
      .ok ⟨s.next + 1, s.sealedAt a + 1, HistoryA.digest (s.sealedAt a + 1)⟩ := by
  rw [actual a s fits]
  simp [reacquire, Suffix.decoded, Except.bind]

/-- The positions of the third writer's log: with the image through 9 and the four tables of a flush that
holds decisions and receipts, the publication is at 15, the cover at 16 and the boundary at 17. -/
theorem positions (a : Anchor) (s : Suffix V) (cut : a.cut = 9) (four : s.tables.length = 4) :
    s.publishedAt a = 15 ∧ s.sealedAt a = 16 ∧ (s.decoded a).head = 17 := by
  refine ⟨?_, ?_, ?_⟩
  · unfold Suffix.publishedAt
    omega
  · unfold Suffix.sealedAt
    omega
  · show s.sealedAt a + 1 = 17
    unfold Suffix.sealedAt
    omega

/-! ## Physical records

The keeper's row is the stored record itself, never a Core frame with a page beside it.
Production has no stored Core entry to drop: the signed header carries facts of the body (its time and any
restore commitment), and `agrees_with_header` compares them when the frame is opened, before replay.
In production the continuing payload of a control is its canonically encoded section list
(`rtdb_tx::log_entry::encode_continuing`, refused when noncanonical by `rtdb_history::Entry::try_decode`), sealed
under the frame header digest (`SegmentLog::frame`) that the writer's packet seal commits to, and
reopened from the same bytes (`decode_record_frame`, `decode_continuing_body`).
A FlushCut (Own or boundary), RootCovered or CatalogPublish section is never stored apart from its
sealed frame: it lives at its frame's position, in its frame's bytes, for its frame's lifetime
(CatalogPublish's effects reach the catalog closure a later root names, its section bytes do not).
The whole sealed frame can have one more durable home: a certified recovery image's suffix copies the
opened record bytes above its root verbatim (`image_export`, `ImageRecord.batch`), so a boot from such
an image reads the same physical rows from the image instead of the keeper.
RootPublish has two more: the root object it publishes carries the same encoded section
(`durable_roots::RootRef::encode`, `ImportedRoot::encode`), and a parked head carries those root bytes
(`CutRoot::store`, `Next::Park`); `RootNamed::Publication` resolves a publication from the root object
without the frame.
This decoder reads the frame's copy and checks its root identity against the anchor, which the opened
image (that root object) supplies; the publication's frontier is checked against nothing else.
So the reader below is Logkeeper's survivor reader (`RecoveredInterval.select`) over physical rows,
and the custody of the sections this boot reads is keeper custody of those rows, derived from the seal
chain (`fromSelection`, `custody`), not a separate premise.
A root-object read of the publication without its frame is a different, unmodelled path, not this boot.
The remaining premises are the keeper's own: `ChainInjective` (collision resistance over the inputs one
run hashed), that the run hashed the segment's chain (`Hashed`) and the rows it read (`Folded`, or
`Offered` for pages it may refuse), and an authentic newest seal per segment (X-1).
-/

section Physical

open _root_.Logkeeper.Ideal (ChainInjective Folded Hashed chainTo Sys)
open _root_.Logkeeper.RecoveredInterval (Offered select memberPages)

variable {D : Type}

/-- What the two segment logs hold above the image: the entries the image's writer and the next one
appended. Producer: the keeper's append of the writer's stored entry (`RecordLog::encode`). -/
structure Suffix.Written (a : Anchor) (s : Suffix V) (log₃ log₄ : Nat → Stored) : Prop where
  flushed : (List.range (s.sealedAt a - a.cut)).map (fun i => log₃ (a.cut + i + 1)) = s.flushed a
  boundary : log₄ (s.sealedAt a + 1) = s.boundaryRow a

/-- The one record the next segment keeps. -/
theorem Suffix.Written.next {a : Anchor} {s : Suffix V} {log₃ log₄ : Nat → Stored}
    (w : s.Written a log₃ log₄) :
    (List.range (s.sealedAt a + 1 - s.sealedAt a)).map (fun i => log₄ (s.sealedAt a + i + 1)) =
      [s.boundaryRow a] := by
  rw [Nat.add_sub_cancel_left]
  exact congrArg (fun r : Stored => [r]) w.boundary

/-- The boot decodes what the keeper selects from each segment's survivors: the image's segment above its
cut, and the next segment's boundary, each under its own authentic newest seal.
No section function, page map or logical row is an argument; the rows are the selection's output. -/
theorem fromSelection [DecidableEq D] {H : _root_.Logkeeper.Ideal.ChainHash D Stored} {d0 : D} (inj : ChainInjective H)
    (a : Anchor) (s : Suffix V) (fits : s.Fits a) {log₃ log₄ : Nat → Stored}
    (written : s.Written a log₃ log₄)
    {anchor₃ anchor₄ : D} {seals₃ seals₄ : List (BatchSeal D)} {pages₃ pages₄ : Nat → Option Stored}
    {rows₃ rows₄ : List Stored} {b₃ b₄ : BatchSeal D}
    (chosen₃ : select H a.cut anchor₃ (s.sealedAt a) seals₃ pages₃ = some rows₃)
    (read₃ : Folded H anchor₃ rows₃) (kept₃ : Hashed H d0 log₃ (s.sealedAt a))
    (top₃ : b₃ ∈ seals₃) (ends₃ : b₃.last = s.sealedAt a)
    (authentic₃ : b₃.chain = chainTo H d0 log₃ (s.sealedAt a))
    (chosen₄ : select H (s.sealedAt a) anchor₄ (s.sealedAt a + 1) seals₄ pages₄ = some rows₄)
    (read₄ : Folded H anchor₄ rows₄) (kept₄ : Hashed H d0 log₄ (s.sealedAt a + 1))
    (top₄ : b₄ ∈ seals₄) (ends₄ : b₄.last = s.sealedAt a + 1)
    (authentic₄ : b₄.chain = chainTo H d0 log₄ (s.sealedAt a + 1)) :
    decode a (rows₃ ++ rows₄) = .ok (s.decoded a) := by
  obtain ⟨_, _, same₃⟩ := _root_.Logkeeper.RecoveredInterval.sound inj chosen₃ read₃ kept₃
    top₃ ends₃ authentic₃
  obtain ⟨_, _, same₄⟩ := _root_.Logkeeper.RecoveredInterval.sound inj chosen₄ read₄ kept₄
    top₄ ends₄ authentic₄
  rw [same₃, same₄, written.flushed, written.next]
  exact actual a s fits

/-- Section custody, derived: every page a selection accepted is the record the writer stored at its
position, sections included. -/
theorem custody [DecidableEq D] {H : _root_.Logkeeper.Ideal.ChainHash D Stored} {d0 : D} (inj : ChainInjective H)
    (a : Anchor) (s : Suffix V) {log₃ log₄ : Nat → Stored}
    (written : s.Written a log₃ log₄)
    {anchor₃ anchor₄ : D} {seals₃ seals₄ : List (BatchSeal D)} {pages₃ pages₄ : Nat → Option Stored}
    {rows₃ rows₄ : List Stored} {b₃ b₄ : BatchSeal D}
    (chosen₃ : select H a.cut anchor₃ (s.sealedAt a) seals₃ pages₃ = some rows₃)
    (read₃ : Folded H anchor₃ rows₃) (kept₃ : Hashed H d0 log₃ (s.sealedAt a))
    (top₃ : b₃ ∈ seals₃) (ends₃ : b₃.last = s.sealedAt a)
    (authentic₃ : b₃.chain = chainTo H d0 log₃ (s.sealedAt a))
    (chosen₄ : select H (s.sealedAt a) anchor₄ (s.sealedAt a + 1) seals₄ pages₄ = some rows₄)
    (read₄ : Folded H anchor₄ rows₄) (kept₄ : Hashed H d0 log₄ (s.sealedAt a + 1))
    (top₄ : b₄ ∈ seals₄) (ends₄ : b₄.last = s.sealedAt a + 1)
    (authentic₄ : b₄.chain = chainTo H d0 log₄ (s.sealedAt a + 1)) :
    (∀ i, i < s.sealedAt a - a.cut → pages₃ (a.cut + i + 1) = (s.flushed a)[i]?) ∧
      pages₄ (s.sealedAt a + 1) = some (s.boundaryRow a) := by
  obtain ⟨_, held₃, _⟩ := _root_.Logkeeper.RecoveredInterval.sound inj chosen₃ read₃ kept₃
    top₃ ends₃ authentic₃
  obtain ⟨_, held₄, _⟩ := _root_.Logkeeper.RecoveredInterval.sound inj chosen₄ read₄ kept₄
    top₄ ends₄ authentic₄
  refine ⟨fun i lt => ?_, (held₄ (s.sealedAt a + 1) (Nat.lt_succ_self _) (Nat.le_refl _)).trans
    (congrArg some written.boundary)⟩
  have at_ : (List.range (s.sealedAt a - a.cut))[i]? = some i := by simp [lt]
  rw [held₃ (a.cut + i + 1) (by omega) (by omega), ← written.flushed, List.getElem?_map, at_]
  rfl

/-- The positive construction on actual keeper state: one member of each segment that still holds
the interval, with the writers' packets over it, yields selections that decode to the effects.
It needs a member of the image's segment trimmed no further than the image's cut and accepted through the
cover, so it serves the partial-trim branch only; after that segment is retired no member qualifies, and
that boot reads a later image instead (`FourthDecode`). -/
theorem fromMembers {K W X : Type} [DecidableEq D] {H : _root_.Logkeeper.Ideal.ChainHash D Stored} {d0 : D}
    (a : Anchor) (s : Suffix V) (fits : s.Fits a)
    (st : Sys K W Stored X) (k₃ k₄ : K) (S₃ S₄ : Nat) {packets₃ packets₄ : List (BatchSeal D)}
    (written : s.Written a (st.log S₃) (st.log S₄))
    (run₃ : _root_.Logkeeper.Ideal.Export.PacketRun H d0 (st.log S₃) a.cut (s.sealedAt a) packets₃)
    (present₃ : st.Present k₃ S₃) (base₃ : st.trimBase k₃ S₃ ≤ a.cut + 1)
    (acc₃ : s.sealedAt a ≤ st.acc k₃ S₃)
    (run₄ : _root_.Logkeeper.Ideal.Export.PacketRun H d0 (st.log S₄) (s.sealedAt a)
      (s.sealedAt a + 1) packets₄)
    (present₄ : st.Present k₄ S₄) (base₄ : st.trimBase k₄ S₄ ≤ s.sealedAt a + 1)
    (acc₄ : s.sealedAt a + 1 ≤ st.acc k₄ S₄) :
    select H a.cut (chainTo H d0 (st.log S₃) a.cut) (s.sealedAt a) packets₃ (memberPages st k₃ S₃) =
        some (s.flushed a) ∧
      select H (s.sealedAt a) (chainTo H d0 (st.log S₄) (s.sealedAt a)) (s.sealedAt a + 1) packets₄
        (memberPages st k₄ S₄) = some [s.boundaryRow a] ∧
      decode a (s.flushed a ++ [s.boundaryRow a]) = .ok (s.decoded a) := by
  refine ⟨?_, ?_, actual a s fits⟩
  · rw [_root_.Logkeeper.RecoveredInterval.member run₃ present₃ base₃ acc₃, written.flushed]
  · rw [_root_.Logkeeper.RecoveredInterval.member run₄ present₄ base₄ acc₄, written.next]

/-- One page carries the frame and its sections together: a member never holds a frame whose
sections it lost, and trimming removes both at once. -/
theorem lifetime {K W X : Type} (e : Encoding V) (st : Sys K W Stored X) (k : K) (S p : Nat) :
    ((memberPages st k S p).map (Stored.record e)).isSome =
      ((memberPages st k S p).map Stored.sections).isSome := by
  cases memberPages st k S p <;> rfl

theorem trimmedSections {K W X : Type} {st : Sys K W Stored X} {k : K} {S p : Nat}
    (below : p < st.trimBase k S) : (memberPages st k S p).map Stored.sections = none := by
  rw [_root_.Logkeeper.RecoveredInterval.memberPages_trimmed below]
  rfl

/-! ### Separators over physical records -/

/-- Any accepted page other than the writer's record, such as a table forged consistently in frame
and section (`forgedTable`) or a torn section, refuses the read: the seal chain supplies the content
identity the decoder does not check. -/
theorem tampered [DecidableEq D] {H : _root_.Logkeeper.Ideal.ChainHash D Stored} {d0 : D} (inj : ChainInjective H)
    {log : Nat → Stored} {anchor : D} {seals : List (BatchSeal D)}
    {pages : Nat → Option Stored} {b : BatchSeal D} {lower tip p : Nat} {r : Stored}
    (offered : Offered H lower anchor tip pages) (kept : Hashed H d0 log tip)
    (top : b ∈ seals) (ends : b.last = tip) (authentic : b.chain = chainTo H d0 log tip)
    (lo : lower < p) (hi : p ≤ tip) (read : pages p = some r) (other : r ≠ log p) :
    select H lower anchor tip seals pages = none :=
  _root_.Logkeeper.RecoveredInterval.corrupt inj offered kept top ends authentic lo hi read other

/-- The obstruction's pair, physically: other sections stored under the writer's own frame, such as the
cover's under the publication's. The two may have the same Core frame (`frames_lose`), yet the authentic
seal over the writer's records refuses the selection. -/
theorem swappedSection [DecidableEq D] {H : _root_.Logkeeper.Ideal.ChainHash D Stored} {d0 : D} (inj : ChainInjective H)
    {log : Nat → Stored} {anchor : D} {seals : List (BatchSeal D)}
    {pages : Nat → Option Stored} {b : BatchSeal D} {lower tip p : Nat} {other : List Section}
    (offered : Offered H lower anchor tip pages) (kept : Hashed H d0 log tip)
    (top : b ∈ seals) (ends : b.last = tip) (authentic : b.chain = chainTo H d0 log tip)
    (lo : lower < p) (hi : p ≤ tip) (read : pages p = some { log p with sections := other })
    (differs : other ≠ (log p).sections) :
    select H lower anchor tip seals pages = none :=
  tampered inj offered kept top ends authentic lo hi read fun same => differs (congrArg Stored.sections same)

/-- In the keeper read, a section that did not survive is a page that did not survive: the whole read is
refused, whatever the frames of the neighbouring pages say. The publication's root-object copy is a
separate path this read does not consult. -/
theorem missingSection [DecidableEq D] {H : _root_.Logkeeper.Ideal.ChainHash D Stored} {anchor : D}
    {seals : List (BatchSeal D)} {pages : Nat → Option Stored} {lower tip p : Nat}
    (lo : lower < p) (hi : p ≤ tip) (absent : pages p = none) :
    select H lower anchor tip seals pages = none :=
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

/-! ## Separating histories: one physical fact each, on the stored suffix -/

section Separators

variable (a : Anchor) (s : Suffix V)

/-- The Own does not link to the image's frame. -/
theorem brokenLink (broken : linkOf s.prev ≠ a.link) :
    decode a (s.stored a) = .error (.predecessor (a.cut + 1)) := by
  refine decode_own ?_
  show own a (s.ownRow a :: (groupRows a (a.cut + 1) s.tables s.frontier ++ [s.boundaryRow a])) = _
  simp [own, link, step, Anchor.start, Suffix.ownRow, control, broken]

/-- The first table was stored by another tenure. -/
theorem foreignTenure (fits : s.Fits a) (other : Nat) (foreign : other ≠ a.epoch) (body : Section)
    (rest : List Stored) :
    decode a (s.ownRow a :: placed a.db other (a.cut + 1) (HistoryA.digest (a.cut + 1)) body :: rest) =
      .error (.epoch (a.cut + 2)) :=
  decode_settlement (Suffix.owned fits.link fits.through _) (settlement_tables (by
    simp [tables, link, step, tenure, placed, foreign, after]))

/-- A frame carrying one table beside a section naming another: the pair is torn.
No stored record projects to it, so admission refuses it. -/
theorem tornPair (e : Encoding V) (n : Nat) (prev : Slot V) (t : Nat) (p q : Repr.Catalog.Publication)
    (changed : NativeControl.publication e t p ≠ NativeControl.publication e t q) :
    admit e ⟨a.db, a.epoch, frame e n prev (.table (t, p)), [.table t q]⟩ = .error (.malformed n) := by
  simp [admit, carrier, frame, NativeControl.entry, Section.carrier, changed]

/-- The boot is refused whole at the torn pair; nothing is decoded and nothing past it is read. -/
theorem torn (e : Encoding V) (n : Nat) (prev : Slot V) (t : Nat) (p q : Repr.Catalog.Publication)
    (changed : NativeControl.publication e t p ≠ NativeControl.publication e t q)
    (ys : List Stored) (rest : List (Entry V)) :
    receive e (ys.map (Stored.entry e) ++
      ⟨a.db, a.epoch, frame e n prev (.table (t, p)), [.table t q]⟩ :: rest) = .error (.malformed n) :=
  receive_refused e (tornPair a e n prev t p q changed) ys rest

/-- The writers' own pairs are admitted as the stored records and decode to their effects. -/
theorem admitted (e : Encoding V) (fits : s.Fits a) :
    (receive e ((s.stored a).map (Stored.entry e))).bind (decode a) = .ok (s.decoded a) := by
  rw [(receive_ok e (ys := s.stored a)).mpr rfl]
  exact actual a s fits

/-- What `decode` does not authenticate: the tables replaced consistently in frame and page.
The forged suffix decodes, and with as many tables the boundary above it is the same record, because
stored digests are positional.
Content identity comes from the keeper's seal chain over the selected physical records (`tampered`). -/
theorem forgedTable (fits : s.Fits a) (ts : List Table) (same : ts.length = s.tables.length)
    (wrote : ts ≠ []) :
    decode a (({ s with tables := ts }).stored a) = .ok (({ s with tables := ts }).decoded a) ∧
      ({ s with tables := ts }).boundaryRow a = s.boundaryRow a := by
  refine ⟨actual a { s with tables := ts } ⟨fits.link, fits.through, wrote, fits.above⟩, ?_⟩
  have ends : ({ s with tables := ts }).sealedAt a = s.sealedAt a :=
    congrArg (fun k => a.cut + 1 + k + 1 + 1) same
  show boundary a.db s.next (({ s with tables := ts }).sealedAt a)
      (HistoryA.digest (({ s with tables := ts }).sealedAt a)) s.frozen =
    boundary a.db s.next (s.sealedAt a) (HistoryA.digest (s.sealedAt a)) s.frozen
  rw [ends]

/-- The first table is replaced and its stored digest changes with it, as production's does.
The next record still links to the digest the writer stored, so the decoder refuses it there.
The only difference from `forgedTable` is the digest of the replaced record. -/
theorem relinked (fits : s.Fits a) (t : Nat) (q : Repr.Catalog.Publication) (g : Core.Digest)
    (changed : HistoryA.digest (a.cut + 2) ≠ g) (body : Section) (rest : List Stored) :
    decode a (s.ownRow a ::
      { placed a.db a.epoch (a.cut + 1) (HistoryA.digest (a.cut + 1)) (.table t q) with digest := g } ::
      placed a.db a.epoch (a.cut + 2) (HistoryA.digest (a.cut + 2)) body :: rest) =
      .error (.predecessor (a.cut + 3)) :=
  decode_settlement (Suffix.owned fits.link fits.through _) (settlement_tables (by
    simp [tables, link, step, tenure, single, placed, changed, after]))

/-- The cover is stored in place of the publication. -/
theorem swapped (fits : s.Fits a) (id : RootId) (at_ : Nat) (rest : List Stored) :
    decode a (s.ownRow a :: (tableRows a.db a.epoch (a.cut + 1) s.tables ++
      placed a.db a.epoch (a.cut + 1 + s.tables.length) (HistoryA.digest (a.cut + 1 + s.tables.length))
        (.root (.cover id at_)) :: rest)) = .error (.ordering (s.publishedAt a)) := by
  refine decode_settlement (Suffix.owned fits.link fits.through _) (settlement_tables ?_)
  rw [tables_rows]
  simp [tables, link, step, tenure, single, placed, Suffix.publishedAt, after]

/-- The publication names a root other than the image's. -/
theorem wrongRoot (fits : s.Fits a) (other : Nat) (foreign : other ≠ a.root) (rest : List Stored) :
    decode a (s.ownRow a :: (tableRows a.db a.epoch (a.cut + 1) s.tables ++
      placed a.db a.epoch (a.cut + 1 + s.tables.length) (HistoryA.digest (a.cut + 1 + s.tables.length))
        (.root (.publish ⟨a.cut, other⟩ s.frontier)) :: rest)) =
      .error (.identity (s.publishedAt a)) := by
  refine decode_settlement (Suffix.owned fits.link fits.through _) (settlement_tables ?_)
  rw [tables_rows]
  simp [tables, link, step, tenure, single, placed, Suffix.publishedAt, foreign, after]

/-- The log ends at the publication: no cover survives. -/
theorem truncated (fits : s.Fits a) :
    decode a (s.ownRow a :: (tableRows a.db a.epoch (a.cut + 1) s.tables ++
      [publishRow a (a.cut + 1 + s.tables.length) s.frontier])) = .error (.missing .cover) :=
  decode_settlement (Suffix.owned fits.link fits.through _)
    (settlement_cover (published a (a.cut + 1) s.tables s.frontier []) rfl)

/-- An Own cut with no table: it froze nothing, so no writer stored it. -/
theorem emptyOwn (link_ : linkOf s.prev = a.link) (tip : s.tip.1 = a.through) (none_ : s.tables = []) :
    decode a (s.stored a) = .error (.missing .tables) := by
  rw [Suffix.stored, Suffix.flushed_append]
  exact decode_empty (Suffix.owned link_ tip _) (Suffix.settled [s.boundaryRow a]) none_

/-- The first record of the group is missing: what follows is not the next position. -/
theorem gap (fits : s.Fits a) (epoch : Nat) (prev : Core.Digest) (body : Section) (rest : List Stored) :
    decode a (s.ownRow a :: placed a.db epoch (a.cut + 2) prev body :: rest) =
      .error (.ordering (a.cut + 3)) :=
  decode_settlement (Suffix.owned fits.link fits.through _) (settlement_tables (by
    simp [tables, link, step, placed, after]))

/-- No next tenure opened: the log ends at the cover. -/
theorem noBoundary (fits : s.Fits a) :
    decode a (s.flushed a) = .error (.missing .boundary) := by
  have whole : s.flushed a =
      s.ownRow a :: (groupRows a (a.cut + 1) s.tables s.frontier ++ []) := by
    rw [List.append_nil]
    rfl
  rw [whole]
  exact decode_opening (Suffix.owned fits.link fits.through _) (Suffix.settled []) fits.wrote rfl

/-- The boundary names an end other than the sealed end it continues.
Its projected frame is the actual boundary frame; only the section differs. -/
theorem foreignBoundary (fits : s.Fits a) (other : Nat) (moved : other ≠ s.sealedAt a) :
    decode a (s.flushed a ++
      [placed a.db s.next (s.sealedAt a) (HistoryA.digest (s.sealedAt a)) (.boundary other s.frozen)]) =
      .error (.identity (s.sealedAt a + 1)) := by
  rw [Suffix.flushed_append]
  exact decode_opening (Suffix.owned fits.link fits.through _) (Suffix.settled _) fits.wrote (by
    simp [opening, step, placed, moved, after])

/-- The boundary carries an epoch not above the image's: the boot would copy authority. -/
theorem staleBoundary (link_ : linkOf s.prev = a.link) (tip : s.tip.1 = a.through)
    (wrote : s.tables ≠ []) (stale : s.next ≤ a.epoch) :
    decode a (s.stored a) = .error (.epoch (s.sealedAt a + 1)) := by
  rw [Suffix.stored, Suffix.flushed_append]
  exact decode_opening (Suffix.owned link_ tip _) (Suffix.settled [s.boundaryRow a]) wrote (by
    simp [opening, step, Suffix.boundaryRow, boundary, placed, stale, after])

/-- An image with another cut offered at a boot whose surviving suffix starts above `a.cut`. -/
theorem staleAnchor (old : Anchor) (moved : a.cut ≠ old.cut) :
    decode old (s.stored a) = .error (.ordering (a.cut + 1)) := by
  refine decode_own ?_
  show own old (s.ownRow a :: (groupRows a (a.cut + 1) s.tables s.frontier ++ [s.boundaryRow a])) = _
  simp [own, link, step, Anchor.start, Suffix.ownRow, control, moved]

/-- The cover is stored twice across the roll. -/
theorem duplicate (fits : s.Fits a) :
    decode a (s.flushed a ++ [coverRow a (s.publishedAt a), s.boundaryRow a]) =
      .error (.ordering (s.sealedAt a)) := by
  rw [Suffix.flushed_append]
  exact decode_opening (Suffix.owned fits.link fits.through _) (Suffix.settled _) fits.wrote (by
    have ends : s.sealedAt a = s.publishedAt a + 1 := rfl
    rw [ends]
    simp [opening, step, coverRow, placed, after])

/-- A record survives past the boundary. -/
theorem trailing (fits : s.Fits a) (z : Stored) :
    decode a (s.flushed a ++ [s.boundaryRow a, z]) = .error (.trailing z.pos) := by
  rw [Suffix.flushed_append]
  exact decode_trailing (Suffix.owned fits.link fits.through _) (Suffix.settled _) fits.wrote
    (opens a (s.sealedAt a) (HistoryA.digest (s.sealedAt a)) fits.above s.frozen [z])

/-- The register moved past the decoded epoch: another boot already reacquired. -/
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
