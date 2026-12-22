import RTDB.System.Multi.SecondDecode

set_option autoImplicit false

/-!
See spec/writer.allium (recovery) and llm-wiki kernel/{writes,authority}.

Decode the records that survive above an image whose own segment ended at its cut. The next tenure stored
its boundary there, then settled that boundary: any number of tables, the publication of the image's root
and its cover. No Own cut opens this suffix; the boundary comes first, and the group belongs to the tenure
that the boundary's own epoch names. A boundary that freezes no row has no table (`bare`), which is what
the writer after a complete flush stores.

`decode` is `SecondDecode.opening` followed by `SecondDecode.settlement`, under the opened tenure.
`SecondDecode.decode` composes the same two pieces in the other order. Its arguments are the anchor and
the stored records alone, whose frames are projections of their sealed sections (`SecondDecode.admit_ok`).
The result (`Settled`) carries every control effect. Its last record is the cover, which is the head a
reacquiring writer hands off from (`reacquire`).

The rows are physical: what one segment's survivor reader selects above the cut under an authentic
newest seal (`fromSelection`), with section custody derived from the seal chain (`custody`), and on
the retired keeper one member of that segment suffices (`fromMember`). Nothing of the image's segment is
read: the image replaces it.

`silent` and `inert` are the customer side. A control frame interprets to a control item whose
customer events are empty, whatever its material effect (`quiet`), while a table keeps its material
catalog effect (`material`).

The separators change one physical fact each and name the refusal.

Limits. As in `SecondDecode`, a decision among these records is refused.
-/

namespace RTDB.System.Multi.FourthDecode

open _root_.RTDB.Writer.RootLife (RootId)
open NativeControl (Encoding Slot frame)
open ControlOpening (Section project)
open ProducedSuffix (Control)
open SecondDecode (Anchor Stored Refusal Next Table Landed Cursor opening tables cover settlement linkOf
  placed boundary after tableRows publishRow coverRow groupRows)

noncomputable section
open Classical

variable {V : Type}

/-- Every control effect of the settled suffix. -/
structure Settled where
  boundaryAt : Nat
  /-- Transaction the boundary cut freezes. -/
  frozen : Option Nat
  /-- Epoch of the tenure that the boundary opens. -/
  epoch : Nat
  tables : List Table
  published : RootId
  frontier : Nat
  publishedAt : Nat
  /-- Position of the cover: the head of the surviving suffix. -/
  coveredAt : Nat
  coverDigest : Core.Digest

/-- The anchor of the opened tenure: the same image, under the boundary's epoch. -/
def under (a : Anchor) (epoch : Nat) : Anchor := { a with epoch := epoch }

/-- The boundary first, then the settlement of the image's root under its tenure. -/
def decode (a : Anchor) (xs : List Stored) : Except Refusal Settled :=
  match opening a a.start xs with
  | .error r => .error r
  | .ok (b, frozen, epoch, ys) => match settlement (under a epoch) b ys with
    | .error r => .error r
    | .ok (l, []) =>
      .ok ⟨b.pos, frozen, epoch, l.tables, ⟨a.cut, a.root⟩, l.frontier, l.publishedAt, l.cover.pos,
        l.cover.digest⟩
    | .ok (_, z :: _) => .error (.trailing z.pos)

section Compose

variable {a : Anchor} {xs ys zs : List Stored} {b : Cursor} {frozen : Option Nat} {epoch : Nat}
  {l : Landed} {r : Refusal}

theorem decode_ok (h₁ : opening a a.start xs = .ok (b, frozen, epoch, ys))
    (h₂ : settlement (under a epoch) b ys = .ok (l, [])) :
    decode a xs = .ok ⟨b.pos, frozen, epoch, l.tables, ⟨a.cut, a.root⟩, l.frontier, l.publishedAt,
      l.cover.pos, l.cover.digest⟩ := by
  simp only [decode, h₁, h₂]

theorem decode_opening (h₁ : opening a a.start xs = .error r) : decode a xs = .error r := by
  simp only [decode, h₁]

theorem decode_settlement (h₁ : opening a a.start xs = .ok (b, frozen, epoch, ys))
    (h₂ : settlement (under a epoch) b ys = .error r) : decode a xs = .error r := by
  simp only [decode, h₁, h₂]

theorem decode_trailing {z : Stored} (h₁ : opening a a.start xs = .ok (b, frozen, epoch, ys))
    (h₂ : settlement (under a epoch) b ys = .ok (l, z :: zs)) :
    decode a xs = .error (.trailing z.pos) := by
  simp only [decode, h₁, h₂]

end Compose

/-- What the next rebooting writer submits: one epoch above the decoded one, handing off at the
cover with its digest. A moved register or another served head is refused. -/
def reacquire (d : Settled) (register : Nat × Nat) : Except Refusal Next :=
  if register.1 ≠ d.epoch then .error (.epoch d.coveredAt)
  else if register.2 ≠ d.coveredAt then .error (.ordering d.coveredAt)
  else .ok ⟨d.epoch + 1, d.coveredAt, d.coverDigest⟩

/-! ## The stored suffix: boundary, any number of tables, publication, cover -/

/-- The next writer's inputs above the image. `prev` is the image's frame at its cut. -/
structure Settlement (V : Type) where
  prev : Slot V
  /-- Epoch of the tenure that the boundary opens. -/
  next : Nat
  tables : List Table
  frontier : Nat
  /-- Transaction the boundary cut freezes. -/
  frozen : Option Nat

namespace Settlement

variable (e : Encoding V) (a : Anchor) (s : Settlement V)

def publishedAt : Nat := a.cut + 1 + s.tables.length + 1

/-- The cover's position, the last of the suffix. -/
def coveredAt : Nat := a.cut + 1 + s.tables.length + 1 + 1

def boundaryRow : Stored := boundary a.db s.next a.cut (linkOf s.prev) s.frozen

def group : List Stored := groupRows (under a s.next) (a.cut + 1) s.tables s.frontier

/-- The stored records, as the next writer stored them. -/
def stored : List Stored := s.boundaryRow a :: s.group a

/-- What the image must satisfy: its frame's digest is the link of the boundary, whose epoch lies
above the image's. -/
structure Fits : Prop where
  link : linkOf s.prev = a.link
  above : a.epoch < s.next

def decoded : Settled :=
  ⟨a.cut + 1, s.frozen, s.next, s.tables, ⟨a.cut, a.root⟩, s.frontier, s.publishedAt a, s.coveredAt a,
    HistoryA.digest (s.coveredAt a)⟩

/-- The boundary's projected frame is the writer's native frame. -/
theorem boundary_frame : (s.boundaryRow a).record e = NativeSegment.frame e a.cut s.prev :=
  SecondDecode.boundary_record e a.db s.next a.cut s.prev s.frozen

variable {a s}

theorem opened (fits : s.Fits a) (rest : List Stored) :
    opening a a.start (s.boundaryRow a :: rest) = .ok (after (a.cut + 1), s.frozen, s.next, rest) := by
  have linked : a.start = ⟨a.cut, linkOf s.prev⟩ :=
    congrArg (fun l => (⟨a.cut, l⟩ : Cursor)) fits.link.symm
  rw [linked]
  exact SecondDecode.opens a a.cut (linkOf s.prev) fits.above s.frozen rest

theorem settled (rest : List Stored) :
    settlement (under a s.next) (after (a.cut + 1)) (s.group a ++ rest) =
      .ok (⟨s.tables, s.frontier, s.publishedAt a, after (s.coveredAt a)⟩, rest) :=
  SecondDecode.settles (under a s.next) (a.cut + 1) s.tables s.frontier rest

end Settlement

/-- The stored suffix decodes to its effects, for any number of tables. -/
theorem actual (a : Anchor) (s : Settlement V) (fits : s.Fits a) :
    decode a (s.stored a) = .ok (s.decoded a) := by
  have whole : s.stored a = s.boundaryRow a :: (s.group a ++ []) := by
    rw [List.append_nil]
    rfl
  rw [whole]
  exact decode_ok (Settlement.opened fits _) (Settlement.settled [])

/-- The next writer reacquires one epoch above the decoded one at the cover. -/
theorem reacquired (a : Anchor) (s : Settlement V) (fits : s.Fits a) :
    (decode a (s.stored a)).bind (fun d => reacquire d (s.next, s.coveredAt a)) =
      .ok ⟨s.next + 1, s.coveredAt a, HistoryA.digest (s.coveredAt a)⟩ := by
  rw [actual a s fits]
  simp [reacquire, Settlement.decoded, Except.bind]

/-- The fourth writer's log above the image through 16, with nothing left to flush: the boundary at 17,
the publication at 18 and the cover at 19. -/
theorem bare (a : Anchor) (s : Settlement V) (cut : a.cut = 16) (nothing : s.tables = []) :
    (s.decoded a).boundaryAt = 17 ∧ (s.decoded a).tables = [] ∧ s.publishedAt a = 18 ∧
      s.coveredAt a = 19 := by
  have none_ : s.tables.length = 0 := congrArg List.length nothing
  refine ⟨congrArg (· + 1) cut, nothing, ?_, ?_⟩
  · unfold Settlement.publishedAt
    omega
  · unfold Settlement.coveredAt
    omega

/-! ## Physical records of the next segment -/

section Physical

open _root_.Logkeeper.Ideal (BatchSeal ChainInjective Folded Hashed chainTo Sys)
open _root_.Logkeeper.RecoveredInterval (select memberPages)

variable {D : Type}

/-- What the next segment's log holds above the image: the entries its writer appended.
Producer: the keeper's append of the writer's stored entry (`RecordLog::encode`). -/
def Settlement.Written (a : Anchor) (s : Settlement V) (log₄ : Nat → Stored) : Prop :=
  (List.range (s.coveredAt a - a.cut)).map (fun i => log₄ (a.cut + i + 1)) = s.stored a

/-- The boot after retirement decodes what the keeper selects from the segment's survivors above the
image's cut under its authentic newest seal. No section function, page map or logical row is an
argument. -/
theorem fromSelection [DecidableEq D] {H : _root_.Logkeeper.Ideal.ChainHash D Stored} {d0 : D} (inj : ChainInjective H)
    (a : Anchor) (s : Settlement V) (fits : s.Fits a) {log₄ : Nat → Stored}
    (written : s.Written a log₄) {anchor : D} {seals : List (BatchSeal D)}
    {pages : Nat → Option Stored} {rows : List Stored} {b : BatchSeal D}
    (chosen : select H a.cut anchor (s.coveredAt a) seals pages = some rows)
    (read : Folded H anchor rows) (kept : Hashed H d0 log₄ (s.coveredAt a))
    (top : b ∈ seals) (ends : b.last = s.coveredAt a)
    (authentic : b.chain = chainTo H d0 log₄ (s.coveredAt a)) :
    decode a rows = .ok (s.decoded a) := by
  obtain ⟨_, _, same⟩ := _root_.Logkeeper.RecoveredInterval.sound inj chosen read kept
    top ends authentic
  rw [same.trans written]
  exact actual a s fits

/-- Section custody, derived: every page a selection accepted is the record the writer stored at its
position, sections included. -/
theorem custody [DecidableEq D] {H : _root_.Logkeeper.Ideal.ChainHash D Stored} {d0 : D} (inj : ChainInjective H)
    (a : Anchor) (s : Settlement V) {log₄ : Nat → Stored}
    (written : s.Written a log₄) {anchor : D} {seals : List (BatchSeal D)}
    {pages : Nat → Option Stored} {rows : List Stored} {b : BatchSeal D}
    (chosen : select H a.cut anchor (s.coveredAt a) seals pages = some rows)
    (read : Folded H anchor rows) (kept : Hashed H d0 log₄ (s.coveredAt a))
    (top : b ∈ seals) (ends : b.last = s.coveredAt a)
    (authentic : b.chain = chainTo H d0 log₄ (s.coveredAt a)) :
    ∀ i, i < s.coveredAt a - a.cut → pages (a.cut + i + 1) = (s.stored a)[i]? := by
  obtain ⟨_, held, _⟩ := _root_.Logkeeper.RecoveredInterval.sound inj chosen read kept
    top ends authentic
  intro i lt
  have at_ : (List.range (s.coveredAt a - a.cut))[i]? = some i := by simp [lt]
  have shape : (List.range (s.coveredAt a - a.cut)).map (fun i => log₄ (a.cut + i + 1)) =
      s.stored a := written
  rw [held (a.cut + i + 1) (by omega) (by omega), ← shape, List.getElem?_map, at_]
  rfl

/-- The positive construction on the retired keeper: one member of the next segment that holds the rows
above the image, with its writer's packets over them, yields the selection, which decodes to the effects.
No member of the image's segment is read; the image stands in for it. -/
theorem fromMember {K W X : Type} [DecidableEq D] {H : _root_.Logkeeper.Ideal.ChainHash D Stored} {d0 : D}
    (a : Anchor) (s : Settlement V) (fits : s.Fits a)
    (st : Sys K W Stored X) (k : K) (S : Nat) {packets : List (BatchSeal D)}
    (written : s.Written a (st.log S))
    (run : _root_.Logkeeper.Ideal.Export.PacketRun H d0 (st.log S) a.cut (s.coveredAt a) packets)
    (present : st.Present k S) (base : st.trimBase k S ≤ a.cut + 1)
    (acc : s.coveredAt a ≤ st.acc k S) :
    select H a.cut (chainTo H d0 (st.log S) a.cut) (s.coveredAt a) packets (memberPages st k S) =
        some (s.stored a) ∧
      decode a (s.stored a) = .ok (s.decoded a) :=
  ⟨(_root_.Logkeeper.RecoveredInterval.member run present base acc).trans (congrArg some written),
    actual a s fits⟩

/-- In the keeper read a section that did not survive is a page that did not survive: the read above the
image is refused whatever the neighbouring pages say. -/
theorem missingSection {H : _root_.Logkeeper.Ideal.ChainHash D Stored} [DecidableEq D] {anchor : D}
    {seals : List (BatchSeal D)} {pages : Nat → Option Stored} {lower tip p : Nat}
    (lo : lower < p) (hi : p ≤ tip) (absent : pages p = none) :
    select H lower anchor tip seals pages = none :=
  SecondDecode.missingSection lo hi absent

end Physical

/-! ## The customer side: controls add no customer event -/

/-- A control frame's item carries no customer event, whatever its material effect. -/
theorem silent {A : Type} (v : Nat) (body : Control (Slot V)) :
    (Record.Item.control (V := V) (A := A) v (NativeControl.effect body)).events = [] := by
  rcases body with ⟨_, _⟩ | _ | _ <;> rfl

/-- The tables keep their material catalog effect. -/
theorem material (t : Nat) (p : Repr.Catalog.Publication) :
    NativeControl.effect (V := V) (.table (t, p)) =
      .material (RecoveredImage.Command.catalog (.publication p)) := rfl

/-- An owned control frame interprets to a control item and adds no event to the stream. -/
theorem inert {A : Type} (e : Encoding V) (owner : NativeControl.Owners V) (n v : Nat)
    (prev : Slot V) (body : Control (Slot V)) (owned : owner n = some (prev, body)) :
    (NativeControl.recordCodec (A := A) e owner).interpret v (frame e n prev body) =
        some (.control v (NativeControl.effect body)) ∧
      (NativeControl.recordCodec (A := A) e owner).events v (frame e n prev body) = some [] := by
  have read := NativeControl.interpret (A := A) e owner n v prev body owned
  refine ⟨read, ?_⟩
  simp [Record.Codec.events, read, silent]

/-- At a stream version, an owned control frame contributes exactly the empty event list. -/
theorem quiet {A : Type} (e : Encoding V) (owner : NativeControl.Owners V) (basis : StreamBasis)
    (n v : Nat) (prev : Slot V) (body : Control (Slot V)) (owned : owner n = some (prev, body))
    (version : basis.version n = some v) :
    streamEvents basis (NativeControl.recordCodec (A := A) e owner).events (frame e n prev body) =
      some [] := by
  have pos : (frame e n prev body).pos = n := rfl
  simp [streamEvents, pos, version, (inert (A := A) e owner n v prev body owned).2]

/-! ## Separating histories on the stored suffix -/

section Separators

variable (a : Anchor) (s : Settlement V)

/-- The first record above the boundary is missing: what follows is not the next position. -/
theorem missingRow (fits : s.Fits a) (epoch : Nat) (prev : Core.Digest) (body : Section)
    (rest : List Stored) :
    decode a (s.boundaryRow a :: placed a.db epoch (a.cut + 2) prev body :: rest) =
      .error (.ordering (a.cut + 3)) :=
  decode_settlement (Settlement.opened fits _) (SecondDecode.settlement_tables (by
    simp [tables, SecondDecode.link, SecondDecode.step, placed, after]))

/-- The first record above the boundary is stored under the image's tenure, across the version separator
at the image's cut. -/
theorem crossedTenure (fits : s.Fits a) (body : Section) (rest : List Stored) :
    decode a (s.boundaryRow a ::
      placed a.db a.epoch (a.cut + 1) (HistoryA.digest (a.cut + 1)) body :: rest) =
      .error (.epoch (a.cut + 2)) := by
  have other : a.epoch ≠ s.next := Nat.ne_of_lt fits.above
  exact decode_settlement (Settlement.opened fits _) (SecondDecode.settlement_tables (by
    simp [tables, SecondDecode.link, SecondDecode.step, SecondDecode.tenure, placed, under, other,
      after]))

/-- The boundary continues an end other than the image's cut, such as an older image's: it crosses the
version separator of the image it rests on. Its projected frame is the actual boundary frame; only the
section differs. -/
theorem crossedBoundary (fits : s.Fits a) (other : Nat) (moved : other ≠ a.cut) (rest : List Stored) :
    decode a (placed a.db s.next a.cut (linkOf s.prev) (.boundary other s.frozen) :: rest) =
      .error (.identity (a.cut + 1)) :=
  decode_opening (by
    simp [opening, SecondDecode.step, Anchor.start, placed, fits.link, moved])

/-- The log ends at the boundary: its root was never published. -/
theorem unsettled (fits : s.Fits a) :
    decode a [s.boundaryRow a] = .error (.missing .publish) :=
  decode_settlement (Settlement.opened fits []) rfl

/-- The log ends at the publication: no cover survives. -/
theorem truncated (fits : s.Fits a) :
    decode a (s.boundaryRow a :: (tableRows a.db s.next (a.cut + 1) s.tables ++
      [publishRow (under a s.next) (a.cut + 1 + s.tables.length) s.frontier])) =
      .error (.missing .cover) :=
  decode_settlement (Settlement.opened fits _) (SecondDecode.settlement_cover
    (SecondDecode.published (under a s.next) (a.cut + 1) s.tables s.frontier []) rfl)

/-- The publication names the root of an image with another cut. -/
theorem olderRoot (fits : s.Fits a) (id : RootId) (older : id.through ≠ a.cut) (rest : List Stored) :
    decode a (s.boundaryRow a :: (tableRows a.db s.next (a.cut + 1) s.tables ++
      placed a.db s.next (a.cut + 1 + s.tables.length)
        (HistoryA.digest (a.cut + 1 + s.tables.length)) (.root (.publish id s.frontier)) :: rest)) =
      .error (.identity (s.publishedAt a)) := by
  have foreign : id ≠ ⟨a.cut, a.root⟩ := fun same => older (congrArg RootId.through same)
  have rows := SecondDecode.tables_rows (under a s.next) s.tables (a.cut + 1) []
    (placed a.db s.next (a.cut + 1 + s.tables.length)
      (HistoryA.digest (a.cut + 1 + s.tables.length)) (.root (.publish id s.frontier)) :: rest)
  refine decode_settlement (Settlement.opened fits _) (SecondDecode.settlement_tables (rows.trans ?_))
  simp [tables, SecondDecode.link, SecondDecode.step, SecondDecode.tenure, SecondDecode.single, placed,
    under, after, foreign, Settlement.publishedAt]

/-- The cover names a position other than the publication's. -/
theorem staleCover (fits : s.Fits a) (at_ : Nat) (moved : at_ ≠ s.publishedAt a) (rest : List Stored) :
    decode a (s.boundaryRow a :: (tableRows a.db s.next (a.cut + 1) s.tables ++
      publishRow (under a s.next) (a.cut + 1 + s.tables.length) s.frontier ::
      placed a.db s.next (s.publishedAt a) (HistoryA.digest (s.publishedAt a))
        (.root (.cover ⟨a.cut, a.root⟩ at_)) :: rest)) = .error (.ordering (s.coveredAt a)) := by
  refine decode_settlement (Settlement.opened fits _) (SecondDecode.settlement_cover
    (SecondDecode.published (under a s.next) (a.cut + 1) s.tables s.frontier _) ?_)
  show cover (under a s.next) (after (s.publishedAt a))
    (placed a.db s.next (s.publishedAt a) (HistoryA.digest (s.publishedAt a))
      (.root (.cover ⟨a.cut, a.root⟩ at_)) :: rest) = .error (.ordering (s.publishedAt a + 1))
  simp [cover, SecondDecode.link, SecondDecode.step, SecondDecode.tenure, SecondDecode.single, placed,
    under, after, moved]

/-- The boundary carries an epoch not above the image's: the boot would copy authority. -/
theorem staleBoundary (link : linkOf s.prev = a.link) (stale : s.next ≤ a.epoch) :
    decode a (s.stored a) = .error (.epoch (a.cut + 1)) := by
  rw [Settlement.stored]
  exact decode_opening (by
    simp [opening, SecondDecode.step, Anchor.start, Settlement.boundaryRow, boundary, placed, link,
      stale])

/-- A record survives past the cover. -/
theorem trailing (fits : s.Fits a) (z : Stored) :
    decode a (s.boundaryRow a :: (s.group a ++ [z])) = .error (.trailing z.pos) :=
  decode_trailing (Settlement.opened fits _) (Settlement.settled [z])

end Separators

end
end RTDB.System.Multi.FourthDecode
