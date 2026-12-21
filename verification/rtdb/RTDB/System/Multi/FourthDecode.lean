import RTDB.System.Multi.SecondDecode

set_option autoImplicit false

/-!
See spec/writer.allium (recovery, writer claim) and llm-wiki kernel/{writes,authority}.

Decode the surviving suffix of the boot after segment three is retired. The opened image is the
replacement root through 18 (`Anchor` with cut 18). Above it the fourth tenure stored its boundary at 19
and claim at 20, then settled that boundary: two tables at 21 and 22, the publication of the root
through 18 at 23 and its cover at 24. Unlike `SecondDecode`, no Own cut opens the suffix; the opening
comes first and the tables, publication and cover belong to the tenure the claim names.

`decode` reuses `SecondDecode`'s pieces without a second interpreter: `opening` on the first two records
(the boundary with its cut continuing 18, and the claim at an epoch strictly above the image's), then
`tables` and `cover` against the image's root under the claimed tenure. Its arguments are the anchor and
the stored entries alone. The result (`Settled`) carries every control effect: boundary and claim
positions, what the boundary freezes, the new epoch, the tables in flush order, the published root and
frontier, the publication and cover positions and the cover's stored digest, which is the head a
reacquiring writer hands off from (`reacquire`).

The rows are physical: what segment four's survivor reader selects over (18, 24] under an authentic
newest seal (`fromSelection`), with section custody derived from the seal chain (`custody`), and on
the retired keeper one member of segment four suffices (`fromMember`). After retirement nothing of
segment three is read: the image at 18 replaces it.

`silent` and `inert` are the customer side. A control frame interprets to a control item whose
customer events are empty, whatever its material effect, so rows 21–24 change no customer event
stream (`quiet`) while the tables keep their material catalog effect (`material`).

Separating histories, one physical fact each: a missing table page at 22 (and in the keeper read, any
missing page, `missingSection`), a table stored under the image's tenure across the separator at 18
(`crossedTenure`), a boundary cut continuing the older image's end 13 instead of 18 (`crossedBoundary`),
the log ending before the claim or before the cover, a cover naming the wrong publication position, a
publication of an older image's root, a stale claim and a trailing record.
-/

namespace RTDB.System.Multi.FourthDecode

open _root_.RTDB.Writer.RootLife (RootId)
open NativeControl (Encoding Slot frame)
open ControlOpening (Section Entry project)
open ProducedSuffix (Control)
open SecondDecode (Anchor Stored Refusal Cursor Next opening tables cover control boundary claim
  claimFrame)

noncomputable section
open Classical

variable {V : Type}

/-- Every control effect of the fourth tenure's settled suffix. -/
structure Settled where
  boundaryAt : Nat
  /-- Transaction the boundary cut freezes. -/
  frozen : Option Nat
  /-- Epoch of the claim above the image. -/
  epoch : Nat
  claimAt : Nat
  tables : List (Nat × Repr.Catalog.Publication)
  published : RootId
  frontier : Nat
  publishedAt : Nat
  /-- Position of the cover: the head of the surviving suffix. -/
  coveredAt : Nat
  coverDigest : Core.Digest

/-- Opening first, then the settlement of the image's root under the claimed tenure. -/
def decode (e : Encoding V) (a : Anchor) (xs : List (Stored V)) : Except Refusal Settled :=
  match opening e a a.start (xs.take 2) with
  | .error r => .error r
  | .ok (b, frozen, epoch, h) =>
    match tables e { a with epoch := epoch } h [] (xs.drop 2) with
    | .error r => .error r
    | .ok (c₂, ts, frontier, xs₂) => match cover e { a with epoch := epoch } c₂ xs₂ with
      | .error r => .error r
      | .ok (c₃, []) =>
        .ok ⟨b, frozen, epoch, h.pos, ts, ⟨a.cut, a.root⟩, frontier, c₂.pos, c₃.pos, c₃.digest⟩
      | .ok (_, z :: _) => .error (.trailing z.record.pos)

/-- The claim the next rebooting writer submits: one epoch above the decoded claim, handing off at the
cover with its digest. A moved register or another served head is refused. -/
def reacquire (d : Settled) (register : Nat × Nat) : Except Refusal Next :=
  if register.1 ≠ d.epoch then .error (.epoch d.coveredAt)
  else if register.2 ≠ d.coveredAt then .error (.ordering d.coveredAt)
  else .ok ⟨d.epoch + 1, d.coveredAt, d.coverDigest⟩

/-! ## The actual shape: boundary 19, claim 20, tables 21 and 22, publication 23, cover 24 -/

/-- The fourth writer's inputs above the image at 18. `prev` is the image's frame at 18. -/
structure Settlement (V : Type) where
  prev : Slot V
  /-- Epoch of the fourth tenure's claim. -/
  next : Nat
  t₁ : Nat
  p₁ : Repr.Catalog.Publication
  t₂ : Nat
  p₂ : Repr.Catalog.Publication
  frontier : Nat
  /-- Transaction the fourth tenure's boundary cut freezes. -/
  frozen : Option Nat

namespace Settlement

variable (e : Encoding V) (a : Anchor) (s : Settlement V)

def f19 := NativeSegment.frame e 18 s.prev
def f20 := claimFrame 18 s.next (s.f19 e)
def f21 := frame e 21 (some (s.f20 e)) (.table (s.t₁, s.p₁))
def f22 := frame e 22 (some (s.f21 e)) (.table (s.t₂, s.p₂))
def f23 := frame e 23 (some (s.f22 e)) (.sectionAt (.publish ⟨18, a.root⟩ s.frontier))
def f24 := frame e 24 (some (s.f23 e a)) (.sectionAt (.cover ⟨18, a.root⟩ 23))

def e19 := boundary e a.db s.next 18 s.prev s.frozen
def e20 := claim a.db s.next 18 (s.f19 e)
def e21 := control e a.db s.next 21 (some (s.f20 e)) (.table (s.t₁, s.p₁))
def e22 := control e a.db s.next 22 (some (s.f21 e)) (.table (s.t₂, s.p₂))
def e23 := control e a.db s.next 23 (some (s.f22 e)) (.sectionAt (.publish ⟨18, a.root⟩ s.frontier))
def e24 := control e a.db s.next 24 (some (s.f23 e a)) (.sectionAt (.cover ⟨18, a.root⟩ 23))

/-- The six stored entries of segment four, as the fourth writer stored them. -/
def stored : List (Stored V) :=
  [s.e19 e a, s.e20 e a, s.e21 e a, s.e22 e a, s.e23 e a, s.e24 e a]

theorem frames : (s.stored e a).map Entry.record =
    [s.f19 e, s.f20 e, s.f21 e, s.f22 e, s.f23 e a, s.f24 e a] := rfl

/-- What the image must satisfy: cut 18, its frame's digest is the link of 19, and the claim lies
above the image's epoch. -/
structure Fits : Prop where
  cut : a.cut = 18
  link : (s.prev.map fun f => f.stored.digest).getD (HistoryA.digest 0) = a.link
  above : a.epoch < s.next

def decoded : Settled :=
  ⟨19, s.frozen, s.next, 20, [(s.t₁, s.p₁), (s.t₂, s.p₂)], ⟨18, a.root⟩, s.frontier, 23, 24,
    HistoryA.digest 24⟩

/-- The sections stored with 19–24: the boundary carries its cut continuing 18, the claim none. -/
def pages (p : Nat) : List Section :=
  if p = 19 then [.boundary 18 s.frozen]
  else if p = 21 then [.table s.t₁ s.p₁]
  else if p = 22 then [.table s.t₂ s.p₂]
  else if p = 23 then [.root (.publish ⟨18, a.root⟩ s.frontier)]
  else if p = 24 then [.root (.cover ⟨18, a.root⟩ 23)]
  else []

end Settlement

/-- The actual suffix decodes to its effects. -/
theorem actual (e : Encoding V) (a : Anchor) (s : Settlement V) (fits : s.Fits a) :
    decode e a (s.stored e a) = .ok (s.decoded a) := by
  have fresh : ¬ s.next ≤ a.epoch := Nat.not_le.mpr fits.above
  simp [decode, opening, tables, cover, SecondDecode.link, SecondDecode.step, SecondDecode.tenure,
    SecondDecode.single, SecondDecode.claimed, Anchor.start,
    Settlement.stored, Settlement.decoded, Settlement.e19, Settlement.e20, Settlement.e21,
    Settlement.e22, Settlement.e23, Settlement.e24, Settlement.f19, Settlement.f20, Settlement.f21,
    Settlement.f22, Settlement.f23, SecondDecode.control, boundary, claim, claimFrame, frame,
    NativeControl.entry, NativeSegment.frame, project, Section.carrier, fits.cut, fits.link, fresh]

/-- The next writer reacquires one epoch above the decoded claim at the cover. -/
theorem reacquired (e : Encoding V) (a : Anchor) (s : Settlement V) (fits : s.Fits a) :
    (decode e a (s.stored e a)).bind (fun d => reacquire d (s.next, 24)) =
      .ok ⟨s.next + 1, 24, HistoryA.digest 24⟩ := by
  rw [actual e a s fits]
  simp [reacquire, Settlement.decoded, Except.bind]

/-! ## Physical records of segment four -/

section Physical

open _root_.Logkeeper.Ideal (BatchSeal ChainInjective chainTo Sys)
open _root_.Logkeeper.RecoveredInterval (select memberPages)

variable {D : Type}

/-- What segment four's log holds at 19–24: the entries the fourth writer appended.
Producer: the keeper's append of the writer's stored entry (`RecordLog::encode`). -/
structure Settlement.Written (e : Encoding V) (a : Anchor) (s : Settlement V) (log₄ : Nat → Stored V) :
    Prop where
  r19 : log₄ 19 = s.e19 e a
  r20 : log₄ 20 = s.e20 e a
  r21 : log₄ 21 = s.e21 e a
  r22 : log₄ 22 = s.e22 e a
  r23 : log₄ 23 = s.e23 e a
  r24 : log₄ 24 = s.e24 e a

/-- The six records segment four keeps above the image. -/
theorem Settlement.Written.rows {e : Encoding V} {a : Anchor} {s : Settlement V} {log₄ : Nat → Stored V}
    (w : s.Written e a log₄) :
    (List.range (24 - 18)).map (fun i => log₄ (18 + i + 1)) =
      [s.e19 e a, s.e20 e a, s.e21 e a, s.e22 e a, s.e23 e a, s.e24 e a] := by
  show [log₄ 19, log₄ 20, log₄ 21, log₄ 22, log₄ 23, log₄ 24] = _
  rw [w.r19, w.r20, w.r21, w.r22, w.r23, w.r24]

/-- The boot after retirement decodes what the keeper selects from segment four's survivors over
(18, 24] under its authentic newest seal. No section function, page map or logical row is an argument. -/
theorem fromSelection [DecidableEq D] {H : D → Stored V → D} {d0 : D} (inj : ChainInjective H)
    (e : Encoding V) (a : Anchor) (s : Settlement V) (fits : s.Fits a) {log₄ : Nat → Stored V}
    (written : s.Written e a log₄) {anchor : D} {seals : List (BatchSeal D)}
    {pages : Nat → Option (Stored V)} {rows : List (Stored V)} {b : BatchSeal D}
    (chosen : select H 18 anchor 24 seals pages = some rows)
    (top : b ∈ seals) (ends : b.last = 24) (authentic : b.chain = chainTo H d0 log₄ 24) :
    decode e a rows = .ok (s.decoded a) := by
  obtain ⟨_, _, same⟩ := _root_.Logkeeper.RecoveredInterval.sound inj chosen top ends authentic
  rw [same, written.rows]
  exact actual e a s fits

/-- Section custody of 19–24, derived: every page a selection accepted holds exactly the sections the
fourth writer stored at its position. -/
theorem custody [DecidableEq D] {H : D → Stored V → D} {d0 : D} (inj : ChainInjective H)
    (e : Encoding V) (a : Anchor) (s : Settlement V) {log₄ : Nat → Stored V}
    (written : s.Written e a log₄) {anchor : D} {seals : List (BatchSeal D)}
    {pages : Nat → Option (Stored V)} {rows : List (Stored V)} {b : BatchSeal D}
    (chosen : select H 18 anchor 24 seals pages = some rows)
    (top : b ∈ seals) (ends : b.last = 24) (authentic : b.chain = chainTo H d0 log₄ 24) :
    ∀ p, 18 < p → p ≤ 24 → (pages p).map Entry.sections = some (s.pages a p) := by
  obtain ⟨_, held, _⟩ := _root_.Logkeeper.RecoveredInterval.sound inj chosen top ends authentic
  intro p lo hi
  have window : p = 19 ∨ p = 20 ∨ p = 21 ∨ p = 22 ∨ p = 23 ∨ p = 24 := by omega
  rcases window with rfl | rfl | rfl | rfl | rfl | rfl
  · simp [held 19 (by decide) (by decide), written.r19, Settlement.e19, boundary, Settlement.pages]
  · simp [held 20 (by decide) (by decide), written.r20, Settlement.e20, claim, Settlement.pages]
  · simp [held 21 (by decide) (by decide), written.r21, Settlement.e21, SecondDecode.control, project,
      Settlement.pages]
  · simp [held 22 (by decide) (by decide), written.r22, Settlement.e22, SecondDecode.control, project,
      Settlement.pages]
  · simp [held 23 (by decide) (by decide), written.r23, Settlement.e23, SecondDecode.control, project,
      Settlement.pages]
  · simp [held 24 (by decide) (by decide), written.r24, Settlement.e24, SecondDecode.control, project,
      Settlement.pages]

/-- The positive construction on the retired keeper: one member of segment four that holds (18, 24],
with the fourth writer's packets over it, yields the selection, which decodes to the effects. No member
of segment three is read; the image at 18 stands in for it. -/
theorem fromMember {K W X : Type} [DecidableEq D] {H : D → Stored V → D} {d0 : D}
    (e : Encoding V) (a : Anchor) (s : Settlement V) (fits : s.Fits a)
    (st : Sys K W (Stored V) X) (k : K) (S : Nat) {packets : List (BatchSeal D)}
    (written : s.Written e a (st.log S))
    (run : _root_.Logkeeper.Ideal.Export.PacketRun H d0 (st.log S) 18 24 packets)
    (present : st.Present k S) (base : st.trimBase k S ≤ 18 + 1) (acc : 24 ≤ st.acc k S) :
    select H 18 (chainTo H d0 (st.log S) 18) 24 packets (memberPages st k S) = some (s.stored e a) ∧
      decode e a (s.stored e a) = .ok (s.decoded a) := by
  exact ⟨(_root_.Logkeeper.RecoveredInterval.member run present base acc).trans
    (congrArg some written.rows), actual e a s fits⟩

/-- In the keeper read a section that did not survive is a page that did not survive: the read of
(18, 24] is refused whatever the neighbouring pages say. -/
theorem missingSection {H : D → Stored V → D} [DecidableEq D] {anchor : D}
    {seals : List (BatchSeal D)} {pages : Nat → Option (Stored V)} {p : Nat}
    (lo : 18 < p) (hi : p ≤ 24) (absent : pages p = none) :
    select H 18 anchor 24 seals pages = none :=
  _root_.Logkeeper.RecoveredInterval.missing lo hi absent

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

/-! ## Separating histories on the actual suffix -/

section Separators

variable (e : Encoding V) (a : Anchor) (s : Settlement V)

/-- The table page at 22 is missing: the publication is not the next position. -/
theorem missingTable (fits : s.Fits a) :
    decode e a [s.e19 e a, s.e20 e a, s.e21 e a, s.e23 e a, s.e24 e a] = .error (.ordering 23) := by
  have fresh : ¬ s.next ≤ a.epoch := Nat.not_le.mpr fits.above
  simp [decode, opening, tables, SecondDecode.link, SecondDecode.step, SecondDecode.tenure,
    SecondDecode.single, SecondDecode.claimed, Anchor.start,
    Settlement.e19, Settlement.e20, Settlement.e21, Settlement.e23, Settlement.f19,
    Settlement.f20, Settlement.f21, Settlement.f22, SecondDecode.control, boundary, claim, claimFrame, frame,
    NativeControl.entry, NativeSegment.frame, project, Section.carrier, fits.cut, fits.link, fresh]

/-- The table at 21 is stored under the image's tenure, across the version separator at 18. -/
theorem crossedTenure (fits : s.Fits a) :
    decode e a [s.e19 e a, s.e20 e a, ⟨a.db, a.epoch, s.f21 e, [project (V := V) (.table (s.t₁, s.p₁))]⟩,
      s.e22 e a, s.e23 e a, s.e24 e a] = .error (.epoch 21) := by
  have fresh : ¬ s.next ≤ a.epoch := Nat.not_le.mpr fits.above
  have other : a.epoch ≠ s.next := Nat.ne_of_lt fits.above
  simp [decode, opening, tables, SecondDecode.link, SecondDecode.step, SecondDecode.tenure,
    SecondDecode.claimed, Anchor.start, Settlement.e19, Settlement.e20,
    Settlement.f19, Settlement.f20, Settlement.f21, boundary, claim, claimFrame, frame,
    NativeSegment.frame, fits.cut, fits.link, fresh, other]

/-- The boundary cut at 19 continues the older image's end 13, not 18: it crosses the version
separator of the image it rests on. Its Core frame is the actual boundary frame; only the section
differs. -/
theorem crossedBoundary (fits : s.Fits a) :
    decode e a [⟨a.db, s.next, s.f19 e, [.boundary 13 s.frozen]⟩, s.e20 e a, s.e21 e a, s.e22 e a,
      s.e23 e a, s.e24 e a] = .error (.identity 19) := by
  simp [decode, opening, SecondDecode.step, SecondDecode.claimed, Anchor.start, Settlement.f19, NativeSegment.frame,
    fits.cut, fits.link]

/-- The log ends at the boundary: no claim survives. -/
theorem noClaim (fits : s.Fits a) :
    decode e a [s.e19 e a] = .error (.missing .claim) := by
  simp [decode, opening, SecondDecode.step, SecondDecode.claimed,
    Anchor.start, Settlement.e19, boundary, NativeSegment.frame, fits.cut, fits.link]

/-- The log ends at the publication: no cover survives. -/
theorem truncated (fits : s.Fits a) :
    decode e a [s.e19 e a, s.e20 e a, s.e21 e a, s.e22 e a, s.e23 e a] =
      .error (.missing .cover) := by
  have fresh : ¬ s.next ≤ a.epoch := Nat.not_le.mpr fits.above
  simp [decode, opening, tables, cover, SecondDecode.link, SecondDecode.step, SecondDecode.tenure,
    SecondDecode.single, SecondDecode.claimed, Anchor.start,
    Settlement.e19, Settlement.e20, Settlement.e21, Settlement.e22, Settlement.e23,
    Settlement.f19, Settlement.f20, Settlement.f21, Settlement.f22, SecondDecode.control, boundary, claim,
    claimFrame, frame, NativeControl.entry, NativeSegment.frame, project, Section.carrier,
    fits.cut, fits.link, fresh]

/-- 23 publishes the root of an older image (through 13). -/
theorem olderRoot (fits : s.Fits a) (other : Nat) :
    decode e a [s.e19 e a, s.e20 e a, s.e21 e a, s.e22 e a,
      control e a.db s.next 23 (some (s.f22 e)) (.sectionAt (.publish ⟨13, other⟩ s.frontier)),
      s.e24 e a] = .error (.identity 23) := by
  have fresh : ¬ s.next ≤ a.epoch := Nat.not_le.mpr fits.above
  simp [decode, opening, tables, SecondDecode.link, SecondDecode.step, SecondDecode.tenure,
    SecondDecode.single, SecondDecode.claimed, Anchor.start,
    Settlement.e19, Settlement.e20, Settlement.e21, Settlement.e22, Settlement.f19,
    Settlement.f20, Settlement.f21, Settlement.f22, SecondDecode.control, boundary, claim, claimFrame, frame,
    NativeControl.entry, NativeSegment.frame, project, Section.carrier, fits.cut, fits.link, fresh]

/-- The cover at 24 names 22, not the publication's position 23. -/
theorem staleCover (fits : s.Fits a) :
    decode e a [s.e19 e a, s.e20 e a, s.e21 e a, s.e22 e a, s.e23 e a,
      control e a.db s.next 24 (some (s.f23 e a)) (.sectionAt (.cover ⟨18, a.root⟩ 22))] =
      .error (.ordering 24) := by
  have fresh : ¬ s.next ≤ a.epoch := Nat.not_le.mpr fits.above
  simp [decode, opening, tables, cover, SecondDecode.link, SecondDecode.step, SecondDecode.tenure,
    SecondDecode.single, SecondDecode.claimed, Anchor.start,
    Settlement.e19, Settlement.e20, Settlement.e21, Settlement.e22, Settlement.e23,
    Settlement.f19, Settlement.f20, Settlement.f21, Settlement.f22, Settlement.f23, SecondDecode.control,
    boundary, claim, claimFrame, frame, NativeControl.entry, NativeSegment.frame, project,
    Section.carrier, fits.cut, fits.link, fresh]

/-- The claim at 20 names an epoch not above the image's: the boot would copy authority. -/
theorem staleClaim (cut : a.cut = 18)
    (linked : (s.prev.map fun f => f.stored.digest).getD (HistoryA.digest 0) = a.link)
    (stale : s.next ≤ a.epoch) :
    decode e a (s.stored e a) = .error (.epoch 20) := by
  simp [decode, opening, SecondDecode.step, SecondDecode.claimed,
    Anchor.start, Settlement.stored, Settlement.e19, Settlement.e20, Settlement.f19, boundary,
    claim, claimFrame, NativeSegment.frame, cut, linked, stale]

/-- A record survives past the cover. -/
theorem trailing (fits : s.Fits a) (z : Stored V) :
    decode e a (s.stored e a ++ [z]) = .error (.trailing z.record.pos) := by
  have fresh : ¬ s.next ≤ a.epoch := Nat.not_le.mpr fits.above
  simp [decode, opening, tables, cover, SecondDecode.link, SecondDecode.step, SecondDecode.tenure,
    SecondDecode.single, SecondDecode.claimed, Anchor.start,
    Settlement.stored, Settlement.e19, Settlement.e20, Settlement.e21, Settlement.e22,
    Settlement.e23, Settlement.e24, Settlement.f19, Settlement.f20, Settlement.f21,
    Settlement.f22, Settlement.f23, SecondDecode.control, boundary, claim, claimFrame, frame,
    NativeControl.entry, NativeSegment.frame, project, Section.carrier, fits.cut, fits.link, fresh]

end Separators

end
end RTDB.System.Multi.FourthDecode
