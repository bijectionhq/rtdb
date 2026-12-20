import Logkeeper.SealPlan
import RTDB.System.Multi.Record

set_option autoImplicit false

namespace RTDB.System.Multi

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export _root_.Logkeeper.Composition
open Core.Resolve

private theorem opened_member {α β : Type} (f : α → Option β)
    {xs : List α} {ys : List β} {x : α}
    (read : xs.mapM f = some ys) (inside : x ∈ xs) :
    ∃ y ∈ ys, f x = some y := by
  induction xs generalizing ys with
  | nil => simp at inside
  | cons a xs ih =>
    cases h : f a with
    | none => simp [List.mapM_cons, h] at read
    | some b =>
      cases rest : xs.mapM f with
      | none => simp [List.mapM_cons, h, rest] at read
      | some bs =>
        simp [List.mapM_cons, h, rest] at read
        subst ys
        rcases List.mem_cons.mp inside with rfl | later
        · exact ⟨b, List.mem_cons_self, h⟩
        · obtain ⟨y, mem, hit⟩ := ih rest later
          exact ⟨y, List.mem_cons_of_mem _ mem, hit⟩

/-- Completeness in the other direction from JournalPrefix.mapped.
    Every physical slot, including controls and empty projections, had
    an authenticated opening in its own observation. -/
theorem JournalPrefix.opened_at {W B D X V A : Type} {H : D → B → D}
    {d0 : D} {key : W → Nat} {states : Nat → Sys Nat W B X}
    {line : Log.Logkeeper.Timeline H d0 key states} {basis : StreamBasis}
    {openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V)}
    {events : Nat → Core.Framed V → Option (List (Retained.Event A))}
    {orders : Retained.Orders A} {i cut p : Nat} {xs : List (Retained.Event A)}
    (run : JournalPrefix line basis openFrame events orders i cut xs)
    (inj : ChainInjective H) (lo : 0 < p) (hi : p ≤ cut) :
    ∃ j ≤ i, ∃ (f : Core.Framed V) (es : List (Retained.Event A)), f.pos = p ∧
      openFrame p (history (states j) p) = some (basis.coordinates, f) ∧
      streamEvents basis events f = some es ∧ ∀ e ∈ es, e ∈ xs := by
  induction run with
  | empty => omega
  | @extend i j xs page prior later frames groups read decoded legal ih =>
    by_cases earlier : p ≤ page.after
    · obtain ⟨t, time, f, es, pos, hdr, lowered, members⟩ := ih earlier
      exact ⟨t, Nat.le_trans time later, f, es, pos, hdr, lowered,
        fun e h => List.mem_append.mpr (.inl (members e h))⟩
    · let k := p - page.after - 1
      have inside : k < page.records.length := by dsimp [k]; omega
      have atPos : page.after + k + 1 = p := by dsimp [k]; omega
      have actual := (Log.Logkeeper.page_record_committed inj (line.prefixAt j).rooted.syncTrace.reachable
        page k inside).1
      rw [atPos] at actual
      have member : (page.records[k], p) ∈ page.records.zipIdx (page.after + 1) := by
        refine List.mem_iff_getElem.mpr ⟨k, by simpa using inside, ?_⟩
        rw [List.getElem_zipIdx]
        exact Prod.ext rfl (by omega)
      obtain ⟨f, inFrames, hit⟩ := opened_member (openSlot basis openFrame) read member
      obtain ⟨es, inGroups, lowered⟩ := opened_member (streamEvents basis events) decoded inFrames
      obtain ⟨pos, hdr, _⟩ := openSlot_exact hit
      exact ⟨j, Nat.le_refl _, f, es, pos, by rw [actual]; exact hdr, lowered,
        fun e h => List.mem_append.mpr (.inr (List.mem_flatten.mpr ⟨es, inGroups, h⟩))⟩

namespace HistoryA

noncomputable section

variable {R : Type} (row : Nat → R)

def batch1 : BatchSeal (List R) := ⟨1, 0, [], [row 1], [row 1], 1⟩

def packets := [batch6 row, batch3 row, batch1 row]

/-- Endpoints are those of the three writer facts. A checkpoint re-signs
    the existing spans. The first packet is a singleton, and the next
    two packets use the predecessor chain of their actual writes. -/
theorem packet_run :
    PacketRun hash [] ((states row 15).log 1) 0 6 (packets row) :=
  .append (batch6 row) (.append (batch3 row)
    (.append (batch1 row) .start (show 0 < 1 by decide) rfl rfl)
    (show 1 < 3 by decide) rfl rfl) (show 3 < 6 by decide) rfl rfl

theorem recorded_packets :
    (states row 15).facts = [fact6, fact3, fact1] ∧
    ((states row 15).facts.map Fact.pos) = (packets row).map BatchSeal.last ∧
    (states row 0).facts = [fact3, fact1] := ⟨rfl, rfl, rfl⟩

/-- In the symbolic commitment model the ordered leaves are the packet's
    own list. This equality belongs to the historical proof only. -/
theorem packet_record {p : Nat} {b : BatchSeal (List R)}
    (held : PacketRun.Holds (packets row) p b) :
    b.plainRoot[p - b.previousLast - 1]? = some ((states row 15).log 1 p) := by
  obtain ⟨member, lo, hi⟩ := held
  simp only [packets, List.mem_cons, List.not_mem_nil, or_false] at member
  rcases member with rfl | rfl | rfl
  · change 3 < p at lo
    change p ≤ 6 at hi
    have casesP : p = 4 ∨ p = 5 ∨ p = 6 := by omega
    rcases casesP with rfl | rfl | rfl <;> rfl
  · change 1 < p at lo
    change p ≤ 3 at hi
    have casesP : p = 2 ∨ p = 3 := by omega
    rcases casesP with rfl | rfl <;> rfl
  · change 0 < p at lo
    change p ≤ 1 at hi
    have : p = 1 := by omega
    subst p
    rfl

theorem writing_ends :
    (∀ b, PacketRun.Holds (packets row) 2 b ↔ b = batch3 row) ∧
    (∀ b, PacketRun.Holds (packets row) 5 b ↔ b = batch6 row) := by
  have unique {p : Nat} {b : BatchSeal (List R)} (lo : 0 < p) (hi : p ≤ 6)
      (held : PacketRun.Holds (packets row) p b) :
      ∀ c, PacketRun.Holds (packets row) p c ↔ c = b := by
    obtain ⟨actual, _, only⟩ := (packet_run row).cover lo hi
    intro c
    exact ⟨fun h => (only c h).symm.trans (only b held), fun h => h.symm ▸ held⟩
  exact ⟨unique (p := 2) (b := batch3 row) (by decide) (by decide)
    ⟨List.mem_cons_of_mem _ List.mem_cons_self, show 1 < 2 by decide, show 2 ≤ 3 by decide⟩,
    unique (p := 5) (b := batch6 row) (by decide) (by decide)
    ⟨List.mem_cons_self, show 3 < 5 by decide, show 5 ≤ 6 by decide⟩⟩

/-- Recovery folds only the returned suffix, seeded by the checkpoint
    digest. No elimination on the digest or lookup through the ghost log. -/
def continueFrom (seed : List R) (records : List R) := records.foldl hash seed

theorem suffix_chain :
    (batch6 row).previous = (root row).chain ∧
    continueFrom (root row).chain (suffix row).records = (suffix row).checkpoint.chain ∧
    ∀ other, continueFrom other (suffix row).records = (suffix row).checkpoint.chain →
      other = (root row).chain := by
  refine ⟨rfl, rfl, ?_⟩
  intro other eq
  change row 6 :: row 5 :: row 4 :: other = row 6 :: row 5 :: row 4 :: (root row).chain at eq
  exact (List.cons.inj (List.cons.inj (List.cons.inj eq).2).2).2

/-- Exact metadata is fixed by the independent fetched reference.
    Even a mask increase within the signed segment bounds cannot reuse it. -/
theorem mask_substitution {Bytes : Type} {policy : RootPolicy Nat (List R)}
    {encode : Bytes → List R} {noRoot : List R} {requested stored : RootWitness Nat (List R)}
    {loss : Option (List Nat)} {got : RootFetch Nat (List R) Bytes}
    (checked : RootWitness.Completed policy encode noRoot requested stored loss got)
    (atCut : requested.ref.through = 3) (unmasked : requested.ref.lastMasking = 0) :
    let raised := { requested with ref := { requested.ref with lastMasking := 1 } }
    raised.ref.lastMasking ≤ raised.ref.through ∧
    ¬ RootWitness.Completed policy encode noRoot raised stored loss got := by
  refine ⟨show 1 ≤ requested.ref.through by omega, checked.reject_swap ?_⟩
  intro same
  have eq : requested.ref.lastMasking = 1 := congrArg RootRef.lastMasking same
  omega

theorem signed_end {b : BatchSeal (List R)}
    (same : b.signedPayload (1 : Nat) 1 = (batch6 row).signedPayload 1 1) :
    b.previousLast = 3 ∧ b.previous = (root row).chain ∧ b.last = 6 ∧ b.last ≠ 5 := by
  have eq := (batch_signature_binds_fields same).2
  subst b
  exact ⟨rfl, rfl, rfl, show 6 ≠ 5 by decide⟩

/-- Regional replacement. X-1 supplies the verified image binding
    (certificate, inventoried base and certified source cut). The new
    physical line starts at zero, even when the source had a nonzero
    keeper position. No source checkpoint is available in this cell. -/
structure ImageBinding where
  source : Nat
  lineage : Nat
  certificate : Core.Digest
  base : Core.Digest
  position : Nat
  version : Nat
  recorded : Core.Time
  closures : List (Nat × Nat × Core.Digest)
  deriving DecidableEq

/-- X-1 opens the cold byte commitment, including the particular catalog.
    Only the image projection is reconstructed from the source family. -/
structure ImportedRoot where
  image : ImageBinding
  catalog : Core.Digest
  deriving DecidableEq

inductive Birth where
  | created (child : Nat)
  | succeedsLoss (lost : Nat) (point : Log.FrameCommitment.ForkBirth) (opening : ImportedRoot)
  deriving DecidableEq

def importBasis (certified : ImageBinding) (stored : ImportedRoot) (owner through frontier : Nat)
    (time : Core.Time) (signed : Birth) : Option StreamBasis :=
  if stored.image = certified ∧ owner ≠ 0 ∧ owner ≠ stored.image.source ∧ through = 0 ∧
      frontier = stored.image.version ∧ time = stored.image.recorded ∧ 0 < frontier ∧
      signed = .succeedsLoss stored.image.source ⟨⟨owner, stored.image.source, frontier, some time⟩, none⟩ stored
  then StreamBasis.alignedAt through frontier else none

/-- A replay starting on the imported image still needs the signed
    singleton, even though its owner projection is a no-op. -/
theorem imported_identity {certified : ImageBinding} {stored : ImportedRoot} {owner through frontier : Nat}
    {time : Core.Time} {signed : Option Birth} {stream : StreamBasis}
    (hit : signed.bind (importBasis certified stored owner through frontier time) = some stream) :
    stored.image = certified ∧ through = 0 ∧ frontier = certified.version ∧ time = certified.recorded ∧
    signed = some (.succeedsLoss certified.source
      ⟨⟨owner, certified.source, certified.version, some certified.recorded⟩, none⟩ stored) := by
  cases signed with
  | none => simp at hit
  | some birth =>
    change importBasis certified stored owner through frontier time birth = some stream at hit
    unfold importBasis at hit
    split at hit
    · rename_i valid
      obtain ⟨same, _, _, rfl, rfl, rfl, _, rfl⟩ := valid
      subst certified
      exact ⟨rfl, rfl, rfl, rfl, rfl⟩
    · contradiction

def source : ImageBinding := ⟨2, 2, digest 20, digest 21, 40, 40, 0, [(3, 5, digest 9)]⟩

def installed : ImportedRoot := ⟨source, digest 30⟩

/-- Empty is an observed Logkeeper predecessor, distinct from an absent
    opening. The singleton carries the coordinates, independently of the
    certified version used to compute the expected alignment. -/
def openSingleton (predecessor : Option _root_.Logkeeper.SealPlan.Predecessor)
    (position : Nat) (header : Option FrameCoordinates) (frontier : Nat)
    (signed : Option Birth) : Option Birth :=
  if predecessor = some .empty ∧ position = 1 ∧ header.isSome ∧
      header = (StreamBasis.alignedAt 0 frontier).map StreamBasis.coordinates
  then signed else none

theorem opened_predecessor {pred pos header frontier signed birth}
    (hit : openSingleton pred pos header frontier signed = some birth) :
    pred = some .empty ∧ pos = 1 ∧ header.isSome ∧
    header = (StreamBasis.alignedAt 0 frontier).map StreamBasis.coordinates ∧ signed = some birth := by
  unfold openSingleton at hit
  split at hit
  · rename_i valid
    exact ⟨valid.1, valid.2.1, valid.2.2.1, valid.2.2.2, hit⟩
  · contradiction

/-- X-1 supplies the packet opening dictionary. A bare root publication
    or a missing genesis observation cannot supply the predecessor. -/
def birthAt (d : Core.Digest) : Option Birth :=
  if d = digest 1 then
    openSingleton (some .empty) (batch1 Record.ExampleA.row).last (coordinates d) source.version
      (some (.succeedsLoss 2 ⟨⟨1, 2, 40, some 0⟩, none⟩ installed))
  else none

theorem interrupted_import :
    let signed := birthAt (digest 1)
    openSingleton none 1 (coordinates (digest 1)) 40 signed = none ∧
    openSingleton (some .empty) 1 none 40 signed = none ∧
    openSingleton (some .empty) 1 (coordinates (digest 1)) 41 signed = none ∧
    openSingleton (some .empty) 1 (coordinates (digest 1)) 40 none = none ∧
    openSingleton (some .empty) 1 (coordinates (digest 1)) 40 signed = signed :=
  ⟨rfl, rfl, rfl, rfl, rfl⟩

open Record.ExampleA

theorem imported_start :
    let first := («prefix» Record.ExampleA.row).records.head?.bind id
    let selected := first.bind fun f => birthAt f.stored.digest
    let reopen := importBasis source installed 1 0 producer.birth.1 producer.birth.2
    selected.bind reopen = some basis ∧
    reopen (.created 1) = none ∧
    reopen (.succeedsLoss 3 ⟨⟨1, 2, 40, some 0⟩, none⟩ installed) = none ∧
    reopen (.succeedsLoss 2 ⟨⟨1, 2, 40, some 1⟩, none⟩ installed) = none ∧
    selected.bind (importBasis source { installed with image := { source with base := digest 22 } } 1 0 40 0) = none ∧
    selected.bind (importBasis source { installed with catalog := digest 31 } 1 0 40 0) = none ∧
    selected.bind (importBasis source { installed with image := { source with closures := [] } } 1 0 40 0) = none ∧
    selected.bind (importBasis { source with closures := [] } installed 1 0 40 0) = none ∧
    basis.version 1 = some 41 ∧ basis.version 2 = some 42 ∧
    basis.version 3 = some 43 ∧ basis.version 5 = some 45 ∧ basis.version 6 = some 46 :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem wrong_offset :
    let other : StreamBasis := ⟨41, by decide⟩
    pageFrames other openFrame 3 (suffix Record.ExampleA.row).records = none ∧
    pageFrames basis openFrame 3 [Record.ExampleA.row 4, none, Record.ExampleA.row 6] = none :=
  ⟨rfl, rfl⟩

private theorem same_record {p j : Nat} {f : Core.Framed Nat}
    (lo : 0 < p) (hi : p ≤ 6)
    (hit : openFrame p (history (states Record.ExampleA.row j) p) = some (basis.coordinates, f)) :
    history (states Record.ExampleA.row j) p = (states Record.ExampleA.row 15).log 1 p := by
  by_cases early : j < 15
  · rw [initial_cut _ early] at hit ⊢
    have casesP : p = 1 ∨ p = 2 ∨ p = 3 ∨ p = 4 ∨ p = 5 ∨ p = 6 := by omega
    rcases casesP with rfl | rfl | rfl | rfl | rfl | rfl
    · rfl
    · rfl
    · rfl
    all_goals
      change none = some (basis.coordinates, f) at hit
      cases hit
  · rw [stable _ (Nat.le_of_not_lt early)] <;> rfl

/-- Every slot of the interpreted example has both a historical page
    opening and exactly one covering packet from the same execution.
    The prefix is not an input to the live decoder. Register selection
    and independent custody are separate from this statement. -/
theorem interpreted_coverage (p : Nat) (lo : 0 < p) (hi : p ≤ 6) :
    let r := Record.ExampleA.row
    ∃ (b : BatchSeal (List (Option (Core.Framed Nat)))) (j : Nat) (f : Core.Framed Nat),
      PacketRun.Holds (packets r) p b ∧
      (∀ c, PacketRun.Holds (packets r) p c → b = c) ∧
      b.last ∈ (states r 15).facts.map Fact.pos ∧
      j ≤ 15 ∧ f.pos = p ∧ openFrame p (history (states r j) p) = some (basis.coordinates, f) ∧
      b.plainRoot[p - b.previousLast - 1]? = some (history (states r j) p) ∧
      (p ≤ 3 → ¬ SegmentOpenable (states r 15) 1 p) ∧
      (3 < p → SegmentOpenable (states r 15) 1 p) := by
  intro r
  obtain ⟨b, held, unique⟩ := (packet_run r).cover lo hi
  obtain ⟨j, time, f, _, pos, hdr, _⟩ := (interpreted Nat).1.opened_at inj lo hi
  refine ⟨b, j, f, held, unique, ?_, time, pos, hdr, ?_, trimmed r, fun later => survives r later hi⟩
  · rw [(recorded_packets r).2.1]
    exact List.mem_map.mpr ⟨b, held.1, rfl⟩
  · exact (packet_record r held).trans (congrArg some (same_record lo hi hdr).symm)

end
end HistoryA
end RTDB.System.Multi
