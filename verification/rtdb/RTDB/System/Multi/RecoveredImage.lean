import RTDB.Log.MaskingPage
import RTDB.Log.RootStore
import RTDB.Read.CutView
import RTDB.System.Execution.RecordedHistory
import RTDB.Erase.Ledger
import RTDB.Log.Contract
import RTDB.System.Multi.HistoryA
import RTDB.System.Multi.Record
import RTDB.Repr.Catalog
import RTDB.Query.TypedRange

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredImage

open _root_.Logkeeper.Ideal _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootFetch RootPolicy RootRef RootWitness)
open RTDB.Core.Resolve
open RTDB.Repr.Catalog

/- One table projection. A pin keeps the predecessor's actual summary set and
   file lifetimes. A physical successor changes how it is read, never this cut. -/
structure Pin where
  child : Nat
  cap : Nat
  held : Cold.Head
  deriving DecidableEq

/-- The family head assigns one effect to each issuer position. A boundary
    carries the complete original bytes even though a resolution names the pair. -/
structure Closure where
  issuer : Nat
  position : Nat
  admitted : Core.Time
  deadline : Core.Time
  inflight : Nat
  units : List Core.Digest
  deriving DecidableEq

/-- Authenticated erase entries and the observed committed prefix of each ledger.
    Entries above the mark can already exist in storage. -/
structure Resolution where
  member : Nat
  version : Nat
  resolves : List (Nat × Nat)

structure Ledger where
  marked : Nat → Option Nat
  entries : List Resolution

def pays (db through : Nat) (ledger : Ledger) (debt : Closure) (entry : Resolution) : Bool :=
  entry.member == db && Decidable.decide (entry.version ≤ through) &&
    (ledger.marked db).any (fun mark => Decidable.decide (entry.version ≤ mark)) &&
    entry.resolves.contains (debt.issuer, debt.position)

def outstanding (db through : Nat) (ledger : Ledger) (birth : List Closure) :=
  birth.filter fun debt => !(ledger.entries.any (pays db through ledger debt))

theorem discharge {db through : Nat} {ledger : Ledger} {debt : Closure} {birth : List Closure}
    (owed : debt ∈ birth) :
    debt ∉ outstanding db through ledger birth ↔
      ∃ e ∈ ledger.entries, e.member = db ∧ e.version ≤ through ∧
        (∃ mark, ledger.marked db = some mark ∧ e.version ≤ mark) ∧
        (debt.issuer, debt.position) ∈ e.resolves := by
  have removed : debt ∉ outstanding db through ledger birth ↔
      ledger.entries.any (pays db through ledger debt) = true := by
    cases found : ledger.entries.any (pays db through ledger debt) <;>
      simp [outstanding, owed, found]
  rw [removed, List.any_eq_true]
  cases h : ledger.marked db <;> simp [pays, h, Option.any, and_assoc]

/-- The value at one (issuer, position) in LineageErasures.resolved.
Only marked local entries contribute. The version bound belongs to
the subsequent read, so this index works for older cuts too. -/
def firstResolution (db : Nat) (ledger : Ledger) (d : Closure) : List Resolution → Option Nat
  | [] => none
  | e :: es =>
    let rest := firstResolution db ledger d es
    if pays db e.version ledger d e then some (min e.version (rest.getD e.version))
    else rest

theorem resolved_by (db through : Nat) (ledger : Ledger) (d : Closure) (es : List Resolution) :
    (firstResolution db ledger d es).any (fun v => decide (v ≤ through)) =
      es.any (pays db through ledger d) := by
  induction es with
  | nil => rfl
  | cons e es ih =>
    have atCut : pays db through ledger d e =
        (pays db e.version ledger d e && decide (e.version ≤ through)) := by
      by_cases h : e.version ≤ through <;> simp [pays, h]
    rw [List.any_cons, ← ih, atCut, firstResolution]
    cases hit : pays db e.version ledger d e with
    | false => simp
    | true =>
      cases rest : firstResolution db ledger d es with
      | none => simp [Option.any]
      | some v =>
        apply Bool.eq_iff_iff.mpr
        simp [Option.any]
        <;> omega

/-- The current-capture gate asks only whether a key is missing.
For a historical boundary this shortcut would be wrong. The mark
bounds the local entries independently of the queue being tested. -/
theorem has_unresolved_iff (db through : Nat) (ledger : Ledger) (birth : List Closure)
    (current : ∀ mark, ledger.marked db = some mark → mark ≤ through) :
    birth.any (fun d => (firstResolution db ledger d ledger.entries).isNone) = true ↔
      outstanding db through ledger birth ≠ [] := by
  have present (d : Closure) :
      (firstResolution db ledger d ledger.entries).isNone =
        !(ledger.entries.any (pays db through ledger d)) := by
    cases index : firstResolution db ledger d ledger.entries with
    | none => rw [← resolved_by, index] <;> rfl
    | some v =>
      have hit := resolved_by db v ledger d ledger.entries
      rw [index] at hit
      have paid : ledger.entries.any (pays db v ledger d) = true := by
        simpa [Option.any] using hit.symm
      obtain ⟨e, member, valid⟩ := List.any_eq_true.mp paid
      have found : ledger.entries.any (pays db through ledger d) = true := by
        refine List.any_eq_true.mpr ⟨e, member, ?_⟩
        cases mark : ledger.marked db with
        | none => simp [pays, mark, Option.any] at valid
        | some m =>
          simp only [pays, mark, Option.any_some, Bool.and_eq_true, decide_eq_true_eq,
            and_assoc] at valid ⊢
          exact ⟨valid.1, Nat.le_trans valid.2.2.1 (current m mark), valid.2.2⟩
      rw [found] <;> rfl
  simp only [present, outstanding, List.any_eq_true]
  constructor
  · rintro ⟨d, member, keep⟩ empty
    have held : d ∈ birth.filter (fun x => !(ledger.entries.any (pays db through ledger x))) :=
      List.mem_filter.mpr ⟨member, keep⟩
    rw [empty] at held
    cases held
  · intro nonempty
    apply Classical.byContradiction
    intro absent
    apply nonempty
    apply List.filter_eq_nil_iff.mpr
    exact fun d member keep => absent ⟨d, member, keep⟩

/-- A changed member, mark, or recovery bound need not invalidate a
summary. The exact test only quantifies over original obligations,
including those no longer present in the compacted image. -/
theorem outstanding_restart_iff (db early child through : Nat)
    (old fresh : Ledger) (birth : List Closure) :
    outstanding child through fresh (outstanding db early old birth) =
      outstanding child through fresh birth ↔
    ∀ d ∈ birth, old.entries.any (pays db early old d) = true →
      fresh.entries.any (pays child through fresh d) = true := by
  unfold outstanding
  rw [Logkeeper.Catalog.Factors.refilter_iff]
  constructor
  · intro h d member paid
    have keep := h d member
    cases late : fresh.entries.any (pays child through fresh d) <;> simp [paid, late] at keep ⊢
  · intro h d member
    have cover := h d member
    cases first : old.entries.any (pays db early old d) with
    | false => simp
    | true => simp [cover first]

theorem paid_once (db through : Nat) (ledger : Ledger) (birth : List Closure) :
    outstanding db through ledger (outstanding db through ledger birth) =
      outstanding db through ledger birth := by
  simp [outstanding, List.filter_filter]

structure Material where
  catalog : Cold.Head
  pins : List Pin
  owed : List Closure
  deriving DecidableEq

inductive Command where
  | catalog (record : Repr.Catalog.Record)
  | offload (winner : Cold.Replacement)
  | pin (child cap : Nat)
  | release (child : Nat)
  | unchanged

structure Change where
  version : Nat
  command : Command

def change (db table : Nat) (m : Material) (c : Change) : Option Material :=
  match c.command with
  | .catalog record =>
    let (hot, verdict) := Repr.Catalog.step m.catalog.hot c.version record
    if verdict = .applied then some { m with catalog := { m.catalog with hot } } else none
  | .offload r =>
    (Cold.replayCold db table m.catalog c.version r).map fun h => { m with catalog := h }
  | .pin child cap =>
    if cap ≤ c.version ∧ child ∉ m.pins.map Pin.child then
      some { m with pins := ⟨child, cap, m.catalog⟩ :: m.pins }
    else none
  | .release child => some { m with pins := m.pins.filter fun p => p.child != child }
  | .unchanged => some m

/-- An applied publication changes the hot catalog and nothing else of the material. -/
theorem change_publication {db table v : Nat} {m : Material} {p : Repr.Catalog.Publication}
    (applied : Repr.Catalog.decide m.catalog.hot v p = .applied) :
    change db table m ⟨v, .catalog (.publication p)⟩ =
      some { m with catalog := { m.catalog with
        hot := Repr.Catalog.applyPublication m.catalog.hot v p } } := by
  have ran : Repr.Catalog.step m.catalog.hot v (.publication p) =
      (Repr.Catalog.applyPublication m.catalog.hot v p, .applied) :=
    Prod.ext ((Repr.Catalog.publish_spec _ _ _).trans (ite_eq_left applied))
      ((Repr.Catalog.publish_fn_sound _ _ _).trans applied)
  simp only [change, ran, ↓reduceIte]

variable {W B D X V A : Type} {H : ChainHash D B} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X}

/-- The selected cut determines the occurrences independently of the response. -/
def historySlots (s : Sys Nat W B X) (after target : Nat) : List (B × Nat) :=
  (List.range' (after + 1) (target - after)).map (fun p => (history s p, p))

/-- Physical deliveries before decoding. Each page has its own chain walk.
The final checkpoint may extend beyond the requested end. An empty
response can finish a read but cannot advance a continuation. -/
inductive ReadPages (H : ChainHash D B) (d0 : D) (states : Nat → Sys Nat W B X) :
    Nat → Nat → Nat → List B → Nat → Prop where
  | last {j : Nat} (page : Log.Logkeeper.VerifiedPage H d0 (states j)) :
      ReadPages H d0 states j j page.after page.records page.checkpoint.through
  | more {i j k : Nat} (page : Log.Logkeeper.VerifiedPage H d0 (states i))
      {rest : List B} {limit : Nat} (ordered : i ≤ j) (progress : 0 < page.records.length)
      (next : ReadPages H d0 states j k (page.after + page.records.length) rest limit) :
      ReadPages H d0 states i k page.after (page.records ++ rest) limit

variable {first last after limit : Nat} {bytes : List B}

theorem ReadPages.available (pages : ReadPages H d0 states first last after bytes limit) :
    after + bytes.length ≤ limit := by
  induction pages with
  | last page => exact page.available
  | more page _ _ _ ih => simpa only [List.length_append, Nat.add_assoc] using ih

theorem ReadPages.ordered (pages : ReadPages H d0 states first last after bytes limit) :
    first ≤ last := by
  induction pages with
  | last => exact Nat.le_refl _
  | more _ le _ _ ih => exact Nat.le_trans le ih

/-- A page observed earlier remains evidence up to the durable point
of a declared loss. No assumption of identical keeper snapshots. -/
theorem page_at_cut (line : Log.Logkeeper.Timeline H d0 key states)
    (inj : ChainInjective H) {i t : Nat} (page : Log.Logkeeper.VerifiedPage H d0 (states i))
    (later : i ≤ t)
    (keep : ∀ S L, (states t).lost S = some L → page.after + page.records.length ≤ L.through) :
    ∀ n (h : n < page.records.length), history (states t) (page.after + n + 1) = page.records[n] := by
  have reached := (line.prefixAt i).rooted.syncTrace.reachable
  have retained : page.checkpoint.evidence.Retained (states t) (page.after + page.records.length) := by
    cases page.checkpoint.evidence with
    | committed S _ => exact keep S
    | sealed => trivial
  have same := page.verified.installed.successor inj reached (line.interval later).steps page.available retained
  intro n h
  exact (same (page.after + n + 1) (Nat.succ_pos _) (by omega)).trans
    (Log.Logkeeper.page_record_committed inj reached page n h).1

/-- Locate a physical occurrence in the historical pages that built the
checkpoint. Equal bodies on either side of a page boundary stay distinct. -/
theorem journal_member {line : Log.Logkeeper.Timeline H d0 key states}
    {basis : StreamBasis} {openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V)}
    {decode : Nat → Core.Framed V → Option (List (Retained.Event A))}
    {orders : Retained.Orders A} {i cut t p : Nat} {es group : List (Retained.Event A)}
    {frame : Core.Framed V} {tx : Retained.Tx A}
    (run : JournalPrefix line basis openFrame decode orders i cut es)
    (inj : ChainInjective H) (later : i ≤ t)
    (keep : ∀ S L, (states t).lost S = some L → cut ≤ L.through)
    (positive : 0 < p) (covered : p ≤ cut)
    (opened : openSlot basis openFrame (history (states t) p, p) = some frame)
    (lowered : streamEvents basis decode frame = some group)
    (inside : Retained.Event.tx tx ∈ group) : Retained.Event.tx tx ∈ es := by
  induction run with
  | empty => omega
  | @extend i j xs page prior le frames groups read decoded legal ih =>
    apply List.mem_append.mpr
    by_cases earlier : p ≤ page.after
    · exact .inl (ih (Nat.le_trans le later) (fun S L lost =>
        Nat.le_trans (Nat.le_add_right _ _) (keep S L lost)) earlier)
    right
    let offset := p - (page.after + 1)
    have bound : offset < page.records.length := by unfold offset; omega
    have pos : page.after + offset + 1 = p := by unfold offset; omega
    have actual := page_at_cut line inj page later keep offset bound
    rw [pos] at actual
    have occurrence : (history (states t) p, p) ∈ page.records.zipIdx (page.after + 1) := by
      refine List.mem_iff_getElem.mpr ⟨offset, by simpa using bound, ?_⟩
      rw [List.getElem_zipIdx]
      exact Prod.ext actual.symm (by omega)
    unfold pageFrames at read
    have seen := mapped_member (openSlot basis openFrame) read occurrence opened
    exact List.mem_flatten.mpr ⟨group, mapped_member (streamEvents basis decode) decoded seen lowered, inside⟩

theorem ReadPages.occurrences (pages : ReadPages H d0 states first last after bytes limit)
    (line : Log.Logkeeper.Timeline H d0 key states) (inj : ChainInjective H)
    {t target : Nat} (later : last ≤ t) (terminal : after + bytes.length = target)
    (keep : ∀ S L, (states t).lost S = some L → target ≤ L.through) :
    bytes.zipIdx (after + 1) = historySlots (states t) after target := by
  apply Logkeeper.Catalog.Factors.coverage_zip (history (states t)) after target bytes terminal
  subst target
  revert later keep
  induction pages with
  | last page => exact page_at_cut line inj page
  | more page le _ next ih =>
    intro later keep
    rw [List.length_append, ← Nat.add_assoc] at keep
    apply Logkeeper.Catalog.Factors.coverage_join (history (states t)) page.after page.records
    · apply page_at_cut line inj page (Nat.le_trans le (Nat.le_trans next.ordered later))
      intro S L lost
      exact Nat.le_trans (Nat.le_add_right _ _) (keep S L lost)
    · exact ih later keep

/-- Two physical deliveries under the imported checkpoint. Neither delivery
alone opens the selected interval. -/
theorem resumedA (row : Nat → B) {u : Nat} (later : 15 ≤ u) :
    ReadPages HistoryA.hash [] (HistoryA.states row) 15 u 3 [row 4, row 5, row 6] 6 := by
  let page := HistoryA.suffix row
  let first : Log.Logkeeper.VerifiedPage HistoryA.hash [] (HistoryA.states row 15) :=
    { page with records := [row 4], available := by change 3 + 1 ≤ 6; decide
                proofAt := by
                  intro i hi
                  change i < 1 at hi
                  obtain rfl : i = 0 := by omega
                  exact page.proofAt 0 (by change 0 < 3; decide)
                kept := fun _ _ => trivial }
  let rest : Log.Logkeeper.VerifiedPage HistoryA.hash [] (HistoryA.states row u) :=
    { checkpoint := page.checkpoint
      verified := by rw [HistoryA.stable row later]; exact page.verified
      after := 4
      records := [row 5, row 6]
      available := Nat.le_refl _
      proofAt := by
        intro i hi
        change i < 2 at hi
        have choices : i = 0 ∨ i = 1 := by omega
        rcases choices with rfl | rfl
        · exact page.proofAt 1 (by change 1 < 3; decide)
        · exact page.proofAt 2 (by change 2 < 3; decide)
      kept := fun _ _ => trivial }
  exact .more (j := u) (rest := [row 5, row 6]) first later (Nat.zero_lt_succ _) (.last rest)

/-- The other reader also has a genuine split delivery. Its middle
body cannot be spliced into this history, even with the right count,
endpoints and an identical projection onto the repeated body. -/
theorem resumed_sources :
    let row := fun p : Nat => if p = 5 then 8 else 7
    let other := fun p : Nat => if p = 5 then 9 else 7
    ReadPages HistoryA.hash [] (HistoryA.states row) 15 22 3 [7, 8, 7] 6 ∧
    ReadPages HistoryA.hash [] (HistoryA.states other) 15 22 3 [7, 9, 7] 6 ∧
    historySlots (HistoryA.states row 22) 3 6 = [(7, 4), (8, 5), (7, 6)] ∧
    ¬ ∃ i j limit, j ≤ 22 ∧
      ReadPages HistoryA.hash [] (HistoryA.states row) i j 3 [7, 9, 7] limit := by
  intro row other
  have split := resumedA row (u := 22) (by decide)
  have keep : ∀ S L, (HistoryA.states row 22).lost S = some L → 6 ≤ L.through := by
    intro S L lost
    cases lost
  have slots := split.occurrences (HistoryA.line row) HistoryA.inj
    (t := 22) (target := 6) (Nat.le_refl _) rfl keep
  refine ⟨split, resumedA other (u := 22) (by decide), slots.symm, ?_⟩
  rintro ⟨i, j, limit, le, pages⟩
  have swapped := pages.occurrences (HistoryA.line row) HistoryA.inj
    (t := 22) (target := 6) le rfl keep
  have bad : ([(7, 4), (8, 5), (7, 6)] : List (Nat × Nat)) =
      [(7, 4), (9, 5), (7, 6)] := slots.trans swapped.symm
  exact (by decide : ([(7, 4), (8, 5), (7, 6)] : List (Nat × Nat)) ≠
    [(7, 4), (9, 5), (7, 6)]) bad

/-- Each slot is backed by its own proof walk. Opening the ordered interval
can still fail, including when a single middle record has no opening. -/
theorem covered_frames (line : Log.Logkeeper.Timeline H d0 key states)
    (inj : ChainInjective H) {j : Nat} (page : Log.Logkeeper.VerifiedPage H d0 (states j))
    (target : Nat) (terminal : page.after + page.records.length = target)
    (basis : StreamBasis) (openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V)) :
    pageFrames basis openFrame page.after page.records =
      (historySlots (states j) page.after target).mapM (openSlot basis openFrame) := by
  unfold pageFrames
  apply congrArg (fun slots : List (B × Nat) => slots.mapM (openSlot basis openFrame))
  apply Logkeeper.Catalog.Factors.coverage_zip (history (states j)) page.after target page.records terminal
  exact fun i hi => (Log.Logkeeper.page_record_committed inj
    (line.prefixAt j).rooted.syncTrace.reachable page i hi).1

structure Source (B V A : Type) where
  db : Nat
  table : Nat
  birth : Material
  ledger : Ledger
  basis : StreamBasis
  openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V)
  codec : Multi.Record.Codec V A Command
  producer : Multi.Record.Producer V A

abbrev Chunk (V A : Type) := List (Multi.Record.Item V A Command)

def events (xs : List (Chunk V A)) := (xs.flatten.map Multi.Record.Item.events).flatten

def applyChunk (db table : Nat) (ledger : Ledger) (prior : Option Material) (chunk : Chunk V A) :=
  chunk.foldl (fun m item => do
    let next ← change db table (← m) ⟨item.version, item.command.getD .unchanged⟩
    return { next with owed := outstanding db item.version ledger next.owed }) prior

def advance (src : Source B V A) := applyChunk (V := V) (A := A) src.db src.table src.ledger

def materialize (src : Source B V A) (xs : List (Chunk V A)) :=
  xs.foldl (advance src) (some src.birth)

/-- Only the historical derivation consults producer inputs. Each decoded item
    carries the operations selected at that predecessor and its control effect. -/
inductive Page (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A)
    (xs : List (Chunk V A)) (i : Nat) : Nat → Nat → Nat → Chunk V A → Prop where
  | checked {j : Nat} (page : Log.Logkeeper.VerifiedPage H d0 (states j)) (later : i ≤ j)
      {frames : List (Core.Framed V)} {items : Chunk V A}
      (read : pageFrames src.basis src.openFrame page.after page.records = some frames)
      (decoded : frames.mapM (src.codec.read src.basis) = some items)
      (legal : Multi.Record.Valid src.producer (Retained.project (events xs)) items) :
      Page line src xs i page.after j (page.after + page.records.length) items

inductive Run (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A) :
    Nat → Nat → List (Chunk V A) → Prop where
  | birth : Run line src 0 0 []
  | next {i n j k : Nat} {xs : List (Chunk V A)} {chunk : Chunk V A} (prior : Run line src i n xs)
      (page : Page line src xs i n j k chunk) : Run line src j k (xs ++ [chunk])

section General

variable {line : Log.Logkeeper.Timeline H d0 key states} {src : Source B V A}
  {i n : Nat} {xs : List (Chunk V A)}

theorem Run.journal (run : Run line src i n xs) :
    JournalPrefix line src.basis src.openFrame src.codec.events src.producer.orders i n (events xs) := by
  induction run with
  | birth => exact .empty
  | next prior page ih =>
    cases page with
    | checked response later read decoded legal =>
      simpa [events, List.flatten_append] using JournalPrefix.extend response ih later read
        (Multi.Record.decoded decoded) legal.serialized

theorem opened_length {α β : Type} (f : α → Option β) {us : List α} {vs : List β}
    (read : us.mapM f = some vs) : vs.length = us.length := by
  induction us generalizing vs with
  | nil => simp at read; subst vs; rfl
  | cons a rest ih =>
    cases h : f a with
    | none => simp [List.mapM_cons, h] at read
    | some b =>
      cases more : rest.mapM f with
      | none => simp [List.mapM_cons, h, more] at read
      | some bs =>
        simp [List.mapM_cons, h, more] at read
        subst vs
        simp only [List.length_cons, ih more]

/-- Each successful page preserves physical ordinals through both decoders.
    No later Hot observation is needed to count an already installed prefix. -/
theorem Run.slot_count (run : Run line src i n xs) : xs.flatten.length = n := by
  induction run with
  | birth => rfl
  | next prior page ih =>
    cases page with
    | checked response later read decoded legal =>
      unfold pageFrames at read
      simp [List.flatten_append, ih, opened_length _ decoded, opened_length _ read]

theorem Run.valid (run : Run line src i n xs) :
    Multi.Record.Valid src.producer (Retained.project []) xs.flatten := by
  induction run with
  | birth => trivial
  | next prior page ih =>
    cases page with
    | checked response later read decoded legal =>
      simp only [List.flatten_append, List.flatten_cons, List.flatten_nil, List.append_nil]
      apply (Multi.Record.valid_append _ _ _ _).mpr
      exact ⟨ih, legal⟩

structure Image (A : Type) where
  material : Material
  receipts : Retained.State A

/-- The request denotes its collision-free comparison commitment under X-1.
    Equality and intent inspection are the only operations used by retry.
    Neither the original sample nor the writer's last grant is stored. -/
structure Kept (A : Type) where
  fingerprint : Retained.Request
  decision : Retained.Decision A
  units : List Core.Digest
  deriving DecidableEq

structure Entry (A : Type) where
  pos : Core.Pos
  time : Core.Time
  body : Option (Kept A)
  deriving DecidableEq

def keep (row : Retained.Row A) : Entry A :=
  ⟨row.pos, row.time, row.body.map fun tx => ⟨tx.request, tx.decision, tx.units⟩⟩

structure Directory (A : Type) where
  floor : Option Core.Time
  lookup : Retained.Slot → Option (Entry A)

def directory (s : Retained.State A) : Directory A :=
  ⟨s.floor, fun k => (s.rows k).map keep⟩

/-- An annotation for the simulation relation only. The operational path below
    uses the empty annotation even when old frames are permanently gone. -/
def annotate (d : Directory A) (past : Retained.State A) : Retained.State A :=
  ⟨d.floor, fun k => (d.lookup k).map fun row =>
    ⟨row.pos, row.time, row.body.map fun body =>
      ⟨body.fingerprint, row.pos, row.time, body.decision, body.units,
        (((past.rows k).bind Retained.Row.body).map Retained.Tx.admittedAt).getD 0⟩⟩,
    past.lastTx⟩

def Directory.observe (d : Directory A) :=
  Retained.observe (annotate d (Retained.project []))

def Directory.step (d : Directory A) (e : Retained.Event A) :=
  directory (Retained.step (annotate d (Retained.project [])) e)

def Coherent (s : Retained.State A) : Prop :=
  ∀ (k : Retained.Slot) (row : Retained.Row A) (tx : Retained.Tx A),
    s.rows k = some row → row.body = some tx → tx.pos = row.pos ∧ tx.time = row.time

private theorem kept_body {tx : Retained.Tx A} {body : Option (Retained.Tx A)}
    {pred : Retained.Tx A → Bool} (h : body.filter pred = some tx) : body = some tx := by
  cases body with
  | none => cases h
  | some t =>
    cases hit : pred t with
    | false => simp [Option.filter, hit] at h
    | true => simpa [Option.filter, hit] using h

theorem coherent_step {r : Retained.State A} (h : Coherent r) (e : Retained.Event A) :
    Coherent (Retained.step r e) := by
  intro k row tx found body
  cases e with
  | floor => exact h k row tx found body
  | tx grant =>
    simp only [Retained.step] at found
    split at found
    · dsimp only at found
      split at found
      · cases found
        cases body
        exact ⟨rfl, rfl⟩
      · exact h k row tx found body
    · exact h k row tx found body
  | erase _ | restore _ _ =>
    simp only [Retained.step, Retained.redact] at found
    cases present : r.rows k with
    | none => simp [present] at found
    | some prior =>
      rw [present] at found
      cases found
      exact h k prior tx present (kept_body body)

theorem coherent (es : List (Retained.Event A)) : Coherent (Retained.project es) := by
  suffices ∀ r : Retained.State A, Coherent r → Coherent (es.foldl Retained.step r) from
    this (Retained.project []) (by intro k row tx h; cases h)
  induction es with
  | nil => exact fun _ h => h
  | cons e es ih => exact fun _ h => ih _ (coherent_step h e)

/-- A surviving body came from the initial row or an actual grant.
Restore and erasure can only remove its body, never synthesize one. -/
private theorem body_origin (s : Retained.State A) (es : List (Retained.Event A))
    (k : Retained.Slot) (row : Retained.Row A) (tx : Retained.Tx A)
    (found : (es.foldl Retained.step s).rows k = some row) (body : row.body = some tx) :
    Retained.Event.tx tx ∈ es ∨ ∃ prior, s.rows k = some prior ∧ prior.body = some tx := by
  induction es generalizing s with
  | nil => exact .inr ⟨row, found, body⟩
  | cons e es ih =>
    rcases ih (Retained.step s e) found with later | ⟨before, atStep, intact⟩
    · exact .inl (List.mem_cons_of_mem _ later)
    cases e with
    | floor => exact .inr ⟨before, atStep, intact⟩
    | tx grant =>
      simp only [Retained.step] at atStep
      split at atStep
      · dsimp only at atStep
        split at atStep
        · cases atStep
          cases intact
          exact .inl (List.mem_cons_self ..)
        · exact .inr ⟨before, atStep, intact⟩
      · exact .inr ⟨before, atStep, intact⟩
    | erase _ | restore _ _ =>
      simp only [Retained.step, Retained.redact] at atStep
      cases present : s.rows k with
      | none => simp [present] at atStep
      | some prior =>
        rw [present] at atStep
        cases atStep
        exact .inr ⟨prior, rfl, kept_body intact⟩

/-- No expected commit position or successful first send is an input.
Trace an actual answer back through the ordered history of the opening. -/
theorem retry_origin (es : List (Retained.Event A)) (request : Retained.Request)
    (duration : Nat) (available caughtUp : Bool) {pos : Core.Pos} {decision : Retained.Decision A}
    (hit : Retained.observe (Retained.project es) (.retry request) duration available caughtUp =
      .original pos decision) :
    ∃ tx, Retained.Event.tx tx ∈ es ∧ tx.request = request ∧ tx.pos = pos ∧ tx.decision = decision := by
  simp only [Retained.observe, Retained.Query.slot] at hit
  cases caughtUp <;> cases expired : Retained.reached (Retained.project es).floor request.slot.horizon <;>
    cases available <;> simp [expired] at hit
  cases found : (Retained.project es).rows request.slot with
  | none => simp [found] at hit
  | some row =>
    rw [found] at hit
    dsimp only at hit
    cases elapsed : Retained.lapsed (Retained.project es).floor request.slot row.time duration <;>
      simp [elapsed] at hit
    cases body : row.body with
    | none => simp [body] at hit
    | some tx =>
      simp only [body, Retained.compareBody] at hit
      split at hit
      · rename_i same
        cases hit
        rcases body_origin (Retained.project []) es _ row tx found body with member | ⟨_, absent, _⟩
        · exact ⟨tx, member, same.symm, rfl, rfl⟩
        · cases absent
      · contradiction

theorem annotate_rows (r past : Retained.State A) (h : Coherent r) (k : Retained.Slot) :
    (annotate (directory r) past).rows k =
      (r.rows k).map (fun row => { row with body := row.body.map fun tx =>
        { tx with admittedAt := (((past.rows k).bind Retained.Row.body).map Retained.Tx.admittedAt).getD 0 } }) := by
  simp only [annotate, directory]
  cases found : r.rows k with
  | none => rfl
  | some row =>
    cases body : row.body with
    | none => simp [keep, body]
    | some tx =>
      obtain ⟨pos, time⟩ := h k row tx found body
      simp [keep, body, pos, time]

theorem observe_directory (r : Retained.State A) (h : Coherent r)
    (q : Retained.Query) (duration : Nat) (available caughtUp : Bool) :
    (directory r).observe q duration available caughtUp =
      Retained.observe r q duration available caughtUp := by
  unfold Directory.observe Retained.observe
  rw [annotate_rows _ _ h]
  cases found : r.rows q.slot with
  | none => rfl
  | some row =>
    cases body : row.body with
    | none => simp [body, annotate, directory]
    | some tx => cases q <;> simp [body, annotate, directory, Retained.compareBody]

/-- The order guard needs only the floor and row presence. Even a row
    whose body was removed by rollback occupies its original slot. -/
theorem directory_admissible (r : Retained.State A) (k : Retained.Slot) :
    Retained.admissible (annotate (directory r) (Retained.project [])) k ↔
      Retained.admissible r k := by
  unfold Retained.admissible
  simp only [annotate, directory]
  cases r.rows k <;> rfl

theorem directory_step (r : Retained.State A) (h : Coherent r) (e : Retained.Event A) :
    (directory r).step e = directory (Retained.step r e) := by
  let base := annotate (directory r) (Retained.project [])
  have rows := annotate_rows r (Retained.project []) h
  have admissible (k : Retained.Slot) : Retained.admissible base k ↔ Retained.admissible r k :=
    directory_admissible r k
  change directory (Retained.step base e) = _
  cases e with
  | tx grant =>
    simp only [Retained.step, admissible]
    split
    · unfold directory
      congr 1
      funext k
      dsimp only
      split
      · rfl
      · unfold base
        rw [rows]
        cases r.rows k with
        | none => rfl
        | some row => cases body : row.body <;> simp [keep, body]
    · unfold directory
      congr 1
      funext k
      unfold base
      rw [rows]
      cases r.rows k with
      | none => rfl
      | some row => cases body : row.body <;> simp [keep, body]
  | floor _ | erase _ | restore _ _ =>
    simp only [Retained.step, Retained.redact, directory]
    congr 1
    funext k
    unfold base
    rw [rows]
    cases r.rows k with
    | none => rfl
    | some row =>
      cases body : row.body <;> simp [keep, body, Option.filter] <;> split <;> rfl

/-- Use the same ordering guard as the journal. This is slot admission,
    not authority to submit a turn or evidence of writer clock order. -/
def Directory.permits (d : Directory A) (e : Retained.Event A) : Prop :=
  orderedOk (annotate d (Retained.project [])) e

instance (d : Directory A) (e : Retained.Event A) : Decidable (d.permits e) := by
  unfold Directory.permits
  infer_instance

theorem directory_permits (r : Retained.State A) (e : Retained.Event A) :
    (directory r).permits e ↔ orderedOk r e := by
  cases e with
  | tx tx => exact directory_admissible r tx.request.slot
  | erase _ | restore _ _ | floor _ => exact Iff.rfl

/-- Unlike a total fold, the empty probe distinguishes rejection from an
    admitted event that leaves the directory unchanged. Availability and
    catch-up are inputs to the final read, independent of slot admission. -/
theorem directory_future (r : Retained.State A) (h : Coherent r)
    (duration : Nat) (available caughtUp : Bool) :
    Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step)
        (fun d q => some (d.observe q duration available caughtUp)) (some (directory r)) =
      Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep orderedOk Retained.step)
        (fun s q => some (Retained.observe s q duration available caughtUp)) (some r) := by
  exact Logkeeper.Catalog.Factors.future_guarded orderedOk Retained.step Directory.permits
    Directory.step directory Coherent
    (fun s q => some (Retained.observe s q duration available caughtUp))
    (fun d q => some (d.observe q duration available caughtUp))
    (fun s _ => directory_permits s)
    (fun s hs e _ => ⟨coherent_step hs e, directory_step s hs e⟩)
    (fun s hs q => congrArg some (observe_directory s hs q duration available caughtUp)) r h

/-- Reopen at a legal cut and run the actual directory guard. The next
reader takes its own retention, availability and catch-up observations.
No successful directory run or coherence at the next cut is supplied. -/
theorem directory_realization (r : Retained.State A) (h : Coherent r)
    (es : List (Retained.Event A)) (legal : orderedEvents r es) :
    es.foldlM (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step) (directory r) =
      some (directory (es.foldl Retained.step r)) ∧
    ∀ duration available caughtUp,
      Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step)
        (fun d q => some (d.observe q duration available caughtUp))
        (some (directory (es.foldl Retained.step r))) =
      Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep orderedOk Retained.step)
        (fun s q => some (Retained.observe s q duration available caughtUp))
        (some (es.foldl Retained.step r)) := by
  obtain ⟨preserved, reached⟩ := Logkeeper.Catalog.Factors.guarded_realization
    orderedOk Retained.step Directory.permits Directory.step directory Coherent
    (fun s _ => directory_permits s)
    (fun s hs e _ => ⟨coherent_step hs e, directory_step s hs e⟩) r h es legal
  exact ⟨reached, directory_future _ preserved⟩
/-- The caught-up, readable retry probe recovers precisely the slot
guard. Neither absence of a reply nor absence of a body is a miss. -/
theorem permits_iff_miss (d : Directory A) (tx : Retained.Tx A) (duration : Nat) :
    d.permits (.tx tx) ↔ d.observe (.retry tx.request) duration true true = .miss := by
  let r := annotate d (Retained.project [])
  change Retained.admissible r tx.request.slot ↔
    Retained.observe r (.retry tx.request) duration true true = .miss
  refine ⟨?_, Retained.miss_vacant r tx.request duration⟩
  rintro ⟨live, empty⟩
  cases found : r.rows tx.request.slot <;>
    simp [Retained.observe, Retained.Query.slot, live, found] at empty ⊢

private theorem slot_after (r : Retained.State A) (e : Retained.Event A)
    (enabled : orderedOk r e) (k : Retained.Slot) :
    Retained.admissible (Retained.step r e) k ↔ Retained.admissible r k ∧
      match e with
      | .tx tx => k ≠ tx.request.slot
      | .floor t => Retained.reached (some t) k.horizon = false
      | _ => True := by
  cases e with
  | tx tx =>
    change Retained.admissible r tx.request.slot at enabled
    by_cases same : k = tx.request.slot <;>
      simp only [Retained.step, ite_eq_left enabled] <;> simp [Retained.admissible, same]
  | erase _ | restore _ _ =>
    cases row : r.rows k <;> simp [Retained.step, Retained.admissible, Retained.redact, row]
  | floor t =>
    cases lo : r.floor <;> cases deadline : k.horizon <;>
      simp [Retained.step, Retained.admissible, Retained.reached, lo, deadline,
        Int.not_le, Int.max_lt, and_assoc, and_comm]

/-- Work backwards through every admitted event, including floors and
redactions. A missing body alone could never establish this exclusion. -/
private theorem vacant_excludes (s : Retained.State A) (es : List (Retained.Event A))
    (legal : orderedEvents s es) (k : Retained.Slot)
    (empty : Retained.admissible (es.foldl Retained.step s) k) :
    Retained.admissible s k ∧ ∀ tx, Retained.Event.tx tx ∈ es → k ≠ tx.request.slot := by
  induction es generalizing s with
  | nil => exact ⟨empty, by simp⟩
  | cons e es ih =>
    change orderedOk s e ∧ orderedEvents (Retained.step s e) es at legal
    obtain ⟨after, tail⟩ := ih _ legal.2 empty
    obtain ⟨before, head⟩ := (slot_after s e legal.1 k).mp after
    refine ⟨before, ?_⟩
    intro tx member
    rcases List.mem_cons.mp member with eq | later
    · subst e
      exact head
    · exact tail tx later

/-- A request exists before any transaction position does. A negative
answer can exclude every competing use only within the installed history.
An outstanding send beyond that cut still needs serialized admission. -/
theorem retry_miss_iff (es : List (Retained.Event A))
    (legal : orderedEvents (Retained.project []) es) (request : Retained.Request)
    (duration : Nat) (available caughtUp : Bool) :
    Retained.observe (Retained.project es) (.retry request) duration available caughtUp = .miss ↔
      available = true ∧ caughtUp = true ∧ Retained.admissible (Retained.project es) request.slot ∧
      ∀ tx, Retained.Event.tx tx ∈ es → request.slot ≠ tx.request.slot := by
  constructor
  · intro miss
    cases caughtUp with
    | false => simp [Retained.observe] at miss
    | true =>
      cases available with
      | false =>
        cases h : Retained.reached (Retained.project es).floor request.slot.horizon <;>
          simp [Retained.observe, Retained.Query.slot, h] at miss
      | true =>
        have vacant := Retained.miss_vacant _ _ _ miss
        exact ⟨rfl, rfl, vacant, (vacant_excludes _ es legal _ vacant).2⟩
  · rintro ⟨rfl, rfl, ⟨live, empty⟩, _⟩
    cases found : (Retained.project es).rows request.slot <;>
      simp [Retained.observe, Retained.Query.slot, live, found] at empty ⊢

/-- Every admissibility difference has a singleton witness. Conversely
agreement survives each permitted grant, erase, rollback or floor advance.
The transaction is only a slot probe here, independent of turn authority. -/
theorem admission_minimal (x y : Retained.State A) :
    Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep orderedOk Retained.step)
        (fun _ (_ : Empty) => (none : Option Unit)) (some x) =
      Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep orderedOk Retained.step)
        (fun _ (_ : Empty) => (none : Option Unit)) (some y) ↔
      ∀ k, Retained.admissible x k ↔ Retained.admissible y k := by
  have stable : ∀ r s : Retained.State A, (∀ e, orderedOk r e ↔ orderedOk s e) →
      ∀ e, orderedOk r e → orderedOk s e →
      ∀ a, orderedOk (Retained.step r e) a ↔ orderedOk (Retained.step s e) a := by
    intro r s agree e hr hs a
    cases a with
    | tx tx =>
      simp only [orderedOk, slot_after r e hr, slot_after s e hs]
      apply and_congr (agree (.tx tx))
      cases e <;> exact Iff.rfl
    | erase _ | restore _ _ | floor _ => exact Iff.rfl
  rw [Logkeeper.Catalog.Factors.guard_minimal orderedOk Retained.step stable]
  constructor
  · intro agree k
    exact agree (.tx ⟨⟨k, [], none, none, none, [], none, none⟩, 1, 0, .sourcesRetired, [], 0⟩)
  · intro agree e
    cases e with
    | tx tx => exact agree tx.request.slot
    | erase _ | restore _ _ | floor _ => exact Iff.rfl

/-- The minimal admission state can be read back from actual retry
answers at the current cut. No independent permission table is needed. -/
theorem admission_by_retry (x y : Retained.State A) (duration : Nat) :
    Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep orderedOk Retained.step)
        (fun _ (_ : Empty) => (none : Option Unit)) (some x) =
      Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep orderedOk Retained.step)
        (fun _ (_ : Empty) => (none : Option Unit)) (some y) ↔
      ∀ tx : Retained.Tx A,
        (directory x).observe (.retry tx.request) duration true true = .miss ↔
        (directory y).observe (.retry tx.request) duration true true = .miss := by
  rw [admission_minimal]
  constructor
  · intro h tx
    rw [← permits_iff_miss _ tx, ← permits_iff_miss _ tx, directory_permits, directory_permits]
    exact h tx.request.slot
  · intro h k
    let tx : Retained.Tx A := ⟨⟨k, [], none, none, none, [], none, none⟩, 1, 0, .sourcesRetired, [], 0⟩
    have same := h tx
    rw [← permits_iff_miss _ tx, ← permits_iff_miss _ tx, directory_permits, directory_permits] at same
    exact same

/-- Only the receipt side of Abandon at a readable predecessor. The
writer must independently match the held manifest. A bounded lapse or
hidden body cannot authorize release. Perpetual answer lapse alone
does not make a recorded refusal consume stock. -/
def Directory.unconsumed (d : Directory A) (k : Retained.Slot) : Bool :=
  if Retained.reached d.floor k.horizon then false else
  match d.lookup k with
  | none => true
  | some row =>
    match row.body with
    | none => false
    | some body =>
      match body.decision with
      | .refused _ | .sourcesRetired => true
      | .applied _ => body.fingerprint.intent.isNone && body.fingerprint.manifest.isNone

/-- Availability, catch-up and retention belong to the observer, not
the saved directory. The second projection asks a separate writer
question at a readable predecessor, never inferred from a failed read. -/
def Directory.probe (d : Directory A) (p : Retained.Query × Nat × Bool × Bool) :=
  some (d.observe p.1 p.2.1 p.2.2.1 p.2.2.2, d.unconsumed p.1.slot)

def Directory.joint (d : Directory A) :=
  Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step)
    Directory.probe (some d)

private theorem Directory.probe_guards {s t : Directory A}
    (answers : ∀ p, s.probe p = t.probe p) : ∀ e, s.permits e ↔ t.permits e := by
  intro e
  cases e with
  | tx tx =>
    have same := congrArg Prod.fst (Option.some.inj (answers (.retry tx.request, 0, true, true)))
    rw [permits_iff_miss s tx 0, permits_iff_miss t tx 0]
    exact iff_of_eq (congrArg (fun o => o = Retained.Observation.miss) same)
  | erase _ | restore _ _ | floor _ => exact Iff.rfl

/-- No independent permission table or matching-path premise. It
suffices to preserve the two readers under every left-enabled event. -/
theorem Directory.replace_iff (x y : Directory A) :
    x.joint = y.joint ↔
      ∃ R : Directory A → Directory A → Prop, R x y ∧ ∀ s t, R s t →
        (∀ p, s.probe p = t.probe p) ∧
        ∀ e, s.permits e → R (s.step e) (t.step e) := by
  unfold Directory.joint
  rw [Logkeeper.Catalog.Factors.replace_iff]
  constructor
  · rintro ⟨R, root, closed⟩
    exact ⟨R, root, fun s t h => ⟨(closed s t h).1, (closed s t h).2.2⟩⟩
  · rintro ⟨R, root, closed⟩
    refine ⟨R, root, ?_⟩
    intro s t h
    obtain ⟨answers, next⟩ := closed s t h
    refine ⟨answers, ?_, next⟩
    exact Directory.probe_guards answers

/-- At the first asymmetric edge the readable miss itself distinguishes
the two predecessors. It suffices to inspect jointly admitted cuts. -/
theorem Directory.common_cut_iff (x y : Directory A) :
    x.joint = y.joint ↔
      ∀ path : List (Retained.Event A),
        RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step x path →
        RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step y path →
        ∀ p, (path.foldl Directory.step x).probe p = (path.foldl Directory.step y).probe p := by
  unfold Directory.joint
  rw [Logkeeper.Catalog.Factors.common_cut_iff]
  exact ⟨fun h path l r => (h path l r).1,
    fun h path l r => ⟨h path l r, Directory.probe_guards (h path l r)⟩⟩

/-- Status never applies the retry duration. It separates root expiry
from a perpetual answer lapse, even if a later row fetch fails. -/
private theorem status_expired (s : Retained.State A) (k : Retained.Slot) :
    Retained.observe s (.status k) 0 true true = .expired ↔
      Retained.reached s.floor k.horizon = true := by
  cases h : Retained.reached s.floor k.horizon with
  | true => simp [Retained.observe, Retained.Query.slot, h]
  | false =>
    cases row : s.rows k with
    | none => simp [Retained.observe, Retained.Query.slot, h, row]
    | some entry =>
      cases body : entry.body <;>
        simp [Retained.observe, Retained.Query.slot, h, row, body, Retained.compareBody]

theorem Directory.all_probes {x y : Directory A}
    (read : ∀ q n, x.probe (q, n, true, true) = y.probe (q, n, true, true)) :
    ∀ p, x.probe p = y.probe p := by
  rintro ⟨q, n, available, caught⟩
  have work := congrArg Prod.snd (Option.some.inj (read q n))
  have status := congrArg Prod.fst (Option.some.inj (read (.status q.slot) 0))
  have expiry : Retained.reached x.floor q.slot.horizon = true ↔
      Retained.reached y.floor q.slot.horizon = true :=
    (status_expired (annotate x (Retained.project [])) q.slot).symm.trans
      ((iff_of_eq (congrArg (fun o => o = Retained.Observation.expired) status)).trans
        (status_expired (annotate y (Retained.project [])) q.slot))
  change x.unconsumed q.slot = y.unconsumed q.slot at work
  cases caught with
  | false => simp [Directory.probe, Directory.observe, Retained.observe, work]
  | true =>
    cases available with
    | true => exact read q n
    | false =>
      cases hx : Retained.reached x.floor q.slot.horizon <;>
        cases hy : Retained.reached y.floor q.slot.horizon <;>
        simp [Directory.probe, Directory.observe, Retained.observe, annotate, work, hx, hy] at expiry ⊢

/-- Only readable probes on the installed history are needed. This is
a semantic comparison, never permission to pretend a failed fetch worked. -/
theorem Directory.cuts_iff (x y : Directory A) :
    x.joint = y.joint ↔
      ∀ path : List (Retained.Event A),
        RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step x path →
        ∀ q n, (path.foldl Directory.step x).probe (q, n, true, true) =
          (path.foldl Directory.step y).probe (q, n, true, true) := by
  unfold Directory.joint
  rw [Logkeeper.Catalog.Factors.cuts_iff]
  constructor
  · exact fun h path legal q n => (h path legal).1 (q, n, true, true)
  · intro h path legal
    have probes := Directory.all_probes (h path legal)
    exact ⟨probes, Directory.probe_guards probes⟩

theorem Directory.distinguish {x y : Directory A} (different : x.joint ≠ y.joint) :
    ∃ path : List (Retained.Event A),
      RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step x path ∧
      RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step y path ∧
      ∃ q n, (path.foldl Directory.step x).probe (q, n, true, true) ≠
        (path.foldl Directory.step y).probe (q, n, true, true) := by
  apply Classical.byContradiction
  intro absent
  apply different
  apply (Directory.common_cut_iff x y).mpr
  intro path l r
  apply Directory.all_probes
  intro q n
  exact Classical.byContradiction fun h => absent ⟨path, l, r, q, n, h⟩

/-- The selected suffix is fixed before the new reader is installed.
Only admission matters along that suffix. After it, compare all readable
probes on legal continuations of the actual endpoint. This does not
replace a reader still pinned to the old cut. -/
theorem Directory.selected_iff (actual replacement : Directory A)
    (delta : List (Retained.Event A)) :
    (∃ other, delta.foldlM (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step)
        replacement = some other ∧ actual.joint = other.joint) ↔
    RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step replacement delta ∧
      ∀ path : List (Retained.Event A),
        RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step actual path →
        ∀ q n, (path.foldl Directory.step actual).probe (q, n, true, true) =
          (path.foldl Directory.step (delta.foldl Directory.step replacement)).probe
            (q, n, true, true) := by
  constructor
  · rintro ⟨other, ran, same⟩
    obtain ⟨ok, rfl⟩ := (RTDB.Log.Contract.Replay.replay_iff _ _ _ _ _).mp ran
    exact ⟨ok, (Directory.cuts_iff _ _).mp same⟩
  · rintro ⟨ok, probes⟩
    exact ⟨_, (RTDB.Log.Contract.Replay.guarded_iff_replay _ _ _ _).mp ok,
      (Directory.cuts_iff _ _).mpr probes⟩

/-- Failure has a readable witness. An earlier denial must be the
actual transaction at that occurrence. Otherwise both installations
finish and a common legal continuation distinguishes their readers. -/
theorem Directory.selected_split {start actual : Directory A}
    {delta : List (Retained.Event A)}
    (ran : delta.foldlM (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step)
      start = some actual) (replacement : Directory A) :
    (∃ front tx tail, delta = front ++ Retained.Event.tx tx :: tail ∧
      RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step start front ∧
      RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step replacement front ∧
      (front.foldl Directory.step start).observe (.retry tx.request) 0 true true = .miss ∧
      (front.foldl Directory.step replacement).observe (.retry tx.request) 0 true true ≠ .miss) ∨
    ∃ other, delta.foldlM (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step)
      replacement = some other ∧
      ((∃ path : List (Retained.Event A),
        RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step actual path ∧
        RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step other path ∧
        ∃ q n, (path.foldl Directory.step actual).probe (q, n, true, true) ≠
          (path.foldl Directory.step other).probe (q, n, true, true)) ∨
        actual.joint = other.joint) := by
  by_cases ok : RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step replacement delta
  · refine Or.inr ⟨_, (RTDB.Log.Contract.Replay.guarded_iff_replay _ _ _ _).mp ok, ?_⟩
    by_cases same : actual.joint = (delta.foldl Directory.step replacement).joint
    · exact Or.inr same
    · exact Or.inl (Directory.distinguish same)
  · have legal := ((RTDB.Log.Contract.Replay.replay_iff _ _ _ _ _).mp ran).1
    obtain ⟨p, e, tail, split, left, right, yes, no⟩ :=
      Logkeeper.Catalog.Factors.first_denial _ _ legal ok
    cases e with
    | tx tx => exact Or.inl ⟨p, tx, tail, split, left, right,
        (permits_iff_miss _ tx 0).mp yes, mt (permits_iff_miss _ tx 0).mpr no⟩
    | erase _ | restore _ _ | floor _ => exact False.elim (no trivial)

/-- The total receipt fold used by replay ignores an occupied grant.
This says nothing about permission to order that grant. -/
private theorem Directory.disabled {d : Directory A} {e : Retained.Event A}
    (h : ¬ d.permits e) : d.step e = d := by
  cases e with
  | erase _ | restore _ _ | floor _ => exact False.elim (h True.intro)
  | tx tx =>
    change ¬ Retained.admissible (annotate d (Retained.project [])) tx.request.slot at h
    unfold Directory.step
    rw [Retained.step, ite_eq_right h]
    have rows : (directory (annotate d (Retained.project []))).lookup = d.lookup := by
      funext k
      simp only [directory, annotate]
      cases d.lookup k with
      | none => rfl
      | some row =>
        obtain ⟨pos, time, body⟩ := row
        cases body <;> rfl
    exact congrArg (fun f => (⟨d.floor, f⟩ : Directory A)) rows

theorem Directory.replay_joint {x y : Directory A} (same : x.joint = y.joint)
    (path : List (Retained.Event A)) :
    (path.foldl Directory.step x).joint = (path.foldl Directory.step y).joint := by
  induction path generalizing x y with
  | nil => exact same
  | cons e tail ih =>
    obtain ⟨R, root, closed⟩ := (Directory.replace_iff x y).mp same
    obtain ⟨answers, next⟩ := closed x y root
    rw [List.foldl_cons, List.foldl_cons]
    apply ih
    by_cases enabled : x.permits e
    · exact (Directory.replace_iff _ _).mpr ⟨R, next e enabled, closed⟩
    · have blocked := mt (Directory.probe_guards answers e).mpr enabled
      rw [Directory.disabled enabled, Directory.disabled blocked]
      exact same

theorem Directory.follow_joint {x y actual : Directory A} (same : x.joint = y.joint)
    {path : List (Retained.Event A)}
    (ran : path.foldlM (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step) x = some actual) :
    ∃ other, path.foldlM (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step) y = some other ∧
      actual.joint = other.joint := by
  have equiv : Logkeeper.Catalog.Factors.Equivalent
      (Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step)
        Directory.probe) (some x) (some y) := fun q => congrFun same q
  obtain ⟨other, reached, rest⟩ := equiv.follow ran
  exact ⟨other, reached, funext rest⟩

/-- A held reader may branch at any interruption of the decoded run.
Recover both intermediate readers from the full run, without assuming
either prefix was separately checkpointed or the suffix delivered. -/
theorem Directory.interrupted {x y actual : Directory A} (same : x.joint = y.joint)
    (front back : List (Retained.Event A))
    (ran : (front ++ back).foldlM (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step)
      x = some actual) :
    let run : Directory A → Retained.Event A → Option (Directory A) :=
      RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step
    ∃ left right, front.foldlM run x = some left ∧ front.foldlM run y = some right ∧
      left.joint = right.joint ∧ back.foldlM run left = some actual ∧
      ∃ other, back.foldlM run right = some other ∧ actual.joint = other.joint := by
  intro run
  rw [List.foldlM_append] at ran
  cases prefixRun : front.foldlM run x with
  | none =>
    change (front.foldlM run x).bind (fun t => back.foldlM run t) = some actual at ran
    rw [prefixRun] at ran
    cases ran
  | some left =>
    change (front.foldlM run x).bind (fun t => back.foldlM run t) = some actual at ran
    rw [prefixRun] at ran
    have resumed : back.foldlM run left = some actual := ran
    obtain ⟨right, reached, rest⟩ := Directory.follow_joint same prefixRun
    exact ⟨left, right, rfl, reached, rest, resumed, Directory.follow_joint rest resumed⟩

theorem Directory.follow {x y actual : Directory A} (same : x.joint = y.joint)
    {path : List (Retained.Event A)}
    (ran : path.foldlM (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step) x = some actual) :
    ∃ other, path.foldlM (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step) y = some other ∧
      ∀ q duration available caughtUp,
        actual.observe q duration available caughtUp = other.observe q duration available caughtUp ∧
        actual.unconsumed q.slot = other.unconsumed q.slot := by
  obtain ⟨other, reached, rest⟩ := Directory.follow_joint same ran
  obtain ⟨R, root, closed⟩ := (Directory.replace_iff actual other).mp rest
  refine ⟨other, reached, ?_⟩
  intro q duration available caughtUp
  have pair := Option.some.inj ((closed actual other root).1 (q, duration, available, caughtUp))
  exact ⟨congrArg Prod.fst pair, congrArg Prod.snd pair⟩

theorem directory_suffix (r : Retained.State A) (h : Coherent r) (es : List (Retained.Event A)) :
    es.foldl Directory.step (directory r) = directory (es.foldl Retained.step r) := by
  induction es generalizing r with
  | nil => rfl
  | cons e es ih =>
    rw [List.foldl_cons, List.foldl_cons, directory_step _ h]
    exact ih _ (coherent_step h e)

/-- Restore and erase keep the ordered coordinates even when comparison is lost.
The maximum is over occupied slots, including recorded refusals. -/
def Directory.stamp (d : Directory A) (k : Retained.Slot) :=
  (d.lookup k).map fun row => (row.pos, row.time)

def Directory.Latest (d : Directory A) (head : Option (Core.Pos × Core.Time)) : Prop :=
  (∀ k p, d.stamp k = some p → ∃ q, head = some q ∧ (p = q ∨ p.1 < q.1)) ∧
  (∀ q, head = some q → ∃ k, d.stamp k = some q)

private theorem Directory.Latest.unique {d : Directory A} {a b : Option (Core.Pos × Core.Time)}
    (left : d.Latest a) (right : d.Latest b) : a = b := by
  cases a with
  | none =>
    cases b with
    | none => rfl
    | some q =>
      obtain ⟨k, hit⟩ := right.2 q rfl
      obtain ⟨_, bad, _⟩ := left.1 k q hit
      cases bad
  | some p =>
    obtain ⟨k, hit⟩ := left.2 p rfl
    obtain ⟨q, rfl, next⟩ := right.1 k p hit
    obtain ⟨j, found⟩ := right.2 q rfl
    obtain ⟨v, eq, prev⟩ := left.1 j q found
    have same := Option.some.inj eq
    subst v
    rcases next with h | lt
    · exact congrArg some h
    rcases prev with h | gt
    · exact congrArg some h.symm
    exact False.elim (Nat.lt_asymm lt gt)

private theorem latest_redact (r : Retained.State A) (f : Retained.Tx A → Bool)
    (h : (directory r).Latest r.lastTx) :
    (directory (Retained.redact r f)).Latest r.lastTx := by
  have same : (directory (Retained.redact r f)).stamp = (directory r).stamp := by
    funext k
    simp only [Directory.stamp, directory, Retained.redact]
    cases r.rows k <;> rfl
  unfold Directory.Latest
  rw [same]
  exact h

private theorem latest_fold {orders : Retained.Orders A} {r : Retained.State A}
    {es : List (Retained.Event A)} (legal : Retained.Serialized orders r es)
    (h : (directory r).Latest r.lastTx) :
    (directory (es.foldl Retained.step r)).Latest (es.foldl Retained.step r).lastTx := by
  induction es generalizing r with
  | nil => exact h
  | cons e es ih =>
    apply ih (r := Retained.step r e) (And.right legal)
    cases e with
    | floor _ => exact h
    | erase u => exact latest_redact r (fun tx => tx.units.contains u) h
    | restore cap last =>
      exact latest_redact r (fun tx => decide (cap < tx.pos ∧ tx.pos ≤ last)) h
    | tx tx =>
      obtain ⟨t, _, made, fresh⟩ := Retained.original_turn legal
      have advance (q : Core.Pos × Core.Time) (prev : r.lastTx = some q) : q.1 < tx.pos := by
        obtain ⟨pos, time⟩ := q
        have ready := (Retained.judge_append _ _ _ made).1
        obtain ⟨_, reads, _, _, _, after⟩ := Retained.ordered_read _ _ _ made
        simp only [Retained.Turn.ready, reads, prev, Bool.and_eq_true, decide_eq_true_eq,
          and_assoc] at ready
        obtain ⟨_, _, _, _, _, _, le, _⟩ := ready
        exact Nat.lt_of_le_of_lt le after
      have stamp (k : Retained.Slot) :
          (directory (Retained.step r (.tx tx))).stamp k =
            if k = tx.request.slot then some (tx.pos, tx.time) else (directory r).stamp k := by
        by_cases same : k = tx.request.slot <;>
          simp [Directory.stamp, directory, Retained.step, fresh.1, same, keep]
      have head : (Retained.step r (.tx tx)).lastTx = some (tx.pos, tx.time) := by
        simp [Retained.step, fresh.1]
      rw [head]
      constructor
      · intro k p hit
        refine ⟨_, rfl, ?_⟩
        rw [stamp] at hit
        split at hit
        · exact .inl (Option.some.inj hit).symm
        · obtain ⟨q, prev, old⟩ := h.1 k p hit
          right
          rcases old with rfl | lt
          · exact advance _ prev
          · exact Nat.lt_trans lt (advance _ prev)
      · intro q eq
        cases eq
        exact ⟨tx.request.slot, by rw [stamp, ite_eq_left rfl]⟩

/-- Mathematical selection on the complete directory, not a physical scan or
a claim that a collected directory still contains every marker. -/
noncomputable def Directory.resumeState (d : Directory A) : Retained.State A :=
  { annotate d (Retained.project []) with lastTx := Classical.epsilon d.Latest }

theorem directory_latest {orders : Retained.Orders A} {es : List (Retained.Event A)}
    (legal : Retained.Serialized orders (Retained.project []) es) :
    (directory (Retained.project es)).Latest (Retained.project es).lastTx :=
  latest_fold legal ⟨(by intro k p hit; cases hit), (by intro q hit; cases hit)⟩

theorem directory_head {orders : Retained.Orders A} {es : List (Retained.Event A)}
    (legal : Retained.Serialized orders (Retained.project []) es) :
    (directory (Retained.project es)).resumeState.lastTx = (Retained.project es).lastTx := by
  have h := directory_latest legal
  have existsHead : ∃ head, (directory (Retained.project es)).Latest head := ⟨_, h⟩
  exact Directory.Latest.unique (Classical.epsilon_spec existsHead) h

/-- Includes pending joins, unready reads, window failures and unrecorded
turns. Only a fresh append carries the new turn's sample. -/
theorem directory_judge {orders : Retained.Orders A} {es : List (Retained.Event A)}
    (legal : Retained.Serialized orders (Retained.project []) es) (t : Retained.Turn A) :
    Retained.judge (directory (Retained.project es)).resumeState t =
      Retained.judge (Retained.project es) t := by
  let s := Retained.project es
  have ready : t.ready (directory s).resumeState = t.ready s := by
    unfold Retained.Turn.ready
    rw [directory_head legal]
  have prior : Retained.observe (directory s).resumeState (.retry t.request) t.retention true true =
      Retained.observe s (.retry t.request) t.retention true true :=
    observe_directory s (coherent es) _ _ _ _
  unfold Retained.judge
  rw [ready, prior] <;> rfl

/-- Recheck the existing producer guard on the summary at each cut.
Slot admission alone would miss a wrong predecessor or selected operation. -/
theorem directory_valid (p : Multi.Record.Producer V A) {es : List (Retained.Event A)}
    (legal : Retained.Serialized p.orders (Retained.project []) es) (items : Chunk V A) :
    RTDB.Log.Contract.Replay.guarded (fun d item => Multi.Record.Agrees p (Directory.resumeState d) item)
      (fun d item => item.events.foldl Directory.step d) (directory (Retained.project es)) items ↔
      Multi.Record.Valid p (Retained.project es) items := by
  induction items generalizing es with
  | nil => exact Iff.rfl
  | cons item rest ih =>
    have agree : Multi.Record.Agrees p (directory (Retained.project es)).resumeState item ↔
        Multi.Record.Agrees p (Retained.project es) item := by
      cases item with
      | control => exact Iff.rfl
      | tx tx ops =>
        cases found : p.input tx.pos with
        | none => simp [Multi.Record.Agrees, found]
        | some input =>
          simp only [Multi.Record.Agrees, found, directory_head legal, directory_judge legal]
    simp only [Multi.Record.Valid, RTDB.Log.Contract.Replay.guarded, agree]
    apply and_congr_right
    intro ok
    have one : Multi.Record.Valid p (Retained.project es) [item] := ⟨ok, trivial⟩
    have extended : Retained.Serialized p.orders (Retained.project []) (es ++ item.events) := by
      apply (Retained.serialized_append _ _ _ _).mpr
      exact ⟨legal, by simpa only [Retained.project, List.foldl_nil, List.map_cons, List.map_nil,
        List.flatten_cons, List.flatten_nil, List.append_nil] using one.serialized⟩
    rw [directory_suffix _ (coherent es), ← Retained.checkpoint]
    exact ih extended

/-- A fresh reader and a follower stopping anywhere within the tail observe
    the same retained directory, including redaction and floor advances. -/
theorem directory_restart (past warm delta : List (Retained.Event A)) :
    delta.foldl Directory.step (warm.foldl Directory.step (directory (Retained.project past))) =
      directory (Retained.project (past ++ warm ++ delta)) := by
  rw [← List.foldl_append, List.append_assoc, Retained.checkpoint past,
    directory_suffix _ (coherent past)]

/-- Materialize only the occupancy of a covered decision.
Other slots still undergo the entire restore interval.
The persisted observer also needs the original time for perpetual lapse. -/
theorem restored_slot (s : Retained.State A) (tx : Retained.Tx A) (cap last : Core.Pos)
    (fresh : Retained.admissible s tx.request.slot) (undo : cap < tx.pos ∧ tx.pos ≤ last) :
    directory (Retained.step (Retained.step s (.tx tx)) (.restore cap last)) =
      { directory (Retained.step s (.restore cap last)) with
        lookup := fun k => if k = tx.request.slot then some ⟨tx.pos, tx.time, none⟩
          else (directory (Retained.step s (.restore cap last))).lookup k } := by
  simp only [directory, Retained.step, ite_eq_left fresh, Retained.redact]
  congr 1
  funext k
  by_cases hit : k = tx.request.slot <;>
    simp [hit, keep, Option.filter_some, undo.1, undo.2]

/-- A second installation cannot turn an unanswered original into a fresh
    slot. The two suffixes may erase or roll back the recorded decision. -/
theorem occupied_restart (past warm delta : List (Retained.Event A))
    (first later : Retained.Tx A)
    (fresh : Retained.admissible (Retained.project past) first.request.slot)
    (same : later.request.slot = first.request.slot) :
    ¬ (delta.foldl Directory.step (warm.foldl Directory.step
      (directory (Retained.project (past ++ [.tx first]))))).permits (.tx later) := by
  rw [directory_restart, directory_permits, List.append_assoc, List.append_assoc, Retained.checkpoint past]
  change ¬ Retained.admissible ((warm ++ delta).foldl Retained.step
    (Retained.step (Retained.project past) (.tx first))) later.request.slot
  rw [same]
  exact Retained.not_fresh_again _ first _ fresh

theorem observe_restart (past warm delta : List (Retained.Event A))
    (q : Retained.Query) (duration : Nat) (available caughtUp : Bool) :
    (delta.foldl Directory.step (warm.foldl Directory.step
      (directory (Retained.project past)))).observe q duration available caughtUp =
    Retained.observe (Retained.project (past ++ warm ++ delta)) q duration available caughtUp := by
  rw [directory_restart, observe_directory _ (coherent _)]

/-- Two replacements can return the original decision by key even
when the retried intent conflicts. A failed resolution cannot promote that
status observation to a successful replay. -/
theorem status_not_intent (past warm delta initial : List (Retained.Event A)) (tx : Retained.Tx A)
    (cut : past ++ warm ++ delta = initial ++ [.tx tx])
    (retry : Retained.Request) (duration : Nat)
    (fresh : Retained.admissible (Retained.project initial) tx.request.slot)
    (live : Retained.lapsed (Retained.project initial).floor tx.request.slot tx.time duration = false)
    (same : retry.slot = tx.request.slot) (changed : retry ≠ tx.request) :
    let rows := delta.foldl Directory.step (warm.foldl Directory.step
      (directory (Retained.project past)))
    rows.observe (.status retry.slot) duration true true = .original tx.pos tx.decision ∧
    rows.observe (.retry retry) duration true true = .conflict ∧
    rows.observe (.retry tx.request) duration true true = .original tx.pos tx.decision := by
  simp only [observe_restart, cut, Retained.checkpoint initial, List.foldl_cons, List.foldl_nil]
  refine ⟨?_, Retained.changed _ tx retry duration fresh same changed live, Retained.«exact» _ tx duration fresh live⟩
  simp [Retained.observe, Retained.Query.slot, same, Retained.step, fresh, fresh.1, Retained.compareBody]

structure Pages (A : Type) where
  catalog : Repr.Catalog.Checkpoint × List Cold.Summary
  pins : List Pin
  rows : Directory A

def writePages (s : Image A) : Pages A :=
  ⟨Cold.seal s.material.catalog, s.material.pins, directory s.receipts⟩

def decodePages (p : Pages A) (owed : List Closure) : Material × Directory A :=
  (⟨Cold.reopen p.catalog, p.pins, owed⟩, p.rows)

theorem decoded_write (s : Image A) :
    decodePages (writePages s) s.material.owed = (s.material, directory s.receipts) := by
  simp only [decodePages, writePages, Cold.reopen_seal]

theorem annotate_self (r : Retained.State A) (h : Coherent r) :
    annotate (directory r) r = r := by
  have rows : (annotate (directory r) r).rows = r.rows := by
    funext k
    rw [annotate_rows _ _ h]
    cases r.rows k with
    | none => rfl
    | some row =>
      obtain ⟨pos, time, body⟩ := row
      cases body <;> rfl
  exact congrArg (fun rs => (⟨r.floor, rs, r.lastTx⟩ : Retained.State A)) rows

structure Header (D : Type) where
  through : Nat
  frontier : Nat
  mask : Nat
  catalog : D
  owed : List Closure

/-- Projection of one database's register at one position. The first promoted
    catalog wins the race. Other live catalogs remain pending. A lineage edge
    can continue protecting an earlier winner after register retirement. -/
structure Register (D : Type) where
  live : List D
  winner : Option D
  pinned : List D

def Register.protects (r : Register D) (d : D) : Prop :=
  r.winner = some d ∨ d ∈ r.live ∨ d ∈ r.pinned

def Register.add (r : Register D) (d : D) (publish : Bool) : Register D :=
  { r with
    live := d :: r.live,
    winner := if publish then r.winner.orElse (fun _ => some d) else r.winner }

theorem Register.race (r : Register D) (a b : D) (won : r.winner = some a) (other : b ≠ a) :
    (r.add b true).protects b ∧ (r.add b true).winner = some a ∧
      (r.add b true).winner ≠ some b := by
  simp [Register.add, Register.protects, won, Ne.symm other]

/-- The basis and loss declaration are decoded from this particular object.
    Neither can be supplied from the requesting checkpoint or another read. -/
structure Returned (D : Type) where
  fetched : RootFetch Nat D (Header D)
  stored : RootWitness Nat D
  loss : Option (List Nat)

structure Store (A D : Type) where
  digest : Pages A → D
  hash : Header D → D
  noRoot : D
  pages : D → Option (Pages A)
  lookup : RootRef Nat D → Option (Returned D)
  policy : RootPolicy Nat D
  register : Nat → Nat → Register D
  validHeader : Header D → Prop
  validPages : Pages A → Prop

structure Binding (store : Store A D) : Prop where
  header : ∀ {x y}, store.validHeader x → store.validHeader y → store.hash x = store.hash y → x = y
  catalog : ∀ {x y}, store.validPages x → store.validPages y → store.digest x = store.digest y → x = y

def header (store : Store A D) (s : Image A) (through frontier mask : Nat) : Header D :=
  ⟨through, frontier, mask, store.digest (writePages s), s.material.owed⟩

def certify (store : Store A D) (db : Nat) (cp : _root_.Logkeeper.Ideal.Checkpoint D B)
    (s : Image A) (frontier mask sealedMask : Nat) : RootRef Nat D :=
  ⟨db, cp.through, cp.chain, store.hash (header store s cp.through frontier mask), sealedMask⟩

/-- Registration protects the catalog, and the checkpoint selects one precise
    publication over it. The head's masking frontier can pass the encoded marker. -/
structure Protected (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A)
    (store : Store A D) (i n : Nat) (s : Image A) (ref : RootRef Nat D) where
  cp : _root_.Logkeeper.Ideal.Checkpoint D B
  verified : cp.Verified H d0 (states i)
  through : cp.through = n
  frontier : Nat
  mapped : src.basis.version n = some frontier
  mask : Nat
  raised : mask ≤ ref.lastMasking
  bounded : ref.lastMasking ≤ n
  emitted : ref = certify store src.db cp s frontier mask ref.lastMasking
  canonical : store.validHeader (header store s cp.through frontier mask)
  encoded : store.validPages (writePages s)
  registered : (store.register src.db n).protects (store.digest (writePages s))

structure Published (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A)
    (store : Store A D) (i n : Nat) (s : Image A) (ref : RootRef Nat D)
    extends Protected line src store i n s ref where
  won : (store.register src.db n).winner = some (store.digest (writePages s))

variable {store : Store A D} {ref : RootRef Nat D} {s : Image A}

theorem Published.history (pub : Published line src store i n s ref) (inj : ChainInjective H) :
    ref.through = n ∧ ref.db = src.db ∧
    chainTo H d0 (_root_.Logkeeper.Ideal.history (states i)) n = ref.chain ∧
    CheckpointCovers H d0 (states i) n := by
  have reach := (line.prefixAt i).rooted.syncTrace.reachable
  have chain := ((reachable_inv inj reach).verified_history pub.verified).1
  have cover := CheckpointCovers.of_verified inj reach pub.verified (Nat.le_of_eq pub.through.symm)
  rw [pub.through] at chain
  rw [pub.emitted]
  exact ⟨pub.through, rfl, chain, cover⟩

/-- These checks use the returned header and available pages. No equation
    about a decoded image, or access to a covered page of the log, is required.
    The reference is authenticated by the returned object alone (`matched`: its
    decoded basis is the reference and its content digest the reference's root), as
    own-database recovery does it from a committed `RootPublish`. No Logkeeper root
    completion (`RootWitness.Completed`) is required; a caller holding one supplies
    `Completed.matched`. -/
structure Opened (store : Store A D) (ref : RootRef Nat D) where
  fetched : RootFetch Nat D (Header D)
  stored : RootWitness Nat D
  loss : Option (List Nat)
  found : store.lookup ref = some ⟨fetched, stored, loss⟩
  matched : ref.Matches store.hash store.noRoot fetched
  raised : fetched.bytes.mask ≤ ref.lastMasking
  pages : Pages A
  available : store.pages fetched.bytes.catalog = some pages
  checked : store.digest pages = fetched.bytes.catalog
  canonical : store.validHeader fetched.bytes
  decoded : store.validPages pages

theorem Opened.exactRef (read : Opened store ref) :
    ref.Matches store.hash store.noRoot read.fetched := read.matched

theorem Opened.no_rewrap (read : Opened store ref) (other : Returned D)
    (changed : other.loss ≠ read.loss ∨ other.stored.evidence ≠ read.stored.evidence ∨
      other.stored.maskingBase ≠ read.stored.maskingBase) :
    store.lookup ref ≠ some other := by
  intro alt
  have same := Option.some.inj (alt.symm.trans read.found)
  subst other
  simp at changed

theorem Opened.no_swap (read : Opened store ref) (other : RootRef Nat D)
    (changed : other.db ≠ ref.db ∨ other.lastMasking ≠ ref.lastMasking ∨ other.root ≠ ref.root) :
    ¬ other.Matches store.hash store.noRoot read.fetched := by
  intro alt
  have same := RootRef.matches_unique alt read.exactRef
  subst other
  simp at changed

def Opened.view (read : Opened store ref) : Material × Directory A :=
  decodePages read.pages read.fetched.bytes.owed

/-- The selected reference fixes the actual header (including erase
obligations) and the catalog supplying the directory and retention pins.
No separately decoded opening is available to the reader. -/
theorem Protected.selected (pub : Protected line src store i n s ref)
    (binding : Binding store) (read : Opened store ref) :
    read.fetched.bytes = header store s pub.cp.through pub.frontier pub.mask ∧
    read.pages = writePages s ∧ store.pages (store.digest (writePages s)) = some (writePages s) := by
  obtain ⟨_, _, digest, _, _, _⟩ := RootRef.matches_exact read.exactRef
  have emitted := congrArg (fun r : RootRef Nat D => r.root) pub.emitted
  have bytes : read.fetched.bytes = header store s pub.cp.through pub.frontier pub.mask :=
    binding.header read.canonical pub.canonical (digest.trans emitted)
  have pages := binding.catalog read.decoded pub.encoded (read.checked.trans (congrArg Header.catalog bytes))
  have found := read.available
  rw [bytes, pages] at found
  exact ⟨bytes, pages, found⟩

theorem Protected.opened (pub : Protected line src store i n s ref)
    (binding : Binding store) (read : Opened store ref) :
    read.view = (s.material, directory s.receipts) := by
  obtain ⟨bytes, pages, _⟩ := pub.selected binding read
  unfold Opened.view
  rw [pages, bytes]
  exact decoded_write s

theorem Published.opened (pub : Published line src store i n s ref)
    (binding : Binding store) (read : Opened store ref) :
    read.view = (s.material, directory s.receipts) :=
  pub.toProtected.opened binding read

theorem Published.winner (pub : Published line src store i n s ref)
    (binding : Binding store) (read : Opened store ref) :
    (store.register src.db n).winner = some read.fetched.bytes.catalog := by
  have digest := (RootRef.matches_exact read.exactRef).2.2.1
  have emitted := congrArg (fun r : RootRef Nat D => r.root) pub.emitted
  rw [binding.header read.canonical pub.canonical (digest.trans emitted)]
  exact pub.won

theorem Protected.pending (pub : Protected line src store i n s ref)
    (binding : Binding store) (read : Opened store ref)
    (lost : (store.register src.db n).winner ≠ some read.fetched.bytes.catalog) :
    read.view = (s.material, directory s.receipts) ∧
      ¬ Nonempty (Published line src store i n s ref) :=
  ⟨pub.opened binding read, fun ⟨other⟩ => lost (other.winner binding read)⟩

/-- Unprojected fork only. The lineage reference identifies the borrowed
    catalog. The child header keeps the precise checkpoint and closure list.
    The signed singleton independently fixes the inherited selected cut. -/
structure Birth (D : Type) where
  checkpoint : RootRef Nat D
  cut : Log.FrameCommitment.BirthCut
  owed : List Closure

def inherited [DecidableEq D] (child : Nat) (edge : Nat → Nat → Option (Nat × D))
    (birth : Birth D) (signed : Serve.InheritedFloor.ForkBirth)
    (parent : RootRef Nat D) (catalog : D) (frontier : Nat) (m : Material) : Option (Pin × List Closure) :=
  if birth.cut.child = child ∧ birth.cut.parent = parent.db ∧
      birth.checkpoint = parent ∧ edge parent.db child = some (parent.through, catalog) ∧
      birth.cut.position ≤ frontier ∧ birth.owed = m.owed then
    (forkFloor birth.cut parent.through 0 signed).map fun (cut, _) =>
      (⟨child, cut.position, m.catalog⟩, m.owed)
  else none

theorem Protected.inherited_exact [DecidableEq D]
    (pub : Protected line src store i n s ref) (binding : Binding store)
    (read : Opened store ref) {child : Nat} {edge : Nat → Nat → Option (Nat × D)}
    {birth : Birth D} {signed : Serve.InheritedFloor.ForkBirth}
    {pin : Pin} {owed : List Closure}
    (ok : inherited child edge birth signed ref read.fetched.bytes.catalog read.fetched.bytes.frontier read.view.1 =
      some (pin, owed)) :
    birth.checkpoint = ref ∧ signed.parent = ref.db ∧ signed.child = child ∧
    edge ref.db child = some (ref.through, read.fetched.bytes.catalog) ∧
    pin.child = child ∧ pin.held = s.material.catalog ∧ pin.cap = birth.cut.position ∧
    pin.cap ≤ read.fetched.bytes.frontier ∧ read.fetched.bytes.frontier = pub.frontier ∧
    signed.inherited.time = birth.cut.timeMicros ∧
    owed = s.material.owed ∧ birth.owed = owed := by
  have digest := (RootRef.matches_exact read.exactRef).2.2.1
  have emitted := congrArg (fun r : RootRef Nat D => r.root) pub.emitted
  have bytes := binding.header read.canonical pub.canonical (digest.trans emitted)
  rw [pub.opened binding read] at ok
  unfold inherited at ok
  split at ok
  · rename_i checks
    cases floor : forkFloor birth.cut ref.through 0 signed with
    | none => simp [floor] at ok
    | some pair =>
      obtain ⟨cut, proof⟩ := pair
      obtain ⟨parent, owner, same, time, pos, _⟩ := forkFloor_selected floor
      obtain ⟨target, db, exactRef, pinned, inRange, debts⟩ := checks
      rw [floor] at ok
      cases ok
      exact ⟨exactRef, parent.symm.trans db, owner.symm.trans target, pinned,
        rfl, rfl, pos, Nat.le_trans (Nat.le_of_eq pos) inRange, congrArg Header.frontier bytes,
        (congrArg (fun c => c.time) same.symm).trans time, rfl, debts⟩
  · contradiction

/-- Selection returns the authenticated descriptors even when serving fails.
    A scoped successor can change only the physical file being opened. -/
def serve (files : Cold.Storage) (pin : Pin) (index run fuel : Nat) :
    Option (Cold.Summary × Cold.Access) := do
  let summary ← pin.held.archive[index]?
  let file ← summary.2[run]?
  return (summary, Cold.readRun files pin.child pin.cap fuel summary file)

theorem serving_preserves_selection (files : Cold.Storage) (pin : Pin) (index run fuel : Nat)
    {summary : Cold.Summary} {file : File}
    (selected : pin.held.archive[index]? = some summary) (chosen : summary.2[run]? = some file) :
    (serve files pin index run fuel).map Prod.fst = some summary ∧
    (files.manifests summary.1 = none → serve files pin index run fuel = some (summary, .manifestMissing)) ∧
    (∀ runs, files.manifests summary.1 = some runs → runs ≠ summary.2 →
      serve files pin index run fuel = some (summary, .manifestMismatch)) := by
  refine ⟨by simp [serve, selected, chosen], ?_, ?_⟩
  · intro missing
    simp [serve, selected, chosen, Cold.readRun, missing]
  · intro runs found other
    simp [serve, selected, chosen, Cold.readRun, found, other]

/-- The prefix in a root constructor is historical. Only its selected header
    and catalog pages are read now. Later pages start at its physical cut. -/
inductive Placement (line : Log.Logkeeper.Timeline H d0 key states)
    (src : Source B V A) (store : Store A D) : Nat → Nat → List (Chunk V A) → Image A → Prop where
  | birth : Placement line src store 0 0 [] ⟨src.birth, Retained.project []⟩
  | root {i n : Nat} {xs : List (Chunk V A)} {m : Material} {ref : RootRef Nat D}
      (prior : Run line src i n xs)
      (folded : materialize src xs = some m)
      (pub : Published line src store i n ⟨m, Retained.project (events xs)⟩ ref)
      (read : Opened store ref) : Placement line src store i n xs
        ⟨read.view.1, annotate read.view.2 (Retained.project (events xs))⟩
  | next {i n j k : Nat} {xs : List (Chunk V A)} {chunk : Chunk V A} {prev : Image A} {m : Material}
      (prior : Placement line src store i n xs prev)
      (page : Page line src xs i n j k chunk)
      (applied : advance src (some prev.material) chunk = some m) :
      Placement line src store j k (xs ++ [chunk]) ⟨m, (chunk.map Multi.Record.Item.events).flatten.foldl Retained.step prev.receipts⟩

theorem Placement.sound (p : Placement line src store i n xs s) (binding : Binding store) :
    Run line src i n xs ∧ materialize src xs = some s.material ∧
      s.receipts = Retained.project (events xs) := by
  induction p with
  | birth => exact ⟨.birth, rfl, rfl⟩
  | root prior folded pub read =>
    rw [pub.opened binding read]
    exact ⟨prior, folded, annotate_self _ (coherent _)⟩
  | next prior page applied ih =>
    obtain ⟨run, mat, rows⟩ := ih
    refine ⟨.next run page, ?_, ?_⟩
    · unfold materialize at mat ⊢
      rw [List.foldl_append, mat]
      exact applied
    · simp [rows, events, List.flatten_append, Retained.project]

variable {a b : Image A}

theorem same_cut (left : Placement line src store i n xs a)
    (right : Placement line src store i n xs b) (binding : Binding store) : a = b := by
  obtain ⟨_, lm, lr⟩ := left.sound binding
  obtain ⟨_, rm, rr⟩ := right.sound binding
  have hm := Option.some.inj (lm.symm.trans rm)
  have hr := lr.trans rr.symm
  obtain ⟨am, ar⟩ := a
  obtain ⟨bm, br⟩ := b
  change am = bm at hm
  change ar = br at hr
  rw [hm, hr]

theorem Placement.owner (p : Placement line src store i n xs s) (binding : Binding store)
    (k : Retained.Slot) :
    Retained.Serialized src.producer.orders (Retained.project []) (events xs) ∧
      (Retained.applications k (events xs)).length ≤ 1 := by
  have journal := (p.sound binding).1.journal
  exact ⟨journal.serialized, ordered_application journal.ordered k⟩

theorem Placement.writes {E : Type} (p : Placement line src store i n xs s)
    (binding : Binding store) (writes : A → List E)
    {tx : Retained.Tx A} (member : Retained.Event.tx tx ∈ events xs) :
    (Retained.replayMutations writes (events xs)).filter
      (fun pair => Decidable.decide (pair.1.request.slot = tx.request.slot)) =
        Retained.mutations writes tx :=
  ordered_mutations (p.sound binding).1.journal.ordered writes member

theorem Placement.selected (p : Placement line src store i n xs s) (binding : Binding store)
    {tx : Retained.Tx A} {ops : List (Core.Op V)} (member : Multi.Record.Item.tx tx ops ∈ xs.flatten) :
    Multi.Record.writesAt tx.request.slot xs.flatten = ops :=
  (p.sound binding).1.valid.writes member

theorem Placement.observe (p : Placement line src store i n xs s) (binding : Binding store)
    (q : Retained.Query) (duration : Nat) (available caughtUp : Bool) :
    (directory s.receipts).observe q duration available caughtUp =
      Retained.observe s.receipts q duration available caughtUp := by
  rw [(p.sound binding).2.2]
  exact observe_directory _ (coherent _) _ _ _ _

/-- A single correspondence for the entire decoded stream suffices for every
historical cut. The split is logical: a hidden release may sit on either side
of an event boundary. It does not date a particular waiter or certify delivery.
Availability and catch-up may vary independently at each inquiry. -/
theorem Placement.concurrent_cut (p : Placement line src store i n xs s) (binding : Binding store)
    {trace : List (Execution.Concurrent.Action A)} (valid : Execution.Concurrent.Valid trace)
    (matchesRun : Execution.Concurrent.events trace = events xs)
    {front back : List (Retained.Event A)} (cut : events xs = front ++ back)
    (q : Retained.Query) (duration : Nat) :
    ∃ pre post, trace = pre ++ post ∧ Execution.Concurrent.events pre = front ∧
      Execution.Concurrent.events post = back ∧
      Retained.Serialized src.producer.orders (Retained.project []) front ∧
      Retained.Serialized src.producer.orders (Retained.project front) back ∧
      (∀ a b, Execution.Concurrent.Action.receive a ∈ pre →
        Execution.Concurrent.Action.invoke b ∈ post → b ∈ Execution.Concurrent.serial trace →
        a ∈ Execution.Concurrent.serial pre ∧ b ∈ Execution.Concurrent.serial post) ∧
      (∀ available caughtUp,
        (directory (Retained.project front)).observe q duration available caughtUp =
          Retained.observe (Retained.project (Execution.Concurrent.events pre))
            q duration available caughtUp) ∧
      ∀ o, (∃ available caughtUp,
        (directory (Retained.project front)).observe q duration available caughtUp = o) →
        ∃ available caughtUp, Retained.observe (Retained.project (Execution.Concurrent.events pre))
          q duration available caughtUp = o := by
  have run := (p.sound binding).1.journal.serialized
  have serial := Execution.Concurrent.serial_history valid (matchesRun.symm ▸ run :
    Retained.Serialized src.producer.orders (Retained.project []) (Execution.Concurrent.events trace))
  rw [cut] at run
  obtain ⟨left, right⟩ := (Retained.serialized_append _ _ _ _).mp run
  obtain ⟨pre, post, split, before, after, answers⟩ := Execution.project_outcomes
    Execution.Concurrent.Action.effect trace (front := front) (back := back) (matchesRun.trans cut)
    (fun es o => ∃ ready current, (directory (Retained.project es)).observe q duration ready current = o)
    (fun es o => ∃ ready current, Retained.observe (Retained.project es) q duration ready current = o)
    (by
      rintro o ⟨ready, current, observed⟩
      exact ⟨ready, current, (observe_directory _ (coherent front) q duration ready current).symm.trans observed⟩)
  refine ⟨pre, post, split, before, after, left, right,
    fun a b => serial.2.2.1 pre post a b split, ?_, answers⟩
  have same : Execution.Concurrent.events pre = front := before
  rw [same]
  exact observe_directory _ (coherent front) q duration

/-- For an externally named action boundary, keep that exact split, including
silent actions. Failure to align the placed stream has an indexed witness,
even when the only difference is a missing tail. No conclusion about an
unplaced journal suffix or the availability of the selected reader follows. -/
theorem Placement.action_cut (p : Placement line src store i n xs s) (binding : Binding store)
    (pre post : List (Execution.Concurrent.Action A))
    (valid : Execution.Concurrent.Valid (pre ++ post)) :
    (∃ k : Nat, (events xs)[k]? ≠ (Execution.Concurrent.events (pre ++ post))[k]?) ∨
    (events xs = Execution.Concurrent.events pre ++ Execution.Concurrent.events post ∧
      s.receipts = (Execution.Concurrent.events post).foldl Retained.step
        (Retained.project (Execution.Concurrent.events pre)) ∧
      Retained.Serialized src.producer.orders (Retained.project [])
        (Execution.Concurrent.events pre) ∧
      (∀ a b, Execution.Concurrent.Action.receive a ∈ pre →
        Execution.Concurrent.Action.invoke b ∈ post →
        b ∈ Execution.Concurrent.serial (pre ++ post) →
        a ∈ Execution.Concurrent.serial pre ∧ b ∈ Execution.Concurrent.serial post) ∧
      ∀ q duration ready current,
        (directory (Retained.project ((events xs).take (Execution.Concurrent.events pre).length))).observe
          q duration ready current =
        Retained.observe (Retained.project (Execution.Concurrent.events pre)) q duration ready current) := by
  classical
  by_cases mismatch : ∃ k : Nat, (events xs)[k]? ≠ (Execution.Concurrent.events (pre ++ post))[k]?
  · exact .inl mismatch
  have aligned : events xs = Execution.Concurrent.events (pre ++ post) :=
    List.ext_getElem? fun k => Classical.byContradiction fun ne => mismatch ⟨k, ne⟩
  have split := aligned.trans (Execution.Concurrent.events_append pre post)
  obtain ⟨run, _, rows⟩ := p.sound binding
  have legal := run.journal.serialized
  rw [split] at legal
  refine .inr ⟨split, ?_, ((Retained.serialized_append _ _ _ _).mp legal).1,
    fun _ _ done start ordered => Execution.Concurrent.real_time valid done start ordered, ?_⟩
  · rw [rows, split, Retained.checkpoint]
  · intro q duration ready current
    rw [split, List.take_left' rfl]
    exact observe_directory _ (coherent _) q duration ready current

/-- Only decoded directory fields and the remaining event list are needed
    for this query. The prefix is used in the proof of agreement. -/
theorem Published.resume {m : Material}
    (pub : Published line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (suffix : List (Retained.Event A)) (q : Retained.Query)
    (duration : Nat) (available caughtUp : Bool) :
    (suffix.foldl Directory.step read.view.2).observe q duration available caughtUp =
      Retained.observe (Retained.project (events xs ++ suffix)) q duration available caughtUp := by
  rw [pub.opened binding read]
  change (suffix.foldl Directory.step (directory (Retained.project (events xs)))).observe _ _ _ _ = _
  rw [directory_suffix _ (coherent _)]
  have split : suffix.foldl Retained.step (Retained.project (events xs)) =
      Retained.project (events xs ++ suffix) := (Retained.checkpoint _ _).symm
  rw [split]
  exact observe_directory _ (coherent _) _ _ _ _

theorem Published.no_substitute (pub : Published line src store i n s ref)
    (binding : Binding store) (read : Opened store ref)
    (other : RootRef Nat D) (accept : other.Matches store.hash store.noRoot read.fetched) :
    other = ref ∧ read.view = (s.material, directory s.receipts) :=
  ⟨RootRef.matches_unique accept read.exactRef, pub.opened binding read⟩

theorem Published.missing (pub : Published line src store i n s ref)
    (binding : Binding store) (missing : store.pages (store.digest (writePages s)) = none) :
    ¬ Nonempty (Opened store ref) := by
  rintro ⟨read⟩
  have present := (pub.toProtected.selected binding read).2.2
  rw [missing] at present
  cases present

/-- The suffix uses no annotations or payloads from before the chosen root.
    A bad catalog command yields none even if the directory could be read. -/
def replay (source : Source B V A) (base : Material × Directory A)
    (tail : List (Chunk V A)) : Option (Material × Directory A) :=
  (tail.foldl (advance source) (some base.1)).map fun m =>
    (m, (events tail).foldl Directory.step base.2)

def full (source : Source B V A) (history : List (Chunk V A)) :=
  replay source (source.birth, directory (Retained.project [])) history

private theorem replay_eq {m : Material}
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (folded : materialize src xs = some m) (tail : List (Chunk V A)) :
    replay src read.view tail = full src (xs ++ tail) := by
  rw [pub.opened binding read]
  unfold full replay
  unfold materialize at folded
  simp only [List.foldl_append, folded]
  rw [directory_suffix _ (coherent (events xs)), directory_suffix _ (coherent [])]
  simp [events, List.flatten_append, Retained.project]

/-- The suffix starts at the selected checkpoint, not a cursor supplied by the
    caller. Its material commands and decisions come from that one response. -/
theorem Protected.replay_from {m : Material} {j k : Nat} {chunk : Chunk V A}
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (page : Page line src xs i n j k chunk) :
    Run line src j k (xs ++ [chunk]) ∧ replay src read.view [chunk] = full src (xs ++ [chunk]) :=
  ⟨.next prior page, replay_eq pub binding read folded [chunk]⟩

theorem Published.replay_from {m : Material} {j k : Nat} {chunk : Chunk V A}
    (pub : Published line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (page : Page line src xs i n j k chunk) :
    (store.register src.db n).winner = some read.fetched.bytes.catalog ∧
    Run line src j k (xs ++ [chunk]) ∧ replay src read.view [chunk] = full src (xs ++ [chunk]) :=
  ⟨pub.winner binding read, pub.toProtected.replay_from binding read prior folded page⟩

/-- At the same observed cut the historical run supplies ownership for every
    decision, including decisions whose old packet is no longer available.
    The two actual reads need only their respective pages and suffixes. -/
theorem three_positions {j k u v : Nat} {middle tail : List (Chunk V A)}
    {m₁ m₂ : Material} {r₁ r₂ : RootRef Nat D}
    (run : Run line src k v (xs ++ middle ++ tail))
    (early : Published line src store i n ⟨m₁, Retained.project (events xs)⟩ r₁)
    (late : Published line src store j u ⟨m₂, Retained.project (events (xs ++ middle))⟩ r₂)
    (before : Run line src i n xs) (after : Run line src j u (xs ++ middle))
    (h₁ : materialize src xs = some m₁) (h₂ : materialize src (xs ++ middle) = some m₂)
    (binding : Binding store) (read₁ : Opened store r₁) (read₂ : Opened store r₂)
    (inj : ChainInjective H) (slot : Retained.Slot) :
    replay src read₁.view (middle ++ tail) = full src (xs ++ middle ++ tail) ∧
    replay src read₂.view tail = full src (xs ++ middle ++ tail) ∧
    CheckpointCovers H d0 (states i) n ∧ CheckpointCovers H d0 (states j) u ∧
    Retained.Serialized src.producer.orders (Retained.project []) (events xs) ∧
    Retained.Serialized src.producer.orders (Retained.project []) (events (xs ++ middle)) ∧
    (Retained.applications slot (events (xs ++ middle ++ tail))).length ≤ 1 := by
  refine ⟨?_, replay_eq late.toProtected binding read₂ h₂ tail,
    (early.history inj).2.2.2, (late.history inj).2.2.2,
    before.journal.serialized, after.journal.serialized, ordered_application run.journal.ordered slot⟩
  simpa only [List.append_assoc] using replay_eq early.toProtected binding read₁ h₁ (middle ++ tail)

/-- A suffix starts at the selected historical run. Each page starts at the
previous physical end, including pages that project to no receipt events. -/
inductive Suffix (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A)
    (i n : Nat) (xs : List (Chunk V A)) : Nat → Nat → List (Chunk V A) → Prop where
  | start : Suffix line src i n xs i n []
  | next {j k u v : Nat} {ys : List (Chunk V A)} {chunk : Chunk V A}
      (prior : Suffix line src i n xs j k ys)
      (page : Page line src (xs ++ ys) j k u v chunk) :
      Suffix line src i n xs u v (ys ++ [chunk])

variable {j k : Nat} {ys : List (Chunk V A)} {m : Material}

theorem Suffix.run (tail : Suffix line src i n xs j k ys) (prior : Run line src i n xs) :
    Run line src j k (xs ++ ys) := by
  induction tail with
  | start => simpa using prior
  | next _ page ih => simpa only [List.append_assoc] using Run.next ih page

/-- A run already supplies every page for installation from birth.
No checkpoint selection or second interpretation is required. -/
theorem Run.from_birth (run : Run line src i n xs) :
    Suffix line src 0 0 [] i n xs := by
  induction run with
  | birth => exact .start
  | next _ page ih => exact .next ih page

private theorem advance_failed (source : Source B V A) (chunk : Chunk V A) :
    advance source none chunk = none := by
  unfold advance applyChunk
  induction chunk with
  | nil => rfl
  | cons _ _ ih => exact ih

/-- The sealed root uses one sample of the ledger. Absorption requires
the same mark and member and a later or equal logical version. -/
theorem outstanding_absorb (db : Nat) {early through : Nat} (le : early ≤ through)
    (ledger : Ledger) (ds : List Closure) :
    outstanding db through ledger (outstanding db early ledger ds) =
      outstanding db through ledger ds := by
  apply (outstanding_restart_iff db early db through ledger ledger ds).mpr
  intro d _ hit
  obtain ⟨e, member, paid⟩ := List.any_eq_true.mp hit
  refine List.any_eq_true.mpr ⟨e, member, ?_⟩
  simp only [pays, Bool.and_eq_true, decide_eq_true_eq, and_assoc] at paid ⊢
  exact ⟨paid.1, Nat.le_trans paid.2.1 le, paid.2.2⟩

private theorem change_owed {db table : Nat} {before after : Material} {c : Change}
    (ran : change db table before c = some after) : after.owed = before.owed := by
  obtain ⟨v, cmd⟩ := c
  cases cmd with
  | catalog r =>
    simp only [change] at ran
    split at ran <;> cases ran <;> rfl
  | offload r =>
    cases h : Cold.replayCold db table before.catalog v r <;>
      simp [change, h] at ran
    subst after
    rfl
  | pin child cap =>
    simp only [change] at ran
    split at ran <;> cases ran <;> rfl
  | release _ | unchanged => cases ran; rfl

/-- Pin and catalog changes may fail, and new pins retain a held image.
They cannot themselves discharge birth debt. Project only after success. -/
private theorem advance_owed (source : Source B V A) (items : Chunk V A)
    {before after : Material} {through : Nat}
    (bound : ∀ item ∈ items, item.version ≤ through)
    (ran : advance source (some before) items = some after) :
    outstanding source.db through source.ledger after.owed =
      outstanding source.db through source.ledger before.owed := by
  induction items generalizing before with
  | nil =>
    change some before = some after at ran
    cases ran
    rfl
  | cons item rest ih =>
    change advance source ((change source.db source.table before
      ⟨item.version, item.command.getD .unchanged⟩).bind (fun next =>
        some { next with owed := outstanding source.db item.version source.ledger next.owed }))
      rest = some after at ran
    cases h : change source.db source.table before ⟨item.version, item.command.getD .unchanged⟩ with
    | none =>
      rw [h] at ran
      change advance source none rest = some after at ran
      rw [advance_failed] at ran
      contradiction
    | some next =>
      rw [h] at ran
      have tail := ih (before := { next with
        owed := outstanding source.db item.version source.ledger next.owed })
        (fun i hi => bound i (List.mem_cons_of_mem _ hi)) ran
      exact tail.trans ((outstanding_absorb source.db (bound item (by simp)) source.ledger
        next.owed).trans (congrArg (outstanding source.db through source.ledger) (change_owed h)))

/-- The writer filters opening.root.owed at the mapped sealed end.
No need to assume an independently matching closing queue. Even an
empty suffix still requires the final filter. -/
theorem replay_boundary (source : Source B V A) (base : Material × Directory A)
    (chunks : List (Chunk V A)) {through : Nat} {result : Material × Directory A}
    (bound : ∀ item ∈ chunks.flatten, item.version ≤ through)
    (ran : replay source base chunks = some result) :
    outstanding source.db through source.ledger result.1.owed =
      outstanding source.db through source.ledger base.1.owed := by
  unfold replay at ran
  rw [← show advance source (some base.1) chunks.flatten =
      chunks.foldl (advance source) (some base.1) by
        unfold advance applyChunk
        rw [List.foldl_flatten]] at ran
  cases h : advance source (some base.1) chunks.flatten with
  | none => rw [h] at ran; contradiction
  | some m =>
    rw [h] at ran
    cases ran
    exact advance_owed source _ bound h

/-- Derive the placement only on the successful arm of the material fold.
A later page cannot repair a refused command. -/
theorem Suffix.place (tail : Suffix line src i n xs j k ys)
    (root : Placement line src store i n xs s) (binding : Binding store)
    (ok : materialize src (xs ++ ys) = some m) :
    Placement line src store j k (xs ++ ys) ⟨m, Retained.project (events (xs ++ ys))⟩ := by
  induction tail generalizing m with
  | start =>
    rw [List.append_nil] at ok ⊢
    obtain ⟨_, mat, rows⟩ := root.sound binding
    rw [Option.some.inj (ok.symm.trans mat), ← rows]
    exact root
  | @next j k u v zs chunk prev page ih =>
    rw [← List.append_assoc] at ok ⊢
    have step : advance src (materialize src (xs ++ zs)) chunk = some m := by
      simpa only [materialize, List.foldl_append, List.foldl_cons, List.foldl_nil] using ok
    cases h : materialize src (xs ++ zs) with
    | none => rw [h, advance_failed] at step; contradiction
    | some before =>
      rw [h] at step
      have placed := Placement.next (m := m) (ih h) page step
      simpa [events, List.flatten_append, Retained.project] using placed

/-- The actual read and the decoded suffix determine the installed output,
including the refusal arm. Publication authority is unnecessary for replay. -/
theorem Suffix.installed (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m) :
    Run line src j k (xs ++ ys) ∧
    replay src read.view ys = (materialize src (xs ++ ys)).map
      (fun result => (result, directory (Retained.project (events (xs ++ ys))))) ∧
    (events ys).foldl Directory.step read.view.2 = directory (Retained.project (events (xs ++ ys))) := by
  refine ⟨tail.run prior, ?_, ?_⟩
  · rw [replay_eq pub binding read folded]
    unfold full replay
    rw [directory_suffix _ (coherent [])] <;> rfl
  · rw [pub.opened binding read]
    change (events ys).foldl Directory.step (directory (Retained.project (events xs))) = _
    rw [directory_suffix _ (coherent _), ← Retained.checkpoint]
    simp [events, List.flatten_append]

/-- The caller gets no observation on material failure. An unavailable
lookup or a redacted hit is an observation of a successfully opened image. -/
theorem Suffix.observe (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (q : Retained.Query) (duration : Nat) (available caughtUp : Bool) :
    (replay src read.view ys).map (fun p => p.2.observe q duration available caughtUp) =
      (materialize src (xs ++ ys)).map (fun _ =>
        Retained.observe (Retained.project (events (xs ++ ys))) q duration available caughtUp) := by
  rw [(tail.installed pub binding read prior folded).2.1]
  cases materialize src (xs ++ ys) with
  | none => rfl
  | some _ => exact congrArg some (observe_directory _ (coherent _) q duration available caughtUp)

theorem Suffix.miss (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (request : Retained.Request) (duration : Nat) (available caughtUp : Bool) :
    (replay src read.view ys).map (fun p => p.2.observe (.retry request) duration available caughtUp) =
        some .miss ↔
      (materialize src (xs ++ ys)).isSome = true ∧ available = true ∧ caughtUp = true ∧
      Retained.admissible (Retained.project (events (xs ++ ys))) request.slot ∧
      ∀ tx, Retained.Event.tx tx ∈ events (xs ++ ys) → request.slot ≠ tx.request.slot := by
  rw [tail.observe pub binding read prior folded]
  cases materialize src (xs ++ ys) with
  | none => simp
  | some _ =>
    simpa using retry_miss_iff _ (tail.run prior).journal.ordered request duration available caughtUp

/-- Only controls ordered after this occurrence can hide its comparison body. -/
def masks (tx : Retained.Tx A) : Retained.Event A → Bool
  | .erase u => tx.units.contains u
  | .restore cap last => decide (cap < tx.pos ∧ tx.pos ≤ last)
  | .tx _ | .floor _ => false

theorem preserve_row (tx : Retained.Tx A) (es : List (Retained.Event A))
    (s : Retained.State A) (body : Option (Retained.Tx A))
    (found : s.rows tx.request.slot = some ⟨tx.pos, tx.time, body⟩)
    (source : body = none ∨ body = some tx) :
    (es.foldl Retained.step s).rows tx.request.slot =
      some ⟨tx.pos, tx.time, if es.any (masks tx) then none else body⟩ := by
  induction es generalizing s body with
  | nil => exact found
  | cons e es ih =>
    have next : (Retained.step s e).rows tx.request.slot =
        some ⟨tx.pos, tx.time, if masks tx e then none else body⟩ := by
      cases e with
      | floor => exact found
      | tx other =>
        by_cases same : tx.request.slot = other.request.slot
        · have blocked : ¬ Retained.admissible s other.request.slot := by
            rw [← same]
            simp [Retained.admissible, found]
          simp [Retained.step, blocked, found, masks]
        · by_cases fresh : Retained.admissible s other.request.slot <;>
            simp [Retained.step, fresh, same, found, masks]
      | erase u =>
        rcases source with rfl | rfl <;> cases h : tx.units.contains u <;>
          simp [Retained.step, Retained.redact, found, masks, Option.filter]
      | restore cap last =>
        rcases source with rfl | rfl <;> by_cases h : cap < tx.pos ∧ tx.pos ≤ last <;>
          simp [Retained.step, Retained.redact, found, masks, Option.filter, h]
    rw [List.foldl_cons, ih _ _ next (by split; exact .inl rfl; exact source)]
    rw [List.any_cons]
    cases masks tx e <;> cases es.any (masks tx) <;> rfl

theorem ordered_row (front back : List (Retained.Event A)) (tx : Retained.Tx A)
    (legal : orderedEvents (Retained.project []) (front ++ .tx tx :: back)) :
    (Retained.project (front ++ .tx tx :: back)).rows tx.request.slot =
      some ⟨tx.pos, tx.time, if back.any (masks tx) then none else some tx⟩ := by
  have rest := ((ordered_append _ front (.tx tx :: back)).mp legal).2
  change Retained.admissible (Retained.project front) tx.request.slot ∧ _ at rest
  rw [Retained.checkpoint, List.foldl_cons]
  exact preserve_row tx back _ (some tx) (by simp [Retained.step, rest.1]) (.inr rfl)

theorem absorbed_row (es : List (Retained.Event A)) (legal : orderedEvents (Retained.project []) es)
    (tx : Retained.Tx A) (member : Retained.Event.tx tx ∈ es) :
    ∃ body, (Retained.project es).rows tx.request.slot = some ⟨tx.pos, tx.time, body⟩ ∧
      (body = none ∨ body = some tx) := by
  obtain ⟨front, back, rfl⟩ := List.append_of_mem member
  exact ⟨_, ordered_row front back tx legal, by split; exact .inl rfl; exact .inr rfl⟩

/-- The suffix determines disclosure even for a refusal. A bounded deadline
needs no point read. A perpetual deadline still needs the recorded time. -/
theorem absorbed_lookup (es : List (Retained.Event A)) (legal : orderedEvents (Retained.project []) es)
    (request : Retained.Request) (duration : Nat) (available caughtUp : Bool)
    (tx : Retained.Tx A) (member : Retained.Event.tx tx ∈ es) (same : request.slot = tx.request.slot) :
    ∃ front back : List (Retained.Event A), es = front ++ .tx tx :: back ∧
      Retained.observe (Retained.project es) (.retry request) duration available caughtUp =
        (if !caughtUp then .behind else
         if Retained.reached (Retained.project es).floor tx.request.slot.horizon then .expired else
         if !available then .unavailable else
         if Retained.lapsed (Retained.project es).floor tx.request.slot tx.time duration then .expired else
         if back.any (masks tx) then .unverifiable tx.pos else Retained.compareBody (.retry request) tx) := by
  obtain ⟨front, back, rfl⟩ := List.append_of_mem member
  refine ⟨front, back, rfl, ?_⟩
  cases h : back.any (masks tx) <;>
    simp [Retained.observe, Retained.Query.slot, same, ordered_row front back tx legal, h]

theorem absorbed_retry (es : List (Retained.Event A)) (legal : orderedEvents (Retained.project []) es)
    (request : Retained.Request) (duration : Nat) (available caughtUp : Bool)
    (tx : Retained.Tx A) (member : Retained.Event.tx tx ∈ es) (same : request.slot = tx.request.slot) :
    Retained.observe (Retained.project es) (.retry request) duration available caughtUp ≠ .miss ∧
    ∀ p d, Retained.observe (Retained.project es) (.retry request) duration available caughtUp =
      .original p d → request = tx.request ∧ p = tx.pos ∧ d = tx.decision := by
  obtain ⟨_, _, _, answer⟩ := absorbed_lookup es legal request duration available caughtUp tx member same
  constructor
  · intro miss
    exact ((retry_miss_iff es legal request duration available caughtUp).mp miss).2.2.2 tx member same
  intro p d hit
  rw [answer] at hit
  split at hit
  · contradiction
  split at hit
  · contradiction
  split at hit
  · contradiction
  split at hit
  · contradiction
  split at hit
  · contradiction
  simp only [Retained.compareBody] at hit
  split at hit
  · rename_i eq
    cases hit
    exact ⟨eq, rfl, rfl⟩
  · contradiction

/-- For a replay through physical slot n, compare the requested journal
cut with n, never with the transaction version or the poll index.
The point service supplies keys and the ordered suffix supplies masking. -/
theorem Placement.readable_retry (placed : Placement line src store i n xs s) (binding : Binding store)
    (front back : List (Retained.Event A)) (tx : Retained.Tx A)
    (splitHistory : events xs = front ++ .tx tx :: back)
    (duration target : Nat) (keys : List Retained.Slot) :
    (directory s.receipts).observe (.retry tx.request) duration
        (keys.contains tx.request.slot) (decide (target ≤ n)) = .original tx.pos tx.decision ↔
      target ≤ n ∧ keys.contains tx.request.slot = true ∧
      Retained.reached s.receipts.floor tx.request.slot.horizon = false ∧
      Retained.lapsed s.receipts.floor tx.request.slot tx.time duration = false ∧
      back.any (masks tx) = false := by
  obtain ⟨run, _, rows⟩ := placed.sound binding
  have legal := run.journal.ordered
  rw [splitHistory] at legal rows
  have found := ordered_row front back tx legal
  rw [← rows] at found
  rw [placed.observe binding]
  by_cases current : target ≤ n
  · cases served : keys.contains tx.request.slot <;>
      cases bounded : Retained.reached s.receipts.floor tx.request.slot.horizon <;>
      cases timed : Retained.lapsed s.receipts.floor tx.request.slot tx.time duration <;>
      cases hidden : back.any (masks tx) <;>
      simp [Retained.observe, Retained.Query.slot, current, bounded, found, timed,
        hidden, Retained.compareBody]
  · simp [Retained.observe, current]

/-- A replacement judges the turn at its installed predecessor.
The suffix may include arbitrary other grants, including a restock.
Even a newly selected result cannot replace the original recorded refusal or empty arm. -/
theorem Placement.original_turn (placed : Placement line src store i n xs s) (binding : Binding store)
    (front back : List (Retained.Event A)) (tx : Retained.Tx A)
    (splitHistory : events xs = front ++ .tx tx :: back)
    (t : Retained.Turn A) (same : t.request.slot = tx.request.slot) :
    let d := directory s.receipts
    let answer : Retained.Observation A :=
      if Retained.reached d.floor tx.request.slot.horizon then .expired
      else if Retained.lapsed d.floor tx.request.slot tx.time t.retention then .expired
      else if back.any (masks tx) then .unverifiable tx.pos
      else if t.request = tx.request then .original tx.pos tx.decision else .conflict
    d.lookup t.request.slot = some ⟨tx.pos, tx.time,
      if back.any (masks tx) then none else some ⟨tx.request, tx.decision, tx.units⟩⟩ ∧
    d.observe (.retry t.request) t.retention true true = answer ∧
    Retained.judge s.receipts t =
      (if t.pending.any (Retained.joins t.request.slot) then .join
       else if !t.ready s.receipts then
         (if Retained.reached d.floor tx.request.slot.horizon then .answer .expired else .unavailable)
       else .answer answer) ∧
    ∀ next, Retained.judge s.receipts t ≠ .append next := by
  intro d answer
  obtain ⟨run, _, rows⟩ := placed.sound binding
  have legal := run.journal.ordered
  rw [splitHistory] at legal rows
  have found := ordered_row front back tx legal
  rw [← rows] at found
  have observed : Retained.observe s.receipts (.retry t.request) t.retention true true = answer := by
    cases masked : back.any (masks tx) <;>
      simp [answer, d, directory, Retained.observe, Retained.Query.slot, same, found, masked,
        Retained.compareBody]
  have occupied : answer ≠ .miss := by
    rw [← observed, rows]
    exact (absorbed_retry _ legal t.request t.retention true true tx (by simp) same).1
  refine ⟨?_, (placed.observe binding _ _ _ _).trans observed, ?_, ?_⟩
  · cases masked : back.any (masks tx) <;> simp [d, directory, same, found, keep, masked]
  · unfold Retained.judge
    rw [same, ← observed]
    rw [← observed] at occupied
    cases prior : Retained.observe s.receipts (.retry t.request) t.retention true true
    all_goals first | rfl | exact False.elim (occupied prior)
  · intro next appended
    obtain ⟨_, _, req, _, _, _, _, _, fresh⟩ := Retained.judge_append _ _ _ appended
    have empty := fresh.1.2
    rw [← req, same, found] at empty
    contradiction

/-- At a ready retry the new result, grant and application reads do not
select the answer. Full equality is required even with identical canonical bytes. -/
theorem Placement.live_retry (placed : Placement line src store i n xs s) (binding : Binding store)
    (front back : List (Retained.Event A)) (tx : Retained.Tx A)
    (splitHistory : events xs = front ++ .tx tx :: back)
    (t : Retained.Turn A) (same : t.request.slot = tx.request.slot)
    (alone : t.pending.any (Retained.joins t.request.slot) = false)
    (ready : t.ready s.receipts = true)
    (bounded : Retained.reached s.receipts.floor tx.request.slot.horizon = false)
    (live : Retained.lapsed s.receipts.floor tx.request.slot tx.time t.retention = false)
    (visible : back.any (masks tx) = false) :
    (t.request = tx.request →
      Retained.judge s.receipts t = .answer (.original tx.pos tx.decision)) ∧
    (t.request.canonical ≠ tx.request.canonical →
      Retained.judge s.receipts t = .answer .conflict) := by
  have verdict := (placed.original_turn binding front back tx splitHistory t same).2.2.1
  simp [alone, ready, directory, bounded, live, visible] at verdict
  constructor
  · intro identical
    simpa [identical] using verdict
  · intro changed
    have different : t.request ≠ tx.request := fun h => changed (congrArg Retained.Request.canonical h)
    simpa [different] using verdict

theorem absent_rows (es : List (Retained.Event A)) (r : Retained.State A) (k : Retained.Slot)
    (empty : r.rows k = none) (unused : ∀ tx, Retained.Event.tx tx ∈ es → k ≠ tx.request.slot) :
    (es.foldl Retained.step r).rows k = none := by
  induction es generalizing r with
  | nil => exact empty
  | cons e es ih =>
    refine ih (Retained.step r e) ?_ (fun tx h => unused tx (List.mem_cons_of_mem _ h))
    cases e with
    | tx tx =>
      have other := unused tx (List.mem_cons_self ..)
      by_cases ok : Retained.admissible r tx.request.slot <;> simp [Retained.step, ok, other, empty]
    | floor _ => exact empty
    | erase _ | restore _ _ => simp [Retained.step, Retained.redact, empty]

/-- At the same predecessor, derive the miss from the absence of an order.
An ordinary unrecorded refusal leaves the slot free for a subsequent turn. -/
theorem Placement.fresh_turn (placed : Placement line src store i n xs s) (binding : Binding store)
    (t : Retained.Turn A)
    (unused : ∀ tx, Retained.Event.tx tx ∈ events xs → t.request.slot ≠ tx.request.slot)
    (live : Retained.reached s.receipts.floor t.request.slot.horizon = false)
    (alone : t.pending.any (Retained.joins t.request.slot) = false)
    (ready : t.ready s.receipts = true) :
    (directory s.receipts).observe (.retry t.request) t.retention true true = .miss ∧
    Retained.judge s.receipts t =
      match Retained.checkWindow s.receipts t with
      | .expired => .answer .expired
      | .tooLong => .tooLong
      | .valid =>
        match t.result with
        | none => .unrecorded
        | some decision => .append ⟨t.request, t.grant, t.assigned, decision, t.units, t.sample⟩ := by
  have empty : s.receipts.rows t.request.slot = none := by
    rw [(placed.sound binding).2.2]
    exact absent_rows _ (Retained.project []) _ rfl unused
  have miss : Retained.observe s.receipts (.retry t.request) t.retention true true = .miss := by
    simp [Retained.observe, Retained.Query.slot, live, empty]
  exact ⟨(placed.observe binding _ _ _ _).trans miss, by simp [Retained.judge, alone, ready, miss]; rfl⟩

/-- A point reader consumes already selected events.
It cannot validate grants for other slots.
A reached bounded horizon absorbs the row even for status. -/
def Directory.focus (d : Directory A) (k : Retained.Slot) :
    Option Core.Time × Option (Entry A) :=
  (d.floor, if Retained.reached d.floor k.horizon then none else d.lookup k)

def Directory.atSlot (k : Retained.Slot) (v : Option Core.Time × Option (Entry A)) :
    Directory A :=
  ⟨v.1, fun j => if j = k then v.2 else none⟩

def Directory.advanceSlot (k : Retained.Slot) (v : Option Core.Time × Option (Entry A))
    (e : Retained.Event A) :=
  ((Directory.atSlot k v).step e).focus k

private theorem Directory.step_floor (d : Directory A) (e : Retained.Event A) :
    (d.step e).floor = match e with
      | .floor t => some (max t (d.floor.getD t))
      | _ => d.floor := by
  cases e with
  | tx tx =>
    simp only [Directory.step, directory, Retained.step]
    split <;> rfl
  | floor _ | erase _ | restore _ _ => rfl

private theorem Directory.step_lookup (x y : Directory A) (k : Retained.Slot)
    (floor : x.floor = y.floor) (row : x.lookup k = y.lookup k) (e : Retained.Event A) :
    (x.step e).lookup k = (y.step e).lookup k := by
  cases e with
  | tx tx =>
    by_cases same : k = tx.request.slot
    · subst k
      have guard : Retained.admissible (annotate x (Retained.project [])) tx.request.slot ↔
          Retained.admissible (annotate y (Retained.project [])) tx.request.slot := by
        simp only [Retained.admissible, annotate, floor, row]
      simp only [Directory.step, directory, Retained.step, guard]
      split <;> simp [annotate, row]
    · by_cases hx : Retained.admissible (annotate x (Retained.project [])) tx.request.slot <;>
        by_cases hy : Retained.admissible (annotate y (Retained.project [])) tx.request.slot <;>
          simp only [Directory.step, directory, Retained.step, hx, hy, ite_true, ite_false,
            ite_eq_right same] <;> simp [annotate, row]
  | floor _ | erase _ | restore _ _ =>
    simp only [Directory.step, directory, Retained.step, Retained.redact, annotate, row]

theorem Directory.focus_step (d : Directory A) (k : Retained.Slot) (e : Retained.Event A) :
    Directory.advanceSlot k (d.focus k) e = (d.step e).focus k := by
  let x := Directory.atSlot k (d.focus k)
  have floor : x.floor = d.floor := rfl
  have next : (x.step e).floor = (d.step e).floor := by
    rw [Directory.step_floor, Directory.step_floor, floor]
  change (x.step e).focus k = _
  unfold Directory.focus
  rw [next]
  cases passed : Retained.reached d.floor k.horizon with
  | true =>
    have later : Retained.reached (d.step e).floor k.horizon = true :=
      Retained.reached_step (annotate d (Retained.project [])) _ e passed
    simp [later]
  | false =>
    have row : x.lookup k = d.lookup k := by
      simp [x, Directory.atSlot, Directory.focus, passed]
    rw [Directory.step_lookup x d k floor row e]

theorem Directory.focus_future (d : Directory A) (k : Retained.Slot)
    (es : List (Retained.Event A)) :
    es.foldl (Directory.advanceSlot k) (d.focus k) = (es.foldl Directory.step d).focus k := by
  induction es generalizing d with
  | nil => rfl
  | cons e es ih => rw [List.foldl_cons, List.foldl_cons, Directory.focus_step, ih]

theorem Directory.focus_observe (d : Directory A) (q : Retained.Query)
    (es : List (Retained.Event A)) (duration : Nat) (available caughtUp : Bool) :
    (Directory.atSlot q.slot (es.foldl (Directory.advanceSlot q.slot) (d.focus q.slot))).observe
      q duration available caughtUp =
    (es.foldl Directory.step d).observe q duration available caughtUp := by
  rw [Directory.focus_future]
  cases passed : Retained.reached (es.foldl Directory.step d).floor q.slot.horizon <;>
    simp [Directory.observe, annotate, Retained.observe, Directory.atSlot, Directory.focus, passed]

/-- The selected slot's guard survives every cut.
Legality of the incoming stream still belongs to the full predecessor. -/
theorem Directory.focus_permits (d : Directory A) (tx : Retained.Tx A)
    (es : List (Retained.Event A)) :
    (Directory.atSlot tx.request.slot
      (es.foldl (Directory.advanceSlot tx.request.slot) (d.focus tx.request.slot))).permits (.tx tx) ↔
      (es.foldl Directory.step d).permits (.tx tx) := by
  rw [permits_iff_miss _ tx 0, permits_iff_miss _ tx 0]
  exact iff_of_eq (congrArg (fun answer : Retained.Observation A => answer = .miss)
    (d.focus_observe (.retry tx.request) es 0 true true))

/-- Remove one entry without changing the floor or any other slot.
This tests the joint reader and admission interface, not the serial head. -/
def Directory.without (d : Directory A) (k : Retained.Slot) : Directory A :=
  { d with lookup := fun j => if j = k then none else d.lookup j }

theorem Directory.retire_expired (d : Directory A) (k : Retained.Slot) :
    d.joint = (d.without k).joint ↔
      Retained.reached d.floor k.horizon = true ∨ d.lookup k = none := by
  constructor
  · intro same
    have status := congrArg Prod.fst (Option.some.inj
      ((Directory.cuts_iff _ _).mp same [] trivial (.status k) 0))
    cases passed : Retained.reached d.floor k.horizon with
    | true => exact .inl rfl
    | false =>
      right
      cases found : d.lookup k with
      | none => rfl
      | some entry =>
        cases body : entry.body <;>
          simp [Directory.observe, Retained.observe, Retained.Query.slot,
            annotate, Directory.without, passed, found, body, Retained.compareBody] at status
  · intro safe
    apply (Directory.replace_iff _ _).mpr
    refine ⟨fun x y => ∀ j, x.focus j = y.focus j, ?_, ?_⟩
    · intro j
      by_cases eq : j = k
      · subst j
        rcases safe with h | h <;> simp [Directory.focus, Directory.without, h]
      · simp [Directory.focus, Directory.without, eq]
    intro x y same
    constructor
    · rintro ⟨q, n, available, caught⟩
      have answer := x.focus_observe q [] n available caught
      rw [same q.slot, y.focus_observe] at answer
      have floor : x.floor = y.floor := congrArg Prod.fst (same q.slot)
      have row := congrArg Prod.snd (same q.slot)
      have work : x.unconsumed q.slot = y.unconsumed q.slot := by
        cases passed : Retained.reached y.floor q.slot.horizon with
        | true => simp [Directory.unconsumed, floor, passed]
        | false =>
          simp only [Directory.focus, floor, passed, Bool.false_eq_true, ite_false] at row
          simp only [Directory.unconsumed, floor, passed, row]
      change y.observe q n available caught = x.observe q n available caught at answer
      simp only [Directory.probe, answer, work]
    · intro e _ j
      rw [← Directory.focus_step, ← Directory.focus_step, same j]

/-- A selected transaction at another slot leaves this inquiry intact.
The selection itself still needs the full predecessor. -/
theorem observe_after_competitor (s : Retained.State A) (h : Coherent s)
    (next : Retained.Tx A) (q : Retained.Query) (other : q.slot ≠ next.request.slot)
    (duration : Nat) (available caughtUp : Bool) :
    ((directory s).step (.tx next)).observe q duration available caughtUp =
      Retained.observe s q duration available caughtUp := by
  rw [directory_step _ h, observe_directory _ (coherent_step h _)]
  have floor : (Retained.step s (.tx next)).floor = s.floor := by
    dsimp only [Retained.step]
    split <;> rfl
  unfold Retained.observe
  rw [floor, Retained.different_slot s next q.slot other]

/-- At a fixed readable cut a position-only marker answers status.
The precise extra information needed for retry is the lapse comparison at this policy.
See masked_distinctions for two histories where it differs. -/
theorem marker_retry_iff (x y : Directory A) (r : Retained.Request) (p : Core.Pos)
    (a b : Core.Time) (duration : Nat)
    (left : x.lookup r.slot = some ⟨p, a, none⟩) (right : y.lookup r.slot = some ⟨p, b, none⟩)
    (floor : x.floor = y.floor) (live : Retained.reached x.floor r.slot.horizon = false) :
    x.observe (.status r.slot) duration true true = .unverifiable p ∧
    y.observe (.status r.slot) duration true true = .unverifiable p ∧
    (x.observe (.retry r) duration true true = y.observe (.retry r) duration true true ↔
      Retained.lapsed x.floor r.slot a duration = Retained.lapsed x.floor r.slot b duration) := by
  cases ha : Retained.lapsed x.floor r.slot a duration <;>
    cases hb : Retained.lapsed x.floor r.slot b duration <;>
      simp [Directory.observe, annotate, Retained.observe, Retained.Query.slot, left, right,
        ← floor, live, ha, hb]

/-- The trusted bounded floor suffices even after row collection.
An in-flight join may still delay the reply, independently of point-read readiness. -/
theorem expired_turn (r : Retained.State A) (t : Retained.Turn A)
    (passed : Retained.reached r.floor t.request.slot.horizon = true) :
    Retained.judge r t =
      (if t.pending.any (Retained.joins t.request.slot) then .join else .answer .expired) := by
  have expired := (Retained.expired_without_row r [] (.retry t.request) t.retention true passed).1
  change Retained.observe r (.retry t.request) t.retention true true = .expired at expired
  cases ready : t.ready r <;> simp [Retained.judge, expired, passed, ready]

/-- An original in the protected prefix need never be supplied to the
operational suffix reader again. Failure to install supplies no observation. -/
theorem Suffix.absorbed (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (request : Retained.Request) (duration : Nat) (available caughtUp : Bool)
    (tx : Retained.Tx A) (member : Retained.Event.tx tx ∈ events xs)
    (same : request.slot = tx.request.slot) :
    let answer := (replay src read.view ys).map (fun p =>
      p.2.observe (.retry request) duration available caughtUp)
    answer = (materialize src (xs ++ ys)).map (fun _ =>
      Retained.observe (Retained.project (events (xs ++ ys))) (.retry request) duration available caughtUp) ∧
    answer ≠ some .miss ∧ ∀ p d, answer = some (.original p d) →
      request = tx.request ∧ p = tx.pos ∧ d = tx.decision := by
  have inside : Retained.Event.tx tx ∈ events (xs ++ ys) := by
    rw [show events (xs ++ ys) = events xs ++ events ys by simp [events, List.flatten_append]]
    exact List.mem_append.mpr (.inl member)
  have result := absorbed_retry _ (tail.run prior).journal.ordered request duration available caughtUp tx inside same
  dsimp only
  rw [tail.observe pub binding read prior folded]
  refine ⟨rfl, ?_⟩
  cases materialize src (xs ++ ys) with
  | none => simp
  | some _ => simpa only [Option.map_some, ne_eq, Option.some.injEq] using result

/-- On a live, complete read the retained row determines the answer in
both directions. The original decision includes recorded refusals.
An erasure or undo keeps its position and time but suppresses comparison. -/
theorem Suffix.retained (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (request : Retained.Request) (duration : Nat)
    (tx : Retained.Tx A) (member : Retained.Event.tx tx ∈ events xs)
    (same : request.slot = tx.request.slot)
    (bounded : Retained.reached (Retained.project (events (xs ++ ys))).floor tx.request.slot.horizon = false)
    (live : Retained.lapsed (Retained.project (events (xs ++ ys))).floor tx.request.slot tx.time duration = false) :
    let answer := (replay src read.view ys).map (fun p => p.2.observe (.retry request) duration true true)
    let rows := (events ys).foldl Directory.step read.view.2
    (rows.lookup request.slot = some ⟨tx.pos, tx.time, none⟩ ∧
      answer = (materialize src (xs ++ ys)).map (fun _ => .unverifiable tx.pos)) ∨
    (rows.lookup request.slot = some ⟨tx.pos, tx.time, some ⟨tx.request, tx.decision, tx.units⟩⟩ ∧
      answer = (materialize src (xs ++ ys)).map (fun _ => Retained.compareBody (.retry request) tx)) := by
  have inside : Retained.Event.tx tx ∈ events (xs ++ ys) := by
    rw [show events (xs ++ ys) = events xs ++ events ys by simp [events, List.flatten_append]]
    exact List.mem_append.mpr (.inl member)
  obtain ⟨body, found, source⟩ := absorbed_row _ (tail.run prior).journal.ordered tx inside
  dsimp only
  rw [tail.observe pub binding read prior folded, (tail.installed pub binding read prior folded).2.2]
  rcases source with rfl | rfl
  · left
    simp [directory, same, found, keep, Retained.observe, Retained.Query.slot, bounded, live]
  · right
    simp [directory, same, found, keep, Retained.observe, Retained.Query.slot, bounded, live]

/-- A trusted bounded horizon is decided before row I/O. Perpetual
lapse needs the original row time, even where the body was erased. -/
theorem Suffix.unavailable (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (request : Retained.Request) (duration : Nat) (available caughtUp : Bool) :
    (replay src read.view ys).map (fun p => p.2.observe (.retry request) duration available caughtUp) =
        some .unavailable ↔
      (materialize src (xs ++ ys)).isSome = true ∧ caughtUp = true ∧
      Retained.reached (Retained.project (events (xs ++ ys))).floor request.slot.horizon = false ∧
      available = false := by
  rw [tail.observe pub binding read prior folded]
  cases materialize src (xs ++ ys) with
  | none => simp
  | some _ =>
    cases caughtUp <;> cases available <;>
      cases h : Retained.reached (Retained.project (events (xs ++ ys))).floor request.slot.horizon <;>
      simp [Retained.observe, Retained.Query.slot, h]
    cases row : (Retained.project (events (xs ++ ys))).rows request.slot with
    | none => simp
    | some entry =>
      cases htime : Retained.lapsed (Retained.project (events (xs ++ ys))).floor request.slot entry.time duration with
      | true => simp [htime]
      | false =>
        cases b : entry.body with
        | none => simp [htime, b]
        | some original =>
          simp only [htime, b, Retained.compareBody, Bool.false_eq_true, ite_false]
          split <;> simp

/-- The selected end is independent of the last delivered page.
A usable shorter prefix still cannot answer the requested lookup. -/
theorem Suffix.short_read (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (q : Retained.Query) (duration : Nat) (available : Bool) {target : Nat} (short : k < target) :
    (replay src read.view ys).map (fun p => p.2.observe q duration available (decide (target ≤ k))) =
      (materialize src (xs ++ ys)).map (fun _ => Retained.Observation.behind) := by
  rw [tail.observe pub binding read prior folded]
  simp [Retained.observe, Nat.not_le.mpr short]

/-- A hot-to-hot CAS on this timeline. The end, certificate and successor
genesis are outputs of the transition. A roll alone confers no new tenure. -/
structure Election (line : Log.Logkeeper.Timeline H d0 key states) (t old new : Nat) : Prop where
  install : HistoryStep H d0 (states t) (line.prefixAt t).tenure (line.prefixAt t).sync
    (states (t+1)) (line.prefixAt (t+1)).tenure (line.prefixAt (t+1)).sync
  before : (states t).head = .hot old
  changed : old ≠ new
  after : (states (t+1)).head = .hot new

theorem Election.cut {t old new : Nat} (e : Election line t old new) (inj : ChainInjective H) :
    ∃ (sr : SealRec Nat) (g : Genesis Nat W),
      (states (t+1)).sealed old = some sr ∧ (states (t+1)).gen new = some g ∧
      Cert (states t) old sr.F sr.E ∧ Replicated (states t) old sr.E ∧
      g.base = sr.E + 1 ∧ sr.E = (states (t+1)).frontier ∧
      ∀ p, Committed (states t) old p → p ≤ sr.E := by
  have fresh := (line.interval (Nat.le_succ t)).hot_fresh inj (line.prefixAt t).rooted.syncTrace.reachable
    e.before e.after e.changed
  obtain ⟨_, sr, g, hs, hg, cert, rep, base, _, bound, _⟩ :=
    HistoryStep.recovered_history inj (line.prefixAt t).rooted e.install
      (line.interval (Nat.le_refl (t+1))) e.before fresh e.after
  have head := (reachable_inv inj (line.prefixAt (t+1)).rooted.syncTrace.reachable).head_ok
  unfold HeadOk at head
  rw [e.after] at head
  obtain ⟨other, found, start⟩ := head.2.2.1
  have same := Option.some.inj (hg.symm.trans found)
  subst other
  exact ⟨sr, g, hs, hg, cert, rep, base, Nat.succ.inj (base.symm.trans start), bound⟩

/-- Use the same ordered occurrence for the recovered result and the application
projection. The latter counts each operation even if its bytes repeat.
A point read may fail after the root opened. Only a completed read set
can supply the key, including a key whose point history is empty. -/
theorem Suffix.successor_lookup (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (request : Retained.Request) (duration target : Nat) (keys : List Retained.Slot)
    (tx : Retained.Tx A) (member : Retained.Event.tx tx ∈ events (xs ++ ys))
    (same : request.slot = tx.request.slot) :
    let es := events (xs ++ ys)
    let held := keys.contains request.slot
    let current := decide (target ≤ k)
    let answer := ((replay src read.view ys).map (fun pair =>
      pair.2.observe (.retry request) duration held current)).getD .unavailable
    (∀ (E : Type) (writes : A → List E), (Retained.replayMutations writes es).filter
      (fun pair => decide (pair.1.request.slot = tx.request.slot)) = Retained.mutations writes tx) ∧
    ∃ front back : List (Retained.Event A), es = front ++ .tx tx :: back ∧
      answer = ((materialize src (xs ++ ys)).map (fun _ =>
        if !current then Retained.Observation.behind else
        if Retained.reached (Retained.project es).floor tx.request.slot.horizon then .expired else
        if !held then .unavailable else
        if Retained.lapsed (Retained.project es).floor tx.request.slot tx.time duration then .expired else
        if back.any (masks tx) then .unverifiable tx.pos else Retained.compareBody (.retry request) tx)).getD
          .unavailable := by
  have legal := (tail.run prior).journal.ordered
  obtain ⟨front, back, splitAt, exactAnswer⟩ := absorbed_lookup _ legal request duration
    (keys.contains request.slot) (decide (target ≤ k)) tx member same
  dsimp only
  refine ⟨fun _ writes => ordered_mutations legal writes member, front, back, splitAt, ?_⟩
  rw [tail.observe pub binding read prior folded, exactAnswer]

/-- The selected root and checked suffix determine the joint summary
even when the caller later changes retention or asks about release.
Material failure cannot expose a detached receipt directory. -/
theorem Suffix.summary (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (future : List (Retained.Event A)) :
    (replay src read.view ys).map (fun pair =>
      (pair.1.owed, (future.foldl Directory.step pair.2).joint)) =
    (materialize src (xs ++ ys)).map (fun result =>
      (result.owed, (directory (Retained.project (events (xs ++ ys) ++ future))).joint)) := by
  rw [(tail.installed pub binding read prior folded).2.1, Retained.checkpoint,
    ← directory_suffix _ (coherent _)]
  cases materialize src (xs ++ ys) <;> rfl

/-- Fixed physical selection and successful material replay. For the
receipt and birth-work observers the next checkpoint must expose just
the residual reader and the ordered survivors. The empty continuation
inspects those survivors before any later payment. Held catalogs remain
separate. No claim is made for a failed or unpublished root. -/
theorem Suffix.selected_summary (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    {result : Material} (installed : materialize src (xs ++ ys) = some result)
    {through : Nat} (bound : ∀ item ∈ ys.flatten, item.version ≤ through)
    (replacement : Directory A) (queue : List Closure) :
    let actual := directory (Retained.project (events (xs ++ ys)))
    let survivors := outstanding src.db through src.ledger result.owed
    let pay := fun ds (sample : Nat × Ledger) => outstanding src.db sample.1 sample.2 ds
    ((∃ other, (events ys).foldlM (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step)
        replacement = some other ∧ actual.joint = other.joint) ∧
      ∀ samples : List (Nat × Ledger), samples.foldl pay survivors = samples.foldl pay queue) ↔
    (RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step replacement (events ys) ∧
      ∀ path : List (Retained.Event A),
        RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step actual path →
        ∀ q n, (path.foldl Directory.step actual).probe (q, n, true, true) =
          (path.foldl Directory.step ((events ys).foldl Directory.step replacement)).probe
            (q, n, true, true)) ∧
      (read.view.1.owed.filter fun d =>
        !((firstResolution src.db src.ledger d src.ledger.entries).any
          (fun v => decide (v ≤ through)))) = queue := by
  intro actual survivors pay
  have ran : replay src read.view ys = some (result, actual) := by
    rw [(tail.installed pub binding read prior folded).2.1, installed]
    rfl
  have paid : survivors = outstanding src.db through src.ledger read.view.1.owed :=
    replay_boundary src read.view ys bound ran
  have indexed : (read.view.1.owed.filter fun d =>
      !((firstResolution src.db src.ledger d src.ledger.entries).any
        (fun v => decide (v ≤ through)))) =
      outstanding src.db through src.ledger read.view.1.owed := by
    simp only [resolved_by, outstanding]
  rw [Directory.selected_iff, indexed, ← paid]
  exact and_congr Iff.rfl ⟨fun h => h [], fun eq samples => congrArg (samples.foldl pay) eq⟩

/-- The decoder projects exact (protection, generation) pairs from the
    original request and the recorded applied branch, never from a later
    directory body. Control events can mask a body but cannot undo a close. -/
def selectedCloses (arm : Retained.Request → A → List (Nat × Nat))
    (es : List (Retained.Event A)) : List (Nat × Nat) :=
  es.flatMap fun e => match e with
    | .tx tx => match tx.decision with
      | .applied a => arm tx.request a
      | .refused _ | .sourcesRetired => []
    | .erase _ | .restore .. | .floor _ => []

open RTDB.Erase.Ledger in
theorem Suffix.generation_summary (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (future : List (Retained.Event A)) (arm : Retained.Request → A → List (Nat × Nat))
    (p : Nat) (birth : List (Nat × Nat)) :
    let checkpoint := generationFloor (closesFor p (birth ++ selectedCloses arm (events xs)))
    let raises := generationFloor (closesFor p (selectedCloses arm (events ys)))
    (replay src read.view ys).map (fun pair =>
      ((pair.1.owed, (future.foldl Directory.step pair.2).joint), max checkpoint raises)) =
    (materialize src (xs ++ ys)).map (fun result =>
      ((result.owed, (directory (Retained.project (events (xs ++ ys) ++ future))).joint),
       generationFloor (closesFor p (birth ++ selectedCloses arm (events (xs ++ ys)))))) := by
  have split : selectedCloses arm (events (xs ++ ys)) =
      selectedCloses arm (events xs) ++ selectedCloses arm (events ys) := by
    simp [selectedCloses, events, List.flatten_append, List.flatMap_append]
  dsimp only
  rw [split, ← List.append_assoc birth]
  rw [checkpoint_join p (birth ++ _) _]
  have result := tail.summary pub binding read prior folded future
  cases h : replay src read.view ys <;> cases f : materialize src (xs ++ ys) <;>
    simp [h, f] at result ⊢ <;> exact result

/-- A new suffix order implies a vacant checkpoint slot, even if its
mutation bytes equal a previous slot's. The converse needs a real turn. -/
theorem Suffix.new_order (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs)
    (duration : Nat) (tx : Retained.Tx A) (member : Retained.Event.tx tx ∈ events ys) :
    read.view.2.observe (.retry tx.request) duration true true = .miss ∧
    ∀ (E : Type) (writes : A → List E), (Retained.replayMutations writes (events ys)).filter
      (fun pair => decide (pair.1.request.slot = tx.request.slot)) = Retained.mutations writes tx := by
  have legal := (tail.run prior).journal.ordered
  rw [show events (xs ++ ys) = events xs ++ events ys by simp [events, List.flatten_append]] at legal
  have suffix := ((ordered_append _ _ _).mp legal).2
  refine ⟨?_, fun _ writes => ordered_mutations suffix writes member⟩
  obtain ⟨front, back, eq⟩ := List.append_of_mem member
  rw [eq] at suffix
  obtain ⟨before, next⟩ := (ordered_append _ front (.tx tx :: back)).mp suffix
  change Retained.admissible (front.foldl Retained.step (Retained.project (events xs)))
      tx.request.slot ∧ _ at next
  have free := (vacant_excludes _ front before _ next.1).1
  rw [pub.opened binding read]
  change (directory (Retained.project (events xs))).observe (.retry tx.request) duration true true = .miss
  rw [← permits_iff_miss _ tx duration, directory_permits]
  exact free

/-- At a declared loss the frontier comes from the declaration.
At equality the retained journal still identifies the occurrence.
Above it even an identical byte string cannot complete the requested read. -/
theorem Suffix.loss_cut (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    {t segment p : Nat} {loss : LostRec Nat B} (inj : ChainInjective H)
    (lost : (states t).lost segment = some loss) (earlier : j ≤ t)
    (within : k ≤ (states t).frontier) (positive : 0 < p)
    (request : Retained.Request) (duration : Nat) (available : Bool) :
    (states t).frontier = loss.through ∧
    (p ≤ k → ∀ {frame group} {tx : Retained.Tx A},
      openSlot src.basis src.openFrame (loss.root p, p) = some frame →
      streamEvents src.basis src.codec.events frame = some group →
      Retained.Event.tx tx ∈ group → Retained.Event.tx tx ∈ events (xs ++ ys)) ∧
    (loss.through < p →
      (replay src read.view ys).map (fun pair =>
        pair.2.observe (.retry request) duration available (decide (p ≤ k))) =
        (materialize src (xs ++ ys)).map (fun _ => Retained.Observation.behind)) := by
  have reached := (line.prefixAt t).rooted.syncTrace.reachable
  obtain ⟨_, cut, kept, _⟩ := loss_rpo inj reached lost
  refine ⟨cut, ?_, ?_⟩
  · intro covered frame group tx opened decoded inside
    refine journal_member (tail.run prior).journal inj earlier ?_ positive covered ?_ decoded inside
    · intro other record declared
      exact Nat.le_trans within (Nat.le_of_eq (loss_rpo inj reached declared).2.1)
    · rw [(kept p positive (Nat.le_trans covered (Nat.le_trans within (Nat.le_of_eq cut)))).1]
      exact opened
  · intro above
    exact tail.short_read pub binding read prior folded (.retry request) duration available
      (Nat.lt_of_le_of_lt (Nat.le_trans within (Nat.le_of_eq cut)) above)

/-- A requested occurrence at a loss cut cannot turn into a miss
through replacement. Only the covered branch needs a physical opening.
A short read stays behind, including between this reader and the loss
frontier. Material failure exposes no directory at all. -/
theorem Suffix.loss_replacement (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    {t segment p : Nat} {loss : LostRec Nat B} (inj : ChainInjective H)
    (lost : (states t).lost segment = some loss) (earlier : j ≤ t)
    (within : k ≤ (states t).frontier) (positive : 0 < p)
    (tx : Retained.Tx A) (duration : Nat) (available : Bool)
    (opened : p ≤ k → ∃ frame group,
      openSlot src.basis src.openFrame (loss.root p, p) = some frame ∧
      streamEvents src.basis src.codec.events frame = some group ∧
      Retained.Event.tx tx ∈ group)
    (replacement : Directory A)
    (admit : RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step replacement (events ys))
    (reads : ∀ path : List (Retained.Event A),
      RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step
        (directory (Retained.project (events (xs ++ ys)))) path →
      ∀ q n, (path.foldl Directory.step (directory (Retained.project (events (xs ++ ys))))).probe
        (q, n, true, true) =
        (path.foldl Directory.step ((events ys).foldl Directory.step replacement)).probe
          (q, n, true, true)) :
    ∃ other, (events ys).foldlM (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step)
      replacement = some other ∧
      let answer := (materialize src (xs ++ ys)).map (fun _ =>
        other.observe (.retry tx.request) duration available (decide (p ≤ k)))
      answer ≠ some .miss ∧
      (loss.through < p → answer =
        (materialize src (xs ++ ys)).map (fun _ => Retained.Observation.behind)) := by
  let actual := directory (Retained.project (events (xs ++ ys)))
  obtain ⟨other, ran, same⟩ :=
    (Directory.selected_iff actual replacement (events ys)).mpr ⟨admit, reads⟩
  have probes := Directory.all_probes (x := actual) (y := other)
    ((Directory.cuts_iff actual other).mp same [] trivial)
  have obs := congrArg Prod.fst (Option.some.inj
    (probes (.retry tx.request, duration, available, decide (p ≤ k))))
  have eq : (replay src read.view ys).map (fun pair =>
      pair.2.observe (.retry tx.request) duration available (decide (p ≤ k))) =
      (materialize src (xs ++ ys)).map (fun _ =>
        other.observe (.retry tx.request) duration available (decide (p ≤ k))) := by
    rw [(tail.installed pub binding read prior folded).2.1]
    cases materialize src (xs ++ ys) with
    | none => rfl
    | some _ => exact congrArg some obs
  obtain ⟨_, kept, behind⟩ := tail.loss_cut pub binding read prior folded inj lost earlier
    within positive tx.request duration available
  refine ⟨other, ran, ?_, fun above => eq.symm.trans (behind above)⟩
  intro miss
  obtain ⟨_, _, caught, _, excludes⟩ :=
    (tail.miss pub binding read prior folded tx.request duration available
      (decide (p ≤ k))).mp (eq.trans miss)
  have covered := of_decide_eq_true caught
  obtain ⟨frame, group, physical, decoded, member⟩ := opened covered
  exact excludes tx (kept covered physical decoded member) rfl

/-- The timeline interval contains every intervening installation and
may include interrupted opens. Only the final reader needs to have opened.
Coverage compares physical positions before mapping into stream versions. -/
theorem Suffix.successors (tail : Suffix line src i n xs j k ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    {t stop old current p : Nat} (inj : ChainInjective H)
    (later : t ≤ stop) (seen : i ≤ stop)
    (before : (states t).head = .hot old) (after : (states stop).head = .hot current)
    (changed : old ≠ current) (committed : Committed (states t) old p)
    (positive : 0 < p) (covered : p ≤ ref.through)
    {frame : Core.Framed V} {group : List (Retained.Event A)} {tx : Retained.Tx A}
    (opened : openSlot src.basis src.openFrame ((states t).log old p, p) = some frame)
    (lowered : streamEvents src.basis src.codec.events frame = some group)
    (inside : Retained.Event.tx tx ∈ group)
    (request : Retained.Request) (duration : Nat) (keys : List Retained.Slot) (target : Nat)
    (same : request.slot = tx.request.slot) :
    let available := keys.contains request.slot
    let answer := (replay src read.view ys).map (fun pair =>
      pair.2.observe (.retry request) duration available (decide (target ≤ k)))
    p ≤ (states stop).frontier ∧ history (states stop) p = (states t).log old p ∧
    frame.pos = p ∧ src.basis.version p = some tx.pos ∧ Retained.Event.tx tx ∈ events xs ∧
    (answer ≠ some .miss ∧ ∀ pos d, answer = some (.original pos d) →
      request = tx.request ∧ pos = tx.pos ∧ d = tx.decision) ∧
    ∃ front back : List (Retained.Event A), events (xs ++ ys) = front ++ .tx tx :: back ∧
      answer.getD .unavailable = ((materialize src (xs ++ ys)).map (fun _ =>
        if !(decide (target ≤ k)) then Retained.Observation.behind else
        if Retained.reached (Retained.project (events (xs ++ ys))).floor tx.request.slot.horizon then .expired else
        if !available then .unavailable else
        if Retained.lapsed (Retained.project (events (xs ++ ys))).floor tx.request.slot tx.time duration then .expired else
        if back.any (masks tx) then .unverifiable tx.pos else Retained.compareBody (.retry request) tx)).getD
          .unavailable := by
  obtain ⟨bound, bytes⟩ := (line.interval later).hot_committed inj
    (line.prefixAt t).rooted.syncTrace.reachable before after changed committed positive
  have pos : frame.pos = p := (openSlot_exact opened).1
  have mapped := streamEvents_mapped lowered inside
  rw [pos] at mapped
  have cut : ref.through = n := by rw [pub.emitted]; exact pub.through
  rw [cut] at covered
  have member := journal_member prior.journal inj seen (by
    intro S loss lost
    have done := ((reachable_inv inj (line.prefixAt stop).rooted.syncTrace.reachable).lost_ok S loss lost).1
    rw [after] at done
    contradiction) positive covered (by rw [bytes]; exact opened) lowered inside
  have whole : Retained.Event.tx tx ∈ events (xs ++ ys) := by
    rw [show events (xs ++ ys) = events xs ++ events ys by simp [events, List.flatten_append]]
    exact List.mem_append_left _ member
  exact ⟨bound, bytes, pos, mapped, member,
    (tail.absorbed pub binding read prior folded request duration (keys.contains request.slot)
      (decide (target ≤ k)) tx member same).2,
    (tail.successor_lookup pub binding read prior folded request duration target keys tx whole same).2⟩

private theorem join_slots (state : Sys Nat W B X) {a b : Nat} (le : a ≤ b) :
    historySlots state 0 a ++ historySlots state a b = historySlots state 0 b := by
  unfold historySlots
  apply Logkeeper.Catalog.Factors.coverage_resume (history state) 0 b
  · simp <;> omega
  · intro i hi
    simp [List.getElem_range', Nat.add_comm]
  · intro i hi
    simp [List.getElem_range', Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]

private theorem mapped_append {α β : Type} (f : α → Option β) (front back : List α)
    {out : List β} (ok : front.mapM f = some out) :
    (front ++ back).mapM f = (back.mapM f).map (fun rest => out ++ rest) := by
  induction front generalizing out with
  | nil => simp at ok; subst out; simp
  | cons x xs ih =>
    cases a : f x with
    | none => simp [List.mapM_cons, a] at ok
    | some y =>
      cases b : xs.mapM f with
      | none => simp [List.mapM_cons, a, b] at ok
      | some zs =>
        simp [List.mapM_cons, a, b] at ok
        subst out
        cases c : back.mapM f <;> simp [List.mapM_cons, a, ih b, c]

/-- The historical fold can be identified at a common later cut without
assuming identical chunk boundaries or fetching any trimmed bytes again. -/
theorem Run.retained_physical (run : Run line src i n xs) (inj : ChainInjective H)
    {t : Nat} (later : i ≤ t)
    (retained : ∀ S L, (states t).lost S = some L → n ≤ L.through) :
    ∃ frames, (historySlots (states t) 0 n).mapM (openSlot src.basis src.openFrame) = some frames ∧
      frames.mapM (src.codec.read src.basis) = some xs.flatten := by
  induction run with
  | birth => exact ⟨[], rfl, rfl⟩
  | next prior page ih =>
    cases page with
    | @checked j response le frames items read decoded legal =>
      obtain ⟨front, opened, parsed⟩ := ih (Nat.le_trans le later)
        (fun S L lost => Nat.le_trans (Nat.le_add_right _ _) (retained S L lost))
      have slots := ReadPages.occurrences (.last response) line inj later
        (target := response.after + response.records.length) rfl retained
      unfold pageFrames at read
      rw [slots] at read
      refine ⟨front ++ frames, ?_, ?_⟩
      · rw [← join_slots (states t) (Nat.le_add_right response.after response.records.length),
          mapped_append _ _ _ opened, read] <;> rfl
      · rw [mapped_append _ _ _ parsed, decoded]
        simp [List.flatten_append]

theorem Run.physical (run : Run line src i n xs) (inj : ChainInjective H)
    {t seg : Nat} (hot : (states t).head = .hot seg) (later : i ≤ t) :
    ∃ frames, (historySlots (states t) 0 n).mapM (openSlot src.basis src.openFrame) = some frames ∧
      frames.mapM (src.codec.read src.basis) = some xs.flatten := by
  apply run.retained_physical inj later
  intro S loss lost
  have done := ((reachable_inv inj (line.prefixAt t).rooted.syncTrace.reachable).lost_ok S loss lost).1
  rw [hot] at done
  contradiction

theorem Run.extension (first : Run line src i n xs) (second : Run line src j k ys)
    (inj : ChainInjective H) {t seg : Nat} (hot : (states t).head = .hot seg)
    (left : i ≤ t) (right : j ≤ t) (le : n ≤ k) :
    ∃ frames extra, (historySlots (states t) n k).mapM (openSlot src.basis src.openFrame) = some frames ∧
      frames.mapM (src.codec.read src.basis) = some extra ∧ ys.flatten = xs.flatten ++ extra := by
  obtain ⟨front, opened, parsed⟩ := first.physical inj hot left
  obtain ⟨all, read, decoded⟩ := second.physical inj hot right
  rw [← join_slots (states t) le, mapped_append _ _ _ opened] at read
  cases h : (historySlots (states t) n k).mapM (openSlot src.basis src.openFrame) with
  | none => simp [h] at read
  | some frames =>
    rw [h] at read
    have eq : front ++ frames = all := Option.some.inj read
    rw [← eq, mapped_append _ _ _ parsed] at decoded
    cases d : frames.mapM (src.codec.read src.basis) with
    | none => simp [d] at decoded
    | some extra =>
      rw [d] at decoded
      exact ⟨frames, extra, rfl, d, (Option.some.inj decoded).symm⟩

theorem material_flat (source : Source B V A) (chunks : List (Chunk V A)) :
    materialize source chunks = advance source (some source.birth) chunks.flatten := by
  unfold materialize advance applyChunk
  rw [List.foldl_flatten]

/-- Keep the ordinal across both decoders.
Membership alone cannot distinguish two identical control frames. -/
private theorem decoded_at {α β : Type} {f : α → Option β} {bytes : List α}
    {out : List β} {p : Nat} {x : α} (read : bytes.mapM f = some out)
    (atPos : bytes[p]? = some x) : ∃ y, f x = some y ∧ out[p]? = some y := by
  induction bytes generalizing out p with
  | nil => simp at atPos
  | cons a rest ih =>
    cases h : f a with
    | none => simp [List.mapM_cons, h] at read
    | some b =>
      cases r : rest.mapM f with
      | none => simp [List.mapM_cons, h, r] at read
      | some bs =>
        simp [List.mapM_cons, h, r] at read
        subst out
        cases p with
        | zero =>
          simp at atPos
          subst x
          exact ⟨b, h, rfl⟩
        | succ p =>
          simp at atPos ⊢
          exact ih r atPos

private theorem decoded_version {frame : Core.Framed V} {item : Multi.Record.Item V A Command}
    (decoded : src.codec.read src.basis frame = some item) :
    src.basis.version frame.pos = some item.version := by
  cases item with
  | tx tx ops => exact (Multi.Record.transaction decoded).1
  | control version control =>
    cases h : src.basis.version frame.pos with
    | none => simp [Multi.Record.Codec.read, h] at decoded
    | some v =>
      have ok : src.codec.interpret v frame = some (.control version control) := by
        simpa [Multi.Record.Codec.read, h] using decoded
      unfold Multi.Record.Codec.interpret at ok
      split at ok
      all_goals try split at ok
      all_goals cases ok <;> rfl

/-- Opening fixes the ordinal even if a subsequent loss prevents a second read. -/
theorem Run.version_at (run : Run line src i n xs) {p : Nat}
    {item : Multi.Record.Item V A Command} (hit : xs.flatten[p]? = some item) :
    src.basis.version (p + 1) = some item.version := by
  induction run generalizing p with
  | birth => simp at hit
  | @next _ _ _ _ priorChunks _ prior page ih =>
    simp only [List.flatten_append, List.flatten_cons, List.flatten_nil, List.append_nil] at hit
    by_cases early : p < priorChunks.flatten.length
    · rw [List.getElem?_append_left early] at hit
      exact ih hit
    rw [List.getElem?_append_right (Nat.le_of_not_gt early)] at hit
    cases page with
    | checked response _ read decoded _ =>
      let k := p - priorChunks.flatten.length
      have within := (List.getElem?_eq_some_iff.mp hit).1
      change k < _ at within
      unfold pageFrames at read
      rw [opened_length _ decoded, opened_length _ read] at within
      have slot := List.getElem?_eq_getElem within
      obtain ⟨frame, opened, located⟩ := decoded_at read slot
      obtain ⟨actual, parsed, index⟩ := decoded_at decoded located
      have same : actual = item := Option.some.inj (index.symm.trans hit)
      have pos := (openSlot_exact opened).1
      rw [List.getElem_zipIdx] at pos
      have count : priorChunks.flatten.length = response.after := prior.slot_count
      have ordinal : frame.pos = p + 1 := by
        refine pos.trans ?_
        change response.after + 1 + (p - priorChunks.flatten.length) = p + 1
        rw [← count, Nat.add_right_comm, Nat.add_sub_of_le (Nat.le_of_not_gt early)]
      rw [← ordinal, ← same]
      exact decoded_version (src := src) parsed

/-- Historical order needs no later serving observation or surviving copy. -/
theorem Run.physical_order (run : Run line src i n xs) :
    xs.flatten.map (fun item => src.basis.position item.version) =
      (List.range' 1 n).map some := by
  have size := run.slot_count
  apply List.ext_getElem
  · rw [List.length_map, List.length_map, List.length_range', size]
  intro k left right
  have inside : k < xs.flatten.length := by simpa only [List.length_map] using left
  have mapped := (src.basis.position_iff _ _).mpr
    (run.version_at (List.getElem?_eq_getElem inside))
  rw [List.getElem_map, List.getElem_map, List.getElem_range', mapped]
  simp [Nat.add_comm]

theorem Run.frontiers (run : Run line src i n xs) :
    ∃ v, src.basis.version n = some v ∧ (∀ item ∈ xs.flatten, item.version ≤ v) ∧
      (directory (Retained.project (events xs))).resumeState.lastTx =
        (Retained.project (events xs)).lastTx := by
  have size := run.slot_count
  have bound : n + src.basis.offset ≤ 18446744073709551615 := by
    by_cases empty : n = 0
    · have := src.basis.bounded
      omega
    have last : n - 1 < xs.flatten.length := by omega
    have mapped := run.version_at (List.getElem?_eq_getElem last)
    unfold StreamBasis.version at mapped
    split at mapped <;> first | contradiction | omega
  refine ⟨n + src.basis.offset, by rw [StreamBasis.version, ite_eq_left bound], ?_,
    directory_head (es := events xs) (orders := src.producer.orders) run.valid.serialized⟩
  intro item member
  obtain ⟨p, inside, rfl⟩ := List.mem_iff_getElem.mp member
  have mapped := run.version_at (List.getElem?_eq_getElem inside)
  unfold StreamBasis.version at mapped
  split at mapped
  · have := Option.some.inj mapped
    omega
  · contradiction

/-- Controls may redact the body or move a floor. Only the stamp is invariant. -/
theorem controls_lastTx (s : Retained.State A) (tail : Chunk V A)
    (controls : ∀ item ∈ tail, ∃ v c, item = .control v c) :
    ((tail.map Multi.Record.Item.events).flatten.foldl Retained.step s).lastTx = s.lastTx := by
  induction tail generalizing s with
  | nil => rfl
  | cons item rest ih =>
    obtain ⟨v, c, rfl⟩ := controls item (List.mem_cons_self ..)
    rw [List.map_cons, List.flatten_cons, List.foldl_append,
      ih _ (fun x hx => controls x (List.mem_cons_of_mem _ hx))]
    cases c with
    | erase units command =>
      rw [Multi.Record.erased_units (V := V) s v units command]
      rfl
    | _ => rfl

/-- Serialized freshness makes the final keyed item decisive even with zero writes. -/
theorem Run.latest_decision (run : Run line src i n xs) {pre tail : Chunk V A}
    {t : Retained.Tx A} {ops : List (Core.Op V)}
    (split : xs.flatten = pre ++ .tx t ops :: tail)
    (controls : ∀ item ∈ tail, ∃ v c, item = .control v c) :
    src.basis.position t.pos = some (pre.length + 1) ∧
    (directory (Retained.project (events xs))).resumeState.lastTx = some (t.pos, t.time) ∧
    (Retained.project (events xs)).lastTx = some (t.pos, t.time) := by
  have hit : xs.flatten[pre.length]? = some (.tx t ops) := by
    rw [split, List.getElem?_append_right (Nat.le_refl _), Nat.sub_self] <;> rfl
  obtain ⟨_, _, _, head⟩ := run.frontiers
  rw [head, and_self]
  refine ⟨(src.basis.position_iff _ _).mpr (run.version_at hit), ?_⟩
  have legal := run.valid
  rw [split] at legal
  obtain ⟨_, _, _, _, _, _, fresh, _⟩ := Multi.Record.original legal
  unfold events
  rw [split, List.map_append, List.flatten_append, Retained.checkpoint,
    List.map_cons, List.flatten_cons, List.foldl_append, controls_lastTx _ tail controls]
  change (Retained.step (Retained.project (pre.map Multi.Record.Item.events).flatten) (.tx t)).lastTx = _
  have vacant : Retained.admissible (Retained.project (pre.map Multi.Record.Item.events).flatten)
      t.request.slot := fresh.1
  rw [Retained.step, ite_eq_left vacant] <;> rfl

theorem historyA_frontiers (run : Run line src i 22 xs) (basis : src.basis = HistoryA.basis)
    {pre tail : Chunk V A} {t : Retained.Tx A} {ops : List (Core.Op V)}
    (split : xs.flatten = pre ++ .tx t ops :: tail) (eight : pre.length = 7)
    (controls : ∀ item ∈ tail, ∃ v c, item = .control v c) :
    HistoryA.basis.version 22 = some 62 ∧ HistoryA.basis.position t.pos = some 8 ∧
    t.pos = 48 ∧ (directory (Retained.project (events xs))).resumeState.lastTx = some (48, t.time) ∧
    (Retained.project (events xs)).lastTx = some (48, t.time) := by
  obtain ⟨pos, head, last⟩ := run.latest_decision split controls
  rw [basis, eight] at pos
  have version : some 48 = some t.pos := (HistoryA.basis.position_iff 8 t.pos).mp pos
  have eq := (Option.some.inj version).symm
  exact ⟨rfl, pos, eq, by rw [head, eq], by rw [last, eq]⟩

/-- A physical index in an installed image selects an item of the *same*
serial run that supplies its material and receipts, across page boundaries.
The Hot cut is historical evidence, not permission to serve a read. -/
theorem Placement.serial_history (placed : Placement line src store i n xs s)
    (binding : Binding store) (inj : ChainInjective H) {t seg : Nat}
    (hot : (states t).head = .hot seg) (later : i ≤ t) {p : Nat} (inside : p < n) :
    ∃ (frame : Core.Framed V), ∃ item, frame.pos = p + 1 ∧
      src.openFrame (p + 1) (history (states t) (p + 1)) = some (src.basis.coordinates, frame) ∧
      src.codec.read src.basis frame = some item ∧ xs.flatten[p]? = some item ∧
      Multi.Record.Valid src.producer (Retained.project []) xs.flatten ∧
      materialize src xs = some s.material ∧ s.receipts = Retained.project (events xs) := by
  obtain ⟨run, mat, receipts⟩ := placed.sound binding
  obtain ⟨frames, opened, parsed⟩ := run.physical inj hot later
  have within : p < (historySlots (states t) 0 n).length := by simpa [historySlots] using inside
  have slot : (historySlots (states t) 0 n)[p]? = some (history (states t) (p + 1), p + 1) := by
    rw [List.getElem?_eq_getElem within]
    simp [historySlots, List.getElem_range', Nat.add_comm]
  obtain ⟨frame, read, located⟩ := decoded_at opened slot
  obtain ⟨item, decoded, ordinal⟩ := decoded_at parsed located
  obtain ⟨pos, bytes, _⟩ := openSlot_exact read
  exact ⟨frame, item, pos, bytes, decoded, ordinal, run.valid, mat, receipts⟩

/-- A placed prefix supplies serialization. No historical sample, last grant
or positive answer is a separate input to the replacement.
The empty suffix is the immediate turn, and every rejected extension fails
the same item guard before any subsequent turn can be used. -/
theorem Placement.transaction_suffix (placed : Placement line src store i n xs s)
    (binding : Binding store) (items : Chunk V A) :
    (RTDB.Log.Contract.Replay.guarded
      (fun d item => Multi.Record.Agrees src.producer (Directory.resumeState d) item)
      (fun d item => item.events.foldl Directory.step d) (directory s.receipts) items ↔
      Multi.Record.Valid src.producer s.receipts items) ∧
    (Multi.Record.Valid src.producer s.receipts items → ∀ t,
      Retained.judge ((events [items]).foldl Directory.step (directory s.receipts)).resumeState t =
        Retained.judge ((events [items]).foldl Retained.step s.receipts) t) := by
  obtain ⟨run, _, rows⟩ := placed.sound binding
  rw [rows]
  have prior : Retained.Serialized src.producer.orders (Retained.project []) (events xs) :=
    run.valid.serialized
  refine ⟨directory_valid _ prior items, ?_⟩
  intro valid t
  have next : Retained.Serialized src.producer.orders (Retained.project [])
      (events xs ++ events [items]) := by
    apply (Retained.serialized_append _ _ _ _).mpr
    exact ⟨prior, by simpa only [Retained.project, List.foldl_nil, events, List.flatten_cons,
      List.flatten_nil, List.append_nil] using valid.serialized⟩
  rw [directory_suffix _ (coherent _), ← Retained.checkpoint]
  exact directory_judge next t

/-- Replacement can use different pages, checkpoint stores and replica boots.
Replay exactly the decoded difference, including controls that move no row.
An earlier occupied slot cannot turn into a miss or answer another payload. -/
theorem Placement.serial_extension {other : Store A D}
    (left : Placement line src store i n xs a) (right : Placement line src other j k ys b)
    (bindLeft : Binding store) (bindRight : Binding other) (inj : ChainInjective H)
    {t seg : Nat} (hot : (states t).head = .hot seg) (firstSeen : i ≤ t) (nextSeen : j ≤ t)
    (ordered : n ≤ k) :
    ∃ extra, ys.flatten = xs.flatten ++ extra ∧
      Multi.Record.Valid src.producer a.receipts extra ∧
      advance src (some a.material) extra = some b.material ∧
      b.receipts = (events [extra]).foldl Retained.step a.receipts ∧
      ∀ tx : Retained.Tx A, Retained.Event.tx tx ∈ events xs →
        ∀ request : Retained.Request, request.slot = tx.request.slot →
        ∀ duration available caughtUp,
          let answer := (directory b.receipts).observe (.retry request) duration available caughtUp
          answer ≠ .miss ∧ ∀ pos decision, answer = .original pos decision →
            request = tx.request ∧ pos = tx.pos ∧ decision = tx.decision := by
  obtain ⟨old, oldMat, oldRows⟩ := left.sound bindLeft
  obtain ⟨newRun, newMat, newRows⟩ := right.sound bindRight
  obtain ⟨_, extra, _, _, split⟩ := old.extension newRun inj hot firstSeen nextSeen ordered
  have delta : events ys = events xs ++ events [extra] := by
    unfold events
    rw [split]
    simp [List.flatten_append]
  refine ⟨extra, split, ?_, ?_, ?_, ?_⟩
  · have legal := newRun.valid
    rw [split] at legal
    rw [oldRows]
    exact ((Multi.Record.valid_append _ _ _ _).mp legal).2
  · rw [material_flat, split] at newMat
    rw [material_flat] at oldMat
    unfold advance applyChunk at oldMat newMat
    rw [List.foldl_append, oldMat] at newMat
    exact newMat
  · rw [newRows, delta, Retained.checkpoint, oldRows]
  · intro tx member request same duration available caughtUp
    simp only [right.observe bindRight]
    rw [newRows]
    apply absorbed_retry _ newRun.journal.ordered _ _ _ _ tx _ same
    rw [delta]
    exact List.mem_append_left _ member

/-- Split the installed stream at a physical cut, even inside a recovered page.
    This constructs the historical fold without a second checkpoint or a claim
    that the historical bytes can still be fetched. -/
theorem Placement.named_prefix (head : Placement line src store i n xs s)
    (binding : Binding store) {floor cut : Nat}
    (selected : Read.CutView.select floor n cut = .admitted) :
    let front := xs.flatten.take cut
    let back := xs.flatten.drop cut
    front.length = cut ∧ Multi.Record.Valid src.producer (Retained.project []) front ∧
    (∃ material, advance src (some src.birth) front = some material ∧
      advance src (some material) back = some s.material) ∧
    events xs = events [front] ++ events [back] ∧
    s.receipts = (events [back]).foldl Retained.step (Retained.project (events [front])) := by
  dsimp only
  obtain ⟨run, mat, rows⟩ := head.sound binding
  have within := ((Read.CutView.select_admitted_iff _ _ _).mp selected).2
  have split := (List.take_append_drop cut xs.flatten).symm
  have legal := run.valid
  rw [split] at legal
  have delta : events xs = events [xs.flatten.take cut] ++ events [xs.flatten.drop cut] := by
    unfold events
    conv => lhs; rw [split]
    simp only [List.map_append, List.flatten_append, List.flatten_cons, List.flatten_nil,
      List.append_nil]
  refine ⟨by rw [List.length_take, run.slot_count, Nat.min_eq_left within],
    ((Multi.Record.valid_append _ _ _ _).mp legal).1, ?_, delta, ?_⟩
  · rw [material_flat, split] at mat
    unfold advance applyChunk at mat
    rw [List.foldl_append] at mat
    change advance src (advance src (some src.birth) (xs.flatten.take cut))
      (xs.flatten.drop cut) = some s.material at mat
    cases folded : advance src (some src.birth) (xs.flatten.take cut) with
    | none => rw [folded, advance_failed] at mat; contradiction
    | some material =>
      rw [folded] at mat
      exact ⟨material, rfl, mat⟩
  · rw [rows, delta, Retained.checkpoint]

open Execution.Concurrent (Action serial) in
/-- Match only the actions through the current read. Its invocation and the
    named event prefix follow, even when intervening pages have no effects.
    A silent ordered transaction still excludes a miss at the current head.
    Neither the historical state nor the head grants disclosure authority. -/
theorem Placement.historical_read (head : Placement line src store i n xs s)
    (binding : Binding store) {floor cut : Nat}
    (selected : Read.CutView.select floor n cut = .admitted)
    {pre later : List (Action A)} {reader : Nat}
    (valid : Execution.Concurrent.Valid (pre ++ Action.order reader none :: later))
    (aligned : Execution.Concurrent.events pre = events xs) (q : Retained.Query) (duration : Nat) :
    let front := xs.flatten.take cut
    Action.invoke reader ∈ pre ∧ reader ∉ serial pre ∧
    (∀ before rest writer, pre = before ++ rest → Action.receive writer ∈ before →
      Action.invoke reader ∈ rest → writer ∈ serial before ∧ reader ∉ serial before) ∧
    (∃ named gap, pre = named ++ gap ∧ Execution.Concurrent.events named = events [front] ∧
      Execution.Concurrent.events gap = events [xs.flatten.drop cut] ∧
      (∀ available caughtUp, (directory (Retained.project (events [front]))).observe
        q duration available caughtUp = Retained.observe
          (Retained.project (Execution.Concurrent.events named)) q duration available caughtUp) ∧
      s.receipts = (Execution.Concurrent.events gap).foldl Retained.step
        (Retained.project (Execution.Concurrent.events named))) ∧
    (∀ writer (tx : Retained.Tx A),
      (Action.order writer (some (.tx tx)) ∈ pre ∨
        (Action.receive writer ∈ pre ∧
          Action.order writer (some (.tx tx)) ∈ pre ++ Action.order reader none :: later)) →
      ∀ duration available caughtUp,
        (directory s.receipts).observe (.retry tx.request) duration available caughtUp ≠ .miss) ∧
    ∀ available, Retained.reached s.receipts.floor q.slot.horizon = true →
      (directory s.receipts).observe q duration available true = .expired ∧
      ¬ Retained.admissible s.receipts q.slot := by
  dsimp only
  obtain ⟨started, absent, edge⟩ := Execution.Concurrent.read_boundary valid
  obtain ⟨_, _, _, delta, rows⟩ := head.named_prefix binding selected
  obtain ⟨named, gap, split, left, right, _, _, _, answers, _⟩ :=
    head.concurrent_cut binding (Execution.Concurrent.Valid.prefix valid) aligned delta q duration
  refine ⟨started, absent, edge, ⟨named, gap, split, left, right, answers, ?_⟩, ?_, ?_⟩
  · rw [left, right]
    exact rows
  · intro writer tx placed duration available caughtUp
    have member : Retained.Event.tx tx ∈ Execution.Concurrent.events pre := by
      rcases placed with before | ⟨done, recorded⟩
      · exact List.mem_filterMap.mpr ⟨_, before, rfl⟩
      · exact Execution.Concurrent.current_after_receipt valid done recorded
    rw [aligned] at member
    rw [head.observe binding, (head.sound binding).2.2]
    exact (absorbed_retry _ (head.sound binding).1.journal.ordered tx.request
      duration available caughtUp tx member rfl).1
  · intro available passed
    rw [head.observe binding]
    exact Retained.expired_without_row s.receipts [] q duration available passed

/-- Invert a physical opening, rather than assuming a member of the
abstract event list. The predecessor includes every preceding control. -/
theorem Placement.serial_decision (placed : Placement line src store i n xs s)
    (binding : Binding store) (inj : ChainInjective H) {t seg : Nat}
    (hot : (states t).head = .hot seg) (later : i ≤ t) {p : Nat} (inside : p < n)
    {frame : Core.Framed V} {tx : Retained.Tx A} {ops : List (Core.Op V)}
    (opened : src.openFrame (p + 1) (history (states t) (p + 1)) = some (src.basis.coordinates, frame))
    (decoded : src.codec.read src.basis frame = some (.tx tx ops)) :
    let prior := Retained.project (events [xs.flatten.take p])
    ∃ input batch, src.producer.input tx.pos = some input ∧
      (input.turn.predecessor.pos, input.turn.predecessor.time) = prior.lastTx.getD src.producer.birth ∧
      Retained.judge prior input.turn = .append tx ∧ input.turn.sample = tx.admittedAt ∧
      frame.stored.entry = .batch batch ∧ batch.ops = input.selected ∧
      Multi.Record.writesAt tx.request.slot xs.flatten = batch.ops ∧
      Retained.Event.tx tx ∈ events xs ∧
      ∀ request : Retained.Request, request.slot = tx.request.slot →
        ∀ duration available caughtUp,
          let answer := (directory s.receipts).observe (.retry request) duration available caughtUp
          answer ≠ .miss ∧ ∀ pos decision, answer = .original pos decision →
            request = tx.request ∧ pos = tx.pos ∧ decision = tx.decision := by
  intro prior
  obtain ⟨f, item, _, bytes, read, ordinal, legal, _, rows⟩ :=
    placed.serial_history binding inj hot later inside
  have eq := (Prod.mk.inj (Option.some.inj (bytes.symm.trans opened))).2
  subst f
  have kind := Option.some.inj (read.symm.trans decoded)
  subst item
  obtain ⟨bound, entry⟩ := List.getElem?_eq_some_iff.mp ordinal
  have split : xs.flatten = xs.flatten.take p ++ .tx tx ops :: xs.flatten.drop (p + 1) := by
    have parts := List.take_append_drop p xs.flatten
    rw [List.drop_eq_getElem_cons bound, entry] at parts
    exact parts.symm
  rw [split] at legal
  obtain ⟨input, issued, pred, _, made, sampled, _, chosen, _⟩ := Multi.Record.original legal
  obtain ⟨_, _, batch, recorded, _, _, _, operations⟩ := Multi.Record.transaction decoded
  have member : Retained.Event.tx tx ∈ events xs := by
    exact List.mem_flatten.mpr ⟨_, List.mem_map.mpr ⟨_, List.mem_of_getElem? ordinal, rfl⟩,
      List.mem_cons_self ..⟩
  have chosenOps := placed.selected binding (List.mem_of_getElem? ordinal)
  refine ⟨input, batch, issued, ?_, ?_, sampled, recorded, operations.symm.trans chosen.symm,
    chosenOps.trans operations, member, ?_⟩
  · simpa [prior, events, Retained.project] using pred
  · simpa [prior, events, Retained.project] using made
  · intro request same duration available caughtUp
    simp only [placed.observe binding]
    rw [rows]
    exact absorbed_retry _ (placed.sound binding).1.journal.ordered _ _ _ _ tx member same

/-- Start with a verified send, before choosing a recovery candidate.
A declared loss can end the line below this position. Even surviving bytes
do not supply an installed image, an available page or a caller reply. -/
theorem serial_packet {M C : Type}
    {plainHash : _root_.Logkeeper.Plain.HashInput C D → D}
    {sealPayload : Nat → M → B} {authentic : W → Nat → BatchSeal D → Prop}
    {expected : AppendExpectationModel D} {inputs : List (_root_.Logkeeper.Plain.Input M C)}
    {batch : BatchSeal D} {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {stepTime : Nat → Int} {fact : Fact Nat} {sent stop p : Nat}
    (line : Log.Logkeeper.Timeline H d0 key states) (inj : ChainInjective H) (le : sent ≤ stop)
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states sent)
      (line.prefixAt sent).tenure (line.prefixAt sent).sync stepTime expected inputs batch links acks fact)
    (lo : expected.atPos ≤ p + 1) (hi : p + 1 ≤ expected.lastPos) :
    _root_.Logkeeper.DurableTime.DurableAt ev.gen.members
      (fun k => ((line.prefixAt stop).sync (ev.opAt (p + 1)) k).map stepTime)
      (ev.gen.members.length / 2 + 1) (stepTime fact.time) ∧
    ((∃ loss, (states stop).lost expected.segment = some loss ∧ loss.through < p + 1 ∧
      (states stop).head = .done ∧ (states stop).frontier = loss.through) ∨
    ∃ h : p + 1 - expected.atPos < inputs.length,
      let bytes := sealPayload (p + 1) (inputs[p + 1 - expected.atPos]'h).message
      history (states stop) (p + 1) = bytes ∧
      (∀ loss, (states stop).lost expected.segment = some loss → p + 1 ≤ loss.through) ∧
      ∀ {V A : Type} {src : Source B V A} {store : Store A D} {i n seg : Nat}
        {xs : List (Chunk V A)} {s : Image A},
        Placement line src store i n xs s → Binding store → (states stop).head = .hot seg →
        i ≤ stop → p < n →
        ∃ (frame : Core.Framed V), ∃ item, frame.pos = p + 1 ∧
          src.openFrame (p + 1) bytes = some (src.basis.coordinates, frame) ∧
          src.codec.read src.basis frame = some item ∧ xs.flatten[p]? = some item ∧
          Retained.Serialized src.producer.orders (Retained.project []) (events xs) ∧
          ∀ q duration available caughtUp,
            (directory s.receipts).observe q duration available caughtUp =
              Retained.observe (Retained.project (events xs)) q duration available caughtUp) := by
  obtain ⟨_, _, _, _, slots⟩ := line.storage inj le ev
  obtain ⟨h, durable, disposition⟩ := slots (p + 1) lo hi
  refine ⟨durable, ?_⟩
  rcases disposition with ⟨bound, kept, _⟩ | ⟨loss, lost, below, terminal, frontier, _⟩
  · refine Or.inr ⟨h, kept, bound, ?_⟩
    intro V A source storage i n seg chunks image placed binding hot later inside
    obtain ⟨frame, item, pos, opened, read, ordinal, legal, _, rows⟩ :=
      placed.serial_history binding inj hot later inside
    rw [kept] at opened
    refine ⟨frame, item, pos, opened, read, ordinal, legal.serialized, ?_⟩
    intro q duration available caughtUp
    rw [placed.observe binding, rows]
  · exact Or.inl ⟨loss, lost, below, terminal, frontier⟩

/-- The first mutation is interior to the packet ending at three.
Read the placement at its own cut or a later stable observation.
The same physical ordinal survives even when the checkpoint and suffix use different chunks. -/
theorem Placement.first_packet {row : Nat → B} {source : Source B V A} {storage : Store A (List B)}
    (placed : Placement (HistoryA.line row) source storage i n xs s) (binding : Binding storage)
    (inside : 1 < n) (encode : Nat → SignedAcceptance (List B) → List UInt8) :
    ∃ (frame : Core.Framed V), ∃ item, frame.pos = 2 ∧
      source.openFrame 2 (row 2) = some (source.basis.coordinates, frame) ∧
      source.codec.read source.basis frame = some item ∧ xs.flatten[1]? = some item ∧
      Retained.Serialized source.producer.orders (Retained.project []) (events xs) ∧
      HistoryA.Reported3 row encode := by
  let stop := max i 22
  have late : 22 ≤ stop := Nat.le_max_right _ _
  have hot : (HistoryA.states row stop).head = .hot 1 := by
    rw [HistoryA.stable row (show 15 ≤ stop by omega)]
    rfl
  obtain ⟨_, _, _, _, outcome⟩ := (HistoryA.line row).writerMember HistoryA.inj
    (show 12 ≤ stop by omega) (HistoryA.evidence3 row) (HistoryA.prior3 row)
    ⟨0, show 0 < 2 by decide⟩
  rcases outcome with ⟨kept, _⟩ | ⟨_, _, _, terminal, _⟩
  · have bytes : history (HistoryA.states row stop) 2 = row 2 := kept
    obtain ⟨frame, item, pos, opened, read, located, valid, _⟩ :=
      placed.serial_history binding HistoryA.inj hot (Nat.le_max_left _ _) inside
    rw [bytes] at opened
    exact ⟨frame, item, pos, opened, read, located, valid.serialized, HistoryA.reported3 row encode⟩
  · rw [hot] at terminal
    contradiction

section RecordedPacket

open _root_.Logkeeper.WalPrefix _root_.Logkeeper.Keeper.DoubleBuffer

variable {row : Nat → B} {source : Source B V A} {storage : Store A (List B)}
  {p : Ordinary} {c : Codec}

/-- Specialize the logical projection to the two returned ordinary writes.
The application cannot substitute an encoder for the opening port. -/
theorem Placement.recorded_packet
    (placed : Placement (HistoryA.line row) source storage i n xs s) (binding : Binding storage)
    (inside : 1 < n) (port : HistoryA.PacketPort row p c) :
    ∃ (frame : Core.Framed V), ∃ item, frame.pos = 2 ∧
      source.openFrame 2 (row 2) = some (source.basis.coordinates, frame) ∧
      source.codec.read source.basis frame = some item ∧ xs.flatten[1]? = some item ∧
      Retained.Serialized source.producer.orders (Retained.project []) (events xs) ∧
      HistoryA.Recorded3 row port := by
  obtain ⟨frame, item, pos, opened, read, located, serial, _⟩ :=
    placed.first_packet binding inside (fun _ _ => p.body c)
  exact ⟨frame, item, pos, opened, read, located, serial, HistoryA.recorded3 row port⟩

/-- Use the caller's encoded image, so both placements can consume the
same returned bytes even if a page ends between the claim and the member. -/
theorem Placement.recorded_after_claim
    (placed : Placement (HistoryA.line row) source storage i n xs s) (binding : Binding storage)
    (inside : 1 < n) (port : HistoryA.PacketPort row p c) {claim : Core.Framed V}
    (first : source.openFrame 1 (row 1) = some (source.basis.coordinates, claim))
    (writer : claim.stored.entry = .claim ⟨1, .writer⟩) :
    ∃ control item, claim.pos = 1 ∧ claim.stored.entry = .claim ⟨1, .writer⟩ ∧
      source.codec.read source.basis claim = some control ∧ xs.flatten[0]? = some control ∧
      xs.flatten[1]? = some item ∧
      ∀ disk, Encoded c disk 24 (p.body c) →
          (do
            let records ← Ordinary.members c (slice disk 36 (p.body c).length)
            let member ← records.head?
            let bytes ← port.read member
            let pair ← source.openFrame member.position bytes
            source.codec.read source.basis pair.2) = some item := by
  obtain ⟨frame, item, _, opened, read, located, _, _⟩ :=
    placed.first_packet binding inside (fun _ _ => p.body c)
  let stop := max i 22
  have stable := HistoryA.stable row (t := stop) (Nat.le_trans (show 15 ≤ 22 by decide)
    (Nat.le_max_right i 22))
  have hot : (HistoryA.states row stop).head = .hot 1 := by rw [stable]; rfl
  have prior : history (HistoryA.states row stop) 1 = row 1 := by rw [stable]; rfl
  obtain ⟨f, control, pos, opening, decoded, zero, _⟩ :=
    placed.serial_history binding HistoryA.inj hot (Nat.le_max_left _ _) (show 0 < n by omega)
  change source.openFrame 1 (history (HistoryA.states row stop) 1) =
    some (source.basis.coordinates, f) at opening
  rw [prior, first] at opening
  have eq : claim = f := (Prod.mk.inj (Option.some.inj opening)).2
  subst f
  refine ⟨control, item, pos, writer, decoded, zero, located, ?_⟩
  intro disk encoded
  have members : Ordinary.members c (slice disk 36 (p.body c).length) = some [p.left, p.right] :=
    Ordinary.read_slice port.valid encoded.bytes
  rw [members]
  change ((port.read p.left).bind fun bytes =>
    (source.openFrame p.left.position bytes).bind fun pair =>
      source.codec.read source.basis pair.2) = some item
  rw [port.left, port.valid.leftPos]
  change ((source.openFrame 2 (row 2)).bind fun pair =>
    source.codec.read source.basis pair.2) = some item
  rw [opened]
  exact read

end RecordedPacket

section Reserve

open Execution.Concurrent (Action serial)
open RTDB.Query.TypedRange (OrderedGuard GuardCut validate indexed_guard_iff)

/-- Two recorded reserve turns on the same cell, in either caller order.
Controls can precede the first turn and any number of turns can intervene.
The index question is a companion observation of the reference cell at
each cut, not an extra guard accepted by the registered procedure. -/
theorem Placement.serial_reserve
    {source : Source B V (Option Int64)} {base : Store (Option Int64) D}
    {old : Image (Option Int64)} {chunks : List (Chunk V (Option Int64))}
    (placed : Placement line source base i n chunks old)
    (binding : Binding base) {cell : CounterCell} {encode : Int64 → V}
    (route : Multi.Record.ReserveInputs source.producer (Retained.project []) 2 cell encode chunks.flatten)
    {trace : List (Action (Option Int64))} (valid : Execution.Concurrent.Valid trace)
    (matchesRun : Execution.Concurrent.events trace = events chunks)
    {front middle tail : List (Retained.Event (Option Int64))}
    {first second : Retained.Tx (Option Int64)}
    (split : events chunks = front ++ (.tx first :: (middle ++ (.tx second :: tail))))
    (initial : ∀ tx, Retained.Event.tx tx ∉ front) :
    let machine := Retained.stockMachine (Retained.project []) 2
    let question : OrderedGuard := ⟨1, 2, none, 1, fun _ _ _ => true⟩
    let snapshot := fun stock : Int64 =>
      (⟨[(0, ⟨0, ⟨0, 1⟩, .put stock.toInt⟩)], 0, 0, 0, 0, fun _ => none, fun _ => 0⟩ : GuardCut)
    let prior := snapshot (machine.run front).2
    let current := snapshot (machine.run (front ++ [.tx first])).2
    first.decision = .applied (some 1) ∧ second.decision = .applied none ∧
    RTDB.Query.TypedRange.route question prior = [] ∧
    RTDB.Query.TypedRange.route question current = [(1, 0)] ∧
    validate question prior current = some false ∧
    validate question prior { current with scope := 1 } = none ∧
    (∃ pre post, trace = pre ++ post ∧ Execution.Concurrent.events pre = front ++ [.tx first] ∧
      Execution.Concurrent.events post = middle ++ (.tx second :: tail) ∧
      ∀ a b, Action.receive a ∈ pre → Action.invoke b ∈ post → b ∈ serial trace →
        a ∈ serial pre ∧ b ∈ serial post) ∧
    (∀ duration, Retained.observe (machine.run (front ++ [.tx first])).1
      (.status first.request.slot) duration true true = .original first.pos (.applied (some 1))) ∧
    ∀ {next : Store (Option Int64) D} {restored : Image (Option Int64)}
      {more : List (Chunk V (Option Int64))} {j k t seg : Nat},
      Placement line source next j k more restored → Binding next → ChainInjective H →
      (states t).head = .hot seg → i ≤ t → j ≤ t → n ≤ k →
      ∀ tx ∈ [first, second], ∀ request : Retained.Request, request.slot = tx.request.slot →
      ∀ duration available caughtUp,
        let answer := (directory restored.receipts).observe (.retry request) duration available caughtUp
        answer ≠ .miss ∧ ∀ pos decision, answer = .original pos decision →
          request = tx.request ∧ pos = tx.pos ∧ decision = tx.decision := by
  intro machine question snapshot prior current
  have legal : Retained.ReserveHistory source.producer.orders (Retained.project []) 2 (events chunks) :=
    (placed.sound binding).1.valid.reserve_history route
  have before := (Retained.last_unit_prefix legal split).1 initial
  have after := Retained.last_unit_after_tx legal split
  obtain ⟨turn, _, _, made⟩ := legal.at_tx split
  have won := (Retained.reserve_append _ _ _ turn first made).1
  rw [before] at won
  have win : first.decision = .applied (some 1) :=
    won.trans (by decide)
  have empty := (Retained.last_unit_unique legal split win).2
  have boundary : events chunks = (front ++ [.tx first]) ++ (middle ++ (.tx second :: tail)) := by
    simp only [split, List.append_assoc, List.cons_append, List.nil_append]
  obtain ⟨pre, post, actions, left, right, _, _, order, _⟩ :=
    placed.concurrent_cut binding valid matchesRun boundary (.status first.request.slot) 0
  have oldValue : prior = snapshot 2 := congrArg snapshot before
  have newValue : current = snapshot 1 := congrArg snapshot after
  refine ⟨win, empty, ?_, ?_, ?_, ?_, ⟨pre, post, actions, left, right, order⟩, ?_, ?_⟩
  · rw [oldValue]; decide_cbv
  · rw [newValue]; decide_cbv
  · have changed : validate question prior current ≠ some true := by
      intro quiet
      have pages := ((indexed_guard_iff _ _ _).mp quiet).2
      rw [oldValue, newValue] at pages
      have hl : (Query.TypedRange.page question (snapshot 2)
          (Query.TypedRange.literal question (snapshot 2))).1 = [] := by decide_cbv
      have hr : (Query.TypedRange.page question (snapshot 1)
          (Query.TypedRange.literal question (snapshot 1))).1 = [((1, 0), 0)] := by decide_cbv
      have impossible : ([] : List ((Int × Nat) × Nat)) = [((1, 0), 0)] :=
        hl.symm.trans ((congrArg Prod.fst pages).trans hr)
      cases impossible
    cases result : validate question prior current with
    | none =>
      unfold Query.TypedRange.validate RTDB.Query.TypedRange.validatePath at result
      have same : prior.scope = current.scope := rfl
      rw [ite_eq_right (show ¬ prior.scope ≠ current.scope from fun ne => ne same)] at result
      split at result <;> contradiction
    | some flag =>
      cases flag with
      | false => rfl
      | true => exact False.elim (changed result)
  · rfl
  · intro duration
    have answer := (legal.at_cut split duration).1
    rw [before] at answer
    exact answer
  · intro next restored more j k t seg replacement rebound inj hot seen later covers tx member
    obtain ⟨_, _, _, _, _, retry⟩ :=
      placed.serial_extension replacement binding rebound inj hot seen later covers
    refine retry tx ?_
    rw [split]
    simp only [List.mem_cons, List.not_mem_nil, or_false] at member
    rcases member with rfl | rfl <;> simp

end Reserve

/-- Independent openings at any two Hot frontiers along a finite history.
The endpoints may coincide and the intervening installs need no reader.
The first directory may be replaced by any jointly equivalent representation.
The guard is run on the decoded delta before comparing all future probes. -/
theorem Suffix.between_heads
    {t u firstHead secondHead stop current : Nat}
    (first : (states t).head = .hot firstHead) (second : (states u).head = .hot secondHead)
    (later : t ≤ u) (inj : ChainInjective H)
    (hot : (states stop).head = .hot current) (seen : u ≤ stop)
    {i' n' j' : Nat} {xs' ys' : List (Chunk V A)} {m' : Material}
    {store' : Store A D} {ref' : RootRef Nat D}
    (tail : Suffix line src i n xs j (states t).frontier ys)
    (pub : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (tail' : Suffix line src i' n' xs' j' (states u).frontier ys')
    (pub' : Protected line src store' i' n' ⟨m', Retained.project (events xs')⟩ ref')
    (binding' : Binding store') (read' : Opened store' ref')
    (prior' : Run line src i' n' xs') (folded' : materialize src xs' = some m')
    (left : j ≤ stop) (right : j' ≤ stop) :
    ∃ frames extra,
      (historySlots (states stop) (states t).frontier (states u).frontier).mapM
        (openSlot src.basis src.openFrame) = some frames ∧
      frames.mapM (src.codec.read src.basis) = some extra ∧
      (states u).frontier ≤ (states stop).frontier ∧
      materialize src (xs' ++ ys') = advance src (materialize src (xs ++ ys)) extra ∧
      events (xs' ++ ys') = events (xs ++ ys) ++ events [extra] ∧
      replay src read'.view ys' = (replay src read.view ys).bind (fun base => replay src base [extra]) ∧
      ∀ replacement : Directory A,
        (∀ path : List (Retained.Event A),
          RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step
            ((events ys).foldl Directory.step read.view.2) path →
          ∀ q n, (path.foldl Directory.step ((events ys).foldl Directory.step read.view.2)).probe
            (q, n, true, true) = (path.foldl Directory.step replacement).probe (q, n, true, true)) →
        ∃ reached, (events [extra]).foldlM (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step)
          replacement = some reached ∧
          ((events ys').foldl Directory.step read'.view.2).joint = reached.joint := by
  have le := ((line.interval later).hot_prefix inj
    (line.prefixAt t).rooted.syncTrace.reachable first).1
  obtain ⟨run, replay₁, rows⟩ := tail.installed pub binding read prior folded
  obtain ⟨run', replay₂, rows'⟩ := tail'.installed pub' binding' read' prior' folded'
  obtain ⟨frames, extra, opened, decoded, split⟩ := run.extension run' inj hot left right le
  have eq : events (xs' ++ ys') = events (xs ++ ys) ++ events [extra] := by
    unfold events
    rw [split]
    simp [List.flatten_append]
  have mat : materialize src (xs' ++ ys') = advance src (materialize src (xs ++ ys)) extra := by
    rw [material_flat, material_flat, split]
    unfold advance applyChunk
    rw [List.foldl_append]
  have bound := ((line.interval seen).hot_prefix inj
    (line.prefixAt u).rooted.syncTrace.reachable second).1
  refine ⟨frames, extra, opened, decoded, bound, mat, eq, ?_, ?_⟩
  · rw [replay₁, replay₂, mat, eq, Retained.checkpoint]
    cases materialize src (xs ++ ys) with
    | none => rw [advance_failed] <;> rfl
    | some result =>
      change (advance src (some result) extra).map (fun m =>
          (m, directory ((events [extra]).foldl Retained.step (Retained.project (events (xs ++ ys)))))) =
        replay src (result, directory (Retained.project (events (xs ++ ys)))) [extra]
      unfold replay
      rw [directory_suffix _ (coherent _)] <;> rfl
  intro replacement same
  have legal := run'.journal.ordered
  rw [eq] at legal
  have delta : orderedEvents (Retained.project (events (xs ++ ys))) (events [extra]) :=
    ((ordered_append _ _ _).mp legal).2
  have ran := (directory_realization _ (coherent _) _ delta).1
  rw [rows] at same
  rw [rows', eq, Retained.checkpoint]
  exact Directory.follow_joint ((Directory.cuts_iff _ _).mpr same) ran

end General

section AfterTrim

noncomputable section

abbrev Packet (V : Type) := Option (Core.Framed V)
abbrev Token (V : Type) := List (Packet V)

def emptyMaterial : Material := ⟨⟨{}, []⟩, [], []⟩

private def noLedger : Ledger := ⟨fun _ => none, []⟩

def sourceA (codec : Multi.Record.Codec V A Command) (producer : Multi.Record.Producer V A) :
    Source (Packet V) V A :=
  ⟨1, 1, emptyMaterial, noLedger, HistoryA.basis, HistoryA.openFrame, codec, producer⟩

/-- The symbolic link at each point is indexed by the authenticated record
    dictionary. The first entry starts a fresh stream on the imported basis. -/
def linkedA (after : Nat) (frames : List (Core.Framed V)) : Bool :=
  (frames.zipIdx after).all fun (f, prev) =>
    f.stored.digest == HistoryA.digest (prev + 1) &&
      (prev == 0 || f.header.prev == HistoryA.digest prev)

/-- Operational input after checking the reference and the page. No writer
    inputs, historical state, covered frames or chain preimages are arguments. -/
def resumePage (basis : StreamBasis)
    (openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V))
    (codec : Multi.Record.Codec V A Command) (advanceChunk : Option Material → Chunk V A → Option Material)
    (linked : Nat → List (Core.Framed V) → Bool) (after target : Nat)
    (base : Material × Directory A) (bytes : List B) : Option (Material × Directory A) :=
  if after + bytes.length = target then
    match pageFrames basis openFrame after bytes with
    | none => none
    | some frames =>
      if linked after frames then
        match frames.mapM (codec.read basis) with
        | none => none
        | some items =>
          (advanceChunk (some base.1) items).map fun m =>
            (m, (events [items]).foldl Directory.step base.2)
      else none
  else none

theorem resumePage_replay (source : Source B V A) (linked : Nat → List (Core.Framed V) → Bool)
    (after target : Nat) (base : Material × Directory A) (bytes : List B)
    {frames : List (Core.Framed V)} {items : Chunk V A}
    (terminal : after + bytes.length = target)
    (opened : pageFrames source.basis source.openFrame after bytes = some frames)
    (links : linked after frames = true) (decoded : frames.mapM (source.codec.read source.basis) = some items) :
    resumePage source.basis source.openFrame source.codec (advance source) linked after target base bytes =
      replay source base [items] := by
  simp only [resumePage, ite_eq_left terminal, opened, links, ite_true, decoded] <;> rfl

theorem interrupted_suffix (source : Source B V A) (linked : Nat → List (Core.Framed V) → Bool)
    (after target : Nat) (base : Material × Directory A)
    (bytes : List B) (wrong : after + bytes.length ≠ target) :
    resumePage source.basis source.openFrame source.codec (advance source) linked after target base bytes = none := by
  simp only [resumePage, ite_eq_right wrong]

/-- Use the fence end from the continuing run as the replay target.
Even a self-consistent earlier page ending at the claim or the interior
member fails this request before invoking the payload decoder. -/
theorem stale_acknowledged (row : Nat → B) (source : Source B V A)
    (linked : Nat → List (Core.Framed V) → Bool) (base : Material × Directory A)
    {later : Sys Nat Nat B Nat} {wf : _root_.Logkeeper.Ideal.Export.WriterFaithfulTenure later}
    {st : AppendOp (List B) → Nat → Option Nat} {F : Nat → Bool} {target : Nat}
    (run : HistoryRunSteps HistoryA.hash [] (HistoryA.states row 0)
      ((HistoryA.line row).prefixAt 0).tenure ((HistoryA.line row).prefixAt 0).sync later wf st)
    (cert : Cert later 1 F target) (after : Nat) (bytes : List B)
    (short : after + bytes.length < 3) :
    resumePage source.basis source.openFrame source.codec (advance source) linked after target base bytes =
      none :=
  interrupted_suffix source linked after target base bytes
    (Nat.ne_of_lt (Nat.lt_of_lt_of_le short (HistoryA.acknowledged_floor row run cert)))

section Reconstruction

variable {line : Log.Logkeeper.Timeline H d0 key states} {src : Source B V A}
  {store : Store A D} {ref : RootRef Nat D} {i n : Nat} {xs : List (Chunk V A)} {m : Material}

/-- Before any run or successful opening is available, a stale page set and a
missing page set both preclude this candidate. This says nothing about retries. -/
theorem Protected.unreadable {s : Image A} (pub : Protected line src store i n s ref)
    (binding : Binding store)
    (failed : store.lookup ref = none ∨
      store.pages (store.digest (writePages s)) ≠ some (writePages s)) :
    ¬ Nonempty (Opened store ref) := by
  rintro ⟨read⟩
  rcases failed with absent | wrong
  · have found := read.found
    rw [absent] at found
    contradiction
  · exact wrong (pub.selected binding read).2.2

private theorem split_decode {α β : Type} (f : α → Option β) (front back : List α)
    {out : List β} (ok : (front ++ back).mapM f = some out) :
    ∃ left right, front.mapM f = some left ∧ back.mapM f = some right ∧ out = left ++ right := by
  induction front generalizing out with
  | nil => exact ⟨[], out, rfl, ok, rfl⟩
  | cons x xs ih =>
    cases a : f x with
    | none => simp [List.mapM_cons, a] at ok
    | some y =>
      cases b : (xs ++ back).mapM f with
      | none => simp [List.mapM_cons, a, b] at ok
      | some zs =>
        obtain ⟨left, right, l, r, eq⟩ := ih b
        simp [List.mapM_cons, a, b] at ok
        subst out
        exact ⟨y :: left, right, by simp [List.mapM_cons, a, l], r, by simp [eq]⟩

/-- Split the operational decoder at the actual delivery boundaries.
The producer obligation is on the uninterrupted item stream, independent
of the number of pages, retries or controls without receipt events. -/
theorem ReadPages.extend_suffix (pages : ReadPages H d0 states first last after bytes limit)
    {j : Nat} {ys : List (Chunk V A)} (prior : Suffix line src i n xs j after ys)
    (later : j ≤ first) {frames : List (Core.Framed V)} {items : Chunk V A}
    (opened : pageFrames src.basis src.openFrame after bytes = some frames)
    (decoded : frames.mapM (src.codec.read src.basis) = some items)
    (legal : Multi.Record.Valid src.producer (Retained.project (events (xs ++ ys))) items) :
    ∃ zs, Suffix line src i n xs last (after + bytes.length) (ys ++ zs) ∧ zs.flatten = items := by
  induction pages generalizing j ys frames items with
  | last page =>
    exact ⟨[items], .next prior (.checked page later opened decoded legal), by simp⟩
  | @more u v w page rest bound ordered _ _ ih =>
    unfold pageFrames at opened
    rw [List.zipIdx_append] at opened
    obtain ⟨front, back, left, right, rfl⟩ := split_decode _ _ _ opened
    obtain ⟨chunk, remaining, l, r, rfl⟩ := split_decode _ _ _ decoded
    obtain ⟨valid, more⟩ := (Multi.Record.valid_append _ _ _ _).mp legal
    have step := Suffix.next prior (Page.checked (j := u) page later left l valid)
    have resumed : pageFrames src.basis src.openFrame (page.after + page.records.length) rest = some back := by
      simpa only [pageFrames, Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using right
    have nextValid : Multi.Record.Valid src.producer
        (Retained.project (events (xs ++ (ys ++ [chunk])))) remaining := by
      simpa [events, List.flatten_append, Retained.project] using more
    obtain ⟨zs, tail, same⟩ := ih step ordered resumed r nextValid
    exact ⟨chunk :: zs, by simpa [List.length_append, Nat.add_assoc] using tail,
      by rw [List.flatten_cons, same]⟩

/-- A returned image can serve only when its fetched catalog won. No successful install,
preassembled suffix, common later Hot head or preselected receipt is required.
The historical writer justifies only items that actually decode. -/
theorem Protected.resume_checked
    (base : Protected line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (pages : ReadPages H d0 states first last n bytes limit) (later : i ≤ first)
    (linked : Nat → List (Core.Framed V) → Bool) (target : Nat)
    (producer : ∀ frames items, pageFrames src.basis src.openFrame n bytes = some frames →
      frames.mapM (src.codec.read src.basis) = some items →
      Multi.Record.Valid src.producer (Retained.project (events xs)) items) :
    let result := resumePage src.basis src.openFrame src.codec (advance src) linked n target read.view bytes
    (store.register src.db n).winner ≠ some read.fetched.bytes.catalog ∨
    result = none ∨ ∃ ys material rows,
      result = some (material, rows) ∧ target ≤ limit ∧
      (store.register src.db n).winner = some read.fetched.bytes.catalog ∧
      (∀ t, ChainInjective H → last ≤ t →
        (∀ S L, (states t).lost S = some L → target ≤ L.through) →
        bytes.zipIdx (n + 1) = historySlots (states t) n target) ∧
      Suffix line src i n xs last target ys ∧
      Placement line src store last target (xs ++ ys) ⟨material, Retained.project (events (xs ++ ys))⟩ ∧
      rows = directory (Retained.project (events (xs ++ ys))) ∧
      ∀ q duration available caughtUp, rows.observe q duration available caughtUp =
        Retained.observe (Retained.project (events (xs ++ ys))) q duration available caughtUp := by
  dsimp only
  by_cases won : (store.register src.db n).winner = some read.fetched.bytes.catalog
  case neg => exact .inl won
  right
  have pub : Published line src store i n ⟨m, Retained.project (events xs)⟩ ref :=
    ⟨base, won.trans (congrArg (fun h => some (Header.catalog h)) (base.selected binding read).1)⟩
  by_cases terminal : n + bytes.length = target
  · subst target
    cases opened : pageFrames src.basis src.openFrame n bytes with
    | none => exact .inl (by simp [resumePage, opened])
    | some frames =>
      cases links : linked n frames with
      | false => exact .inl (by simp [resumePage, opened, links])
      | true =>
        cases decoded : frames.mapM (src.codec.read src.basis) with
        | none => exact .inl (by simp [resumePage, opened, links, decoded])
        | some items =>
          have baseSuffix : Suffix line src i n xs i n [] := .start
          obtain ⟨ys, tail, same⟩ := pages.extend_suffix baseSuffix later opened decoded
            (by simpa using producer frames items opened decoded)
          rw [List.nil_append] at tail
          have chunks : replay src read.view [items] = replay src read.view ys := by
            have flat : advance src (some read.view.1) ys.flatten =
                ys.foldl (advance src) (some read.view.1) := by
              unfold advance applyChunk
              rw [List.foldl_flatten]
            unfold replay
            rw [← flat]
            simp [events, same]
          rw [resumePage_replay src linked _ _ _ _ rfl opened links decoded, chunks,
            (tail.installed pub.toProtected binding read prior folded).2.1]
          cases mat : materialize src (xs ++ ys) with
          | none => exact .inl rfl
          | some result =>
            exact .inr ⟨ys, result, directory (Retained.project (events (xs ++ ys))), rfl, pages.available, won,
              fun _ inj le keep => pages.occurrences line inj le rfl keep, tail,
              tail.place (.root prior folded pub read) binding mat, rfl,
              observe_directory (Retained.project (events (xs ++ ys))) (coherent _)⟩
  · exact .inl (interrupted_suffix src linked _ _ _ _ terminal)

end Reconstruction

/-- Even at the requested length a failed link does not release a directory. -/
theorem unlinked_suffix (source : Source B V A) (linked : Nat → List (Core.Framed V) → Bool)
    (after target : Nat) (base : Material × Directory A) (bytes : List B)
    {frames : List (Core.Framed V)}
    (opened : pageFrames source.basis source.openFrame after bytes = some frames)
    (wrong : linked after frames = false) :
    resumePage source.basis source.openFrame source.codec (advance source) linked after target base bytes = none := by
  simp [resumePage, opened, wrong]

def initialA (xs : Chunk V A) : Image A :=
  ⟨emptyMaterial, Retained.project (events [xs])⟩

/-- Two symbolic X-1 page identities in the issued-object universe. The rival
    has a different catalog floor and no receipts. Header and page tags occupy
    disjoint ranges. Neither identity encodes a covered frame. -/
private def rivalA : Image A :=
  ⟨⟨⟨{floor := 41}, []⟩, [], []⟩, Retained.project []⟩

private def pageToken (p : Pages A) : Token V :=
  if p.catalog.1.floor = 0 then [none] else [none, none]

private def headerToken (h : Header (Token V)) : Token V := none :: none :: h.catalog

private def issuedA (image : Image A) : Header (Token V) :=
  ⟨3, 43, 0, pageToken (writePages image), image.material.owed⟩

variable (row : Nat → Packet V)

private def referenceA : RootRef Nat (Token V) :=
  ⟨1, 3, (HistoryA.root row).chain, [none, none, none], 0⟩

/-- A register observation independent of the packet trace. A live native flush
    would consume another slot for RootPublish. HistoryA establishes the packet
    and checkpoint API path and does not model that native publication traffic. -/
structure RegistrationA (V : Type) where
  observed : Register (Token V)
  promoted : observed.winner = some [none]

def sampleRegistration (V : Type) : RegistrationA V :=
  let staged : Register (Token V) := (Register.mk [] none []).add [none] false
  let won := staged.add [none] true
  ⟨won.add [none, none] true, rfl⟩

private def storeA (registration : Register (Token V)) (xs : Chunk V A) : Store A (Token V) where
  digest := pageToken
  hash := headerToken
  noRoot := []
  validPages p := p = writePages (initialA xs) ∨ p = writePages rivalA
  validHeader h := h = issuedA (initialA xs) ∨ h = issuedA (rivalA (A := A))
  pages key := match key with
    | [none] => some (writePages (initialA xs))
    | [none, none] => some (writePages rivalA)
    | _ => none
  lookup key :=
    if key.db = 1 ∧ key.through = 3 ∧ key.root.length = 3 then
      some ⟨⟨1, 3, (HistoryA.batch3 row).chain, issuedA (initialA xs), some (referenceA row)⟩,
        ⟨referenceA row, .committed 1 (HistoryA.batch3 row), 0⟩, none⟩
    else none
  policy := ⟨fun db e p d => db = 1 ∧ e.Installed HistoryA.hash [] (HistoryA.states row 0) p d, 3, 2⟩
  register db through :=
    if db = 1 ∧ through = 3 then registration else ⟨[], none, []⟩

/-- Fetch the catalog named by the winning register entry.
An empty register or a missing page supplies no directory. -/
def checkpointPagesA (registration : Register (Token V)) (xs : Chunk V A) : Option (Pages A) :=
  let store := storeA row registration xs
  (store.register 1 3).winner.bind store.pages

private theorem bindingA (registration : Register (Token V)) (xs : Chunk V A) : Binding (storeA row registration xs) := by
  constructor
  · intro x y hx hy eq
    rcases hx with rfl | rfl <;> rcases hy with rfl | rfl
    · rfl
    · have h := congrArg List.length eq
      exact False.elim ((by decide : (3 : Nat) ≠ 4) h)
    · have h := congrArg List.length eq
      exact False.elim ((by decide : (4 : Nat) ≠ 3) h)
    · rfl
  · intro x y hx hy eq
    rcases hx with rfl | rfl <;> rcases hy with rfl | rfl
    · rfl
    · have h := congrArg List.length eq
      exact False.elim ((by decide : (1 : Nat) ≠ 2) h)
    · have h := congrArg List.length eq
      exact False.elim ((by decide : (2 : Nat) ≠ 1) h)
    · rfl

private def protectedA (registration : Register (Token V))
    (held : registration.protects [none]) (codec : Multi.Record.Codec V A Command)
    (producer : Multi.Record.Producer V A) (xs : Chunk V A) :
    Protected (HistoryA.line row) (sourceA codec producer) (storeA row registration xs) 0 3
      (initialA xs) (referenceA row) where
  cp := HistoryA.root row
  verified := (HistoryA.«prefix» row).verified
  through := rfl
  frontier := 43
  mapped := rfl
  mask := 0
  raised := Nat.le_refl _
  bounded := Nat.zero_le _
  emitted := rfl
  canonical := Or.inl rfl
  encoded := Or.inl rfl
  registered := held

private def publishedA (registration : RegistrationA V) (codec : Multi.Record.Codec V A Command)
    (producer : Multi.Record.Producer V A) (xs : Chunk V A) :
    Published (HistoryA.line row) (sourceA codec producer)
      (storeA row registration.observed xs) 0 3 (initialA xs) (referenceA row) where
  toProtected := protectedA row registration.observed (.inl registration.promoted) codec producer xs
  won := registration.promoted

private def openedA (registration : Register (Token V)) (xs : Chunk V A) : Opened (storeA row registration xs) (referenceA row) where
  fetched := ⟨1, 3, (HistoryA.batch3 row).chain, issuedA (initialA xs), some (referenceA row)⟩
  stored := ⟨referenceA row, .committed 1 (HistoryA.batch3 row), 0⟩
  loss := none
  found := rfl
  matched := ⟨(by intro h; cases h), _, rfl, rfl, rfl, rfl, rfl, rfl⟩
  raised := Nat.le_refl _
  pages := writePages (initialA xs)
  available := rfl
  checked := rfl
  canonical := Or.inl rfl
  decoded := Or.inl rfl

theorem checkpointPagesA_selected (registration : RegistrationA V) (xs : Chunk V A) :
    checkpointPagesA row registration.observed xs = some (writePages (initialA xs)) := by
  change registration.observed.winner.bind (storeA row registration.observed xs).pages = _
  rw [registration.promoted] <;> rfl

/-- Even a faithful register restoration and the same catalog pages cannot
replace the certified object. X-8 must keep the actual lookup readable. -/
theorem restored_without_object (xs : Chunk V A) :
    let registration := (sampleRegistration V).observed
    let intact := storeA row registration xs
    let lost := { intact with lookup := fun _ => none }
    (intact.register 1 3).winner = some [none] ∧
    lost.register = intact.register ∧ lost.pages = intact.pages ∧
    Nonempty (Opened intact (referenceA row)) ∧ ¬ Nonempty (Opened lost (referenceA row)) := by
  refine ⟨rfl, rfl, rfl, ⟨openedA row (sampleRegistration V).observed xs⟩, ?_⟩
  rintro ⟨read⟩
  have absent := read.found
  cases absent

private theorem plainA (codec : Multi.Record.Codec V A Command)
    (producer : Multi.Record.Producer V A) (items : Chunk V A)
    (plain : ∀ i ∈ items, i.command = none) :
    advance (sourceA codec producer) (some emptyMaterial) items = some emptyMaterial := by
  unfold advance applyChunk
  induction items with
  | nil => rfl
  | cons item items ih =>
    simp only [List.foldl_cons, plain item List.mem_cons_self]
    exact ih fun i h => plain i (List.mem_cons_of_mem item h)

private theorem plainThree {items : Chunk V A}
    (plain : items.map Multi.Record.Item.command = [none, none, none]) :
    ∀ i ∈ items, i.command = none := by
  intro i hi
  have member : i.command ∈ items.map Multi.Record.Item.command := List.mem_map.mpr ⟨i, hi, rfl⟩
  rw [plain] at member
  simpa using member

/-- Both sides of the comparison refer to one result of the operational read.
    The installation and producer witnesses are propositions about its origin. -/
structure Surviving (src : Source (Packet V) V A) (xs ys : Chunk V A) where
  store : Store A (Token V)
  binding : Binding store
  ref : RootRef Nat (Token V)
  publication : Published (HistoryA.line row) src store 0 3 (initialA xs) ref
  selected : publication.cp = HistoryA.root row
  linked : ∃ front, pageFrames HistoryA.basis HistoryA.openFrame 0 (HistoryA.«prefix» row).records =
    some front ∧ linkedA 0 front = true
  read : Opened store ref
  prior : Run (HistoryA.line row) src 0 3 [xs]
  folded : materialize src [xs] = some emptyMaterial
  legal : Multi.Record.Valid src.producer (Retained.project (events [xs])) ys
  interpreted : ∃ back, pageFrames src.basis src.openFrame 3 (HistoryA.suffix row).records =
    some back ∧ linkedA 3 back = true ∧ back.mapM (src.codec.read src.basis) = some ys
  applied : advance src (some read.view.1) ys = some emptyMaterial

structure RecoveredA (src : Source (Packet V) V A) (xs ys : Chunk V A) : Prop where
  surviving : Nonempty (Surviving row src xs ys)

variable {row} {codec : Multi.Record.Codec V A Command} {producer : Multi.Record.Producer V A}
    {xs ys : Chunk V A}

def Surviving.rows {source : Source (Packet V) V A} (w : Surviving row source xs ys) :=
  (events [ys]).foldl Directory.step w.read.view.2

theorem Surviving.covered {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) :
    ∃ back, (historySlots (HistoryA.states row 15) 3 6).mapM (openSlot source.basis source.openFrame) =
      some back ∧ linkedA 3 back = true ∧ back.mapM (source.codec.read source.basis) = some ys := by
  obtain ⟨back, opened, links, decoded⟩ := w.interpreted
  have slots := (resumedA row (Nat.le_refl 15)).occurrences (HistoryA.line row) HistoryA.inj
    (t := 15) (target := 6) (Nat.le_refl _) rfl (by intro S L lost; cases lost)
  refine ⟨back, ?_, links, decoded⟩
  rw [← slots]
  exact opened

theorem Surviving.page {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) :
    Page (HistoryA.line row) source [xs] 0 3 15 6 ys := by
  obtain ⟨back, opened, _, decoded⟩ := w.interpreted
  exact .checked (j := 15) (HistoryA.suffix row) (Nat.zero_le _) opened decoded w.legal

theorem Surviving.suffix {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) :
    Suffix (HistoryA.line row) source 0 3 [xs] 15 6 [ys] :=
  .next (ys := []) .start w.page

theorem Surviving.placements {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) :
    Placement (HistoryA.line row) source w.store 0 3 [xs]
      ⟨w.read.view.1, annotate w.read.view.2 (Retained.project (events [xs]))⟩ ∧
    Placement (HistoryA.line row) source w.store 15 6 [xs,ys]
      ⟨emptyMaterial, Retained.project (events [xs,ys])⟩ ∧
    JournalPrefix (HistoryA.line row) source.basis source.openFrame source.codec.events
      source.producer.orders 15 6 (events [xs,ys]) := by
  have root := Placement.root w.prior w.folded w.publication w.read
  refine ⟨root, w.suffix.place root w.binding ?_, (w.suffix.run w.prior).journal⟩
  have applied := w.applied
  rw [w.publication.opened w.binding w.read] at applied
  unfold materialize
  rw [List.foldl_append]
  exact (congrArg (fun prior => advance source prior ys) w.folded).trans applied

/-- The selected pages reconstruct the very same historical prefix.
The reattachment of historical annotations adds no new receipt identity. -/
theorem Surviving.rootPlacement {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) :
    Placement (HistoryA.line row) source w.store 0 3 [xs] (initialA xs) := by
  have root := w.placements.1
  rw [w.publication.opened w.binding w.read] at root
  change Placement (HistoryA.line row) source w.store 0 3 [xs]
    ⟨emptyMaterial, annotate (directory (Retained.project (events [xs])))
      (Retained.project (events [xs]))⟩ at root
  rw [annotate_self _ (coherent _)] at root
  exact root

theorem Surviving.resumed {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) :
    replay source w.read.view [ys] = some (emptyMaterial, w.rows) :=
  congrArg (Option.map fun m => (m, w.rows)) w.applied

theorem Surviving.live {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) :
    resumePage source.basis source.openFrame source.codec (advance source) linkedA 3 6 w.read.view
      (HistoryA.suffix row).records = some (emptyMaterial, w.rows) := by
  obtain ⟨back, opened, links, decoded⟩ := w.interpreted
  have terminal : 3 + (HistoryA.suffix row).records.length = 6 := rfl
  rw [resumePage_replay source linkedA 3 6 w.read.view _ terminal opened links decoded]
  exact w.resumed

/-- The same compacted reader receives one record and then two.
Only the full response can supply the requested cut, even though the
first fragment already has a verified checkpoint through six. -/
theorem Surviving.split_install {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) :
    resumePage source.basis source.openFrame source.codec (advance source) linkedA 3 6 w.read.view
      [row 4] = none ∧
    ∃ chunks, Suffix (HistoryA.line row) source 0 3 [xs] 22 6 chunks ∧
      Placement (HistoryA.line row) source w.store 22 6 ([xs] ++ chunks)
        ⟨emptyMaterial, Retained.project (events ([xs] ++ chunks))⟩ ∧
      w.rows = directory (Retained.project (events ([xs] ++ chunks))) := by
  refine ⟨interrupted_suffix source linkedA 3 6 w.read.view [row 4] (by simp), ?_⟩
  have law : ∀ frames items, pageFrames source.basis source.openFrame 3 [row 4, row 5, row 6] = some frames →
      frames.mapM (source.codec.read source.basis) = some items →
      Multi.Record.Valid source.producer (Retained.project (events [xs])) items := by
    intro frames items opened decoded
    obtain ⟨back, read, _, parsed⟩ := w.interpreted
    have same : back = frames := Option.some.inj (read.symm.trans opened)
    subst frames
    rw [← Option.some.inj (parsed.symm.trans decoded)]
    exact w.legal
  have result := Protected.resume_checked (xs := [xs]) (m := emptyMaterial) w.publication.toProtected
    w.binding w.read w.prior w.folded (resumedA row (u := 22) (by decide)) (Nat.zero_le _) linkedA 6 law
  have live : resumePage source.basis source.openFrame source.codec (advance source) linkedA 3 6 w.read.view
      [row 4, row 5, row 6] = some (emptyMaterial, w.rows) := w.live
  dsimp only at result
  rw [live] at result
  rcases result with pending | failed | ⟨chunks, material, rows, eq, _, _, _, tail, placed, same, _⟩
  · exact False.elim (pending (w.publication.winner w.binding w.read))
  · contradiction
  · cases eq
    exact ⟨chunks, tail, placed, same⟩

/-- The selected publication and the actual suffix read determine both the winning
    catalog and the entire installed directory, including occupied redacted slots. -/
theorem Surviving.installed {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) :
    (w.store.register source.db 3).winner = some w.read.fetched.bytes.catalog ∧
    w.rows = directory (Retained.project (events [xs,ys])) := by
  exact ⟨w.publication.winner w.binding w.read,
    (w.suffix.installed w.publication.toProtected w.binding w.read w.prior w.folded).2.2⟩

/-- After a second restart the next observation can have entirely different
    availability and catch-up inputs. Rejection remains observable. -/
theorem Surviving.future {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) (warm delta : List (Retained.Event A))
    (duration : Nat) (available caughtUp : Bool) :
    Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step)
        (fun d q => some (d.observe q duration available caughtUp))
        (some (delta.foldl Directory.step (warm.foldl Directory.step w.rows))) =
      Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep orderedOk Retained.step)
        (fun s q => some (Retained.observe s q duration available caughtUp))
        (some (Retained.project (events [xs,ys] ++ warm ++ delta))) := by
  rw [w.installed.2, directory_restart]
  exact directory_future _ (coherent _) duration available caughtUp

/-- Start with the directory actually installed after trim.
A successful summary guard supplies the historical legality of the extension
and the entire next verdict, without another read of the absorbed packet. -/
theorem Surviving.transaction {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) (items : Chunk V A) (t : Retained.Turn A) :
    (RTDB.Log.Contract.Replay.guarded
      (fun d item => Multi.Record.Agrees source.producer (Directory.resumeState d) item)
      (fun d item => item.events.foldl Directory.step d) w.rows items ↔
      Multi.Record.Valid source.producer (Retained.project (events [xs,ys])) items ∧
      Retained.judge ((events [items]).foldl Directory.step w.rows).resumeState t =
        Retained.judge (Retained.project (events [xs,ys] ++ events [items])) t) := by
  obtain ⟨guard, verdict⟩ := w.placements.2.1.transaction_suffix w.binding items
  rw [w.installed.2, Retained.checkpoint]
  exact ⟨fun ok => ⟨guard.mp ok, verdict (guard.mp ok) t⟩, fun h => guard.mpr h.1⟩

/-- Build the first input from the recovered transaction head.
The reader supplies neither an old predecessor nor a successful verdict.
The caller still owns generation, the global grant and route validation. -/
theorem Surviving.first_turn {source : Source (Packet V) V A}
    (w : Surviving row source xs ys)
    (build : Option (Core.Pos × Core.Time) → Retained.Turn A) :
    let prior := Retained.project (events [xs,ys])
    w.rows.resumeState.lastTx = prior.lastTx ∧
    Retained.judge w.rows.resumeState (build w.rows.resumeState.lastTx) =
      Retained.judge prior (build prior.lastTx) := by
  intro prior
  have head : w.rows.resumeState.lastTx = prior.lastTx := by
    rw [w.installed.2]
    exact directory_head w.placements.2.2.serialized
  refine ⟨head, ?_⟩
  rw [head]
  have next := ((w.transaction [] (build prior.lastTx)).mp trivial).2
  simpa only [List.append_nil, show events ([[]] : List (Chunk V A)) = [] from rfl,
    List.foldl_nil] using next

/-- Even a producer proposing a nonempty application at a new grant
cannot obtain a second journal contribution for an occupied slot. -/
theorem Surviving.no_second_append {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) (first : Retained.Tx A)
    (ordered : Retained.Event.tx first ∈ events [xs,ys])
    (input : Multi.Record.Input V A) (same : input.turn.request.slot = first.request.slot) :
    input.append? w.rows.resumeState = none := by
  obtain ⟨before, after, splitHistory⟩ := List.append_of_mem ordered
  have blocked := (w.placements.2.1.original_turn w.binding before after first
    splitHistory input.turn same).2.2.2
  unfold Multi.Record.Input.append?
  rw [(w.first_turn (fun _ => input.turn)).2]
  cases h : Retained.judge (Retained.project (events [xs,ys])) input.turn with
  | append other => exact (blocked other h).elim
  | _ => rfl

/-- The order, not a received reply, excludes a fresh admission at the same slot.
    This also covers a decision inside the root and a later redaction in the suffix. -/
theorem Surviving.retry_not_fresh {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) (first : Retained.Tx A) (retry : Retained.Request)
    (atSlot : retry.slot = first.request.slot) (ordered : .tx first ∈ events [xs,ys])
    (duration : Nat) (available caughtUp : Bool) :
    w.rows.observe (.retry retry) duration available caughtUp ≠ .miss := by
  intro miss
  have excluded := (w.suffix.miss w.publication.toProtected w.binding w.read w.prior w.folded
    retry duration available caughtUp).mp (by
      rw [w.resumed]
      exact congrArg some miss)
  exact excluded.2.2.2.2 first ordered atSlot

/-- Recheck the producer on installed rows. The retry can be pending or
unready, and the newly ordered chunk can itself mask the original. -/
theorem Surviving.after_transaction_retry {source : Source (Packet V) V A}
    (w : Surviving row source xs ys) (items : Chunk V A)
    (accepted : RTDB.Log.Contract.Replay.guarded
      (fun d item => Multi.Record.Agrees source.producer (Directory.resumeState d) item)
      (fun d item => item.events.foldl Directory.step d) w.rows items)
    (first : Retained.Tx A) (member : .tx first ∈ events [xs,ys])
    (t : Retained.Turn A) (same : t.request.slot = first.request.slot)
    (available caughtUp : Bool) :
    let d := (events [items]).foldl Directory.step w.rows
    (∀ other, Retained.judge d.resumeState t ≠ .append other) ∧
    ∃ before after : List (Retained.Event A),
      events [xs,ys] ++ events [items] = before ++ .tx first :: after ∧
      d.observe (.retry t.request) t.retention available caughtUp =
        (if !caughtUp then .behind else
         if Retained.reached d.floor first.request.slot.horizon then .expired else
         if !available then .unavailable else
         if Retained.lapsed d.floor first.request.slot first.time t.retention then .expired else
         if after.any (masks first) then .unverifiable first.pos
         else Retained.compareBody (.retry t.request) first) := by
  intro d
  obtain ⟨valid, verdict⟩ := (w.transaction items t).mp accepted
  have legal : Retained.Serialized source.producer.orders (Retained.project [])
      (events [xs,ys] ++ events [items]) := by
    apply (Retained.serialized_append _ _ _ _).mpr
    exact ⟨(w.suffix.run w.prior).journal.serialized, by
      simpa only [Retained.project, List.foldl_nil, events, List.flatten_cons,
        List.flatten_nil, List.append_nil] using valid.serialized⟩
  have inside : .tx first ∈ events [xs,ys] ++ events [items] :=
    List.mem_append.mpr (.inl member)
  constructor
  · intro other made
    unfold d at made
    rw [verdict] at made
    obtain ⟨_, _, req, _, _, _, _, _, fresh⟩ := Retained.judge_append _ _ _ made
    obtain ⟨body, found, _⟩ := absorbed_row _ (serialized_ordered legal) first inside
    have empty := fresh.1.2
    rw [← req, same, found] at empty
    contradiction
  · unfold d
    rw [w.installed.2, directory_suffix _ (coherent _), ← Retained.checkpoint,
      observe_directory _ (coherent _)]
    exact absorbed_lookup _ (serialized_ordered legal) t.request t.retention available caughtUp
      first inside same

theorem RecoveredA.recovered {source : Source (Packet V) V A}
    (h : RecoveredA row source xs ys) :
    ∃ (base : Material × Directory A) (rows : Directory A),
      (∀ p ≤ 3, ¬ SegmentOpenable (HistoryA.states row 15) 1 p) ∧
      (∀ p, 3 < p → p ≤ 6 → SegmentOpenable (HistoryA.states row 15) 1 p) ∧
      (∃ back, (historySlots (HistoryA.states row 15) 3 6).mapM (openSlot source.basis source.openFrame) =
        some back ∧ linkedA 3 back = true ∧ back.mapM (source.codec.read source.basis) = some ys) ∧
      resumePage source.basis source.openFrame source.codec (advance source) linkedA 3 6 base
        (HistoryA.suffix row).records = some (emptyMaterial, rows) ∧
      replay source base [ys] = some (emptyMaterial, rows) ∧
      ∀ q duration available caughtUp, rows.observe q duration available caughtUp =
        Retained.observe (Retained.project (events [xs,ys])) q duration available caughtUp := by
  obtain ⟨w⟩ := h.surviving
  refine ⟨w.read.view, w.rows, fun _ hi => HistoryA.trimmed row hi,
    fun _ lo hi => HistoryA.survives row lo hi, w.covered, w.live, w.resumed, ?_⟩
  intro q duration available caughtUp
  have observed := congrFun (w.future [] [] duration available caughtUp) ([], some q)
  simpa [Logkeeper.Catalog.Factors.future] using observed

/-- The direct installation and the checkpoint reader agree before the
suffix is applied. The caller need not supply a matching history or
choose a second store for the post-trim observation. -/
theorem RecoveredA.cuts {source : Source (Packet V) V A}
    (h : RecoveredA row source xs ys) :
    ∃ store, Binding store ∧
      Placement (HistoryA.line row) source store 0 3 [xs] (initialA xs) ∧
      Placement (HistoryA.line row) source store 15 6 [xs,ys]
        ⟨emptyMaterial, Retained.project (events [xs,ys])⟩ ∧
      resumePage source.basis source.openFrame source.codec (advance source) linkedA 3 6
        (emptyMaterial, directory (initialA xs).receipts) [row 4, row 5, row 6] =
          some (emptyMaterial, directory (Retained.project (events [xs,ys]))) := by
  obtain ⟨w⟩ := h.surviving
  have live := w.live
  rw [w.publication.opened w.binding w.read, w.installed.2] at live
  exact ⟨w.store, w.binding, w.rootPlacement, w.placements.2.1, live⟩

/-- Every later full read uses the very same suffix, even when the
response arrived in fragments. No separate producer run is needed. -/
theorem RecoveredA.authenticated {source : Source (Packet V) V A}
    (h : RecoveredA row source xs ys) {t : Nat} (late : 15 ≤ t) :
    ReadPages HistoryA.hash [] (HistoryA.states row) 15 t 3 [row 4, row 5, row 6] 6 ∧
    ∀ frames, (historySlots (HistoryA.states row t) 3 6).mapM
        (openSlot source.basis source.openFrame) = some frames →
      frames.mapM (source.codec.read source.basis) = some ys ∧
      Multi.Record.Valid source.producer (initialA xs).receipts ys := by
  obtain ⟨w⟩ := h.surviving
  refine ⟨resumedA row late, ?_⟩
  intro frames opened
  rw [HistoryA.stable row late] at opened
  obtain ⟨back, read, _, decoded⟩ := w.covered
  have eq := Option.some.inj (opened.symm.trans read)
  exact ⟨eq.symm ▸ decoded, w.legal⟩

/-- The selected prefix needs no successful read of the later page.
Registration is an observation of the root register, independent of the writer report. -/
theorem checkpointA {front : List (Core.Framed V)}
    (early : pageFrames HistoryA.basis HistoryA.openFrame 0 [row 1,row 2,row 3] = some front)
    (decoded : front.mapM (codec.read HistoryA.basis) = some xs)
    (valid : Multi.Record.Valid producer (Retained.project []) xs)
    (plain : xs.map Multi.Record.Item.command = [none, none, none])
    (registration : RegistrationA V) :
    let src := sourceA codec producer
    ∃ (store : Store A (Token V)) (ref : RootRef Nat (Token V))
      (pub : Published (HistoryA.line row) src store 0 3 (initialA xs) ref),
      Binding store ∧ pub.cp = HistoryA.root row ∧ Nonempty (Opened store ref) ∧
      Run (HistoryA.line row) src 0 3 [xs] ∧ materialize src [xs] = some emptyMaterial := by
  intro src
  have first : Page (HistoryA.line row) src [] 0 0 0 3 xs :=
    .checked (j := 0) (HistoryA.«prefix» row) (Nat.le_refl _) early decoded valid
  exact ⟨storeA row registration.observed xs, referenceA row,
    publishedA row registration codec producer xs, bindingA row registration.observed xs,
    rfl, ⟨openedA row registration.observed xs⟩, .next (xs := []) .birth first,
    plainA codec producer xs (plainThree plain)⟩

/-- Choose the register schedule explicitly. The first promotion uses the
pages of this run, before the competing catalog is promoted. No independent
winner or successful inquiry is supplied by the caller. -/
theorem stagedA {front back : List (Core.Framed V)}
    (early : pageFrames HistoryA.basis HistoryA.openFrame 0 [row 1,row 2,row 3] = some front)
    (late : pageFrames HistoryA.basis HistoryA.openFrame 3 [row 4,row 5,row 6] = some back)
    (decode₁ : front.mapM (codec.read HistoryA.basis) = some xs)
    (decode₂ : back.mapM (codec.read HistoryA.basis) = some ys)
    (valid₁ : Multi.Record.Valid producer (Retained.project []) xs)
    (valid₂ : Multi.Record.Valid producer (Retained.project (events [xs])) ys)
    (plain₁ : xs.map Multi.Record.Item.command = [none, none, none])
    (plain₂ : ys.map Multi.Record.Item.command = [none, none, none])
    (links₁ : linkedA 0 front = true) (links₂ : linkedA 3 back = true) :
    ∃ w : Surviving row (sourceA codec producer) xs ys,
      let tag := w.store.digest (writePages (initialA xs))
      let staged := (Register.mk [] none []).add tag false
      w.store.register 1 3 = (staged.add tag true).add [none, none] true ∧
      tag ≠ [none, none] ∧ w.store.pages [none, none] ≠ some (writePages (initialA xs)) := by
  let reg := sampleRegistration V
  have first : Page (HistoryA.line row) (sourceA codec producer) [] 0 0 0 3 xs :=
    .checked (j := 0) (HistoryA.«prefix» row) (Nat.le_refl _) early decode₁ valid₁
  refine ⟨⟨storeA row reg.observed xs, bindingA row reg.observed xs, referenceA row,
    publishedA row reg codec producer xs, rfl, ⟨front, early, links₁⟩, openedA row reg.observed xs,
    .next (xs := []) .birth first, plainA codec producer xs (plainThree plain₁), valid₂,
    ⟨back, late, links₂, decode₂⟩, ?_⟩, rfl, ?_, ?_⟩
  · rw [(publishedA row reg codec producer xs).opened (bindingA row reg.observed xs)
      (openedA row reg.observed xs)]
    exact plainA codec producer ys (plainThree plain₂)
  · intro eq
    have bad : 1 = 2 := congrArg List.length eq
    cases bad
  · intro eq
    change some (writePages (rivalA (A := A))) = some (writePages (initialA xs)) at eq
    have bad : 41 = 0 := congrArg (fun p : Pages A => p.catalog.1.floor) (Option.some.inj eq)
    cases bad

theorem recoverA {front back : List (Core.Framed V)}
    (early : pageFrames HistoryA.basis HistoryA.openFrame 0 [row 1,row 2,row 3] = some front)
    (late : pageFrames HistoryA.basis HistoryA.openFrame 3 [row 4,row 5,row 6] = some back)
    (decode₁ : front.mapM (codec.read HistoryA.basis) = some xs)
    (decode₂ : back.mapM (codec.read HistoryA.basis) = some ys)
    (valid₁ : Multi.Record.Valid producer (Retained.project []) xs)
    (valid₂ : Multi.Record.Valid producer (Retained.project (events [xs])) ys)
    (plain₁ : xs.map Multi.Record.Item.command = [none, none, none])
    (plain₂ : ys.map Multi.Record.Item.command = [none, none, none])
    (links₁ : linkedA 0 front = true) (links₂ : linkedA 3 back = true)
    (registration : RegistrationA V) :
    RecoveredA row (sourceA codec producer) xs ys := by
  let src := sourceA codec producer
  obtain ⟨store, ref, pub, binding, selected, ⟨read⟩, prior, folded⟩ :=
    checkpointA (row := row) (codec := codec) early decode₁ valid₁ plain₁ registration
  have tail := plainA codec producer ys (plainThree plain₂)
  have opened : read.view = (emptyMaterial, directory (Retained.project (events [xs]))) :=
    pub.opened binding read
  have applied : advance src (some read.view.1) ys = some emptyMaterial := by
    rw [opened]
    exact tail
  exact ⟨⟨⟨store, binding, ref, pub, selected, ⟨front, early, links₁⟩, read, prior, folded, valid₂,
    ⟨back, late, links₂, decode₂⟩, applied⟩⟩⟩

open Multi.Record.ExampleA in
theorem recovered_example :
    RecoveredA Multi.Record.ExampleA.row
      (sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer)
      (front Command) (back Command) :=
  recoverA (row := Multi.Record.ExampleA.row)
    (codec := Multi.Record.ExampleA.codec Command) (producer := Multi.Record.ExampleA.producer)
    (front := beforeFrames) (back := afterFrames) (xs := front Command) (ys := back Command)
    early late (read_front Command) (read_back Command) (first Command) (second Command)
    rfl rfl rfl rfl (sampleRegistration Nat)

open Multi.Record.ExampleA in
/-- Exchange just the owner of the empty application at version 43.
Both decoded prefixes are legal for their own intake, with the same writes,
material and predecessor. The identical next turn distinguishes them. -/
theorem material_loses_turn :
    let other : Chunk Nat Nat :=
      [.control 41 .noop, .tx (issued 2 42 100 90) [effect 10], .tx (issued 7 43 120 90) []]
    let rival := {
      Multi.Record.ExampleA.producer with
      input := fun v =>
        if v = 43 then some (intake 7 43 42 42 100 90 120 [])
        else Multi.Record.ExampleA.producer.input v
    }
    let a := Retained.project (events [front Command])
    let b := Retained.project (events [other])
    let t := (intake 3 44 43 43 120 150 160 []).turn
    let bounded := { t.request with slot := { t.request.slot with horizon := some 150 } }
    Multi.Record.Valid Multi.Record.ExampleA.producer (Retained.project []) (front Command) ∧
    Multi.Record.Valid rival (Retained.project []) other ∧
    applyChunk 1 1 noLedger (some emptyMaterial) (front Command) = some emptyMaterial ∧
    applyChunk 1 1 noLedger (some emptyMaterial) other = some emptyMaterial ∧
    a.lastTx = b.lastTx ∧
    (directory a).focus (req 2).slot = (directory b).focus (req 2).slot ∧
    Retained.judge a t = .answer (.original 43 (.applied 43)) ∧
    Retained.judge b t = .append (issued 3 44 160 150) ∧
    Retained.judge a { t with request := { t.request with canonical := [9] } } = .answer .conflict ∧
    Retained.judge a { t with reads := none } = .unavailable ∧
    Retained.judge (Retained.step a (.floor 150)) { t with request := bounded, reads := none } =
      .answer .expired ∧
    Retained.judge (Retained.step a (.floor 150))
      { t with request := bounded, reads := none, pending := [bounded.slot] } = .join ∧
    Retained.judge (Retained.step a (.restore 42 43)) t = .answer (.unverifiable 43) := by
  exact ⟨first Command, ⟨trivial, ⟨rfl, rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl, rfl⟩, trivial⟩,
    rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

open Multi.Record.ExampleA in
/-- The first decision follows a claim.
Its physical slot is two, its version is 42, and the old slot remains
occupied after trim and installation of the three following records. -/
theorem serial_after_trim (request : Retained.Request) (same : request.slot = (req 2).slot)
    (duration : Nat) (available caughtUp : Bool) :
    let answer := (directory (Retained.project (events [front Command, back Command]))).observe
      (.retry request) duration available caughtUp
    answer ≠ .miss ∧ ∀ pos decision, answer = .original pos decision →
      request = req 2 ∧ pos = 42 ∧ decision = .applied 42 := by
  obtain ⟨w⟩ := recovered_example.surviving
  obtain ⟨earlyCut, restored, _⟩ := w.placements
  obtain ⟨_, _, _, _, _, retry⟩ := earlyCut.serial_extension restored w.binding w.binding
    HistoryA.inj (t := 15) (seg := 1) rfl (Nat.zero_le _) (Nat.le_refl _) (by decide)
  exact retry (issued 2 42 100 90) (by simp [events, front, Multi.Record.Item.events])
    request same duration available caughtUp

open Multi.Record.ExampleA in
/-- Each ordering has its own authenticated packet. Keep the claim and suffix
fixed and exchange the two owner keys along with the decoded requests. -/
def reserveRow : Bool → Nat → Packet Nat
  | false => Multi.Record.ExampleA.row
  | true => fun
    | 2 => some (batch 2 100 "3" [effect 10])
    | 3 => some (batch 3 120 "2" [])
    | n => Multi.Record.ExampleA.row n

open Multi.Record.ExampleA in
open Execution.Concurrent (Action) in
/-- A symbolic interpretation of HistoryA's actual first packet.
The put carries ten tenths of a unit. The next keyed batch has no put.
The first response is lost, the second is received. No native sender,
checkpoint publication or physical delivery is inferred from this model.
The comparison identifies actors 3 and 4 with tickets 2 and 3 respectively
only for the per-buyer write counts. Positions and request bytes differ. -/
theorem serial_reserve_reachable (reverse : Bool) :
    let winner : UInt8 := if reverse then 3 else 2
    let other : UInt8 := if reverse then 2 else 3
    ∃ (source : Source (Packet Nat) Nat (Option Int64)) (store : Store (Option Int64) (Token Nat))
      (items : Chunk Nat (Option Int64)) (cell : CounterCell) (encode : Int64 → Nat)
      (a b : Retained.Tx (Option Int64)) (trace : List (Action (Option Int64))),
      Placement (HistoryA.line (reserveRow reverse)) source store 0 3 [items] (initialA items) ∧
      Binding store ∧
      Nonempty (Multi.Record.ReserveInputs source.producer (Retained.project []) 2 cell encode [items].flatten) ∧
      Execution.Concurrent.Valid trace ∧ Execution.Concurrent.events trace = events [items] ∧
      events [items] = [.tx a, .tx b] ∧ a.request.slot ≠ b.request.slot ∧
      a.request = req winner ∧ b.request = req other ∧ a.pos = 42 ∧ b.pos = 43 ∧
      ((Retained.stockMachine (Retained.project []) 2).run (events [items])).2 = 1 ∧
      a.decision = .applied (some 1) ∧ b.decision = .applied none ∧
      trace = [.invoke 2, .invoke 3, .order winner.toNat (some (.tx a)),
        .order other.toNat (some (.tx b)), .release winner.toNat, .release other.toNat,
        .receive other.toNat] ∧ Action.receive winner.toNat ∉ trace ∧
      (directory (initialA items).receipts).observe (.retry a.request) 3600 true true =
        .original a.pos a.decision ∧
      (directory (initialA items).receipts).observe (.retry b.request) 3600 true true =
        .original b.pos b.decision ∧
      (directory (initialA items).receipts).observe (.retry (req 2)) 3600 true true =
        (if reverse then .original 43 (.applied none) else .original 42 (.applied (some 1))) ∧
      (directory (initialA items).receipts).observe
        (.retry { a.request with canonical := [9] }) 3600 true true = .conflict ∧
      ∃ (p : Multi.Record.Producer Int64 (Option Int64))
        (rs : List (Multi.Record.Item Int64 (Option Int64) Nat)),
        Multi.Record.Valid p (Retained.project []) rs ∧
        (rs.map Multi.Record.Item.events).flatten =
          Retained.raceEvents (if reverse then 4 else 3) (if reverse then 3 else 4) none ∧
        Retained.ReserveHistory p.orders (Retained.project []) 2 (rs.map Multi.Record.Item.events).flatten ∧
        (Multi.Record.writesAt (Retained.raceRequest 3).slot rs).length =
          (Multi.Record.writesAt (req 2).slot items).length ∧
        (Multi.Record.writesAt (Retained.raceRequest 4).slot rs).length =
          (Multi.Record.writesAt (req 3).slot items).length ∧
        Multi.Record.writesAt a.request.slot items = [effect 10] ∧
        Multi.Record.writesAt b.request.slot items = [] := by
  intro winner other
  let cell : CounterCell := ⟨⟨"1", "1"⟩, Vector.replicate 16 10, ⟨0, 1⟩⟩
  let encode := fun stock : Int64 => 10 * stock.toInt.toNat
  let a : Retained.Tx (Option Int64) := ⟨req winner, 42, 100, .applied (some 1), [], 90⟩
  let b : Retained.Tx (Option Int64) := ⟨req other, 43, 120, .applied none, [], 90⟩
  let trace : List (Action (Option Int64)) :=
    [.invoke 2, .invoke 3, .order winner.toNat (some (.tx a)), .order other.toNat (some (.tx b)),
      .release winner.toNat, .release other.toNat, .receive other.toNat]
  let items : Chunk Nat (Option Int64) := [.control 41 .noop, .tx a [effect 10], .tx b []]
  let turn := fun (tx : Retained.Tx (Option Int64)) (pred : Retained.Predecessor) =>
    (⟨tx.request, pred, some ⟨pred, tx.request.slot, [1, 2]⟩, [1, 2], [], tx.admittedAt,
      3600, 1000, tx.pos, tx.time, some tx.decision, []⟩ : Retained.Turn (Option Int64))
  let one : Multi.Record.Input Nat (Option Int64) := ⟨turn a ⟨1, 40, 0⟩, [effect 10], 41⟩
  let two : Multi.Record.Input Nat (Option Int64) := ⟨turn b ⟨1, 42, 100⟩, [], 42⟩
  let producer : Multi.Record.Producer Nat (Option Int64) :=
    ⟨(40, 0), fun v => if v = 42 then some one else if v = 43 then some two else none⟩
  let codec : Multi.Record.Codec Nat (Option Int64) Command :=
    ⟨fun v f => if (reserveRow reverse) f.pos ≠ some f then none else
      match v with
      | 41 => some (.control .noop)
      | 42 => some (.tx a)
      | 43 => some (.tx b)
      | _ => none⟩
  let source := sourceA codec producer
  let store := storeA (reserveRow reverse) (sampleRegistration Nat).observed items
  have valid : Multi.Record.Valid producer (Retained.project []) items := by
    cases reverse <;> exact ⟨trivial, ⟨rfl, rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl, rfl⟩, trivial⟩
  have page : Page (HistoryA.line (reserveRow reverse)) source [] 0 0 0 3 items := by
    refine .checked (j := 0) (HistoryA.«prefix» (reserveRow reverse)) (Nat.le_refl _)
      (frames := [(entry 1 (.claim ⟨1, .writer⟩)),
        batch 2 100 (if reverse then "3" else "2") [effect 10],
        batch 3 120 (if reverse then "2" else "3") []]) ?_ ?_ valid
    · cases reverse <;> rfl
    · cases reverse <;> rfl
  have placed : Placement (HistoryA.line (reserveRow reverse)) source store 0 3 [items]
      (initialA items) := .next .birth page rfl
  have route : Multi.Record.ReserveInputs producer (Retained.project []) 2 cell encode items := by
    refine ⟨1, 2, (fun key => if key = 1 then some (.inl ()) else
      if key = 2 then some (.inr (cell.table, cell.iid)) else none),
      rfl, rfl, fun _ pred _ _ => .ok (some (if pred.pos = 40 then 2 else 1)), ?_⟩
    intro left tx ops right input split issued
    cases left with
    | nil => simp [items] at split
    | cons h rest =>
      cases rest with
      | nil =>
        change [Multi.Record.Item.control 41 .noop, .tx a [effect 10], .tx b []] =
          h :: .tx tx ops :: right at split
        cases split
        change some one = some input at issued
        cases issued
        refine ⟨List.mem_cons_self .., List.mem_cons_of_mem _ (List.mem_cons_self ..), ?_, ?_⟩
        · intro key value _ opened
          cases opened
          rfl
        · intro r found _ _
          cases found
          rw [Multi.Record.select_opening]
          exact ⟨rfl, rfl⟩
      | cons h' rest =>
        cases rest with
        | nil =>
          change [Multi.Record.Item.control 41 .noop, .tx a [effect 10], .tx b []] =
            h :: h' :: .tx tx ops :: right at split
          cases split
          change some two = some input at issued
          cases issued
          refine ⟨List.mem_cons_self .., List.mem_cons_of_mem _ (List.mem_cons_self ..), ?_, ?_⟩
          · intro key value _ opened
            cases opened
            rfl
          · intro r found _ _
            cases found
            rw [Multi.Record.select_opening]
            exact ⟨rfl, rfl⟩
        | cons =>
          have size := congrArg List.length split
          simp only [items, List.length_append, List.length_cons, List.length_nil] at size
          omega
  have lifecycle : Execution.Concurrent.Valid trace := by
    intro id
    by_cases twoId : id = 2
    · subst id
      cases reverse
      · exact ⟨[.received], rfl⟩
      · exact ⟨[], rfl⟩
    by_cases threeId : id = 3
    · subst id
      cases reverse
      · exact ⟨[], rfl⟩
      · exact ⟨[.received], rfl⟩
    have notWinner : id ≠ winner.toNat := by
      cases reverse
      · exact twoId
      · exact threeId
    have notOther : id ≠ other.toNat := by
      cases reverse
      · exact threeId
      · exact twoId
    simp [trace, Execution.Concurrent.Action.phase, twoId, threeId,
      notWinner, notOther]
  have binding := bindingA (reserveRow reverse) (sampleRegistration Nat).observed items
  have race := placed.serial_reserve binding (cell := cell) (encode := encode)
    (by simpa [source, sourceA] using route) lifecycle rfl (front := []) (middle := []) (tail := [])
    (first := a) (second := b) rfl (by simp)
  refine ⟨source, store, items, cell, encode, a, b, trace, placed, binding,
    ⟨by simpa [source, sourceA] using route⟩,
    lifecycle, rfl, rfl, ?_, rfl, rfl, rfl, rfl, rfl, race.1, race.2.1,
    rfl, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · cases reverse
    · exact (by decide : (req 2).slot ≠ (req 3).slot)
    · exact (by decide : (req 3).slot ≠ (req 2).slot)
  · have different : winner.toNat ≠ other.toNat := by
      cases reverse
      · exact (by decide : (2 : Nat) ≠ 3)
      · exact (by decide : (3 : Nat) ≠ 2)
    simp [trace, different]
  · cases reverse <;> rfl
  · cases reverse <;> rfl
  · cases reverse <;> rfl
  · cases reverse <;> rfl
  · obtain ⟨p, rs, _, history, legal, ⟨inputs⟩, spent, empty⟩ := Multi.Record.reserve_race cell reverse
    have debit := valid.writes (tx := a) (ops := [effect 10])
      (List.mem_cons_of_mem _ (List.mem_cons_self ..))
    have noDebit := valid.writes (tx := b) (ops := [])
      (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_self ..)))
    refine ⟨p, rs, legal, history, legal.reserve_history inputs, ?_, ?_, debit, noDebit⟩
    · cases reverse
      · exact (congrArg List.length spent).trans (congrArg List.length debit).symm
      · exact (congrArg List.length empty).trans (congrArg List.length noDebit).symm
    · cases reverse
      · exact (congrArg List.length empty).trans (congrArg List.length noDebit).symm
      · exact (congrArg List.length spent).trans (congrArg List.length debit).symm

theorem stored_substitutions (xs : Chunk V A) (registration : RegistrationA V) :
    let read := openedA row registration.observed xs
    (storeA row registration.observed xs).lookup (referenceA row) ≠
      some ⟨read.fetched, read.stored, some [1,1]⟩ ∧
    (storeA row registration.observed xs).lookup (referenceA row) ≠
      some ⟨read.fetched, { read.stored with evidence := .sealed 1 }, none⟩ ∧
    (storeA row registration.observed xs).lookup (referenceA row) ≠
      some ⟨read.fetched, { read.stored with maskingBase := 1 }, none⟩ := by
  let read := openedA row registration.observed xs
  refine ⟨read.no_rewrap _ (.inl ?_), read.no_rewrap _ (.inr (.inl ?_)),
    read.no_rewrap _ (.inr (.inr ?_))⟩
  · intro h; cases h
  · intro h; cases h
  · intro h; cases h

/-- A positive lookup and a valid checkpoint still permit replay if another
    catalog won. They cannot discharge the publication check for this image. -/
theorem pending_example (registration : Register (Token V)) (held : [none] ∈ registration.live)
    (lost : registration.winner ≠ some [none])
    (source : Multi.Record.Codec V A Command) (origin : Multi.Record.Producer V A)
    (items : Chunk V A) :
    let read := openedA row registration items
    read.view = (emptyMaterial, directory (Retained.project (events [items]))) ∧
    ¬ Nonempty (Published (HistoryA.line row) (sourceA source origin)
      (storeA row registration items) 0 3 (initialA items) (referenceA row)) :=
  (protectedA row registration (.inr (.inl held)) source origin items).pending
    (bindingA row registration items) (openedA row registration items) lost

end
end AfterTrim

section Witnesses

private def file : File := ⟨7, 101, 202, 41, 42, true⟩
private def winner : Cold.Replacement := ⟨1, 9, 41, 42, 0, [(1, 0)], 71, file, []⟩
private def start : Material :=
  ⟨⟨{ live := [file], life := [⟨file, 42, none⟩] }, []⟩, [], []⟩

private def request : Retained.Request :=
  ⟨⟨none, none, none, false, [5], none⟩, [3], none, none, none, [], none, none⟩

private def decision (sample : Core.Time) : Retained.Tx Nat :=
  ⟨request, 45, 120, .refused 9, [], sample⟩

private def debt : Closure := ⟨3, 17, 100, 150, 5, [Vector.replicate 32 7]⟩

private def staged : Option Material := do
  let fork ← change 1 9 { start with owed := [debt] } ⟨43, .pin 2 42⟩
  let cold ← change 1 9 fork ⟨44, .offload winner⟩
  let erased ← change 1 9 cold ⟨46, .catalog .noteErase⟩
  change 1 9 erased ⟨47, .catalog (.noteFloor 42)⟩

private def opened (sample : Core.Time) : Option (Material × Directory Nat) := do
  let m ← staged
  let state := Retained.project [.tx (decision sample), .floor 100]
  return decodePages (writePages ⟨m, state⟩) m.owed

set_option synthInstance.maxSize 1024 in
theorem fork_and_debt :
    (opened 90).map (fun p => (p.1.catalog.archive, p.1.catalog.hot.live, p.1.catalog.hot.erased,
        p.1.catalog.hot.floor, p.1.pins.map Pin.held, p.1.owed, p.2.floor)) =
      some ([(71, [file])], [], [46], 42, [start.catalog], [debt], some 100) ∧
    (opened 90).bind (fun p => change 1 9 p.1 ⟨49, .offload { winner with key := 72 }⟩) = none := by
  constructor <;> decide

private def parent : RootRef Nat Nat := ⟨1, 7, 81, 92, 3⟩
private def heldBirth : Birth Nat := ⟨parent, ⟨2, 1, 47, some 120⟩, [debt]⟩
private def signedBirth : Serve.InheritedFloor.ForkBirth :=
  ⟨2, 1, ⟨47, some 120⟩, 0, 8, true, ⟨2, 7, 8, true⟩⟩

private def inheritAt (birth : Birth Nat) (child : Nat) :=
  (opened 90).bind fun p => inherited child
    (fun db target => if db = 1 ∧ target = 2 then some (7, 137) else none)
    birth signedBirth parent 137 47 p.1

theorem inherited_substitutions :
    (inheritAt heldBirth 2).map (fun p => (p.1.held.archive, p.2)) = some ([(71, [file])], [debt]) ∧
    inheritAt heldBirth 3 = none ∧
    inheritAt { heldBirth with cut := { heldBirth.cut with parent := 3 } } 2 = none ∧
    inheritAt { heldBirth with checkpoint := { parent with lastMasking := 4 } } 2 = none ∧
    inheritAt { heldBirth with checkpoint := { parent with root := 93 } } 2 = none ∧
    inheritAt { heldBirth with owed := [] } 2 = none ∧
    inheritAt { heldBirth with owed := [{ debt with units := [Vector.replicate 32 8] }] } 2 = none := by
  decide

private def filesAt (manifest : Option (List File)) (metadata : Option Nat) : Cold.Storage :=
  ⟨fun k => if k = 71 then manifest else none, fun _ _ => none, fun _ => none,
    fun _ => metadata, fun _ => true⟩

private def serveAt (manifest : Option (List File)) (metadata : Option Nat) :=
  (inheritAt heldBirth 2).bind fun p => serve (filesAt manifest metadata) p.1 0 0 1

theorem cold_dependencies :
    serveAt (some [file]) (some file.descriptor) = some ((71, [file]), .opened file) ∧
    serveAt (some [{ file with descriptor := 99 }]) (some 99) = some ((71, [file]), .manifestMismatch) ∧
    serveAt none (some file.descriptor) = some ((71, [file]), .manifestMissing) ∧
    serveAt (some [file]) none = some ((71, [file]), .metadataMissing) := by
  decide

private def capture (mark : Option Nat) : Ledger :=
  ⟨fun _ => mark, [⟨2, 43, [(3,17)]⟩, ⟨1, 44, [(4,17), (3,18)]⟩, ⟨1, 45, [(3,17)]⟩]⟩

theorem boundary_payment :
    outstanding 1 45 (capture none) [debt] = [debt] ∧
    outstanding 1 45 (capture (some 44)) [debt] = [debt] ∧
    outstanding 1 44 (capture (some 45)) [debt] = [debt] ∧
    outstanding 1 45 (capture (some 45)) [debt, { debt with position := 19 }] =
      [{ debt with position := 19 }] := by
  decide

/-- The mask covers inherited units immediately. A member resolution
    discharges the job, while the closed units remain unavailable. -/
def maskedDebts (member through : Nat) (ledger : Ledger) (owed : List Closure) :=
  (owed.flatMap Closure.units, outstanding member through ledger owed)

/-- The scan starts in the selected predecessor. The actual page gives
the cursor bound, including an empty suffix at the end. Ledger samples
carry logical versions, independent of the physical scan positions.
The stored queue is inspected before another root can discharge it. -/
theorem boundary_summary {H C : Type} {bound : Nat} (db hot : Nat)
    (room : bound < 18446744073709551615)
    (cut : H → Nat × Nat) (image : H → Material) (save : H → C)
    (opened : ∀ h, ∃ floor start rows, start ≤ bound + 1 ∧
      Log.MaskingPage.maskingPage bound rows floor start = some (cut h)) :
    Logkeeper.Catalog.Factors.Preserves save (fun h =>
      (Log.MaskingPage.Boundary.view bound hot (cut h),
       fun samples : List (Nat × Ledger) =>
         samples.foldl (fun ds sample => (maskedDebts db sample.1 sample.2 ds).2) (image h).owed)) ↔
    Logkeeper.Catalog.Factors.Preserves save
      (fun h => ((cut h).2, max (cut h).1 hot, (image h).owed)) := by
  have within : ∀ h, (cut h).2 ≤ bound + 1 := by
    intro h
    obtain ⟨floor, start, rows, initial, page⟩ := opened h
    obtain ⟨_, legal, result⟩ := (Log.MaskingPage.Boundary.page_iff _ _ _ _ _).mp page
    have range := ((Log.MaskingPage.Boundary.preflight _ _ _).mp legal).1
    rcases range with empty | bounds
    · subst rows
      rw [← result]
      exact initial
    · have pair : Log.MaskingPage.maskingPage bound rows floor start =
          some ((cut h).1, (cut h).2) := page
      have count := (Log.MaskingPage.maskingPage_result pair).2.2.2.2
      rw [count]
      exact bounds.1
  exact Log.MaskingPage.Boundary.summary_iff hot room cut within (fun h => (image h).owed)
    save (fun (sample : Nat × Ledger) d => sample.2.entries.any (pays db sample.1 sample.2 d))

/-- Identical sealed positions, resolution entries and masked units.
Only the observed mark changes which work the new root must carry. -/
theorem hidden_boundary_work :
    let unpaid := maskedDebts 1 45 (capture (some 44)) [debt]
    let paid := maskedDebts 1 45 (capture (some 45)) [debt]
    (capture (some 44)).entries = (capture (some 45)).entries ∧
      unpaid.1 = paid.1 ∧ unpaid.2 = [debt] ∧ paid.2 = [] := by
  exact ⟨rfl, rfl, rfl, rfl⟩

theorem local_resolution {member through : Nat} {ledger : Ledger}
    {owed : List Closure} {debt : Closure} (held : debt ∈ owed) :
    debt ∉ (maskedDebts member through ledger owed).2 ↔
      ∃ e ∈ ledger.entries, e.member = member ∧ e.version ≤ through ∧
        (∃ mark, ledger.marked member = some mark ∧ e.version ≤ mark) ∧
        (debt.issuer, debt.position) ∈ e.resolves :=
  discharge held

/-- Child 2 reopens the actual retained file from the inherited checkpoint.
    The resolution at 49 follows birth and genesis. Re-reading the same cut
    against a later ledger must still show the unpaid original closure. -/
private def childRead (through : Nat) (mark : Option Nat) :
    Option (Cold.Access × List Core.Digest × List Closure) := do
  let (pin, owed) ← inheritAt heldBirth 2
  let (_, served) ← serve (filesAt (some [file]) (some file.descriptor)) pin 0 0 1
  let ledger : Ledger := ⟨fun _ => mark,
    [⟨1,48,[(3,17)]⟩, ⟨2,49,[(3,17)]⟩]⟩
  return (served, maskedDebts 2 through ledger owed)

theorem inherited_restart :
    childRead 48 none = some (.opened file, debt.units, [debt]) ∧
    childRead 49 (some 48) = some (.opened file, debt.units, [debt]) ∧
    childRead 48 (some 49) = some (.opened file, debt.units, [debt]) ∧
    childRead 49 (some 49) = some (.opened file, debt.units, []) := by
  refine ⟨?_, ?_, ?_, ?_⟩ <;> decide

/-- The same marked payment is invisible before its version and to
another member. A later successful discharge can hide the omission. -/
theorem branch_needs_birth :
    let l := capture (some 45)
    let compact := outstanding 1 45 l [debt]
    compact = [] ∧ outstanding 1 44 l compact ≠ outstanding 1 44 l [debt] ∧
      outstanding 3 45 l compact ≠ outstanding 3 45 l [debt] ∧
      outstanding 1 45 l compact = outstanding 1 45 l [debt] ∧
      firstResolution 1 l debt (l.entries.reverse ++ l.entries) = some 45 := by
  decide

theorem separate_samples :
    decision 90 ≠ decision 100 ∧
    (opened 90).bind (fun p => p.2.lookup request.slot) =
      (opened 100).bind (fun p => p.2.lookup request.slot) ∧
    (opened 90).map (fun p => p.2.observe (.retry request) 10 true true) =
      some (.original 45 (.refused 9)) ∧
    (opened 90).map (fun p => p.2.observe (.retry request) 10 false true) = some .unavailable ∧
    (opened 90).map (fun p => (p.2.step (.restore 44 45)).observe (.retry request) 10 true true) =
      some (.unverifiable 45) := by
  decide

/-- The same hydrated bytes precede a late restore. An incomplete
read cannot return the refusal that was visible before the restore. -/
theorem interrupted_absorption :
    let read := opened 90
    read.map (fun p => p.2.observe (.retry request) 10 true (decide (48 ≤ (47 : Nat)))) =
      some .behind ∧
    read.map (fun p => p.2.observe (.retry request) 10 true true) = some (.original 45 (.refused 9)) ∧
    read.map (fun p => (p.2.step (.restore 44 45)).observe (.retry request) 10 true true) =
      some (.unverifiable 45) ∧
    read.map (fun p => (p.2.step (.restore 44 45)).observe (.retry request) 10 false true) =
      some .unavailable := by
  decide

/-- The selected row can be unavailable in both histories. Catch-up
alone cannot turn this equality into permission to reuse a slot. -/
theorem hidden_grant :
    let vacant := directory (Retained.project ([] : List (Retained.Event Nat)))
    let used := directory (Retained.project [.tx (decision 90), .restore 44 45])
    vacant.observe (.retry request) 10 false true = used.observe (.retry request) 10 false true ∧
    vacant.observe (.retry request) 10 true false = used.observe (.retry request) 10 true false ∧
    vacant.joint ≠ used.joint := by
  intro vacant used
  refine ⟨rfl, rfl, ?_⟩
  intro same
  have read := (Directory.cuts_iff vacant used).mp same [] True.intro (.retry request) 10
  have impossible : (Retained.Observation.miss : Retained.Observation Nat) = .unverifiable 45 :=
    congrArg Prod.fst (Option.some.inj read)
  cases impossible

/-- Restoration merges two different refusals only for readers
installed afterwards. The vacant slot still admits a transaction that
both restored slots deny. -/
theorem restored_pair :
    let a := directory (Retained.project [.tx (decision 90)])
    let b := directory (Retained.project [.tx { decision 90 with decision := .refused 8 }])
    let undo := Retained.Event.restore (A := Nat) 44 45
    a.observe (.retry request) 10 true true ≠ b.observe (.retry request) 10 true true ∧
      a.permits undo ∧ b.permits undo ∧ (a.step undo).joint = (b.step undo).joint ∧
      ¬ (a.step undo).permits (.tx (decision 90)) := by
  intro a b undo
  refine ⟨(by intro h; cases h), trivial, trivial, ?_, ?_⟩
  · have same : a.step undo = b.step undo := by
      unfold a b undo
      rw [directory_step _ (coherent _), directory_step _ (coherent _)]
      let initial := Retained.project ([] : List (Retained.Event Nat))
      exact (restored_slot initial (decision 90) 44 45 ⟨rfl, rfl⟩ (by decide)).trans
        (restored_slot initial { decision 90 with decision := .refused 8 }
          44 45 ⟨rfl, rfl⟩ (by decide)).symm
    exact congrArg Directory.joint same
  · rw [permits_iff_miss _ _ 10]
    intro h
    cases h

/-- A new pin changes the next permission without changing the queue.
Checking just birth debts cannot justify dropping the held catalog. -/
theorem pin_obligation :
    let add : Change := ⟨43, .pin 2 42⟩
    let pinned := change 1 9 start add
    pinned.map Material.owed = some start.owed ∧
      pinned.map (fun m => m.pins.map Pin.held) = some [start.catalog] ∧
      pinned.bind (fun m => change 1 9 m add) = none ∧ pinned.isSome = true := by
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- Equal emitted values at different occurrences cannot discharge one
another. A restore masks just the later slot without deleting its order. -/
theorem repeated_effects :
    let first := { decision 90 with decision := Retained.Decision.applied 9 }
    let second := { first with
      pos := 46, time := 121,
      request := { request with slot := { request.slot with ticket := [6] } } }
    let es : List (Retained.Event Nat) := [.tx first, .tx second, .restore 45 46]
    let rows := directory (Retained.project es)
    orderedEvents (Retained.project []) es ∧
    Retained.replayMutations (fun n => [n]) es = [(first, 9), (second, 9)] ∧
    rows.observe (.retry first.request) 10 true true = .original 45 (.applied 9) ∧
    rows.observe (.retry second.request) 10 true true = .unverifiable 46 ∧
    rows.observe (.retry second.request) 10 true false = .behind ∧
    rows.observe (.retry second.request) 10 false true = .unavailable := by
  simp only [orderedEvents, RTDB.Log.Contract.Replay.guarded, orderedOk]
  decide

/-- Equal unanswered cancellations can leave the value unchanged on
both sides. A recorded refusal rolled back before the reply still occupies
the key. At the bounded horizon the floor alone settles both histories. -/
theorem cancellation_and_floor :
    let bounded := { request with slot := { request.slot with horizon := some 150 } }
    let tx := { decision 90 with request := bounded }
    let cancelled := directory (Retained.project ([] : List (Retained.Event Nat)))
    let rolled := directory (Retained.project [.tx tx, .restore 44 45])
    cancelled.observe (.retry bounded) 10 false true = rolled.observe (.retry bounded) 10 false true ∧
    cancelled.permits (.tx tx) ∧ ¬ rolled.permits (.tx tx) ∧
    cancelled.observe (.retry bounded) 10 true true = .miss ∧
    rolled.observe (.retry bounded) 10 true true = .unverifiable 45 ∧
    ¬ (cancelled.step (.floor 150)).permits (.tx tx) ∧
    (cancelled.step (.floor 150)).observe (.retry bounded) 10 false true = .expired ∧
    (rolled.step (.floor 150)).observe (.retry bounded) 10 true true = .expired := by
  decide

/-- Neither the current status nor the application value identifies the
original comparison input, dependencies or recorded time. Probe the old
incarnation, erase the unit, or advance to the earlier deadline. -/
theorem retained_distinctions :
    let owner := { request with
      slot := { request.slot with principal := some (Vector.replicate 32 1) },
      fences := [1] }
    let tx := { decision 90 with request := owner }
    let u : Core.Digest := Vector.replicate 32 7
    let base := directory (Retained.project [.tx tx])
    let changed := directory (Retained.project [.tx { tx with request := { owner with fences := [2] } }])
    let attached := directory (Retained.project [.tx { tx with units := [u] }])
    let later := directory (Retained.project [.tx { tx with time := 121 }])
    base.observe (.status owner.slot) 10 true true = changed.observe (.status owner.slot) 10 true true ∧
    base.observe (.retry owner) 10 true true = .original 45 (.refused 9) ∧
    changed.observe (.retry owner) 10 true true = .conflict ∧
    (base.step (.erase u)).observe (.retry owner) 10 true true = .original 45 (.refused 9) ∧
    (attached.step (.erase u)).observe (.retry owner) 10 true true = .unverifiable 45 ∧
    (base.step (.floor 130)).observe (.retry owner) 10 true true = .expired ∧
    (later.step (.floor 130)).observe (.retry owner) 10 true true = .original 45 (.refused 9) := by
  decide

/-- The same slot and time can record a different branch or position.
Rollback hides the branch but preserves its position. A terminal retry
also compares its intent even when the status reader sees the same answer. -/
theorem recorded_distinctions :
    let a : Core.Digest := Vector.replicate 32 1
    let b : Core.Digest := Vector.replicate 32 2
    let slot := { request.slot with publication := true }
    let tx := { decision 90 with request := { request with slot := slot, intent := some a } }
    let prior := directory (Retained.project [.tx tx])
    let moved := directory (Retained.project [.tx { tx with pos := 46 }])
    let applied := directory (Retained.project [.tx { tx with decision := .applied 9 }])
    let other := directory (Retained.project [.tx { tx with request := { tx.request with intent := some b } }])
    prior.observe (.status slot) 10 true true = .original 45 (.refused 9) ∧
    applied.observe (.status slot) 10 true true = .original 45 (.applied 9) ∧
    (prior.step (.restore 44 46)).observe (.status slot) 10 true true = .unverifiable 45 ∧
    (moved.step (.restore 44 46)).observe (.status slot) 10 true true = .unverifiable 46 ∧
    prior.observe (.publish slot a) 10 true true = .original 45 (.refused 9) ∧
    other.observe (.publish slot a) 10 true true = .conflict := by
  decide

/-- The same masked ticket in another native namespace is no evidence
of occupation here. A perpetual adapter still needs the recorded time
even when neither body remains readable. -/
theorem masked_distinctions :
    let tenant := { request.slot with «namespace» := some (Vector.replicate 32 1) }
    let adapter := { request.slot with principal := some (Vector.replicate 32 1) }
    let hidden := fun slot time => directory (Retained.project
      [.tx { decision 90 with request := { request with slot := slot }, time := time },
       .restore 44 45, .floor 130])
    (hidden tenant 120).observe (.status tenant) 10 true true = .unverifiable 45 ∧
    (hidden request.slot 120).observe (.status tenant) 10 true true = .miss ∧
    (hidden adapter 120).observe (.retry { request with slot := adapter }) 10 true true = .expired ∧
    (hidden adapter 121).observe (.retry { request with slot := adapter }) 10 true true = .unverifiable 45 := by
  decide

/-- For a bounded key, even the position disappears from the point view
at the horizon. Catch-up still precedes expiration. -/
theorem focus_horizon :
    let k := { request.slot with horizon := some 130 }
    let r := { request with slot := k }
    let d := directory (Retained.project [.tx { decision 90 with request := r }, .floor 129])
    let v := Directory.advanceSlot k (d.focus k) (.floor 130)
    (d.focus k).2.isSome = true ∧ v = (some 130, none) ∧
    (Directory.atSlot k v).observe (.status k) 10 false true = .expired ∧
    (Directory.atSlot k v).observe (.retry r) 10 false false = .behind ∧
    (Directory.atSlot k v).observe (.retry r) 10 true true = .expired := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

open Retained in
/-- The two orders from Record.reserve_restock give different live answers.
A refill cannot replace either one. Lapse leaves both status answers intact. -/
theorem focus_restock (reverse : Bool) :
    let both := raceEvents (if reverse then 4 else 3) (if reverse then 3 else 4) none
    let refill : Tx (Option Int64) := ⟨raceRequest 5, 5, 5, .applied (some 2), [], 5⟩
    let k := (raceRequest 3).slot
    let v := (directory (project both)).focus k
    let late := Directory.atSlot k (Directory.advanceSlot k v (.floor 14))
    let answer : Observation (Option Int64) :=
      if reverse then .original 4 (.applied none) else .original 3 (.applied (some 1))
    Directory.advanceSlot k v (.tx refill) = v ∧
    (Directory.atSlot k v).observe (.retry (raceRequest 3)) 10 true true = answer ∧
    late.observe (.retry (raceRequest 3)) 10 true true = .expired ∧
    late.observe (.status k) 10 true true = answer := by
  cases reverse <;> exact ⟨rfl, rfl, rfl, rfl⟩

/-- Moving global validation behind the projection would admit a duplicate. -/
theorem focus_loses_other_guard :
    let k := { request.slot with ticket := [6] }
    let empty := directory (Retained.project (A := Nat) [])
    let used := empty.step (.tx (decision 90))
    empty.focus k = used.focus k ∧
    empty.permits (.tx (decision 90)) ∧ ¬ used.permits (.tx (decision 90)) := by
  refine ⟨rfl, ⟨rfl, rfl⟩, ?_⟩
  intro h
  have bad : false = true := h.2
  cases bad

/-- At equality an unbounded principal's short retry has lapsed.
Even two histories with the same lapse answer and position need different
bodies. Removing the row would also enable a second admission. -/
theorem lapse_keeps_original :
    let k := { request.slot with principal := some (Vector.replicate 32 1) }
    let r := { request with slot := k }
    let tx := fun n => { decision 90 with request := r, decision := .refused n }
    let d := fun n => directory (Retained.project [.tx (tx n), .floor 130])
    let read := fun n duration => (d n).observe (.retry r) duration true true
    read 9 10 = .expired ∧ read 8 10 = .expired ∧
    (d 9).observe (.status k) 10 true true = .original 45 (.refused 9) ∧
    read 9 11 = .original 45 (.refused 9) ∧ read 8 11 = .original 45 (.refused 8) ∧
    (d 9).observe (.retry r) 10 false true = .unavailable ∧
    (d 9).observe (.retry r) 10 true false = .behind ∧
    ((d 9).without k).observe (.retry r) 10 true true = .miss ∧
    ((d 9).without k).permits (.tx (tx 9)) ∧ ¬ (d 9).permits (.tx (tx 9)) := by
  intro k r tx d read
  rw [permits_iff_miss _ _ 10, permits_iff_miss _ _ 10]
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, fun h => by
    change Retained.Observation.expired (A := Nat) = .miss at h
    cases h⟩

/-- Both readable markers have the same age verdict at 129.
Even after the next tick status agrees, while retry separates them. -/
theorem marker_tick :
    let k := { request.slot with principal := some (Vector.replicate 32 1) }
    let r := { request with slot := k }
    let past := fun t => [Retained.Event.tx { decision 90 with request := r, time := t },
      .restore 44 45, .floor 129]
    let d := fun t => directory (Retained.project (past t))
    let next := fun t => (d t).step (.floor 130)
    orderedEvents (Retained.project []) (past 120 ++ [.floor 130]) ∧
    orderedEvents (Retained.project []) (past 121 ++ [.floor 130]) ∧
    Retained.lapsed (d 120).floor k 120 10 = false ∧
    Retained.lapsed (d 121).floor k 121 10 = false ∧
    (d 120).observe (.retry r) 10 true true = .unverifiable 45 ∧
    (d 121).observe (.retry r) 10 true true = .unverifiable 45 ∧
    (next 120).observe (.status k) 10 true true = .unverifiable 45 ∧
    (next 121).observe (.status k) 10 true true = .unverifiable 45 ∧
    (next 120).observe (.retry r) 10 true true = .expired ∧
    (next 121).observe (.retry r) 10 true true = .unverifiable 45 ∧
    (next 120).observe (.retry r) 11 true true = .unverifiable 45 := by
  exact ⟨⟨⟨rfl, rfl⟩, trivial, trivial, trivial, trivial⟩,
    ⟨⟨rfl, rfl⟩, trivial, trivial, trivial, trivial⟩, by decide⟩

/-- Dropping the admission sample is valid for both readers together,
including on suffixes with a different retention policy. -/
theorem joint_ignores_sample (a b : Core.Time) :
    (directory (Retained.project [.tx (decision a)])).joint =
      (directory (Retained.project [.tx (decision b)])).joint := by
  have same : directory (Retained.project [.tx (decision a)]) =
      directory (Retained.project [.tx (decision b)]) := by
    unfold directory
    congr 1
    funext k
    by_cases h : k = request.slot <;>
      simp [Retained.project, Retained.step, Retained.admissible, Retained.reached, decision, keep, h]
  rw [same]

/-- The same original answer and every current guard agree. Only one
receipt depended on the erased unit. A later restore hides both bodies. -/
theorem equal_guards_lose_debt :
    let u : Core.Digest := Vector.replicate 32 7
    let tx := decision 90
    let attached := { tx with units := [u] }
    let left := directory (Retained.project [.tx tx])
    let right := directory (Retained.project [.tx attached])
    (∀ e, left.permits e ↔ right.permits e) ∧
    left.observe (.retry request) 10 true true = right.observe (.retry request) 10 true true ∧
    left.unconsumed request.slot = true ∧ right.unconsumed request.slot = true ∧
    (left.step (.erase u)).unconsumed request.slot = true ∧
    (right.step (.erase u)).unconsumed request.slot = false ∧
    (left.step (.restore 44 45)).unconsumed request.slot = false ∧
    left.joint ≠ right.joint := by
  dsimp only
  refine ⟨?_, rfl, rfl, rfl, rfl, rfl, rfl, ?_⟩
  · intro e
    rw [directory_permits, directory_permits]
    cases e with
    | tx next =>
      let initial := Retained.project ([] : List (Retained.Event Nat))
      change Retained.admissible (Retained.step initial (.tx (decision 90))) next.request.slot ↔
        Retained.admissible (Retained.step initial (.tx { decision 90 with units := [Vector.replicate 32 7] }))
          next.request.slot
      rw [slot_after initial (.tx (decision 90)) ⟨rfl, rfl⟩,
        slot_after initial (.tx { decision 90 with units := [Vector.replicate 32 7] }) ⟨rfl, rfl⟩]
    | erase _ | restore _ _ | floor _ => exact Iff.rfl
  · intro same
    have differs := congrFun same ([.erase (Vector.replicate 32 7)], some (.retry request, 10, true, true))
    have impossible : true = false := congrArg Prod.snd (Option.some.inj (Option.some.inj differs))
    cases impossible

end Witnesses

#print axioms directory_latest
#print axioms Election.cut
#print axioms Suffix.run
#print axioms Run.version_at
#print axioms Run.physical_order
#print axioms Run.frontiers
#print axioms controls_lastTx
#print axioms Run.latest_decision
#print axioms historyA_frontiers
#print axioms Run.from_birth
#print axioms Suffix.place
#print axioms Suffix.installed
#print axioms Suffix.observe
#print axioms Suffix.miss
#print axioms Run.physical
#print axioms Run.extension
#print axioms Placement.serial_history
#print axioms Placement.serial_decision
#print axioms Placement.serial_extension
#print axioms serial_packet
#print axioms Placement.first_packet
#print axioms Placement.recorded_after_claim
#print axioms serial_after_trim
#print axioms Placement.concurrent_cut
#print axioms Placement.serial_reserve
#print axioms serial_reserve_reachable
#print axioms Directory.focus_observe
#print axioms Directory.focus_permits
#print axioms focus_horizon
#print axioms focus_restock
#print axioms focus_loses_other_guard
#print axioms marker_tick
#print axioms lapse_keeps_original
#print axioms Directory.retire_expired
#print axioms observe_after_competitor
#print axioms Surviving.after_transaction_retry
#print axioms Directory.selected_iff
#print axioms Directory.selected_split
#print axioms restored_pair
#print axioms pin_obligation
#print axioms Directory.interrupted
#print axioms resolved_by
#print axioms has_unresolved_iff
#print axioms outstanding_restart_iff
#print axioms branch_needs_birth
#print axioms outstanding_absorb
#print axioms replay_boundary
#print axioms Directory.cuts_iff
#print axioms Directory.distinguish
#print axioms Suffix.between_heads
#print axioms journal_member
#print axioms ordered_row
#print axioms Placement.readable_retry
#print axioms absorbed_lookup
#print axioms absorbed_row
#print axioms absorbed_retry
#print axioms Suffix.absorbed
#print axioms Suffix.retained
#print axioms Suffix.unavailable
#print axioms Suffix.short_read
#print axioms Suffix.successor_lookup
#print axioms Suffix.selected_summary
#print axioms Suffix.summary
#print axioms Suffix.new_order
#print axioms Suffix.loss_replacement
#print axioms Suffix.loss_cut
#print axioms Suffix.successors
#print axioms repeated_effects
#print axioms interrupted_absorption
#print axioms Protected.unreadable
#print axioms ReadPages.extend_suffix
#print axioms Protected.resume_checked
#print axioms unlinked_suffix
#print axioms Surviving.split_install
#print axioms Surviving.suffix
#print axioms Surviving.placements
#print axioms Published.opened
#print axioms Published.resume
#print axioms Placement.sound
#print axioms three_positions
#print axioms recoverA
#print axioms resumePage_replay
#print axioms interrupted_suffix
#print axioms ReadPages.occurrences
#print axioms resumed_sources
#print axioms Surviving.covered
#print axioms Surviving.live
#print axioms RecoveredA.recovered
#print axioms checkpointPagesA_selected
#print axioms Surviving.rootPlacement
#print axioms checkpointA
#print axioms RecoveredA.cuts
#print axioms RecoveredA.authenticated
#print axioms Surviving.installed
#print axioms Surviving.future
#print axioms Surviving.first_turn
#print axioms Surviving.no_second_append
#print axioms Surviving.retry_not_fresh
#print axioms recovered_example
#print axioms boundary_summary
#print axioms hidden_boundary_work
#print axioms inherited_restart
#print axioms observe_restart

end RTDB.System.Multi.RecoveredImage
