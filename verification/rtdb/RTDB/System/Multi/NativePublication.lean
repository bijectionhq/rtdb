import RTDB.System.Multi.NativeHistory
import RTDB.System.Multi.RecoveredImage

set_option autoImplicit false

namespace RTDB.System.Multi.NativePublication

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open NativeHistory RecoveredImage

noncomputable section

variable {R D : Type}

/- One database. Live lists denote membership, including pending attempts.
   Edges are independent of this register. The scan hold protects files only.
   Epochs are ordered tenure labels, independent of annex revision numbers. -/
structure Inventory (D : Type) where
  epoch : Nat
  latest : Nat
  scan : Option (Nat × D)
  roots : Nat → Register D

def empty (D : Type) : Inventory D := ⟨0, 0, none, fun _ => ⟨[], none, []⟩⟩

abbrev Point (D : Type) := Nat × D

inductive Proposal (D : Type) where
  | covered (root : Point D)
  | withheld (root : Point D)
  | absent

inductive Edit (D : Type) where
  | add (root : Point D) (publish : Bool)
  | hot (required : List Nat) (newest : Proposal D) (staging : Option (Point D))
  | parked (root : Point D)

def Inventory.add (s : Inventory D) (root : Point D) (publish : Bool) : Inventory D :=
  { s with
    latest := if publish then max s.latest root.1 else s.latest
    roots := fun n => if n = root.1 then (s.roots n).add root.2 publish else s.roots n }

/-- Required positions and the two incoming positions retain the actual
    incumbent. Off those positions keep the last winner until superseded. -/
def Inventory.select (s : Inventory D) (epoch : Nat) (required : List Nat)
    (newest : Proposal D) (staging : Option (Point D)) : Inventory D :=
  { s with roots := fun n =>
    let prior := s.roots n
    let retain := match newest with
      | .absent => n == s.latest
      | .withheld p => p.1 == n || n == s.latest
      | .covered p => p.1 == n || (n == s.latest && decide (p.1 < n))
    let winner := if required.contains n || staging.map Prod.fst == some n || retain
      then prior.winner else none
    let live := if epoch == s.epoch && required.contains n then prior.live else winner.toList
    ⟨live, winner, prior.pinned⟩ }

def Inventory.propose (s : Inventory D) : Proposal D → Inventory D
  | .absent => s
  | .covered p => s.add p true
  | .withheld p => s.add p false

def Inventory.stage (s : Inventory D) : Option (Point D) → Inventory D
  | none => s
  | some p => s.add p false

def Inventory.hot (s : Inventory D) (epoch : Nat) (required : List Nat)
    (newest : Proposal D) (staging : Option (Point D)) : Inventory D :=
  ((s.select epoch required newest staging).propose newest).stage staging

def Inventory.edit (s : Inventory D) (epoch : Nat) (op : Edit D) : Inventory D :=
  let next := match op with
    | .hot required newest staging => s.hot epoch required newest staging
    | .add p publish => s.add p publish
    | .parked p =>
      let cleared : Inventory D := { s with latest := 0, roots := fun n => ⟨[], none, (s.roots n).pinned⟩ }
      cleared.add p true
  { next with epoch, scan := if epoch = s.epoch then s.scan else none }

structure Tagged (D : Type) where
  tag : Nat
  value : Inventory D

inductive Reply where
  | conflict
  | fenced
  | applied

/-- X-2. A mismatched tag cannot install the old selection. The result carries
    the durable value even on refusal. Tags count edits in this recording. -/
def cas (current : Tagged D) (tag epoch : Nat) (op : Edit D) : Reply × Tagged D :=
  if tag ≠ current.tag then (.conflict, current)
  else if epoch < current.value.epoch then (.fenced, current)
  else (.applied, ⟨current.tag + 1, current.value.edit epoch op⟩)

def write (current : Tagged D) (epoch : Nat) (op : Edit D) : Tagged D :=
  (cas current current.tag epoch op).2

theorem fenced (s : Tagged D) (epoch : Nat) (op : Edit D) (stale : epoch < s.value.epoch) :
    cas s s.tag epoch op = (.fenced, s) := by
  simp [cas, stale]

theorem conflict (s : Tagged D) (tag epoch : Nat) (op : Edit D) (changed : tag ≠ s.tag) :
    cas s tag epoch op = (.conflict, s) := by
  simp [cas, changed]

private theorem add_keeps {s : Inventory D} {n : Nat} {d : D}
    (p : Point D) (publish : Bool) (held : (s.roots n).winner = some d) :
    ((s.add p publish).roots n).winner = some d := by
  by_cases same : n = p.1
  · subst n
    cases publish <;> simp [Inventory.add, Register.add, held]
  · simp [Inventory.add, same, held]

theorem retained (s : Inventory D) (epoch n : Nat) (required : List Nat)
    (newest : Proposal D) (staging : Option (Point D)) (held : n ∈ required)
    (d : D) (won : (s.roots n).winner = some d) :
    ((s.hot epoch required newest staging).roots n).winner = some d := by
  have selected : ((s.select epoch required newest staging).roots n).winner = some d := by
    simp [Inventory.select, held, won]
  have applied : (((s.select epoch required newest staging).propose newest).roots n).winner = some d := by
    cases newest with
    | absent => exact selected
    | covered p => exact add_keeps p true selected
    | withheld p => exact add_keeps p false selected
  cases staging with
  | none => exact applied
  | some p => exact add_keeps p false applied

inductive Addition where
  | stage
  | promote
  | woken

/-- Guard an additive edit on each tagged input. An omitted or superseded
    boundary cannot be brought back by an earlier coverage run. -/
def recovery [DecidableEq D] (current : Tagged D) (epoch : Nat) (p : Point D)
    (addition : Addition) : Option (Tagged D) :=
  if epoch < current.value.epoch ∨ p.1 < current.value.latest then none
  else match addition with
    | .stage => some (write current epoch (.add p false))
    | .woken => some (write current epoch (.add p true))
    | .promote =>
      if current.value.epoch = epoch ∧ p.2 ∈ (current.value.roots p.1).live
      then if (current.value.roots p.1).winner.isSome then some current
        else some (write current epoch (.add p true))
      else none

/-- Stage, then promote, with neither a newer root nor a competing edit
    between these two operations. The two CAS predecessors are distinct. -/
def boundary (s : Tagged Nat) (p : Point Nat) : Option (Tagged Nat) := do
  let staged ← recovery s 2 p .stage
  recovery staged 2 p .promote

/-- Catalog 20 races catalog 30. Both the preceding basis and the competing
    winner arrived after the first read. Upload 40 is still in progress. -/
theorem retry :
    let first := write ⟨0, empty Nat⟩ 2 (.hot [3, 9] .absent (some (9, 20)))
    let op := Edit.hot [3, 9] (.covered (9, 20)) none
    ∃ latest, (do
      let added ← boundary first (3, 10)
      let won ← boundary added (9, 30)
      recovery won 2 (9, 40) .stage) = some latest ∧
      ((first.value.edit 2 op).roots 3).winner = none ∧
      ((first.value.edit 2 op).roots 9).winner = some 20 ∧
      cas latest first.tag 2 op = (.conflict, latest) ∧
      (((write latest 2 op).value.roots 3).winner = some 10 ∧
       ((write latest 2 op).value.roots 9).winner = some 30 ∧
       ((write latest 2 op).value.roots 9).winner ≠ some 20 ∧
       ((write latest 2 op).value.roots 9).protects 20 ∧
       ((write latest 2 op).value.roots 9).protects 40) := by
  refine ⟨_, rfl, rfl, rfl, rfl, rfl, rfl, ?_, ?_, ?_⟩
  · exact show (some 30 : Option Nat) ≠ some 20 by decide
  · exact .inr (.inl List.mem_cons_self)
  · exact .inr (.inl (List.mem_cons_of_mem _ List.mem_cons_self))

theorem delayed :
    let staged := write ⟨0, empty Nat⟩ 2 (.add (3, 10) false)
    let retired := write staged 2 (.hot [] .absent none)
    let parked := write staged 2 (.parked (11, 20))
    recovery retired 2 (3, 10) .promote = none ∧
    recovery parked 2 (3, 10) .promote = none ∧
    recovery parked 2 (3, 10) .stage = none ∧
    (parked.value.roots 3).live = [] ∧ (parked.value.roots 11).winner = some 20 ∧
    ∃ wake, recovery staged 3 (3, 10) .woken = some wake ∧ (wake.value.roots 3).winner = some 10 := by
  exact ⟨rfl, rfl, rfl, rfl, rfl, _, rfl, rfl⟩

/- The page commitment is a parameter of the writer, never an observation
   of a winner. Restart instantiates D with the sealed material and receipt
   inventory. X-1 binds those bytes to the catalog in the native frame. -/
structure Prepared (row : Nat → R) (D : Type) where
  catalog : D
  frontier : Nat
  mapped : HistoryA.basis.version (root row).through = some frontier
  cut : atLsn 4 = some ⟨2,4,44,.boundary (root row).through frontier,43,120,43,120,4⟩
  files : ((frames.drop 4).take 6).map Frame.kind =
    [.publish .batches frontier, .publish .receipts frontier, .publish .deadlines frontier,
     .publish .material frontier, .publish .changes frontier, .publish .places frontier]
  reachable : Reachable link seed (ready row)
  durable : Committed (ready row) 2 10
  certificate : (root row).Verified link seed (ready row)

variable (row : Nat → R) (catalog : D)

def prepare : Prepared row D :=
  ⟨catalog, 43, rfl, rfl, rfl, ready_reachable row, ready_committed row, verified_ready row⟩

def Prepared.point {row : Nat → R} (image : Prepared row D) : Point D :=
  ((root row).through, image.catalog)

/-- The successful append must follow the six file entries of this cut.
    The opaque payload at 11 is the original producer row, not a supplied
    witness at position 3 or an arbitrary later committed head. -/
structure Applied {row : Nat → R} (image : Prepared row D) : Prop where
  complete : admits (((frames.drop 3).take 8).map Frame.kind) false
  control : atLsn 11 =
    some ⟨2,11,51,.rootPublish image.point.1 image.frontier,43,120,50,120,11⟩
  advances : Steps link seed (ready row) (published row)
  committed : Committed (published row) 2 11
  original : history (published row) 11 = row 11
  certificate : (root row).Verified link seed (published row)

theorem applied : Applied (prepare row catalog) :=
  ⟨required_controls.1, publication, append_steps row, published_committed row, rfl, verified row⟩

/-- Durable cut state. Only the last arm can be considered for promotion.
    A lost append reply can leave either of the last two states on storage. -/
inductive Media (row : Nat → R) (D : Type) where
  | staged
  | stored (image : Prepared row D)
  | landed (image : Prepared row D) (evidence : Applied image)

def Media.replay {row : Nat → R} : Media row D → Option (Point D)
  | .staged => none
  | .stored image | .landed image _ => some image.point

inductive Job where
  | current
  | ran
  | armed
  | owed
  deriving DecidableEq

def covered (chain : List Job) : Bool := chain.all fun job => job != .owed

inductive Stop where
  | beforePut
  | afterPut
  | refused
  | unknownMissing
  | unknownLanded
  | beforeCoverage
  | beforeSwap
  | afterSwap (jobs : List Job)

/-- The imported catalog at physical zero is distinct from every locally
    produced catalog. Its position survives while the first segment is kept. -/
def imported (D : Type) : Point (Option D) := (0, none)

def Prepared.identity {row : Nat → R} (image : Prepared row D) : Point (Option D) :=
  (image.point.1, some image.catalog)

structure Recording (row : Nat → R) (D : Type) where
  media : Media row D
  book : Tagged (Option D)

def Recording.localRoots {row : Nat → R} (r : Recording row D) (n : Nat) : Register D :=
  let slot := r.book.value.roots n
  ⟨slot.live.filterMap id, slot.winner.getD none, slot.pinned.filterMap id⟩

/-- A direct flush stages before the X-8 durable put. Start the new
    tenure at its boundary and protect the pending catalog after file 6. -/
def stage (image : Prepared row D) : Tagged (Option D) :=
  let birth := Proposal.covered (imported D)
  let prior := write ⟨0, empty (Option D)⟩ 1 (.hot [0] birth none)
  let started := write prior 2 (.hot [0, 3] birth none)
  write started 2 (.hot [0, image.point.1] birth (some image.identity))

/-- The X-8 successful put returns the exact staged object. Follow-up
    operations consume that image and the register that protected its files. -/
structure Stored (row : Nat → R) (D : Type) where
  image : Prepared row D
  pending : Tagged (Option D)
  protectedFiles : (pending.value.roots image.point.1).protects (some image.catalog)

def put : Stored row D :=
  ⟨prepare row catalog, stage row (prepare row catalog), .inr (.inl List.mem_cons_self)⟩

def finish {row : Nat → R} (stored : Stored row D) (evidence : Applied stored.image)
    (chain : List Job) : Recording row D :=
  let point := stored.image.identity
  let proposal := if covered chain then Proposal.covered point else .withheld point
  ⟨.landed stored.image evidence, write stored.pending 2 (.hot [0, point.1] proposal none)⟩

def record (stop : Stop) : Recording row D :=
  let saved := put row catalog
  match stop with
  | .beforePut => ⟨.staged, stage row (prepare row catalog)⟩
  | .afterPut | .refused | .unknownMissing => ⟨.stored saved.image, saved.pending⟩
  | .unknownLanded | .beforeCoverage | .beforeSwap =>
    ⟨.landed saved.image (applied row catalog), saved.pending⟩
  | .afterSwap jobs => finish saved (applied row catalog) jobs

/-- The selected recording has no unmasked issuer change. A different
    interruption or a failed job without a durable due changes this result. -/
def register : Register D :=
  (record row catalog (.afterSwap [.current])).localRoots 3

theorem won : (register row catalog).winner = some catalog := rfl

theorem no_substitute (other : D) (different : other ≠ catalog) :
    (register row catalog).winner ≠ some other := by
  rw [won]
  exact fun eq => different (Option.some.inj eq.symm)

/-- X-1 for an opaque native payload. Fix one authenticated section
    decoder for all observations of a stream. Its result binds physical
    through, database frontier and the exact catalog in the applied frame.
    It has no access to the register or the caller's candidate. -/
def Names (decodeRoot : R → Option (Nat × Nat × D)) : Prop :=
  decodeRoot (row 11) = some (3, 43, catalog)

/-- Writer-side projection from the committed control. The digest is
    obtained before computing a winner. No covered history is needed by
    a subsequent reader of the resulting register. -/
def fromRecord (decodeRoot : R → Option (Nat × Nat × D)) : Option (Register D) :=
  match decodeRoot (history (published row) 11) with
  | some (3, 43, digest) => some (register row digest)
  | _ => none

theorem bound (decodeRoot : R → Option (Nat × Nat × D))
    (names : Names row catalog decodeRoot) :
    fromRecord row decodeRoot = some (register row catalog) ∧
    (register row catalog).winner = some catalog := by
  refine ⟨?_, won row catalog⟩
  unfold Names at names
  unfold fromRecord
  rw [(applied row catalog).original, names] <;> rfl

theorem only_catalog (decodeRoot : R → Option (Nat × Nat × D))
    (names : Names row catalog decodeRoot) (other : D) (different : other ≠ catalog) :
    ¬ Names row other decodeRoot ∧
    (fromRecord row decodeRoot).bind Register.winner ≠ some other := by
  refine ⟨?_, ?_⟩
  · intro alternative
    unfold Names at names alternative
    exact different (congrArg (fun p : Nat × Nat × D => p.2.2)
      (Option.some.inj (alternative.symm.trans names)))
  · rw [(bound row catalog decodeRoot names).1]
    exact no_substitute row catalog other different

theorem missing_control (decodeRoot : R → Option (Nat × Nat × D))
    (missing : decodeRoot (row 11) = none) : fromRecord row decodeRoot = none := by
  have original : history (published row) 11 = row 11 := rfl
  unfold fromRecord
  rw [original, missing] <;> rfl

theorem wrong_cut (decodeRoot : R → Option (Nat × Nat × D))
    (confused : decodeRoot (row 11) = some (11, 51, catalog)) :
    fromRecord row decodeRoot = none := by
  unfold fromRecord
  rw [(applied row catalog).original, confused] <;> rfl

theorem confirmation (jobs : List Job) :
    let outcome := record row catalog (.afterSwap jobs)
    outcome.media = .landed (prepare row catalog) (applied row catalog) ∧
    (outcome.localRoots 3).winner = if covered jobs then some catalog else none := by
  refine ⟨rfl, ?_⟩
  cases h : covered jobs <;> simp only [record, finish, h] <;> rfl

theorem jobs :
    ((record row catalog (.afterSwap [.ran, .armed])).localRoots 3).winner = some catalog := rfl

def forkable (r : Register D) (d : D) : Prop := r.winner = some d ∨ d ∈ r.pinned

/-- The ordinary retirement gate here is only the publication part.
    RetirementA separately checks reader, segment, checkpoint and archive. -/
def publicationGate {row : Nat → R} (r : Recording row D) : Prop :=
  match r.media with
  | .landed image _ => (r.localRoots image.point.1).winner = some image.catalog
  | .staged | .stored _ => False

theorem interruptions :
    (record row catalog .beforePut).media.replay = none ∧
    (record row catalog .unknownMissing).media = .stored (prepare row catalog) ∧
    (record row catalog .unknownLanded).media = .landed (prepare row catalog) (applied row catalog) ∧
    (∀ stop ∈ [Stop.afterPut, .refused, .unknownMissing, .unknownLanded, .beforeCoverage,
              .beforeSwap, .afterSwap [.armed, .owed]],
       let r := record row catalog stop
       r.media.replay = some (3, catalog) ∧ (r.localRoots 3).protects catalog ∧
       ¬ forkable (r.localRoots 3) catalog ∧ ¬ publicationGate r) ∧
    forkable (register row catalog) catalog ∧
    publicationGate (record row catalog (.afterSwap [.current])) := by
  refine ⟨rfl, rfl, rfl, ?_, .inl (won row catalog), rfl⟩
  intro stop mem
  simp only [List.mem_cons, List.not_mem_nil, or_false] at mem
  rcases mem with rfl | rfl | rfl | rfl | rfl | rfl | rfl <;>
    refine ⟨rfl, .inr (.inl List.mem_cons_self), ?_, ?_⟩
  all_goals
    first
    | exact show ¬ ((none : Option D) = some catalog ∨ catalog ∈ ([] : List D)) by simp
    | exact show ¬ ((none : Option D) = some catalog) by simp
    | exact id

/-- A new writer has a checked image for replay. Only a matching winner
    exempts this ordinary image from withholding. A checked parked wake
    and imported birth have separate installation paths above. -/
def opened [DecidableEq D] (s : Inventory D) (p : Point D) : Proposal D :=
  if (s.roots p.1).winner = some p.2 then .covered p else .withheld p

/-- On the successful branch the very same object can cross a new writer
    epoch with its winner intact. After retirement, retaining 3 no longer
    requires holding the imported floor at zero. -/
theorem afterPromotion [DecidableEq D] :
    let point := (prepare row catalog).identity
    let publishedCut := (record row catalog (.afterSwap [.current])).book
    let next := opened publishedCut.value point
    let claimed := write publishedCut 3 (.hot [3, 11] next none)
    next = .covered point ∧
    (claimed.value.roots 3).winner = some (some catalog) ∧
    (claimed.value.roots 0).winner = none := by
  have confirmed : ((record row catalog (.afterSwap [.current])).book.value.roots
      (prepare row catalog).identity.1).winner = some (prepare row catalog).identity.2 := rfl
  have recognized : opened (record row catalog (.afterSwap [.current])).book.value
      (prepare row catalog).identity = .covered (prepare row catalog).identity := by
    exact ite_eq_left confirmed
  simp only [recognized]
  exact ⟨trivial, rfl, rfl⟩

/-! The alternate run. The two objects are distinct by position even if
    their catalogs are equal. The ledger view projects membership only.
    X-2 supplies the tagged conditional write. The trace numbers the
    changing observations separately from the installed head versions. -/

set_option maxRecDepth 16384

section Alternate

/-- The first writer's six publications were already incorporated by the
    opening. The sibling above that cut still needs its own two files. -/
structure Handover (row : Nat → R) (D : Type) where
  digest : D
  ready : Reachable link seed (Alt.ready row)
  cut : HistoryA.basis.version (Alt.firstRoot row).through = some 42
  uploads : ((alternate.drop 4).take 6).map Frame.kind =
    (files (predecessorChanges .authorization)).map (fun t => .publish t 42)
  staged : (Alt.firstRoot row).Verified link seed (Alt.ready row)
  lands : Steps link seed (Alt.ready row) (Alt.published row)
  control : alternateAt 11 = some ⟨2,11,51,.rootPublish (Alt.firstRoot row).through 42,44,120,50,120,11⟩
  original : (Alt.published row).log 2 11 = row 11
  sealStep : Steps link seed (Alt.published row) (Alt.takeover row)
  retained : (Alt.takeover row).log 2 11 = row 11
  head : (Alt.takeover row).head = .hot 3
  epoch : Nat
  installed : (Alt.takeover row).ver = epoch
  gen : (Alt.takeover row).gen 3 = some Alt.liveGen
  older : (Alt.takeover row).gen 2 = some Alt.middleGen
  predecessor : (Alt.takeover row).sealed 2 = some Alt.middleSeal
  contiguous : Alt.middleSeal.E + 1 = Alt.liveGen.base
  anchor : (Alt.takeover row).sealed 1 = some Alt.firstSeal
  exactEnd : Alt.firstSeal.E + 1 = Alt.middleGen.base
  verified : (Alt.firstRoot row).Verified link seed (Alt.takeover row)

def handover (row : Nat → R) (prior : D) : Handover row D :=
  ⟨prior, Alt.ready_reachable row, rfl, rfl, Alt.verified_ready row, Alt.append_steps row,
    rfl, rfl, Alt.takeover_steps row, rfl, rfl, 3, rfl, rfl, rfl, rfl, rfl, rfl, rfl,
    ⟨rfl, Alt.firstSeal, rfl, rfl, rfl⟩⟩

def Handover.point {row : Nat → R} (h : Handover row D) : Point D :=
  ((Alt.firstRoot row).through, h.digest)

/-- The nonempty segment arm of walk_through_mode on this trace.
    The listed image must fall below the immediate predecessor, then
    exactly match the earlier certified fence. No other arm supplies
    this opening if the object is missing. -/
def Handover.walk {row : Nat → R} (h : Handover row D) (listedAt : Option Nat) :
    Option (Point D) := do
  let n ← listedAt
  if n < Alt.middleSeal.E ∧ n = Alt.firstSeal.E ∧ n = h.point.1
    then some h.point else none

def Handover.pending {row : Nat → R} (h : Handover row D) : Tagged (Option D) :=
  let birth := Proposal.covered (imported D)
  let original := write ⟨0, empty (Option D)⟩ 1 (.hot [0] birth none)
  let claimed := write original 2 (.hot [0, h.point.1] birth none)
  write claimed 2 (.hot [0, h.point.1] birth (some (h.point.1, some h.digest)))

/-- Verified history comes from the sealed predecessor even though the
    append reply did not reach its caller. No register promotion followed. -/
theorem Handover.selected {row : Nat → R} (h : Handover row D) :
    h.walk (some h.point.1) = some h.point ∧ h.walk none = none ∧
    h.walk (some 11) = none ∧
    chainTo link seed (history (Alt.takeover row)) h.point.1 = (Alt.firstRoot row).chain ∧
    (h.pending.value.roots h.point.1).winner = none ∧
    (h.pending.value.roots h.point.1).protects (some h.digest) := by
  have reached := h.sealStep.reachable (h.lands.reachable h.ready)
  exact ⟨rfl, rfl, rfl, ((reachable_inv NativeHistory.injective reached).verified_history h.verified).1,
    rfl, .inr (.inl List.mem_cons_self)⟩

/-- Only the successful object read with the X-8 pages still accessible.
    Removing a page is handled by the reader, independently of registration. -/
def interruptedReplay (row : Nat → R) (prior : D) : Option (Point D) :=
  let h := handover row prior
  h.walk (some h.point.1)

/-- start_writer orders the boundary before replacing the register.
    The frozen transaction at 44 is below the version of the sealed tip. -/
structure Successor (row : Nat → R) (D : Type) where
  inherited : Handover row D
  digest : D
  cut : alternateAt 12 = some ⟨3,12,52,.boundary Alt.middleSeal.E 44,44,120,51,120,12⟩
  suffix : ((alternate.drop 11).take 4).map Frame.kind =
    controls (predecessorChanges .sibling) (Alt.root row).through 44 51 false
  mapped : HistoryA.basis.version (Alt.root row).through = some 51
  prepare : Steps link seed (Alt.takeover row) (Alt.prepared row)
  checked : (Alt.root row).Verified link seed (Alt.prepared row)
  files : (Alt.prepared row).wcommit 3 = 14

def successor (row : Nat → R) (prior catalog : D) : Successor row D :=
  ⟨handover row prior, catalog, rfl, rfl, rfl, Alt.prepare_steps row, Alt.verified_prepared row, rfl⟩

def Successor.required {row : Nat → R} (_s : Successor row D) : List Nat :=
  [0, Alt.middleGen.base - 1, Alt.liveGen.base - 1]

def Successor.identity {row : Nat → R} (s : Successor row D) : Point (Option D) :=
  ((Alt.root row).through, some s.digest)

def Successor.opening {row : Nat → R} (s : Successor row D) : Proposal (Option D) := by
  letI : DecidableEq D := Classical.typeDecidableEq D
  exact match s.inherited.walk (some s.inherited.point.1) with
    | none => .absent
    | some (n, digest) => opened s.inherited.pending.value (n, some digest)

def Successor.claimed {row : Nat → R} (s : Successor row D) : Tagged (Option D) :=
  write s.inherited.pending s.inherited.epoch (.hot s.required s.opening none)

def Successor.staged {row : Nat → R} (s : Successor row D) : Tagged (Option D) :=
  write s.claimed s.inherited.epoch (.hot s.required s.opening (some s.identity))

/-- The gate for append_root. The successful object put precedes this
    transition and the tagged promotion follows it. -/
structure Landed {row : Nat → R} (s : Successor row D) : Prop where
  staged : (s.staged.value.roots s.identity.1).protects s.identity.2
  append : Steps link seed (Alt.prepared row) (Alt.applied row)
  head : (Alt.applied row).head = .hot 3
  applied : (Alt.applied row).wcommit 3 = 15
  control : alternateAt 15 = some ⟨3,15,55,.rootPublish s.identity.1 51,44,120,54,120,15⟩
  original : (Alt.applied row).log 3 15 = row 15
  verified : (Alt.root row).Verified link seed (Alt.applied row)

theorem landed (row : Nat → R) (prior catalog : D) : Landed (successor row prior catalog) :=
  ⟨.inr (.inl List.mem_cons_self), Alt.apply_steps row, rfl, rfl, rfl, rfl, Alt.verified_applied row⟩

def Successor.commitEdit {row : Nat → R} (s : Successor row D) (_ : Landed s) (jobs : List Job) :
    Edit (Option D) :=
  .hot s.required (if covered jobs then .covered s.identity else .withheld s.identity) none

def promoted (row : Nat → R) (prior catalog : D) (jobs : List Job) : Tagged (Option D) :=
  let s := successor row prior catalog
  write s.staged s.inherited.epoch (s.commitEdit (landed row prior catalog) jobs)

def localAt (book : Tagged (Option D)) (n : Nat) : Register D :=
  let slot := book.value.roots n
  ⟨slot.live.filterMap id, slot.winner.getD none, slot.pinned.filterMap id⟩

def alternateRoots (row : Nat → R) (prior catalog : D) : Nat → Register D :=
  localAt (promoted row prior catalog [.current])

def alternateRegister (row : Nat → R) (prior catalog : D) : Register D :=
  alternateRoots row prior catalog (Alt.root row).through

def alternateReplay (row : Nat → R) (prior catalog : D) : Option (Point D) :=
  let s := successor row prior catalog
  s.identity.2.map fun digest => (s.identity.1, digest)

theorem alternateWon (row : Nat → R) (prior catalog : D) :
    (alternateRegister row prior catalog).winner = some catalog := rfl

theorem takeover (row : Nat → R) (prior catalog : D) :
    let s := successor row prior catalog
    let stale := Edit.hot [0,2] (.covered (2, some prior)) none
    interruptedReplay row prior = some (2, prior) ∧
    s.opening = .withheld (2, some prior) ∧
    (s.claimed.value.roots 0).winner = some none ∧
    (s.claimed.value.roots 2).protects (some prior) ∧
    (s.claimed.value.roots 2).winner = none ∧
    cas s.claimed s.inherited.pending.tag 2 stale = (.conflict, s.claimed) ∧
    cas s.claimed s.claimed.tag 2 stale = (.fenced, s.claimed) ∧
    alternateReplay row prior catalog = some (11, catalog) ∧
    (localAt s.staged 11).protects catalog ∧
    ¬ forkable (localAt s.staged 11) catalog ∧
    (localAt (promoted row prior catalog [.ran, .owed]) 11).winner = none ∧
    (localAt (promoted row prior catalog [.ran, .armed]) 11).winner = some catalog ∧
    (alternateRoots row prior catalog 2).winner = none ∧
    (alternateRoots row prior catalog 2).protects prior := by
  refine ⟨rfl, rfl, rfl, .inr (.inl List.mem_cons_self), rfl, rfl, rfl, rfl,
    .inr (.inl List.mem_cons_self), ?_, rfl, rfl, rfl, .inr (.inl List.mem_cons_self)⟩
  exact show ¬ ((none : Option D) = some catalog ∨ catalog ∈ ([] : List D)) by simp

/-- The catalog argument to each edit comes from the authenticated section
    decoder for that stream, never from a reader choosing a register. -/
def AlternateNames (row : Nat → R) (prior catalog : D)
    (decodeRoot : R → Option (Nat × Nat × D)) : Prop :=
  decodeRoot (row 11) = some (2, 42, prior) ∧ decodeRoot (row 15) = some (11, 51, catalog)

def alternateFromRecord (row : Nat → R) (decodeRoot : R → Option (Nat × Nat × D)) :
    Option (Register D) :=
  match decodeRoot ((Alt.takeover row).log 2 11) with
  | none => none
  | some (a, v, old) =>
    match decodeRoot ((Alt.applied row).log 3 15) with
    | none => none
    | some (b, w, next) =>
      if a = 2 ∧ v = 42 ∧ b = 11 ∧ w = 51 then some (alternateRegister row old next) else none

theorem alternateBound (row : Nat → R) (prior catalog : D)
    (decodeRoot : R → Option (Nat × Nat × D)) (names : AlternateNames row prior catalog decodeRoot) :
    alternateFromRecord row decodeRoot = some (alternateRegister row prior catalog) ∧
    (alternateRegister row prior catalog).winner = some catalog := by
  refine ⟨?_, alternateWon row prior catalog⟩
  unfold alternateFromRecord
  rw [(handover row prior).retained, (landed row prior catalog).original, names.1, names.2] <;> rfl

theorem missingAlternate (row : Nat → R) (decodeRoot : R → Option (Nat × Nat × D))
    (absent : decodeRoot (row 11) = none ∨ decodeRoot (row 15) = none) :
    alternateFromRecord row decodeRoot = none := by
  have inherited : (Alt.takeover row).log 2 11 = row 11 := rfl
  have original : (Alt.applied row).log 3 15 = row 15 := rfl
  unfold alternateFromRecord
  rw [inherited, original]
  rcases absent with h | h
  · rw [h] <;> rfl
  · cases e : decodeRoot (row 11) with
    | none => rfl
    | some triple =>
      obtain ⟨a, v, d⟩ := triple
      rw [h] <;> rfl

/-- A symbolic section attached to the frame by the producer. Only the
    RootPublish arm carries a digest. X-1 supplies the faithful Rust codec. -/
def sectionRow (digest : Nat → D) (p : Nat) : Option (Frame × Option D) := do
  let f ← alternateAt p
  match f.kind with
  | .rootPublish .. => some (f, some (digest p))
  | _ => some (f, none)

def sectionRoot : Option (Frame × Option D) → Option (Nat × Nat × D)
  | some (⟨_,_,_,.rootPublish through frontier,_,_,_,_,_⟩, some d) => some (through, frontier, d)
  | _ => none

theorem actualSections (digest : Nat → D) :
    AlternateNames (sectionRow digest) (digest 11) (digest 15) sectionRoot ∧
    (alternateFromRecord (sectionRow digest) sectionRoot).bind Register.winner = some (digest 15) ∧
    sectionRoot (sectionRow digest 14) = none ∧
    sectionRoot (sectionRow digest 12) = none := by
  have names : AlternateNames (sectionRow digest) (digest 11) (digest 15) sectionRoot := ⟨rfl, rfl⟩
  obtain ⟨observed, winner⟩ := alternateBound _ _ _ _ names
  exact ⟨names, (by rw [observed] <;> exact winner), rfl, rfl⟩

/-- A live writer needs the matching applied control. A reader opened
    from that catalog has only a synthetic position at through, even if
    replay has since passed the control. Neither can borrow a rival's win. -/
def ordinary (register : Register D) (tip atPos : Nat)
    (request : Point D) (decoded : Option (Nat × Nat × D)) : Prop :=
  request.1 < atPos ∧ atPos ≤ tip ∧ register.winner = some request.2 ∧
    ∃ frontier, HistoryA.basis.version request.1 = some frontier ∧
      decoded = some (request.1, frontier, request.2)

theorem liveOnly (row : Nat → R) (prior catalog : D)
    (decodeRoot : R → Option (Nat × Nat × D)) (names : AlternateNames row prior catalog decodeRoot) :
    let s := successor row prior catalog
    let decoded := decodeRoot ((Alt.applied row).log 3 15)
    Reachable link seed (Alt.applied row) ∧
    chainTo link seed (history (Alt.applied row)) 11 = (Alt.root row).chain ∧
    ordinary (alternateRegister row prior catalog) 15 15 (11, catalog) decoded ∧
    ¬ ordinary (alternateRegister row prior catalog) 17 11 (11, catalog) decoded ∧
    ¬ ordinary (localAt s.staged 11) 15 15 (11, catalog) decoded := by
  let s := successor row prior catalog
  have ack := landed row prior catalog
  have reached := ack.append.reachable (s.prepare.reachable
    (s.inherited.sealStep.reachable (s.inherited.lands.reachable s.inherited.ready)))
  refine ⟨reached, ((reachable_inv NativeHistory.injective reached).verified_history ack.verified).1,
    ⟨(by decide : (11 : Nat) < 15), Nat.le_refl _, rfl, 51, s.mapped, ?_⟩, fun h => (Nat.lt_irrefl 11) h.1, ?_⟩
  · exact (congrArg decodeRoot ack.original).trans names.2
  · intro h
    have impossible : (none : Option D) = some catalog := h.2.2.1
    cases impossible

/-- Park is a branch of the retired live run. The seal, durable object
    and registration are distinct interruption points. -/
structure Park (row : Nat → R) (D : Type) where
  live : Successor row D
  applied : Landed live
  drop : Steps link seed (Alt.applied row) (Alt.retired row)
  sealStep : Steps link seed (Alt.retired row) (Alt.cold row)
  head : (Alt.cold row).head = .cold (Alt.coldRoot row).through (Alt.coldRoot row).root
  sealed : (Alt.coldRoot row).Verified link seed (Alt.cold row)
  mapped : HistoryA.basis.version (Alt.coldRoot row).through = some 55
  digest : D

def park (row : Nat → R) (prior catalog parked : D) : Park row D :=
  ⟨successor row prior catalog, landed row prior catalog, Alt.drop_steps row, Alt.cold_steps row,
    rfl, Alt.verified_cold row, rfl, parked⟩

def Park.identity {row : Nat → R} (p : Park row D) : Point (Option D) :=
  ((Alt.coldRoot row).through, some p.digest)

inductive ParkStop where
  | sealed | stored | registered

def Park.object {row : Nat → R} (p : Park row D) : ParkStop → Option (Point D)
  | .sealed => none
  | .stored | .registered => some ((Alt.coldRoot row).through, p.digest)

/-- Recompute staging from the observed inventory, which can still
    contain uploads by a concurrent recovery at this boundary. -/
def Park.transition {row : Nat → R} (p : Park row D) (latest : Tagged (Option D))
    (stop : ParkStop) : Tagged (Option D) :=
  let epoch := p.live.inherited.epoch
  let pending := write latest epoch (.hot [p.live.identity.1] (.covered p.live.identity) (some p.identity))
  match stop with
  | .sealed | .stored => pending
  | .registered => write pending epoch (.parked p.identity)

def Park.book {row : Nat → R} (p : Park row D) (stop : ParkStop) : Tagged (Option D) :=
  let latest := write p.live.staged p.live.inherited.epoch (p.live.commitEdit p.applied [.current])
  p.transition latest stop

/- The values of the register after each admitted write. Each write tests the
   previous tag and epoch, so evaluating the raw chain repeats all earlier
   writes at every step. The theorems below compute from these values. -/
private def stagedValue (prior catalog : D) : Tagged (Option D) :=
  let birth := Proposal.covered (imported D)
  let inherited := Proposal.withheld (2, some prior)
  ⟨5, ((((empty (Option D)).edit 1 (.hot [0] birth none)).edit 2 (.hot [0, 2] birth none)).edit 2
    (.hot [0, 2] birth (some (2, some prior)))).edit 3 (.hot [0, 2, 11] inherited none) |>.edit 3
    (.hot [0, 2, 11] inherited (some (11, some catalog)))⟩

private def pendingValue (latest : Tagged (Option D)) (catalog parked : D) : Tagged (Option D) :=
  ⟨latest.tag + 1, latest.value.edit 3
    (.hot [11] (.covered (11, some catalog)) (some (15, some parked)))⟩

private def parkedValue (latest : Tagged (Option D)) (catalog parked : D) : Tagged (Option D) :=
  ⟨latest.tag + 2, (pendingValue latest catalog parked).value.edit 3 (.parked (15, some parked))⟩

private theorem written (s : Tagged D) (epoch : Nat) (op : Edit D) (live : ¬ epoch < s.value.epoch) :
    write s epoch op = ⟨s.tag + 1, s.value.edit epoch op⟩ := by
  simp [write, cas, live]

private theorem staged_value (row : Nat → R) (prior catalog : D) :
    (successor row prior catalog).staged = stagedValue prior catalog := rfl

private theorem transition_value (row : Nat → R) (prior catalog parked : D) (latest : Tagged (Option D))
    (current : latest.value.epoch = 3) :
    let p := park row prior catalog parked
    p.transition latest .sealed = pendingValue latest catalog parked ∧
    p.transition latest .stored = pendingValue latest catalog parked ∧
    p.transition latest .registered = parkedValue latest catalog parked := by
  have pending : write latest 3 (.hot [11] (.covered (11, some catalog)) (some (15, some parked))) =
      pendingValue latest catalog parked := written _ _ _ (by rw [current]; decide)
  have parking : write (pendingValue latest catalog parked) 3 (.parked (15, some parked)) =
      parkedValue latest catalog parked := written _ _ _ (Nat.lt_irrefl 3)
  exact ⟨pending, pending, (congrArg (fun b => write b 3 (.parked (15, some parked))) pending).trans parking⟩

private def promotedValue (prior catalog : D) : Tagged (Option D) :=
  ⟨6, (stagedValue prior catalog).value.edit 3 (.hot [0, 2, 11] (.covered (11, some catalog)) none)⟩

private theorem book_value (row : Nat → R) (prior catalog parked : D) (stop : ParkStop) :
    (park row prior catalog parked).book stop =
      (park row prior catalog parked).transition (promotedValue prior catalog) stop := by
  have promoted : write (stagedValue prior catalog) 3 (.hot [0, 2, 11] (.covered (11, some catalog)) none) =
      promotedValue prior catalog := written _ _ _ (Nat.lt_irrefl 3)
  exact congrArg (fun b => (park row prior catalog parked).transition b stop) promoted

/-- Two legal CAS orders after the writer staged the image at 11.
    A delayed promoter only observes a winner at that same cut.
    The loser stays reachable through the next edit, and is omitted only
    after the new floor no longer needs it. No provider deletion follows
    from this omission. -/
theorem competing (row : Nat → R) :
    let p := park row (10 : Nat) 20 40
    let s := p.live
    let other := (11, some 30)
    let edit := s.commitEdit p.applied [.current]
    ∃ both won lost,
      recovery s.staged 3 other .stage = some both ∧
      cas both s.staged.tag 3 edit = (.conflict, both) ∧
      cas both both.tag 3 edit = (.applied, won) ∧
      (localAt won 11).winner = some 20 ∧
      (localAt won 11).protects 30 ∧
      ¬ forkable (localAt won 11) 30 ∧
      recovery both 3 other .promote = some lost ∧
      (localAt lost 11).winner = some 30 ∧
      ((lost.value.edit 3 edit).roots 11).winner = some (some 30) ∧
      ((lost.value.edit 3 edit).roots 11).protects (some 20) ∧
      ¬ ordinary (localAt lost 11) 15 15 (11, 20) (some (11, 51, 20)) ∧
      recovery won 3 other .promote = some won ∧
      let stored := p.transition won .stored
      let cold := p.transition won .registered
      (localAt stored 11).protects 30 ∧
      ¬ (localAt stored 2).protects 10 ∧
      recovery stored 3 (2, some 10) .promote = none ∧
      (localAt stored 15).winner = none ∧
      (localAt cold 15).winner = some 40 ∧
      ¬ (localAt cold 11).protects 30 ∧
      recovery cold 3 other .promote = none := by
  intro p s other edit
  have held : s.staged = stagedValue 10 20 := staged_value row 10 20
  let both : Tagged (Option Nat) := ⟨6, (stagedValue 10 20).value.edit 3 (.add other false)⟩
  let won : Tagged (Option Nat) := ⟨7, both.value.edit 3 edit⟩
  let lost : Tagged (Option Nat) := ⟨7, both.value.edit 3 (.add other true)⟩
  obtain ⟨_, stored, cold⟩ := transition_value row 10 20 40 won rfl
  rw [held]
  refine ⟨both, won, lost, rfl, rfl, rfl, rfl, .inr (.inl ?_), ?_, rfl, rfl, rfl,
    .inr (.inl List.mem_cons_self), ?_, rfl, ?_⟩
  rotate_left 3
  change (localAt (p.transition won .stored) 11).protects 30 ∧
    ¬ (localAt (p.transition won .stored) 2).protects 10 ∧
    recovery (p.transition won .stored) 3 (2, some 10) .promote = none ∧
    (localAt (p.transition won .stored) 15).winner = none ∧
    (localAt (p.transition won .registered) 15).winner = some 40 ∧
    ¬ (localAt (p.transition won .registered) 11).protects 30 ∧
    recovery (p.transition won .registered) 3 other .promote = none
  rw [stored, cold]
  refine ⟨.inr (.inl ?_), ?_, rfl, rfl, rfl, ?_, rfl⟩
  rotate_right 3
  · exact List.mem_cons_of_mem _ List.mem_cons_self
  · exact show ¬ ((some 20 : Option Nat) = some 30 ∨ 30 ∈ ([] : List Nat)) by decide
  · intro bad
    exact (by decide : (some 30 : Option Nat) ≠ some 20) bad.2.2.1
  · exact List.mem_cons_of_mem _ (List.mem_cons_of_mem _ List.mem_cons_self)
  · exact show ¬ (Register.protects (⟨[], none, []⟩ : Register Nat) 10) by
      simp [Register.protects]
  · exact show ¬ (Register.protects (⟨[], none, []⟩ : Register Nat) 30) by
      simp [Register.protects]

def parkedRoots (row : Nat → R) (prior catalog parked : D) : Nat → Register D :=
  localAt ((park row prior catalog parked).book .registered)

def parkedRegister (row : Nat → R) (prior catalog parked : D) : Register D :=
  parkedRoots row prior catalog parked (Alt.coldRoot row).through

theorem parkedWon (row : Nat → R) (prior catalog parked : D) :
    (parkedRegister row prior catalog parked).winner = some parked := by
  unfold parkedRegister parkedRoots
  rw [book_value, (transition_value row prior catalog parked _ rfl).2.2]
  rfl

theorem parkInterrupted (row : Nat → R) (prior catalog parked : D) :
    let p := park row prior catalog parked
    (Alt.cold row).head = .cold 15 (Alt.coldRoot row).root ∧
    p.object .sealed = none ∧
    (localAt (p.book .sealed) 15).winner = none ∧
    p.object .stored = some (15, parked) ∧
    (localAt (p.book .stored) 15).protects parked ∧
    (localAt (p.book .stored) 15).winner = none ∧
    (localAt (p.book .stored) 11).winner = some catalog ∧
    (parkedRegister row prior catalog parked).winner = some parked ∧
    (parkedRoots row prior catalog parked 11).live = [] ∧
    (parkedRoots row prior catalog parked 11).winner = none := by
  intro p
  obtain ⟨sealed, stored, cold⟩ := transition_value row prior catalog parked (promotedValue prior catalog) rfl
  unfold parkedRegister parkedRoots
  rw [book_value, book_value, book_value, sealed, stored, cold]
  exact ⟨(park row prior catalog parked).head, rfl, rfl, rfl, .inr (.inl List.mem_cons_self),
    rfl, rfl, rfl, rfl, rfl⟩

end Alternate

open _root_.Logkeeper.Composition

/-- Bind registration after put_cold to the object returned for the
    sealed request, including the header over the final writer cut.
    No retention or deletion rights follow from this read alone. -/
theorem parkedRequest {A : Type} (row : Nat → R) (prior catalog : NativeHistory.Digest R)
    {store : Store A (NativeHistory.Digest R)} (binding : Binding store)
    (db mask sealedMask : Nat) (image : Image A) (clear : image.material.owed = [])
    (canonical : store.validHeader (header store image 15 55 mask))
    (read : Opened store (certify store db (Alt.coldRoot row) image 55 mask sealedMask)) :
    let parked := store.digest (writePages image)
    (Alt.coldRoot row).Verified link seed (Alt.cold row) ∧
    (park row prior catalog parked).object .stored = some (15, read.fetched.bytes.catalog) ∧
    (parkedRegister row prior catalog parked).winner = some read.fetched.bytes.catalog ∧
    read.view.1.owed = [] := by
  have bytes : read.fetched.bytes = header store image 15 55 mask :=
    binding.header read.canonical canonical (RootRef.matches_exact read.exactRef).2.2.1
  refine ⟨Alt.verified_cold row, ?_, ?_, ?_⟩
  · rw [bytes] <;> rfl
  · rw [bytes] <;> rfl
  · exact (congrArg Header.owed bytes).trans clear

/-- A published catalog can be shared by two canonical headers.
    The response to this checkpoint must deliver its own obligations.
    X-1 binds both canonical headers, X-8 supplies the successful page read. -/
theorem requestObligations {A : Type} {store : Store A D} {request : RootRef Nat D}
    (binding : Binding store) (read : Opened store request)
    (won : (store.register request.db request.through).winner = some read.fetched.bytes.catalog)
    (other : Header D) (canonical : store.validHeader other)
    (same : other.catalog = read.fetched.bytes.catalog)
    (different : other.owed ≠ read.fetched.bytes.owed) :
    (store.register request.db request.through).winner = some other.catalog ∧
    store.hash other ≠ request.root ∧ read.view.1.owed ≠ other.owed := by
  refine ⟨won.trans (congrArg some same.symm), ?_, Ne.symm different⟩
  intro changed
  have digest := (RootRef.matches_exact read.exactRef).2.2.1
  have equal := binding.header canonical read.canonical (changed.trans digest.symm)
  exact different (congrArg Header.owed equal)

end
end RTDB.System.Multi.NativePublication
