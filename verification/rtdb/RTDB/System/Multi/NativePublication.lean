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
    simp [Inventory.select, List.contains_iff_mem.mpr held, won]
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
      then some (write current epoch (.add p true)) else none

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

/-- A direct flush stages before the X-3 durable put. Start the new
    tenure at its boundary and protect the pending catalog after file 6. -/
def stage (image : Prepared row D) : Tagged (Option D) :=
  let birth := Proposal.covered (imported D)
  let prior := write ⟨0, empty (Option D)⟩ 1 (.hot [0] birth none)
  let started := write prior 2 (.hot [0, 3] birth none)
  write started 2 (.hot [0, image.point.1] birth (some image.identity))

/-- The X-3 successful put returns the exact staged object. Follow-up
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

/-- Separate interrupted branch, before the terminal packet. The successor
    of the failed second writer seals at 11. Its boundary cut at 12 freezes
    no further rows. A replacement through 11 needs its own object, append
    at 13 and coverage. These are register-level controls for that branch,
    independent of the uninterrupted history's terminal and sibling. -/
inductive Replacement where
  | staged
  | stored
  | uncertain
  | applied (chain : List Job)

def replaceAtBoundary (current : Tagged D) (earlier later : Point D)
    (outcome : Replacement) : Tagged D :=
  let required := [0, earlier.1, later.1]
  let staged := write current 3 (.hot required (.withheld earlier) (some later))
  match outcome with
  | .staged | .stored | .uncertain => staged
  | .applied chain =>
    let next := if covered chain then Proposal.covered later else .withheld later
    write staged 3 (.hot required next none)

theorem takeover [DecidableEq D] (later : D) :
    let point := (prepare row catalog).identity
    let stopped := record row catalog (.afterSwap [.owed])
    let next := opened stopped.book.value point
    let claimed := write stopped.book 3 (.hot [0, 3, 11] next none)
    let cut := replaceAtBoundary claimed point (11, some later)
    let promoted := cut (.applied [.ran, .armed])
    next = .withheld point ∧
    (claimed.value.roots 0).winner = some none ∧
    (claimed.value.roots 3).winner = none ∧
    (claimed.value.roots 3).protects (some catalog) ∧
    cas claimed claimed.tag 2 (.hot [3] (.covered point) none) = (.fenced, claimed) ∧
    ((cut .stored).value.roots 11).winner = none ∧
    ((cut .uncertain).value.roots 11).winner = none ∧
    ((cut (.applied [.armed, .owed])).value.roots 11).winner = none ∧
    (promoted.value.roots 11).winner = some (some later) ∧
    (promoted.value.roots 3).winner = none ∧
    (promoted.value.roots 0).winner = some none := by
  exact ⟨rfl, rfl, rfl, .inr (.inl List.mem_cons_self), rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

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
    exact if_pos confirmed
  simp only [recognized]
  exact ⟨rfl, rfl, rfl⟩

end
end RTDB.System.Multi.NativePublication
