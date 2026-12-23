import Logkeeper.Fold
import Logkeeper.Settlement
import Logkeeper.Catalog

/-!
# One root lifecycle (RTDB Phase 21 lane 11, DST seam 1)

A root is one identity (`RootId`: the position it covers and its top page digest, Rust
`RootPublished::names_root_of`, `RegisteredRoot`) with one record that waits: a catalog
`Settlement.Writer` with two lines.

* `published` (line 0): its `RootPublish` landed. Every publication of the root carries the same
  evidence, `proof id` (the position it covers), so a re-publication is the same observation again.
* `covered` (line 1): its erase jobs ran or are armed.

"Withheld" (Rust `WriterCore::withheld_root`) is the record unwritten with the `covered` line pending: the
reason is the line, not a state beside the record. Retirement is not a verdict: it is the CutView floor
passing the root's position (`retired`), a reading of the live, monotone `CatalogFloor`. The image a
root names is the Fold read at its cut (`CutView.read_admitted`), which no admitting floor changes.
Opening a segment is `Fold.clean` at the segment's floor: a cold-woken empty segment is the clean with
nothing retained after the checkpoint, served by the same `clean_reads`.

Every proof reads the shapes through their stated laws (`Settlement.Writer.step_absorbed`,
`tryWrite_of_record`, `Catalog.Writer.checkpoint`, `CutView.read_admitted`, `read_isSome_iff`,
`Fold.readCut_eq`, `Fold.clean_reads`); no shape definition is unfolded.

The DST histories these theorems close are stated in the coordination record `11-proof.md`
(H-REPUB, H-FLOOR, H-CUT, H-CRASH, H-RETIRE, H-OPEN); `Control` holds the countermodels.
-/

namespace RTDB.Writer.RootLife

/-- A root's identity: the position it covers and its top page digest. -/
structure RootId where
  through : Nat
  digest : Nat
  deriving DecidableEq, Repr

/-- Physical publication order. The logical frontier can have an offset. -/
def precedes (through publishedAt : Nat) : Bool := decide (through < publishedAt)

def acceptsCoverage (id : RootId) (publishedAt coveredAt : Nat) (target : RootId)
    (reference : Nat) : Bool :=
  precedes id.through publishedAt && decide (id = target ∧ publishedAt = reference ∧ reference < coveredAt)

/-- Projection for one identity. The latest publication is the only one a new
coverage may reference. Re-publication preserves an already closed line. -/
structure Positioned where
  publishedAt : Option Nat := none
  coveredAt : Option Nat := none
  sealedBy : Option RootId := none
  deriving DecidableEq, Repr

def project (s : Positioned) : Bool := s.coveredAt.isSome

inductive Observation where
  | publish (target : RootId) (position : Nat)
  | cover (target : RootId) (reference position : Nat)
  /-- An installed winner read from the predecessor, including on takeover. -/
  | seal (target : RootId)
  | other
  deriving DecidableEq, Repr

/-- Input is ordered by the committed log. A seal comes from the checked
predecessor. An invalid observation supplies no evidence (Rust refuses the frame). -/
def observe (id : RootId) (s : Positioned) : Observation → Positioned
  | .publish target pos =>
      { s with publishedAt := if id = target ∧ id.through < pos then some pos else none }
  | .cover target ref pos =>
      match s.sealedBy, s.publishedAt with
      | some _, _ => s
      | none, none => s
      | none, some p =>
          if acceptsCoverage id p pos target ref then
            { s with coveredAt := s.coveredAt.orElse (fun _ => some pos) }
          else s
  | .seal target =>
      if id.through = target.through then
        { s with sealedBy := some target, coveredAt := if id = target then some id.through else none }
      else s
  | .other => s

def replay (id : RootId) (start : Positioned) (log : List Observation) : Positioned :=
  log.foldl (observe id) start

theorem positioned_checkpoint (id : RootId) (start : Positioned) (p q : List Observation) :
    replay id start (p ++ q) = replay id (replay id start p) q :=
  Logkeeper.Fold.machine_checkpoint (observe id) start p q

/-- The register and the reader both project the resumed fold. Staging
holds enter the physical union but cannot supply coverage. -/
def retained (s : Positioned) (required stagedOrHeld : Bool) : Bool × Bool :=
  (project s && required, (project s && required) || stagedOrHeld)

theorem projection_checkpoint (id : RootId) (start : Positioned) (p q : List Observation)
    (required held : Bool) :
    retained (replay id start (p ++ q)) required held =
      retained (replay id (replay id start p) q) required held := by
  rw [positioned_checkpoint]

/-- The scan is already scoped to a database and outer checkpoint
position. A publisher orders candidates only within the writer epoch
encoding. The inner publication carries its own physical position. -/
def catalogCandidate (id : RootId) (epoch : Nat) (inner : RootId) : Bool :=
  decide (epoch < 2^64 ∧ inner.through = id.through ∧ inner.digest = id.digest)

/-- Join the position lookup to replayed coverage. A matching object
does not discharge a pending line. Resuming at any checkpoint gives
the same permission as reading the entire ordered register history. -/
theorem catalog_resume (id inner : RootId) (epoch : Nat) (start : Positioned)
    (p q : List Observation) :
    (project (replay id (replay id start p) q) && catalogCandidate id epoch inner) = true ↔
      project (replay id start (p ++ q)) = true ∧ epoch < 2^64 ∧ inner = id := by
  rw [positioned_checkpoint]
  cases id
  cases inner
  simp [catalogCandidate]

theorem catalog_controls :
    let id : RootId := ⟨4, 3⟩
    let history := [Observation.publish id 5, .cover id 5 6]
    project (replay id {} history) = true ∧
    catalogCandidate id 2 ⟨3, 3⟩ = false ∧
    catalogCandidate id (2^64) id = false ∧
    catalogCandidate id 1 id = true ∧
    project (replay id {} [.publish id 5]) = false := by decide

theorem coverage_exact (id target : RootId) (p ref pos : Nat) :
    project (observe id ⟨some p, none, none⟩ (.cover target ref pos)) = true ↔
      id.through < p ∧ id = target ∧ p = ref ∧ ref < pos := by
  have exactRef : acceptsCoverage id p pos target ref = true ↔
      id.through < p ∧ id = target ∧ p = ref ∧ ref < pos := by
    simp [acceptsCoverage, precedes]
  rw [← exactRef]
  cases h : acceptsCoverage id p pos target ref <;> simp [observe, h, project]

theorem coverage_absorbed (id target : RootId) (s : Positioned) (ref pos : Nat) :
    observe id (observe id s (.cover target ref pos)) (.cover target ref pos) =
      observe id s (.cover target ref pos) := by
  rcases s with ⟨p, c, sealedBy⟩
  cases sealedBy with
  | some => rfl
  | none =>
    cases p with
    | none => rfl
    | some p =>
      cases h : acceptsCoverage id p pos target ref <;> cases c <;> simp [observe, h]

theorem republish_projection (id target : RootId) (s : Positioned) (pos : Nat) :
    project (observe id s (.publish target pos)) = project s := rfl

/-- A proposed writerless seal enters the history only if its tagged position
has no winner. An already projected hot root defeats a late competing attempt. -/
def sealAttempt (current : Option RootId) (candidate : RootId) : Observation :=
  match current with
  | none => .seal candidate
  | some _ => .other

/-- RootRegister.resume_seals applies only the installed seal. An unprojected
log answer at that cut cannot displace it, in either replay order. -/
theorem seal_projection (id winner : RootId) (s : Positioned)
    (same : id.through = winner.through) :
    project (observe id s (.seal winner)) = decide (id = winner) := by
  by_cases h : id = winner <;> simp [observe, project, same, h]

theorem seal_exclusion (a b : RootId) (s t : Positioned)
    (same : b.through = a.through) (diff : b ≠ a) :
    project (observe a s (.seal a)) = true ∧ project (observe b t (.seal a)) = false := by
  rw [seal_projection a a s rfl, seal_projection b a t same]
  simp [diff]

/-- Every interleaving of ordinary log events preserves an installed winner.
A competing upload that loses its compare-and-swap is an ordinary event. -/
theorem seal_survives_log (id winner : RootId) (s : Positioned) (tail : List Observation)
    (same : id.through = winner.through) (hot : ∀ a, Observation.seal a ∉ tail) :
    project (replay id (observe id s (.seal winner)) tail) = decide (id = winner) := by
  have stable : ∀ start : Positioned, start.sealedBy = some winner →
      project (replay id start tail) = project start := by
    induction tail with
    | nil => intro start _; rfl
    | cons e es ih =>
      have rest : ∀ a, Observation.seal a ∉ es :=
        fun a h => hot a (List.mem_cons_of_mem _ h)
      intro start hs
      change project (replay id (observe id start e) es) = project start
      cases e with
      | «seal» a => exact False.elim (hot a (by simp))
      | other => exact ih rest start hs
      | publish target pos => exact ih rest (observe id start (.publish target pos)) hs
      | cover target ref pos =>
        have step : observe id start (.cover target ref pos) = start := by simp [observe, hs]
        rw [step]
        exact ih rest start hs
  rw [stable (observe id s (.seal winner)) (by simp [observe, same]), seal_projection id winner s same]

theorem resume_seals (id winner : RootId) (s : Positioned) (tail : List Observation)
    (same : id.through = winner.through) (hot : ∀ a, Observation.seal a ∉ tail) :
    project (observe id (replay id s tail) (.seal winner)) =
      project (replay id (observe id s (.seal winner)) tail) := by
  rw [seal_projection id winner _ same, seal_survives_log id winner s tail same hot]

/-- An installed seal covers its root with no cover row in the log. It does not
supply an applied publication, and the seal of another object covers nothing here. -/
theorem seal_without_cover (id other : RootId)
    (same : id.through = other.through) (diff : id ≠ other) :
    project (replay id {} [.seal id]) = true ∧
    (replay id {} [.seal id]).publishedAt = none ∧
    project (replay id {} [.seal other]) = false := by
  refine ⟨(seal_projection id id {} rfl).trans (decide_eq_true rfl), ?_,
    (seal_projection id other {} same).trans (decide_eq_false diff)⟩
  simp [replay, observe]

theorem competing_seal_orders :
    let a : RootId := ⟨7, 1⟩
    let b : RootId := ⟨7, 2⟩
    let hot : List Observation := [.publish b 10, .cover b 10 12]
    let before := [sealAttempt none a] ++ hot
    let takeover := hot ++ [.seal a]
    let late := hot ++ [sealAttempt (some b) a]
    (project (replay a {} before), project (replay b {} before)) = (true, false) ∧
    (project (replay a {} takeover), project (replay b {} takeover)) = (true, false) ∧
    (project (replay a {} late), project (replay b {} late)) = (false, true) ∧
    project (replay b {} hot) ≠ project (replay b {} takeover) := by
  decide

/-- Once required evidence is fixed, changing a physical hold cannot authorize a fork. -/
theorem hold_independent (s : Positioned) (required a b : Bool) :
    (retained s required a).1 = (retained s required b).1 := rfl

/-- The certified image stores the latest publication and retains coverage
for required bases. The required set can shrink after a segment drop.
The suffix still sees an outstanding publication across the cut. -/
def compact (s : Positioned) (keep : Bool) : Positioned :=
  { s with coveredAt := if keep then s.coveredAt else none,
           sealedBy := if keep then s.sealedBy else none }

theorem compact_projection (id : RootId) (s : Positioned) (p q : List Observation)
    (keep required held : Bool) (basis : required = true → keep = true) :
    retained (replay id (compact (replay id s p) keep) q) required held =
      retained (replay id s (p ++ q)) required held := by
  rw [positioned_checkpoint]
  cases required with
  | false => simp [retained]
  | true => simp [compact, basis rfl]

/-- A second clean may forget more positions. A basis still consulted by
the reader must have survived both cuts. Physical holds may change freely. -/
theorem resumed_collection (id : RootId) (s : Positioned) (p q tail : List Observation)
    (first second required held : Bool)
    (kept : required = true → first = true ∧ second = true) :
    retained (replay id (compact (replay id (compact (replay id s p) first) q) second) tail)
      required held = retained (replay id s (p ++ q ++ tail)) required held := by
  cases required with
  | false => simp [retained]
  | true =>
    obtain ⟨a, b⟩ := kept rfl
    rw [positioned_checkpoint id s (p ++ q) tail, positioned_checkpoint id s p q]
    simp [compact, a, b]

/-- Required positions come from the log and seat floors and the ends
of retained predecessor segments. A dropped prefix no longer contributes
bases. A later reader can still hold an image independently. -/
def replayBases (logFloor seatFloor : Nat) (ends : List Nat) : List Nat :=
  (logFloor - 1) :: (seatFloor - 1) :: ends

theorem retained_tail_resume (id : RootId) (s : Positioned) (p q tail : List Observation)
    (logFloor seatFloor : Nat) (dropped more remaining : List Nat) (held : Bool) :
    let need := fun ends => decide (id.through ∈ replayBases logFloor seatFloor ends)
    retained (replay id (compact (replay id (compact (replay id s p)
      (need (dropped ++ more ++ remaining))) q) (need (more ++ remaining))) tail)
      (need remaining) held = retained (replay id s (p ++ q ++ tail)) (need remaining) held := by
  intro need
  apply resumed_collection
  simp only [need, decide_eq_true_eq, replayBases, List.mem_cons, List.mem_append]
  intro member
  rcases member with h | h | h <;> simp [h]

/-- Preselecting the hot map before merging the register cannot lose a
consulted position. A global maximum from the hot map is its own maximum.
A register competitor still wins at the same physical position. -/
theorem sparse_hot_projection (hot installed : List RootId) (bases : List Nat)
    (id : RootId) :
    let wanted := fun (rows : List RootId) =>
      id.through ∈ bases ∨ ∀ r ∈ rows, r.through ≤ id.through
    (id ∈ hot ∧ wanted hot ∧ wanted (installed ++ hot) ∧
      ∀ r ∈ installed, r.through ≠ id.through) ↔
    (id ∈ hot ∧ wanted (installed ++ hot) ∧ ∀ r ∈ installed, r.through ≠ id.through) := by
  intro wanted
  constructor
  · exact fun ⟨hit, _, overall, free⟩ => ⟨hit, overall, free⟩
  · rintro ⟨hit, overall, free⟩
    refine ⟨hit, ?_, overall, free⟩
    rcases overall with required | newest
    · exact Or.inl required
    · exact Or.inr fun r member => newest r (List.mem_append.mpr (.inr member))

theorem same_digest_changed_cut :
    catalogCandidate ⟨7, 1⟩ 0 ⟨8, 1⟩ = false ∧
    retained {} false true = (false, true) := by
  decide

/-- A lost reply leaves no observation of its own. The first landed control
after an arbitrary suffix of ordinary writes closes precisely the matching line. -/
theorem resumed_after_writes (id : RootId) (p pos : Nat) (writes : List Observation)
    (hp : id.through < p) (hc : p < pos) (ordinary : ∀ e ∈ writes, e = .other) :
    project (replay id {} ([.publish id p] ++ writes ++ [.cover id p pos])) = true := by
  have unchanged : ∀ s, replay id s writes = s := by
    induction writes with
    | nil => intro s; rfl
    | cons e es ih =>
      have he := ordinary e (by simp)
      subst e
      intro s
      exact ih (fun x hx => ordinary x (by simp [hx])) s
  rw [positioned_checkpoint, positioned_checkpoint, unchanged]
  have opened : replay id {} [.publish id p] = ⟨some p, none, none⟩ := by
    simp [replay, observe, hp]
  rw [opened]
  exact (coverage_exact id id p p pos).mpr ⟨hp, rfl, rfl, hc⟩

/-- The checkpoint must retain the publication reference, even though its
visible answer is identical to that of an empty history. -/
theorem pending_projection_insufficient :
    let id : RootId := ⟨7, 42⟩
    let pending := replay id {} [.publish id 10, .other]
    project pending = project {} ∧
      project (observe id pending (.cover id 10 12)) ≠ project (observe id {} (.cover id 10 12)) := by
  decide

theorem lost_reply_and_wrong_reference :
    let id : RootId := ⟨7, 42⟩
    let p : List Observation := [.publish id 10, .other]
    let tail : List Observation := [.cover id 10 12, .cover id 10 13, .publish id 14]
    (replay id {} (p ++ tail)).coveredAt = some 12 ∧
      project (replay id {} (p ++ [.cover id 9 12])) = false ∧
      project (replay id {} (p ++ [.cover ⟨7, 43⟩ 10 12])) = false ∧
      project (replay id {} (p ++ [.cover id 10 10])) = false ∧
      retained (replay id {} p) true true = (false, true) := by
  decide

/-- The evidence a root's line is decided by: the position the root covers. -/
structure Proof where
  through : Nat
  deriving DecidableEq, Repr

/-- Every proof proves; its time is the position it covers. -/
def spec : Logkeeper.Settlement.Spec Proof := ⟨fun _ => true, fun p => p.through⟩

/-- The one record of one root. -/
abbrev Root := Logkeeper.Settlement.Writer RootId Proof

/-- The line its `RootPublish` decides. -/
def published : Nat := 0

/-- The line its erase coverage decides. -/
def covered : Nat := 1

/-- A root staged (its objects written): both lines open, nothing written. -/
def staged (id : RootId) : Root := Logkeeper.Settlement.Writer.start id 2

/-- The observation every publication of `id` makes. -/
def proof (id : RootId) : Logkeeper.Settlement.Verdict Proof := .decided ⟨id.through⟩

/-- Withheld: unwritten, with coverage still pending. -/
def Withheld (w : Logkeeper.Settlement.Writer RootId Proof) : Prop := w.record = none ∧ w.lines[covered]? = some .pending

theorem proof_not_revoked (id : RootId) : proof id ≠ .revoked := by
  simp [proof]

/-- **H-REPUB.** Publishing a root again is absorbed: the step is only `tryWrite`. -/
theorem republish_absorbed (w : Logkeeper.Settlement.Writer RootId Proof) (h : w.lines[published]? = some (proof w.statement)) :
    w.step spec published (proof w.statement) = w.tryWrite spec :=
  Logkeeper.Settlement.Writer.step_absorbed spec w published _ h
    (Logkeeper.Settlement.Verdict.join_idem _) (proof_not_revoked _)

/-- **H-REPUB, written root.** A published root re-published is the same record. -/
theorem republish_written (w : Logkeeper.Settlement.Writer RootId Proof) {r : Logkeeper.Settlement.Record RootId Proof}
    (hr : w.record = some r) (h : w.lines[published]? = some (proof w.statement)) :
    w.step spec published (proof w.statement) = w := by
  rw [republish_absorbed w h, Logkeeper.Settlement.Writer.tryWrite_of_record spec w hr]

/-- **H-CRASH.** A crash between observations is a prefix replay (`Catalog.Writer.checkpoint`): the
successor folds the log from the predecessor's record, and re-observing what landed is
`republish_absorbed`. -/
theorem crash_replay (w : Logkeeper.Settlement.Writer RootId Proof) (p q : List (Nat × Logkeeper.Settlement.Verdict Proof)) :
    w.run spec (p ++ q) = (w.run spec p).run spec q :=
  Logkeeper.Catalog.Writer.checkpoint spec w p q

/-- The image a root names, read at its cut under any admitting floor. -/
theorem image_at_floor {E M : Type} (F : Logkeeper.Fold.Fold E M) (at_ : E → Nat) (id : RootId)
    (floor head : Nat) (s : List E) (hf : floor ≤ id.through) (hh : id.through ≤ head) :
    Logkeeper.Catalog.CutView.read F at_ ⟨id.through, floor, head⟩ s = some (F.readCut at_ id.through s) :=
  Logkeeper.Catalog.CutView.read_admitted F at_ ⟨id.through, floor, head⟩ s hf hh

/-- **H-FLOOR.** A root's image does not depend on the floor: a floor raised by the root's own
publication, a `HistoryFloorRaised`, or the pruning and compaction a raise drives, reads the same
root. -/
theorem image_floor_free {E M : Type} (F : Logkeeper.Fold.Fold E M) (at_ : E → Nat) (id : RootId)
    (f g head : Nat) (s : List E) (hf : f ≤ id.through) (hg : g ≤ id.through) (hh : id.through ≤ head) :
    Logkeeper.Catalog.CutView.read F at_ ⟨id.through, f, head⟩ s =
      Logkeeper.Catalog.CutView.read F at_ ⟨id.through, g, head⟩ s :=
  (image_at_floor F at_ id f head s hf hh).trans (image_at_floor F at_ id g head s hg hh).symm

/-- **H-CUT.** Records applied after a root's cut (a transaction served while its boundary cut is
pending) do not move the image the root names. -/
theorem image_ignores_later {E M : Type} (F : Logkeeper.Fold.Fold E M) (at_ : E → Nat) (c : Nat)
    (s later : List E) (h : ∀ e ∈ later, c < at_ e) :
    F.readCut at_ c (s ++ later) = F.readCut at_ c s := by
  have hn : later.filter (fun e => decide (at_ e ≤ c)) = [] :=
    List.filter_eq_nil_iff.mpr (fun e he => by
      have := h e he
      simp
      omega)
  rw [Logkeeper.Fold.Fold.readCut_eq, Logkeeper.Fold.Fold.readCut_eq, List.filter_append, hn, List.append_nil]

/-- Retirement: the floor has passed the root's position. A reading, not a stored state. -/
def retired (floor : Nat) (id : RootId) : Bool := decide (id.through < floor)

/-- **H-RETIRE.** Retirement is monotone in the floor: no record merges it, so none can conflict. -/
theorem retired_mono {f g : Nat} (le : f ≤ g) (id : RootId) (h : retired f id = true) :
    retired g id = true := by
  simp only [retired, decide_eq_true_eq] at *
  omega

/-- A retired root's view is refused (`CutView.read_isSome_iff`). -/
theorem retired_refuses {E M : Type} (F : Logkeeper.Fold.Fold E M) (at_ : E → Nat) (id : RootId)
    (floor head : Nat) (s : List E) (h : retired floor id = true) :
    (Logkeeper.Catalog.CutView.read F at_ ⟨id.through, floor, head⟩ s).isSome = false := by
  have hlt : id.through < floor := by simpa [retired] using h
  cases hr : (Logkeeper.Catalog.CutView.read F at_ ⟨id.through, floor, head⟩ s).isSome with
  | false => rfl
  | true =>
    have hle := ((Logkeeper.Catalog.CutView.read_isSome_iff F at_ _ s).mp hr).1
    exact absurd hle (Nat.not_le.mpr hlt)

/-- **H-OPEN.** Opening a segment is one `Fold.clean`. A cold-woken segment with nothing after its
checkpoint (floor `log.length + 1`) serves the checkpoint read exactly as the uncleaned log does, so
publishing a root on it needs no special case. -/
theorem open_empty_serves {E M : Type} (F : Logkeeper.Fold.Fold E M) (log : List E) :
    F.readAt (F.clean log (log.length + 1)) log.length = Logkeeper.Fold.Fold.readLog F log log.length := by
  rw [F.clean_reads log (log.length + 1) log.length (Nat.succ_pos _) (by omega)]
  simp

/-! ## The read floor: a Fold of the log's witnessed record times (owner addendum 3)

The floor (`CatalogFloor`) is the fold of the floor events the log carries (Rust `FoldImage::fold_publish` of a
`RootPublish`'s witnessed `t_through` under its window, `FoldImage::fold_raise` of a
`HistoryFloorRaised`'s witnessed batch time). Its inputs are log entries only: no clock is read, so a
wall clock in 2026 or in 1970 cannot move it, and every replica folding the same log reaches the same
floor (`floor_checkpoint`). Its magnitude never reaches a root's identity (`image_floor_free`). -/

/-- A floor event: a root published through witnessed time `t_through` under history window `window`,
or the floor raised to witnessed time `t`. -/
inductive FloorEvent where
  | publish (t_through window : Nat)
  | raise (t : Nat)
  deriving DecidableEq, Repr

/-- One floor step: the floor rises to the event's instant and never falls. A window reaching before the
origin leaves the floor where it was (`t_through - window` is `0`): it admits everything, which is
exactly what such a window means. -/
def floorStep (f : Nat) : FloorEvent → Nat
  | .publish t w => max f (t - w)
  | .raise t => max f t

theorem floorStep_mono (f : Nat) (e : FloorEvent) : f ≤ floorStep f e := by
  cases e with
  | publish t w => exact Nat.le_max_left f (t - w)
  | raise t => exact Nat.le_max_left f t

/-- The live floor after the floor events `es`, from the opened root's floor `start`. -/
def floor (start : Nat) (es : List FloorEvent) : Nat := es.foldl floorStep start

/-- **Monotone** (`Fold.machine_invariant`): the live floor never falls below where it opened. -/
theorem floor_monotone (start : Nat) (es : List FloorEvent) : start ≤ floor start es :=
  Logkeeper.Fold.machine_invariant floorStep (fun f => start ≤ f)
    (fun f e hf => Nat.le_trans hf (floorStep_mono f e)) es start (Nat.le_refl start)

/-- **A replica agrees** (`Fold.machine_checkpoint`): the floor after a log is the floor after its
prefix, folded on with the rest. A replica opened at the prefix's root computes the writer's floor. -/
theorem floor_checkpoint (start : Nat) (p q : List FloorEvent) :
    floor start (p ++ q) = floor (floor start p) q :=
  Logkeeper.Fold.machine_checkpoint floorStep start p q

/-- A root the live floor has retired stays retired as the log goes on. -/
theorem retired_stays (start : Nat) (p q : List FloorEvent) (id : RootId)
    (h : retired (floor start p) id = true) : retired (floor start (p ++ q)) id = true := by
  rw [floor_checkpoint]
  exact retired_mono (floor_monotone (floor start p) q) id h

/- A slot stands for one root reference or one poll notification. Owner is the
allocation captured by the read, not a counter attached to the key. A clone
uses that allocation. Replacing the store or seat allocates another slot. -/
namespace Residence

abbrev Slots := Nat → Option Nat

def finish (slots : Slots) (owner value : Nat) : Slots :=
  fun observed => if observed = owner then some value else slots observed

/-- Arbitrarily many old completions, including ones racing the replacement. -/
theorem detached (old fresh : Nat) (apart : fresh ≠ old) (writes : List Nat) (slots : Slots) :
    (writes.foldl (fun s v => finish s old v) slots) fresh = slots fresh := by
  induction writes generalizing slots with
  | nil => rfl
  | cons v vs ih =>
    rw [List.foldl_cons, ih]
    simp [finish, apart]

theorem clone_observes (slots : Slots) (owner v : Nat) :
    finish slots owner v owner = some v := by simp [finish]

/-- An installation supplies the unseated profile. Only a seated verifier overrides it. -/
def effective (installed : Nat) (verifier : Option Nat) : Nat := verifier.getD installed

theorem reopen (installed old fresh : Nat) (apart : fresh ≠ old) (writes : List Nat) :
    effective installed none = installed ∧
    (writes.foldl (fun s v => finish s old v) (fun _ => none) : Slots) fresh = none :=
  ⟨rfl, detached old fresh apart writes (fun _ => none)⟩

theorem replacement (installed verifier : Nat) :
    effective installed (some verifier) = verifier := rfl

/-- Reusing the old allocation lets a delayed poll wake a cold replacement. -/
theorem shared_wakes : finish (fun _ => none) 0 41 0 ≠ none := by decide

theorem default_loses_profile : effective 0 none ≠ effective 1 none := by decide

end Residence

namespace Control

/-- The image-comparison rule the collapse deletes: a root's image carries the floor it was read under. -/
def floored (floor : Nat) (id : RootId) : Nat × RootId := (floor, id)

/-- Countermodel for `image_floor_free`'s reading: under the floored rule the same root, re-read after
its own publication raised the floor, is "another root", and the re-publication is refused
(c6204b4056, 43790e6e2a: `rtdb/multi-replay`). -/
theorem floored_refuses (id : RootId) : floored 1 id ≠ floored 2 id := by
  simp [floored]

/-- Countermodel for `image_ignores_later`'s hypothesis: an entry at or before the cut does move the image. -/
theorem earlier_moves : (fun (l : List Nat) => l.filter (fun e => decide (e ≤ 1))) ([0] ++ [1]) ≠ [0] := by
  decide

end Control

end RTDB.Writer.RootLife
