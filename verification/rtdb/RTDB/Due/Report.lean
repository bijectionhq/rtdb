import Std
import Logkeeper.ProtocolBasis
import RTDB.Cell.ReceiptRace
import RTDB.Reclaim.Log

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
Pass C2: `SealPlan`, `ReportPosition` and the due set (Pass C §3.3, §5, T11a-P/C/I; DEVIATIONS.md Amendment 7).

Production correspondence (`shells/due-report.json`):
- `rust/crates/attachment/src/due.rs` orders reports by `Position.cmp` and applies them by `applyReport`.
  The link area `due_report` binds `step`, `writeJoin` and `losesKey` to `due/report_step.rs`.
  The per-key join in `due/purpose.rs` uses `due/first_step.rs` to select the first payload on ties.
- `rust/crates/dues/src/lib.rs` derives a set of purposes (`derive`).
- `rust/crates/cell/src/lifecycle/acts.rs`: `SealPlan::{bracketed, for_park, for_drop, unbracketed}` and the order of
  `LifecycleActs::execute_seal_plan` (cover, seal, exact).
- `rust/crates/cell-due/src/due_runner.rs`: `DueRunner::fire_purpose` (`fire`), and the report order of
  `report_due`.

A due set is a map from `DueKey` to the purpose stored under it; `DueSet::from_iter` keeps one entry per key, so the
map is the normal form. "Covers" is the superset of keys. Instants are integers.
-/

namespace RTDB.Due.Report

/-- `ReportStage`: `Cover < Sealed(lsn)`, sealed stages ordered by log position. -/
inductive Stage where
  | cover
  | sealed (lsn : Nat)
  deriving DecidableEq

/-- `ReportPosition`, ordered version first. -/
structure Position where
  version : Nat
  stage : Stage
  deriving DecidableEq

def Stage.cmp : Stage → Stage → Ordering
  | .cover, .cover => .eq
  | .cover, .sealed _ => .lt
  | .sealed _, .cover => .gt
  | .sealed a, .sealed b => if a < b then .lt else if b < a then .gt else .eq

def Position.cmp (p q : Position) : Ordering :=
  if p.version < q.version then .lt else if q.version < p.version then .gt else p.stage.cmp q.stage

/-- `DueKey`, for the purposes the laws read. -/
inductive Key where
  | erase
  | collect
  | pin
  | rowExpiry
  | row (row : Nat)
  | app
  | dispose
  deriving DecidableEq

/-- `DuePurpose`, for the purposes the laws read. -/
inductive Purpose where
  | erase (dueAt : Option Int)
  | collect (dueAt : Option Int)
  | pin (instant : Int)
  | rowExpiry (instant : Int)
  | row (row : Nat) (instant : Int)
  | app (instant : Int)
  | dispose (instant : Int)
  deriving DecidableEq

/-- The first of two instants. No instant is now, as `due_commit` reads it. -/
def minOpt : Option Int → Option Int → Option Int
  | some a, some b => some (if a ≤ b then a else b)
  | _, _ => none

/-- The stored payload wins whenever the earliest instant is already its own. -/
def keepsLeft (held incoming : Option Int) : Prop := minOpt held incoming = held

theorem equal_instants_keep_the_stored_payload (at_ : Option Int) : keepsLeft at_ at_ := by
  cases at_ <;> simp [keepsLeft, minOpt]

/-- A duty due now stays due now, whatever later instant another cover names. -/
theorem due_now_stays (b : Option Int) : minOpt none b = none ∧ minOpt b none = none := by
  cases b <;> exact ⟨rfl, rfl⟩

/-- `DuePurpose::join`: toward firing. -/
def Purpose.join : Purpose → Purpose → Purpose
  | .erase a, .erase b => .erase (minOpt a b)
  | .collect a, .collect b => .collect (minOpt a b)
  | .pin a, .pin b => .pin (if a ≤ b then a else b)
  | .rowExpiry a, .rowExpiry b => .rowExpiry (if a ≤ b then a else b)
  | .row r a, .row s b => if a ≤ b then .row r a else .row s b
  | .app a, .app b => if a ≤ b then .app a else .app b
  | .dispose a, .dispose b => .dispose (if a ≤ b then a else b)
  | a, _ => a

abbrev DueSet := Key → Option Purpose

/-- `DueSet::join`: the per-key join. -/
def joinSets (a b : DueSet) : DueSet := fun k =>
  match a k, b k with
  | some x, some y => some (x.join y)
  | some x, none => some x
  | none, y => y

/-- `big` holds an entry for every key `small` holds. -/
def Covers (big small : DueSet) : Prop := ∀ k, (small k).isSome = true → (big k).isSome = true

def Stage.isCover : Stage → Bool
  | .cover => true
  | .sealed _ => false

/-- `DueSet::apply_report`: the stored record after an incoming report. -/
def applyReport : Option (Position × DueSet) → Position → DueSet → Position × DueSet
  | none, p, s => (p, s)
  | some (cp, cs), p, s =>
    match p.cmp cp with
    | .lt =>
      if cp.stage.isCover && !p.stage.isCover then (cp, joinSets cs s) else (cp, cs)
    | .eq => if p.stage.isCover then (cp, joinSets cs s) else (cp, cs)
    | .gt => if p.stage.isCover then (cp, joinSets cs s) else (p, s)

/-- What the stored report does with an incoming one, by their positions alone. -/
inductive Step where
  | keep
  | join
  | replace
  deriving DecidableEq

/-- `report_step`. -/
def step (stored incoming : Position) : Step :=
  match incoming.cmp stored with
  | .lt => if stored.stage.isCover && !incoming.stage.isCover then .join else .keep
  | .eq => if incoming.stage.isCover then .join else .keep
  | .gt => if incoming.stage.isCover then .join else .replace

/-- `applyReport` is the step's outcome over the two sets. -/
theorem applyReport_step (cp p : Position) (cs s : DueSet) :
    applyReport (some (cp, cs)) p s =
      match step cp p with
      | .keep => (cp, cs)
      | .join => (cp, joinSets cs s)
      | .replace => (p, s) := by
  simp only [applyReport, step]
  cases p.cmp cp <;> cases cp.stage.isCover <;> cases p.stage.isCover <;> rfl

/-- A joined report is written only if it changes the stored set. -/
def writeJoin (unchanged : Bool) : Prop := unchanged = false

/-- A key of the old set ends when a replacement no longer names it. -/
def losesKey (retained : Bool) : Prop := retained = false

theorem skipping_an_unchanged_join_preserves_the_report (cp p : Position) (cs s : DueSet)
    (joins : step cp p = .join) (same : Bool) (observed : same = true ↔ joinSets cs s = cs)
    (skip : ¬ writeJoin same) : applyReport (some (cp, cs)) p s = (cp, cs) := by
  have unchanged : same = true := by cases same <;> simp_all [writeJoin]
  rw [applyReport_step, joins]
  simp [observed.mp unchanged]

theorem only_removed_keys_end_on_replacement (cp p : Position) (cs s : DueSet) (k : Key)
    (replaces : step cp p = .replace) (held : (cs k).isSome = true) :
    losesKey (s k).isSome ↔ (cs k).isSome = true ∧ (applyReport (some (cp, cs)) p s).2 k = none := by
  rw [applyReport_step, replaces]
  cases h : s k <;> simp [losesKey, held, h]

/-- `derive`'s inputs. -/
structure Input where
  erase : Option (Option Int)
  collect : Option (Option Int)
  pin : Option Int
  rowExpiry : Option Int
  rows : Nat → Option Int
  app : Option Int
  dispose : Option Int

inductive Disposition where
  | serving
  | parked
  | dropped
  | moved
  deriving DecidableEq

def deriveLive (i : Input) (parked : Bool) : DueSet := fun k =>
  match k with
  | .erase => i.erase.map Purpose.erase
  | .collect => i.collect.map Purpose.collect
  | .pin => i.pin.map Purpose.pin
  | .rowExpiry => if parked then i.rowExpiry.map Purpose.rowExpiry else none
  | .row r => (i.rows r).map (Purpose.row r)
  | .app => i.app.map Purpose.app
  | .dispose => none

def deriveDropped (i : Input) : DueSet := fun k =>
  match k with
  | .dispose => i.dispose.map Purpose.dispose
  | _ => none

/-- `derive`. -/
def derive (i : Input) : Disposition → DueSet
  | .serving => deriveLive i false
  | .parked => deriveLive i true
  | .dropped => deriveDropped i
  | .moved => fun _ => none

/-- `HeadFireState`. -/
inductive Head where
  | hot
  | cold
  | suspended
  | endDropped
  | endMoved
  | otherEnd
  deriving DecidableEq

/-- What `DueRunner::fire_purpose` does with one purpose at a head. -/
inductive Fire where
  | fireRow
  | deferred
  | superseded
  | run (wakes : Bool)
  deriving DecidableEq

def Purpose.poolLevel : Purpose → Bool
  | .erase _ => true
  | .collect _ => true
  | .dispose _ => true
  | _ => false

/-- `DueRunner::fire_purpose`. -/
def fire : Purpose → Head → Fire
  | .row _ _, h =>
    match h with
    | .suspended => .deferred
    | .endMoved => .superseded
    | .endDropped => .superseded
    | .otherEnd => .superseded
    | .hot => .fireRow
    | .cold => .fireRow
  | p, _ => .run (!p.poolLevel)

/-- Whether firing takes a wake permit. -/
def Fire.wakes : Fire → Bool
  | .fireRow => true
  | .run w => w
  | _ => false

/-- A row deadline's firings along successive head states: deferred while suspended, fired once at a live head,
superseded at an end; a fired or superseded item leaves the set. -/
def rowFiresWith (f : Purpose → Head → Fire) (r : Nat) (instant : Int) : List Head → Nat
  | [] => 0
  | h :: rest =>
    match f (.row r instant) h with
    | .fireRow => 1
    | .deferred => rowFiresWith f r instant rest
    | _ => 0

/-! ## Laws -/

theorem joinSets_left (a b : DueSet) : Covers (joinSets a b) a := by
  unfold Covers
  intro k h
  unfold joinSets
  cases ha : a k <;> cases hb : b k <;> simp_all

theorem joinSets_right (a b : DueSet) : Covers (joinSets a b) b := by
  unfold Covers
  intro k h
  unfold joinSets
  cases ha : a k <;> cases hb : b k <;> simp_all

theorem covers_refl (a : DueSet) : Covers a a := by
  unfold Covers
  intro k h
  exact h

/-- Within one version a cover is below every sealed report, and a higher version outranks either stage. -/
theorem a_cover_ranks_below_the_seal_of_its_version (v lsn : Nat) :
    Position.cmp ⟨v, .cover⟩ ⟨v, .sealed lsn⟩ = .lt ∧ Position.cmp ⟨v, .sealed lsn⟩ ⟨v, .cover⟩ = .gt := by
  simp [Position.cmp, Stage.cmp]

theorem a_higher_version_outranks_any_stage (v w : Nat) (s t : Stage) (higher : v < w) :
    Position.cmp ⟨w, t⟩ ⟨v, s⟩ = .gt := by
  have h1 : ¬ w < v := by omega
  simp [Position.cmp, h1, higher]

/-- A cover written after the confirmed seal of its version never replaces the post-seal report. -/
theorem a_late_cover_never_replaces_the_post_seal_report (v lsn : Nat) (exact cover : DueSet) :
    applyReport (some (⟨v, .sealed lsn⟩, exact)) ⟨v, .cover⟩ cover = (⟨v, .sealed lsn⟩, exact) := by
  simp [applyReport, Position.cmp, Stage.cmp, Stage.isCover]

/-- Equal covers join, so neither racer's hedge is lost. -/
theorem equal_covers_join (v : Nat) (a b : DueSet) :
    applyReport (some (⟨v, .cover⟩, a)) ⟨v, .cover⟩ b = (⟨v, .cover⟩, joinSets a b) ∧
      Covers (joinSets a b) a ∧ Covers (joinSets a b) b := by
  refine ⟨?_, joinSets_left a b, joinSets_right a b⟩
  simp [applyReport, Position.cmp, Stage.cmp, Stage.isCover]

/-- The exception for a first, unconfirmed cover does not apply to a sealed position. -/
theorem sealed_ignores_lower_or_equal (p : Position) (version lsn : Nat) (stored incoming : DueSet)
    (lower : p.cmp ⟨version, .sealed lsn⟩ = .lt) :
    let q : Position := ⟨version, .sealed lsn⟩
    applyReport (some (q, stored)) p incoming = (q, stored) ∧
      applyReport (some (q, stored)) q incoming = (q, stored) := by
  intro q
  constructor
  · simp [q, applyReport, lower, Stage.isCover]
  · simp [q, applyReport, Position.cmp, Stage.cmp, Stage.isCover]

/-- A cover joins the standing report at its existing position. Only
the confirmed higher seal replaces it, so a failed seal has not moved
the comparison point past reports from the surviving tenure. -/
theorem a_bracketed_seal_keeps_the_report_a_superset (v lsn : Nat) (prior : Position) (standing exact : DueSet)
    (before : prior.version ≤ v) :
    let covered := applyReport (some (prior, standing)) ⟨v + 1, .cover⟩ (joinSets standing exact)
    covered.1 = prior ∧ Covers covered.2 standing ∧ Covers covered.2 exact ∧
      applyReport (some covered) ⟨v + 1, .sealed lsn⟩ exact =
        (⟨v + 1, .sealed lsn⟩, exact) := by
  have higher (stage : Stage) : Position.cmp ⟨v + 1, stage⟩ prior = .gt := by
    have h1 : ¬ v + 1 < prior.version := by omega
    have h2 : prior.version < v + 1 := by omega
    simp [Position.cmp, h1, h2]
  have joined : applyReport (some (prior, standing)) ⟨v + 1, .cover⟩ (joinSets standing exact) =
      (prior, joinSets standing (joinSets standing exact)) := by
    simp [applyReport, higher, Stage.isCover]
  rw [joined]
  refine ⟨rfl, joinSets_left _ _, ?_, ?_⟩
  · exact fun k held => joinSets_right standing _ k (joinSets_right standing exact k held)
  · simp [applyReport, higher, Stage.isCover]

/-- A serving report is sealed at the observed writer epoch and folded
position. Delivery alone does not imply the stored record changed.
Coverage here concerns keys, with no promise of equal deadlines. -/
theorem serving_report_coverage (prior : Position) (stored : DueSet) (version lsn : Nat) (i : Input) :
    let incoming : Position := ⟨version, .sealed lsn⟩
    Covers (applyReport (some (prior, stored)) incoming (derive i .serving)).2 (derive i .serving) ↔
      incoming.cmp prior = .gt ∨ prior.stage = .cover ∨ Covers stored (derive i .serving) := by
  intro incoming
  cases prior with
  | mk old stage =>
    cases stage with
    | cover =>
      by_cases lower : version < old
      · simp [incoming, applyReport, Position.cmp, lower, Stage.isCover, joinSets_right]
      · by_cases higher : old < version <;>
          simp [incoming, applyReport, Position.cmp, lower, higher, Stage.cmp, Stage.isCover, covers_refl]
    | sealed pos =>
      cases order : incoming.cmp ⟨old, .sealed pos⟩ <;>
        simp [applyReport, order, show incoming.stage.isCover = false from rfl, Stage.isCover, covers_refl]

/-- An interrupted first park keeps both its hedge and a lower serving
writer's newly reported erase. A confirmed successor can replace both. -/
theorem interrupted_first_cover (i : Input) (due : Option Int) (erase : i.erase = some due)
    (hedge : DueSet) (absent : hedge .erase = none) (successor : DueSet) :
    let first := applyReport none ⟨2, .cover⟩ hedge
    let live := applyReport (some first) ⟨1, .sealed 6⟩ (derive i .serving)
    live.1 = first.1 ∧ Covers live.2 hedge ∧ live.2 .erase = some (.erase due) ∧
      (applyReport (some (⟨2, .sealed 7⟩, hedge)) ⟨1, .sealed 6⟩ (derive i .serving)).2 .erase = none ∧
      applyReport (some live) ⟨2, .sealed 7⟩ successor = (⟨2, .sealed 7⟩, successor) := by
  refine ⟨rfl, joinSets_left hedge (derive i .serving), ?_, absent, rfl⟩
  change joinSets hedge (derive i .serving) .erase = _
  simp [joinSets, absent, derive, deriveLive, erase]

/-- An unbracketed seal (no cover) keeps the superset when the standing report already covers the exact set. -/
theorem an_unbracketed_seal_keeps_the_superset_when_the_standing_covers_it (v lsn : Nat) (prior : Position)
    (standing exact : DueSet) (before : prior.version ≤ v) (covered : Covers standing exact) :
    Covers standing exact ∧
      applyReport (some (prior, standing)) ⟨v + 1, .sealed lsn⟩ exact = (⟨v + 1, .sealed lsn⟩, exact) := by
  have h1 : ¬ v + 1 < prior.version := by omega
  have h2 : prior.version < v + 1 := by omega
  have hc : Position.cmp ⟨v + 1, .sealed lsn⟩ prior = .gt := by
    simp only [Position.cmp]
    rw [ite_eq_right h1, ite_eq_left h2]
  exact ⟨covered, by simp [applyReport, hc, Stage.isCover]⟩

/-- A park's cover is the parked set, which covers what the serving head owes. -/
theorem a_parked_report_covers_the_serving_one (i : Input) : Covers (derive i .parked) (derive i .serving) := by
  unfold Covers
  intro k h
  cases k <;> simp_all [derive, deriveLive]

/-- A row expiry wakes a parked writer. -/
theorem a_serving_database_owes_no_row_expiry_wake (i : Input) :
    derive i .serving .rowExpiry = none := rfl

/-- A database moved out owes nothing in the pool it left. -/
theorem a_moved_database_owes_nothing_in_the_pool_it_left (i : Input) (k : Key) : derive i .moved k = none := rfl

/-- Equal covers join toward firing: the earlier application instant. -/
theorem the_join_keeps_the_earlier_app_instant (a b : Int) :
    ∃ c, (Purpose.app a).join (.app b) = .app c ∧ c ≤ a ∧ c ≤ b ∧ (c = a ∨ c = b) := by
  by_cases h : a ≤ b
  · exact ⟨a, by simp [Purpose.join, h], by omega, h, Or.inl rfl⟩
  · exact ⟨b, by simp [Purpose.join, h], by omega, by omega, Or.inr rfl⟩

/-- Equal covers join toward firing: the earlier row deadline. -/
theorem the_join_keeps_the_earlier_row_deadline (r : Nat) (a b : Int) :
    ∃ c, (Purpose.row r a).join (.row r b) = .row r c ∧ c ≤ a ∧ c ≤ b := by
  by_cases h : a ≤ b
  · exact ⟨a, by simp [Purpose.join, h], by omega, h⟩
  · exact ⟨b, by simp [Purpose.join, h], by omega, by omega⟩

/-- A row deadline is deferred, never dropped, while suspended, and fires at a live head. -/
theorem a_row_deadline_defers_while_suspended (r : Nat) (instant : Int) :
    fire (.row r instant) .suspended = .deferred ∧ fire (.row r instant) .hot = .fireRow ∧
      fire (.row r instant) .cold = .fireRow := ⟨rfl, rfl, rfl⟩

/-- A row deadline fires at most once along any sequence of heads. -/
theorem a_row_deadline_fires_at_most_once (r : Nat) (instant : Int) (heads : List Head) :
    rowFiresWith fire r instant heads ≤ 1 := by
  induction heads with
  | nil => simp [rowFiresWith]
  | cons h rest ih =>
    cases h <;> simp [rowFiresWith, fire, ih]

/-- However long it stays suspended, a row deadline fires exactly once after the resume. -/
theorem a_row_deadline_fires_once_after_resume (r : Nat) (instant : Int) (n : Nat) :
    rowFiresWith fire r instant (List.replicate n .suspended ++ [.hot]) = 1 := by
  induction n with
  | zero => simp [rowFiresWith, fire]
  | succ n ih => simp [List.replicate_succ, rowFiresWith, fire, ih]

/-! The two index CAS operations racing after announcement of a fresh generation.
Tags are revision ordinals under X-2, so replacing an unchanged value advances the tag too.
The queue may expose the announcement before the retimer runs. -/
namespace Repair

structure Subject where
  revision : Nat
  indexed : Nat
  deriving DecidableEq

def replace (s : Subject) (expected successor : Nat) : Subject :=
  if s.revision = expected then ⟨s.revision + 1, successor⟩ else s

def fence (s : Subject) (announced : Nat) : Subject :=
  if s.indexed = announced then s else replace s s.revision s.indexed

theorem scavenged_cannot_win (s : Subject) (expected announced : Nat)
    (readBefore : expected ≤ s.revision) (stale : s.indexed ≠ announced) :
    (replace (fence s announced) expected announced).indexed = s.indexed ∧
    (replace (fence s announced) expected announced).indexed ≠ announced := by
  have fresh : s.revision + 1 ≠ expected := by omega
  simp [fence, stale, replace, fresh]

theorem winning_successor_survives_repair (s : Subject) (announced : Nat) :
    (fence (replace s s.revision announced) announced).indexed = announced := by
  simp [fence, replace]

theorem without_fence_a_scavenged_generation_can_win :
    let s : Subject := ⟨7, 1⟩
    s.indexed ≠ 2 ∧ (replace s 7 2).indexed = 2 ∧ (replace (fence s 2) 7 2).indexed = 1 := by
  decide

/-- Remaining provider pages through a fixed durable key in a finite scan.
A publication behind the cursor requests a second pass without resetting this one. -/
def scanPage (remaining : Nat) (dirty changed : Bool) : Nat × Bool :=
  (remaining - 1, dirty || changed)

theorem page_progress (remaining : Nat) (dirty changed : Bool) (later : 0 < remaining) :
    (scanPage remaining dirty changed).1 < remaining ∧
    (changed = true → (scanPage remaining dirty changed).2 = true) ∧
    (dirty = true → (scanPage remaining dirty changed).2 = true) := by
  refine ⟨?_, ?_, ?_⟩
  · simp only [scanPage]
    omega
  · intro h
    simp [scanPage, h]
  · intro h
    simp [scanPage, h]

/-- Fire batches interleaved before a successful page. A batch that
removes an already listed key dirties the pass even at the same revision.
The page count assumes a finite provider continuation chain under X-2. -/
def afterBatches (remaining batches : Nat) (dirty changed : Bool) : Nat × Bool :=
  scanPage remaining (dirty || decide (0 < batches)) changed

theorem dispatch_preserves_scan (remaining batches : Nat) (dirty changed : Bool)
    (later : 0 < remaining) :
    (afterBatches remaining batches dirty changed).1 < remaining ∧
    (0 < batches ∨ dirty = true ∨ changed = true →
      (afterBatches remaining batches dirty changed).2 = true) := by
  refine ⟨(page_progress remaining (dirty || decide (0 < batches)) changed later).1, ?_⟩
  rintro (fired | old | new)
  · simp [afterBatches, scanPage, fired]
  · simp [afterBatches, scanPage, old]
  · simp [afterBatches, scanPage, new]

theorem two_batches_cover_a_ready_page (ready : Nat) (page : ready ≤ 128) :
    ready - 64 - 64 = 0 := by omega

/-- In a live tenure, with repair due, a competing ready branch can win
    only on a turn following repair. Stop dominates both in production. -/
def repairWins (preferred competing : Bool) : Bool := preferred || !competing

theorem repair_within_two (preferred first second : Bool) :
    repairWins preferred first = true ∨
    (repairWins preferred first = false ∧ repairWins true second = true) := by
  cases preferred <;> cases first <;> simp [repairWins]

/-- Before wrap, start after the last selected key. Failed nominations may
    all reappear in the wrapped prefix without moving ahead of this suffix. -/
theorem suffix_before_reinsertions {α : Type} (before rest wrapped : List α)
    (target : α) (budget : Nat) (room : before.length < budget) :
    target ∈ ((before ++ target :: rest) ++ wrapped).take budget := by
  induction before generalizing budget with
  | nil =>
    cases budget with
    | zero => simp at room
    | succ n => simp
  | cons first tail ih =>
    cases budget with
    | zero => simp at room
    | succ n =>
      exact List.mem_cons_of_mem first (ih n (Nat.lt_of_succ_lt_succ room))

theorem refill_without_rotation :
    64 ∉ (List.range 64 ++ [64]).take 64 := by decide

/-- Equal-rate, aligned clocks without saturation, in milliseconds.
Delay before sampling is arbitrary. Only the measured send-to-start delay
can consume this deadline. The production skew and suspend margins are
additional lease obligations, independent of local slot accounting. -/
theorem claim_after_move_read (start readDelay sendDelay ceiling : Nat)
    (timely : sendDelay < ceiling) :
    start + readDelay + sendDelay < start + readDelay + ceiling ∧
    (ceiling ≤ readDelay → start + ceiling ≤ start + readDelay + sendDelay) := by
  omega

/-- The directory is independent of the old queue. Project ordered map
entries to exact prefixes after the rank test and held-worker subtraction. -/
def refreshed (pending directory held : List Nat) (rank : Nat → Bool) : List Nat :=
  let owned := directory.filter fun k => rank k && decide (k ∉ held)
  pending.filter (fun k => decide (k ∈ owned)) ++ owned.filter (fun k => decide (k ∉ pending))

theorem review_coverage (pending directory held : List Nat) (rank : Nat → Bool) (k : Nat) :
    k ∈ refreshed pending directory held rank ↔
      k ∈ directory ∧ rank k = true ∧ k ∉ held := by
  by_cases prior : k ∈ pending <;> simp [refreshed, prior, and_assoc]

/-- At the first saturated rotation boundary K is the cached size.
An arrival does not replenish K. A batch that does not return to the loop
cannot be counted as a completed turn for this bound. -/
theorem rotation_exhausted (batches : List Nat) (cached : Nat)
    (paid : cached ≤ batches.length) (nonempty : ∀ n ∈ batches, 0 < n) :
    batches.foldl Nat.sub cached = 0 := by
  induction batches generalizing cached with
  | nil => simpa using paid
  | cons n rest ih =>
    have positive := nonempty n (by simp)
    simp only [List.length_cons] at paid
    exact ih (cached - n) (by omega) (fun k hk => nonempty k (List.mem_cons_of_mem _ hk))

/-- The order before review comes from the pending deque, eligibility from
the newly observed topology minus held prefixes and the membership view.
New nominations append after every survivor, irrespective of sort order.
A turn counts a permit delivered to this director, even on a failed rank recheck. -/
theorem pending_turn (ahead tail arrivals : List Nat) (target turns : Nat)
    (eligible : Nat → Bool) (survives : eligible target = true)
    (service : ahead.length < turns) :
    target ∈ (((ahead ++ target :: tail).filter eligible) ++ arrivals).take turns := by
  rw [List.filter_append, List.filter_cons, ite_eq_left survives]
  exact suffix_before_reinsertions _ _ _ _ _ (Nat.lt_of_le_of_lt (List.length_filter_le _ _) service)

/-- Each step may contain any number of reviews before the next permit.
Combine their survivor predicates by conjunction and keep surviving arrivals
in their actual append order. Absence of a permit contributes no step. -/
def nominations : List Nat → List ((Nat → Bool) × List Nat) → List Nat
  | _, [] => []
  | pending, (keep, arrivals) :: turns =>
    match pending.filter keep ++ arrivals with
    | [] => []
    | first :: rest => first :: nominations rest turns

theorem pending_across_reviews (target : Nat) (turns : List ((Nat → Bool) × List Nat))
    (ahead tail : List Nat) (room : ahead.length < turns.length)
    (stable : ∀ t ∈ turns, t.1 target = true) :
    target ∈ nominations (ahead ++ target :: tail) turns := by
  induction turns generalizing ahead tail with
  | nil => simp at room
  | cons turn turns ih =>
    rcases turn with ⟨keep, arrivals⟩
    have stays : keep target = true := stable (keep, arrivals) (by simp)
    have bound := List.length_filter_le keep ahead
    simp only [List.length_cons] at room
    rw [nominations, List.filter_append, List.filter_cons, ite_eq_left stays, List.append_assoc]
    cases h : ahead.filter keep with
    | nil => simp
    | cons first rest =>
      rw [h, List.length_cons] at bound
      exact List.mem_cons_of_mem first
        (ih rest (tail.filter keep ++ arrivals) (by omega)
          (fun t ht => stable t (List.mem_cons_of_mem _ ht)))

theorem omitted_or_revoked :
    7 ∉ nominations [1, 7] [(fun _ => true, [2])] ∧
    7 ∉ nominations [1, 7] [(fun _ => true, [2]), (fun k => k != 7, [])] ∧
    7 ∈ nominations [1, 7] [(fun _ => true, [2]), (fun _ => true, [0])] := by
  decide

/-- Outstanding exact time-index keys of one runner prefix, newest first.
A parked child follows the prefix through scanner replacement.
An offer is at the rank-checked foreground branch, after selection and split.
A lone predecessor at that branch has already moved to standby.
Only the foreground return or joining the corresponding child releases a key.
Promotion changes the poller but keeps the same future.
A permission change includes revocation, cancellation and reacquisition. -/
inductive BucketEvent where
  | offer (key : Nat)
  | release (key : Nat)
  | promote
  | permission

def bucketStep (live : List Nat) : BucketEvent → List Nat
  | .permission | .promote => live
  | .release key => live.filter (fun k => k != key)
  | .offer key =>
    match live with
    | [] => [key]
    | [old] => if key = old then [old] else [key, old]
    | _ :: _ :: _ => live

theorem worker_capacity (events : List BucketEvent) (live : List Nat)
    (bound : live.length ≤ 2) (unique : live.Nodup) :
    (events.foldl bucketStep live).length ≤ 2 ∧ (events.foldl bucketStep live).Nodup := by
  induction events generalizing live with
  | nil => exact ⟨bound, unique⟩
  | cons event rest ih =>
    apply ih (bucketStep live event)
    · cases event with
      | permission | promote => exact bound
      | release key => exact Nat.le_trans (List.length_filter_le _ _) bound
      | offer key =>
        cases live with
        | nil => simp [bucketStep]
        | cons old tail =>
          cases tail with
          | nil => by_cases same : key = old <;> simp [bucketStep, same]
          | cons => exact bound
    · cases event with
      | permission | promote => exact unique
      | release key => exact List.Pairwise.filter _ unique
      | offer key =>
        cases live with
        | nil => simp [bucketStep]
        | cons old tail =>
          cases tail with
          | nil => by_cases same : key = old <;> simp [bucketStep, same]
          | cons => exact unique

/-- Use a fresh identity per permit, across all directors, separately for
scanners, promotions and directory cycles. An assigned
acquisition has an empty history until the worker starts. Directory polls,
revocations and promotions cannot release it. Only the last local drop can.
The trace is local and does not include work continuing at a remote provider. -/
inductive SlotEvent where
  | acquire (id : Nat)
  | lastDrop (id : Nat)
  | worker (id : Nat) (event : BucketEvent)
  | directory

def slotStep (slots : List (Nat × List BucketEvent)) : SlotEvent → List (Nat × List BucketEvent)
  | .acquire id => if slots.length < 64 then (id, []) :: slots else slots
  | .lastDrop id => slots.filter (fun slot => slot.1 != id)
  | .worker id event => slots.map fun slot =>
      if slot.1 = id then (id, slot.2 ++ [event]) else slot
  | .directory => slots

theorem process_capacity (events : List SlotEvent) (slots : List (Nat × List BucketEvent))
    (bound : slots.length ≤ 64) :
    (events.foldl slotStep slots).length ≤ 64 := by
  induction events generalizing slots with
  | nil => exact bound
  | cons event rest ih =>
    apply ih (slotStep slots event)
    cases event with
    | acquire id =>
      simp only [slotStep]
      split
      · simp only [List.length_cons]; omega
      · exact bound
    | lastDrop => exact Nat.le_trans (List.length_filter_le _ _) bound
    | worker => simpa [slotStep] using bound
    | directory => exact bound

/-- Project the serial poller under a single permit. Promotion moves
the foreground to a charged child's poller. Only the prefix projection
retains both keys. A waiting acquisition has no fire yet. -/
def pollerStep (key : Option Nat) : BucketEvent → Option Nat
  | .permission => key
  | .promote => none
  | .release k => if key = some k then none else key
  | .offer k => match key with | some old => some old | none => some k

def polling (slot : Nat × List BucketEvent) : Bool :=
  (slot.2.foldl pollerStep none).isSome

theorem promotion_keeps_key (key : Nat) :
    pollerStep (some key) .promote = none ∧
    pollerStep none (.offer key) = some key ∧
    bucketStep [key] .promote = [key] ∧
    bucketStep [key] .permission = [key] := by
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- Count active pollers against both process ledgers, including a
child parked outside all scanners. Results awaiting join retain a permit
even after they cease polling. -/
theorem process_fires (scanners promotions : List SlotEvent) :
    ((scanners.foldl slotStep []).filter polling).length +
      ((promotions.foldl slotStep []).filter polling).length ≤ 128 ∧
    (scanners.foldl slotStep []).length + (promotions.foldl slotStep []).length ≤ 128 := by
  have foreground := process_capacity scanners [] (by decide)
  have children := process_capacity promotions [] (by decide)
  have fs := List.length_filter_le polling (scanners.foldl slotStep [])
  have ps := List.length_filter_le polling (promotions.foldl slotStep [])
  omega

/-- A saturated timer poll freezes the cache even on page one.
Only count batches that returned to the loop.
The inner option is the exact child transferred with the result. -/
def pressureResult (expired ready : Bool) (cached : Nat) (batches : List Nat)
    (child : Option Nat) : Option (Option Nat) :=
  if expired && (!ready || decide (batches.foldl Nat.sub cached = 0))
  then some child else none

/-- The joined scanner's final drop makes room even if every promotion is
charged. The next acquisition is by the FIFO winner, not necessarily this
director. No release appears in the prefix history or promotion ledger. -/
theorem rotation_room (cached : Nat) (batches : List Nat)
    (paid : cached ≤ batches.length) (nonempty : ∀ n ∈ batches, 0 < n)
    (ready : Bool) (child : Option Nat) (id next : Nat) (history : List BucketEvent)
    (beforeSlots afterSlots : List (Nat × List BucketEvent))
    (full : beforeSlots.length + 1 + afterSlots.length = 64) :
    pressureResult true ready cached batches child = some child ∧
    let slots := beforeSlots ++ (id, history) :: afterSlots
    let freed := slotStep slots (.lastDrop id)
    slotStep freed (.acquire next) = (next, []) :: freed := by
  constructor
  · simp [pressureResult, rotation_exhausted batches cached paid nonempty]
  · have left := List.length_filter_le (fun slot : Nat × List BucketEvent => slot.1 != id) beforeSlots
    have right := List.length_filter_le (fun slot : Nat × List BucketEvent => slot.1 != id) afterSlots
    have room : (slotStep (beforeSlots ++ (id, history) :: afterSlots) (.lastDrop id)).length < 64 := by
      have gone : (id != id) = false := by simp
      simp only [slotStep, List.filter_append, List.filter_cons, gone,
        Bool.false_eq_true, ite_false, List.length_append]
      omega
    simp only [slotStep] at room ⊢
    exact ite_eq_left room

/-- Foreground returns alone cannot supply an expired timer poll.
The former empty-child guard would also refuse a finished
sweep. A second stuck foreground cannot be counted as a returned batch. -/
theorem pressure_limits (key : Nat) (batches : List Nat) :
    pressureResult false false 0 batches (some key) = none ∧
    pressureResult true true 1 [] (some key) = none ∧
    pressureResult true true 1 [1] (some key) = some (some key) ∧
    (some key : Option Nat).isNone = false ∧
    slotStep ((List.range 64).map fun i => (i, [.offer i, .promote, .offer (i + 64), .release (i + 64)])) (.acquire 64) =
      ((List.range 64).map fun i => (i, [.offer i, .promote, .offer (i + 64), .release (i + 64)])) := by
  simp [pressureResult, slotStep]

/-- Child completion stops polling, but the result still occupies its
permit. Parking, review and scanner replacement do not pay the final drop.
Only the matching teardown makes that charge available again. -/
theorem unjoined_charge (id key : Nat) :
    let held := [SlotEvent.acquire id, .worker id (.offer key),
      .worker id .permission, .directory, .worker id (.release key)].foldl slotStep []
    held.length = 1 ∧ held.filter polling = [] ∧ slotStep held (.lastDrop id) = [] := by
  simp [slotStep, polling, pollerStep]

theorem slow_review_does_not_release (cycles : Nat) :
    (List.replicate cycles SlotEvent.directory).foldl slotStep
      [(1, [.offer 2, .promote, .offer 3, .permission])] = [(1, [.offer 2, .promote, .offer 3, .permission])] ∧
    ([SlotEvent.acquire 1, .worker 1 (.offer 2), .worker 1 .promote, .worker 1 (.offer 3),
      .worker 1 .permission, .acquire 4].foldl slotStep []).length = 2 ∧
    ([SlotEvent.acquire 1, .directory, .lastDrop 1].foldl slotStep []).length = 0 := by
  refine ⟨?_, rfl, rfl⟩
  induction cycles with
  | zero => rfl
  | succ n ih => simpa [List.replicate_succ, slotStep] using ih

/-- Two held calls survive arbitrary churn. Forgetting the old worker
would admit a third without a single return. Either return makes room. -/
theorem churn_without_return (changes : Nat) :
    (List.replicate changes BucketEvent.permission).foldl bucketStep [2, 1] = [2, 1] ∧
    bucketStep [2, 1] (.offer 3) = [2, 1] ∧
    (bucketStep [] (.offer 3) ++ [2, 1]).length = 3 ∧
    bucketStep (bucketStep [2, 1] (.release 1)) (.offer 3) = [3, 2] ∧
    bucketStep (bucketStep [2, 1] (.release 2)) (.offer 3) = [3, 1] := by
  refine ⟨?_, rfl, rfl, rfl, rfl⟩
  induction changes with
  | zero => rfl
  | succ n ih => simpa [List.replicate_succ, bucketStep] using ih

/-- Project the serial loop and its single standby to eventual availability.
A finite return (including a refusal) frees a slot, irrespective of which
call finishes first. A nonreturning call needs the review timer and a delivered promotion
permit even after joining a previous occupant.
This projection assumes continued polling, rank and timer service. -/
def reachesNext : Bool → List (Option Nat) → Bool
  | _, [] => true
  | occupied, some _ :: rest => reachesNext occupied rest
  | false, none :: rest => reachesNext true rest
  | true, none :: _ => false

theorem standby_capacity (earlier : List (Option Nat)) (occupied : Bool) :
    reachesNext occupied earlier = true ↔
      (earlier.filter Option.isNone).length + (if occupied then 1 else 0) ≤ 1 := by
  induction earlier generalizing occupied with
  | nil => cases occupied <;> simp [reachesNext]
  | cons first rest ih =>
    cases first <;> cases occupied <;> simp [reachesNext, ih] <;> omega

/-- Charge an inherited nonreturn against the same budget as a new one.
A finite inherited call can delay progress until join but eventually releases.
No permission change is itself an offer or a release. -/
theorem resumed_collection_offer (occupied : Bool) (earlier rest wrapped : List Nat)
    (target : Nat) (head : Head) (room : earlier.length < 64)
    (returns : Nat → Option Nat)
    (one : ((earlier.map returns).filter Option.isNone).length + (if occupied then 1 else 0) ≤ 1) :
    target ∈ ((earlier ++ target :: rest) ++ wrapped).take 64 ∧
    reachesNext occupied (earlier.map returns) = true ∧ (fire (.collect none) head).wakes = false := by
  exact ⟨suffix_before_reinsertions earlier rest wrapped target 64 room,
    (standby_capacity _ occupied).mpr one, rfl⟩

/-- Recover the carried charge from the worker history at a fresh dispatch
boundary. A returning predecessor can be joined before that boundary.
The return observations are service premises, never inferred from rank. -/
theorem collection_after_churn (events : List BucketEvent) (earlier rest wrapped : List Nat)
    (target : Nat) (head : Head) (room : earlier.length < 64)
    (returns : Nat → Option Nat)
    (one : ((earlier.map returns).filter Option.isNone).length +
      (((events.foldl bucketStep []).map returns).filter Option.isNone).length ≤ 1) :
    (events.foldl bucketStep []).Nodup ∧ (events.foldl bucketStep []).length ≤ 2 ∧
    target ∈ ((earlier ++ target :: rest) ++ wrapped).take 64 ∧
    reachesNext (decide (0 < (((events.foldl bucketStep []).map returns).filter Option.isNone).length))
      (earlier.map returns) = true ∧ (fire (.collect none) head).wakes = false := by
  obtain ⟨bound, unique⟩ := worker_capacity events [] (by decide) (by simp)
  refine ⟨unique, bound, resumed_collection_offer _ earlier rest wrapped target head room returns ?_⟩
  simp only [decide_eq_true_eq]
  split <;> omega

/-- Index the first foreground return or joined standby in the current
batch suffix only. Promotion, permission and admission free no slot.
The caller cuts this history at batch selection and before another batch
can reuse a time-index key. Refusal counts as a return. -/
def releasedAt : List BucketEvent → Nat → Option Nat
  | [], _ => none
  | .release k :: rest, key =>
      if k = key then some 0 else (releasedAt rest key).map Nat.succ
  | _ :: rest, key => (releasedAt rest key).map Nat.succ

theorem releasedAt_source (batch : List BucketEvent) (key index : Nat)
    (credit : releasedAt batch key = some index) :
    batch[index]? = some (.release key) := by
  induction batch generalizing index with
  | nil => simp [releasedAt] at credit
  | cons event rest ih =>
    have later (h : (releasedAt rest key).map Nat.succ = some index) :
        (event :: rest)[index]? = some (.release key) := by
      cases found : releasedAt rest key with
      | none => simp [found] at h
      | some n =>
        rw [found] at h
        have eq : n + 1 = index := Option.some.inj h
        rw [← eq]
        simpa using ih n found
    cases event with
    | release k =>
      by_cases same : k = key
      · subst k
        simp [releasedAt] at credit
        subst index
        rfl
      · apply later
        simpa [releasedAt, same] using credit
    | permission | promote | offer => exact later credit

private theorem slot_partition (keys : List Nat) (returns : Nat → Option Nat) :
    ((keys.map returns).filter Option.isNone).length +
      ((keys.map returns).filter Option.isSome).length = keys.length := by
  induction keys with
  | nil => rfl
  | cons k ks ih =>
    cases h : returns k <;> simp [h] <;> omega

/-- For one queued acquire_owned poll, record earlier tickets at
registration (holders, assignments and older waits), their subsequent
final drops or withdrawals, and the units still ahead at the poll.
Identities are per acquisition, never per shard. The same projection
applies separately to scanner, directory and standby capacity. -/
def fifoBudget (cut : List Nat × List Nat × List Nat) : Prop :=
  cut.1.Nodup ∧ cut.2.2.Nodup ∧
  (∀ k ∈ cut.2.2, k ∈ cut.1 ∧ k ∉ cut.2.1) ∧
  cut.1.length < 64 + (cut.1.filter cut.2.1.contains).length

theorem fifo_room (cut : List Nat × List Nat × List Nat) (budget : fifoBudget cut) :
    cut.2.2.length < 64 := by
  rcases cut with ⟨prior, gone, charged⟩
  change charged.length < 64
  obtain ⟨_, unique, order, paid⟩ := budget
  have subset : charged ⊆ prior.filter (fun k => !gone.contains k) := by
    intro k hk
    obtain ⟨old, held⟩ := order k hk
    exact List.mem_filter.mpr ⟨old, by simp [held]⟩
  have bound : charged.length ≤ (prior.filter (fun k => !gone.contains k)).length :=
    unique.length_le_of_subset subset
  have parts (ks : List Nat) : (ks.filter (fun k => !gone.contains k)).length +
      (ks.filter gone.contains).length = ks.length := by
    rw [Nat.add_comm]
    simpa [List.countP_eq_length_filter] using
      (List.length_eq_countP_add_countP (l := ks) gone.contains).symm
  have split := parts prior
  change prior.length < 64 + (prior.filter gone.contains).length at paid
  omega

/-- Cut the director at the first blocked poll. No reviews or successful
calls elsewhere can consume a pending entry through a blocked wait. -/
def servicedReviews (cut : Nat → List Nat × List Nat × List Nat)
    (review : Nat → (Nat → Bool) × List Nat) : List Nat → List ((Nat → Bool) × List Nat)
  | [] => []
  | t :: rest =>
    if (cut t).2.2.length < 64 then review t :: servicedReviews cut review rest else []

theorem scanner_opportunity (target : Nat) (ahead tail polls : List Nat)
    (cut : Nat → List Nat × List Nat × List Nat) (review : Nat → (Nat → Bool) × List Nat)
    (enough : ahead.length < polls.length)
    (survives : ∀ t ∈ polls, (review t).1 target = true)
    (paid : ∀ t ∈ polls, fifoBudget (cut t)) :
    target ∈ nominations (ahead ++ target :: tail) (servicedReviews cut review polls) := by
  have projection : servicedReviews cut review polls = polls.map review := by
    clear enough survives
    induction polls with
    | nil => rfl
    | cons t ts ih =>
      have room := fifo_room (cut t) (paid t (by simp))
      simp only [servicedReviews, ite_eq_left room, ih (fun q h => paid q (List.mem_cons_of_mem _ h)), List.map_cons]
  rw [projection]
  apply pending_across_reviews target (polls.map review) ahead tail (by simpa using enough)
  intro step h
  obtain ⟨t, ht, rfl⟩ := List.mem_map.mp h
  exact survives t ht

/-- Use a returned topology and the pre-review deque. Neither a permit
nor a failed read identifies an eligible prefix. Count scanner deliveries
against the target's position after filtering and appending arrivals. -/
theorem directory_opportunity (target : Nat) (pending directory held polls : List Nat)
    (rank : Nat → Bool) (cut : Nat → List Nat × List Nat × List Nat)
    (review : Nat → (Nat → Bool) × List Nat)
    (listed : target ∈ directory) (owns : rank target = true) (free : target ∉ held)
    (enough : ∀ before after, refreshed pending directory held rank = before ++ target :: after →
      before.length < polls.length)
    (survives : ∀ t ∈ polls, (review t).1 target = true)
    (paid : ∀ t ∈ polls, fifoBudget (cut t)) :
    target ∈ nominations (refreshed pending directory held rank) (servicedReviews cut review polls) := by
  have queued := (review_coverage pending directory held rank target).mpr ⟨listed, owns, free⟩
  obtain ⟨before, after, eq⟩ := List.append_of_mem queued
  rw [eq]
  exact scanner_opportunity target before after polls cut review (enough before after eq) survives paid

/-- The oldest registered wait, with no older queue ahead of it.
The process ledger just before the last local drop is the independent
population. Project its actual successor, including every other escaped
charge. No assumption that those other workers ever return. -/
theorem scanner_after_drop (slots : List (Nat × List BucketEvent)) (ticket target : Nat)
    (tail arrivals : List Nat) (keep : Nat → Bool)
    (unique : (slots.map Prod.fst).Nodup) (bound : slots.length ≤ 64)
    (held : ticket ∈ slots.map Prod.fst) (eligible : keep target = true) :
    target ∈ nominations (target :: tail)
      (servicedReviews (fun _ => (slots.map Prod.fst, [ticket],
        (slotStep slots (.lastDrop ticket)).map Prod.fst)) (fun _ => (keep, arrivals)) [0]) := by
  refine scanner_opportunity target [] tail [0]
    (fun _ => (slots.map Prod.fst, [ticket], (slotStep slots (.lastDrop ticket)).map Prod.fst))
    (fun _ => (keep, arrivals)) (by decide) (fun _ _ => eligible) ?_
  intro t _
  have remaining : (slotStep slots (.lastDrop ticket)).map Prod.fst =
      (slots.map Prod.fst).filter (fun k => k != ticket) := by
    simp [slotStep, List.filter_map, Function.comp_def]
  simp only [fifoBudget, remaining]
  refine ⟨unique, List.Pairwise.filter _ unique, ?_, ?_⟩
  · intro k hk
    obtain ⟨old, ne⟩ := List.mem_filter.mp hk
    exact ⟨old, by simpa using ne⟩
  · have member : ticket ∈ (slots.map Prod.fst).filter [ticket].contains :=
      List.mem_filter.mpr ⟨held, by simp⟩
    rw [List.length_map]
    cases h : (slots.map Prod.fst).filter [ticket].contains with
    | nil => simp [h] at member
    | cons => simp only [List.length_cons]; omega

/-- The list contains the free counts actually observed for either pool
during this registration, including broadcasts at delivery and direct
samples. A zero survives subsequent releases. Elapsed counts five-second
intervals at a serviced pressure poll, never at an unpolled deadline. -/
def scanPressure (extra elapsed : Nat) (samples : List Nat) : Bool :=
  decide (min (extra + 1) 4294967295 ≤ elapsed) && samples.contains 0

/-- At the interrupted first summary the empty cache requires no batches.
More generally, debit only batches actually back at the loop.
Observe the join separately because the held entry and result still
charge the scanner after the worker returns. -/
def scannerCut (slots : List (Nat × List BucketEvent)) (ticket : Nat)
    (returned : Option (Option Nat)) (joined : Option Nat) :=
  if returned.isSome && joined == some ticket then slotStep slots (.lastDrop ticket)
  else slots

/-- The frozen map only loses keys. Each completed take_ready
removes its actual batch, including failures, without a refill.
Consequently the sum, rather than the number of batches, pays K. -/
theorem frozen_sweep (batches : List Nat) (cached : Nat) :
    batches.foldl Nat.sub cached = cached - batches.sum := by
  induction batches generalizing cached with
  | nil => simp
  | cons n rest ih =>
    simp only [List.foldl_cons, List.sum_cons, ih]
    exact Nat.sub_sub cached n rest.sum

theorem pressure_handoff (slots : List (Nat × List BucketEvent)) (ticket target : Nat)
    (tail arrivals : List Nat) (keep : Nat → Bool)
    (unique : (slots.map Prod.fst).Nodup) (bound : slots.length ≤ 64)
    (held : ticket ∈ slots.map Prod.fst) (eligible : keep target = true)
    (extra elapsed cached : Nat) (samples : List Nat)
    (due : min (extra + 1) 4294967295 ≤ elapsed) (sample : 0 ∈ samples)
    (ready : Bool) (batches : List Nat) (child : Option Nat)
    (drained : ready = false ∨ cached ≤ batches.sum) :
    let result := pressureResult (scanPressure extra elapsed samples) ready cached batches child
    result = some child ∧ scannerCut slots ticket result none = slots ∧
    target ∈ nominations (target :: tail)
      (servicedReviews (fun _ => (slots.map Prod.fst, [ticket],
        (scannerCut slots ticket result (some ticket)).map Prod.fst)) (fun _ => (keep, arrivals)) [0]) := by
  have expired : scanPressure extra elapsed samples = true := by
    simp [scanPressure, due, sample]
  have result : pressureResult (scanPressure extra elapsed samples) ready cached batches child = some child := by
    rcases drained with idle | paid
    · simp [pressureResult, expired, idle]
    · have empty : cached - batches.sum = 0 := by omega
      simp [pressureResult, expired, frozen_sweep, empty]
  refine ⟨result, by simp [scannerCut], ?_⟩
  simpa [result, scannerCut] using scanner_after_drop slots ticket target tail arrivals keep unique bound held eligible

theorem pressure_interrupted (slots : List (Nat × List BucketEvent)) (ticket : Nat) :
    scanPressure 0 1 [] = false ∧ scanPressure 1 1 [0, 64] = false ∧
    scanPressure 1 2 [64, 0, 64] = true ∧
    scanPressure 1 2 [64, 64] = false ∧
    scannerCut slots ticket (pressureResult true true 1 [] none) (some ticket) = slots ∧
    scannerCut slots ticket (some none) (some (ticket + 1)) = slots := by
  refine ⟨by decide, by decide, by decide, by decide, rfl, ?_⟩
  simp [scannerCut]

/-- Across batches each foreground really starts and returns. Its fresh
offer does not retire the earlier standby or supply a scanner lastDrop.
The same execution is possible independently at every occupied worker. -/
theorem foreground_only (batches : Nat) :
    (List.replicate batches [BucketEvent.offer 2, .release 2]).flatten.foldl bucketStep [1] = [1] := by
  induction batches with
  | zero => rfl
  | succ n ih =>
    rw [List.replicate_succ, List.flatten_cons, List.foldl_append]
    exact ih

/-- A nonreturning earlier foreground must cross the promotion branch.
None denotes no observed reservation or surviving acquire poll.
A joined child drops its charge before the new FIFO wait.
An inherited stall already owns its credit. -/
def promotionRoom (cut : Option (List Nat × List Nat × List Nat)) : Bool :=
  match cut with
  | none => false
  | some p => decide (p.2.2.length < 64)

theorem pressure_cuts (foregroundReturns : Nat) :
    servicedReviews (fun _ => (List.range 64, [], List.range 64)) (fun _ => (fun _ => true, [])) [0] = [] ∧
    promotionRoom (some (List.range 64, [], List.range 64)) = false ∧
    promotionRoom none = false ∧
    promotionRoom (some (List.range 64, [63], List.range 63)) = true ∧
    releasedAt (List.replicate foregroundReturns (.release 2)) 1 = none := by
  refine ⟨by simp [servicedReviews], by decide, rfl, by decide, ?_⟩
  induction foregroundReturns with
  | zero => rfl
  | succ n ih => simp [List.replicate_succ, releasedAt, ih]

/-- The sixty-fifth prefix can enter on a single scanner return
despite a saturated standby pool. An unjoined scan still holds its charge.
A poll omitted at interruption cannot be replaced by replaying a tick. -/
theorem scanner_boundary :
    nominations [65] (servicedReviews (fun _ => (List.range 64, [63], List.range 63))
      (fun _ => (fun _ => true, [66])) [1]) = [65] ∧
    nominations [65] (servicedReviews (fun _ => (List.range 64, [], List.range 64))
      (fun _ => (fun _ => true, [66])) [1]) = [] ∧
    nominations [65] (servicedReviews (fun _ => ([], [], []))
      (fun _ => (fun _ => true, [])) []) = [] ∧
    ¬ [1,1].Pairwise (· < ·) ∧ ¬ [2,1].Pairwise (· < ·) := by
  simp [servicedReviews, nominations]

/-- The order actually polled by run_bucket, independent of take_ready.
Cut before reuse in the next batch. A permission event is not a poll. -/
def offeredKeys (batch : List BucketEvent) : List Nat :=
  batch.filterMap fun
    | .offer k => some k
    | _ => none

/-- The selected population is independent of the call log. Fresh keys
cannot use a release before their own offer. An inherited call was
already outstanding at selection and cannot be offered again here. -/
def freshOffers (batch : List BucketEvent) (inherited : List Nat) : Prop :=
  (offeredKeys batch ++ inherited).Nodup ∧
  ∀ k i, releasedAt batch k = some i → k ∈ inherited ∨ k ∈ offeredKeys (batch.take i)

theorem release_reuse :
    ¬ freshOffers [.release 3, .offer 3] [] ∧
    ¬ freshOffers [.offer 3, .release 3, .offer 3] [] ∧
    ¬ freshOffers [.release 3, .offer 3] [3] ∧
    offeredKeys ([BucketEvent.offer 3, .release 3].take 1) = [3] := by
  refine ⟨fun h => ?_, fun h => ?_, fun h => ?_, rfl⟩
  · have := h.2 3 0 rfl
    simp [offeredKeys] at this
  · have := h.1
    simp [offeredKeys] at this
  · have := h.1
    simp [offeredKeys] at this

/-- Count distinct matching releases against the independently selected
ready prefix and inherited slots. An unrelated or repeated release cannot
buy a second slot. This supplies reachability to the same collection law,
conditional on split return or interruption, continuing rank, timer and poll service. -/
theorem collection_release_budget (history batch : List BucketEvent)
    (earlier rest wrapped : List Nat) (target : Nat) (head : Head)
    (room : earlier.length < 64)
    (promotion : Nat → Option (List Nat × List Nat × List Nat))
    (fresh : freshOffers batch (history.foldl bucketStep []))
    (reserve : ∀ k ∈ earlier, k ∈ offeredKeys batch → releasedAt batch k = none →
      ∃ cut, promotion k = some cut ∧ fifoBudget cut)
    (_unique : (earlier ++ history.foldl bucketStep []).Nodup)
    (free : target ∉ earlier ++ history.foldl bucketStep [])
    (paid : (earlier ++ history.foldl bucketStep []).length ≤
      (((earlier ++ history.foldl bucketStep []).map (releasedAt batch)).filter Option.isSome).length + 1) :
    (∀ k i, releasedAt batch k = some i →
      batch[i]? = some (.release k) ∧ (k ∈ history.foldl bucketStep [] ∨ k ∈ offeredKeys (batch.take i))) ∧
    (∀ k ∈ earlier, k ∈ offeredKeys batch → releasedAt batch k = none → promotionRoom (promotion k) = true) ∧
    target ∉ history.foldl bucketStep [] ∧
    target ∈ ((earlier ++ target :: rest) ++ wrapped).take 64 ∧
    reachesNext (decide (0 < (((history.foldl bucketStep []).map (releasedAt batch)).filter Option.isNone).length))
      (earlier.map (releasedAt batch)) = true ∧ (fire (.collect none) head).wakes = false := by
  have partition := slot_partition (earlier ++ history.foldl bucketStep []) (releasedAt batch)
  have one : (((earlier ++ history.foldl bucketStep []).map (releasedAt batch)).filter Option.isNone).length ≤ 1 := by
    omega
  rw [List.map_append, List.filter_append, List.length_append] at one
  obtain ⟨_, _, offer⟩ :=
    collection_after_churn history earlier rest wrapped target head room (releasedAt batch) one
  refine ⟨fun k i h => ⟨releasedAt_source batch k i h, fresh.2 k i h⟩,
    ?_, fun h => free (List.mem_append_right _ h), offer⟩
  intro k hk offered stalled
  obtain ⟨cut, observed, budget⟩ := reserve k hk offered stalled
  simp [observed, promotionRoom, fifo_room cut budget]

theorem release_boundary :
    releasedAt [.permission, .promote, .offer 3] 3 = none ∧
    releasedAt [.release 8, .release 8] 3 = none ∧
    reachesNext true ([3].map (releasedAt [.release 8, .release 8])) = false ∧
    reachesNext true ([3].map (releasedAt [.release 3])) = true := by decide

theorem inherited_stall_blocks_second (held next : Nat) (rest : List (Option Nat)) :
    bucketStep [held] .permission = [held] ∧
    bucketStep [held] (.offer held) = [held] ∧
    (next ≠ held → bucketStep [held] (.offer next) = [next, held]) ∧
    reachesNext true (none :: rest) = false ∧ reachesNext false [none] = true := by
  refine ⟨rfl, ?_, ?_, rfl, rfl⟩
  · simp [bucketStep]
  · intro different
    simp [bucketStep, different]

/-- A ready suffix has at most 63 earlier calls in this batch.
The observations are for those calls in dispatch order. This guarantees
an offer only, before current-generation, claim and head checks. -/
theorem idle_collection_offer (earlier rest wrapped : List Nat)
    (target : Nat) (head : Head) (room : earlier.length < 64)
    (returns : Nat → Option Nat)
    (one : ((earlier.map returns).filter Option.isNone).length ≤ 1) :
    target ∈ ((earlier ++ target :: rest) ++ wrapped).take 64 ∧
    reachesNext false (earlier.map returns) = true ∧ (fire (.collect none) head).wakes = false := by
  exact resumed_collection_offer false earlier rest wrapped target head room returns (by simpa using one)

theorem both_slots_held (rest : List (Option Nat)) :
    reachesNext false (none :: none :: rest) = false := rfl

open RTDB.Cell.ReceiptRace.Clock.Quiet

/-- The provider supplies names, not payment or even a current row.
None includes failed reads. Route lookup and arming follow this selection. -/
def restoreCollect (rows : List Nat) (pending : Nat → Option (List Nat)) : List Nat :=
  rows.filter fun db => match pending db with
    | some (_ :: _) => true
    | _ => false

theorem registered_restored (before after : List Nat) (db segment : Nat)
    (pending : Nat → Option (List Nat)) (ids : List Nat)
    (readRow : pending db = some ids) (registered : segment ∈ ids) :
    db ∈ restoreCollect (before ++ db :: after) pending := by
  cases ids with
  | nil => simp at registered
  | cons first rest => simp [restoreCollect, readRow]

private theorem lease_page_cost (pages : List (List Nat))
    (width : ∀ page ∈ pages, page.length ≤ 16) :
    pages.flatten.length ≤ 16 * pages.length := by
  induction pages with
  | nil => simp
  | cons first rest ih =>
    have headWidth := width first (by simp)
    have tailWidth := ih (fun page h => width page (by simp [h]))
    simp only [List.flatten_cons, List.length_append, List.length_cons]
    omega

/-- A stable register name is covered by the provider's finite continuation
chain (X-2). Charge one page tick per predecessor page, including empty
pages, and one concurrent nomination round per nonempty page.
The window starts at acquisition or wrap, not at an arbitrary insertion. -/
theorem restored_in_window (pages : List (List Nat)) (db segment : Nat)
    (pending : Nat → Option (List Nat)) (ids : List Nat)
    (covered : db ∈ pages.flatten) (width : ∀ page ∈ pages, page.length ≤ 16)
    (readRow : pending db = some ids) (registered : segment ∈ ids) :
    ∃ earlier page later, pages = earlier ++ page :: later ∧
      earlier.length < pages.length ∧
      earlier.flatten.length + page.length ≤ 16 * (earlier.length + 1) ∧
      db ∈ restoreCollect page pending := by
  obtain ⟨page, member, listed⟩ := List.mem_flatten.mp covered
  obtain ⟨earlier, later, eq⟩ := List.append_of_mem member
  obtain ⟨before, after, cut⟩ := List.append_of_mem listed
  refine ⟨earlier, page, later, eq, ?_, ?_, ?_⟩
  · rw [eq]
    simp only [List.length_append, List.length_cons]
    omega
  · have cost := lease_page_cost earlier (fun p h => width p (by rw [eq]; exact List.mem_append.mpr (.inl h)))
    have last := width page member
    omega
  · rw [cut]
    exact registered_restored before after db segment pending ids readRow registered

/-- Use Subject's content-tag revision for the pool cursor and interpret
indexed as the remaining pages through a fixed name in a faithful chain.
A joined page (even with all neighbours timing out) publishes its successor.
Restart reads the stored value. A stale sibling cannot publish its own
successor, retry or wrap. Count only successful advances before wrap. -/
theorem demand_page_progress (s : Subject) (stale attempted : Nat)
    (old : stale ≤ s.revision) (ahead : 0 < s.indexed) :
    let next := replace s s.revision (scanPage s.indexed false false).1
    next.indexed + 1 = s.indexed ∧ replace next stale attempted = next := by
  have different : s.revision + 1 ≠ stale := by omega
  simp [replace, scanPage, different, Nat.sub_add_cancel ahead]

/-- Per-database projection of landed writes, including unknown replies.
Number fresh tags by publication order within each register.
The cleaner observes its marker before fencing, so even allowing it to
delete *any* marker published through that fence covers every late delete.
Numbers, the outstanding offer and the high water mark are proof data.
Sealing is a permanent fence with no subsequent successful registration. -/
inductive DemandEvent where
  | advertise
  | register (expected id : Nat)
  | retire (id : Nat)
  | fence (expected : Nat)
  | remove (observed : Nat)

structure DemandState where
  revision : Nat
  serial : Nat
  marker : Option Nat
  through : Nat
  offered : Bool
  ids : List Nat

/-- An advertisement follows the lease read. Even crediting a delayed
advertisement to the current revision, its original CAS must still match.
Other lease writes invalidate every outstanding empty-row CAS.
An additional registration in a nonempty row needs no advertisement.
Rotation and deadline-only writes can be omitted by renumbering revisions:
they cannot change membership or make a conflicting CAS succeed. -/
def demandStep (s : DemandState) : DemandEvent → DemandState
  | .advertise => { s with serial := s.serial + 1, marker := some (s.serial + 1), offered := true }
  | .register expected id =>
    if s.revision = expected ∧ (s.offered = true ∨ s.ids ≠ []) then
      { s with revision := s.revision + 1, ids := id :: s.ids.erase id, offered := false }
    else s
  | .retire id => { s with revision := s.revision + 1, ids := s.ids.erase id, offered := false }
  | .fence expected =>
    if s.revision = expected ∧ s.ids = [] then
      { s with revision := s.revision + 1, through := s.serial, offered := false }
    else s
  | .remove observed =>
    if observed ≤ s.through ∧ s.marker = some observed then { s with marker := none } else s

def demandState (events : List DemandEvent) : DemandState :=
  events.foldl demandStep ⟨0, 0, none, 0, false, []⟩

private def advertised (s : DemandState) : Prop :=
  s.through ≤ s.serial ∧
  ((s.offered = true ∨ s.ids ≠ []) → s.marker = some s.serial ∧ s.through < s.serial)

private theorem demand_preserved (s : DemandState) (events : List DemandEvent)
    (inv : advertised s) : advertised (events.foldl demandStep s) := by
  induction events generalizing s with
  | nil => exact inv
  | cons event rest ih =>
    simp only [List.foldl_cons]
    apply ih
    obtain ⟨bound, active⟩ := inv
    cases event with
    | advertise =>
      exact ⟨Nat.le.step bound, fun _ => ⟨rfl, Nat.lt_succ_of_le bound⟩⟩
    | register expected id =>
      simp only [demandStep]
      split
      · rename_i eligible
        exact ⟨bound, fun _ => active eligible.2⟩
      · exact ⟨bound, active⟩
    | retire id =>
      refine ⟨bound, fun live => active (.inr ?_)⟩
      intro empty
      simp [demandStep, empty] at live
    | fence expected =>
      simp only [demandStep]
      split
      · rename_i empty
        simp [advertised, empty.2]
      · exact ⟨bound, active⟩
    | remove observed =>
      simp only [demandStep]
      split
      · rename_i matched
        refine ⟨bound, fun live => ?_⟩
        obtain ⟨current, newer⟩ := active live
        have same := Option.some.inj (current.symm.trans matched.2)
        have earlier := matched.1
        omega
      · exact ⟨bound, active⟩

theorem indexed_restored (pages : List (List Nat)) (db segment : Nat)
    (pending : Nat → Option (List Nat)) (ids : List Nat)
    (history : Nat → List DemandEvent)
    (registered : segment ∈ (demandState (history db)).ids)
    (faithful : ∀ d, (demandState (history d)).marker ≠ none → d ∈ pages.flatten)
    (width : ∀ page ∈ pages, page.length ≤ 16)
    (readRow : pending db = some ids) (still : segment ∈ ids) :
    ∃ earlier page later, pages = earlier ++ page :: later ∧
      earlier.length < pages.length ∧
      earlier.flatten.length + page.length ≤ 16 * (earlier.length + 1) ∧
      db ∈ restoreCollect page pending := by
  have inv : advertised (demandState (history db)) :=
    demand_preserved ⟨0, 0, none, 0, false, []⟩ (history db) (by simp [advertised])
  refine restored_in_window pages db segment pending ids ?_ width readRow still
  apply faithful db
  have marked := (inv.2 (.inr (List.ne_nil_of_mem registered))).1
  rw [marked]
  simp

/-- Interrupt after the advertisement, deliver a late registration after
cleanup, or deliver an old delete after a new successful registration. -/
theorem demand_cuts :
    (demandState [.advertise]).ids = [] ∧
    (demandState [.advertise, .fence 0, .remove 1, .register 0 7]).ids = [] ∧
    (demandState [.advertise, .fence 0, .advertise, .register 1 7, .remove 1]).ids = [7] ∧
    (demandState [.advertise, .fence 0, .advertise, .register 1 7, .remove 1]).marker = some 2 := by
  decide

/-- At the registration cut both histories have an empty queue. Recovering
from that queue alone cannot distinguish their outstanding obligations. -/
theorem empty_queue_misses_registration :
    restoreCollect [] (fun _ => some [7]) = restoreCollect [] (fun _ => none) ∧
    restoreCollect [3] (fun _ => some [7]) ≠ restoreCollect [3] (fun _ => none) := by
  decide

/-- Project only the deleting branch of fire_work. A failed read or
interruption supplies no count. Wait and backoff also retain the item.
For zero work, settle uses the same generation and re-arm CAS as Quiet. -/
def collectClears (current : Claim) (held : Nat) (now : Int)
    (observed : Option (Nat × List Nat)) : Prop :=
  match observed with
  | none => False
  | some (other, pending) =>
    other + pending.length = 0 ∧ finish current held now 0 .done = none

theorem collect_clear_iff (current : Claim) (held : Nat) (now : Int)
    (observed : Option (Nat × List Nat)) :
    collectClears current held now observed ↔
      observed = some (0, []) ∧ current.generation = held ∧ current.rearmed = false := by
  cases observed with
  | none => simp [collectClears]
  | some pair =>
    obtain ⟨other, pending⟩ := pair
    cases pending <;> by_cases same : current.generation = held <;> cases armed : current.rearmed <;>
      simp [collectClears, finish, same, armed]

/-- The conditional subject-index operation for this attempt.
A lost reply can hide an applied write. Only a matching applied reply
establishes local evidence of retirement. Retry reads a new index. -/
inductive ClearCut where
  | before
  | rejected
  | lost (applied : Bool)
  | confirmed
  deriving DecidableEq

def clearedAt (current : Claim) (held : Nat) (now : Int)
    (observed : Option (Nat × List Nat)) (cut : ClearCut) : Prop :=
  collectClears current held now observed ∧ (cut = .confirmed ∨ cut = .lost true)

theorem conditional_clear (current : Claim) (held : Nat) (now : Int)
    (observed : Option (Nat × List Nat)) :
    ¬ clearedAt current held now observed .rejected ∧
    ¬ clearedAt current held now observed (.lost false) ∧
    (clearedAt current held now observed (.lost true) ↔
      observed = some (0, []) ∧ current.generation = held ∧ current.rearmed = false) ∧
    (clearedAt current held now observed .confirmed ↔
      clearedAt current held now observed (.lost true)) := by
  simp [clearedAt, collect_clear_iff]

/-- Even a successful stale empty read cannot pay a restored claim.
If the old settlement won before restoration, the next page independently
nominates the registered name again. -/
theorem restored_claim_survives (current : Claim) (held : Nat) (now : Int)
    (restored : current.rearmed = true ∨ current.generation ≠ held) :
    ¬ collectClears current held now (some (0, [])) := by
  intro cleared
  obtain ⟨_, same, quiet⟩ := (collect_clear_iff _ _ _ _).mp cleared
  rcases restored with armed | changed
  · simp [quiet] at armed
  · exact changed same

open RTDB.Reclaim.Residual Logkeeper.KeyHome

/-- Moving cancels the origin's derived work. The register key does not
include that pool. At the destination a fresh read still nominates the
member, even when the stale worker observed no work at all. -/
theorem move_preserves_debt (input : Input) (db segment : Nat) (prior tail ids : List Nat)
    (pending : Nat → Option (List Nat)) (read : pending db = some ids) (owed : segment ∈ ids)
    (current : Claim) (held : Nat) (now : Int) (changed : current.generation ≠ held) :
    derive input .moved .collect = none ∧ db ∈ restoreCollect (prior ++ db :: tail) pending ∧
      ¬ collectClears current held now (some (0, [])) :=
  ⟨rfl, registered_restored prior tail db segment pending ids read owed,
    restored_claim_survives current held now (.inr changed)⟩

/-- Only a matching registration can reintroduce a removed name.
DemandState projects membership, while the actual lease row retains
the independent order used for rotation. A stale send is insufficient. -/
theorem later_registration (target : Nat) (events : List DemandEvent) (initial : DemandState)
    (absent : target ∉ initial.ids)
    (present : target ∈ (events.foldl demandStep initial).ids) :
    ∃ (prior rest : List DemandEvent), events = prior ++ .register (prior.foldl demandStep initial).revision target :: rest ∧
      ((prior.foldl demandStep initial).offered = true ∨ (prior.foldl demandStep initial).ids ≠ []) := by
  induction events generalizing initial with
  | nil => exact False.elim (absent present)
  | cons event events ih =>
    by_cases entered : target ∈ (demandStep initial event).ids
    · cases event with
      | advertise => exact False.elim (absent entered)
      | retire id => exact False.elim (absent (List.mem_of_mem_erase entered))
      | fence expected =>
        rw [demandStep] at entered
        split at entered <;> exact False.elim (absent entered)
      | remove observed =>
        rw [demandStep] at entered
        split at entered <;> exact False.elim (absent entered)
      | register expected id =>
        rw [demandStep] at entered
        split at entered
        · rename_i admitted
          have same : target = id := (List.mem_cons.mp entered).resolve_right
            (fun h => absent (List.mem_of_mem_erase h))
          exact ⟨[], events, by simp [same, admitted.1], admitted.2⟩
        · exact False.elim (absent entered)
    obtain ⟨prior, rest, eq, allowed⟩ := ih (demandStep initial event) entered present
    exact ⟨event :: prior, rest, congrArg (List.cons event) eq, allowed⟩

example :
    (demandState [.advertise, .register 0 7, .retire 7, .advertise, .register 0 7]).ids = [] ∧
    (demandState [.advertise, .register 0 7, .retire 7, .advertise, .register 2 8]).ids = [8] ∧
    (demandState [.advertise, .register 0 7, .retire 7, .advertise, .register 2 7]).ids = [7] := by
  decide

/-- NodePoolDueWork::collect stops on the first Live observation. A
failure before the probe loop, a missing mover or an unmatched head
cannot request writer work this way. -/
def asksWriter (head : Head) (peers : Bool) (ids : List Nat)
    (observed : Nat → Option ObserveVerdict) : Bool :=
  match head with
  | .hot | .cold =>
    peers && ids.any fun id =>
      match observed id with
      | some (.present _) => true
      | _ => false
  | _ => false

/-- The sealed walk, authenticated checkpoint and complete protected set
remain external inputs of the writer, never products of the timer.
Head identities include annexes. The sorted work prefix includes both
live candidates and reconciliation calls that consumed a slot.
All cuts are in the same database and key home, across pool moves. -/
def liveRequest (target pool domain listedDomain expected ceiling : Nat)
    (protectedIds spent : List Nat) (hot first fresh : Nat)
    (registration arm : Option Nat) : Option (Nat × Nat) :=
  if listedDomain = domain ∧ expected < ceiling ∧ target ∉ protectedIds ∧
      spent.length < 16 ∧ first = hot ∧ registration = some target ∧
      arm ≠ none ∧ fresh = hot then some (pool, target) else none

theorem writer_reopens (ids : List Nat) (observed : Nat → Option ObserveVerdict)
    (h : Head) (target pool domain expected ceiling : Nat) (protectedIds spent : List Nat)
    (hot arm : Nat) (env : Envelope) (member : target ∈ ids) (head : h = .hot ∨ h = .cold)
    (live : observed target = some (.present env)) (older : expected < ceiling)
    (unheld : target ∉ protectedIds) (room : spent.length < 16) :
    asksWriter h true ids observed = true ∧
      liveRequest target pool domain domain expected ceiling protectedIds spent hot hot hot
        (some target) (some arm) = some (pool, target) := by
  constructor
  · rcases head with rfl | rfl <;> simp only [asksWriter, Bool.true_and, List.any_eq_true] <;>
      exact ⟨target, member, by simp [live]⟩
  · simp [liveRequest, older, unheld, room]

/-- A returned regional observation or a delivered writer PUT. For the latter the
candidate is from the fresh sealed walk's scoped listing. The row read
and observed live sample precede maintenance. Registration and the arm
returned before the second exact head read. Provider evaluation at land
is independent of the sender's lifetime. Equal base denotes matching
physical tags (including absence), not equality of unwrapped keys. -/
def PrimarySource (run : Run) (domain target p : Nat) (probe : Option (Nat × Nat))
    (rows : Nat → Option (List Nat)) (head : Nat → Head)
    (candidate : Nat → Option (Nat × Nat × Nat × Nat × Nat × List Nat × List Nat))
    (headRead : Nat → Option Nat) (registeredAndArmed issued : Nat → Option (Nat × Nat × Nat)) : Prop :=
  (∃ s, probe = some (p, s) ∧
    (observeVerdict ⟨(run.h p).primary, (run.h s).secondary, (run.h s).damaged⟩ = .unsettled ∨
     observeVerdict ⟨(run.h p).primary, (run.h s).secondary, (run.h s).damaged⟩ = .retired)) ∨
  ∃ (ids : List Nat) (observed : Nat → Option ObserveVerdict)
    (env : Envelope) (pool expected ceiling : Nat) (protectedIds spent : List Nat)
    (hot opened a b wake walk registered arm checked read send land : Nat),
    rows opened = some ids ∧ target ∈ ids ∧ (head opened = .hot ∨ head opened = .cold) ∧
    probe = some (a, b) ∧ opened ≤ a ∧ opened ≤ b ∧
    observed target = some (observeVerdict
      ⟨(run.h a).primary, (run.h b).secondary, (run.h b).damaged⟩) ∧
    observeVerdict ⟨(run.h a).primary, (run.h b).secondary, (run.h b).damaged⟩ = .present env ∧
    candidate walk = some (pool, domain, target, expected, ceiling, protectedIds, spent) ∧
    registeredAndArmed walk = some (target, registered, arm) ∧
    headRead walk = some hot ∧ headRead checked = some hot ∧
    expected < ceiling ∧ target ∉ protectedIds ∧ spent.length < 16 ∧
    a ≤ wake ∧ b ≤ wake ∧ wake ≤ walk ∧ walk ≤ registered ∧ registered ≤ arm ∧
    arm ≤ checked ∧ checked ≤ read ∧ read ≤ send ∧ send ≤ land ∧ p = land + 1 ∧
    (run.h read).primary ≠ .retired ∧ (run.h land).primary = (run.h read).primary ∧
    (asksWriter (head opened) true ids observed = true →
      liveRequest target pool domain domain expected ceiling protectedIds spent hot hot hot
        (some target) (some arm) = some (pool, target) →
      issued send = some (pool, target, read)) ∧
    (issued send = some (pool, target, read) → (run.h land).primary = (run.h read).primary →
      run.h (land+1) = { run.h land with primary := .retired })

theorem PrimarySource.installed {run : Run} {domain target p : Nat} {probe rows head candidate headRead registeredAndArmed issued}
    (source : PrimarySource run domain target p probe rows head candidate headRead registeredAndArmed issued) :
    (run.h p).primary = .retired := by
  rcases source with closed | ⟨ids, observed, env, pool, expected, ceiling, protectedIds,
    spent, hot, opened, a, b, wake, walk, registered, arm, checked, read, send, land, _, member,
    liveHead, _, _, _, sample, live, _, _, _, _, older, unheld, room, _, _, _, _, _, _, _, _, _,
    time, _, matchesBase, dispatch, store⟩
  · obtain ⟨s, _, verdict⟩ := closed
    rcases verdict with lag | both
    · exact ((observe_unsettled_iff_primary_only _).mp lag).2.1
    · exact ((observe_retired_iff_both_retired _).mp both).2.1
  obtain ⟨requested, permitted⟩ := writer_reopens ids observed (head opened) target pool domain expected
    ceiling protectedIds spent hot arm env member liveHead (sample.trans (congrArg some live)) older unheld room
  rw [time, store (dispatch requested permitted) matchesBase]

/-- A winning Logkeeper seal supplies a different entry to idle follow.
Its orphan walk never substitutes for RTDB's pre-barrier authorization.
Take an actual candidate from the sampled page, with the original version
ceiling. A later head is no input to the decision. This path
needs no timer registration to close the primary. It creates no lease. -/
theorem orphan_delivery (run : Run) (path : Logkeeper.ProtocolBasis.ProtectionPath)
    (domain id expected head read send land s : Nat)
    (page : List (Nat × Nat)) (probe : Option (Nat × Nat))
    (listed : (id, expected) ∈ page) (bounded : page.length ≤ 8)
    (unnamed : path.names id = false) (older : expected < head)
    (floor : path.resume head (head - 1) ≤ expected)
    (order : read ≤ send) (delayed : send ≤ land)
    (base : (run.h read).primary ≠ .retired)
    (matchesBase : (run.h land).primary = (run.h read).primary)
    (provider : (id, expected) ∈ page → page.length ≤ 8 →
      path.pageAdmits id expected head = true →
      read ≤ land → (run.h land).primary = (run.h read).primary →
      run.h (land+1) = { run.h land with primary := .retired })
    (actual : probe = some (land+1, s)) (later : land < s) (clean : (run.h s).damaged = false) :
    path.observations + 2 ≤ 2 * path.reached + 1 ∧ (run.h land).secondary ≠ .retired ∧
      rev (run.h land).secondary ≤ run.lagLimit (land+1) ∧
      ∀ rows headAt candidate headRead registeredAndArmed issued,
        PrimarySource run domain id (land+1) probe rows headAt candidate headRead registeredAndArmed issued := by
  have admitted : path.pageAdmits id expected head = true := by
    simp [Logkeeper.ProtocolBasis.ProtectionPath.pageAdmits,
      Logkeeper.ProtocolBasis.ProtectionPath.projection, Logkeeper.ProtocolBasis.listedOrphanDeletable,
      unnamed, older, floor]
  have closed : (run.h (land+1)).primary = .retired := by
    rw [provider listed bounded admitted (Nat.le_trans order delayed) matchesBase]
  have lag := (late_delete_cuts run land (by rw [matchesBase]; exact base)).2.2
  refine ⟨path.turn_bound, lag, run.lag_limit closed land lag, ?_⟩
  intro rows headAt candidate headRead registeredAndArmed issued
  refine .inl ⟨s, actual, ?_⟩
  by_cases settled : (run.h s).secondary = .retired
  · exact .inr ((observe_retired_iff_both_retired _).mpr ⟨clean, closed, settled⟩)
  · exact .inl ((observe_unsettled_iff_primary_only _).mpr ⟨clean, closed, settled⟩)

/-- Charge actual scoped link deliveries before the final suffix. A timely
authenticated answer fits selection only under measured scheduling slack.
Dispatch, delivery and the later probe remain distinct. -/
theorem interrupted_orphan_delivery (run : Run) (path : Logkeeper.ProtocolBasis.ProtectionPath)
    (domain id expected head read send land s : Nat)
    (page : List (Nat × Nat)) (probe : Option (Nat × Nat))
    (listed : (id, expected) ∈ page) (bounded : page.length ≤ 8)
    (cursor listing overhead response : Nat)
    (slack : 2 * overhead < 30000000000 - cursor - listing)
    (timely : response ≤ Sweep.wave cursor listing)
    (cuts : List (Option (Nat × Nat × Nat))) (depth misses : Nat)
    (valid : depth < path.reached) (limited : path.missedLinks depth cuts ≤ misses)
    (enough : path.reached - depth - 1 + misses ≤ cuts.length)
    (kept :
      let tail := Logkeeper.ProtocolBasis.ProtectionPath.restart id true
        (cuts.foldl (Logkeeper.ProtocolBasis.ProtectionPath.installLink path) depth) path
      Logkeeper.ProtocolBasis.ProtectionPath.survives id tail.1 tail.2 = true)
    (older : expected < head)
    (floor : path.resume head (head - 1) ≤ expected)
    (order : read ≤ send) (delayed : send ≤ land)
    (base : (run.h read).primary ≠ .retired)
    (matchesBase : (run.h land).primary = (run.h read).primary)
    (provider : cursor + listing + response + overhead < 30000000000 →
      (id, expected) ∈ page → page.length ≤ 8 →
      path.pageAdmits id expected head = true →
      read ≤ land → (run.h land).primary = (run.h read).primary →
      run.h (land+1) = { run.h land with primary := .retired })
    (actual : probe = some (land+1, s)) (later : land < s) (clean : (run.h s).damaged = false) :
    (Logkeeper.ProtocolBasis.ProtectionPath.restart id true
      (cuts.foldl (Logkeeper.ProtocolBasis.ProtectionPath.installLink path) depth) path).2.reached = 1 ∧
    path.observations + 2 ≤ 2 * path.reached + 1 ∧
    (run.h land).secondary ≠ .retired ∧ rev (run.h land).secondary ≤ run.lagLimit (land+1) ∧
      ∀ rows headAt candidate headRead registeredAndArmed issued,
        PrimarySource run domain id (land+1) probe rows headAt candidate headRead registeredAndArmed issued := by
  have window := (Sweep.inspection_window cursor listing overhead slack).1
  have fits : cursor + listing + response + overhead < 30000000000 := by omega
  obtain ⟨projected, _, _, last⟩ :=
    Logkeeper.ProtocolBasis.ProtectionPath.finite_interference id path cuts valid limited
  have finalLink := last enough
  have unnamed : path.names id = false := by
    simpa using projected.symm.trans kept
  exact ⟨finalLink, orphan_delivery run path domain id expected head read send land s
    page probe listed bounded unnamed older floor order delayed base matchesBase
    (provider fits) actual later clean⟩

theorem stale_or_unarmed (id pool d v ceiling hot first fresh : Nat)
    (protectedIds spent : List Nat) (registered arm : Option Nat)
    (lost : fresh ≠ hot ∨ arm = none ∨ id ∈ protectedIds) :
    liveRequest id pool d d v ceiling protectedIds spent hot first fresh registered arm = none := by
  rcases lost with stale | missing | held <;> simp_all [liveRequest]

example : asksWriter .cold true [7] (fun _ => some .absent) = false ∧
    asksWriter .hot true [7] (fun _ => none) = false ∧
    asksWriter .endMoved true [7] (fun _ => some (.present ⟨[], []⟩)) = false ∧
    asksWriter .cold true [4, 7] (fun id => if id = 7 then some (.present ⟨[], []⟩) else none) = true := by
  decide

/-- Observation at the end of the ready-loop interval, independent of
the desired key. Interrupted includes split still pending, rank loss,
shutdown, crash, a pending review timer and a runnable but unpolled task.
Only a cut after polling both select arms can report acquire or join. -/
inductive BatchStop where
  | interrupted
  | exhausted
  | acquire (foreground : Nat)
  | join (foreground standby : Nat)

def stopMatches (batch : List BucketEvent) (ready inherited : List Nat)
    (promotion : Nat → Option (List Nat × List Nat × List Nat)) : BatchStop → Prop
  | .interrupted => True
  | .exhausted => offeredKeys batch = ready.take 64
  | .acquire k => k ∈ offeredKeys batch ∧ releasedAt batch k = none ∧
      ∃ cut, promotion k = some cut ∧ 64 ≤ cut.2.2.length
  | .join k old => k ∈ offeredKeys batch ∧ old ∈ offeredKeys batch ++ inherited ∧
      k ≠ old ∧ releasedAt batch k = none ∧ releasedAt batch old = none

/-- An empty or partial poll trace can always be interrupted. For a
surviving interval, inspect the actual iterator exit or blocked select
arms. The local branches do not inspect the target's position. -/
theorem serial_offer (batch : List BucketEvent) (earlier rest wrapped inherited : List Nat)
    (target : Nat) (promotion : Nat → Option (List Nat × List Nat × List Nat))
    (stop : BatchStop) (room : earlier.length < 64)
    (prefixOrder : offeredKeys batch =
      ((earlier ++ target :: rest) ++ wrapped).take (offeredKeys batch).length)
    (observed : stopMatches batch ((earlier ++ target :: rest) ++ wrapped) inherited promotion stop)
    (paid : (earlier ++ inherited).length ≤
      (((earlier ++ inherited).map (releasedAt batch)).filter Option.isSome).length + 1)
    (reserve : ∀ k ∈ earlier, k ∈ offeredKeys batch → releasedAt batch k = none →
      promotionRoom (promotion k) = true) :
    stop = .interrupted ∨ target ∈ offeredKeys batch := by
  by_cases reached : earlier.length < (offeredKeys batch).length
  · right
    rw [prefixOrder]
    exact suffix_before_reinsertions earlier rest wrapped target _ reached
  have short := Nat.le_of_not_gt reached
  have subset : offeredKeys batch ⊆ earlier := by
    intro k hk
    rw [prefixOrder, List.append_assoc, List.take_append_of_le_length short] at hk
    have mem := List.mem_append_left (earlier.drop (offeredKeys batch).length) hk
    rw [List.take_append_drop] at mem
    exact mem
  cases stop with
  | interrupted => exact Or.inl rfl
  | exhausted =>
    right
    change offeredKeys batch = ((earlier ++ target :: rest) ++ wrapped).take 64 at observed
    rw [observed]
    exact suffix_before_reinsertions earlier rest wrapped target _ room
  | acquire k =>
    obtain ⟨offered, held, cut, registered, full⟩ := observed
    have allowed := reserve k (subset offered) offered held
    simp [registered, promotionRoom, Nat.not_lt.mpr full] at allowed
  | join k old =>
    obtain ⟨offered, prior, different, held, stalled⟩ := observed
    have first : k ∈ earlier ++ inherited := List.mem_append_left _ (subset offered)
    have second : old ∈ earlier ++ inherited := by
      rcases List.mem_append.mp prior with localKey | carried
      · exact List.mem_append_left _ (subset localKey)
      · exact List.mem_append_right _ carried
    have pair : [k, old] ⊆ (earlier ++ inherited).filter (Option.isNone ∘ releasedAt batch) := by
      intro x hx
      simp only [List.mem_cons, List.not_mem_nil, or_false] at hx
      rcases hx with rfl | rfl
      · exact List.mem_filter.mpr ⟨first, by simp [held]⟩
      · exact List.mem_filter.mpr ⟨second, by simp [stalled]⟩
    have unique : [k, old].Nodup := by simp [different]
    have two := unique.length_le_of_subset pair
    have parts := slot_partition (earlier ++ inherited) (releasedAt batch)
    rw [List.filter_map, List.length_map] at parts
    simp only [List.length_cons, List.length_nil] at two
    omega

theorem serial_cuts :
    stopMatches [] [9] [] (fun _ => none) .interrupted ∧
    ¬ stopMatches [] [9] [] (fun _ => none) .exhausted ∧
    offeredKeys [.permission, .release 7, .promote] = [] ∧
    offeredKeys [.offer 3, .promote, .offer 9] = [3,9] ∧
    offeredKeys [.offer 9, .offer 3] ≠ [3,9] ∧
    offeredKeys [.offer 3, .offer 3] ≠ [3,9] := by
  exact ⟨trivial, by simp [stopMatches, offeredKeys], by decide⟩

/-- One observed exact-prefix worker, one ready batch and one interrupted
collector invocation. The prefix queue is sampled before refresh, the
batch starts at take_ready and ends before any key is reused. Keys in
that batch denote exact dues (db denotes this member's Collect key).
Claim admission and provider reads are separate external events.
The returned probe prefix is independent of the follow call log.
Use chronological scanner wait cuts for distinct acquisitions of this
director, including stale skips. At each cut retain the net FIFO review
since the last pop. Directory records the returned buckets, held keys
and rank at the successful review underlying this batch. A missing
answer cannot start this argument, even with FIFO room.
A blocked poll can keep its charge through every review.
A transferred standby retains a separate charge until release.
The branch from an available offer to a claim and observed read still
needs uninterrupted rank, split return or interruption and actual caller service. -/
def CollectionWindow (runs : Nat → Address → Run) (db : Nat) (key : Address)
    (row : Nat → Nat → Option (List Nat)) (samples : Nat → Nat → Nat → Option (Nat × Nat))
    (calls : Nat → Nat → List (Nat × Nat)) (polled : Nat → Address → Nat → Prop)
    (history : Nat → Nat → List DemandEvent)
    (listed : Nat → List (List Nat)) (ready : Nat → List Nat) (armed : Nat → Nat → Prop) (head : Nat → Head)
    (events batch : Nat → List BucketEvent) (director : Nat → List Nat × List Nat)
    (directory : Nat → Option (List Nat × List Nat × (Nat → Bool)))
    (scanner : Nat → List Nat × List Nat × List Nat) (review : Nat → (Nat → Bool) × List Nat)
    (promotion : Nat → Nat → Option (List Nat × List Nat × List Nat))
    (stop : Nat → BatchStop) (fired : Nat → Option (Nat × Nat × Nat)) (start finish : Nat) : Prop :=
  ∃ (turn shard discovery : Nat) (pending buckets held polls earlier rest wrapped : List Nat) (owns : Nat → Bool) (read : Nat),
    start ≤ turn ∧ turn ≤ read ∧
    ((∀ u, start ≤ u → u ≤ turn → armed db u) ∨ ∃ (sweep opened : Nat) (ids : List Nat),
      start ≤ sweep ∧ sweep ≤ opened ∧ opened ≤ turn ∧
      key.path ∈ (demandState (history sweep db)).ids ∧
      (∀ d, (demandState (history sweep d)).marker ≠ none → d ∈ (listed sweep).flatten) ∧
      (∀ page ∈ listed sweep, page.length ≤ 16) ∧ row db opened = some ids ∧ key.path ∈ ids ∧
      (∀ page ∈ listed sweep, db ∈ restoreCollect page (fun d => row d opened) → armed db turn)) ∧
    director turn = (pending, polls) ∧ directory discovery = some (buckets, held, owns) ∧
    shard ∈ buckets ∧ owns shard = true ∧ shard ∉ held ∧ polls.Pairwise (· < ·) ∧
    (∀ t ∈ polls, start ≤ t ∧ discovery ≤ t ∧ t ≤ turn) ∧
    (∀ before after, refreshed pending buckets held owns = before ++ shard :: after →
      before.length < polls.length) ∧ (∀ t ∈ polls, (review t).1 shard = true) ∧
    (∀ t ∈ polls, fifoBudget (scanner t)) ∧
    (armed db turn → ready turn = (earlier ++ db :: rest) ++ wrapped) ∧
    earlier.length < 64 ∧
    (earlier ++ (events turn).foldl bucketStep []).Nodup ∧
    db ∉ earlier ++ (events turn).foldl bucketStep [] ∧
    (earlier ++ (events turn).foldl bucketStep []).length ≤
      (((earlier ++ (events turn).foldl bucketStep []).map (releasedAt (batch turn))).filter Option.isSome).length + 1 ∧
    freshOffers (batch turn) ((events turn).foldl bucketStep []) ∧
    (∀ k ∈ earlier, k ∈ offeredKeys (batch turn) → releasedAt (batch turn) k = none →
      ∃ cut, promotion turn k = some cut ∧ fifoBudget cut) ∧
    (shard ∈ nominations (refreshed pending buckets held owns) (servicedReviews scanner review polls) →
      db ∈ (ready turn).take 64 → db ∉ (events turn).foldl bucketStep [] →
      offeredKeys (batch turn) = (ready turn).take (offeredKeys (batch turn)).length ∧
      stopMatches (batch turn) (ready turn) ((events turn).foldl bucketStep []) (promotion turn) (stop turn)) ∧
    stop turn ≠ .interrupted ∧
    (db ∈ offeredKeys (batch turn) → (fire (.collect none) (head turn)).wakes = false →
      fired turn = some (shard, db, read)) ∧
    LeaseRead runs db key row samples calls read finish ∧
    ∀ d, fired turn = some (shard, d, read) → ∀ id t, (id, t) ∈ calls d read →
      polled d ⟨key.home, id⟩ t

theorem CollectionWindow.scan {runs : Nat → Address → Run} {db start finish : Nat} {key : Address}
    {row : Nat → Nat → Option (List Nat)} {samples : Nat → Nat → Nat → Option (Nat × Nat)}
    {calls : Nat → Nat → List (Nat × Nat)} {polled : Nat → Address → Nat → Prop}
    {history : Nat → Nat → List DemandEvent}
    {listed : Nat → List (List Nat)} {ready : Nat → List Nat} {armed : Nat → Nat → Prop} {head : Nat → Head}
    {events batch : Nat → List BucketEvent} {director : Nat → List Nat × List Nat}
    {directory : Nat → Option (List Nat × List Nat × (Nat → Bool))}
    {scanner : Nat → List Nat × List Nat × List Nat} {review : Nat → (Nat → Bool) × List Nat}
    {promotion : Nat → Nat → Option (List Nat × List Nat × List Nat)}
    {stop : Nat → BatchStop} {fired : Nat → Option (Nat × Nat × Nat)}
    (window : CollectionWindow runs db key row samples calls polled history listed ready armed head events batch
      director directory scanner review promotion stop fired start finish) :
    LeaseScan runs db key row samples calls polled start finish := by
  obtain ⟨turn, shard, discovery, pending, buckets, held, polls, earlier, rest, wrapped, owns, read,
    later, opened, wake, _, _, found, ranked, unheld, _, _, enough, survives, budgets, rank, room, unique, free, paid, fresh, reserve, service, survived, claim,
    evidence, port⟩ := window
  have standing : armed db turn := by
    rcases wake with held | ⟨sweep, atRead, ids, _, _, _, registered, faithful,
        width, returned, member, arm⟩
    · exact held turn later (Nat.le_refl _)
    obtain ⟨before, page, after, chain, _, _, nominated⟩ :=
      indexed_restored (listed sweep) db key.path (fun d => row d atRead) ids (history sweep)
        registered faithful width returned member
    exact arm page (by rw [chain]; simp) nominated
  have grant := directory_opportunity shard pending buckets held polls owns scanner review
    found ranked unheld enough survives budgets
  obtain ⟨_, promote, available, offer, _, quiet⟩ :=
    collection_release_budget (events turn) (batch turn) earlier rest wrapped db (head turn)
      room (promotion turn) fresh reserve unique free paid
  rw [rank standing] at service
  obtain ⟨ordered, observed⟩ := service grant offer available
  have polledKey := serial_offer (batch turn) earlier rest wrapped ((events turn).foldl bucketStep [])
    db (promotion turn) (stop turn) room ordered observed paid promote
  have started := claim (polledKey.resolve_left survived) quiet
  exact ⟨read, Nat.le_trans later opened, evidence, port db started⟩

end Repair

/-! ## Controls

Each control is one rule with its guard ablated; the theorem exhibits the law it breaks. -/

namespace Controls

/-- Mutation: a cover outranks `Sealed` at the same version and replaces the set outright. -/
def stageCoverFirst : Stage → Stage → Ordering
  | .cover, .cover => .eq
  | .cover, .sealed _ => .gt
  | .sealed _, .cover => .lt
  | .sealed a, .sealed b => if a < b then .lt else if b < a then .gt else .eq

def applyCoverFirst : Option (Position × DueSet) → Position → DueSet → Position × DueSet
  | none, p, s => (p, s)
  | some (cp, cs), p, s =>
    match (if p.version < cp.version then Ordering.lt else if cp.version < p.version then .gt
      else stageCoverFirst p.stage cp.stage) with
    | .lt => (cp, cs)
    | .eq => if p.stage.isCover then (cp, joinSets cs s) else (cp, cs)
    | .gt => (p, s)

theorem a_cover_that_outranks_the_seal_replaces_the_exact_report (exact cover : DueSet) :
    applyCoverFirst (some (⟨3, .sealed 9⟩, exact)) ⟨3, .cover⟩ cover = (⟨3, .cover⟩, cover) ∧
      applyReport (some (⟨3, .sealed 9⟩, exact)) ⟨3, .cover⟩ cover = (⟨3, .sealed 9⟩, exact) := by
  constructor
  · simp [applyCoverFirst, stageCoverFirst]
  · simp [applyReport, Position.cmp, Stage.cmp, Stage.isCover]

/-- Mutation: a row deadline is dropped while suspended. -/
def fireDroppingRows : Purpose → Head → Fire
  | .row _ _, .suspended => .superseded
  | p, h => fire p h

theorem a_row_deadline_dropped_while_suspended_never_fires_after_resume :
    rowFiresWith fireDroppingRows 1 5 [.suspended, .hot] = 0 ∧ rowFiresWith fire 1 5 [.suspended, .hot] = 1 := by
  constructor <;> rfl

end Controls

inductive Invitation where
  | never
  | unanswered
  | armed (due : Int)

def armCovered (invitation : Invitation) (known : Bool) (now : Int) : Prop :=
  match invitation with
  | .never => False
  | .unanswered => True
  | .armed due => now < due ∨ known = true

def afterFire : Option Int → Invitation
  | none => .never
  | some due => .armed due

theorem a_fire_covers_an_inflight_append (again : Option Int) (now : Int) :
    armCovered (afterFire again) false now ↔ ∃ due, again = some due ∧ now < due := by
  cases again <;> simp [armCovered, afterFire]

theorem an_unanswered_arm_stays_with_the_seat (known : Bool) (now : Int) :
    armCovered .unanswered known now := by
  exact True.intro

end RTDB.Due.Report
