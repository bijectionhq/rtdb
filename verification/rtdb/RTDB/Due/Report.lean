import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
Pass C2: `SealPlan`, `ReportPosition` and the due set (Pass C §3.3, §5, T11a-P/C/I; DEVIATIONS.md Amendment 7;
cross-pass X7-r, X7-r').

Production correspondence (`shells/due-report.json`):
- `rust/crates/writer/src/due.rs`: `ReportPosition`/`ReportStage` ordering (`Position.cmp`), `DuePurpose::join` and
  `Release::join` (`Purpose.join`, `Release.join`), `DueSet::join` (`joinSets`), `DueSet::apply_report`
  (`applyReport`), `derive` (`derive`).
- `rust/crates/cell/src/lifecycle/acts.rs`: `SealPlan::{bracketed, for_park, for_drop, unbracketed}` and the order of
  `LifecycleActs::execute_seal_plan` (cover, seal, exact).
- `rust/crates/cell/src/due_runner.rs`: `DueRunner::fire_purpose` (`fire`), the report order of
  `DueRunner::apply_report`, `sample_source_entry` and `record_failure`.

A due set is a map from `DueKey` to the purpose stored under it; `DueSet::from_iter` keeps one entry per key, so the
map is the normal form. "Covers" is the superset of keys. Instants are integers, cursors and generations naturals.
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

/-- `Release`. -/
inductive Release where
  | superseded (generation : Nat)
  | atEnd (generation : Nat)
  deriving DecidableEq

/-- `Release::join`: `Superseded` wins. -/
def Release.join : Release → Release → Release
  | .superseded g, _ => .superseded g
  | _, .superseded g => .superseded g
  | .atEnd g, .atEnd _ => .atEnd g

/-- `DueKey`, for the purposes the laws read. -/
inductive Key where
  | erase
  | collect
  | pin
  | source (upstream : Nat)
  | release (generation : Nat)
  | row (row : Nat)
  | app
  | dispose
  deriving DecidableEq

/-- `DuePurpose`, for the purposes the laws read. -/
inductive Purpose where
  | erase (dueAt : Option Int)
  | collect (dueAt : Option Int)
  | pin (instant : Int)
  | source (upstream cursor : Nat)
  | release (release : Release)
  | row (row : Nat) (instant : Int)
  | app (instant : Int)
  | dispose (instant : Int)
  deriving DecidableEq

def minOpt : Option Int → Option Int → Option Int
  | some a, some b => some (if a ≤ b then a else b)
  | some a, none => some a
  | none, b => b

/-- `DuePurpose::join`: toward firing. -/
def Purpose.join : Purpose → Purpose → Purpose
  | .erase a, .erase b => .erase (minOpt a b)
  | .collect a, .collect b => .collect (minOpt a b)
  | .pin a, .pin b => .pin (if a ≤ b then a else b)
  | .source u a, .source v b => if a ≤ b then .source u a else .source v b
  | .release a, .release b => .release (a.join b)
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
    | .lt => (cp, cs)
    | .eq => if p.stage.isCover then (cp, joinSets cs s) else (cp, cs)
    | .gt => (p, s)

/-- `derive`'s inputs. -/
structure Input where
  erase : Option (Option Int)
  collect : Option (Option Int)
  pin : Option Int
  source : Nat → Option Nat
  superseded : Nat → Bool
  finalRelease : Option Nat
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
  | .source u => if parked then (i.source u).map (Purpose.source u) else none
  | .release g => if i.superseded g then some (.release (.superseded g)) else none
  | .row r => (i.rows r).map (Purpose.row r)
  | .app => i.app.map Purpose.app
  | .dispose => none

def deriveDropped (i : Input) : DueSet := fun k =>
  match k with
  | .release g =>
    if i.superseded g then some (.release (.superseded g))
    else if i.finalRelease = some g then some (.release (.atEnd g)) else none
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
  | dispatchRelease (generation : Nat)
  | fireRow
  | deferred
  | notYet
  | superseded
  | run (wakes : Bool)
  deriving DecidableEq

def Purpose.poolLevel : Purpose → Bool
  | .erase _ => true
  | .collect _ => true
  | .release _ => true
  | .dispose _ => true
  | _ => false

/-- `DueRunner::fire_purpose`. -/
def fire : Purpose → Head → Fire
  | .release (.superseded g), _ => .dispatchRelease g
  | .release (.atEnd g), h =>
    match h with
    | .endDropped => .dispatchRelease g
    | .hot => .notYet
    | .cold => .notYet
    | .suspended => .notYet
    | .endMoved => .superseded
    | .otherEnd => .superseded
  | .row _ _, h =>
    match h with
    | .suspended => .deferred
    | .endMoved => .superseded
    | .endDropped => .superseded
    | .otherEnd => .superseded
    | .hot => .fireRow
    | .cold => .fireRow
  | .source _ _, _ => .run true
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
  simp [applyReport, Position.cmp, Stage.cmp]

/-- Equal covers join, so neither racer's hedge is lost. -/
theorem equal_covers_join (v : Nat) (a b : DueSet) :
    applyReport (some (⟨v, .cover⟩, a)) ⟨v, .cover⟩ b = (⟨v, .cover⟩, joinSets a b) ∧
      Covers (joinSets a b) a ∧ Covers (joinSets a b) b := by
  refine ⟨?_, joinSets_left a b, joinSets_right a b⟩
  simp [applyReport, Position.cmp, Stage.cmp, Stage.isCover]

/-- An equal sealed report is idempotent, and a lower report is ignored. -/
theorem an_equal_seal_or_a_lower_report_is_ignored (p q : Position) (stored incoming : DueSet)
    (lower : p.cmp q = .lt) (lsn : Nat) :
    applyReport (some (q, stored)) p incoming = (q, stored) ∧
      applyReport (some (⟨q.version, .sealed lsn⟩, stored)) ⟨q.version, .sealed lsn⟩ incoming =
        (⟨q.version, .sealed lsn⟩, stored) := by
  constructor
  · simp [applyReport, lower]
  · simp [applyReport, Position.cmp, Stage.cmp, Stage.isCover]

/-- A bracketed seal keeps the stored report a superset of what the committed head owes at every step: the cover
`standing ⊔ exact` covers the standing head before the seal and the sealed head after it, and the exact report then
replaces it. -/
theorem a_bracketed_seal_keeps_the_report_a_superset (v lsn : Nat) (prior : Position) (standing exact : DueSet)
    (before : prior.version ≤ v) :
    applyReport (some (prior, standing)) ⟨v + 1, .cover⟩ (joinSets standing exact) =
        (⟨v + 1, .cover⟩, joinSets standing exact) ∧
      Covers (joinSets standing exact) standing ∧ Covers (joinSets standing exact) exact ∧
      applyReport (some (⟨v + 1, .cover⟩, joinSets standing exact)) ⟨v + 1, .sealed lsn⟩ exact =
        (⟨v + 1, .sealed lsn⟩, exact) := by
  have h1 : ¬ v + 1 < prior.version := by omega
  have h2 : prior.version < v + 1 := by omega
  have hc : Position.cmp ⟨v + 1, .cover⟩ prior = .gt := by
    simp only [Position.cmp]
    rw [if_neg h1, if_pos h2]
  refine ⟨?_, joinSets_left _ _, joinSets_right _ _, ?_⟩
  · simp [applyReport, hc]
  · simp [applyReport, Position.cmp, Stage.cmp]

/-- An unbracketed seal (no cover) keeps the superset when the standing report already covers the exact set. -/
theorem an_unbracketed_seal_keeps_the_superset_when_the_standing_covers_it (v lsn : Nat) (prior : Position)
    (standing exact : DueSet) (before : prior.version ≤ v) (covered : Covers standing exact) :
    Covers standing exact ∧
      applyReport (some (prior, standing)) ⟨v + 1, .sealed lsn⟩ exact = (⟨v + 1, .sealed lsn⟩, exact) := by
  have h1 : ¬ v + 1 < prior.version := by omega
  have h2 : prior.version < v + 1 := by omega
  have hc : Position.cmp ⟨v + 1, .sealed lsn⟩ prior = .gt := by
    simp only [Position.cmp]
    rw [if_neg h1, if_pos h2]
  exact ⟨covered, by simp [applyReport, hc]⟩

/-- A park's cover is the parked set, which covers what the serving head owes. -/
theorem a_parked_report_covers_the_serving_one (i : Input) : Covers (derive i .parked) (derive i .serving) := by
  unfold Covers
  intro k h
  cases k <;> simp_all [derive, deriveLive]

/-- A `Source` entry is never owed by a serving database, so it never coexists with a serving supervisor. -/
theorem a_serving_database_owes_no_source_wake (i : Input) (upstream : Nat) :
    derive i .serving (.source upstream) = none := rfl

/-- A database moved out owes nothing in the pool it left. -/
theorem a_moved_database_owes_nothing_in_the_pool_it_left (i : Input) (k : Key) : derive i .moved k = none := rfl

/-- `Release::AtEnd` is owed only by a dropped database. -/
theorem an_at_end_release_is_owed_only_on_a_drop (i : Input) (d : Disposition) (g g' : Nat)
    (h : derive i d (.release g) = some (.release (.atEnd g'))) : d = .dropped := by
  cases d <;> simp only [derive, deriveLive, deriveDropped] at h <;> (repeat' split at h) <;> (try cases h) <;> rfl

/-- `Superseded` wins the release join in either order; the join is `AtEnd` only when both are. -/
theorem a_superseded_release_wins_the_join (g g' : Nat) (r : Release) :
    (Release.superseded g).join r = .superseded g ∧ (Release.atEnd g').join (.superseded g) = .superseded g := by
  cases r <;> exact ⟨rfl, rfl⟩

theorem an_at_end_join_comes_only_from_two_at_end_releases (r s : Release) (g : Nat) (h : r.join s = .atEnd g) :
    r = .atEnd g ∧ ∃ g', s = .atEnd g' := by
  cases r <;> cases s <;> simp_all [Release.join]

/-- Equal covers join toward firing: the lower source cursor. -/
theorem the_join_keeps_the_lower_source_cursor (u a b : Nat) :
    ∃ c, (Purpose.source u a).join (.source u b) = .source u c ∧ c ≤ a ∧ c ≤ b ∧ (c = a ∨ c = b) := by
  by_cases h : a ≤ b
  · exact ⟨a, by simp [Purpose.join, h], by omega, h, Or.inl rfl⟩
  · exact ⟨b, by simp [Purpose.join, h], by omega, by omega, Or.inr rfl⟩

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

/-- A lease release never wakes the database. -/
theorem a_lease_release_never_wakes (r : Release) (h : Head) : (fire (.release r) h).wakes = false := by
  cases r <;> cases h <;> rfl

/-- `Release::AtEnd` fires only at `End{Dropped}`; on a live head it waits, at another end it is superseded. -/
theorem an_at_end_release_fires_only_on_a_dropped_end (g g' : Nat) (h : Head)
    (fired : fire (.release (.atEnd g)) h = .dispatchRelease g') : h = .endDropped := by
  cases h <;> simp [fire] at fired ⊢

theorem a_superseded_release_fires_at_any_head (g : Nat) (h : Head) :
    fire (.release (.superseded g)) h = .dispatchRelease g := rfl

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

/-! ## Controls

Each control is one rule with its guard ablated; the theorem exhibits the law it breaks. -/

namespace Controls

/-- Mutation: a cover outranks `Sealed` at the same version. -/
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
  · simp [applyReport, Position.cmp, Stage.cmp]

/-- Mutation: `AtEnd` beats `Superseded` in the join. -/
def joinAtEndFirst : Release → Release → Release
  | .atEnd g, _ => .atEnd g
  | _, .atEnd g => .atEnd g
  | .superseded g, .superseded _ => .superseded g

theorem an_at_end_first_join_holds_back_a_superseded_release :
    fire (.release (joinAtEndFirst (.atEnd 4) (.superseded 4))) .hot = .notYet ∧
      fire (.release (Release.join (.atEnd 4) (.superseded 4))) .hot = .dispatchRelease 4 := by
  constructor <;> rfl

/-- Mutation: `AtEnd` fires on a live head. -/
def fireAtEndOnLive : Purpose → Head → Fire
  | .release (.atEnd g), _ => .dispatchRelease g
  | p, h => fire p h

theorem an_at_end_release_fired_on_a_live_head_releases_a_serving_lease :
    fireAtEndOnLive (.release (.atEnd 4)) .hot = .dispatchRelease 4 ∧ fire (.release (.atEnd 4)) .hot = .notYet := by
  constructor <;> rfl

/-- Mutation: a row deadline is dropped while suspended. -/
def fireDroppingRows : Purpose → Head → Fire
  | .row _ _, .suspended => .superseded
  | p, h => fire p h

theorem a_row_deadline_dropped_while_suspended_never_fires_after_resume :
    rowFiresWith fireDroppingRows 1 5 [.suspended, .hot] = 0 ∧ rowFiresWith fire 1 5 [.suspended, .hot] = 1 := by
  constructor <;> rfl

end Controls

end RTDB.Due.Report
