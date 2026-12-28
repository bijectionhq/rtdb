import RTDB.Read.ServedPage

set_option autoImplicit false

/-!
# RTDB.Read.PageLaws

The three fields of `ServedPage.Served`, from what the Verus laws establish for one page.

`ReportsOnly`, `ReportsEvery`, `StoresEvery` and `KeepsNewest` are the statements of
`verification/verus/primary_walk/page_statement.rs`. The link area `served_page` proves each equal to the one its Rust
source generates, and states `served_by_the_laws` over the generated ones. The laws that conclude them:

* `ReportsOnly` and `ReportsEvery`: Verus `a_page_reports_its_keys` and `a_point_page_reports_its_key`.
* `StoresEvery`: Verus `every_written_key_is_stored`.
* `KeepsNewest`: Verus `a_gathered_history_keeps_the_newest`, for the versions of a key in whatever order its sources
  offer them, `a_settled_read_keeps_the_newest` and `a_closure_keeps_the_newest`.

What remains by reading is the fit of the running program to those laws, and `Seen.readable`: the versions the store
still holds show what the whole log shows at the page's cut. That is the law of the merges.
-/

namespace RTDB.Read.PageLaws

/-- A page advances to a later expiry floor precisely for expiring tables or instant series. -/
def usesExpiryFloor (expires series : Bool) : Prop :=
  expires = true ∨ series = true

theorem ordinary_page_keeps_cut : ¬ usesExpiryFloor false false := by
  simp [usesExpiryFloor]

/-- Alternatives disclose costs only for unrestricted reads of unpartitioned tables without expiry. -/
def showCosts (allowed partitioned expires : Bool) : Prop :=
  allowed = true ∧ ¬ (partitioned = true ∨ expires = true)

theorem hidden_costs_withheld (partitioned expires : Bool) :
    ¬ showCosts false partitioned expires := by
  simp [showCosts]

/-- Reporting scan costs requires both the table policy and database scope. -/
def scanCosts (table database : Bool) : Prop :=
  table = true ∧ database = true

theorem scoped_scan_withholds_costs (table : Bool) : ¬ scanCosts table false := by
  simp [scanCosts]

/-- A recorded receipt still describes the scan exactly when its seek was not displaced. -/
def reuseReceipt (displaced recorded : Bool) : Prop :=
  displaced = false ∧ recorded = true

theorem displaced_seek_loses_receipt (recorded : Bool) : ¬ reuseReceipt true recorded := by
  simp [reuseReceipt]

/-- A lifetime range and a declared order both require row access. -/
def orderedAccess (allowed lifetime declared : Bool) : Prop :=
  allowed = true ∧ (lifetime = true ∨ declared = true)

theorem hidden_has_no_ordered_access (lifetime declared : Bool) :
    ¬ orderedAccess false lifetime declared := by
  simp [orderedAccess]

/-- Speculative costing stops on memory refusal or when no range slot remains. -/
def mayCost (exhausted : Bool) (ranges : Nat) : Prop :=
  exhausted = false ∧ ranges > 0

theorem costing_stops {exhausted : Bool} {ranges : Nat} :
    ¬ mayCost exhausted ranges ↔ exhausted = true ∨ ranges = 0 := by
  cases exhausted <;> simp [mayCost]

/-- A dependent join requires its left page before its right reads can be planned. -/
def expandBatch (joins fusion : Bool) : Prop :=
  joins = false ∧ fusion = true

theorem dependent_batch_not_expanded (fusion : Bool) : ¬ expandBatch true fusion := by
  simp [expandBatch]

/-- The first head beyond a page still leaves any earlier nominations to be read. -/
def drainRegion (behind : Bool) (queued : Nat) : Prop :=
  behind = true ∧ queued > 0

def regionCell (sought : Option Nat) (posted : Nat) : Prop :=
  sought = some posted

theorem region_cell_unique {sought : Option Nat} {first second : Nat}
    (one : regionCell sought first) (two : regionCell sought second) : first = second :=
  Option.some.inj (Eq.trans (Eq.symm one) two)

/-- A spatial nomination can contribute a row only with database access and a matching valid time. -/
def spatialCandidate (allowed valid : Bool) : Prop :=
  allowed = true ∧ valid = true

theorem denied_spatial_candidate (valid : Bool) : ¬ spatialCandidate false valid := by
  simp [spatialCandidate]

/-- The expiry posting belongs to this place and the unconsumed key range. -/
def expiryPosting (samePlace inside : Bool) : Prop :=
  samePlace = true ∧ inside = true

/-- The row at the cut must still have a posted expiry, match the predicate and follow the cursor. -/
def expiryVisible (current selected beyond : Bool) : Prop :=
  current = true ∧ selected = true ∧ beyond = true

theorem expiry_hit_requires_live_posting {samePlace inside current selected beyond : Bool}
    (posting : expiryPosting samePlace inside) (row : expiryVisible current selected beyond) :
    samePlace = true ∧ inside = true ∧ current = true ∧ beyond = true :=
  ⟨posting.1, posting.2, row.1, row.2.2⟩

def pointEligible (placed closed rows : Bool) : Prop :=
  placed = true ∧ closed = true ∧ rows = true

def restrictedPrimary (points : Bool) (narrowed : Option Bool) : Prop :=
  points = true ∨ narrowed = some true

/-- Without a narrower window the planner needs a point set from an eligible row query. -/
theorem points_required {placed closed rows points : Bool} {narrowed : Option Bool}
    (admission : points = true → pointEligible placed closed rows)
    (selected : restrictedPrimary points narrowed) (whole : narrowed ≠ some true) :
    points = true ∧ placed = true ∧ closed = true ∧ rows = true := by
  have hit : points = true := Or.resolve_right selected whole
  exact ⟨hit, admission hit⟩

inductive VectorRequest where
  | exactSearch
  | approximate (target : Nat)

/-- The default may choose a recall target. An explicit request fixes the mode and its recall word. -/
def vectorMode (asked : Option VectorRequest) (served : VectorRequest) : Prop :=
  match asked with
  | none => served ≠ .exactSearch
  | some wanted => wanted = served

theorem vector_recall_preserved {asked served : Nat}
    (answered : vectorMode (some (.approximate asked)) (.approximate served)) : asked = served := by
  simpa [vectorMode] using answered

theorem full_recall_keeps_mode :
    ¬ vectorMode (some .exactSearch) (.approximate 4607182418800017408) ∧
    ¬ vectorMode (some (.approximate 4607182418800017408)) .exactSearch := by
  simp [vectorMode]

def vectorExactness (full precise approximate maximum outside : Bool) : Prop :=
  (full = true → precise = true ∧ approximate = false) ∧
    (precise = true → maximum = true ∨ outside = true)

def vectorCounts (examined beyond : Nat) (ceiling : Bool) : Prop :=
  beyond ≤ examined ∧ (ceiling = true ∨ beyond = 0)

/-- With no ceiling an exact read cannot hide exclusions or cite an interior distance bound. -/
theorem full_recall_without_ceiling {examined beyond : Nat} {precise approximate maximum : Bool}
    (report : vectorExactness true precise approximate maximum false)
    (counts : vectorCounts examined beyond false) :
    precise = true ∧ approximate = false ∧ maximum = true ∧ beyond = 0 := by
  obtain ⟨yes, fresh⟩ := report.1 rfl
  exact ⟨yes, fresh, by simpa using report.2 yes, by simpa using counts.2⟩

def distanceHit (fresh repeated ordered : Bool) : Prop :=
  fresh = true ∧ repeated = false ∧ ordered = true

theorem a_distance_tie_cannot_repeat {fresh repeated ordered : Bool}
    (hit : distanceHit fresh repeated ordered) : fresh = true ∧ repeated = false :=
  ⟨hit.1, hit.2.1⟩

/-- Only a region may continue after a filtered physical candidate.
Every other supplied cursor must name the last visible slice. -/
def projectedEnd (region : Bool) (resume : Option (Option Bool)) : Prop :=
  region = true ∨ (resume = none ∨ resume = some (some true))

theorem a_hidden_cut_requires_region {region : Bool} {last : Option Bool}
    (page : projectedEnd region (some last)) (hidden : last ≠ some true) : region = true := by
  simpa [projectedEnd, hidden] using page

def rankedIdentity (valid region zero table fused : Bool) (id place cap : Nat) : Prop :=
  valid = true ∧ (region = true → zero = true) ∧ table = fused ∧
    0 < id ∧ id ≤ cap ∧ 0 < place ∧ place ≤ cap

def rankedPosition (valid region : Bool) (cell : Nat) : Prop :=
  valid = true ∧ (region = true ∨ cell = 0)

def rankedSuccessor (valid sameCut sameGeneration later : Bool) : Prop :=
  valid = true ∧ sameCut = true ∧ sameGeneration = true ∧ later = true

/-- A nonzero leaf cell can only belong to a region hit with positive zero score. -/
theorem ranked_cell_has_zero_score {valid region zero table fused : Bool} {id place cap cell : Nat}
    (key : rankedIdentity valid region zero table fused id place cap)
    (position : rankedPosition true region cell) (leaf : cell ≠ 0) : zero = true :=
  key.2.1 (position.2.resolve_right leaf)

theorem ranked_cursor_progress {valid cut generation : Bool} {before after : Nat}
    (step : rankedSuccessor valid cut generation (decide (before < after))) :
    cut = true ∧ generation = true ∧ before < after :=
  ⟨step.2.1, step.2.2.1, of_decide_eq_true step.2.2.2⟩

/-- Before adding place and valid time the row must carry just the order columns and one id. -/
def orderedWidth (width columns : Nat) (selected : Bool) : Prop :=
  selected = true ∧ width = columns + 1

theorem an_ordered_key_has_an_id {width columns : Nat} {selected : Bool}
    (valid : orderedWidth width columns selected) : selected = true ∧ columns < width :=
  ⟨valid.1, by rw [valid.2]; omega⟩

/-- A new identity costs one place. A later slice of the last one costs nothing. -/
def unitRoom (count limit : Nat) (repeated : Bool) : Prop :=
  count + (if repeated then 0 else 1) ≤ limit

theorem a_full_page_only_extends_its_last_key (limit : Nat) (repeated : Bool) :
    unitRoom limit limit repeated ↔ repeated = true := by
  cases repeated <;> simp [unitRoom]

def samePrecision (lower upper : Option Bool) : Prop :=
  lower = none ∨ upper = none ∨ lower = upper

def unitEnd (identities limit : Nat) (resume : Option (Option Bool)) : Prop :=
  identities ≤ limit ∧ (resume = none ∨ resume = some (some true))

theorem precision_preserved {a b : Bool} (bounds : samePrecision (some a) (some b)) : a = b := by
  simpa [samePrecision] using bounds

theorem unit_resume_has_last {identities limit : Nat} {last : Option Bool}
    (page : unitEnd identities limit (some last)) : identities ≤ limit ∧ last = some true := by
  simpa [unitEnd] using page

def straddles (prior now next : Int) : Prop := prior ≤ now ∧ now < next

def seriesAdvance (ordered sameKey withinKey : Bool) : Prop :=
  ordered = true ∧ (sameKey = true → withinKey = true)

def seriesResume (count limit : Nat) (same : Bool) : Prop :=
  same = true ∧ count = limit

/-- Two increasing samples on one key exhaust its present selection even across a page break. -/
theorem no_third_present {first middle now : Int} (pair : straddles first now middle) (last : Int) :
    ¬ straddles middle now last := fun third => (Int.not_lt.mpr third.1) pair.2

theorem resume_requires_full_page {count limit : Nat} {same : Bool} (resumed : seriesResume count limit same) :
    count = limit ∧ same = true := ⟨resumed.2, resumed.1⟩

open RTDB.Read.VisibleWindow RTDB.Read.ServedPage

/-- Each comparison is present exactly when there is a lower bound or
last row respectively. A page may be empty and still have a lower bound. -/
def rowBoundary (valid : Bool) (advanced covered : Option Bool) : Prop :=
  valid = true ∧ advanced ≠ some false ∧ covered ≠ some false

def orderedEnd (selected precise : Bool) (advanced covered : Option Bool) : Prop :=
  precise = true ∧ rowBoundary selected advanced covered

theorem ordered_end_keeps_precision {selected precise : Bool} {advanced covered : Option Bool}
    (page : orderedEnd selected precise advanced covered) :
    precise = true ∧ selected = true ∧ advanced ≠ some false ∧ covered ≠ some false :=
  ⟨page.1, page.2⟩

/-- In the query's order, even a run of empty fragments cannot return to
its starting bound. A subsequent row must also lie beyond that bound. -/
theorem row_boundaries_advance {start middle stop : Nat} {first second : Bool}
    {covered : Option Bool}
    (empty : rowBoundary first (some (decide (start < middle))) none)
    (next : rowBoundary second (some (decide (middle < stop))) covered) :
    start < stop ∧ ∀ row, stop < row → start < row := by
  have left : start < middle := by simpa using empty.2.1
  have right : middle < stop := by simpa using next.2.1
  exact ⟨Nat.lt_trans left right, fun _ later => Nat.lt_trans (Nat.lt_trans left right) later⟩

theorem cursor_covers_last {valid : Bool} {advanced : Option Bool} {last stop : Nat}
    (page : rowBoundary valid advanced (some (decide (last ≤ stop)))) : last ≤ stop := by
  simpa using page.2.2

variable {K V : Type}

/-- A version as the Verus laws read it: its valid time, whether it erases the row, and its commit position. -/
abbrev Span := Int × Int × Bool × Nat

def spanOf (v : Version V) : Span := (v.lo, v.hi, v.erases, v.at_)

def ReportsOnly (selected reported : K → Bool) : Prop :=
  ∀ k, reported k = true → selected k = true

def ReportsEvery (selected stored reported : K → Bool) : Prop :=
  ∀ k, selected k = true → stored k = true → reported k = true

def StoresEvery (written : K → Nat → Bool) (stored : K → Bool) (cut : Nat) : Prop :=
  ∀ k p, written k p = true → p ≤ cut → stored k = true

def Defines (v : Span) (t : Int) : Prop := v.2.2.1 = true ∨ (v.1 ≤ t ∧ t < v.2.1)

/-- Of the versions the cut admits, newest first, the one at `i` is the newest that defines the instant. -/
def Newest (versions : List Span) (cut i : Nat) (t : Int) : Prop :=
  (∃ v, versions[i]? = some v ∧ v.2.2.2 ≤ cut ∧ Defines v t) ∧
    ∀ j, j < i → ∀ v, versions[j]? = some v → v.2.2.2 ≤ cut → ¬ Defines v t

def KeepsNewest (versions : List Span) (cut : Nat) (kept : Nat → Bool) (from_ to_ : Int) : Prop :=
  ∀ i t, from_ ≤ t → t < to_ → Newest versions cut i t → kept i = true

theorem defines_iff (v : Version V) (t : Int) : v.defines t = true ↔ Defines (spanOf v) t := by
  simp [Version.defines, Defines, spanOf]

/-- The versions a reader keeps, by their place in the key's history from `n` on. -/
def keep (kept : Nat → Bool) (cut : Nat) : Nat → List (Version V) → List (Version V)
  | _, [] => []
  | n, v :: rest => if v.at_ ≤ cut ∧ kept n = true then v :: keep kept cut (n + 1) rest else keep kept cut (n + 1) rest

theorem newest_later {v : Version V} {rest : List (Version V)} {cut i : Nat} {t : Int}
    (passed : ¬ (v.at_ ≤ cut ∧ v.defines t = true)) (newest : Newest (rest.map spanOf) cut i t) :
    Newest ((v :: rest).map spanOf) cut (i + 1) t := by
  refine ⟨by simpa using newest.1, fun j before w present admitted defined => ?_⟩
  cases j with
  | zero =>
    have same : spanOf v = w := by simpa using present
    subst same
    exact passed ⟨admitted, (defines_iff v t).mpr defined⟩
  | succ j => exact newest.2 j (by omega) w (by simpa using present) admitted defined

/-- `closure_sound` by place: a reader that keeps the newest version of an instant shows there what the whole history
shows. -/
theorem kept_shows (kept : Nat → Bool) (cut : Nat) (t : Int) : ∀ (log : List (Version V)) (n : Nat),
    (∀ i, Newest (log.map spanOf) cut i t → kept (n + i) = true) →
      show_ (keep kept cut n log) t = show_ (log.filter (fun v => decide (v.at_ ≤ cut))) t
  | [], _, _ => rfl
  | v :: rest, n, newest => by
    have older (passed : ¬ (v.at_ ≤ cut ∧ v.defines t = true)) :
        show_ (keep kept cut (n + 1) rest) t = show_ (rest.filter (fun v => decide (v.at_ ≤ cut))) t :=
      kept_shows kept cut t rest (n + 1) fun i found => by
        have here := newest (i + 1) (newest_later passed found)
        have place : n + 1 + i = n + (i + 1) := by omega
        rw [place]
        exact here
    by_cases admitted : v.at_ ≤ cut
    · by_cases defined : v.defines t = true
      · have first : Newest ((v :: rest).map spanOf) cut 0 t :=
          ⟨⟨spanOf v, by simp, admitted, (defines_iff v t).mp defined⟩, fun j before => absurd before (Nat.not_lt_zero j)⟩
        have held : kept n = true := newest 0 first
        simp [keep, admitted, held, show_, defined]
      · have later := older fun both => defined both.2
        by_cases held : kept n = true
        · simpa [keep, admitted, held, show_, defined] using later
        · simpa [keep, admitted, held, show_, defined] using later
    · have later := older fun both => admitted both.1
      simpa [keep, admitted] using later

theorem kept_reads {kept : Nat → Bool} {cut : Nat} {from_ to_ t : Int} {log : List (Version V)}
    (newest : KeepsNewest (log.map spanOf) cut kept from_ to_) (after : from_ ≤ t) (before : t < to_) :
    show_ (keep kept cut 0 log) t = (history (V := V)).readCut Version.at_ cut log t :=
  kept_shows kept cut t log 0 fun i found => by
    rw [Nat.zero_add]
    exact newest i t after before found

/-- A version a history shows is one of its versions. -/
theorem shown_member : ∀ (log : List (Version V)) (t : Int) (v : Version V), show_ log t = some v → v ∈ log
  | [], _, _, found => by simp [show_] at found
  | e :: rest, t, v, found => by
    by_cases defined : e.defines t = true
    · have same : e = v := by simpa [show_, defined] using found
      rw [same]
      exact List.mem_cons_self
    · have later : show_ rest t = some v := by simpa [show_, defined] using found
      exact List.mem_cons_of_mem _ (shown_member rest t v later)

/-- How the running program fits the laws, for one page. `held` is what the store still holds of each key, newest first.

* `reports`: the keys of the page are the ones its walk reported.
* `resolves`: each reported key resolved to the versions its reader kept.
* `wrote`: `written` names each version of the log.
* `readable`: the versions merges elided showed nothing at this cut. Verus `a_merge_keeps_the_newest` concludes
`KeepsNewest` of one merge, and `merged_is_readable` turns that into this field. -/
structure Seen (log held : K → List (Version V)) (reported : K → Bool) (written : K → Nat → Bool)
    (kept : K → Nat → Bool) (asked : Int → Prop) (page : Page K V) : Prop where
  reports : ∀ k, k ∈ page.keys ↔ reported k = true
  resolves : ∀ k, k ∈ page.keys → page.resolved k = keep (kept k) page.cut 0 (held k)
  wrote : ∀ k v, v ∈ log k → written k v.at_ = true
  readable : ∀ k t, asked t → (history (V := V)).readCut Version.at_ page.cut (held k) t =
    (history (V := V)).readCut Version.at_ page.cut (log k) t

/-- The three fields of `Served`, each from the law named beside it. -/
theorem served_by {log held : K → List (Version V)} {selected stored reported : K → Bool} {written : K → Nat → Bool}
    {kept : K → Nat → Bool} {from_ to_ : Int} {page : Page K V}
    (seen : Seen log held reported written kept (fun t => from_ ≤ t ∧ t < to_) page)
    (only : ReportsOnly selected reported)
    (every : ReportsEvery selected stored reported)
    (stores : StoresEvery written stored page.cut)
    (newest : ∀ k, k ∈ page.keys → KeepsNewest ((held k).map spanOf) page.cut (kept k) from_ to_) :
    Served log (fun k => selected k = true) (fun t => from_ ≤ t ∧ t < to_) page where
  selects k member := only k ((seen.reports k).mp member)
  misses_nothing k t inside _ shows := by
    obtain ⟨v, found⟩ := Option.isSome_iff_exists.mp shows
    have member := List.mem_filter.mp (shown_member _ t v found)
    have low : v.at_ ≤ page.cut := of_decide_eq_true member.2
    exact (seen.reports k).mpr (every k inside (stores k v.at_ (seen.wrote k v member.1) low))
  resolves k t member asked := by
    rw [seen.resolves k member, kept_reads (newest k member) asked.1 asked.2]
    exact seen.readable k t asked

/-- Merges give `readable` in the same words: what is left of a key's log keeps the newest version of each instant asked
for, so it shows the same at the cut. -/
theorem merged_is_readable {log : List (Version V)} {left : Nat → Bool} {cut : Nat} {from_ to_ t : Int}
    (newest : KeepsNewest (log.map spanOf) cut left from_ to_) (after : from_ ≤ t) (before : t < to_) :
    (history (V := V)).readCut Version.at_ cut (keep left cut 0 log) t =
      (history (V := V)).readCut Version.at_ cut log t := by
  have admitted : ∀ (rest : List (Version V)) (n : Nat),
      (keep left cut n rest).filter (fun v => decide (v.at_ ≤ cut)) = keep left cut n rest := by
    intro rest
    induction rest with
    | nil => intro n; rfl
    | cons v rest ih =>
      intro n
      by_cases taken : v.at_ ≤ cut ∧ left n = true
      · simp [keep, taken, ih]
      · simp only [keep, ite_eq_right taken]
        exact ih (n + 1)
  show show_ ((keep left cut 0 log).filter (fun v => decide (v.at_ ≤ cut))) t = _
  rw [admitted log 0]
  exact kept_reads newest after before

/-- Control: a reader that keeps the older of two versions does not keep the newest, and shows another row. -/
theorem an_older_version_is_not_the_newest :
    let log : List (Version Nat) := [⟨0, 10, false, 2, 8⟩, ⟨0, 10, false, 1, 7⟩]
    (show_ (keep (fun i => decide (i = 1)) 2 0 log) 5).map Version.value ≠
      (show_ (log.filter (fun v => decide (v.at_ ≤ 2))) 5).map Version.value := by decide

#print axioms served_by
#print axioms merged_is_readable

end RTDB.Read.PageLaws
