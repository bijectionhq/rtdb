import RTDB.Read.Sections
import RTDB.Recovery.OrderedTemporal
import RTDB.Repr.Layout.Buckets
import RTDB.Repr.Layout.DistinctPage
import RTDB.Repr.Layout.OrderedRead

set_option autoImplicit false

namespace RTDB.Recovery.OrderedIndex

open RTDB.Repr.Layout.Buckets (Bucket hits)
open RTDB.Repr.Layout.DistinctPage (distinctRuns distinct_runs_refine_membership)
open RTDB.Repr.Layout.OrderedRead (observation inspected)

variable {K : Type}

/-- Meaning of a decoded, complete checkpoint. The source is the exact ordered
prefix. Physical pages and their references are modeled separately. -/
structure Checkpoint (K : Type) where
  source : List (Event K)
  root : Nat → List (Span K)
  agrees : ∀ systemAt validAt, seekSpan validAt (root systemAt) = tableAt source systemAt validAt

def extend (checkpoint : Checkpoint K) (tail : List (Event K)) : Checkpoint K where
  source := checkpoint.source ++ tail
  root := fun systemAt => tail.foldl (edits systemAt) (checkpoint.root systemAt)
  agrees := by
    intro systemAt validAt
    rw [replay_refines_table_from, checkpoint.agrees]
    simp [tableAt]

def build (events : List (Event K)) : Checkpoint K where
  source := events
  root := fun systemAt => events.foldl (edits systemAt) []
  agrees := replay_refines_table events

theorem extend_preserves_basis (checkpoint : Checkpoint K) (tail : List (Event K))
    (systemAt : Nat) (validAt : Int) :
    seekSpan validAt ((extend checkpoint tail).root systemAt) =
      seekSpan validAt ((build (checkpoint.source ++ tail)).root systemAt) := by
  rw [(extend checkpoint tail).agrees, (build (checkpoint.source ++ tail)).agrees]
  rfl

/-- A storage reader offers a checkpoint only after decoding a complete
authoritative prefix, and retains its continuation from the same capture. -/
inductive Coverage (capture : List (Event K)) where
  | unavailable
  | usable (before : Checkpoint K) (tail : List (Event K))
      (exact : before.source ++ tail = capture)

def serve (capture : List (Event K)) (coverage : Coverage capture)
    (systemAt : Nat) (validAt : Int) : Option K :=
  match coverage with
  | .unavailable => tableAt capture systemAt validAt
  | .usable before tail _ => seekSpan validAt ((extend before tail).root systemAt)

theorem serve_exact (capture : List (Event K)) (coverage : Coverage capture)
    (systemAt : Nat) (validAt : Int) :
    serve capture coverage systemAt validAt = tableAt capture systemAt validAt := by
  cases coverage with
  | unavailable => rfl
  | usable before tail exactPrefix =>
    rw [serve, (extend before tail).agrees]
    exact congrArg (fun events => tableAt events systemAt validAt) exactPrefix

/-- The result is independent of physical compaction, abandoned uploads,
and loss of a checkpoint if coverage uses the captured log. -/
theorem serving_independent (capture : List (Event K)) (left right : Coverage capture)
    (systemAt : Nat) (validAt : Int) :
    serve capture left systemAt validAt = serve capture right systemAt validAt := by
  rw [serve_exact, serve_exact]


/-- An ordered route and an authoritative scan may traverse different duplicate
runs. Once their authorized candidate sets agree, exact replay preserves the
page, its lookahead, and the ordered keys inspected to register the read. -/
theorem ordered_route_preserves_page_and_witness
    {V : Type} (capture : Nat → List (Event K))
    (coverage : (key : Nat) → Coverage (capture key))
    (project : Nat → K → Option V) (native scanned : List Nat)
    (nativeSorted : native.Pairwise (· ≤ ·)) (scannedSorted : scanned.Pairwise (· ≤ ·))
    (sameKeys : ∀ key, key ∈ native ↔ key ∈ scanned)
    (systemAt : Nat) (validAt : Int) (limit : Nat) :
    let nativeKeys := distinctRuns none native
    let scanKeys := distinctRuns none scanned
    let index key := (serve (capture key) (coverage key) systemAt validAt).bind (project key)
    let scan key := (tableAt (capture key) systemAt validAt).bind (project key)
    observation (nativeKeys.filterMap index) limit =
      observation (scanKeys.filterMap scan) limit
      ∧ inspected index (limit + 1) nativeKeys = inspected scan (limit + 1) scanKeys := by
  dsimp
  have keys := distinct_runs_refine_membership native scanned nativeSorted scannedSorted sameKeys
  have rows : (fun key => (serve (capture key) (coverage key) systemAt validAt).bind (project key)) =
      (fun key => (tableAt (capture key) systemAt validAt).bind (project key)) := by
    funext key
    rw [serve_exact]
  rw [keys, rows]
  exact ⟨rfl, rfl⟩

/-- One integer leading column, with the ordinal of the IID in byte order.
The input enumeration can repeat an IID across places or overlapping seeks. -/
abbrev Hit := Int × Nat

open RTDB.Repr.Layout.DistinctPage (distinctRuns_mem distinctRuns_strict orderedAfter)
open RTDB.Repr.Layout.OrderedRead (Order continuation)

def iidLE (a b : Nat) := decide (a ≤ b)

def nominations (ids : List Nat) := distinctRuns none (ids.mergeSort iidLE)

private theorem nomination_order (ids : List Nat) :
    (ids.mergeSort iidLE).Pairwise (· ≤ ·) :=
  (List.pairwise_mergeSort (le := iidLE)
    (fun _ _ _ ab bc => decide_eq_true (Nat.le_trans (of_decide_eq_true ab) (of_decide_eq_true bc)))
    (fun a b => by simpa only [iidLE, Bool.or_eq_true, decide_eq_true_eq] using Nat.le_total a b)
    ids).imp of_decide_eq_true

theorem nominations_perm {left right : List Nat} (layout : left.Perm right) :
    nominations left = nominations right := by
  unfold nominations
  apply congrArg (distinctRuns none)
  apply List.Perm.eq_of_pairwise (le := fun a b : Nat => a ≤ b)
  · exact fun _ _ _ _ => Nat.le_antisymm
  · exact nomination_order left
  · exact nomination_order right
  · exact (List.mergeSort_perm _ _).trans (layout.trans (List.mergeSort_perm _ _).symm)

theorem nominations_mem (ids : List Nat) (id : Nat) :
    id ∈ nominations ids ↔ id ∈ ids := by
  unfold nominations
  rw [distinctRuns_mem none _ id (nomination_order ids) (by simp [orderedAfter])]
  rw [(List.mergeSort_perm ids iidLE).mem_iff]
  simp

def hitOrder : Order Hit where
  le a b := decide (a.1 < b.1 ∨ (a.1 = b.1 ∧ a.2 ≤ b.2))
  trans := by
    intro a b c ab bc
    simp only [decide_eq_true_eq] at *
    omega
  total := by
    intro a b
    simp only [Bool.or_eq_true, decide_eq_true_eq]
    omega
  antisymm := by
    intro a b ab ba
    simp only [decide_eq_true_eq] at *
    exact Prod.ext (by omega) (by omega)

def postings (ids : List Nat) (read : Nat → Option Int) : List Hit :=
  (nominations ids).filterMap fun id => (read id).map fun value => (value, id)

theorem posting_mem (ids : List Nat) (read : Nat → Option Int) (row : Hit) :
    row ∈ postings ids read ↔ row.2 ∈ ids ∧ read row.2 = some row.1 := by
  constructor
  · intro member
    obtain ⟨id, present, image⟩ := List.mem_filterMap.mp member
    cases value : read id with
    | none => simp [value] at image
    | some v =>
      have eq : (v, id) = row := by simpa [value] using image
      subst row
      exact ⟨(nominations_mem ids id).mp present, value⟩
  · rintro ⟨present, value⟩
    exact List.mem_filterMap.mpr ⟨row.2, (nominations_mem ids _).mpr present, by simp [value]⟩

theorem postings_unique (ids : List Nat) (read : Nat → Option Int) :
    (postings ids read).Nodup := by
  have strict := distinctRuns_strict none _ (nomination_order ids) (by simp [orderedAfter])
  unfold postings nominations
  generalize distinctRuns none (ids.mergeSort iidLE) = xs at *
  induction xs with
  | nil => simp
  | cons id rest ih =>
    obtain ⟨before, tail⟩ := List.pairwise_cons.mp strict
    cases value : read id with
    | none => simpa [value] using ih tail
    | some v =>
      simp only [List.filterMap_cons, value, Option.map_some, List.nodup_cons]
      refine ⟨?_, ih tail⟩
      intro member
      obtain ⟨other, present, image⟩ := List.mem_filterMap.mp member
      have earlier := before other present
      cases h : read other with
      | none => simp [h] at image
      | some w =>
        have eq : (w, other) = (v, id) := by simpa [h] using image
        exact (Nat.ne_of_lt earlier) (congrArg Prod.snd eq).symm

section
variable (ids : List Nat) (capture : Nat → List (Event Int)) (systemAt : Nat) (validAt : Int)
  (within : Int → Bool) (permit : Nat → Int → Bool) (cursor : Option Hit)

def admitted (row : Hit) := within row.1 && permit row.2 row.1

def resume (rows : List Hit) :=
  rows.filter fun row => cursor.all fun last => !hitOrder.le row last

/-- At a point, resolve the projected spans, order the nominations, then
recheck the residual and row permission before counting any page slots. -/
def indexedRows : List Hit :=
  let keys := postings ids fun id => seekSpan validAt ((build (capture id)).root systemAt)
  resume cursor ((keys.mergeSort hitOrder.le).filter (admitted within permit))

/-- Literal fold of the captured operations. Only surviving rows enter the sort. -/
def scanRows : List Hit :=
  let rows := postings ids fun id => tableAt (capture id) systemAt validAt
  resume cursor ((rows.filter (admitted within permit)).mergeSort hitOrder.le)

theorem indexed_eq_scan :
    indexedRows ids capture systemAt validAt within permit cursor =
      scanRows ids capture systemAt validAt within permit cursor := by
  have point : (fun id => seekSpan validAt ((build (capture id)).root systemAt)) =
      (fun id => tableAt (capture id) systemAt validAt) := by
    funext id
    exact replay_refines_table (capture id) systemAt validAt
  dsimp only [indexedRows, scanRows]
  rw [point]
  apply congrArg (resume cursor)
  apply List.Perm.eq_of_pairwise (le := fun a b => hitOrder.le a b = true)
  · exact fun a b _ _ => hitOrder.antisymm a b
  · exact List.Pairwise.filter _ (List.pairwise_mergeSort hitOrder.trans hitOrder.total _)
  · exact List.pairwise_mergeSort hitOrder.trans hitOrder.total _
  · exact ((List.mergeSort_perm _ _).filter _).trans (List.mergeSort_perm _ _).symm

theorem indexed_mem (row : Hit) :
    row ∈ indexedRows ids capture systemAt validAt within permit cursor ↔
      ((row.2 ∈ ids ∧ tableAt (capture row.2) systemAt validAt = some row.1) ∧
        (within row.1 = true ∧ permit row.2 row.1 = true)) ∧
        cursor.all (fun last => !hitOrder.le row last) = true := by
  rw [indexed_eq_scan]
  dsimp only [scanRows, resume]
  rw [List.mem_filter, (List.mergeSort_perm _ hitOrder.le).mem_iff, List.mem_filter, posting_mem]
  simp only [admitted, Bool.and_eq_true]

theorem indexed_empty :
    indexedRows ids capture systemAt validAt within permit cursor = [] ↔
      ∀ id ∈ ids, ∀ value, tableAt (capture id) systemAt validAt = some value →
        within value = true → permit id value = true →
        cursor.all (fun last => !hitOrder.le (value, id) last) = false := by
  constructor
  · intro empty id present value found inside allowed
    cases after : cursor.all (fun last => !hitOrder.le (value, id) last) with
    | false => rfl
    | true =>
      have member := (indexed_mem ids capture systemAt validAt within permit cursor (value, id)).mpr
        ⟨⟨⟨present, found⟩, inside, allowed⟩, after⟩
      simp [empty] at member
  · intro excluded
    cases result : indexedRows ids capture systemAt validAt within permit cursor with
    | nil => rfl
    | cons row rest =>
      have member : row ∈ indexedRows ids capture systemAt validAt within permit cursor := by simp [result]
      obtain ⟨⟨⟨present, found⟩, inside, allowed⟩, after⟩ :=
        (indexed_mem ids capture systemAt validAt within permit cursor row).mp member
      have denied := excluded row.2 present row.1 found inside allowed
      exact False.elim (Bool.noConfusion (after.symm.trans denied))

/-- The issued position is a split of this very answer. No extra
uniqueness, sortedness or cursor separation premise is required. -/
theorem indexed_resume (front tail : List Hit) (last : Hit)
    (issued : indexedRows ids capture systemAt validAt within permit none = front ++ last :: tail) :
    indexedRows ids capture systemAt validAt within permit (some last) = tail := by
  let read := fun id => tableAt (capture id) systemAt validAt
  let rows := (postings ids read).filter (admitted within permit)
  have split : rows.mergeSort hitOrder.le = front ++ last :: tail := by
    rw [indexed_eq_scan] at issued
    have htrue : ∀ (xs : List Hit), xs.filter (fun _ => true) = xs :=
      fun xs => List.filter_eq_self.mpr fun _ _ => rfl
    simpa [scanRows, resume, rows, read, htrue] using issued
  have sorted := List.pairwise_mergeSort hitOrder.trans hitOrder.total rows
  have unique : (rows.mergeSort hitOrder.le).Nodup :=
    (List.mergeSort_perm _ _).nodup_iff.mpr (List.Pairwise.filter _ (postings_unique ids read))
  rw [split] at sorted unique
  obtain ⟨_, later, cross⟩ := List.pairwise_append.mp sorted
  have fresh : last ∉ tail := (List.nodup_cons.mp (List.pairwise_append.mp unique).2.1).1
  have before : ∀ row ∈ front ++ [last], hitOrder.le row last = true := by
    intro row member
    rcases List.mem_append.mp member with prior | final
    · exact cross row prior last (by simp)
    · have eq : row = last := by simpa using final
      subst row
      simpa using hitOrder.total last last
  have after : ∀ row ∈ tail, hitOrder.le row last = false := by
    intro row member
    cases back : hitOrder.le row last with
    | false => rfl
    | true =>
      have eq := hitOrder.antisymm last row ((List.pairwise_cons.mp later).1 row member) back
      exact False.elim (fresh (eq.symm ▸ member))
  rw [indexed_eq_scan]
  change resume (some last) (rows.mergeSort hitOrder.le) = tail
  rw [split]
  simpa [resume, List.append_assoc] using continuation hitOrder (front ++ [last]) tail last before after

/-- New writes and deletes do not move a retained system point. A later
erase is deliberately outside this lemma, as is a change of authorization. -/
theorem resumed_after_writes (later : Nat → List (Event Int))
    (future : ∀ id, ∀ e ∈ later id, systemAt < e.system ∧ e.operation ≠ .erase)
    (front tail : List Hit) (last : Hit)
    (issued : indexedRows ids capture systemAt validAt within permit none = front ++ last :: tail) :
    indexedRows ids (fun id => capture id ++ later id) systemAt validAt within permit
      (some last) = tail := by
  have stable : (fun id => tableAt (capture id ++ later id) systemAt validAt) =
      (fun id => tableAt (capture id) systemAt validAt) := by
    funext id
    unfold tableAt
    rw [List.foldl_append]
    have unchanged (xs : List (Event Int))
        (safe : ∀ e ∈ xs, systemAt < e.system ∧ e.operation ≠ .erase) (old : Option Int) :
        xs.foldl (step systemAt validAt) old = old := by
      induction xs generalizing old with
      | nil => rfl
      | cons e rest ih =>
        obtain ⟨newer, kept⟩ := safe e (by simp)
        have skipped : step systemAt validAt old e = old := by
          cases op : e.operation with
          | erase => exact False.elim (kept op)
          | delete | put _ => simp [step, op, Nat.not_le_of_lt newer]
        rw [List.foldl_cons, skipped]
        apply ih
        exact fun x hx => safe x (by simp [hx])
    exact unchanged _ (future id) _
  have remaining := indexed_resume ids capture systemAt validAt within permit front tail last issued
  rw [indexed_eq_scan] at remaining ⊢
  dsimp only [scanRows] at remaining ⊢
  rw [stable]
  exact remaining

end

private def atKey (point key : Int) (span : Span Int) :=
  decide (span.valid.contains point ∧ span.key = key)

private theorem surviving_count (point key : Int) (spans : List (Span Int))
    (unique : hitsSpans point spans ≤ 1) :
    (spans.filter (atKey point key)).length ≤ hitsSpans point spans ∧
    (spans.filter (atKey point key)).length =
      if seekSpan point spans = some key then 1 else 0 := by
  induction spans with
  | nil => simp [seekSpan, (hitsSpans_reads (K := Int) point).tally_nil]
  | cons span rest ih =>
    rw [(hitsSpans_reads point).tally_cons] at unique ⊢
    obtain ⟨le, count⟩ := ih (by omega)
    by_cases inside : span.valid.contains point
    · simp only [inside, ite_true] at unique
      have empty : (rest.filter (atKey point key)).length = 0 := by omega
      have selected : atKey point key span = decide (span.key = key) := by simp [atKey, inside]
      by_cases same : span.key = key <;>
        simp [selected, inside, same, seekSpan, empty] <;> omega
    · have skipped : atKey point key span = false := by simp [atKey, inside]
      simpa [List.filter_cons, skipped, inside, seekSpan] using And.intro le count

/-- Net both complementary sets of writing events, including retractions
whose before-images came from the other set. -/
def signedCount (events : List (Event Int)) (owns : Event Int → Bool)
    (systemAt : Nat) (validAt key : Int) : Int :=
  let signs := RTDB.Read.Sections.Posting.outputSigns (edits systemAt) owns
    (fun span => if atKey validAt key span then 1 else 0) [] events
  RTDB.Read.Sections.Posting.weight Prod.snd (signs.filter Prod.fst) +
    RTDB.Read.Sections.Posting.weight Prod.snd (signs.filter (fun x => !x.1))

theorem signed_count_exact (events : List (Event Int)) (owns : Event Int → Bool)
    (systemAt : Nat) (validAt key : Int)
    (ordered : ∀ event ∈ events, event.valid.lower ≤ event.valid.upper) :
    signedCount events owns systemAt validAt key =
      if tableAt events systemAt validAt = some key then 1 else 0 := by
  have unique := replay_keeps_one events systemAt validAt []
    (by simp [(hitsSpans_reads (K := Int) validAt).tally_nil]) ordered
  have net := RTDB.Read.Sections.Posting.output_candidates (edits systemAt) owns
    (atKey validAt key) events
  unfold signedCount
  refine net.trans ?_
  rw [(surviving_count validAt key _ unique).2, replay_refines_table]
  split <;> rfl

theorem signed_indexed_mem (ids : List Nat) (capture : Nat → List (Event Int))
    (systemAt : Nat) (validAt : Int) (within : Int → Bool) (permit : Nat → Int → Bool)
    (cursor : Option Hit) (row : Hit) (owns : Event Int → Bool)
    (ordered : ∀ event ∈ capture row.2, event.valid.lower ≤ event.valid.upper) :
    row ∈ indexedRows ids capture systemAt validAt within permit cursor ↔
      ((row.2 ∈ ids ∧ 0 < signedCount (capture row.2) owns systemAt validAt row.1) ∧
        (within row.1 = true ∧ permit row.2 row.1 = true)) ∧
        cursor.all (fun last => !hitOrder.le row last) = true := by
  rw [indexed_mem, signed_count_exact (capture row.2) owns systemAt validAt row.1 ordered]
  by_cases found : tableAt (capture row.2) systemAt validAt = some row.1 <;> simp [found]

theorem stock_rows (stock : Int64) (within : Int → Bool) (permit : Nat → Int → Bool) :
    indexedRows [0] (fun _ => [⟨0, ⟨0, 1⟩, .put stock.toInt⟩]) 0 0 within permit none =
      if within stock.toInt && permit 0 stock.toInt then [(stock.toInt, 0)] else [] := by
  rw [indexed_eq_scan]
  have post : postings [0] (fun _ => tableAt [⟨0, ⟨0, 1⟩, .put stock.toInt⟩] 0 0) = [(stock.toInt, 0)] := by
    have hruns : distinctRuns none [0] = [0] := by decide
    simp [postings, nominations, hruns, tableAt, step, Interval.contains]
  simp only [scanRows, post]
  cases h : within stock.toInt <;> cases p : permit 0 stock.toInt <;>
    simp [resume, admitted, h, p]

/-- Project the same input log for both the IID inventory and per-IID replay.
Erases are retained even when their system stamp is beyond the requested point. -/
def eventsFor (log : List (Nat × Event Int)) (id : Nat) : List (Event Int) :=
  log.filterMap fun entry => if entry.1 = id then some entry.2 else none

theorem captured_empty (log : List (Nat × Event Int)) (systemAt : Nat) (validAt : Int)
    (within : Int → Bool) (permit : Nat → Int → Bool) :
    indexedRows (log.map Prod.fst) (eventsFor log) systemAt validAt within permit none = [] ↔
      ∀ id value, tableAt (eventsFor log id) systemAt validAt = some value →
        within value = true → permit id value = false := by
  rw [indexed_empty]
  constructor
  · intro empty id value found inside
    have present : id ∈ log.map Prod.fst := by
      apply Classical.byContradiction
      intro absent
      have missing : eventsFor log id = [] := by
        apply List.filterMap_eq_nil_iff.mpr
        intro entry member
        have different : entry.1 ≠ id := fun eq => absent (List.mem_map.mpr ⟨entry, member, eq⟩)
        simp [different]
      simp [missing, tableAt] at found
    cases allowed : permit id value with
    | false => rfl
    | true => exact empty id present value found inside allowed
  · intro excluded id _ value found inside allowed
    simp [excluded id value found inside] at allowed

/-- Inserting a tied IID and moving the first row forward between requests
would introduce a phantom and repeat a delivered IID on a moving head. -/
theorem tied_page_update :
    let put := fun atTime value => (⟨atTime, ⟨0, 1⟩, .put value⟩ : Event Int)
    let log := [(3, put 1 10), (1, put 1 10), (1, put 2 12), (2, put 2 10)]
    let rows := fun t => indexedRows (log.map Prod.fst) (eventsFor log) t 0
      (fun v => decide (10 ≤ v ∧ v < 13)) (fun _ _ => true)
    observation (rows 1 none) 1 = ([(10, 1)], true) ∧
      rows 1 (some (10, 1)) = [(10, 3)] ∧
      rows 2 (some (10, 1)) = [(10, 2), (10, 3), (12, 1)] := by decide_cbv

theorem denial_and_exclusive_stop :
    let capture := fun id => [(⟨1, ⟨0, 1⟩, .put (Int.ofNat id)⟩ : Event Int)]
    let query := indexedRows [11, 10, 10, 9] capture 1 0 (fun v => decide (10 ≤ v ∧ v < 11))
    observation (query (fun id _ => decide (id ≠ 10)) none) 1 = ([], false) ∧
      query (fun _ _ => true) none = [(10, 10)] ∧
      indexedRows [11, 9] capture 1 0 (fun v => decide (v = 10)) (fun _ _ => true) none = [] :=
  by decide_cbv

def keysAtBuckets (buckets : Span K → List Bucket) (point : Nat) (spans : List (Span K)) : List K :=
  spans.flatMap fun span => List.replicate (hits point (buckets span)) span.key

private theorem keysAtBuckets_refines_spans (buckets : Span K → List Bucket)
    (point : Nat) (validAt : Int) (spans : List (Span K))
    (exact : ∀ span ∈ spans, hits point (buckets span) =
      if span.valid.contains validAt then 1 else 0) :
    let keys := keysAtBuckets buckets point spans
    keys.head? = seekSpan validAt spans ∧ keys.length = hitsSpans validAt spans := by
  induction spans with
  | nil => simp [keysAtBuckets, seekSpan, (hitsSpans_reads (K := K) validAt).tally_nil]
  | cons span rest ih =>
    have head := exact span (by simp)
    obtain ⟨restHead, restLength⟩ := ih (fun row member => exact row (by simp [member]))
    change (List.replicate (hits point (buckets span)) span.key ++
      keysAtBuckets buckets point rest).head? = seekSpan validAt (span :: rest) ∧
      (List.replicate (hits point (buckets span)) span.key ++
        keysAtBuckets buckets point rest).length = hitsSpans validAt (span :: rest)
    by_cases contains : span.valid.contains validAt <;>
      simp [(hitsSpans_reads (K := K) validAt).tally_cons, seekSpan, head, contains, restHead, restLength, Nat.add_comm]

/-- Exact tiling and temporal projection give one matching indexed tuple per
visible IID, with the same point value as the original captured events. -/
theorem bucket_postings_refine_table (buckets : Span K → List Bucket)
    (events : List (Event K)) (systemAt : Nat) (validAt : Int) (point : Nat)
    (ordered : ∀ event ∈ events, event.valid.lower ≤ event.valid.upper)
    (exact : ∀ span ∈ events.foldl (edits systemAt) [], hits point (buckets span) =
      if span.valid.contains validAt then 1 else 0) :
    let keys := keysAtBuckets buckets point (events.foldl (edits systemAt) [])
    keys.head? = tableAt events systemAt validAt ∧ keys.length ≤ 1 := by
  obtain ⟨value, count⟩ := keysAtBuckets_refines_spans buckets point validAt _ exact
  exact ⟨value.trans (replay_refines_table events systemAt validAt),
    count ▸ replay_keeps_one events systemAt validAt [] (by simp [(hitsSpans_reads (K := K) validAt).tally_nil]) ordered⟩

def weight {A : Type} (rows : A → Nat) : List A → Nat
  | [] => 0
  | block :: blocks => rows block + weight rows blocks

theorem sublist_weight_le {A : Type} (rows : A → Nat) {actual expected : List A}
    (identity : actual.Sublist expected) :
    weight rows actual ≤ weight rows expected := by
  induction identity with
  | slnil => simp [weight]
  | cons block _ ih => simp only [weight]; omega
  | cons_cons block _ ih => simp only [weight]; omega

/-- A count closes coverage after the input loader establishes ordered inclusion
and every omitted block would account for a positive number of events. -/
theorem count_completes_ordered_inclusion {A : Type} (rows : A → Nat)
    {actual expected : List A} (identity : actual.Sublist expected)
    (nonempty : ∀ block ∈ expected, 0 < rows block)
    (count : weight rows actual = weight rows expected) :
    actual = expected := by
  induction identity with
  | slnil => rfl
  | cons block sub _ =>
    have hl := sublist_weight_le rows sub
    have ht := nonempty block (by simp)
    simp only [weight] at count
    omega
  | cons_cons block _ ih =>
    apply congrArg (List.cons block)
    apply ih
    · exact fun tailBlock h => nonempty tailBlock (by simp [h])
    · simp only [weight] at count
      omega

theorem count_alone_loses_a_retraction :
    let put : Event Nat := ⟨1, ⟨0, 1⟩, .put 1⟩
    let del : Event Nat := ⟨2, ⟨0, 1⟩, .delete⟩
    [put, put].length = [put, del].length ∧
      tableAt [put, put] 2 0 ≠ tableAt [put, del] 2 0 := by
  decide

/-- Replay can exclude every event strictly before the latest erase. Events
at the erase's system time keep their original operation order. -/
theorem scrubbed_replay_preserves_points (front sameRevision tail : List (Event K))
    (cut : Nat) (valid : Interval) (systemAt : Nat) (validAt : Int)
    (earlier : ∀ event ∈ front, event.system < cut)
    (same : ∀ event ∈ sameRevision, event.system = cut)
    (later : ∀ event ∈ tail, cut ≤ event.system) :
    let events := (front ++ sameRevision) ++ ⟨cut, valid, .erase⟩ :: tail
    tableAt (events.filter (fun event => decide (cut ≤ event.system))) systemAt validAt =
      tableAt events systemAt validAt := by
  have oldEmpty : front.filter (fun event => decide (cut ≤ event.system)) = [] := by
    induction front with
    | nil => rfl
    | cons event rest ih =>
      have old := Nat.not_le_of_gt (earlier event (by simp))
      simp [old, ih (fun row hr => earlier row (by simp [hr]))]
  have tailKept : tail.filter (fun event => decide (cut ≤ event.system)) = tail := by
    induction tail with
    | nil => rfl
    | cons event rest ih =>
      simp [later event (by simp), ih (fun row hr => later row (by simp [hr]))]
  have sameKept : sameRevision.filter (fun event => decide (cut ≤ event.system)) = sameRevision := by
    induction sameRevision with
    | nil => rfl
    | cons event rest ih =>
      simp [same event (by simp), ih (fun row hr => same row (by simp [hr]))]
  simp [List.filter_append, oldEmpty, sameKept, tailKept, -List.append_assoc, erase_cuts_history]

structure AdoptedInput (File : Type) where
  block : Nat
  file : File
  bytes : Nat
  current : Bool

def coverPrimary {File : Type} (through : Nat) (input : AdoptedInput File) : AdoptedInput File :=
  if input.block ≤ through then { input with current := false } else input

def exactInputs {File : Type} (after through : Nat) (catalog : List (AdoptedInput File)) :
    List (Nat × File × Nat) :=
  (catalog.filter fun input => decide (after < input.block ∧ input.block ≤ through)).map
    fun input => (input.block, input.file, input.bytes)

/-- Primary compaction changes current scan eligibility while preserving
every adopted source identity, byte length and position for exact replay. -/
theorem compact_primary_preserves_index_inputs {File : Type} (after through compacted : Nat)
    (catalog : List (AdoptedInput File)) :
    exactInputs after through (catalog.map (coverPrimary compacted)) =
      exactInputs after through catalog := by
  induction catalog with
  | nil => rfl
  | cons input catalog ih =>
    have tail := ih
    simp [exactInputs] at tail
    simp only [exactInputs, List.map_cons, List.filter_cons]
    by_cases covered : input.block ≤ compacted <;>
      by_cases inside : after < input.block ∧ input.block ≤ through <;>
      simp [coverPrimary, covered, inside, tail]

#print axioms nominations_perm

end RTDB.Recovery.OrderedIndex
