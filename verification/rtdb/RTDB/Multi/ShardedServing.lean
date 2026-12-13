import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §4 (V5; the view-cache and change-feed shells): the serving layer opens a read across shards only at one
complete version, and its feed emits each owned version once.

(a) At one shard (`DatabaseHandle::shard_reads` is `None`) `Attachment::admit_query` is today's `admit_read` and
`FeedPort::changes` today's `change_page`; `admit_sharded` is the only other way a read is admitted. Shell-only:
`shells/sharded-serving.json` and `shells/view-cache.json`.
(b) Every part of a read across shards reads at its own last batch at or below one version `v_r`, the version
`ShardReads::fresh` answered (`select`), and the read's cut is `v_r` (`cuts_at`): a part's cut is never above `v_r`
(`a_part_reads_at_or_below_the_version`) and no batch of the part lies between its cut and `v_r`
(`no_batch_between_the_cut_and_the_version`). `fresh_across` answers only once every touched shard is complete through
`v_r` (V5, `RTDB.Multi.FreshRead` (c), `RTDB.Multi.Completeness`): the head the shard published then holds every frame
of its stream at or below `v_r`, and possibly later ones, so the part reads the stream's last frame at or below `v_r`
whatever later frames the head holds (`the_part_is_the_stream_s_at_the_version`), and no frame landing later, all above
`v_r`, changes it (`a_later_frame_above_the_version_changes_no_part`). The read's system time is the latest part time,
taken at `v_r` where a follower can prove every touched shard complete through it (`provable_through`), else at the
provable version (`the_read_s_time_is_the_latest_part_time`, `at_a_provable_version_the_time_is_taken_at_the_version`).
(c) Every part passes the read law's erasure check at its own cut over the tables its catalog holds before its rows are
served: `AdmittedRead::open` opens each part through `read::open`, which runs `check_erasure_pending` first
(`every_part_is_checked_at_its_own_cut`).
(d) `statement_shards` routes a superset of the shards owning any row a statement can read: each scan's keys are
`Unbounded` or name every place a row it reads lies at (`TableKeys::for_scan`; proved here for point access,
`point_keys_are_sound`, a premise for the other access paths), the places are unioned across scans (`ScanKeys::places`,
`None` where any is unbounded), and `Placement::read_shards` maps them to their owners, an unbounded read to home and
every shard holding a range (`a_statement_s_shards_hold_every_row_it_reads`). A statement that is not a query goes to
`ShardReads::every_shard`, which since 9218f27e40 is home and every shard the placement map gives a range, never the
writers running here (`everyShard`), so it holds every place's owner (`every_owner_is_in_every_shard`); the former
premise that every shard holding a range runs a reader here is now a theorem of that set
(`a_ranged_shard_is_in_every_shard`).
(e) The merged feed (`merged_change_page`) emits each version at most once, ascending, above the cursor `after` and at
or below its own cursor `through` (`a_page_emits_each_version_once`); a stream contributes a version only above its
`born` (`a_stream_contributes_only_above_its_birth`); each `(table, iid)` of a version is emitted by one part only, the
first holding it, with every write of that part to it, so a batch writing an iid twice keeps both rows
(`each_key_of_a_version_comes_from_one_part`); and a cursor resumes with no version skipped or repeated, over the same
streams (`a_cursor_resumes_with_no_version_skipped_or_repeated`) and across a split or a merge, which keeps every owned
version owned (`a_split_or_merge_keeps_every_owned_version`, `a_cursor_resumes_across_a_split_or_a_merge`).
(f) A read over every placed owner (9218f27e40, b65f75c04e): `ShardReads::fresh` over `every_shard` refuses
`SHARD_INCOMPLETE` (Busy) where a placed owner has no reader here, never answering short of it
(`a_read_over_a_placed_owner_without_a_reader_is_refused`), and answers only where every one has a reader
(`a_read_over_every_shard_answers_only_over_served_owners`); the merged feed's progress is that read, so a stopped owner
holds it back and no page passes versions that shard may still write (`a_stopped_owner_holds_back_the_feed_s_progress`,
`the_feed_s_progress_is_over_every_placed_owner`); `provable_through` is 0 over a set holding a shard no writer serves
(`nothing_is_provable_through_an_unserved_shard`, `nothing_is_provable_over_every_shard_past_a_stopped_owner`) and
otherwise at or below every shard's `applied` (`the_provable_version_is_at_most_every_served_shard_s_applied`).

Scope and premises. (b) takes `fresh_across`'s answer as a version every touched shard is complete through; since
4f0917ba74 that is `RTDB.Multi.MarkerBasis.every_touched_shard_is_complete_through_the_answer` (the answer lies at or
below the version every touched shard was awaited complete through). `statement_shards`' placement (the captured head's)
and `every_shard`'s (the runtime's) are taken as the same map. The ascending feed is modelled; the descending order
reverses the same groups. `merge_by_version`'s heap is modelled by its result: the owned versions of the window in
ascending order, each once (its unit tests). A part's rows of a version are its batch's writes in order, as
`(key, payload)` with the key a `(table, iid)`. `TableKeys::for_scan`'s other access paths (`_id` and locality
predicates) are taken as sound, as point access is proved here.

Production correspondence (`shells/sharded-serving.json`):
- `rust/crates/session/src/serving/multi.rs`: `Attachment::{admit_query, admit_sharded}`.
- `rust/crates/database/src/serving.rs`: `HostedDatabase::{changes, merged_changes}`.
- `rust/crates/database/src/sharded_read.rs`: `select`, `cuts_at`, `ShardCuts::admitted`.
- `rust/crates/fold-persisted/src/read/capture.rs`: `AdmittedRead::open`; `rust/crates/fold-persisted/src/read.rs`:
  `open`.
- `rust/crates/session/src/cut.rs`: `statement_shards`; `rust/crates/database/src/placement.rs`:
  `Placement::read_shards`; `rust/crates/plan/src/access.rs`: `TableKeys::for_scan` (point access), `ScanKeys::places`.
- `rust/crates/database/src/feeds/merged.rs`: `owned_window`, `merged_change_page`.
- `rust/crates/shard/src/owner/reads/fresh.rs`: `ShardReads::{every_shard, fresh, provable_through}`, `not_running`
  (rules `a read or feed covers every owner shard of the ranges it touches`, `a follower proves nothing through a shard
  no writer serves`, and, on `merged_changes`, `the merged feed's progress is bounded by every placed owner's provable
  version`; their mutants are `Controls.everyRunning`, `Controls.provableUnguarded` and the feed over the running
  readers' keys). Tests `a_stopped_owner_holds_back_the_feed_s_progress` and
  `an_unbounded_read_at_two_shards_reads_every_shard_at_one_version` (`writer/src/pipeline/tests/seated.rs`).
-/

namespace RTDB.Multi.ShardedServing

/-! ## (b) Every part at its own last batch at or below `v_r` -/

/-- Whether a batch at version `b` lies at or below `v`. -/
def atOrBelow (v b : Nat) : Bool := decide (b ≤ v)

/-- `cuts_at`: a part's cut, the last of its batches at or below `v` (`0`, the empty database, where none is). -/
def cutAt (batches : List Nat) (v : Nat) : Nat := (batches.filter (atOrBelow v)).foldl max 0

theorem foldl_max_le : ∀ (l : List Nat) (acc v : Nat), acc ≤ v → (∀ x ∈ l, x ≤ v) → l.foldl max acc ≤ v
  | [], _, _, h, _ => h
  | x :: rest, acc, v, h, bounded => by
    rw [List.foldl_cons]
    exact foldl_max_le rest (max acc x) v (Nat.max_le.mpr ⟨h, bounded x List.mem_cons_self⟩)
      (fun y hy => bounded y (List.mem_cons.mpr (Or.inr hy)))

theorem le_foldl_max : ∀ (l : List Nat) (acc : Nat), acc ≤ l.foldl max acc ∧ ∀ x ∈ l, x ≤ l.foldl max acc
  | [], acc => ⟨Nat.le_refl _, fun x hx => by simp at hx⟩
  | x :: rest, acc => by
    rw [List.foldl_cons]
    have ih := le_foldl_max rest (max acc x)
    refine ⟨Nat.le_trans (Nat.le_max_left acc x) ih.1, fun y hy => ?_⟩
    rcases List.mem_cons.mp hy with same | later
    · rw [same]
      exact Nat.le_trans (Nat.le_max_right acc x) ih.1
    · exact ih.2 y later

theorem foldl_max_mem : ∀ (l : List Nat) (acc : Nat), l.foldl max acc = acc ∨ l.foldl max acc ∈ l
  | [], acc => Or.inl rfl
  | x :: rest, acc => by
    rw [List.foldl_cons]
    rcases foldl_max_mem rest (max acc x) with same | inRest
    · rw [same]
      by_cases le : acc ≤ x
      · rw [Nat.max_eq_right le]
        exact Or.inr List.mem_cons_self
      · exact Or.inl (Nat.max_eq_left (Nat.le_of_lt (Nat.lt_of_not_le le)))
    · exact Or.inr (List.mem_cons.mpr (Or.inr inRest))

/-- (b) A part never reads above the read's version. -/
theorem a_part_reads_at_or_below_the_version (batches : List Nat) (v : Nat) : cutAt batches v ≤ v :=
  foldl_max_le _ 0 v (Nat.zero_le v) (fun x hx => of_decide_eq_true (List.mem_filter.mp hx).2)

/-- (b) No batch of the part lies between its cut and the read's version. -/
theorem no_batch_between_the_cut_and_the_version {batches : List Nat} {v b : Nat} (held : b ∈ batches)
    (below : b ≤ v) : b ≤ cutAt batches v :=
  (le_foldl_max _ 0).2 b (List.mem_filter.mpr ⟨held, decide_eq_true below⟩)

theorem cutAt_le_of_sub {s t : List Nat} {v : Nat} (sub : ∀ b, b ≤ v → b ∈ s → b ∈ t) :
    cutAt s v ≤ cutAt t v := by
  rcases foldl_max_mem (s.filter (atOrBelow v)) 0 with zero | member
  · show (s.filter (atOrBelow v)).foldl max 0 ≤ cutAt t v
    rw [zero]
    exact Nat.zero_le _
  · have found := List.mem_filter.mp member
    have below : (s.filter (atOrBelow v)).foldl max 0 ≤ v := of_decide_eq_true found.2
    exact no_batch_between_the_cut_and_the_version (sub _ below found.1) below

theorem cutAt_eq_of_same_below {s t : List Nat} {v : Nat} (same : ∀ b, b ≤ v → (b ∈ s ↔ b ∈ t)) :
    cutAt s v = cutAt t v :=
  Nat.le_antisymm (cutAt_le_of_sub (fun b hb m => (same b hb).mp m))
    (cutAt_le_of_sub (fun b hb m => (same b hb).mpr m))

/-- (b) The head a shard published once it was complete through `v` and had applied its stream through `h ≥ v` holds
exactly the stream's frames at or below `h`: the part reads the stream's last frame at or below `v`, whatever later
frames the head holds. -/
theorem the_part_is_the_stream_s_at_the_version (stream : List Nat) {v h : Nat} (le : v ≤ h) :
    cutAt (stream.filter (atOrBelow h)) v = cutAt stream v :=
  cutAt_eq_of_same_below (fun b below => by
    constructor
    · intro m
      exact (List.mem_filter.mp m).1
    · intro m
      exact List.mem_filter.mpr ⟨m, decide_eq_true (Nat.le_trans below le)⟩)

/-- (b) V5: once a shard is complete through `v`, every frame landing later is above `v` and changes no part. -/
theorem a_later_frame_above_the_version_changes_no_part (stream later : List Nat) {v : Nat}
    (above : ∀ b ∈ later, v < b) : cutAt (stream ++ later) v = cutAt stream v :=
  cutAt_eq_of_same_below (fun b below => by
    constructor
    · intro m
      rcases List.mem_append.mp m with old | new
      · exact old
      · exact absurd below (Nat.not_le_of_lt (above b new))
    · intro m
      exact List.mem_append.mpr (Or.inl m))

/-- A part: its batches' versions and the system time of each. -/
structure Part where
  batches : List Nat
  time : Nat → Nat

/-- A part's system time at its last batch at or below `upto`. -/
def partTime (p : Part) (upto : Nat) : Nat := p.time (cutAt p.batches upto)

/-- `cuts_at`'s system time: the latest part time at `v`, or at `provable` where `v` is above it. -/
def readTime (parts : List Part) (v provable : Nat) : Nat :=
  (parts.map (fun p => partTime p (min v provable))).foldl max 0

/-- (b) No part reads at a system time later than the read's. -/
theorem the_read_s_time_is_the_latest_part_time (parts : List Part) (v provable : Nat) :
    ∀ p ∈ parts, partTime p (min v provable) ≤ readTime parts v provable := fun p hp =>
  (le_foldl_max _ 0).2 _ (List.mem_map.mpr ⟨p, hp, rfl⟩)

/-- (b) Where every touched shard is provably complete through `v`, the read's time is the latest part time at `v`. -/
theorem at_a_provable_version_the_time_is_taken_at_the_version (parts : List Part) {v provable : Nat}
    (provably : v ≤ provable) : readTime parts v provable = (parts.map (fun p => partTime p v)).foldl max 0 := by
  unfold readTime
  rw [Nat.min_eq_left provably]

/-! ## (c) Every part passes the erasure check at its own cut -/

/-- A part's cut, the tables its catalog holds, and the erases `(table, version)` of the lineage's ledger that its
head's masks do not hold while a file or the live index may still hold the erased rows. -/
structure ErasePart where
  cut : Nat
  holds : List Nat
  unmasked : List (Nat × Nat)
  deriving DecidableEq

/-- Whether an erase is of `table` and after `cut`. -/
def erasedSince (cut table : Nat) (e : Nat × Nat) : Bool := decide (e.1 = table) && decide (cut < e.2)

/-- `check_erasure_pending(head, cut, tables)`: refused where a table of `tables` has an unmasked erase after `cut`. -/
def passes (p : ErasePart) (tables : List Nat) : Bool :=
  tables.all (fun t => p.unmasked.all (fun e => !erasedSince p.cut t e))

/-- The tables of `tables` a part's catalog holds (`part.contains_table`). -/
def heldBy (p : ErasePart) (tables : List Nat) : List Nat := tables.filter (fun t => decide (t ∈ p.holds))

/-- `AdmittedRead::open` across shards: every part opens the tables it holds through `read::open`. -/
def openAll (parts : List ErasePart) (tables : List Nat) : Bool := parts.all (fun p => passes p (heldBy p tables))

/-- (c) A read across shards that opens serves no part's rows of a table erased after that part's cut by an erase its
masks do not hold. -/
theorem every_part_is_checked_at_its_own_cut {parts : List ErasePart} {tables : List Nat}
    (opened : openAll parts tables = true) :
    ∀ p ∈ parts, ∀ t ∈ tables, t ∈ p.holds → ∀ e ∈ p.unmasked, e.1 = t → e.2 ≤ p.cut := by
  intro p hp t ht holds e he same
  have one : passes p (heldBy p tables) = true := List.all_eq_true.mp opened p hp
  unfold passes at one
  have inHeld : t ∈ heldBy p tables := List.mem_filter.mpr ⟨ht, decide_eq_true holds⟩
  have perTable : p.unmasked.all (fun e => !erasedSince p.cut t e) = true := List.all_eq_true.mp one t inHeld
  have perErase : (!erasedSince p.cut t e) = true := List.all_eq_true.mp perTable e he
  rcases Nat.lt_or_ge p.cut e.2 with lt | ge
  · simp [erasedSince, same, lt] at perErase
  · exact ge

/-! ## (d) Routing holds every row a statement reads -/

/-- A row's place: `Home` for a table placed at home, the iid's prefix for a table placed by a column. -/
inductive RowPlace where
  | home
  | slot (p : Nat)
  deriving DecidableEq

/-- The place of the row `iid` of a table, `pre` the iid's place prefix (`[a, b, c, d]`). -/
def rowPlace (pre : Nat → Nat) (placed : Bool) (iid : Nat) : RowPlace :=
  if placed then .slot (pre iid) else .home

/-- `TableKeys`: unbounded, or the places a scan's rows lie at. -/
inductive ScanPlaces where
  | unbounded
  | places (ps : List RowPlace)

/-- `TableKeys::for_scan` on a scan whose access names its points. -/
def pointKeys (pre : Nat → Nat) (placed : Bool) (iids : List Nat) : ScanPlaces :=
  if placed then .places (iids.map (fun i => .slot (pre i))) else .places [.home]

/-- A scan's keys are sound for the rows `reads` it may read: unbounded, or naming every such row's place. -/
def Sound (pre : Nat → Nat) (placed : Bool) (reads : Nat → Prop) : ScanPlaces → Prop
  | .unbounded => True
  | .places ps => ∀ i, reads i → rowPlace pre placed i ∈ ps

/-- (d) Point access names the place of every row it reads: its iid prefix, or `Home` for a table placed at home. -/
theorem point_keys_are_sound (pre : Nat → Nat) (placed : Bool) (iids : List Nat) :
    Sound pre placed (fun i => i ∈ iids) (pointKeys pre placed iids) := by
  by_cases p : placed = true
  · have keys : pointKeys pre placed iids = .places (iids.map (fun i => .slot (pre i))) := by
      unfold pointKeys
      rw [ite_eq_left p]
    rw [keys]
    show ∀ i, i ∈ iids → rowPlace pre placed i ∈ iids.map (fun i => RowPlace.slot (pre i))
    intro i hi
    have current : rowPlace pre placed i = .slot (pre i) := by
      unfold rowPlace
      rw [ite_eq_left p]
    rw [current]
    exact List.mem_map.mpr ⟨i, hi, rfl⟩
  · have keys : pointKeys pre placed iids = .places [.home] := by
      unfold pointKeys
      rw [ite_eq_right p]
    rw [keys]
    show ∀ i, i ∈ iids → rowPlace pre placed i ∈ [RowPlace.home]
    intro i hi
    have current : rowPlace pre placed i = .home := by
      unfold rowPlace
      rw [ite_eq_right p]
    rw [current]
    exact List.mem_cons_self

/-- `ScanKeys::places`: `none` where any scan's keys are unbounded, else every place they name. -/
def unionPlaces : List ScanPlaces → Option (List RowPlace)
  | [] => some []
  | .unbounded :: _ => none
  | .places ps :: rest => (unionPlaces rest).map (fun more => ps ++ more)

theorem union_holds_each : ∀ (ks : List ScanPlaces) (ps qs : List RowPlace), unionPlaces ks = some ps →
    ScanPlaces.places qs ∈ ks → ∀ q ∈ qs, q ∈ ps
  | [], _, _, _, m, _, _ => by simp at m
  | .unbounded :: rest, ps, qs, h, m, q, hq => by simp [unionPlaces] at h
  | .places rs :: rest, ps, qs, h, m, q, hq => by
    cases tail : unionPlaces rest with
    | none =>
      simp [unionPlaces, tail] at h
    | some more =>
      have eq : rs ++ more = ps := by simpa [unionPlaces, tail] using h
      rw [← eq]
      rcases List.mem_cons.mp m with same | later
      · have rq : rs = qs := by
          injection same with e
          exact e.symm
        rw [rq]
        exact List.mem_append.mpr (Or.inl hq)
      · exact List.mem_append.mpr (Or.inr (union_holds_each rest more qs tail later q hq))

theorem union_of_unbounded : ∀ (ks : List ScanPlaces), ScanPlaces.unbounded ∈ ks → unionPlaces ks = none
  | [], m => by simp at m
  | .unbounded :: _, _ => rfl
  | .places rs :: rest, m => by
    rcases List.mem_cons.mp m with same | later
    · exact absurd same (by intro h; cases h)
    · simp [unionPlaces, union_of_unbounded rest later]

/-- `Placement::read_shards`, shards as numbers with home `0`: an unbounded read touches home and every shard holding a
range, a read naming no place home alone, and a bounded read each named place's owner. -/
def readShards (owner : RowPlace → Nat) (ranged : List Nat) : Option (List RowPlace) → List Nat
  | none => 0 :: ranged
  | some [] => [0]
  | some (p :: ps) => (p :: ps).map owner

/-- One scan of a query: whether its table is placed by a column, and its keys. -/
structure ScanOf where
  placed : Bool
  keys : ScanPlaces

/-- The shards a query's scans route to. -/
def queryShards (owner : RowPlace → Nat) (ranged : List Nat) (scans : List ScanOf) : List Nat :=
  readShards owner ranged (unionPlaces (scans.map ScanOf.keys))

/-- `statement_shards`: each query's shards are accumulated, a statement that is not a query (`none`) returns `every`
(the caller's `ShardReads::every_shard`) at once, and an empty set is home. -/
def statementShards (owner : RowPlace → Nat) (ranged every : List Nat) :
    List (Option (List ScanOf)) → List Nat → List Nat
  | [], acc => match acc with
    | [] => [0]
    | shards => shards
  | none :: _, _ => every
  | some scans :: rest, acc => statementShards owner ranged every rest (acc ++ queryShards owner ranged scans)

/-- `ShardReads::every_shard` (9218f27e40): home and every shard the placement map gives a range, from placement and
never from the writers running here. -/
def everyShard (ranged : List Nat) : List Nat := 0 :: ranged

/-- The placement map's premise: every place's owner is home or a shard holding a range. -/
structure Wellplaced (owner : RowPlace → Nat) (ranged : List Nat) : Prop where
  owned : ∀ p, owner p = 0 ∨ owner p ∈ ranged

theorem home_is_in_every_shard (ranged : List Nat) : 0 ∈ everyShard ranged := by
  show 0 ∈ 0 :: ranged
  exact List.mem_cons_self

/-- The former premise `Wellplaced.rangedRun`, now a theorem: every shard holding a range is in `every_shard`, whatever
runs here. -/
theorem a_ranged_shard_is_in_every_shard {ranged : List Nat} {s : Nat} (inRange : s ∈ ranged) :
    s ∈ everyShard ranged := by
  show s ∈ 0 :: ranged
  exact List.mem_cons.mpr (Or.inr inRange)

/-- Every place's owner is in `every_shard`. -/
theorem every_owner_is_in_every_shard {owner : RowPlace → Nat} {ranged : List Nat} (placed : Wellplaced owner ranged)
    (p : RowPlace) : owner p ∈ everyShard ranged := by
  rcases placed.owned p with home | inRange
  · rw [home]
    exact home_is_in_every_shard ranged
  · exact a_ranged_shard_is_in_every_shard inRange

theorem a_query_s_shards_hold_its_rows {owner : RowPlace → Nat} {ranged : List Nat} {pre : Nat → Nat}
    {scans : List ScanOf} {reads : ScanOf → Nat → Prop}
    (owned : ∀ p, owner p = 0 ∨ owner p ∈ ranged)
    (sound : ∀ scan ∈ scans, Sound pre scan.placed (reads scan) scan.keys)
    {scan : ScanOf} (hs : scan ∈ scans) {i : Nat} (hi : reads scan i) :
    owner (rowPlace pre scan.placed i) ∈ queryShards owner ranged scans := by
  unfold queryShards
  cases u : unionPlaces (scans.map ScanOf.keys) with
  | none =>
    show owner (rowPlace pre scan.placed i) ∈ 0 :: ranged
    rcases owned (rowPlace pre scan.placed i) with home | inRange
    · rw [home]
      exact List.mem_cons_self
    · exact List.mem_cons.mpr (Or.inr inRange)
  | some ps =>
    have keyIn : scan.keys ∈ scans.map ScanOf.keys := List.mem_map.mpr ⟨scan, hs, rfl⟩
    have placeIn : rowPlace pre scan.placed i ∈ ps := by
      have soundHere := sound scan hs
      cases k : scan.keys with
      | unbounded =>
        rw [k] at keyIn
        rw [union_of_unbounded _ keyIn] at u
        cases u
      | places qs =>
        rw [k] at keyIn soundHere
        exact union_holds_each _ ps qs u keyIn _ (soundHere i hi)
    cases ps with
    | nil => simp at placeIn
    | cons p rest =>
      show owner (rowPlace pre scan.placed i) ∈ (p :: rest).map owner
      exact List.mem_map.mpr ⟨_, placeIn, rfl⟩

theorem an_owner_stays_routed {owner : RowPlace → Nat} {ranged : List Nat} (placed : Wellplaced owner ranged)
    {x : RowPlace} :
    ∀ (stmts : List (Option (List ScanOf))) (acc : List Nat), owner x ∈ acc →
      owner x ∈ statementShards owner ranged (everyShard ranged) stmts acc
  | [], acc, hx => by
    cases acc with
    | nil => simp at hx
    | cons a l => exact hx
  | none :: _, _, _ => by
    show owner x ∈ everyShard ranged
    exact every_owner_is_in_every_shard placed x
  | some scans :: rest, acc, hx =>
    an_owner_stays_routed placed rest (acc ++ queryShards owner ranged scans) (List.mem_append.mpr (Or.inl hx))

/-- (d) `statement_shards`, given `every_shard`, holds the owner of every row any of its queries reads, and every
shard holding a range for a statement that is not a query. -/
theorem a_statement_s_shards_hold_every_row_it_reads {owner : RowPlace → Nat} {ranged : List Nat}
    {pre : Nat → Nat} {reads : ScanOf → Nat → Prop} (placed : Wellplaced owner ranged) :
    ∀ (stmts : List (Option (List ScanOf))) (acc : List Nat),
      (∀ scans, some scans ∈ stmts → ∀ scan ∈ scans, Sound pre scan.placed (reads scan) scan.keys) →
      ∀ scans, some scans ∈ stmts → ∀ scan ∈ scans, ∀ i, reads scan i →
        owner (rowPlace pre scan.placed i) ∈ statementShards owner ranged (everyShard ranged) stmts acc
  | [], _, _, scans, m, _, _, _, _ => by simp at m
  | none :: rest, acc, _, scans, m, scan, hs, i, hi => by
    show owner (rowPlace pre scan.placed i) ∈ everyShard ranged
    exact every_owner_is_in_every_shard placed _
  | some current :: rest, acc, sound, scans, m, scan, hs, i, hi => by
    show owner (rowPlace pre scan.placed i) ∈
      statementShards owner ranged (everyShard ranged) rest (acc ++ queryShards owner ranged current)
    rcases List.mem_cons.mp m with same | later
    · have eq : current = scans := by
        injection same with e
        exact e.symm
      rw [eq]
      apply an_owner_stays_routed placed rest
      apply List.mem_append.mpr
      apply Or.inr
      exact a_query_s_shards_hold_its_rows placed.owned (sound scans m) hs hi
    · exact a_statement_s_shards_hold_every_row_it_reads placed rest _
        (fun scans' m' => sound scans' (List.mem_cons.mpr (Or.inr m'))) scans later scan hs i hi

/-! ## (f) A read or the merged feed over every placed owner (9218f27e40, b65f75c04e) -/

/-- `ShardReads::fresh` over `shards`: refused `SHARD_INCOMPLETE` (Busy, `none`) where a shard has no reader here
(`running` false: its writer is failed over, moved or stopped), else `fresh_across`'s answer. -/
def freshOver (running : Nat → Bool) (shards : List Nat) (answer : Nat) : Option Nat :=
  if shards.all running = true then some answer else none

/-- (f) A read no `PLACE BY` predicate bounds, a statement that is not a query, a read held with no statement known and
the session's write read go over `every_shard`: a placed owner with no reader here refuses them `SHARD_INCOMPLETE`,
never answered short of it. -/
theorem a_read_over_a_placed_owner_without_a_reader_is_refused {running : Nat → Bool} {ranged : List Nat} {s : Nat}
    (answer : Nat) (inRange : s ∈ ranged) (stopped : running s = false) :
    freshOver running (everyShard ranged) answer = none := by
  have notAll : ¬ ((everyShard ranged).all running = true) := fun allServed => by
    have served := List.all_eq_true.mp allServed s (a_ranged_shard_is_in_every_shard inRange)
    rw [stopped] at served
    cases served
  unfold freshOver
  rw [ite_eq_right notAll]

/-- (f) A read over `every_shard` answers only where every placed owner and home has a reader here. -/
theorem a_read_over_every_shard_answers_only_over_served_owners {running : Nat → Bool} {ranged : List Nat}
    {answer v : Nat} (answered : freshOver running (everyShard ranged) answer = some v) :
    ∀ s ∈ everyShard ranged, running s = true := by
  unfold freshOver at answered
  by_cases allServed : (everyShard ranged).all running = true
  · exact List.all_eq_true.mp allServed
  · rw [ite_eq_right allServed] at answered
    cases answered

/-- `merged_changes`: the feed's progress, each stream's `complete`, is the fresh read's version over `every_shard`; a
refused read pages nothing. -/
def feedProgress (running : Nat → Bool) (ranged : List Nat) (answer : Nat) : Option Nat :=
  freshOver running (everyShard ranged) answer

/-- (f, b65f75c04e) A stopped owner holds back the merged feed's progress: no progress, hence no page and no cursor,
past versions that shard may still write. -/
theorem a_stopped_owner_holds_back_the_feed_s_progress {running : Nat → Bool} {ranged : List Nat} {s : Nat}
    (answer : Nat) (inRange : s ∈ ranged) (stopped : running s = false) :
    feedProgress running ranged answer = none :=
  a_read_over_a_placed_owner_without_a_reader_is_refused answer inRange stopped

/-- (f) Where the feed makes progress, every placed owner and home has a reader here, so the progress is the fresh read
of every one of them (complete through it, V5). -/
theorem the_feed_s_progress_is_over_every_placed_owner {running : Nat → Bool} {ranged : List Nat} {answer v : Nat}
    (progressed : feedProgress running ranged answer = some v) : ∀ s ∈ everyShard ranged, running s = true :=
  a_read_over_every_shard_answers_only_over_served_owners progressed

theorem foldr_min_le_mem (top : Nat) : ∀ (l : List Nat) (a : Nat), a ∈ l → l.foldr min top ≤ a
  | [], a, h => by simp at h
  | x :: rest, a, h => by
    rw [List.foldr_cons]
    rcases List.mem_cons.mp h with e | e
    · rw [e]
      exact Nat.min_le_left _ _
    · exact Nat.le_trans (Nat.min_le_right _ _) (foldr_min_le_mem top rest a e)

/-- `ShardReads::provable_through`: 0 where a shard of the set has no writer here, else the lowest `applied` of the set
(`top`, `u64::MAX`, for none). -/
def provableOver (running : Nat → Bool) (applied : Nat → Nat) (top : Nat) (shards : List Nat) : Nat :=
  if shards.any (fun s => !running s) = true then 0 else (shards.map applied).foldr min top

/-- (f) A follower proves nothing through a shard no writer serves: the bound is 0, never the others' alone. -/
theorem nothing_is_provable_through_an_unserved_shard {running : Nat → Bool} (applied : Nat → Nat) (top : Nat)
    {shards : List Nat} {s : Nat} (held : s ∈ shards) (stopped : running s = false) :
    provableOver running applied top shards = 0 := by
  unfold provableOver
  rw [ite_eq_left (List.any_eq_true.mpr ⟨s, held, by simp [stopped]⟩)]

/-- (f) Over served shards the provable version is at or below each one's `applied`: each holds a frame at or above it. -/
theorem the_provable_version_is_at_most_every_served_shard_s_applied {running : Nat → Bool} (applied : Nat → Nat)
    (top : Nat) {shards : List Nat} (served : ∀ s ∈ shards, running s = true) :
    ∀ s ∈ shards, provableOver running applied top shards ≤ applied s := by
  intro s held
  have noneUnserved : ¬ (shards.any (fun s => !running s) = true) := fun anyUnserved => by
    obtain ⟨t, present, unserved⟩ := List.any_eq_true.mp anyUnserved
    simp [served t present] at unserved
  unfold provableOver
  rw [ite_eq_right noneUnserved]
  exact foldr_min_le_mem top _ _ (List.mem_map.mpr ⟨s, held, rfl⟩)

/-- (f) `provable_through` over `every_shard` with a placed owner stopped is 0. -/
theorem nothing_is_provable_over_every_shard_past_a_stopped_owner {running : Nat → Bool} (applied : Nat → Nat)
    (top : Nat) {ranged : List Nat} {s : Nat} (inRange : s ∈ ranged) (stopped : running s = false) :
    provableOver running applied top (everyShard ranged) = 0 :=
  nothing_is_provable_through_an_unserved_shard applied top (a_ranged_shard_is_in_every_shard inRange) stopped

/-! ## (e) The merged feed -/

/-- One stream of a merged feed: the version it was born at and the versions of its batches. -/
structure FeedStream where
  born : Nat
  versions : List Nat
  deriving DecidableEq

/-- `owned_window`: whether a stream contributes version `v`, which it holds above its birth. -/
def contributes (v : Nat) (s : FeedStream) : Bool := decide (s.born < v ∧ v ∈ s.versions)

/-- Whether some stream contributes version `v`. -/
def owns (streams : List FeedStream) (v : Nat) : Bool := streams.any (contributes v)

/-- The streams contributing a part to version `v`, in stream order (`merge_by_version`'s group). -/
def partsOf (streams : List FeedStream) (v : Nat) : List FeedStream := streams.filter (contributes v)

/-- (e) A stream contributes a version only above its birth: a receiver's adopted tail is its giver's to emit. -/
theorem a_stream_contributes_only_above_its_birth {streams : List FeedStream} {v : Nat} {s : FeedStream}
    (part : s ∈ partsOf streams v) : s.born < v ∧ v ∈ s.versions := by
  have c : contributes v s = true := (List.mem_filter.mp part).2
  exact of_decide_eq_true c

/-- `lo, lo + 1, …, lo + n − 1`. -/
def window : Nat → Nat → List Nat
  | _, 0 => []
  | lo, n + 1 => lo :: window (lo + 1) n

theorem mem_window : ∀ (lo n x : Nat), x ∈ window lo n ↔ lo ≤ x ∧ x < lo + n
  | lo, 0, x => by
    constructor
    · intro m
      simp [window] at m
    · intro h
      exact absurd h.2 (by omega)
  | lo, n + 1, x => by
    have ih := mem_window (lo + 1) n x
    constructor
    · intro m
      simp only [window, List.mem_cons] at m
      rcases m with same | later
      · exact ⟨by omega, by omega⟩
      · have r := ih.mp later
        exact ⟨by omega, by omega⟩
    · intro h
      simp only [window, List.mem_cons]
      by_cases eq : x = lo
      · exact Or.inl eq
      · exact Or.inr (ih.mpr ⟨by omega, by omega⟩)

theorem window_ascending : ∀ (lo n : Nat), (window lo n).Pairwise (· < ·)
  | _, 0 => List.Pairwise.nil
  | lo, n + 1 => by
    simp only [window]
    exact List.Pairwise.cons (fun x m => by
      have r := (mem_window (lo + 1) n x).mp m
      show lo < x
      omega) (window_ascending (lo + 1) n)

/-- The versions of `(after, upper]` some stream contributes, ascending, each once. -/
def emitted (streams : List FeedStream) (after upper : Nat) : List Nat :=
  (window (after + 1) (upper - after)).filter (owns streams)

theorem emitted_ascending (streams : List FeedStream) (after upper : Nat) :
    (emitted streams after upper).Pairwise (· < ·) :=
  List.Pairwise.filter _ (window_ascending _ _)

theorem mem_emitted {streams : List FeedStream} {after upper v : Nat} :
    v ∈ emitted streams after upper ↔ after < v ∧ v ≤ upper ∧ owns streams v = true := by
  unfold emitted
  rw [List.mem_filter, mem_window]
  constructor
  · intro h
    exact ⟨by omega, by omega, h.2⟩
  · intro h
    exact ⟨⟨by omega, by omega⟩, h.2.2⟩

/-- `merged_change_page`, ascending, `limit > 0` (`require_limit`): at most `limit` versions, and the cursor `through`,
the last version emitted where a further one remains, else `upper`. -/
def page (upper : Nat) : List Nat → Nat → List Nat × Nat
  | [], _ => ([], upper)
  | v :: rest, limit =>
    if limit ≤ 1 then
      match rest with
      | [] => ([v], upper)
      | _ :: _ => ([v], v)
    else (v :: (page upper rest (limit - 1)).1, (page upper rest (limit - 1)).2)

theorem page_cursor : ∀ (upper : Nat) (vs : List Nat) (limit : Nat),
    (page upper vs limit).2 = upper ∨ (page upper vs limit).2 ∈ vs
  | upper, [], _ => Or.inl rfl
  | upper, v :: rest, limit => by
    by_cases small : limit ≤ 1
    · cases rest with
      | nil =>
        apply Or.inl
        simp [page, small]
      | cons w ws =>
        apply Or.inr
        simp [page, small]
    · rcases page_cursor upper rest (limit - 1) with same | inRest
      · apply Or.inl
        simp [page, small, same]
      · apply Or.inr
        simp [page, small, inRest]

/-- Whether version `x` lies above the cursor `c`. -/
def above (c x : Nat) : Bool := decide (c < x)

/-- The page's versions are at or below its cursor, and they followed by the versions above the cursor are all the
versions it was cut from. -/
theorem page_splits : ∀ (upper : Nat) (vs : List Nat) (limit : Nat), vs.Pairwise (· < ·) → (∀ x ∈ vs, x ≤ upper) →
    (∀ x ∈ (page upper vs limit).1, x ≤ (page upper vs limit).2) ∧
      (page upper vs limit).1 ++ vs.filter (above (page upper vs limit).2) = vs
  | upper, [], limit, _, _ => ⟨fun x m => by simp [page] at m, by simp [page]⟩
  | upper, v :: rest, limit, asc, bound => by
    have vBound : v ≤ upper := bound v List.mem_cons_self
    have tail := List.pairwise_cons.mp asc
    by_cases small : limit ≤ 1
    · cases rest with
      | nil =>
        have pg : page upper [v] limit = ([v], upper) := by simp [page, small]
        rw [pg]
        refine ⟨fun x m => ?_, ?_⟩
        · have xv : x = v := by simpa using m
          rw [xv]
          exact vBound
        · have drop : [v].filter (above upper) = [] :=
            List.filter_eq_nil_iff.mpr (fun x m h => by
              have xv : x = v := by simpa using m
              have lt : upper < x := of_decide_eq_true h
              omega)
          show [v] ++ [v].filter (above upper) = [v]
          rw [drop, List.append_nil]
      | cons w ws =>
        have pg : page upper (v :: w :: ws) limit = ([v], v) := by simp [page, small]
        rw [pg]
        refine ⟨fun x m => ?_, ?_⟩
        · have xv : x = v := by simpa using m
          rw [xv]
          exact Nat.le_refl v
        · have drop : (v :: w :: ws).filter (above v) = (w :: ws).filter (above v) :=
            List.filter_cons_of_neg (fun h => Nat.lt_irrefl v (of_decide_eq_true h))
          have keep : (w :: ws).filter (above v) = w :: ws :=
            List.filter_eq_self.mpr (fun x m => decide_eq_true (tail.1 x m))
          show [v] ++ (v :: w :: ws).filter (above v) = v :: w :: ws
          rw [drop, keep, List.singleton_append]
    · have pg : page upper (v :: rest) limit =
          (v :: (page upper rest (limit - 1)).1, (page upper rest (limit - 1)).2) := by
        simp [page, small]
      have ih := page_splits upper rest (limit - 1) tail.2 (fun x m => bound x (List.mem_cons.mpr (Or.inr m)))
      have cursorAbove : v ≤ (page upper rest (limit - 1)).2 := by
        rcases page_cursor upper rest (limit - 1) with same | inRest
        · rw [same]
          exact vBound
        · exact Nat.le_of_lt (tail.1 _ inRest)
      rw [pg]
      refine ⟨fun x m => ?_, ?_⟩
      · rcases List.mem_cons.mp m with same | later
        · rw [same]
          exact cursorAbove
        · exact ih.1 x later
      · have drop : (v :: rest).filter (above (page upper rest (limit - 1)).2) =
            rest.filter (above (page upper rest (limit - 1)).2) :=
          List.filter_cons_of_neg (fun h => absurd (of_decide_eq_true h) (Nat.not_lt.mpr cursorAbove))
        show v :: (page upper rest (limit - 1)).1 ++ (v :: rest).filter (above (page upper rest (limit - 1)).2) =
          v :: rest
        rw [drop, List.cons_append, ih.2]

/-- (e) A page emits each version once, ascending. -/
theorem a_page_emits_each_version_once (streams : List FeedStream) (after upper limit : Nat) :
    (page upper (emitted streams after upper) limit).1.Pairwise (· < ·) := by
  have asc := emitted_ascending streams after upper
  have pieces := (page_splits upper _ limit asc (fun x m => (mem_emitted.mp m).2.1)).2
  rw [← pieces] at asc
  exact (List.pairwise_append.mp asc).1

/-- (e) No version skipped or repeated: the versions of `(after, upper]` are exactly those of the page, at or below its
cursor, and those a next page from the cursor reads, above it. -/
theorem a_cursor_resumes_with_no_version_skipped_or_repeated (streams : List FeedStream) {after upper : Nat}
    (limit : Nat) (le : after ≤ upper) (v : Nat) :
    (v ∈ emitted streams after upper ↔
        v ∈ (page upper (emitted streams after upper) limit).1 ∨
          v ∈ emitted streams (page upper (emitted streams after upper) limit).2 upper) ∧
      (v ∈ (page upper (emitted streams after upper) limit).1 →
        v ≤ (page upper (emitted streams after upper) limit).2) ∧
      (v ∈ emitted streams (page upper (emitted streams after upper) limit).2 upper →
        (page upper (emitted streams after upper) limit).2 < v) := by
  have bound : ∀ x ∈ emitted streams after upper, x ≤ upper := fun x m => (mem_emitted.mp m).2.1
  have pieces := page_splits upper (emitted streams after upper) limit (emitted_ascending streams after upper) bound
  have cursorAbove : after ≤ (page upper (emitted streams after upper) limit).2 := by
    rcases page_cursor upper (emitted streams after upper) limit with same | inside
    · rw [same]
      exact le
    · exact Nat.le_of_lt (mem_emitted.mp inside).1
  refine ⟨?_, pieces.1 v, fun m => (mem_emitted.mp m).1⟩
  constructor
  · intro m
    rw [← pieces.2, List.mem_append] at m
    rcases m with paged | later
    · exact Or.inl paged
    · have found := List.mem_filter.mp later
      have inside := mem_emitted.mp found.1
      exact Or.inr (mem_emitted.mpr ⟨of_decide_eq_true found.2, inside.2.1, inside.2.2⟩)
  · intro m
    rcases m with paged | later
    · rw [← pieces.2]
      exact List.mem_append.mpr (Or.inl paged)
    · have inside := mem_emitted.mp later
      exact mem_emitted.mpr ⟨Nat.lt_of_le_of_lt cursorAbove inside.1, inside.2.1, inside.2.2⟩

/-- (e) A split or a merge keeps every owned version owned: each old stream is covered by a new one born no later that
holds its versions (the giver keeps its stream at a split; home takes the receiver's files back at a merge). -/
theorem a_split_or_merge_keeps_every_owned_version {old new : List FeedStream}
    (cover : ∀ s ∈ old, ∃ t ∈ new, t.born ≤ s.born ∧ ∀ x ∈ s.versions, x ∈ t.versions) {v : Nat}
    (owned : owns old v = true) : owns new v = true := by
  rcases List.any_eq_true.mp owned with ⟨s, sIn, ok⟩
  rcases cover s sIn with ⟨t, tIn, bornLe, holds⟩
  have both : s.born < v ∧ v ∈ s.versions := of_decide_eq_true ok
  have current : contributes v t = true := decide_eq_true ⟨Nat.lt_of_le_of_lt bornLe both.1, holds v both.2⟩
  exact List.any_eq_true.mpr ⟨t, tIn, current⟩

/-- (e) A cursor taken before a split or a merge resumes over the streams then running with no version skipped: every
version the old streams owed above the cursor is read by the next page, none at or below it. -/
theorem a_cursor_resumes_across_a_split_or_a_merge {old new : List FeedStream} {after upper upper' : Nat}
    (limit : Nat) (le : after ≤ upper)
    (cover : ∀ s ∈ old, ∃ t ∈ new, t.born ≤ s.born ∧ ∀ x ∈ s.versions, x ∈ t.versions) {v : Nat}
    (owed : v ∈ emitted old after upper) (unpaged : v ∉ (page upper (emitted old after upper) limit).1)
    (within : v ≤ upper') :
    v ∈ emitted new (page upper (emitted old after upper) limit).2 upper' := by
  have resume := a_cursor_resumes_with_no_version_skipped_or_repeated old limit le v
  rcases resume.1.mp owed with paged | later
  · exact absurd paged unpaged
  · have inside := mem_emitted.mp later
    exact mem_emitted.mpr ⟨inside.1, within, a_split_or_merge_keeps_every_owned_version cover inside.2.2⟩

/-! ### Each `(table, iid)` of a version from one part -/

/-- Whether a row's key has not been emitted by an earlier part of the version. -/
def unseen (seen : List Nat) (r : Nat × Nat) : Bool := decide (r.1 ∉ seen)

/-- Whether a row is of the key `k`. -/
def keyed (k : Nat) (r : Nat × Nat) : Bool := decide (r.1 = k)

/-- `merged_change_page`'s rows of one version: each part keeps every row whose key no earlier part emitted, and only
then adds its keys to `emitted`. -/
def rowsOf : List Nat → List (List (Nat × Nat)) → List (Nat × Nat)
  | _, [] => []
  | seen, part :: rest => part.filter (unseen seen) ++ rowsOf (seen ++ (part.filter (unseen seen)).map Prod.fst) rest

/-- The rows of key `k` of the first part holding `k`. -/
def firstHolding (k : Nat) : List (List (Nat × Nat)) → List (Nat × Nat)
  | [] => []
  | part :: rest => if part.any (keyed k) then part.filter (keyed k) else firstHolding k rest

theorem filter_keep_key : ∀ (part : List (Nat × Nat)) (seen : List Nat) (k : Nat), k ∉ seen →
    (part.filter (unseen seen)).filter (keyed k) = part.filter (keyed k)
  | [], _, _, _ => rfl
  | r :: rs, seen, k, freshK => by
    have ih := filter_keep_key rs seen k freshK
    by_cases hk : r.1 = k
    · have newKey : r.1 ∉ seen := by
        rw [hk]
        exact freshK
      have isNew : unseen seen r = true := decide_eq_true newKey
      have isK : keyed k r = true := decide_eq_true hk
      rw [List.filter_cons_of_pos isNew, List.filter_cons_of_pos isK, List.filter_cons_of_pos isK, ih]
    · have notK : ¬ keyed k r = true := fun h => hk (of_decide_eq_true h)
      by_cases hs : unseen seen r = true
      · rw [List.filter_cons_of_pos hs, List.filter_cons_of_neg notK, List.filter_cons_of_neg notK, ih]
      · rw [List.filter_cons_of_neg hs, List.filter_cons_of_neg notK, ih]

theorem filter_seen_key (part : List (Nat × Nat)) (seen : List Nat) (k : Nat) (seenK : k ∈ seen) :
    (part.filter (unseen seen)).filter (keyed k) = [] :=
  List.filter_eq_nil_iff.mpr (fun r m isK => by
    have f : r.1 ∉ seen := of_decide_eq_true (List.mem_filter.mp m).2
    have same : r.1 = k := of_decide_eq_true isK
    rw [same] at f
    exact f seenK)

theorem grown_of_any (part : List (Nat × Nat)) (seen : List Nat) (k : Nat) (seenK : k ∉ seen)
    (anyK : part.any (keyed k) = true) : k ∈ seen ++ (part.filter (unseen seen)).map Prod.fst := by
  rcases List.any_eq_true.mp anyK with ⟨r, m, isK⟩
  have same : r.1 = k := of_decide_eq_true isK
  have newKey : r.1 ∉ seen := by
    rw [same]
    exact seenK
  have kept : r ∈ part.filter (unseen seen) := List.mem_filter.mpr ⟨m, decide_eq_true newKey⟩
  exact List.mem_append.mpr (Or.inr (List.mem_map.mpr ⟨r, kept, same⟩))

theorem still_unseen (part : List (Nat × Nat)) (seen : List Nat) (k : Nat) (seenK : k ∉ seen)
    (noneK : part.any (keyed k) = false) : k ∉ seen ++ (part.filter (unseen seen)).map Prod.fst := by
  intro h
  rcases List.mem_append.mp h with old | new
  · exact seenK old
  · rcases List.mem_map.mp new with ⟨r, m, same⟩
    have anyTrue : part.any (keyed k) = true :=
      List.any_eq_true.mpr ⟨r, (List.mem_filter.mp m).1, decide_eq_true same⟩
    rw [noneK] at anyTrue
    exact absurd anyTrue (by decide)

theorem rows_of_a_key : ∀ (parts : List (List (Nat × Nat))) (seen : List Nat) (k : Nat),
    (rowsOf seen parts).filter (keyed k) = if k ∈ seen then [] else firstHolding k parts
  | [], seen, k => by
    simp [rowsOf, firstHolding]
  | part :: rest, seen, k => by
    have ih := rows_of_a_key rest (seen ++ (part.filter (unseen seen)).map Prod.fst) k
    show (part.filter (unseen seen) ++ rowsOf (seen ++ (part.filter (unseen seen)).map Prod.fst) rest).filter
        (keyed k) = _
    rw [List.filter_append, ih]
    by_cases seenK : k ∈ seen
    · have grown : k ∈ seen ++ (part.filter (unseen seen)).map Prod.fst := List.mem_append.mpr (Or.inl seenK)
      rw [filter_seen_key part seen k seenK, ite_eq_left grown, ite_eq_left seenK, List.append_nil]
    · rw [filter_keep_key part seen k seenK, ite_eq_right seenK]
      cases anyK : part.any (keyed k) with
      | true =>
        rw [ite_eq_left (grown_of_any part seen k seenK anyK), List.append_nil]
        simp [firstHolding, anyK]
      | false =>
        have empty : part.filter (keyed k) = [] :=
          List.filter_eq_nil_iff.mpr (fun r m isK => by
            have anyTrue : part.any (keyed k) = true := List.any_eq_true.mpr ⟨r, m, isK⟩
            rw [anyK] at anyTrue
            exact absurd anyTrue (by decide))
        rw [ite_eq_right (still_unseen part seen k seenK anyK), empty, List.nil_append]
        simp [firstHolding, anyK]

/-- (e) Each `(table, iid)` of a version is emitted by one part only, the first holding it, with every write of that
part to it: a version two parts hold (a cross-shard version, or one batch held twice after an adoption) emits a key once,
and a batch writing an iid twice keeps both rows. -/
theorem each_key_of_a_version_comes_from_one_part (parts : List (List (Nat × Nat))) (k : Nat) :
    (rowsOf [] parts).filter (keyed k) = firstHolding k parts := by
  rw [rows_of_a_key parts [] k, ite_eq_right (show k ∉ ([] : List Nat) by simp)]

/-! ## Controls -/

namespace Controls

/-- Mutation: a part read at its own head rather than at its last batch at or below `v_r`: a shard's later batch is
read. -/
def cutAtHead (batches : List Nat) : Nat := batches.foldl max 0

theorem reading_a_part_at_its_head_reads_above_the_version :
    cutAtHead [3, 7] = 7 ∧ cutAt [3, 7] 5 = 3 := by
  decide

/-- Mutation: the read's system time taken as the earliest part time: a part then reads later than the read. -/
def readTimeEarliest (parts : List Part) (v provable : Nat) : Nat :=
  (parts.map (fun p => partTime p (min v provable))).foldl min 100

theorem the_earliest_part_time_is_below_a_part_s :
    readTimeEarliest [⟨[2], id⟩, ⟨[9], id⟩] 9 9 = 2 ∧ partTime ⟨[9], id⟩ 9 = 9 ∧
      readTime [⟨[2], id⟩, ⟨[9], id⟩] 9 9 = 9 := by
  decide

/-- Mutation: only the first part (home's) checked: a shard's part with an unmasked erase after its cut is served. -/
def openFirst (parts : List ErasePart) (tables : List Nat) : Bool :=
  match parts with
  | [] => true
  | p :: _ => passes p (heldBy p tables)

theorem checking_only_home_s_part_serves_an_erased_row :
    openFirst [⟨5, [1], []⟩, ⟨5, [1], [(1, 7)]⟩] [1] = true ∧
      openAll [⟨5, [1], []⟩, ⟨5, [1], [(1, 7)]⟩] [1] = false := by
  decide

/-- The owners of a split database: place 4 moved to shard 1, every other place and `Home` at home. -/
def owner : RowPlace → Nat
  | .home => 0
  | .slot 4 => 1
  | .slot _ => 0

/-- Mutation: a table-named read routed to home alone when its table is placed by a column (point access names
`Home` whatever the placement): the row at place 4 lies on shard 1, which the read never touches. -/
def homeKeys (iids : List Nat) : ScanPlaces := .places [.home]

theorem routing_a_placed_table_to_home_misses_its_row :
    readShards owner [1] (unionPlaces [homeKeys [4]]) = [0] ∧ owner (rowPlace id true 4) = 1 ∧
      readShards owner [1] (unionPlaces [pointKeys id true [4]]) = [1] := by
  decide

/-- Mutation: an unbounded read routed to home alone: shard 1's rows are missed. -/
def readShardsHomeOnly : Option (List RowPlace) → List Nat
  | none => [0]
  | some ps => readShards owner [1] (some ps)

theorem an_unbounded_read_routed_to_home_misses_shard_one :
    1 ∉ readShardsHomeOnly none ∧ 1 ∈ readShards owner [1] none := by
  decide

/-- Shard 2 holds a range and has no reader here. -/
def stoppedTwo (s : Nat) : Bool := s != 2

/-- Mutation (the code before 9218f27e40; the shell's "iterate only running shards"): `every_shard` is the shards with
a reader here, so a read over it answers short of the stopped owner 2. -/
def everyRunning (running : Nat → Bool) (ranged : List Nat) : List Nat := (0 :: ranged).filter running

theorem reading_only_the_running_shards_answers_short_of_a_stopped_owner :
    freshOver stoppedTwo (everyRunning stoppedTwo [1, 2]) 9 = some 9 ∧ 2 ∉ everyRunning stoppedTwo [1, 2] ∧
      freshOver stoppedTwo (everyShard [1, 2]) 9 = none := by
  decide

/-- Mutation (b65f75c04e's shell mutant): the merged feed's progress over the running readers' keys moves past the
stopped owner 2, where the feed over `every_shard` makes none. -/
theorem a_feed_over_the_running_shards_passes_a_stopped_owner :
    freshOver stoppedTwo (everyRunning stoppedTwo [1, 2]) 9 = some 9 ∧ feedProgress stoppedTwo [1, 2] 9 = none := by
  decide

/-- Mutation (the shell's `if false`): `provable_through` without its guard, the lowest `applied` of the served shards
alone, proves 7 through a set holding the stopped shard 2. -/
def provableUnguarded (running : Nat → Bool) (applied : Nat → Nat) (top : Nat) (shards : List Nat) : Nat :=
  ((shards.filter running).map applied).foldr min top

theorem proving_through_the_served_shards_alone_passes_a_stopped_owner :
    provableUnguarded stoppedTwo (fun _ => 7) 100 [0, 1, 2] = 7 ∧
      provableOver stoppedTwo (fun _ => 7) 100 [0, 1, 2] = 0 := by
  decide

/-- Mutation: the `born` window dropped: the receiver, born at 6, contributes the giver's version 5 it adopted. -/
def contributesAlways (v : Nat) (s : FeedStream) : Bool := decide (v ∈ s.versions)

theorem dropping_born_makes_the_receiver_contribute_its_adopted_tail :
    ([⟨0, [3, 5, 9]⟩, ⟨6, [5, 7, 10]⟩] : List FeedStream).filter (contributesAlways 5) =
        [⟨0, [3, 5, 9]⟩, ⟨6, [5, 7, 10]⟩] ∧
      partsOf [⟨0, [3, 5, 9]⟩, ⟨6, [5, 7, 10]⟩] 5 = [⟨0, [3, 5, 9]⟩] := by
  decide

/-- Mutation: rows deduplicated within one part: a batch writing key 1 twice loses its second row. -/
def rowsByRow : List Nat → List (Nat × Nat) → List (Nat × Nat)
  | _, [] => []
  | seen, r :: rs => if r.1 ∈ seen then rowsByRow seen rs else r :: rowsByRow (r.1 :: seen) rs

theorem deduping_within_a_part_loses_a_row :
    rowsByRow [] [(1, 10), (1, 11)] = [(1, 10)] ∧ rowsOf [] [[(1, 10), (1, 11)]] = [(1, 10), (1, 11)] := by
  decide

/-- A version one batch of which two streams hold (after an adoption) emits its row once. -/
theorem a_batch_held_twice_emits_its_row_once : rowsOf [] [[(1, 10)], [(1, 10)]] = [(1, 10)] := by
  decide

/-- Mutation: the cursor taken as the next version rather than the last emitted: the next version is skipped. -/
theorem a_cursor_at_the_next_version_skips_it :
    page 10 [3, 5, 7] 1 = ([3], 3) ∧ emitted [⟨0, [3, 5, 7]⟩] 5 10 = [7] ∧
      emitted [⟨0, [3, 5, 7]⟩] 3 10 = [5, 7] := by
  decide

end Controls

end RTDB.Multi.ShardedServing
