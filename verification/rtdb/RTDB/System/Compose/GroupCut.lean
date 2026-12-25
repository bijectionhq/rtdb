import RTDB.System.Compose.TableCuts
import RTDB.System.Multi.SettlementFiles

set_option autoImplicit false

/-!
See spec/writer.allium.

Recovery of one flush group: one publication per table, one cut for the live rows.

`RecoveredImage.change` folds the catalog of one table. A group publishes several tables over the same
window, each at its own log position. Read into one catalog, its second row is refused, because the
first moved the flushed position. Here each row meets the catalog of the table it names (`row`), as
`BoundedCatalog::published_table` routes a `Publish`. The live rows of that table through the cut leave
with it (`taken`). The batch times leave and the clock moves once every table that still holds a row
through the cut is flushed through it (`settle`), as `absorbed` in `rust/crates/fold-persisted/src/head.rs`
decides after each `Publish`.

* `independent`: rows of distinct tables that each apply to the starting catalogs all apply, and no
  table's row moves another table.
* `projected`: the fold at one table is the fold of that table's own rows. A source of one table
  computes this when it reads the other tables' rows without effect.
* `folded`: deciding absorption after every row equals folding all rows and deciding once at the cut.
* `landed_rows_left`: after any part of a group no live row through the cut belongs to a table it published.
  So such a row is in a file or live and not both, and a later cut writes it into no second file.
* `whole`: a group that covers every table with a live row through the cut absorbs at the cut, and the
  live state no longer refuses a root there (`Rootable`).
* `partial_group`: with one such table missing, the published catalogs stand, every other live row and
  every batch time stays, and a root through the cut is refused.

A prefix of a group is a lawful head and is not refused. What it refuses is the root: `checkpoint` in
`rust/crates/writer/src/pipeline/flush.rs` answers `ROOT_COVERS_UNFLUSHED` while a live row or a live
batch time is at or below the cut: `HeadState::coverage` answers `Cover::Complete` only for a cut with none, and a
`RootBasis` holds that `Covered`. `Rootable` is that check alone. The lease, erase and fence checks of
a root are elsewhere.

Limits. Rows are given with their table; reading the table from a frame is `NativeControl`'s and
`SettlementFiles`'s. The table is assumed registered: production refuses an unregistered oid. The
times leave here with the rows. Production drops a time only where the batch-time table is flushed
through it, which holds in the writer's groups, since that row comes first. The other case, where the
times stay and the root is refused, is not modelled. Statistics and declarations folded beside the
catalogs are not modelled. A table's tail lower bound is checked by `Repr.Catalog.decide`, not restated
here.
-/

namespace RTDB.System.Compose.GroupCut

open Multi Multi.RecoveredImage
open Repr.Catalog (Publication)
open Repr.Flush (Positioned Reached tailAfter)

/-- One table's publication, under the table it names. -/
abbrev Row := Nat × Publication

/-- One catalog per table. -/
abbrev Tables := Nat → Material

def put (s : Tables) (t : Nat) (m : Material) : Tables := fun u => if u = t then m else s u

theorem put_same (s : Tables) (t : Nat) (m : Material) : put s t m t = m := by
  unfold put
  exact ite_eq_left rfl

theorem put_other (s : Tables) {t u : Nat} (m : Material) (apart : u ≠ t) : put s t m u = s u := by
  unfold put
  exact ite_eq_right apart

/-- The catalog change of one row at position `n`. -/
def publish (n : Nat) (r : Row) : Change := ⟨n, .catalog (.publication r.2)⟩

/-- One row at its position, applied to the catalog of the table it names and to no other. -/
def row (db n : Nat) (r : Row) (s : Tables) : Option Tables :=
  (change db r.1 (s r.1) (publish n r)).map (put s r.1)

/-- The rows of a group at consecutive positions. -/
def rows (db : Nat) : Nat → List Row → Tables → Option Tables
  | _, [], s => some s
  | n, r :: rs, s => (row db n r s).bind (rows db (n + 1) rs)

theorem row_applied {db n : Nat} {r : Row} {s : Tables} {m : Material}
    (applied : change db r.1 (s r.1) (publish n r) = some m) : row db n r s = some (put s r.1 m) :=
  congrArg (Option.map (put s r.1)) applied

theorem row_some {db n : Nat} {r : Row} {s next : Tables} (stepped : row db n r s = some next) :
    ∃ m, change db r.1 (s r.1) (publish n r) = some m ∧ next = put s r.1 m := by
  unfold row at stepped
  cases h : change db r.1 (s r.1) (publish n r) with
  | none =>
    rw [h] at stepped
    simp at stepped
  | some m =>
    rw [h] at stepped
    exact ⟨m, rfl, (Option.some.inj stepped).symm⟩

theorem rows_cons {db n : Nat} {r : Row} {rs : List Row} {s out : Tables}
    (run : rows db n (r :: rs) s = some out) :
    ∃ m, change db r.1 (s r.1) (publish n r) = some m ∧
      rows db (n + 1) rs (put s r.1 m) = some out := by
  have split : (row db n r s).bind (rows db (n + 1) rs) = some out := run
  cases h : row db n r s with
  | none =>
    rw [h] at split
    simp at split
  | some next =>
    obtain ⟨m, applied, same⟩ := row_some h
    rw [h, same] at split
    exact ⟨m, applied, split⟩

/-! ## Rows of distinct tables do not interfere -/

/-- Every row applies to its own table's catalog in `s`, at its own position, with the result `out`. -/
def Each (db : Nat) (s out : Tables) : Nat → List Row → Prop
  | _, [] => True
  | n, r :: rs => change db r.1 (s r.1) (publish n r) = some (out r.1) ∧ Each db s out (n + 1) rs

theorem Each.transport {db : Nat} {s u out : Tables} : ∀ (rs : List Row) (n : Nat),
    (∀ r ∈ rs, u r.1 = s r.1) → Each db s out n rs → Each db u out n rs
  | [], _, _, _ => trivial
  | r :: rs, n, same, each =>
    let both : change db r.1 (s r.1) (publish n r) = some (out r.1) ∧ Each db s out (n + 1) rs := each
    ⟨(congrArg (fun m => change db r.1 m (publish n r)) (same r List.mem_cons_self)).trans both.1,
      Each.transport rs (n + 1) (fun q member => same q (List.mem_cons_of_mem r member)) both.2⟩

/-- Rows of distinct tables that each apply to the starting catalogs all apply, in this order. -/
theorem independent {db : Nat} {out : Tables} : ∀ (rs : List Row) (n : Nat) (s : Tables),
    (rs.map Prod.fst).Nodup → Each db s out n rs → (∀ t, (∀ r ∈ rs, r.1 ≠ t) → out t = s t) →
    rows db n rs s = some out
  | [], _, s, _, _, rest => by
    have same : out = s := funext fun t => rest t (fun _ member => absurd member List.not_mem_nil)
    exact congrArg some same.symm
  | r :: rs, n, s, distinct, each, rest => by
    obtain ⟨here, after⟩ :
      change db r.1 (s r.1) (publish n r) = some (out r.1) ∧ Each db s out (n + 1) rs := each
    obtain ⟨absent, unique⟩ :=
      List.nodup_cons.mp (show (r.1 :: rs.map Prod.fst).Nodup from distinct)
    have others : ∀ q ∈ rs, q.1 ≠ r.1 := by
      intro q member same
      apply absent
      rw [← same]
      exact List.mem_map_of_mem member
    have later : rows db (n + 1) rs (put s r.1 (out r.1)) = some out := by
      refine independent rs (n + 1) _ unique
        (Each.transport rs (n + 1) (fun q member => put_other s _ (others q member)) after) ?_
      intro t outside
      by_cases same : t = r.1
      · rw [same, put_same]
      · rw [put_other s _ same]
        refine rest t (fun q member => ?_)
        rcases List.mem_cons.mp member with head | tail
        · rw [head]
          exact Ne.symm same
        · exact outside q tail
    show (row db n r s).bind (rows db (n + 1) rs) = some out
    rw [row_applied here]
    exact later

/-- The two rows of a landing, each applied to its own table. -/
theorem pair {db n : Nat} {a b : Row} {s : Tables} {x y : Material} (apart : a.1 ≠ b.1)
    (first : change db a.1 (s a.1) (publish n a) = some x)
    (second : change db b.1 (s b.1) (publish (n + 1) b) = some y) :
    rows db n [a, b] s = some (put (put s a.1 x) b.1 y) := by
  have next : change db b.1 (put s a.1 x b.1) (publish (n + 1) b) = some y := by
    rw [put_other s x (Ne.symm apart)]
    exact second
  exact (congrArg (fun o => Option.bind o (rows db (n + 1) [b])) (row_applied first)).trans
    (congrArg (fun o => Option.bind o (rows db (n + 1 + 1) [])) (row_applied next))

/-! ## One table's view of the group -/

/-- The rows of table `t` alone, at their positions in the group. -/
def own (db t : Nat) : Nat → List Row → Material → Option Material
  | _, [], m => some m
  | n, r :: rs, m =>
    if r.1 = t then (change db t m (publish n r)).bind (own db t (n + 1) rs)
    else own db t (n + 1) rs m

/-- What a group leaves at one table is the fold of that table's own rows. Other tables' rows are read
without effect. -/
theorem projected {db : Nat} (t : Nat) : ∀ (rs : List Row) (n : Nat) (s out : Tables),
    rows db n rs s = some out → own db t n rs (s t) = some (out t)
  | [], _, s, out, run => congrArg (fun f : Tables => some (f t)) (Option.some.inj run)
  | r :: rs, n, s, out, run => by
    obtain ⟨m, applied, later⟩ := rows_cons run
    have rest := projected t rs (n + 1) _ out later
    show (if r.1 = t then (change db t (s t) (publish n r)).bind (own db t (n + 1) rs)
      else own db t (n + 1) rs (s t)) = some (out t)
    by_cases mine : r.1 = t
    · rw [mine] at applied
      rw [mine, put_same] at rest
      rw [ite_eq_left mine, applied]
      exact rest
    · rw [ite_eq_right mine]
      rw [put_other s m (Ne.symm mine)] at rest
      exact rest

/-! ## Every published table reaches the cut -/

/-- Every row of the group publishes a tail ending at `cut`. -/
def AtCut (cut : Nat) (rs : List Row) : Prop := ∀ r ∈ rs, ∃ lower, r.2.tail = some ⟨lower, cut⟩

theorem flushed {db t n cut lower : Nat} {before after : Material} {p : Publication}
    (tail : p.tail = some ⟨lower, cut⟩)
    (applied : change db t before ⟨n, .catalog (.publication p)⟩ = some after) :
    after.catalog.hot.flushed = cut := by
  cases h : Repr.Catalog.decide before.catalog.hot n p <;>
    simp [change, Repr.Catalog.step, Repr.Catalog.publish, h] at applied
  subst after
  simp [Repr.Catalog.applyPublication, tail]

/-- After the group each of its tables is flushed exactly through the cut, and every other table is as
it was. -/
theorem reaches {db cut : Nat} : ∀ (rs : List Row) (n : Nat) (s out : Tables),
    AtCut cut rs → rows db n rs s = some out →
    (∀ r ∈ rs, (out r.1).catalog.hot.flushed = cut) ∧ ∀ t, (∀ r ∈ rs, r.1 ≠ t) → out t = s t
  | [], _, s, out, _, run =>
    ⟨fun _ member => absurd member List.not_mem_nil,
      fun t _ => (congrFun (Option.some.inj run) t).symm⟩
  | r :: rs, n, s, out, tails, run => by
    obtain ⟨m, applied, later⟩ := rows_cons run
    obtain ⟨lower, tail⟩ := tails r List.mem_cons_self
    have here : m.catalog.hot.flushed = cut := flushed tail applied
    obtain ⟨inside, outside⟩ := reaches rs (n + 1) _ out
      (fun q member => tails q (List.mem_cons_of_mem r member)) later
    refine ⟨fun q member => ?_, fun t apart => ?_⟩
    · rcases List.mem_cons.mp member with head | rest
      · rw [head]
        by_cases again : ∃ p ∈ rs, p.1 = r.1
        · obtain ⟨p, listed, same⟩ := again
          rw [← same]
          exact inside p listed
        · rw [outside r.1 (fun p listed same => again ⟨p, listed, same⟩), put_same]
          exact here
      · exact inside q rest
    · rw [outside t (fun p listed => apart p (List.mem_cons_of_mem r listed))]
      exact put_other s m (Ne.symm (apart r List.mem_cons_self))

/-! ## One cut for the live rows -/

/-- The catalogs, the live rows, each under its table, and the positions whose batch time is live. -/
structure Head where
  tables : Tables
  live : Repr.Flush.State Nat
  times : List Nat

/-- The batch times above `cut`. -/
def above (cut : Nat) (times : List Nat) : List Nat := times.filter fun p => decide (cut < p)

/-- Every table with a live row at or below `cut` is flushed through it. -/
def Covered (cut : Nat) (h : Head) : Prop :=
  ∀ r ∈ h.live.live, r.1 ≤ cut → cut ≤ (h.tables r.2).catalog.hot.flushed

/-- What a root through `cut` requires of the live state: no live row and no live batch time at or
below it. -/
def Rootable (cut : Nat) (h : Head) : Prop :=
  (∀ r ∈ h.live.live, cut < r.1) ∧ ∀ p ∈ h.times, cut < p

/-- The absorption bound of `TableCuts`, on exactly the tables that still hold a row through the cut. -/
theorem covered_iff (cut : Nat) (h : Head) :
    Covered cut h ↔ TableCuts.Preserves cut
      ((h.live.live.filter fun r => decide (r.1 ≤ cut)).map fun r => h.tables r.2) := by
  rw [TableCuts.coverage_iff]
  refine ⟨fun safe m member => ?_, fun safe r member below => ?_⟩
  · obtain ⟨r, kept, same⟩ := List.mem_map.mp member
    obtain ⟨listed, below⟩ := List.mem_filter.mp kept
    subst same
    exact safe r listed (of_decide_eq_true below)
  · exact safe _ (List.mem_map.mpr
      ⟨r, List.mem_filter.mpr ⟨member, decide_eq_true below⟩, rfl⟩)

open scoped Classical in
/-- The absorption decision at `cut`. The batch times leave with the rows, by the same decision. -/
noncomputable def settle (cut : Nat) (h : Head) : Head :=
  if h.live.absorbed < cut ∧ Covered cut h then
    ⟨h.tables, h.live.absorb cut, above cut h.times⟩
  else h

theorem settle_covered {cut : Nat} {h : Head} (ready : h.live.absorbed < cut ∧ Covered cut h) :
    settle cut h = ⟨h.tables, h.live.absorb cut, above cut h.times⟩ := by
  unfold settle
  exact ite_eq_left ready

theorem settle_waits {cut : Nat} {h : Head} (short : ¬ (h.live.absorbed < cut ∧ Covered cut h)) :
    settle cut h = h := by
  unfold settle
  exact ite_eq_right short

theorem settle_tables (cut : Nat) (h : Head) : (settle cut h).tables = h.tables := by
  by_cases ready : h.live.absorbed < cut ∧ Covered cut h
  · rw [settle_covered ready]
  · rw [settle_waits ready]

/-! ## The rows of a table leave with its file -/

/-- The row stays when a file of table `t` through `cut` lands. -/
def stays (cut t : Nat) (r : Positioned Nat) : Bool := !(decide (r.2 = t) && decide (r.1 ≤ cut))

/-- The live state without the rows of table `t` through `cut`. Its clock stands. -/
def taken (cut t : Nat) (live : Repr.Flush.State Nat) : Repr.Flush.State Nat :=
  { live with live := live.live.filter (stays cut t) }

/-- The live state after a file of every table that `rs` names. -/
def takenAll (cut : Nat) : List Row → Repr.Flush.State Nat → Repr.Flush.State Nat
  | [], live => live
  | r :: rs, live => takenAll cut rs (taken cut r.1 live)

theorem stays_iff (cut t : Nat) (r : Positioned Nat) :
    stays cut t r = true ↔ ¬ (r.2 = t ∧ r.1 ≤ cut) := by
  by_cases same : r.2 = t <;> by_cases below : r.1 ≤ cut <;> simp [stays, same, below]

theorem mem_taken {cut t : Nat} {live : Repr.Flush.State Nat} {r : Positioned Nat} :
    r ∈ (taken cut t live).live ↔ r ∈ live.live ∧ ¬ (r.2 = t ∧ r.1 ≤ cut) := by
  show r ∈ live.live.filter (stays cut t) ↔ _
  rw [List.mem_filter, stays_iff]

/-- What stays live is what was live, less the rows through the cut of the tables that published. -/
theorem mem_takenAll {cut : Nat} {r : Positioned Nat} : ∀ (rs : List Row) (live : Repr.Flush.State Nat),
    r ∈ (takenAll cut rs live).live ↔ r ∈ live.live ∧ ¬ (r.1 ≤ cut ∧ ∃ p ∈ rs, p.1 = r.2)
  | [], live =>
    ⟨fun member => ⟨member, fun ⟨_, _, listed, _⟩ => absurd listed List.not_mem_nil⟩, fun both => both.1⟩
  | p :: rs, live => by
    show r ∈ (takenAll cut rs (taken cut p.1 live)).live ↔ _
    rw [mem_takenAll rs (taken cut p.1 live), mem_taken]
    constructor
    · intro ⟨⟨member, first⟩, others⟩
      refine ⟨member, fun ⟨below, q, listed, same⟩ => ?_⟩
      rcases List.mem_cons.mp listed with head | rest
      · exact first ⟨by rw [← same, head], below⟩
      · exact others ⟨below, q, rest, same⟩
    · intro ⟨member, apart⟩
      exact ⟨⟨member, fun ⟨same, below⟩ => apart ⟨below, p, List.mem_cons_self, same.symm⟩⟩,
        fun ⟨below, q, listed, same⟩ => apart ⟨below, q, List.mem_cons_of_mem p listed, same⟩⟩

/-- Absorption at the cut takes the rows that a file of the cut took, so the order of the two is free. -/
theorem taken_absorb (cut t : Nat) (live : Repr.Flush.State Nat) :
    (taken cut t live).absorb cut = live.absorb cut := by
  have rows : tailAfter cut (live.live.filter (stays cut t)) = tailAfter cut live.live := by
    simp only [tailAfter, List.filter_filter]
    apply List.filter_congr
    intro r _
    by_cases later : cut < r.1
    · simp [stays, later, Nat.not_le_of_lt later]
    · simp [later]
  exact congrArg (fun rows => (⟨live.head, cut, rows⟩ : Repr.Flush.State Nat)) rows

theorem absorb_taken (cut t : Nat) (live : Repr.Flush.State Nat) :
    taken cut t (live.absorb cut) = live.absorb cut := by
  have rows : (tailAfter cut live.live).filter (stays cut t) = tailAfter cut live.live := by
    apply List.filter_eq_self.mpr
    intro r member
    have later : cut < r.1 := of_decide_eq_true (List.mem_filter.mp member).2
    exact (stays_iff cut t r).mpr fun both => Nat.not_le_of_lt later both.2
  exact congrArg (fun rows => (⟨live.head, cut, rows⟩ : Repr.Flush.State Nat)) rows

theorem takenAll_absorb (cut : Nat) : ∀ (rs : List Row) (live : Repr.Flush.State Nat),
    (takenAll cut rs live).absorb cut = live.absorb cut
  | [], _ => rfl
  | r :: rs, live => (takenAll_absorb cut rs (taken cut r.1 live)).trans (taken_absorb cut r.1 live)

theorem takenAll_absorbed (cut : Nat) : ∀ (rs : List Row) (live : Repr.Flush.State Nat),
    (takenAll cut rs live).absorbed = live.absorbed
  | [], _ => rfl
  | r :: rs, live => takenAll_absorbed cut rs (taken cut r.1 live)

theorem Covered.fewer {cut : Nat} {s : Tables} {live next : Repr.Flush.State Nat} {times : List Nat}
    (fewer : ∀ r ∈ next.live, r ∈ live.live) (covered : Covered cut ⟨s, live, times⟩) :
    Covered cut ⟨s, next, times⟩ :=
  fun r member below => covered r (fewer r member) below

/-- One row: its table's rows through the cut leave, then the absorption decision on what is left. This is
production's step for one `Publish`. -/
noncomputable def step (db cut n : Nat) (r : Row) (h : Head) : Option Head :=
  (row db n r h.tables).map fun s => settle cut ⟨s, taken cut r.1 h.live, h.times⟩

noncomputable def steps (db cut : Nat) : Nat → List Row → Head → Option Head
  | _, [], h => some h
  | n, r :: rs, h => (step db cut n r h).bind (steps db cut (n + 1) rs)

/-- All rows of a group with what their tables had live, then one absorption decision at its cut. -/
noncomputable def group (db cut n : Nat) (rs : List Row) (h : Head) : Option Head :=
  (rows db n rs h.tables).map fun s => settle cut ⟨s, takenAll cut rs h.live, h.times⟩

theorem Covered.put {cut t : Nat} {s : Tables} {m : Material} {h : Head}
    (reached : m.catalog.hot.flushed = cut) (covered : Covered cut ⟨s, h.live, h.times⟩) :
    Covered cut ⟨GroupCut.put s t m, h.live, h.times⟩ := by
  intro r member below
  show cut ≤ (GroupCut.put s t m r.2).catalog.hot.flushed
  by_cases same : r.2 = t
  · rw [same, put_same]
    exact Nat.le_of_eq reached.symm
  · rw [put_other s m same]
    exact covered r member below

/-- An early decision is repeated by a later one, since the row between them only covers more. -/
theorem settle_again {cut t : Nat} {s : Tables} {m : Material} (live : Repr.Flush.State Nat) (times : List Nat)
    (reached : m.catalog.hot.flushed = cut) :
    settle cut ⟨put s t m, taken cut t (settle cut ⟨s, live, times⟩).live, (settle cut ⟨s, live, times⟩).times⟩ =
      settle cut ⟨put s t m, taken cut t live, times⟩ := by
  by_cases ready : live.absorbed < cut ∧ Covered cut ⟨s, live, times⟩
  · have early : settle cut ⟨s, live, times⟩ = ⟨s, live.absorb cut, above cut times⟩ :=
      settle_covered (h := ⟨s, live, times⟩) ready
    have still : Covered cut ⟨put s t m, live, times⟩ :=
      Covered.put (h := ⟨s, live, times⟩) reached ready.2
    have final : settle cut ⟨put s t m, taken cut t live, times⟩ =
        ⟨put s t m, (taken cut t live).absorb cut, above cut times⟩ :=
      settle_covered (h := ⟨put s t m, taken cut t live, times⟩)
        ⟨ready.1, Covered.fewer (fun _ member => (mem_taken.mp member).1) still⟩
    rw [early, final, taken_absorb]
    show settle cut ⟨put s t m, taken cut t (live.absorb cut), above cut times⟩ = _
    rw [absorb_taken]
    exact settle_waits (h := ⟨put s t m, live.absorb cut, above cut times⟩)
      fun again => Nat.lt_irrefl cut again.1
  · have early : settle cut ⟨s, live, times⟩ = ⟨s, live, times⟩ :=
      settle_waits (h := ⟨s, live, times⟩) ready
    rw [early]

private theorem steps_settled {db cut : Nat} (times : List Nat) :
    ∀ (rs : List Row) (n : Nat) (s : Tables) (live : Repr.Flush.State Nat), AtCut cut rs →
      steps db cut n rs (settle cut ⟨s, live, times⟩) =
        (rows db n rs s).map fun u => settle cut ⟨u, takenAll cut rs live, times⟩
  | [], _, _, _, _ => rfl
  | r :: rs, n, s, live, tails => by
    have tables : (settle cut ⟨s, live, times⟩).tables = s := settle_tables cut ⟨s, live, times⟩
    show ((row db n r (settle cut ⟨s, live, times⟩).tables).map fun u =>
        settle cut ⟨u, taken cut r.1 (settle cut ⟨s, live, times⟩).live, (settle cut ⟨s, live, times⟩).times⟩).bind
          (steps db cut (n + 1) rs) =
      ((row db n r s).bind (rows db (n + 1) rs)).map fun u =>
        settle cut ⟨u, takenAll cut rs (taken cut r.1 live), times⟩
    rw [tables]
    cases stepped : row db n r s with
    | none => rfl
    | some next =>
      obtain ⟨m, applied, same⟩ := row_some stepped
      obtain ⟨lower, tail⟩ := tails r List.mem_cons_self
      subst same
      show steps db cut (n + 1) rs (settle cut ⟨put s r.1 m, taken cut r.1 (settle cut ⟨s, live, times⟩).live,
          (settle cut ⟨s, live, times⟩).times⟩) =
        (rows db (n + 1) rs (put s r.1 m)).map fun u =>
          settle cut ⟨u, takenAll cut rs (taken cut r.1 live), times⟩
      rw [settle_again live times (flushed tail applied)]
      exact steps_settled times rs (n + 1) _ _
        (fun q member => tails q (List.mem_cons_of_mem r member))

/-- Production decides after every row. For a nonempty group that is one decision after all of them. -/
theorem folded {db cut n : Nat} {r : Row} {rs : List Row} (h : Head) (tails : AtCut cut (r :: rs)) :
    steps db cut n (r :: rs) h = group db cut n (r :: rs) h := by
  show ((row db n r h.tables).map fun s => settle cut ⟨s, taken cut r.1 h.live, h.times⟩).bind
      (steps db cut (n + 1) rs) =
    ((row db n r h.tables).bind (rows db (n + 1) rs)).map fun s =>
      settle cut ⟨s, takenAll cut rs (taken cut r.1 h.live), h.times⟩
  cases row db n r h.tables with
  | none => rfl
  | some next =>
    exact steps_settled h.times rs (n + 1) next (taken cut r.1 h.live)
      (fun q member => tails q (List.mem_cons_of_mem r member))

theorem settle_fewer (cut : Nat) (h : Head) : ∀ r ∈ (settle cut h).live.live, r ∈ h.live.live := by
  by_cases ready : h.live.absorbed < cut ∧ Covered cut h
  · rw [settle_covered ready]
    intro r member
    have kept : r ∈ h.live.live.filter (fun q => decide (cut < q.1)) := member
    exact (List.mem_filter.mp kept).1
  · rw [settle_waits ready]
    exact fun _ member => member

/-- A head after any part of a group. A table that published has no live row through the cut, so a reader
that adds up files and live rows counts each once, and a cut that a successor makes there freezes none of
them again. -/
theorem landed_rows_left {db cut n : Nat} {rs : List Row} {h g : Head} (run : group db cut n rs h = some g) :
    ∀ r ∈ g.live.live, (∃ p ∈ rs, p.1 = r.2) → cut < r.1 := by
  unfold group at run
  cases applied : rows db n rs h.tables with
  | none =>
    rw [applied] at run
    simp at run
  | some out =>
    rw [applied] at run
    have same : settle cut ⟨out, takenAll cut rs h.live, h.times⟩ = g := Option.some.inj run
    subst same
    intro r member published
    have held := settle_fewer cut ⟨out, takenAll cut rs h.live, h.times⟩ r member
    exact Nat.lt_of_not_le fun below => ((mem_takenAll rs h.live).mp held).2 ⟨below, published⟩

/-- Every table with a live row through the cut is in the group or was flushed through it before. -/
def Complete (cut : Nat) (rs : List Row) (h : Head) : Prop :=
  ∀ q ∈ h.live.live, q.1 ≤ cut →
    (∃ r ∈ rs, r.1 = q.2) ∨ cut ≤ (h.tables q.2).catalog.hot.flushed

theorem complete_covers {db cut n : Nat} {rs : List Row} {h : Head} {out : Tables}
    (tails : AtCut cut rs) (run : rows db n rs h.tables = some out) (full : Complete cut rs h) :
    Covered cut ⟨out, h.live, h.times⟩ := by
  obtain ⟨inside, outside⟩ := reaches rs n h.tables out tails run
  intro q member below
  show cut ≤ (out q.2).catalog.hot.flushed
  by_cases listed : ∃ r ∈ rs, r.1 = q.2
  · obtain ⟨r, mine, same⟩ := listed
    rw [← same]
    exact Nat.le_of_eq (inside r mine).symm
  · rcases full q member below with found | before
    · exact absurd found listed
    · rw [outside q.2 (fun r mine same => listed ⟨r, mine, same⟩)]
      exact before

theorem absorbed_rootable (cut : Nat) (s : Tables) (live : Repr.Flush.State Nat)
    (times : List Nat) : Rootable cut ⟨s, live.absorb cut, above cut times⟩ := by
  refine ⟨fun r member => ?_, fun p member => ?_⟩
  · have kept : r ∈ live.live.filter (fun q => decide (cut < q.1)) := member
    exact of_decide_eq_true (List.mem_filter.mp kept).2
  · have kept : p ∈ times.filter (fun q => decide (cut < q)) := member
    exact of_decide_eq_true (List.mem_filter.mp kept).2

/-- A complete group. All its catalogs move, no live row or batch time through the cut is left, the
journal suffix is exact, and the live state no longer refuses a root through the cut. -/
theorem whole {db cut n : Nat} {rs : List Row} {h : Head} {out : Tables}
    {history : List (Positioned Nat)} (tails : AtCut cut rs)
    (run : rows db n rs h.tables = some out) (full : Complete cut rs h)
    (behind : h.live.absorbed < cut) (frozen : cut ≤ h.live.head)
    (reached : Reached Nat h.live history) :
    group db cut n rs h = some ⟨out, h.live.absorb cut, above cut h.times⟩ ∧
      Reached Nat (h.live.absorb cut) history ∧
      (h.live.absorb cut).live = tailAfter cut history ∧
      Rootable cut ⟨out, h.live.absorb cut, above cut h.times⟩ := by
  have covered := complete_covers tails run full
  have next : Reached Nat (h.live.absorb cut) history :=
    reached.absorb cut (Nat.le_of_lt behind) frozen (fun t => (out t).catalog.hot.flushed) covered
  refine ⟨?_, next, (Repr.Flush.live_is_suffix next).1,
    absorbed_rootable cut out h.live h.times⟩
  unfold group
  rw [run]
  have ready : (takenAll cut rs h.live).absorbed < cut ∧ Covered cut ⟨out, takenAll cut rs h.live, h.times⟩ :=
    ⟨by rw [takenAll_absorbed]; exact behind,
      Covered.fewer (fun _ member => ((mem_takenAll rs h.live).mp member).1) covered⟩
  have taken_whole : settle cut ⟨out, takenAll cut rs h.live, h.times⟩ = ⟨out, h.live.absorb cut, above cut h.times⟩ := by
    rw [settle_covered (h := ⟨out, takenAll cut rs h.live, h.times⟩) ready]
    exact congrArg (fun live => (⟨out, live, above cut h.times⟩ : Head)) (takenAll_absorb cut rs h.live)
  exact congrArg some taken_whole

/-- A partial group. A live row through the cut belongs to a table the rows do not publish and that is
not flushed through it. The published catalogs stand, the live rows are the ones there were less those
through the cut of the published tables, no batch time leaves, and a root through the cut is refused. -/
theorem partial_group {db cut n : Nat} {rs : List Row} {h : Head} {out : Tables}
    (tails : AtCut cut rs) (run : rows db n rs h.tables = some out)
    {q : Positioned Nat} (member : q ∈ h.live.live) (below : q.1 ≤ cut)
    (missing : ∀ r ∈ rs, r.1 ≠ q.2) (short : (h.tables q.2).catalog.hot.flushed < cut) :
    group db cut n rs h = some ⟨out, takenAll cut rs h.live, h.times⟩ ∧
      (∀ r, r ∈ (takenAll cut rs h.live).live ↔ r ∈ h.live.live ∧ ¬ (r.1 ≤ cut ∧ ∃ p ∈ rs, p.1 = r.2)) ∧
      ¬ Rootable cut ⟨out, takenAll cut rs h.live, h.times⟩ := by
  have waits : q ∈ (takenAll cut rs h.live).live :=
    (mem_takenAll rs h.live).mpr ⟨member, fun ⟨_, p, listed, same⟩ => missing p listed same⟩
  have still : ¬ Covered cut ⟨out, takenAll cut rs h.live, h.times⟩ := by
    intro covered
    have bound : cut ≤ (out q.2).catalog.hot.flushed := covered q waits below
    rw [(reaches rs n h.tables out tails run).2 q.2 missing] at bound
    exact Nat.not_lt_of_le bound short
  refine ⟨?_, fun r => mem_takenAll rs h.live, fun root => Nat.not_lt_of_le below (root.1 q waits)⟩
  unfold group
  rw [run]
  exact congrArg some
    (settle_waits (h := ⟨out, takenAll cut rs h.live, h.times⟩) fun ready => still ready.2)

/-! ## The two rows of a landing -/

section Landing

open SettlementFiles (Group)
open Repr.Catalog.Pages (Bytes Codec)

variable {M R : Type} (hash : Bytes → Nat) (cm : Codec M) (cr : Codec R)

/-- The rows of `SettlementFiles.Group`, in append order. -/
def landing (g : Group M R) : List Row := [g.materialEntry hash cm, g.receiptsEntry hash cr]

theorem landing_cut (g : Group M R) : AtCut g.window.upper (landing hash cm cr g) := by
  intro r member
  rcases List.mem_cons.mp member with first | rest
  · subst first
    exact ⟨g.window.flushed, rfl⟩
  · rcases List.mem_cons.mp rest with second | empty
    · subst second
      exact ⟨g.window.flushed, rfl⟩
    · exact absurd empty List.not_mem_nil

theorem landing_distinct (g : Group M R) : ((landing hash cm cr g).map Prod.fst).Nodup := by
  show [g.material.table, g.receipts.table].Nodup
  simp [g.tables]

end Landing

#print axioms independent
#print axioms pair
#print axioms projected
#print axioms reaches
#print axioms covered_iff
#print axioms folded
#print axioms landed_rows_left
#print axioms whole
#print axioms partial_group
#print axioms landing_cut
#print axioms landing_distinct

end RTDB.System.Compose.GroupCut
