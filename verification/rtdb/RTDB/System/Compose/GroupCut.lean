import RTDB.System.Compose.TableCuts
import RTDB.System.Multi.SettlementFiles

set_option autoImplicit false

/-!
See spec/writer.allium.

Recovery of one flush group: one publication per table, one cut for the live rows.

`RecoveredImage.change` folds the catalog of one table. A group publishes several tables over the same
window, each at its own log position. Read into one catalog, its second row is refused, because the
first moved the flushed position. Here each row meets the catalog of the table it names (`row`), as
`BoundedCatalog::published_table` routes a `Publish`, and the live rows are absorbed at the cut once
every table that still holds one through the cut is flushed through it (`settle`), as `absorbed` in
`rust/crates/fold-persisted/src/head.rs` decides after each `Publish`.

* `independent`: rows of distinct tables that each apply to the starting catalogs all apply, and no
  table's row moves another table.
* `projected`: the fold at one table is the fold of that table's own rows. A source of one table
  computes this when it reads the other tables' rows without effect.
* `folded`: deciding absorption after every row equals folding all rows and deciding once at the cut.
* `whole`: a group that covers every table with a live row through the cut absorbs at the cut, and the
  live state no longer refuses a root there (`Rootable`).
* `partial_group`: with one such table missing, the published catalogs stand, every live row and batch
  time stays, and a root through the cut is refused.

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

/-- The absorption decision after the catalogs of `h` became `s`. -/
noncomputable def settleWith (cut : Nat) (h : Head) (s : Tables) : Head :=
  settle cut ⟨s, h.live, h.times⟩

/-- One row, then the absorption decision: production's step for one `Publish`. -/
noncomputable def step (db cut n : Nat) (r : Row) (h : Head) : Option Head :=
  (row db n r h.tables).map (settleWith cut h)

noncomputable def steps (db cut : Nat) : Nat → List Row → Head → Option Head
  | _, [], h => some h
  | n, r :: rs, h => (step db cut n r h).bind (steps db cut (n + 1) rs)

/-- All rows of a group, then one absorption decision at its cut. -/
noncomputable def group (db cut n : Nat) (rs : List Row) (h : Head) : Option Head :=
  (rows db n rs h.tables).map (settleWith cut h)

/-- An early decision is repeated by a later one when coverage is kept. -/
theorem settle_again {cut : Nat} {s u : Tables} (h : Head)
    (kept : Covered cut ⟨s, h.live, h.times⟩ → Covered cut ⟨u, h.live, h.times⟩) :
    settleWith cut (settleWith cut h s) u = settleWith cut h u := by
  by_cases ready : h.live.absorbed < cut ∧ Covered cut ⟨s, h.live, h.times⟩
  · have early : settleWith cut h s = ⟨s, h.live.absorb cut, above cut h.times⟩ :=
      settle_covered (h := ⟨s, h.live, h.times⟩) ready
    have final : settleWith cut h u = ⟨u, h.live.absorb cut, above cut h.times⟩ :=
      settle_covered (h := ⟨u, h.live, h.times⟩) ⟨ready.1, kept ready.2⟩
    rw [early, final]
    exact settle_waits (h := ⟨u, h.live.absorb cut, above cut h.times⟩)
      fun again => Nat.lt_irrefl cut again.1
  · have early : settleWith cut h s = ⟨s, h.live, h.times⟩ :=
      settle_waits (h := ⟨s, h.live, h.times⟩) ready
    rw [early]
    rfl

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

private theorem steps_settled {db cut : Nat} (h : Head) :
    ∀ (rs : List Row) (n : Nat) (s : Tables), AtCut cut rs →
      steps db cut n rs (settleWith cut h s) = (rows db n rs s).map (settleWith cut h)
  | [], _, _, _ => rfl
  | r :: rs, n, s, tails => by
    have tables : (settleWith cut h s).tables = s := settle_tables cut ⟨s, h.live, h.times⟩
    show ((row db n r (settleWith cut h s).tables).map
        (settleWith cut (settleWith cut h s))).bind (steps db cut (n + 1) rs) =
      ((row db n r s).bind (rows db (n + 1) rs)).map (settleWith cut h)
    rw [tables]
    cases stepped : row db n r s with
    | none => rfl
    | some next =>
      obtain ⟨m, applied, same⟩ := row_some stepped
      obtain ⟨lower, tail⟩ := tails r List.mem_cons_self
      subst same
      show steps db cut (n + 1) rs (settleWith cut (settleWith cut h s) (put s r.1 m)) =
        (rows db (n + 1) rs (put s r.1 m)).map (settleWith cut h)
      rw [settle_again h (Covered.put (flushed tail applied))]
      exact steps_settled h rs (n + 1) _
        (fun q member => tails q (List.mem_cons_of_mem r member))

/-- Production decides after every row. For a nonempty group that is one decision after all of them. -/
theorem folded {db cut n : Nat} {r : Row} {rs : List Row} (h : Head) (tails : AtCut cut (r :: rs)) :
    steps db cut n (r :: rs) h = group db cut n (r :: rs) h := by
  show ((row db n r h.tables).map (settleWith cut h)).bind (steps db cut (n + 1) rs) =
    ((row db n r h.tables).bind (rows db (n + 1) rs)).map (settleWith cut h)
  cases row db n r h.tables with
  | none => rfl
  | some next =>
    exact steps_settled h rs (n + 1) next
      (fun q member => tails q (List.mem_cons_of_mem r member))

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

/-- A complete group. All its catalogs move, the live rows and batch times through the cut leave
together, the journal suffix is exact, and the live state no longer refuses a root through the cut. -/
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
  exact congrArg some
    (settle_covered (h := ⟨out, h.live, h.times⟩) ⟨behind, covered⟩)

/-- A partial group. A live row through the cut belongs to a table the rows do not publish and that is
not flushed through it. The published catalogs stand, no live row or batch time leaves, and a root
through the cut is refused. -/
theorem partial_group {db cut n : Nat} {rs : List Row} {h : Head} {out : Tables}
    (tails : AtCut cut rs) (run : rows db n rs h.tables = some out)
    {q : Positioned Nat} (member : q ∈ h.live.live) (below : q.1 ≤ cut)
    (missing : ∀ r ∈ rs, r.1 ≠ q.2) (short : (h.tables q.2).catalog.hot.flushed < cut) :
    group db cut n rs h = some ⟨out, h.live, h.times⟩ ∧
      ¬ Rootable cut ⟨out, h.live, h.times⟩ := by
  have still : ¬ Covered cut ⟨out, h.live, h.times⟩ := by
    intro covered
    have bound : cut ≤ (out q.2).catalog.hot.flushed := covered q member below
    rw [(reaches rs n h.tables out tails run).2 q.2 missing] at bound
    exact Nat.not_lt_of_le bound short
  refine ⟨?_, fun root => Nat.not_lt_of_le below (root.1 q member)⟩
  unfold group
  rw [run]
  exact congrArg some
    (settle_waits (h := ⟨out, h.live, h.times⟩) fun ready => still ready.2)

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
#print axioms whole
#print axioms partial_group
#print axioms landing_cut
#print axioms landing_distinct

end RTDB.System.Compose.GroupCut
