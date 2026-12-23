import RTDB.Read.PageBuilder
import RTDB.System.Compose.StampedHistory

set_option autoImplicit false

/-!
# RTDB.Read.CatalogHistory

See spec/catalog.allium and spec/compaction.allium.

What the files of a table's catalog hold of its history, after flushes, compactions, erases, forks and restores.

A compaction does leave versions out. Under a horizon it drops each version that newer ones replaced at every instant before
the horizon (`compact/fate_step.rs`), and it drops what an erase covers. So the files do not hold every event, and no law can
say that they do. The law is `Holds`: each row of the files is an event, and an event that they lack is `Erased`, or was
`Replaced` before the first time that a read may ask for. From that time on the files then answer as the whole history
(`Holds.answers`).

* `standing`: the events that no newer erase of their entity takes. A read shows the greatest of them. An erase takes every
  older version of its entity, whatever cut the read asks for (`event_step::applies`), so nothing older appears in its place
  (`standing_shows`).
* `Catalogued`: how a catalog comes to be. A flush lists the pages of the runs that its leaves cut the new events into
  (`PageBuilder.Cuts`, link area `trie_insert`). A merge puts its outputs in the place of its inputs. A fork, and a restore in
  place, cap the files that they inherit. An erase by ledger and a drop of the table hide rows. The horizon rises.
* `Catalogued.holds` and `Catalogued.described`: its files hold the history, and their records describe it.
* `held_point_reads`, `held_scan_reads`: a point read of any files that hold the history and whose records describe it shows
  what the history shows, and so does a scan, of all entities or of some, whose pages `select_step.rs` `select` chose.
  `catalog_point_reads` and `catalog_scan_reads` say so of a catalog, and `recovered_point_reads` after a recovery.
* `held_with_tail`, `served_head`, `replayed_head`: a catalog and the pages of the tail that was replayed over it are such files.
* `prefix_grows`, `flush_window`: along a served history, each flush adds the events of its window.

## What stays an assumption

| Premise | Where it comes from |
| --- | --- |
| `flush.written` | Verus `trie_insert` proves `Cuts` of the listed leaves. Read: `write_nodes` writes the page of each leaf, and the live index holds the events of the window. |
| `merge.law` | Link `compaction_step`: `a_merge_stands_for_its_inputs`, from the conclusions of Verus `a_merged_row_goes_only_where_no_read_finds_it` and `every_row_is_written_or_left_for_a_true_reason`. Read: that the cells of a version tell what replaced it (`cells_tell_ahead`), which is the polygon calculator, and that the merge visits the versions of an entity newest first. |
| `merge.pages` | Link `compaction_step`: `a_dated_page_bounds_its_rows`, for a date from the cells. Verus `kept_date::kept` for a copied one. |
| `fork.late` | The horizon is at or below the time of every fork edge and restore point: pins and holds. |
| `served_head.cut` | `LiveLeaves.cuts`, from one insert for each frame (`replayed_head`). Verus `trie_insert` proves an insert. Read: the index is empty at the checkpoint, and each frame after it is inserted once, with its rows of the table. |
| `decoded` | A record opens to the pages that were written under it (`PageBytes.read`). |

A row without a position in a level-0 file may be split by the newer rows of its own time (`same_time_step.rs`). The rows of a
served history have positions and are never split. Runs that went to the cold archive are not in `listed`.
-/

namespace RTDB.Read.CatalogHistory

open RTDB.Read.FileReach
open RTDB.Read.PageBuilder
open RTDB.Read.DatedFile (closing closing_mono)
open RTDB.Repr.Catalog (TableCat Publication publish applied_live_membership)

/-! ## Erases -/

/-- A newer erase of its entity takes the event. -/
def Erased (erases : Event → Bool) (events : List Event) (e : Event) : Prop :=
  ∃ o ∈ events, erases o = true ∧ o.iid = e.iid ∧ e.order < o.order

def erasedBy (erases : Event → Bool) (events : List Event) (e : Event) : Bool :=
  events.any fun o => erases o && decide (o.iid = e.iid ∧ e.order < o.order)

theorem erasedBy_iff {erases : Event → Bool} {events : List Event} {e : Event} :
    erasedBy erases events e = true ↔ Erased erases events e := by
  simp only [erasedBy, Erased, List.any_eq_true, Bool.and_eq_true, decide_eq_true_eq]

/-- The events that stand after every erase of the history. An erase itself is no version. -/
def standing (erases : Event → Bool) (events : List Event) : List Event :=
  events.filter fun e => !erases e && !erasedBy erases events e

theorem mem_standing {erases : Event → Bool} {events : List Event} {e : Event} :
    e ∈ standing erases events ↔ e ∈ events ∧ erases e = false ∧ ¬ Erased erases events e := by
  have marked := erasedBy_iff (erases := erases) (events := events) (e := e)
  simp only [standing, List.mem_filter, Bool.and_eq_true, Bool.not_eq_true']
  constructor
  · rintro ⟨member, live, kept⟩
    refine ⟨member, live, fun gone => ?_⟩
    rw [marked.mpr gone] at kept
    cases kept
  · rintro ⟨member, live, kept⟩
    refine ⟨member, live, ?_⟩
    cases found : erasedBy erases events e with
    | false => rfl
    | true => exact (kept (marked.mp found)).elim

theorem Erased.mono {erases : Event → Bool} {few many : List Event} {e : Event} (sub : ∀ x ∈ few, x ∈ many)
    (gone : Erased erases few e) : Erased erases many e := by
  obtain ⟨o, member, marks, same, above⟩ := gone
  exact ⟨o, sub o member, marks, same, above⟩

/-- What takes a version takes every older version of the entity. -/
theorem Erased.older {erases : Event → Bool} {events : List Event} {o e : Event} (gone : Erased erases events o)
    (same : o.iid = e.iid) (before : e.order ≤ o.order) : Erased erases events e := by
  obtain ⟨p, member, marks, piid, above⟩ := gone
  exact ⟨p, member, marks, piid.trans same, Rank.lt_of_le_of_lt before above⟩

theorem newest_erase {erases : Event → Bool} {events : List Event} {e : Event} (gone : Erased erases events e) :
    ∃ o ∈ events, erases o = true ∧ o.iid = e.iid ∧ e.order < o.order ∧ ¬ Erased erases events o := by
  obtain ⟨o, member, marks, same, later⟩ := gone
  obtain ⟨t, tm, tp, most⟩ := greatest (fun p => erases p = true ∧ p.iid = e.iid) member ⟨marks, same⟩
  refine ⟨t, tm, tp.1, tp.2, Rank.lt_of_lt_of_le later (most o member ⟨marks, same⟩), ?_⟩
  rintro ⟨p, pm, pmarks, piid, above⟩
  exact Rank.not_lt.mpr (most p pm ⟨pmarks, piid.trans tp.2⟩) above

/-- **What a read shows after erases.** It shows an event exactly when the history without its erases would show it and no
newer erase takes it. No older version appears in the place of an erased one, because the erase took that too. -/
theorem standing_shows {erases : Event → Bool} {events : List Event} {e : Event} {valid cut : Int} :
    Current (standing erases events) e valid cut ↔
      Current events e valid cut ∧ erases e = false ∧ ¬ Erased erases events e := by
  constructor
  · rintro ⟨member, covers, most⟩
    obtain ⟨present, live, kept⟩ := mem_standing.mp member
    refine ⟨⟨present, covers, ?_⟩, live, kept⟩
    intro o om same oc
    refine Rank.not_lt.mp fun above => ?_
    have olive : erases o = false := by
      cases marks : erases o with
      | false => rfl
      | true => exact (kept ⟨o, om, marks, same, above⟩).elim
    have okept : ¬ Erased erases events o := fun gone => kept (gone.older same (Rank.le_of_lt above))
    exact Rank.not_lt.mpr (most o (mem_standing.mpr ⟨om, olive, okept⟩) same oc) above
  · rintro ⟨⟨present, covers, most⟩, live, kept⟩
    exact ⟨mem_standing.mpr ⟨present, live, kept⟩, covers, fun o om => most o (mem_standing.mp om).1⟩

/-! ## What files hold of a history -/

/-- At each instant of its valid time a newer version from before `floor` replaced the event. -/
def Replaced (events : List Event) (floor : Int) (e : Event) : Prop :=
  ∀ v, e.lo ≤ v → v < e.hi →
    ∃ o ∈ events, o.iid = e.iid ∧ o.lo ≤ v ∧ v < o.hi ∧ o.start < floor ∧ e.order < o.order

theorem Replaced.mono {few many : List Event} {low high : Int} {e : Event} (sub : ∀ x ∈ few, x ∈ many)
    (rises : low ≤ high) (gone : Replaced few low e) : Replaced many high e := by
  intro v lo hi
  obtain ⟨o, member, same, from_, to_, start, above⟩ := gone v lo hi
  exact ⟨o, sub o member, same, from_, to_, Int.lt_of_lt_of_le start rises, above⟩

/-- `rows` stand for `events` in every read from `floor` on. An erase goes only behind a newer one. -/
structure Holds (erases : Event → Bool) (floor : Int) (events rows : List Event) : Prop where
  real : ∀ x ∈ rows, x ∈ events
  lost : ∀ x ∈ events, x ∉ rows → Erased erases events x ∨ (erases x = false ∧ Replaced events floor x)

section Holds
variable {erases : Event → Bool} {floor : Int} {events rows : List Event}

/-- The rows hold an erase for every event that an erase took. -/
theorem Holds.erased (held : Holds erases floor events rows) {x : Event} :
    Erased erases rows x ↔ Erased erases events x := by
  constructor
  · exact fun gone => gone.mono held.real
  · intro gone
    obtain ⟨o, om, marks, same, later, last⟩ := newest_erase gone
    by_cases present : o ∈ rows
    · exact ⟨o, present, marks, same, later⟩
    · rcases held.lost o om present with taken | ⟨plain, _⟩
      · exact (last taken).elim
      · rw [marks] at plain
        cases plain

theorem Holds.current_is_held (held : Holds erases floor events rows) {t : Event} {valid cut : Int}
    (admitted : floor ≤ cut) (now : Current (standing erases events) t valid cut) : t ∈ rows := by
  obtain ⟨shown, _, kept⟩ := standing_shows.mp now
  apply Classical.byContradiction
  intro absent
  rcases held.lost t shown.1 absent with gone | ⟨_, replaced⟩
  · exact kept gone
  · obtain ⟨o, om, same, lo, hi, start, above⟩ := replaced valid shown.2.1.1 shown.2.1.2.1
    have begun : o.start ≤ cut := by omega
    exact Rank.not_lt.mpr (shown.2.2 o om same ⟨lo, hi, begun⟩) above

/-- **From the floor on, the rows answer as the whole history.** -/
theorem Holds.answers (held : Holds erases floor events rows) {valid cut : Int} (admitted : floor ≤ cut) (e : Event) :
    Current (standing erases rows) e valid cut ↔ Current (standing erases events) e valid cut := by
  refine answer_kept ?_ ?_ e
  · intro x member
    obtain ⟨present, live, kept⟩ := mem_standing.mp member
    exact mem_standing.mpr ⟨held.real x present, live, fun gone => kept (held.erased.mpr gone)⟩
  · intro t now
    obtain ⟨_, live, kept⟩ := standing_shows.mp now
    exact mem_standing.mpr ⟨held.current_is_held admitted now, live, fun gone => kept (held.erased.mp gone)⟩

theorem Holds.add (held : Holds erases floor events rows) {new next : List Event}
    (member : ∀ x, x ∈ next ↔ x ∈ rows ∨ x ∈ new) : Holds erases floor (events ++ new) next where
  real := fun x present => by
    rcases (member x).mp present with old | fresh
    · exact List.mem_append_left _ (held.real x old)
    · exact List.mem_append_right _ fresh
  lost := fun x written absent => by
    rcases List.mem_append.mp written with old | fresh
    · have more : ∀ y ∈ events, y ∈ events ++ new := fun y ym => List.mem_append_left _ ym
      rcases held.lost x old (fun present => absent ((member x).mpr (Or.inl present))) with gone | ⟨plain, gone⟩
      · exact Or.inl (gone.mono more)
      · exact Or.inr ⟨plain, gone.mono more (Int.le_refl _)⟩
    · exact (absent ((member x).mpr (Or.inr fresh))).elim

/-- **A merge.** Its outputs stand for its inputs by the same law, up to its own horizon. -/
theorem Holds.merge (held : Holds erases floor events rows) {limit : Int} {kept inputs outputs next : List Event}
    (within : limit ≤ floor) (split : ∀ x, x ∈ rows ↔ x ∈ kept ∨ x ∈ inputs) (law : Holds erases limit inputs outputs)
    (member : ∀ x, x ∈ next ↔ x ∈ kept ∨ x ∈ outputs) : Holds erases floor events next := by
  have read : ∀ y ∈ inputs, y ∈ events := fun y ym => held.real y ((split y).mpr (Or.inr ym))
  refine ⟨?_, ?_⟩
  · intro x present
    rcases (member x).mp present with stays | made
    · exact held.real x ((split x).mpr (Or.inl stays))
    · exact read x (law.real x made)
  · intro x written absent
    by_cases present : x ∈ rows
    · rcases (split x).mp present with stays | taken
      · exact (absent ((member x).mpr (Or.inl stays))).elim
      · rcases law.lost x taken (fun made => absent ((member x).mpr (Or.inr made))) with gone | ⟨plain, gone⟩
        · exact Or.inl (gone.mono read)
        · exact Or.inr ⟨plain, gone.mono read within⟩
    · exact held.lost x written present

theorem Holds.raise (held : Holds erases floor events rows) {later : Int} (rises : floor ≤ later) :
    Holds erases later events rows where
  real := held.real
  lost := fun x written absent => (held.lost x written absent).imp id
    fun gone => ⟨gone.1, gone.2.mono (fun _ ym => ym) rises⟩

/-- Rows that every read hides go from the history and from the files alike, if whatever accounts for a lost event stays. -/
theorem Holds.restrict (held : Holds erases floor events rows) (keep : Event → Bool)
    (still : ∀ x ∈ events, keep x = true → ∀ o ∈ events, o.iid = x.iid → x.order < o.order →
      (erases o = true ∨ (erases x = false ∧ o.start < floor)) → keep o = true) :
    Holds erases floor (events.filter keep) (rows.filter keep) where
  real := fun x present => by
    obtain ⟨old, stays⟩ := List.mem_filter.mp present
    exact List.mem_filter.mpr ⟨held.real x old, stays⟩
  lost := fun x written absent => by
    obtain ⟨old, stays⟩ := List.mem_filter.mp written
    rcases held.lost x old (fun present => absent (List.mem_filter.mpr ⟨present, stays⟩)) with gone | ⟨plain, gone⟩
    · obtain ⟨o, om, marks, same, above⟩ := gone
      exact Or.inl ⟨o, List.mem_filter.mpr ⟨om, still x old stays o om same above (Or.inl marks)⟩, marks, same, above⟩
    · refine Or.inr ⟨plain, fun v lo hi => ?_⟩
      obtain ⟨o, om, same, from_, to_, start, above⟩ := gone v lo hi
      exact ⟨o, List.mem_filter.mpr ⟨om, still x old stays o om same above (Or.inr ⟨plain, start⟩)⟩, same, from_, to_,
        start, above⟩

end Holds

/-! ## The catalog -/

/-- The pages written under a record, as a read sees them now. -/
abbrev Pages := RTDB.Repr.Catalog.File → List File

def rowsIn (put : Pages) (records : List RTDB.Repr.Catalog.File) : List Event := rowsOf (records.flatMap put)

theorem mem_rowsIn {put : Pages} {records : List RTDB.Repr.Catalog.File} {x : Event} :
    x ∈ rowsIn put records ↔ ∃ c ∈ records, ∃ f ∈ put c, x ∈ f.rows := by
  unfold rowsIn
  rw [mem_rowsOf]
  constructor
  · rintro ⟨f, member, has⟩
    obtain ⟨c, live, opened⟩ := List.mem_flatMap.mp member
    exact ⟨c, live, f, opened, has⟩
  · rintro ⟨c, live, f, opened, has⟩
    exact ⟨f, List.mem_flatMap.mpr ⟨c, live, opened⟩, has⟩

/-- The records that a publication retires, and those that it leaves. -/
def taken (catalog : TableCat) (pub : Publication) : List RTDB.Repr.Catalog.File :=
  catalog.live.filter fun c => decide (c.name ∈ pub.inputs)

def left (catalog : TableCat) (pub : Publication) : List RTDB.Repr.Catalog.File :=
  catalog.live.filter fun c => decide (c.name ∉ pub.inputs)

theorem mem_taken {catalog : TableCat} {pub : Publication} {c : RTDB.Repr.Catalog.File} :
    c ∈ taken catalog pub ↔ c ∈ catalog.live ∧ c.name ∈ pub.inputs := by
  simp only [taken, List.mem_filter, decide_eq_true_eq]

theorem mem_left {catalog : TableCat} {pub : Publication} {c : RTDB.Repr.Catalog.File} :
    c ∈ left catalog pub ↔ c ∈ catalog.live ∧ c.name ∉ pub.inputs := by
  simp only [left, List.mem_filter, decide_eq_true_eq]

/-- A cap hides the rows of the commits after `edge`. An erase of the parent applies through it. -/
def seen (erases : Event → Bool) (edge : Nat) (e : Event) : Bool := decide (e.order.position ≤ edge) || erases e

def capAt (keep : Event → Bool) (f : File) : File := { f with rows := f.rows.filter keep, capped := true }

def hide (gone : Event → Bool) (f : File) : File := { f with rows := f.rows.filter fun e => !gone e }

/-- A page that a merge wrote. It is not capped. A row that has a date is no erase, and the date passes the last time at which
the row is current: by the newer versions that the merge read, or by the date of the uncapped page that it came from. -/
def MergedPage (erases : Event → Bool) (top : Int) (inputs : List Event) (sources : List File) (f : File) : Prop :=
  ∃ rows date, page erases rows false date = some f ∧ ∀ d, date = some d → ∀ e ∈ rows, erases e = false ∧
    ((∀ v, e.lo ≤ v → v < e.hi → min (v + 1) (closing top (closers inputs e v)) ≤ d) ∨
      ∃ g ∈ sources, e ∈ g.rows ∧ g.capped = false ∧ ∃ d', g.date = some d' ∧ d' ≤ d)

/-- `Catalogued erases top put floor events catalog`: the catalog came to be over `events` by these steps, and a read may ask
for the times from `floor` on. -/
inductive Catalogued (erases : Event → Bool) (top : Int) : Pages → Int → List Event → TableCat → Prop where
  | start {put : Pages} {floor : Int} {catalog : TableCat} (empty : catalog.live = []) :
      Catalogued erases top put floor [] catalog
  | flush {put : Pages} {floor : Int} {events new : List Event} {catalog next : TableCat} {position : Nat}
      {pub : Publication} {file : RTDB.Repr.Catalog.File} {runs : List (List Event)}
      (before : Catalogued erases top put floor events catalog)
      (inputs : pub.inputs = []) (outputs : pub.outputs = [file]) (cut : Cuts runs new)
      (written : put file = runs.filterMap fun rows => page erases rows false none)
      (addressable : ∀ e ∈ new, erases e = true → Addressable e)
      (applied : publish catalog position pub = (next, .applied)) :
      Catalogued erases top put floor (events ++ new) next
  | merge {put : Pages} {floor limit : Int} {events : List Event} {catalog next : TableCat} {position : Nat}
      {pub : Publication} (before : Catalogued erases top put floor events catalog) (within : limit ≤ floor)
      (law : Holds erases limit (rowsIn put (taken catalog pub)) (rowsIn put pub.outputs))
      (pages : ∀ c ∈ pub.outputs, ∀ f ∈ put c,
        MergedPage erases top (rowsIn put (taken catalog pub)) ((taken catalog pub).flatMap put) f)
      (applied : publish catalog position pub = (next, .applied)) :
      Catalogued erases top put floor events next
  | fork {put after : Pages} {floor : Int} {events : List Event} {catalog child : TableCat} {edge : Nat}
      (before : Catalogued erases top put floor events catalog)
      (same : ∀ c, c ∈ child.live ↔ c ∈ catalog.live)
      (caps : ∀ c ∈ catalog.live, after c = (put c).map (capAt (seen erases edge)))
      (late : ∀ o ∈ events, edge < o.order.position → floor ≤ o.start) :
      Catalogued erases top after floor (events.filter (seen erases edge)) child
  | masked {put after : Pages} {floor : Int} {events : List Event} {catalog : TableCat} {gone : Event → Bool}
      (before : Catalogued erases top put floor events catalog)
      (hides : ∀ c ∈ catalog.live, after c = (put c).map (hide gone))
      (older : ∀ o x, gone o = true → o.iid = x.iid → x.order < o.order → erases x = false → gone x = true)
      (behind : ∀ o x, gone o = true → erases o = true → o.iid = x.iid → x.order < o.order → gone x = true) :
      Catalogued erases top after floor (events.filter fun e => !gone e) catalog
  | raise {put : Pages} {floor later : Int} {events : List Event} {catalog : TableCat}
      (before : Catalogued erases top put floor events catalog) (rises : floor ≤ later) :
      Catalogued erases top put later events catalog

section Catalogued
variable {erases : Event → Bool} {top : Int}

private theorem split_rows (put : Pages) (catalog : TableCat) (pub : Publication) (x : Event) :
    x ∈ rowsIn put catalog.live ↔ x ∈ rowsIn put (left catalog pub) ∨ x ∈ rowsIn put (taken catalog pub) := by
  simp only [mem_rowsIn]
  constructor
  · rintro ⟨c, live, rest⟩
    by_cases named : c.name ∈ pub.inputs
    · exact Or.inr ⟨c, mem_taken.mpr ⟨live, named⟩, rest⟩
    · exact Or.inl ⟨c, mem_left.mpr ⟨live, named⟩, rest⟩
  · rintro (⟨c, member, rest⟩ | ⟨c, member, rest⟩)
    · exact ⟨c, (mem_left.mp member).1, rest⟩
    · exact ⟨c, (mem_taken.mp member).1, rest⟩

private theorem published_rows (put : Pages) {catalog next : TableCat} {position : Nat} {pub : Publication}
    (applied : publish catalog position pub = (next, .applied)) (x : Event) :
    x ∈ rowsIn put next.live ↔ x ∈ rowsIn put (left catalog pub) ∨ x ∈ rowsIn put pub.outputs := by
  simp only [mem_rowsIn]
  constructor
  · rintro ⟨c, live, rest⟩
    rcases (applied_live_membership applied c).mp live with stays | made
    · exact Or.inl ⟨c, mem_left.mpr stays, rest⟩
    · exact Or.inr ⟨c, made, rest⟩
  · rintro (⟨c, member, rest⟩ | ⟨c, member, rest⟩)
    · exact ⟨c, (applied_live_membership applied c).mpr (Or.inl (mem_left.mp member)), rest⟩
    · exact ⟨c, (applied_live_membership applied c).mpr (Or.inr member), rest⟩

/-- The rows of pages that a map cut down. -/
private theorem mapped_rows {put after : Pages} {records : List RTDB.Repr.Catalog.File} {keep : Event → Bool}
    {change : File → File} (rows : ∀ f, (change f).rows = f.rows.filter keep)
    (maps : ∀ c ∈ records, after c = (put c).map change) (x : Event) :
    x ∈ rowsIn after records ↔ x ∈ (rowsIn put records).filter keep := by
  rw [List.mem_filter, mem_rowsIn, mem_rowsIn]
  constructor
  · rintro ⟨c, live, f, opened, has⟩
    rw [maps c live] at opened
    obtain ⟨g, gm, rfl⟩ := List.mem_map.mp opened
    rw [rows g] at has
    obtain ⟨old, stays⟩ := List.mem_filter.mp has
    exact ⟨⟨c, live, g, gm, old⟩, stays⟩
  · rintro ⟨⟨c, live, g, gm, old⟩, stays⟩
    refine ⟨c, live, change g, ?_, ?_⟩
    · rw [maps c live]
      exact List.mem_map_of_mem gm
    · rw [rows g]
      exact List.mem_filter.mpr ⟨old, stays⟩

theorem Holds.congr {floor : Int} {events rows same : List Event} (held : Holds erases floor events rows)
    (member : ∀ x, x ∈ same ↔ x ∈ rows) : Holds erases floor events same where
  real := fun x present => held.real x ((member x).mp present)
  lost := fun x written absent => held.lost x written fun present => absent ((member x).mpr present)

/-- **The files of a catalog stand for the history**, whatever flushes, merges, forks and erases made it. -/
theorem Catalogued.holds {put : Pages} {floor : Int} {events : List Event} {catalog : TableCat}
    (run : Catalogued erases top put floor events catalog) : Holds erases floor events (rowsIn put catalog.live) := by
  induction run with
  | @start put floor catalog empty =>
    refine ⟨fun x present => ?_, fun x written _ => (List.not_mem_nil written).elim⟩
    obtain ⟨c, live, _⟩ := mem_rowsIn.mp present
    rw [empty] at live
    exact (List.not_mem_nil live).elim
  | @flush put floor events new catalog next position pub file runs before inputs outputs cut written addressable applied ih =>
    refine ih.add fun x => ?_
    rw [published_rows put applied x, split_rows put catalog pub x]
    have none_ : x ∉ rowsIn put (taken catalog pub) := by
      intro present
      obtain ⟨c, member, _⟩ := mem_rowsIn.mp present
      have named := (mem_taken.mp member).2
      rw [inputs] at named
      exact List.not_mem_nil named
    have fresh : x ∈ rowsIn put pub.outputs ↔ x ∈ new := by
      rw [← cut_pages_keep (erases := erases) cut x, ← written, outputs, mem_rowsIn, mem_rowsOf]
      constructor
      · rintro ⟨c, member, rest⟩
        rw [List.mem_singleton.mp member] at rest
        exact rest
      · exact fun rest => ⟨file, List.mem_singleton_self file, rest⟩
    rw [fresh]
    constructor
    · rintro (stays | made)
      · exact Or.inl (Or.inl stays)
      · exact Or.inr made
    · rintro ((stays | gone) | made)
      · exact Or.inl stays
      · exact (none_ gone).elim
      · exact Or.inr made
  | @merge put floor limit events catalog next position pub before within law pages applied ih =>
    exact ih.merge within (split_rows put catalog pub) law (published_rows put applied)
  | @fork put after floor events catalog child edge before same caps late ih =>
    have cut := ih.restrict (seen erases edge) fun x _ stays o om _ above why => by
      rcases why with marks | ⟨_, start⟩
      · simp [seen, marks]
      · by_cases beyond : edge < o.order.position
        · have := late o om beyond
          omega
        · have low : o.order.position ≤ edge := Nat.not_lt.mp beyond
          simp [seen, low]
    refine cut.congr fun x => ?_
    rw [← mapped_rows (keep := seen erases edge) (change := capAt (seen erases edge)) (fun _ => rfl) caps x, mem_rowsIn, mem_rowsIn]
    constructor
    · rintro ⟨c, live, rest⟩
      exact ⟨c, (same c).mp live, rest⟩
    · rintro ⟨c, live, rest⟩
      exact ⟨c, (same c).mpr live, rest⟩
  | @masked put after floor events catalog gone before hides older behind ih =>
    have cut := ih.restrict (fun e => !gone e) fun x _ stays o _ same above why => by
      have kept : (!gone x) = true := stays
      show (!gone o) = true
      cases taken_ : gone o with
      | false => rfl
      | true =>
        have also : gone x = true := by
          rcases why with marks | ⟨plain, _⟩
          · exact behind o x taken_ marks same above
          · exact older o x taken_ same above plain
        simp [also] at kept
    exact cut.congr fun x => mapped_rows (keep := fun e => !gone e) (change := hide gone) (fun _ => rfl) hides x
  | raise before rises ih => exact ih.raise rises

/-- Erases are written over all time. -/
theorem Catalogued.addressable {put : Pages} {floor : Int} {events : List Event} {catalog : TableCat}
    (run : Catalogued erases top put floor events catalog) : ∀ e ∈ events, erases e = true → Addressable e := by
  induction run with
  | start empty => exact fun e member _ => (List.not_mem_nil member).elim
  | flush before inputs outputs cut written addressable applied ih =>
    intro e member marks
    rcases List.mem_append.mp member with old | fresh
    · exact ih e old marks
    · exact addressable e fresh marks
  | merge before within law pages applied ih => exact ih
  | fork before same caps late ih => exact fun e member marks => ih e (List.mem_filter.mp member).1 marks
  | masked before hides older behind ih => exact fun e member marks => ih e (List.mem_filter.mp member).1 marks
  | raise before rises ih => exact ih

/-- A dated page holds no erase. An erase stays with the undated rows (`fate_step::current_until`). -/
def Unmarked (erases : Event → Bool) (f : File) : Prop :=
  f.capped = false → ∀ d, f.date = some d → ∀ e ∈ f.rows, erases e = false

private theorem hidden_described {events : List Event} {gone : Event → Bool} {f : File}
    (described : Described events top f) (unmarked : Unmarked erases f) (real : ∀ e ∈ f.rows, e ∈ events)
    (older : ∀ o x, gone o = true → o.iid = x.iid → x.order < o.order → erases x = false → gone x = true) :
    Described (events.filter fun e => !gone e) top (hide gone f) where
  iids := fun e member => described.iids e (List.mem_filter.mp member).1
  valid := fun e member => described.valid e (List.mem_filter.mp member).1
  starts := fun e member => described.starts e (List.mem_filter.mp member).1
  dated := fun plain d dated e member v lo hi => by
    obtain ⟨old, stays⟩ := List.mem_filter.mp member
    have bound := described.dated plain d dated e old v lo hi
    have live := unmarked plain d dated e old
    have fewer := closing_mono (top := top) (seen := closers events e v)
      (all := closers (events.filter fun x => !gone x) e v) (fun t closes => by
        obtain ⟨o, ⟨om, same, from_, to_, above⟩, start⟩ := mem_closers.mp closes
        have kept : (!gone o) = true := by
          cases taken_ : gone o with
          | false => rfl
          | true =>
            have also := older o e taken_ same above live
            simp [also] at stays
        exact mem_closers.mpr ⟨o, ⟨List.mem_filter.mpr ⟨om, kept⟩, same, from_, to_, above⟩, start⟩)
    show min (v + 1) (closing top (closers (events.filter fun x => !gone x) e v)) ≤ d
    omega

/-- **The records of a catalog describe the history.** Their dates bound each row over all its versions, those that a merge
left out included. -/
theorem Catalogued.described {put : Pages} {floor : Int} {events : List Event} {catalog : TableCat}
    (run : Catalogued erases top put floor events catalog) :
    ∀ c ∈ catalog.live, ∀ f ∈ put c, Described events top f ∧ Unmarked erases f := by
  induction run with
  | start empty =>
    intro c live
    rw [empty] at live
    exact (List.not_mem_nil live).elim
  | @flush put floor events new catalog next position pub file runs before inputs outputs cut written addressable applied ih =>
    intro c live f opened
    rcases (applied_live_membership applied c).mp live with ⟨old, _⟩ | made
    · obtain ⟨described, unmarked⟩ := ih c old f opened
      exact ⟨described.more (fun x member => List.mem_append_left _ member), unmarked⟩
    · rw [outputs] at made
      rw [List.mem_singleton.mp made, written] at opened
      obtain ⟨rows, run, built⟩ := List.mem_filterMap.mp opened
      have fresh : ∀ e ∈ rows, e ∈ new := fun e member => (cut e).mpr ⟨rows, run, member⟩
      refine ⟨page_described built (fun e member => addressable e (fresh e member)) (fun _ d dated => by cases dated), ?_⟩
      obtain ⟨s, _, rfl⟩ := page_some built
      intro _ d dated
      have none_ : (none : Option Int) = some d := dated
      cases none_
  | @merge put floor limit events catalog next position pub before within law pages applied ih =>
    intro c live f opened
    rcases (applied_live_membership applied c).mp live with ⟨old, _⟩ | made
    · exact ih c old f opened
    · have held := before.holds
      have read : ∀ x ∈ rowsIn put (taken catalog pub), x ∈ events := fun x member =>
        held.real x ((split_rows put catalog pub x).mpr (Or.inr member))
      obtain ⟨rows, date, built, dates⟩ := pages c made f opened
      have rows_ : f.rows = rows := by
        obtain ⟨s, _, rfl⟩ := page_some built
        rfl
      have date_ : f.date = date := by
        obtain ⟨s, _, rfl⟩ := page_some built
        rfl
      have real : ∀ e ∈ rows, e ∈ events := fun e member =>
        read e (law.real e (mem_rowsIn.mpr ⟨c, made, f, opened, rows_.symm ▸ member⟩))
      constructor
      · refine page_described built (fun e member => before.addressable e (real e member)) ?_
        intro _ d dated e member v lo hi
        rcases (dates d dated e member).2 with own | ⟨g, source, has, plain, d', recorded, le⟩
        · exact ⟨closers (rowsIn put (taken catalog pub)) e v, closers_mono read, own v lo hi⟩
        · obtain ⟨r, retired, gm⟩ := List.mem_flatMap.mp source
          have origin := (ih r (mem_taken.mp retired).1 g gm).1
          exact ⟨closers events e v, fun _ closes => closes,
            Int.le_trans (origin.dated plain d' recorded e has v lo hi) le⟩
      · intro _ d dated e member
        rw [date_] at dated
        rw [rows_] at member
        exact (dates d dated e member).1
  | @fork put after floor events catalog child edge before same caps late ih =>
    intro c live f opened
    have there := (same c).mp live
    rw [caps c there] at opened
    obtain ⟨g, gm, rfl⟩ := List.mem_map.mp opened
    have described := (ih c there g gm).1
    refine ⟨{ iids := fun e member => described.iids e (List.mem_filter.mp member).1
              valid := fun e member => described.valid e (List.mem_filter.mp member).1
              starts := fun e member => described.starts e (List.mem_filter.mp member).1
              dated := fun plain => ?_ }, fun plain => ?_⟩
    · have no : true = false := plain
      cases no
    · have no : true = false := plain
      cases no
  | @masked put after floor events catalog gone before hides older behind ih =>
    intro c live f opened
    rw [hides c live] at opened
    obtain ⟨g, gm, rfl⟩ := List.mem_map.mp opened
    obtain ⟨described, unmarked⟩ := ih c live g gm
    have real : ∀ e ∈ g.rows, e ∈ events := fun e member =>
      before.holds.real e (mem_rowsIn.mpr ⟨c, live, g, gm, member⟩)
    exact ⟨hidden_described described unmarked real older,
      fun plain d dated e member => unmarked plain d dated e (List.mem_filter.mp member).1⟩
  | raise before rises ih => exact ih

/-- The records of the files that a catalog lists describe the history. -/
theorem Catalogued.records {put : Pages} {horizon : Int} {events : List Event} {catalog : TableCat}
    (run : Catalogued erases top put horizon events catalog) :
    ∀ f ∈ catalog.live.flatMap put, Described events top f ∧ Unmarked erases f := by
  intro f member
  obtain ⟨c, live, has⟩ := List.mem_flatMap.mp member
  exact run.described c live f has

/-- **A point read of files that hold the history shows what the history shows**, from the horizon on. It opens each file that
holds a row of the entity and passes the date and IID tests, and it applies the erases that it finds there. -/
theorem held_point_reads {files : List File} {horizon : Int} {events : List Event}
    (held : Holds erases horizon events (rowsOf files))
    (records : ∀ f ∈ files, Described events top f ∧ Unmarked erases f)
    {opened : List File} {floor valid cut : Int} {iid : Nat}
    (sub : ∀ f ∈ opened, f ∈ files)
    (opens : ∀ f ∈ files, (∃ e ∈ f.rows, e.iid = iid) → PointOpens f floor iid → f ∈ opened)
    (before : cut < top) (admitted : horizon ≤ cut) (fromValid : floor ≤ valid) (fromCut : floor ≤ cut)
    {e : Event} (asked : e.iid = iid) :
    Current (standing erases (rowsOf opened)) e valid cut ↔ Current (standing erases events) e valid cut := by
  have smaller := rows_sub sub
  have real : ∀ x ∈ rowsOf opened, x ∈ events := fun x member => held.real x (smaller x member)
  -- An erase of the entity is in an open file.
  have marked : ∀ o ∈ rowsOf files, erases o = true → o.iid = iid → o ∈ rowsOf opened := by
    intro o member marks same
    obtain ⟨f, fm, has⟩ := mem_rowsOf.mp member
    have bounds := (records f fm).1.iids o has
    rw [same] at bounds
    refine mem_rowsOf.mpr ⟨f, opens f fm ⟨o, has, same⟩ ⟨?_, bounds⟩, has⟩
    cases plain : f.capped with
    | true => exact Or.inl plain
    | false =>
      refine Or.inr fun d dated => ?_
      have clear := (records f fm).2 plain d dated o has
      rw [marks] at clear
      cases clear
  have erased : ∀ x, x.iid = iid → (Erased erases (rowsOf opened) x ↔ Erased erases events x) := by
    intro x same
    constructor
    · exact fun gone => gone.mono real
    · intro gone
      obtain ⟨o, om, marks, oiid, above⟩ := held.erased.mpr gone
      exact ⟨o, marked o om marks (oiid.trans same), marks, oiid, above⟩
  have reach : ∀ t, Current (standing erases events) t valid cut → t.iid = iid → t ∈ standing erases (rowsOf opened) := by
    intro t now same
    obtain ⟨shown, live, kept⟩ := standing_shows.mp now
    obtain ⟨f, fm, has⟩ := mem_rowsOf.mp (held.current_is_held admitted now)
    have bounds := (records f fm).1.iids t has
    rw [same] at bounds
    have present := mem_rowsOf.mpr ⟨f, opens f fm ⟨t, has, same⟩
      ⟨current_passes_date (records f fm).1 has shown before fromValid fromCut, bounds⟩, has⟩
    exact mem_standing.mpr ⟨present, live, fun gone => kept ((erased t same).mp gone)⟩
  have stands : ∀ x ∈ standing erases (rowsOf opened), x.iid = iid → x ∈ standing erases events := by
    intro x member same
    obtain ⟨present, live, kept⟩ := mem_standing.mp member
    exact mem_standing.mpr ⟨real x present, live, fun gone => kept ((erased x same).mpr gone)⟩
  constructor
  · rintro ⟨member, covers, most⟩
    refine ⟨stands e member asked, covers, ?_⟩
    intro o om same oc
    obtain ⟨t, now, tiid, above⟩ := shows_some om oc
    exact Rank.le_trans above (most t (reach t now (tiid.trans (same.trans asked))) (tiid.trans same) now.2.1)
  · intro now
    exact ⟨reach e now asked, now.2.1, fun o om same => now.2.2 o (stands o om (same.trans asked)) same⟩

/-- **A scan of files that hold the history shows what the history shows**, for each row that its filter `wanted` accepts and
each entity that it `asks` for. `least`, `decides`, `fresh` and `erasing` are `chosen` of `select_step.rs`, over the files that
may hold an asked entity (`eligible`). A page that starts too late to show anything is read all the same where it may erase a
match. `ordered` says that a version ranks above every event of its entity that starts before it. It says nothing of an erase that
starts later: one that takes only the commits before a bound ranks below versions that start before it. -/
theorem held_scan_reads {files : List File} {horizon : Int} {events : List Event}
    (held : Holds erases horizon events (rowsOf files))
    (records : ∀ f ∈ files, Described events top f ∧ Unmarked erases f) {eligible opened : List File}
    {lo hi since till valid cut oldest : Int} {asks : Nat → Prop} {content : File → Prop} {wanted : Event → Prop}
    {stale : Bool}
    (within : ∀ f ∈ eligible, f ∈ files)
    (holds : ∀ f ∈ files, (∃ x ∈ f.rows, asks x.iid) → f ∈ eligible)
    (sub : ∀ f ∈ opened, f ∈ eligible)
    (sound : ∀ f ∈ eligible, ∀ x ∈ f.rows, wanted x → content f)
    (least : ∀ m ∈ eligible, Shows m lo hi since till → content m → oldest ≤ m.startFrom)
    (decides : ∀ f ∈ eligible, Shows f lo hi since till → (content f ∨ Supersedes f.startTo oldest stale) → f ∈ opened)
    (fresh : ¬ stale = true → ∀ f ∈ opened, Shows f lo hi since till ∨ till ≤ f.startFrom)
    (erasing : opened ≠ [] → ∀ f ∈ eligible, (∃ o ∈ f.rows, erases o = true) → till ≤ f.startTo → f ∈ opened)
    (spans : ∀ o ∈ events, erases o = true → o.lo ≤ lo ∧ hi ≤ o.hi)
    (ordered : ∀ a ∈ events, ∀ b ∈ events, erases b = false → a.iid = b.iid → a.start < b.start → a.order < b.order)
    (before : cut < top) (admitted : horizon ≤ cut) (valids : lo ≤ valid ∧ valid < hi) (cuts : since ≤ cut ∧ cut < till)
    {e : Event} (want : wanted e) (asked : asks e.iid) :
    Current (standing erases (rowsOf opened)) e valid cut ↔ Current (standing erases events) e valid cut := by
  have real : ∀ x ∈ rowsOf opened, x ∈ events := fun x member =>
    held.real x (rows_sub (fun f fm => within f (sub f fm)) x member)
  constructor
  · intro now
    obtain ⟨member, covers, most⟩ := now
    obtain ⟨present, live, kept⟩ := mem_standing.mp member
    obtain ⟨m, mm, inside⟩ := mem_rowsOf.mp present
    have mine := real e present
    have starts := ((records m (within m (sub m mm))).1.starts e inside).1
    have covered : e.start ≤ cut := covers.2.2
    -- A page that shows something and holds a row of the entity as new as `e` is read.
    have read : ∀ f ∈ files, Shows f lo hi since till → ∀ x ∈ f.rows, x.iid = e.iid →
        e.start ≤ x.start → f ∈ opened := by
      intro f fm shown x has same newer
      have fits : f ∈ eligible := holds f fm ⟨x, has, same.symm ▸ asked⟩
      have ends := ((records f fm).1.starts x has).2
      refine decides f fits shown (Or.inr ?_)
      by_cases old : stale = true
      · exact Or.inl old
      · rcases fresh old m mm with showing | later
        · have low := least m (sub m mm) showing (sound m (sub m mm) e inside want)
          exact Or.inr (by omega)
        · have ended := cuts.2
          exact False.elim (by omega)
    have standing_ : ¬ Erased erases events e := by
      intro gone
      obtain ⟨o, om, marks, same, above⟩ := held.erased.mpr gone
      obtain ⟨f, fm, has⟩ := mem_rowsOf.mp om
      have stored := held.real o om
      have newer : e.start ≤ o.start := by
        refine Int.not_lt.mp fun older => ?_
        exact Rank.lt_asymm above (ordered o stored e mine live same older)
      refine kept ⟨o, mem_rowsOf.mpr ⟨f, ?_, has⟩, marks, same, above⟩
      have bounds := (records f fm).1.starts o has
      by_cases late : till ≤ o.start
      · exact erasing (List.ne_nil_of_mem mm) f (holds f fm ⟨o, has, same.symm ▸ asked⟩) ⟨o, has, marks⟩ (by omega)
      · refine read f fm ?_ o has same newer
        cases plain : f.capped with
        | true => exact Or.inl plain
        | false =>
          have wide := (records f fm).1.valid o has
          have span := spans o stored marks
          refine Or.inr ⟨by omega, by omega, by omega, fun d dated => ?_⟩
          have clear := (records f fm).2 plain d dated o has
          rw [marks] at clear
          cases clear
    refine ⟨mem_standing.mpr ⟨mine, live, standing_⟩, covers, ?_⟩
    intro o om same oc
    obtain ⟨t, shown, tiid, above⟩ := shows_some om oc
    obtain ⟨current, tlive, tkept⟩ := standing_shows.mp shown
    refine Rank.le_trans above ?_
    by_cases older : t.start < e.start
    · exact Rank.le_of_lt (ordered t current.1 e mine live (tiid.trans same) older)
    · obtain ⟨f, fm, has⟩ := mem_rowsOf.mp (held.current_is_held admitted shown)
      have opens := read f fm (current_shows (records f fm).1 has current before valids cuts) t has (tiid.trans same)
        (Int.not_lt.mp older)
      exact most t (mem_standing.mpr ⟨mem_rowsOf.mpr ⟨f, opens, has⟩, tlive, fun gone => tkept (gone.mono real)⟩)
        (tiid.trans same) current.2.1
  · intro now
    obtain ⟨current, live, kept⟩ := standing_shows.mp now
    obtain ⟨f, fm, has⟩ := mem_rowsOf.mp (held.current_is_held admitted now)
    have fits : f ∈ eligible := holds f fm ⟨e, has, asked⟩
    have opens := decides f fits (current_shows (records f fm).1 has current before valids cuts)
      (Or.inl (sound f fits e has want))
    exact ⟨mem_standing.mpr ⟨mem_rowsOf.mpr ⟨f, opens, has⟩, live, fun gone => kept (gone.mono real)⟩, current.2.1,
      fun o om => current.2.2 o (real o (mem_standing.mp om).1)⟩

/-- A point read of the catalog. -/
theorem catalog_point_reads {put : Pages} {horizon : Int} {events : List Event} {catalog : TableCat}
    (run : Catalogued erases top put horizon events catalog) {opened : List File} {floor valid cut : Int} {iid : Nat}
    (sub : ∀ f ∈ opened, f ∈ catalog.live.flatMap put)
    (opens : ∀ f ∈ catalog.live.flatMap put, (∃ e ∈ f.rows, e.iid = iid) → PointOpens f floor iid → f ∈ opened)
    (before : cut < top) (admitted : horizon ≤ cut) (fromValid : floor ≤ valid) (fromCut : floor ≤ cut)
    {e : Event} (asked : e.iid = iid) :
    Current (standing erases (rowsOf opened)) e valid cut ↔ Current (standing erases events) e valid cut :=
  held_point_reads run.holds run.records sub opens before admitted fromValid fromCut asked

/-- A scan of the catalog. -/
theorem catalog_scan_reads {put : Pages} {horizon : Int} {events : List Event} {catalog : TableCat}
    (run : Catalogued erases top put horizon events catalog) {eligible opened : List File}
    {lo hi since till valid cut oldest : Int} {asks : Nat → Prop} {content : File → Prop} {wanted : Event → Prop}
    {stale : Bool}
    (within : ∀ f ∈ eligible, f ∈ catalog.live.flatMap put)
    (holds : ∀ f ∈ catalog.live.flatMap put, (∃ x ∈ f.rows, asks x.iid) → f ∈ eligible)
    (sub : ∀ f ∈ opened, f ∈ eligible)
    (sound : ∀ f ∈ eligible, ∀ x ∈ f.rows, wanted x → content f)
    (least : ∀ m ∈ eligible, Shows m lo hi since till → content m → oldest ≤ m.startFrom)
    (decides : ∀ f ∈ eligible, Shows f lo hi since till → (content f ∨ Supersedes f.startTo oldest stale) → f ∈ opened)
    (fresh : ¬ stale = true → ∀ f ∈ opened, Shows f lo hi since till ∨ till ≤ f.startFrom)
    (erasing : opened ≠ [] → ∀ f ∈ eligible, (∃ o ∈ f.rows, erases o = true) → till ≤ f.startTo → f ∈ opened)
    (spans : ∀ o ∈ events, erases o = true → o.lo ≤ lo ∧ hi ≤ o.hi)
    (ordered : ∀ a ∈ events, ∀ b ∈ events, erases b = false → a.iid = b.iid → a.start < b.start → a.order < b.order)
    (before : cut < top) (admitted : horizon ≤ cut) (valids : lo ≤ valid ∧ valid < hi) (cuts : since ≤ cut ∧ cut < till)
    {e : Event} (want : wanted e) (asked : asks e.iid) :
    Current (standing erases (rowsOf opened)) e valid cut ↔ Current (standing erases events) e valid cut :=
  held_scan_reads run.holds run.records within holds sub sound least decides fresh erasing spans ordered before admitted
    valids cuts want asked

/-! ## The catalog and the tail after it -/

/-- The pages of the replayed tail. They have no cap and no date. -/
def tailPages (erases : Event → Bool) (runs : List (List Event)) : List File :=
  runs.filterMap fun rows => page erases rows false none

/-- **Files that hold the history, with pages of the later events, hold the longer history**, and the records describe it. The
pages are cut from the later events as a flush cuts them (`PageBuilder.Cuts`). -/
theorem held_with_tail {files : List File} {horizon : Int} {events new : List Event} {runs : List (List Event)}
    (held : Holds erases horizon events (rowsOf files))
    (records : ∀ f ∈ files, Described events top f ∧ Unmarked erases f) (cut : Cuts runs new)
    (addressable : ∀ e ∈ new, erases e = true → Addressable e) :
    Holds erases horizon (events ++ new) (rowsOf (files ++ tailPages erases runs)) ∧
      ∀ f ∈ files ++ tailPages erases runs, Described (events ++ new) top f ∧ Unmarked erases f := by
  refine ⟨held.add fun x => ?_, fun f member => ?_⟩
  · have kept : x ∈ rowsOf (tailPages erases runs) ↔ x ∈ new := cut_pages_keep cut x
    unfold rowsOf at kept ⊢
    rw [List.flatMap_append, List.mem_append]
    exact or_congr_right kept
  · rcases List.mem_append.mp member with old | fresh
    · obtain ⟨described, unmarked⟩ := records f old
      exact ⟨described.more fun x present => List.mem_append_left _ present, unmarked⟩
    · obtain ⟨rows, chunk, built⟩ := List.mem_filterMap.mp fresh
      refine ⟨page_described built
        (fun e inRows => addressable e ((cut e).mpr ⟨rows, chunk, inRows⟩)) (fun _ d dated => by cases dated), ?_⟩
      obtain ⟨s, _, rfl⟩ := page_some built
      intro _ d dated
      have none_ : (none : Option Int) = some d := dated
      cases none_

end Catalogued

/-! ## After a recovery -/

open RTDB.System.Multi.RecoveredImage (Material)

private theorem same_pages {opens put : Pages} : ∀ records : List RTDB.Repr.Catalog.File,
    (∀ c ∈ records, opens c = put c) → records.flatMap opens = records.flatMap put
  | [], _ => rfl
  | c :: rest, same => by
    rw [List.flatMap_cons, List.flatMap_cons, same c (List.mem_cons_self ..),
      same_pages rest fun x member => same x (List.mem_cons_of_mem _ member)]

theorem listed_pages {opens put : Pages} {m : Material} (decoded : ∀ c ∈ m.catalog.hot.live, opens c = put c) :
    listed opens m = m.catalog.hot.live.flatMap put := same_pages _ decoded

/-- **A point read of a recovered checkpoint** shows what the events under its cut show. -/
theorem recovered_point_reads {erases : Event → Bool} {top : Int} {put opens : Pages} {horizon : Int}
    {events : List Event} {m : Material} (run : Catalogued erases top put horizon events m.catalog.hot)
    (decoded : ∀ c ∈ m.catalog.hot.live, opens c = put c) {opened : List File} {floor valid cut : Int} {iid : Nat}
    (sub : ∀ f ∈ opened, f ∈ listed opens m)
    (reaches : ∀ f ∈ listed opens m, (∃ e ∈ f.rows, e.iid = iid) → PointOpens f floor iid → f ∈ opened)
    (before : cut < top) (admitted : horizon ≤ cut) (fromValid : floor ≤ valid) (fromCut : floor ≤ cut)
    {e : Event} (asked : e.iid = iid) :
    Current (standing erases (rowsOf opened)) e valid cut ↔ Current (standing erases events) e valid cut := by
  rw [listed_pages decoded] at sub reaches
  exact catalog_point_reads run sub reaches before admitted fromValid fromCut asked

/-! ## The events of a served history -/

open RTDB.System.Compose
open RTDB.System.Compose.StampedHistory (batchFrames eventsOf)

variable {V : Type}

/-- The rank of an erase at `position`. One whose `bound` is its own position takes every version before it, those of its own
batch too. One with a lower `bound` takes the versions of the commits before `bound`. `Core.Temporal.History` lowers an
erase in the same way. -/
def eraseRank (bound position ordinal : Nat) : Rank := if bound < position then ⟨bound, 0⟩ else ⟨position, ordinal⟩

/-- The erases of `table` in a frame, one for each entity that they name. -/
def erasuresOf (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (f : RTDB.Core.Framed V) : List Event :=
  match f.stored.entry with
  | .batch b => b.ops.zipIdx.flatMap fun x =>
      match x.1 with
      | .erase scope bound =>
        if scope.table = table then
          scope.iids.map fun iid => ⟨iidOf iid, RTDB.Repr.Span.all.lower, RTDB.Repr.Span.all.upper, b.t,
            eraseRank bound f.pos x.2⟩
        else []
      | _ => []
  | _ => []

theorem erasure_spans_all_time (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (f : RTDB.Core.Framed V) :
    ∀ o ∈ erasuresOf iidOf table f, Addressable o := by
  unfold erasuresOf
  cases f.stored.entry with
  | batch b =>
    try dsimp only
    intro o member
    obtain ⟨_op, _, made⟩ := List.mem_flatMap.mp member
    dsimp only at made
    split at made
    · split at made
      · obtain ⟨_, _, rfl⟩ := List.mem_map.mp made
        exact ⟨Int.le_refl _, Int.le_refl _⟩
      · cases made
    · cases made
  | _ =>
    intro o member
    simp at member

/-- What a frame stores of a table: its versions and its erases. -/
def storedOf (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (f : RTDB.Core.Framed V) : List Event :=
  eventsOf iidOf table f ++ erasuresOf iidOf table f

/-- The events of one table through position `n`, erases included. -/
def prefixEvents (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) (n : Nat) :
    List Event :=
  (batchFrames (h.take n)).flatMap (storedOf iidOf table)

/-- The events of the window `(n, m]`, which the flush at `m` writes. -/
def windowEvents (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) (n m : Nat) :
    List Event :=
  (batchFrames ((h.take m).drop n)).flatMap (storedOf iidOf table)

/-- The erases of a whole history. -/
def erasesIn (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) (e : Event) : Bool :=
  decide (e ∈ (batchFrames h).flatMap (erasuresOf iidOf table))

theorem erases_span_all_time (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) :
    ∀ e, erasesIn iidOf table h e = true → Addressable e := by
  intro e marks
  obtain ⟨f, _, member⟩ := List.mem_flatMap.mp (of_decide_eq_true marks)
  exact erasure_spans_all_time iidOf table f e member

theorem batchFrames_append : ∀ a b : List (Database.Slot V), batchFrames (a ++ b) = batchFrames a ++ batchFrames b
  | [], b => rfl
  | none :: rest, b => by
    simp only [List.cons_append, batchFrames]
    exact batchFrames_append rest b
  | some f :: rest, b => by
    simp only [List.cons_append, batchFrames]
    rw [batchFrames_append rest b]
    by_cases batch : f.stored.entry.isBatch = true
    · rw [ite_eq_left batch, ite_eq_left batch, List.cons_append]
    · rw [ite_eq_right batch, ite_eq_right batch]

theorem prefix_grows (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) {n m : Nat}
    (later : n ≤ m) : prefixEvents iidOf table h m = prefixEvents iidOf table h n ++ windowEvents iidOf table h n m := by
  have parts : h.take n ++ (h.take m).drop n = h.take m := by
    have whole := List.take_append_drop n (h.take m)
    rw [List.take_take, Nat.min_eq_left later] at whole
    exact whole
  unfold prefixEvents windowEvents
  rw [← List.flatMap_append, ← batchFrames_append, parts]

/-- **A flush of a served history** takes the catalog from the cut `n` to the cut `m`. -/
theorem flush_window (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) {h : List (Database.Slot V)} {n m : Nat}
    (later : n ≤ m) {top floor : Int} {put : Pages} {catalog next : TableCat} {position : Nat} {pub : Publication}
    {file : RTDB.Repr.Catalog.File} {runs : List (List Event)}
    (before : Catalogued (erasesIn iidOf table h) top put floor (prefixEvents iidOf table h n) catalog)
    (inputs : pub.inputs = []) (outputs : pub.outputs = [file]) (cut : Cuts runs (windowEvents iidOf table h n m))
    (written : put file = runs.filterMap fun rows => page (erasesIn iidOf table h) rows false none)
    (applied : publish catalog position pub = (next, .applied)) :
    Catalogued (erasesIn iidOf table h) top put floor (prefixEvents iidOf table h m) next := by
  rw [prefix_grows iidOf table h later]
  exact before.flush inputs outputs cut written (fun e _ marks => erases_span_all_time iidOf table h e marks) applied

/-- **What a serving head reads.** The catalog covers the history through `n`, and the pages of the replayed tail are cut from the
events of `(n, m]`. Together they hold the history through `m`, and their records describe it, which is what
`held_point_reads` and `held_scan_reads` take. -/
theorem served_head (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) {h : List (Database.Slot V)} {n m : Nat}
    (later : n ≤ m) {top floor : Int} {put : Pages} {catalog : TableCat} {runs : List (List Event)}
    (run : Catalogued (erasesIn iidOf table h) top put floor (prefixEvents iidOf table h n) catalog)
    (cut : Cuts runs (windowEvents iidOf table h n m)) :
    Holds (erasesIn iidOf table h) floor (prefixEvents iidOf table h m)
        (rowsOf (catalog.live.flatMap put ++ tailPages (erasesIn iidOf table h) runs)) ∧
      ∀ f ∈ catalog.live.flatMap put ++ tailPages (erasesIn iidOf table h) runs,
        Described (prefixEvents iidOf table h m) top f ∧ Unmarked (erasesIn iidOf table h) f := by
  rw [prefix_grows iidOf table h later]
  exact held_with_tail run.holds run.records cut fun e _ marks => erases_span_all_time iidOf table h e marks

/-- The leaves of the live index of a head that replayed `frames` over an empty index, one insert for each frame.
`grown` is what Verus `trie_insert` proves of an insert and of the leaves that a walk lists: the old rows and the new ones. -/
inductive LiveLeaves (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) :
    List (RTDB.Core.Framed V) → List (List Event) → Prop where
  | empty : LiveLeaves iidOf table [] []
  | insert {frames : List (RTDB.Core.Framed V)} {runs next : List (List Event)} (f : RTDB.Core.Framed V)
      (before : LiveLeaves iidOf table frames runs)
      (grown : ∀ x, (∃ run ∈ next, x ∈ run) ↔ (∃ run ∈ runs, x ∈ run) ∨ x ∈ storedOf iidOf table f) :
      LiveLeaves iidOf table (frames ++ [f]) next

/-- The leaves cut the events of the frames that were replayed. -/
theorem LiveLeaves.cuts {iidOf : RTDB.Core.Iid → Nat} {table : RTDB.Core.TableRef} {frames : List (RTDB.Core.Framed V)}
    {runs : List (List Event)} (live : LiveLeaves iidOf table frames runs) :
    Cuts runs (frames.flatMap (storedOf iidOf table)) := by
  induction live with
  | empty =>
    intro x
    constructor
    · intro member
      cases member
    · rintro ⟨_, member, _⟩
      cases member
  | insert f _ grown ih =>
    intro x
    rw [grown x, List.flatMap_append, List.mem_append, ← ih x, List.flatMap_cons, List.flatMap_nil, List.append_nil]

/-- **What a serving head reads, from the frames that it replayed**: `served_head`, where each frame of the window `(n, m]`
was inserted once into an index that was empty at `n`. -/
theorem replayed_head (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) {h : List (Database.Slot V)} {n m : Nat}
    (later : n ≤ m) {top floor : Int} {put : Pages} {catalog : TableCat} {runs : List (List Event)}
    (run : Catalogued (erasesIn iidOf table h) top put floor (prefixEvents iidOf table h n) catalog)
    (live : LiveLeaves iidOf table (batchFrames ((h.take m).drop n)) runs) :
    Holds (erasesIn iidOf table h) floor (prefixEvents iidOf table h m)
        (rowsOf (catalog.live.flatMap put ++ tailPages (erasesIn iidOf table h) runs)) ∧
      ∀ f ∈ catalog.live.flatMap put ++ tailPages (erasesIn iidOf table h) runs,
        Described (prefixEvents iidOf table h m) top f ∧ Unmarked (erasesIn iidOf table h) f :=
  served_head iidOf table later run live.cuts

theorem eraseRank_low (bound position ordinal : Nat) : (eraseRank bound position ordinal).position ≤ position := by
  unfold eraseRank
  split
  · exact Nat.le_of_lt (by assumption)
  · exact Nat.le_refl _

/-- An erase of a frame starts at the time of the frame, ranks no higher than its commit, and spans all time. -/
theorem erasure_stamps (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (f : RTDB.Core.Framed V) :
    ∀ o ∈ erasuresOf iidOf table f, o.start = StampedHistory.frameTime f ∧ o.order.position ≤ f.pos ∧
      o.lo = RTDB.Repr.Span.all.lower ∧ o.hi = RTDB.Repr.Span.all.upper := by
  unfold erasuresOf StampedHistory.frameTime
  cases f.stored.entry with
  | batch b =>
    try dsimp only
    intro o member
    obtain ⟨_op, _, made⟩ := List.mem_flatMap.mp member
    dsimp only at made
    split at made
    · split at made
      · obtain ⟨_, _, rfl⟩ := List.mem_map.mp made
        exact ⟨rfl, eraseRank_low _ _ _, rfl, rfl⟩
      · cases made
    · cases made
  | _ =>
    intro o member
    simp at member

/-- What a frame stores starts at its time and ranks no higher than its commit. Its versions rank at its commit. -/
theorem stored_stamps (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (f : RTDB.Core.Framed V) {e : Event}
    (member : e ∈ storedOf iidOf table f) :
    e.start = StampedHistory.frameTime f ∧ e.order.position ≤ f.pos ∧
      (e ∉ erasuresOf iidOf table f → e.order.position = f.pos) := by
  rcases List.mem_append.mp member with version | erase
  · obtain ⟨start, rank⟩ := StampedHistory.stamps iidOf table f e version
    exact ⟨start, Nat.le_of_eq rank, fun _ => rank⟩
  · obtain ⟨start, rank, _⟩ := erasure_stamps iidOf table f e erase
    exact ⟨start, rank, fun no => (no erase).elim⟩

private theorem earlier_frame {frames : List (RTDB.Core.Framed V)}
    (rises : frames.Pairwise fun a b => StampedHistory.frameTime a ≤ StampedHistory.frameTime b ∧ a.pos < b.pos) :
    ∀ f ∈ frames, ∀ g ∈ frames, StampedHistory.frameTime f < StampedHistory.frameTime g → f.pos < g.pos := by
  induction frames with
  | nil =>
    intro f member
    cases member
  | cons first rest ih =>
    obtain ⟨below, later⟩ := List.pairwise_cons.mp rises
    intro f fm g gm before
    rcases List.mem_cons.mp fm with rfl | fr
    · rcases List.mem_cons.mp gm with rfl | gr
      · exact (Int.lt_irrefl _ before).elim
      · exact (below g gr).2
    · rcases List.mem_cons.mp gm with rfl | gr
      · exact (Int.lt_irrefl _ (Int.lt_of_lt_of_le before (below f fr).1)).elim
      · exact ih later f fr g gr before

/-- **A served history is ordered as a scan needs**, whatever bounds its erases have. The times of its batches do not fall and
their positions rise. Two batches may share a time (`StampedHistory.served_monotone` gives more). -/
theorem served_ordered (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) {h : List (Database.Slot V)}
    (rises : (batchFrames h).Pairwise fun a b =>
      StampedHistory.frameTime a ≤ StampedHistory.frameTime b ∧ a.pos < b.pos) (n : Nat) :
    ∀ a ∈ prefixEvents iidOf table h n, ∀ b ∈ prefixEvents iidOf table h n, erasesIn iidOf table h b = false →
      a.iid = b.iid → a.start < b.start → a.order < b.order := by
  have within : ∀ f ∈ batchFrames (h.take n), f ∈ batchFrames h := by
    intro f member
    have parts := batchFrames_append (h.take n) (h.drop n)
    rw [List.take_append_drop] at parts
    rw [parts]
    exact List.mem_append_left _ member
  intro a am b bm plain _ before
  obtain ⟨f, fm, af⟩ := List.mem_flatMap.mp am
  obtain ⟨g, gm, bg⟩ := List.mem_flatMap.mp bm
  obtain ⟨astart, arank, _⟩ := stored_stamps iidOf table f af
  obtain ⟨bstart, _, exact_⟩ := stored_stamps iidOf table g bg
  have version : b ∉ erasuresOf iidOf table g := fun erase =>
    of_decide_eq_false plain (List.mem_flatMap.mpr ⟨g, within g gm, erase⟩)
  have brank := exact_ version
  rw [astart, bstart] at before
  have lower := earlier_frame rises f (within f fm) g (within g gm) before
  exact Rank.lt_def.mpr (Or.inl (by omega))

/-- Every erase of a served history spans the times of a scan. -/
theorem served_spans (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) {lo hi : Int}
    (low : RTDB.Repr.Span.all.lower ≤ lo) (high : hi ≤ RTDB.Repr.Span.all.upper) (n : Nat) :
    ∀ o ∈ prefixEvents iidOf table h n, erasesIn iidOf table h o = true → o.lo ≤ lo ∧ hi ≤ o.hi := by
  intro o _ marks
  obtain ⟨f, _, member⟩ := List.mem_flatMap.mp (of_decide_eq_true marks)
  obtain ⟨_, _, first, last⟩ := erasure_stamps iidOf table f o member
  rw [first, last]
  exact ⟨low, high⟩

/-! ## 64-bit times -/

/-- Both ends of the event are values of a stored 64-bit field (`Timestamp(i64)`, microseconds). -/
def Stored64 (e : Event) : Prop := ∃ lo hi : Int64, e.lo = lo.toInt ∧ e.hi = hi.toInt

/-- **An event decoded from 64-bit fields is addressable**, so also every erasing one. -/
theorem decoded_addressable {e : Event} (stored : Stored64 e) : Addressable e := by
  obtain ⟨lo, hi, low, high⟩ := stored
  have least := lo.le_toInt
  have most := hi.toInt_lt
  unfold Addressable
  rw [low, high]
  simp only [RTDB.Repr.Span.all]
  omega

/-! ## Controls -/

/-- One version, replaced at 20. A merge with the horizon 30 leaves it out. -/
def replacedVersion : Event := ⟨1, 0, 1000, 10, ⟨1, 0⟩⟩
def newerVersion : Event := ⟨1, 0, 1000, 20, ⟨2, 0⟩⟩

/-- The files then do not hold every event, so `Holds` cannot be equality, and a read before the horizon shows the lack. -/
theorem a_read_below_the_horizon_misses_a_version :
    Holds (fun _ => false) 30 [replacedVersion, newerVersion] [newerVersion] ∧
      Current [replacedVersion, newerVersion] replacedVersion 15 15 ∧ replacedVersion ∉ [newerVersion] := by
  refine ⟨⟨fun x member => List.mem_cons_of_mem _ member, ?_⟩, ⟨List.mem_cons_self .., ⟨by decide, by decide, by decide⟩, ?_⟩,
    ?_⟩
  · intro x written absent
    rcases List.mem_cons.mp written with same | later
    · refine Or.inr ⟨rfl, fun v lo hi => ⟨newerVersion, List.mem_cons_of_mem _ (List.mem_cons_self ..), ?_⟩⟩
      rw [same] at lo hi ⊢
      exact ⟨rfl, lo, hi, by decide, by decide⟩
    · exact (absent later).elim
  · intro o member _ covers
    rcases List.mem_cons.mp member with same | later
    · exact Rank.le_of_eq (congrArg Event.order same)
    · rw [List.mem_singleton.mp later] at covers
      exact absurd covers.2.2 (by decide)
  · intro member
    exact absurd (congrArg Event.order (List.mem_singleton.mp member)) (by decide)

/-- An erase at 30 in commit 5 that takes only the commits before 3, and a version of commit 4 that it leaves. -/
def boundedErase : Event := ⟨1, 0, 1000, 30, ⟨3, 0⟩⟩
def laterVersion : Event := ⟨1, 0, 1000, 20, ⟨4, 0⟩⟩

/-- Control: the version starts first and ranks higher. So an order over every pair of events is false of such a history,
while the premise `ordered` of a scan holds, and the version stays. -/
theorem a_bounded_erase_breaks_the_whole_order :
    (∀ a ∈ [laterVersion, boundedErase], ∀ b ∈ [laterVersion, boundedErase], decide (b = boundedErase) = false →
        a.iid = b.iid → a.start < b.start → a.order < b.order) ∧
      laterVersion.start < boundedErase.start ∧ ¬ laterVersion.order < boundedErase.order ∧
      ¬ Erased (fun e => decide (e = boundedErase)) [laterVersion, boundedErase] laterVersion := by
  refine ⟨?_, by decide, by decide, ?_⟩
  · intro a am b bm plain _ before
    rcases List.mem_cons.mp bm with rfl | erase
    · rcases List.mem_cons.mp am with rfl | other
      · exact absurd before (by decide)
      · rw [List.mem_singleton.mp other]
        decide
    · rw [List.mem_singleton.mp erase] at plain
      exact absurd plain (by decide)
  · rintro ⟨o, member, marks, _, above⟩
    rw [of_decide_eq_true marks] at above
    exact absurd above (by decide)

#print axioms standing_shows
#print axioms Holds.answers
#print axioms Catalogued.holds
#print axioms Catalogued.described
#print axioms catalog_point_reads
#print axioms catalog_scan_reads
#print axioms recovered_point_reads
#print axioms flush_window
#print axioms served_head
#print axioms served_ordered

end RTDB.Read.CatalogHistory
