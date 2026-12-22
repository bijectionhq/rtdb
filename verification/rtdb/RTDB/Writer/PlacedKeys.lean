import Std

/-!
Placed rows are keyed alike by the decision and by staging (SHARD-v1 §7, §11 F5).

Source, bound in `shells/placed-row-keys.json`:
- `fold-persisted/src/live/transaction/placement.rs` `row_iid`: a row's iid is `TableIids::of(id)` at `Home`, else
  `TableIids::at(place_of(class, locality), id)`, where the locality value is `_id` for a table placed by id and the
  put's locality column otherwise; with no cells a table placed by another column is refused `PLACEMENT_LOCALITY`.
  `TransactionBuffer::{put, delete}` stage at `row_iid` under the buffer's class, the one `declare_placement` (from
  `Effect::Place`) declared, else the base's.
- `tx/src/transact/candidate.rs`: `key_placed` refuses a delete or erase by `_id` alone of a table placed by another
  column and otherwise notes `row_iid` under the arm's class, else the head's; `place` refuses a table the arm has
  touched, and `write`, `delete_at` and `erase` touch the table they push an effect for.
- `tx/src/transact/db_writer.rs`: `Reads::note_keyed` leaves the row keyed at the iid it was given whenever it
  accepts; `Reads::entity_iid` reads the noted iid, else `row_iid` under the head catalog's class with no cells; and
  `stage_over` declares an `Effect::Place`'s placement on the buffer, and stages a `DeletePlaced` at its own iid.

The link area `row_placing` binds `rowIid` and `keyPlaced` to `value/src/id/placing.rs`, which both derivations call.

Ids, places and iids are opaque; a table's iid derivation is a pair of functions.
-/

namespace RTDB.Writer.PlacedKeys

/-- One table's `PlacementClass`; `place` is `LineageKeys::place_of(class, ·)`. -/
inductive Placement (Id Place : Type) where
  | home
  | byId (place : Id → Place)
  | byColumn (column : Nat) (place : Id → Place)

/-- One table's iids: `TableIids::of` and `TableIids::at`. -/
structure Iids (Id Place Iid : Type) where
  home : Id → Iid
  placed : Place → Id → Iid

/-- A put's cells, as keying reads them: its `_id`, and each column's locality value (`none` where the value is
absent, null or of a type no id takes). -/
structure Cells (Id : Type) where
  id : Id
  locality : Nat → Option Id

variable {Id Place Iid : Type}

/-- `row_iid`; `none` is its `PLACEMENT_LOCALITY` refusal. -/
def rowIid (iids : Iids Id Place Iid) : Placement Id Place → Id → Option (Cells Id) → Option Iid
  | .home, id, _ => some (iids.home id)
  | .byId place, id, _ => some (iids.placed (place id) id)
  | .byColumn column place, id, cells =>
    match cells.bind fun written => written.locality column with
    | some locality => some (iids.placed (place locality) id)
    | none => none

/-- `key_placed`: `some none` where it notes nothing (a home table), `some (some iid)` where it notes `iid`, `none`
where it refuses. -/
def keyPlaced (iids : Iids Id Place Iid) : Placement Id Place → Id → Option (Cells Id) → Option (Option Iid)
  | .home, _, _ => some none
  | .byId place, id, cells => (rowIid iids (.byId place) id cells).map some
  | .byColumn column place, id, cells =>
    match cells with
    | none => none
    | some _ => (rowIid iids (.byColumn column place) id cells).map some

/-- `Reads::entity_iid`: the iid the decision noted, else `row_iid` under the head's class with no cells. -/
def entityIid (iids : Iids Id Place Iid) (headClass : Placement Id Place) (noted : Option Iid) (id : Id) :
    Option Iid :=
  match noted with
  | some iid => some iid
  | none => rowIid iids headClass id none

/-- `TransactionBuffer::put`: the iid of the put's `_id` under the buffer's class, with its cells. -/
def stagePut (iids : Iids Id Place Iid) (placement : Placement Id Place) (cells : Cells Id) : Option Iid :=
  rowIid iids placement cells.id (some cells)

/-- `TransactionBuffer::delete`: the iid of `id` under the buffer's class, with no cells. -/
def stageDelete (iids : Iids Id Place Iid) (placement : Placement Id Place) (id : Id) : Option Iid :=
  rowIid iids placement id none

/-- A put of `id` with `cells` is read by the decision and staged at one iid. `keyed.or noted` is the row's noted
iid after `note_keyed` accepts `keyed`. A home table's class is the head's (an arm declares only a placed class) and
its rows are never noted. The decision keys and the buffer stages under the same class. -/
theorem a_put_is_read_and_staged_at_one_iid {iids : Iids Id Place Iid} {placement headClass : Placement Id Place}
    {id : Id} {cells : Cells Id} {keyed noted : Option Iid}
    (named : cells.id = id)
    (homeClass : placement = .home → headClass = .home ∧ noted = none)
    (keying : keyPlaced iids placement id (some cells) = some keyed) :
    entityIid iids headClass (keyed.or noted) id = stagePut iids placement cells := by
  subst named
  cases placement with
  | home =>
    obtain ⟨rfl, rfl⟩ := homeClass rfl
    simp [keyPlaced] at keying
    subst keying
    simp [entityIid, stagePut, rowIid, Option.or]
  | byId place =>
    simp [keyPlaced, rowIid] at keying
    subst keying
    simp [entityIid, stagePut, rowIid, Option.or]
  | byColumn column place =>
    cases found : cells.locality column with
    | none => simp [keyPlaced, rowIid, found] at keying
    | some locality =>
      simp [keyPlaced, rowIid, found] at keying
      subst keying
      simp [entityIid, stagePut, rowIid, Option.or, found]

/-- A delete by `_id` of a home table's row or of a row of a table placed by id is read and staged at one iid. -/
theorem a_delete_by_id_is_read_and_staged_at_one_iid {iids : Iids Id Place Iid}
    {placement headClass : Placement Id Place} {id : Id} {keyed noted : Option Iid}
    (homeClass : placement = .home → headClass = .home ∧ noted = none)
    (keying : keyPlaced iids placement id none = some keyed) :
    entityIid iids headClass (keyed.or noted) id = stageDelete iids placement id := by
  cases placement with
  | home =>
    obtain ⟨rfl, rfl⟩ := homeClass rfl
    simp [keyPlaced] at keying
    subst keying
    simp [entityIid, stageDelete, rowIid, Option.or]
  | byId place =>
    simp [keyPlaced, rowIid] at keying
    subst keying
    simp [entityIid, stageDelete, rowIid, Option.or]
  | byColumn column place => simp [keyPlaced] at keying

/-- A delete or erase by `_id` alone of a table placed by another column is refused by the decision, and staging
could not take its place either. -/
theorem a_delete_by_id_alone_of_a_column_placed_table_is_refused (iids : Iids Id Place Iid) (column : Nat)
    (place : Id → Place) (id : Id) :
    keyPlaced iids (.byColumn column place) id none = none ∧
      stageDelete iids (.byColumn column place) id = none :=
  ⟨rfl, rfl⟩

/-- At N = 1 nothing is placed: the decision notes nothing, and it reads and stages every row at `TableIids::of`. -/
theorem at_home_both_are_table_iids_of (iids : Iids Id Place Iid) (id : Id) (cells : Option (Cells Id)) :
    keyPlaced iids .home id cells = some none ∧ entityIid iids .home none id = some (iids.home id) ∧
      rowIid iids .home id cells = some (iids.home id) :=
  ⟨rfl, rfl, rfl⟩

/-- The arm's ops, by the table each names. -/
inductive Op where
  | place (table : Nat)
  | row (table : Nat)

/-- The effects of one record, by the table each names. -/
inductive Effect where
  | place (table : Nat)
  | row (table : Nat)

/-- `Candidate::execute` over `place` (refused for a table the arm touched) and the row writes (`write`, `delete_at`,
`erase`), each of which pushes its effect and touches its table. -/
def execute (touched : List Nat) : List Op → Option (List Effect)
  | [] => some []
  | .place table :: ops =>
    if table ∈ touched then none else (execute touched ops).map (Effect.place table :: ·)
  | .row table :: ops => (execute (table :: touched) ops).map (Effect.row table :: ·)

/-- Every `Effect::Place` of a table precedes every row effect of that table: `seen` is the tables a row effect
already named. -/
def PlaceFirst : List Nat → List Effect → Prop
  | _, [] => True
  | seen, .place table :: rest => table ∉ seen ∧ PlaceFirst seen rest
  | seen, .row table :: rest => PlaceFirst (table :: seen) rest

theorem an_arm_places_a_table_before_its_rows (ops : List Op) :
    ∀ (touched : List Nat) (effects : List Effect), execute touched ops = some effects →
      PlaceFirst touched effects := by
  induction ops with
  | nil =>
    intro touched effects executed
    simp only [execute] at executed
    cases executed
    simp [PlaceFirst]
  | cons op ops ih =>
    intro touched effects executed
    cases op with
    | place table =>
      by_cases inTouched : table ∈ touched
      · simp [execute, inTouched] at executed
      · cases rest : execute touched ops with
        | none => simp [execute, inTouched, rest] at executed
        | some effects' =>
          simp [execute, inTouched, rest] at executed
          subst executed
          simp only [PlaceFirst]
          exact ⟨inTouched, ih touched effects' rest⟩
    | row table =>
      cases rest : execute (table :: touched) ops with
      | none => simp [execute, rest] at executed
      | some effects' =>
        simp [execute, rest] at executed
        subst executed
        simp only [PlaceFirst]
        exact ih (table :: touched) effects' rest

/-- A record whose arm started untouched places each table before its rows. -/
theorem a_record_places_a_table_before_its_rows {ops : List Op} {effects : List Effect}
    (executed : execute [] ops = some effects) : PlaceFirst [] effects :=
  an_arm_places_a_table_before_its_rows ops [] effects executed

/-- A row effect `Candidate::write` pushes: a put with its cells, a delete by `_id`, or a delete at an iid. -/
inductive RowEffect (Key Index : Type) where
  | put (cells : Cells Key)
  | delete (id : Key)
  | deletePlaced (id : Key) (iid : Index)

/-- The delete `Candidate::write` splits off a put at its TTL's expiry: for a table placed by a column other than
`_id`, `Effect::DeletePlaced` at `Reads::entity_iid` (the iid the decision keyed the row at); otherwise
`Effect::Delete` by `_id`, as before. `none` is `entity_iid`'s refusal. -/
def ttlDelete (iids : Iids Id Place Iid) (placement headClass : Placement Id Place) (noted : Option Iid) (id : Id) :
    Option (RowEffect Id Iid) :=
  match placement with
  | .home => some (.delete id)
  | .byId _ => some (.delete id)
  | .byColumn _ _ => (entityIid iids headClass noted id).map (.deletePlaced id)

/-- `stage_over`'s row arms: a put and a delete through the buffer's `row_iid`, a `DeletePlaced` at its own iid. -/
def stageEffect (iids : Iids Id Place Iid) (placement : Placement Id Place) : RowEffect Id Iid → Option Iid
  | .put cells => stagePut iids placement cells
  | .delete id => stageDelete iids placement id
  | .deletePlaced _ iid => some iid

/-- A TTL put the decision keyed is staged, and the delete `write` splits off it at the expiry stages at the same
iid, so it never fails staging with `PLACEMENT_LOCALITY`. `keyed.or noted` is the row's noted iid after `key_placed`
keyed the put, which precedes `write`. -/
theorem a_ttl_delete_is_staged_where_its_put_was {iids : Iids Id Place Iid}
    {placement headClass : Placement Id Place} {id : Id} {cells : Cells Id} {keyed noted : Option Iid}
    (named : cells.id = id)
    (homeClass : placement = .home → headClass = .home ∧ noted = none)
    (keying : keyPlaced iids placement id (some cells) = some keyed) :
    ∃ iid, stagePut iids placement cells = some iid ∧
      ∃ effect, ttlDelete iids placement headClass (keyed.or noted) id = some effect ∧
        stageEffect iids placement effect = some iid := by
  have same := a_put_is_read_and_staged_at_one_iid named homeClass keying
  subst named
  cases placement with
  | home => exact ⟨iids.home cells.id, rfl, .delete cells.id, rfl, rfl⟩
  | byId place => exact ⟨iids.placed (place cells.id) cells.id, rfl, .delete cells.id, rfl, rfl⟩
  | byColumn column place =>
    cases found : cells.locality column with
    | none => simp [keyPlaced, rowIid, found] at keying
    | some locality =>
      have staged : stagePut iids (.byColumn column place) cells = some (iids.placed (place locality) cells.id) := by
        simp [stagePut, rowIid, found]
      rw [staged] at same
      refine ⟨iids.placed (place locality) cells.id, staged,
        .deletePlaced cells.id (iids.placed (place locality) cells.id), ?_, rfl⟩
      simp [ttlDelete, same]

/-- The delete is `Effect::Delete` by `_id` for a home table and a table placed by id, so at N = 1 a TTL put encodes
and stages as before; for a table placed by another column a delete by `_id` would be refused at staging. -/
theorem a_ttl_delete_by_id_is_today_s_unless_placed_by_a_column (iids : Iids Id Place Iid)
    (headClass : Placement Id Place) (noted : Option Iid) (id : Id) (place : Id → Place) (column : Nat) :
    ttlDelete iids .home headClass noted id = some (.delete id) ∧
      ttlDelete iids (.byId place) headClass noted id = some (.delete id) ∧
      stageEffect iids (.byColumn column place) (.delete id) = none :=
  ⟨rfl, rfl, rfl⟩

/-- `Candidate::key_placed_erase`: the row's noted iid after keying an erase, `none` where it refuses. A home
table's row and one of a table placed by id are keyed as `key_placed` keys them with no cells. A row of a table placed
by another column is keyed at the place of the locality value an `Op::ErasePlaced` names (`note_placed`, which refuses
a second iid), else only where an earlier write of the decision keyed it. -/
def keyPlacedErase [DecidableEq Iid] (iids : Iids Id Place Iid) (placement : Placement Id Place) (id : Id)
    (locality : Option Id) (noted : Option Iid) : Option (Option Iid) :=
  match placement with
  | .home => (keyPlaced iids .home id none).map (·.or noted)
  | .byId place => (keyPlaced iids (.byId place) id none).map (·.or noted)
  | .byColumn _ place =>
    match locality with
    | some value =>
      let iid := iids.placed (place value) id
      match noted with
      | none => some (some iid)
      | some held => if held = iid then some (some iid) else none
    | none => if noted.isSome then some noted else none

/-- The erase `Candidate::erase` pushes: `Effect::EraseIid` at `Reads::entity_iid` for a table placed by another
column, `Effect::Erase` by `_id` otherwise. -/
inductive EraseEffect (Key Index : Type) where
  | erase (id : Key)
  | eraseIid (iid : Index)

def eraseEffect (iids : Iids Id Place Iid) (placement headClass : Placement Id Place) (noted : Option Iid) (id : Id) :
    Option (EraseEffect Id Iid) :=
  match placement with
  | .home => some (.erase id)
  | .byId _ => some (.erase id)
  | .byColumn _ _ => (entityIid iids headClass noted id).map .eraseIid

/-- `stage_over`'s erase arms: `TransactionBuffer::erase` at `row_iid` with no cells, `erase_iid` at its iid. -/
def stageErase (iids : Iids Id Place Iid) (placement : Placement Id Place) : EraseEffect Id Iid → Option Iid
  | .erase id => stageDelete iids placement id
  | .eraseIid iid => some iid

/-- An `Op::ErasePlaced` naming a column-placed row's locality value stages its erase at the iid its put staged. -/
theorem an_erase_placed_stages_where_the_put_did [DecidableEq Iid] {iids : Iids Id Place Iid} {column : Nat}
    {place : Id → Place} {headClass : Placement Id Place} {id : Id} {cells : Cells Id} {value : Id}
    {noted keyed : Option Iid} (named : cells.id = id) (located : cells.locality column = some value)
    (keying : keyPlacedErase iids (.byColumn column place) id (some value) noted = some keyed) :
    ∃ effect, eraseEffect iids (.byColumn column place) headClass keyed id = some effect ∧
      stageErase iids (.byColumn column place) effect = stagePut iids (.byColumn column place) cells := by
  have staged : stagePut iids (.byColumn column place) cells = some (iids.placed (place value) id) := by
    subst named
    simp [stagePut, rowIid, located]
  have noted' : keyed = some (iids.placed (place value) id) := by
    cases noted with
    | none =>
      simp only [keyPlacedErase] at keying
      cases keying
      rfl
    | some held =>
      simp only [keyPlacedErase] at keying
      split at keying
      · cases keying
        rfl
      · cases keying
  subst noted'
  exact ⟨.eraseIid (iids.placed (place value) id), rfl, staged.symm⟩

/-- An `Op::Erase` by `_id` that follows a put of the same request erases at the iid the put keyed and staged. -/
theorem an_erase_after_a_put_stages_where_the_put_did [DecidableEq Iid] {iids : Iids Id Place Iid} {column : Nat}
    {place : Id → Place} {headClass : Placement Id Place} {id : Id} {cells : Cells Id} {keyed : Option Iid}
    {noted : Option Iid} (named : cells.id = id)
    (putKeying : keyPlaced iids (.byColumn column place) id (some cells) = some keyed)
    (keying : keyPlacedErase iids (.byColumn column place) id none (keyed.or noted) = some (keyed.or noted)) :
    ∃ effect, eraseEffect iids (.byColumn column place) headClass (keyed.or noted) id = some effect ∧
      stageErase iids (.byColumn column place) effect = stagePut iids (.byColumn column place) cells := by
  have same := a_put_is_read_and_staged_at_one_iid (headClass := headClass) (noted := noted) named
    (fun home => by cases home) putKeying
  cases read : entityIid iids headClass (keyed.or noted) id with
  | none =>
    have refused : stagePut iids (.byColumn column place) cells = none := by rw [← same, read]
    subst named
    cases found : cells.locality column with
    | none => simp [keyPlaced, rowIid, found] at putKeying
    | some value => simp [stagePut, rowIid, found] at refused
  | some iid =>
    refine ⟨.eraseIid iid, by simp [eraseEffect, read], ?_⟩
    show some iid = stagePut iids (.byColumn column place) cells
    rw [← same, read]

/-- An erase by `_id` alone of a column-placed row no earlier write of the decision keyed is refused. -/
theorem an_unkeyed_erase_by_id_of_a_column_placed_row_is_refused [DecidableEq Iid] (iids : Iids Id Place Iid)
    (column : Nat) (place : Id → Place) (id : Id) :
    keyPlacedErase iids (.byColumn column place) id none none = none :=
  rfl

/-- A home table's erase, and one of a table placed by id, is `Effect::Erase` by `_id`, staged where the row's put
staged; at N = 1 every erase stages as before. -/
theorem an_erase_by_id_is_today_s_unless_placed_by_a_column {iids : Iids Id Place Iid}
    {placement headClass : Placement Id Place} {id : Id} {cells : Cells Id} {noted : Option Iid}
    (named : cells.id = id) (notColumn : ∀ column place, placement ≠ .byColumn column place) :
    eraseEffect iids placement headClass noted id = some (.erase id) ∧
      stageErase iids placement (.erase id) = stagePut iids placement cells := by
  subst named
  cases placement with
  | home => exact ⟨rfl, rfl⟩
  | byId place => exact ⟨rfl, rfl⟩
  | byColumn column place => exact absurd rfl (notColumn column place)

end RTDB.Writer.PlacedKeys
