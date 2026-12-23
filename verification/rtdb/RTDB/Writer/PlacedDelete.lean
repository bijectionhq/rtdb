import RTDB.Writer.PlacedKeys

set_option linter.unusedVariables false

/-!
A placed row is deleted at its place (SHARD-v1 §7 iid row, §6.1, V6, §11 F5).

Source, bound in `shells/placed-row-keys.json`:
- `tx/src/transact/keyed_row.rs` `note` (`noteKeyed`, link area `keyed_row`), which `Reads::note_keyed` applies: the first write of a row keys it at the iid it
  names; a later write at the same iid keeps it there, a put marking the row live and a delete marking it deleted; a put
  at another iid is admitted once, only after a delete at the keyed iid, and vacates it; any other second iid is
  refused `PLACEMENT_LOCALITY`.
- `tx/src/transact/candidate.rs` `key_placed_delete` (`keyPlacedDelete`): a home table's row and one of a table placed
  by id are keyed as `key_placed` keys them (nothing for a home row, `row_iid` under `PlacedWrite::Other` for a table
  placed by id) and deleted by `_id`; a row of a table placed by another column is keyed, as a delete, at the place of
  the locality value its `Op::DeletePlaced` names (`RowIids::of`), else where an earlier write of the decision keyed
  it, else refused. The `Op::Delete` arm keys with no locality value and the `Op::DeletePlaced` arm with its row's; both
  push `delete_at`'s `Effect::DeletePlaced` at the keyed iid, and `write`'s `Effect::Delete` by `_id` otherwise
  (`deleteEffect`).
- `tx/src/transact/db_writer.rs` `stage_over`: `Effect::DeletePlaced` stages `TransactionBuffer::delete_iid` at its
  own iid (`PlacedKeys.stageEffect`).
- `tx/src/record_effect/kind.rs` `EffectKind::{erases, commits_beyond_erasure}`, `tx/src/transact.rs`
  `ResolvedTransact::{retaining_places, written_rows}` and `shard/src/owner/writer.rs` `{row_places, home_only, may_gate}`: a
  placed delete is a row write that never masks, commits beyond erasure, never gates a grant, is routed and retained by
  its iid's prefix, the place `TableIids::at` writes first.

Ids, places and iids are opaque.
-/

namespace RTDB.Writer.PlacedDelete

open RTDB.Writer.PlacedKeys

/-- `PlacedWrite`: what a decision's write of a placed row does there. -/
inductive PlacedWrite where
  | put
  | delete
  | other

/-- `PlacedRow`: where the decision keyed one placed row, whether its last write there deleted it, and the iid it was
moved away from. -/
structure PlacedRow (Iid : Type) where
  iid : Iid
  deleted : Bool
  vacated : Option Iid

variable {Id Place Iid : Type}

/-- `Reads::note_keyed`; `none` is its `PLACEMENT_LOCALITY` refusal. -/
def noteKeyed [DecidableEq Iid] (row : Option (PlacedRow Iid)) (iid : Iid) (write : PlacedWrite) :
    Option (PlacedRow Iid) :=
  match row with
  | none => some { iid, deleted := match write with | .delete => true | _ => false, vacated := none }
  | some held =>
    if held.iid = iid then
      some (match write with
        | .put => { held with deleted := false }
        | .delete => { held with deleted := true }
        | .other => held)
    else
      match write, held.deleted, held.vacated with
      | .put, true, none => some { iid, deleted := false, vacated := some held.iid }
      | _, _, _ => none

/-- `note_keyed` leaves the row keyed at the iid it accepts. -/
theorem noteKeyed_iid [DecidableEq Iid] {row : Option (PlacedRow Iid)} {iid : Iid} {write : PlacedWrite}
    {keyed : PlacedRow Iid} (h : noteKeyed row iid write = some keyed) : keyed.iid = iid := by
  cases row with
  | none =>
    simp only [noteKeyed] at h
    cases h
    rfl
  | some held =>
    by_cases same : held.iid = iid
    · simp only [noteKeyed, ite_eq_left same] at h
      cases write <;> (cases h; exact same)
    · simp only [noteKeyed, ite_eq_right same] at h
      cases write <;> cases hd : held.deleted <;> cases hv : held.vacated <;> simp [hd, hv] at h <;> (subst h; rfl)

/-- A delete at the iid the row is keyed at is always admitted. -/
theorem a_delete_at_the_keyed_iid_is_admitted [DecidableEq Iid] (held : PlacedRow Iid) :
    noteKeyed (some held) held.iid .delete = some { held with deleted := true } := by
  simp [noteKeyed]

/-- `key_placed_delete`: the iid its effect deletes at (`none` for a row deleted by `_id`) and the row's keying after
it; `none` where it refuses. -/
def keyPlacedDelete [DecidableEq Iid] (iids : Iids Id Place Iid) (placement : Placement Id Place) (id : Id)
    (locality : Option Id) (row : Option (PlacedRow Iid)) : Option (Option Iid × Option (PlacedRow Iid)) :=
  match placement with
  | .home => some (none, row)
  | .byId place => (noteKeyed row (iids.placed (place id) id) .other).map fun keyed => (none, some keyed)
  | .byColumn _ place =>
    let named := match locality with
      | some value => some (iids.placed (place value) id)
      | none => row.map (·.iid)
    match named with
    | none => none
    | some iid => (noteKeyed row iid .delete).map fun keyed => (some iid, some keyed)

/-- The delete the `Op::Delete` and `Op::DeletePlaced` arms push: `delete_at`'s `Effect::DeletePlaced` at the keyed
iid, else `write`'s `Effect::Delete` by `_id`. -/
def deleteEffect (id : Id) : Option Iid → RowEffect Id Iid
  | some iid => .deletePlaced id iid
  | none => .delete id

/-! ## Laws -/

/-- An `Op::DeletePlaced` naming a column-placed row's locality value deletes at the iid its put staged. -/
theorem a_delete_placed_stages_where_the_put_did [DecidableEq Iid] {iids : Iids Id Place Iid} {column : Nat}
    {place : Id → Place} {id value : Id} {cells : Cells Id} {row : Option (PlacedRow Iid)} {keyed : Option Iid}
    {row' : Option (PlacedRow Iid)} (named : cells.id = id) (located : cells.locality column = some value)
    (keying : keyPlacedDelete iids (.byColumn column place) id (some value) row = some (keyed, row')) :
    keyed = some (iids.placed (place value) id) ∧
      stageEffect iids (.byColumn column place) (deleteEffect id keyed) = stagePut iids (.byColumn column place) cells := by
  subst named
  cases noted : noteKeyed row (iids.placed (place value) cells.id) .delete with
  | none => simp [keyPlacedDelete, noted] at keying
  | some held =>
    simp [keyPlacedDelete, noted] at keying
    obtain ⟨rfl, rfl⟩ := keying
    exact ⟨rfl, by simp [deleteEffect, stageEffect, stagePut, rowIid, located]⟩

/-- An `Op::Delete` by `_id` that follows a put of the same request (the put keyed the row at `putIid`, `noteKeyed`
then holding `held`) deletes at the iid the put keyed and staged. -/
theorem a_delete_after_a_put_stages_where_the_put_did [DecidableEq Iid] {iids : Iids Id Place Iid} {column : Nat}
    {place : Id → Place} {id : Id} {cells : Cells Id} {putIid : Iid} {prior : Option (PlacedRow Iid)}
    {held : PlacedRow Iid} {keyed : Option Iid} {row' : Option (PlacedRow Iid)} (named : cells.id = id)
    (putKeying : keyPlaced iids (.byColumn column place) id (some cells) = some (some putIid))
    (put : noteKeyed prior putIid .put = some held)
    (keying : keyPlacedDelete iids (.byColumn column place) id none (some held) = some (keyed, row')) :
    keyed = some putIid ∧
      stageEffect iids (.byColumn column place) (deleteEffect id keyed) = stagePut iids (.byColumn column place) cells := by
  have atPut := noteKeyed_iid put
  have staged : stagePut iids (.byColumn column place) cells = some putIid := by
    subst named
    cases found : cells.locality column with
    | none => simp [keyPlaced, rowIid, found] at putKeying
    | some value =>
      simp [keyPlaced, rowIid, found] at putKeying
      simp [stagePut, rowIid, found, putKeying]
  have admitted := a_delete_at_the_keyed_iid_is_admitted held
  simp [keyPlacedDelete, admitted] at keying
  obtain ⟨rfl, rfl⟩ := keying
  rw [atPut]
  exact ⟨rfl, staged.symm⟩

/-- An `Op::Delete` by `_id` alone of a column-placed row no earlier write of the decision keyed is refused. -/
theorem an_unkeyed_delete_by_id_of_a_column_placed_row_is_refused [DecidableEq Iid] (iids : Iids Id Place Iid)
    (column : Nat) (place : Id → Place) (id : Id) :
    keyPlacedDelete iids (.byColumn column place) id none none = none :=
  rfl

/-- A home table's delete, and one of a table placed by id, is `Effect::Delete` by `_id`, staged where the row's put
staged; a home row's keying is untouched. So a request deleting no column-placed row stages exactly as before, and at
N = 1, where nothing is placed, every delete does. -/
theorem a_delete_by_id_is_today_s_unless_placed_by_a_column [DecidableEq Iid] {iids : Iids Id Place Iid}
    {placement : Placement Id Place} {id : Id} {cells : Cells Id} {locality : Option Id}
    {row : Option (PlacedRow Iid)} {keyed : Option Iid} {row' : Option (PlacedRow Iid)} (named : cells.id = id)
    (notColumn : ∀ column place, placement ≠ .byColumn column place)
    (keying : keyPlacedDelete iids placement id locality row = some (keyed, row')) :
    keyed = none ∧ deleteEffect id keyed = .delete id ∧
      stageEffect iids placement (.delete id) = stagePut iids placement cells ∧
      (placement = .home → row' = row) := by
  subst named
  cases placement with
  | home =>
    simp [keyPlacedDelete] at keying
    obtain ⟨rfl, rfl⟩ := keying
    exact ⟨rfl, rfl, rfl, fun _ => rfl⟩
  | byId place =>
    cases noted : noteKeyed row (iids.placed (place cells.id) cells.id) .other with
    | none => simp [keyPlacedDelete, noted] at keying
    | some held =>
      simp [keyPlacedDelete, noted] at keying
      obtain ⟨rfl, rfl⟩ := keying
      exact ⟨rfl, rfl, rfl, fun home => by cases home⟩
  | byColumn column place => exact absurd rfl (notColumn column place)

/-! ## Where a placed delete is applied -/

/-- `retaining_places`' owner of an `Effect::DeletePlaced`: `Home` (`none`) for a home table, else its iid's prefix. -/
def placedDeleteOwner (prefixOf : Iid → Place) (placement : Placement Id Place) (iid : Iid) : Option Place :=
  match placement with
  | .home => none
  | _ => some (prefixOf iid)

/-- `retaining_places`' owner of a put (`row_place` over its cells); `none` is `row_place`'s refusal. -/
def putOwner (placement : Placement Id Place) (cells : Cells Id) : Option (Option Place) :=
  match placement with
  | .home => some none
  | .byId place => some (some (place cells.id))
  | .byColumn column place => (cells.locality column).map fun value => some (place value)

/-- `row_places`' place of an `Op::DeletePlaced` row: the prefix of `RowIids::of(id, Some(locality))`. -/
def deletePlacedRoute (iids : Iids Id Place Iid) (prefixOf : Iid → Place) (placement : Placement Id Place) (id : Id)
    (locality : Id) : Option Place :=
  match placement with
  | .home => none
  | .byId place => some (prefixOf (iids.placed (place id) id))
  | .byColumn _ place => some (prefixOf (iids.placed (place locality) id))

/-- With `TableIids::at` writing its place first (`prefixed`), an `Op::DeletePlaced` of a column-placed row is routed
to, and its `Effect::DeletePlaced` retained by, exactly the shard owning its put's place: a share split by
`retaining_places` keeps the delete with the row it deletes. -/
theorem a_placed_delete_goes_to_the_shard_of_its_put [DecidableEq Iid] {iids : Iids Id Place Iid}
    {prefixOf : Iid → Place} (prefixed : ∀ place id, prefixOf (iids.placed place id) = place) {column : Nat}
    {place : Id → Place} {id value : Id} {cells : Cells Id} {row : Option (PlacedRow Iid)} {keyed : Option Iid}
    {row' : Option (PlacedRow Iid)} (named : cells.id = id) (located : cells.locality column = some value)
    (keying : keyPlacedDelete iids (.byColumn column place) id (some value) row = some (keyed, row')) :
    ∃ iid, keyed = some iid ∧ placedDeleteOwner prefixOf (.byColumn column place) iid = some (place value) ∧
      putOwner (.byColumn column place) cells = some (some (place value)) ∧
      deletePlacedRoute iids prefixOf (.byColumn column place) id value = some (place value) := by
  obtain ⟨rfl, _⟩ := a_delete_placed_stages_where_the_put_did named located keying
  refine ⟨iids.placed (place value) id, rfl, ?_, ?_, ?_⟩
  · simp [placedDeleteOwner, prefixed]
  · simp [putOwner, located]
  · simp [deletePlacedRoute, prefixed]

/-! ## A placed delete is a row write -/

/-- The effect kinds `EffectKind::erases` and `EffectKind::commits_beyond_erasure` classify (`Meta` elided: it is classified by
its change, not by row). A placed delete is never a put, so the origin classification of puts
(`effects_commit_beyond_erasure`, `RTDB.Writer.SuspensionKind`) never exempts it. -/
inductive Kind where
  | put
  | delete
  | deletePlaced
  | erase
  | eraseIid
  | eraseScope
  | eraseVersions
  | countGroup
  | place
  | censusIndex

/-- `EffectKind::erases`. -/
def masks : Kind → Bool
  | .erase | .eraseIid | .eraseScope | .eraseVersions => true
  | _ => false

/-- `EffectKind::commits_beyond_erasure`. -/
def beyondErasure : Kind → Bool
  | .erase | .eraseIid | .eraseScope | .eraseVersions | .countGroup => false
  | _ => true

/-- A suspended database appends a record only if it commits nothing beyond erasure. -/
def suspendedAdmits (record : List Kind) : Bool :=
  !record.any beyondErasure

/-- A placed delete is a row write as a delete by `_id` is: it never masks, and no record carrying one is admitted by a
suspended database. -/
theorem a_placed_delete_is_a_row_write (record : List Kind) (carries : Kind.deletePlaced ∈ record) :
    masks .deletePlaced = masks .delete ∧ masks .deletePlaced = false ∧
      beyondErasure .deletePlaced = beyondErasure .delete ∧ suspendedAdmits record = false := by
  have carried : record.any beyondErasure = true := List.any_eq_true.mpr ⟨.deletePlaced, carries, rfl⟩
  exact ⟨rfl, rfl, rfl, by simp [suspendedAdmits, carried]⟩

/-! ## Controls

Each control is the source with one guard ablated; the theorem exhibits the law it breaks. -/

namespace Controls

def iids : Iids Nat Nat Nat := { home := fun id => id, placed := fun place id => 100 * place + id }

/-- Rows of table placed by column 0, whose place is its locality value. -/
def byColumn : Placement Nat Nat := .byColumn 0 fun value => value

def cells : Cells Nat := { id := 1, locality := fun _ => some 3 }

/-- Mutation: a placed delete staged as `Effect::Delete` by `_id`, which staging must refuse. -/
theorem a_placed_delete_by_id_is_refused_at_staging :
    stageEffect iids byColumn (.delete 1) = none ∧ stagePut iids byColumn cells = some 301 := by
  constructor <;> rfl

/-- Mutation: `Op::DeletePlaced` keyed at the home iid of its `_id`; the put staged elsewhere. -/
def keyAtHome (iids : Iids Nat Nat Nat) (id : Nat) : Option Nat := some (iids.home id)

theorem a_delete_keyed_at_home_misses_the_put :
    keyAtHome iids 1 = some 1 ∧ stagePut iids byColumn cells = some 301 := by
  constructor <;> rfl

/-- Mutation: an unkeyed `Op::Delete` by `_id` of a column-placed row keyed at the home iid rather than refused. -/
def keyUnkeyedAtHome (row : Option (PlacedRow Nat)) (id : Nat) : Option (Option Nat) :=
  match keyPlacedDelete iids byColumn id none row with
  | some (keyed, _) => some keyed
  | none => some (some (iids.home id))

theorem an_unkeyed_delete_that_stages_misses_the_row :
    keyUnkeyedAtHome none 1 = some (some 1) ∧ keyPlacedDelete iids byColumn 1 none none = none ∧
      stagePut iids byColumn cells = some 301 := by
  refine ⟨rfl, rfl, rfl⟩

/-- Mutation: `Effect::DeletePlaced` classified as masking; a suspended database then admits a record of it. -/
def masksPlaced : Kind → Bool
  | .erase | .eraseIid | .eraseScope | .eraseVersions | .deletePlaced => true
  | _ => false

/-- `EffectKind::commits_beyond_erasure` once a masking effect is taken as erasure. -/
def beyondErasurePlaced (kind : Kind) : Bool := !masksPlaced kind && beyondErasure kind

def suspendedAdmitsPlaced (record : List Kind) : Bool :=
  !record.any beyondErasurePlaced

theorem a_masking_placed_delete_is_admitted_while_suspended :
    suspendedAdmitsPlaced [.deletePlaced] = true ∧ suspendedAdmits [.deletePlaced] = false := by
  constructor <;> rfl

/-- Mutation: a placed delete routed by its `_id`'s place in `row_places`; the row lies at its locality value's. -/
def routeById (prefixOf : Nat → Nat) (id : Nat) : Option Nat := some (prefixOf (iids.placed id id))

theorem a_delete_routed_by_id_reaches_another_shard :
    routeById (· / 100) 1 = some 1 ∧ deletePlacedRoute iids (· / 100) byColumn 1 3 = some 3 := by
  constructor <;> rfl

end Controls

end RTDB.Writer.PlacedDelete
