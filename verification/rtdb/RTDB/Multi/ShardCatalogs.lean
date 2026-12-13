import Std
import RTDB.Multi.AdoptedReplay

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §8 ("Flush", "Root of roots", "Trim, stage 1"), §11 F6, F7: each shard flushes into its own catalog, and home
publishes the root of roots on its own stream.

(a) A shard root for shard `s` is written under `shard_catalog_id(database, s)`, which is the database id for home and
a domain-separated hash for every other shard, so two shards' pages never collide; it records `frontier`, the newer of
`s`'s last frame's version and the version it applied, and `through`, that frame's log position: every frame of `s`
is covered, and a replay from the root (`open_shard`, rooted at `frontier`) folds exactly the frames `s` writes after it.
(b) `append_exclusive` takes the log only while no group holds it and no begun record is in flight, and appends its
`count` records at consecutive versions above every version the sequencer took and at consecutive log positions from
the log's next, so no other stream's frame lies between them; a failed build appends nothing and releases its versions.
(c) Home's group is its `Publish` records, an optional sketch drop, a `Beacon` and the `RootPublish`: the
`RootPublish` covers the `Beacon` right before it (`through = lsn − 1`, which `append_rooted` checks), its `frontier`
is the beacon's version, and the entry `flush_home` returns names the same beacon (`bound.through − 1`,
`bound.lsn − 1`). The image's equality with a replay's catalog rests on both folding the `Publish` records at the
group's versions (`CatalogFlush::fold` over `slots`), bound in the shell; the chain it seals is `RTDB.Multi.RootChain`'s.
(d) The root-of-roots read of a multiplexed `RootPublish` changes only the catalog's shard-root list, and takes it from
the published top page, so the replay's image check against the published root passes.
(e) At N = 1 home's catalog id is the database id, as every page was named before, and every frame folds whole.

Production correspondence (`shells/shard-catalogs.json`):
- `rust/crates/shard/src/catalog_flush.rs`: `CatalogFlush::{flush_shard, flush_home, publish_roots}`.
- `rust/crates/fold-persisted/src/catalog/pages/shards.rs`: `shard_catalog_id`.
- `rust/crates/shard/src/multi/home.rs`: `Home::{append_exclusive, append_rooted, take}`.
- `rust/crates/writer/src/pipeline/sequencer.rs`: `Sequencer::grant_on` (consecutive versions for one-slot asks).
- `rust/crates/shard/src/owner/writer.rs`: `ShardWriter::{note_frame, last_frame}`.
- `rust/crates/tx/src/replay.rs`: `Committed::make_resident`, the root-of-roots read.

Hashes are taken collision-free and apart from database ids (`inj`, `apart`): SHA-256 domain-separated by
`rtdb.db.catalog-shard-id.v1`.
-/

namespace RTDB.Multi.ShardCatalogs

/-! ## (a) A shard's root -/

/-- `shard_catalog_id`: the database id for home (shard 0), the hash of the database id and the shard otherwise. -/
def catalogId (hash : Nat → Nat → Nat) (db shard : Nat) : Nat := if shard = 0 then db else hash db shard

theorem home_s_catalog_is_the_database_s (hash : Nat → Nat → Nat) (db : Nat) : catalogId hash db 0 = db := by
  simp [catalogId]

theorem two_shards_never_name_the_same_catalog (hash : Nat → Nat → Nat) (db s s' : Nat)
    (inj : ∀ a b, hash db a = hash db b → a = b) (apart : ∀ a, a ≠ 0 → hash db a ≠ db)
    (same : catalogId hash db s = catalogId hash db s') : s = s' := by
  unfold catalogId at same
  by_cases h : s = 0 <;> by_cases h' : s' = 0
  · rw [h, h']
  · rw [ite_eq_left h, ite_eq_right h'] at same
    exact absurd same.symm (apart s' h')
  · rw [ite_eq_right h, ite_eq_left h'] at same
    exact absurd same (apart s h)
  · rw [ite_eq_right h, ite_eq_right h'] at same
    exact inj s s' same

/-- `flush_shard`'s catalog: kept when already under the shard's id, else renamed to it. -/
def flushId (current : Nat) (hash : Nat → Nat → Nat) (db shard : Nat) : Nat :=
  if current = catalogId hash db shard then current else catalogId hash db shard

theorem a_shard_root_is_named_under_its_shard_s_catalog (current : Nat) (hash : Nat → Nat → Nat) (db shard : Nat) :
    flushId current hash db shard = catalogId hash db shard := by
  unfold flushId
  by_cases h : current = catalogId hash db shard
  · rw [ite_eq_left h, h]
  · rw [ite_eq_right h]

/-- `flush_shard`'s `(frontier, through)`: the last frame's version (or the applied version, if newer) and position;
the applied version and position 0 with no frame. -/
def rootCoordinates (last : Option (Nat × Nat)) (applied : Nat) : Nat × Nat :=
  match last with
  | some (v, lsn) => (max v applied, lsn)
  | none => (applied, 0)

theorem every_frame_of_the_shard_is_covered (frames : List (Nat × Nat)) (v lsn applied : Nat)
    (lastIsNewest : ∀ f ∈ frames, f.1 ≤ v ∧ f.2 ≤ lsn) :
    ∀ f ∈ frames, f.1 ≤ (rootCoordinates (some (v, lsn)) applied).1 ∧ f.2 ≤ (rootCoordinates (some (v, lsn)) applied).2 := by
  intro f hf
  have h := lastIsNewest f hf
  show f.1 ≤ max v applied ∧ f.2 ≤ lsn
  exact ⟨Nat.le_trans h.1 (Nat.le_max_left _ _), h.2⟩

theorem a_later_frame_lies_above_the_root (v lsn applied : Nat) (f : Nat × Nat)
    (newer : v < f.1) (unapplied : applied < f.1) (later : lsn < f.2) :
    (rootCoordinates (some (v, lsn)) applied).1 < f.1 ∧ (rootCoordinates (some (v, lsn)) applied).2 < f.2 := by
  show max v applied < f.1 ∧ lsn < f.2
  exact ⟨by omega, later⟩

/-- A replay from the root folds no covered frame and every later one (`Committed::rooted` at the root's frontier). -/
theorem a_replay_from_the_root_folds_exactly_the_later_frames (frames : List (Nat × Nat)) (v lsn applied : Nat)
    (lastIsNewest : ∀ f ∈ frames, f.1 ≤ v ∧ f.2 ≤ lsn) :
    (∀ f ∈ frames,
      RTDB.Multi.AdoptedReplay.foldsFrame (some (rootCoordinates (some (v, lsn)) applied).1) f.1 = false) ∧
    (∀ f : Nat × Nat, v < f.1 → applied < f.1 →
      RTDB.Multi.AdoptedReplay.foldsFrame (some (rootCoordinates (some (v, lsn)) applied).1) f.1 = true) := by
  constructor
  · intro f hf
    exact RTDB.Multi.AdoptedReplay.a_frame_at_or_below_the_root_s_frontier_folds_nothing _ _
      (every_frame_of_the_shard_is_covered frames v lsn applied lastIsNewest f hf).1
  · intro f newer unapplied
    have above : (rootCoordinates (some (v, lsn)) applied).1 < f.1 := by
      show max v applied < f.1
      omega
    exact (RTDB.Multi.AdoptedReplay.a_frame_above_the_root_s_frontier_is_folded_and_epoch_checked _ _ 0 0 above).1

/-! ## (b) `append_exclusive` -/

/-- The group's slots: consecutive versions from `v0` (one-slot asks, `Sequencer::grant_on`) at consecutive log
positions from the log's next. -/
def slots (v0 first : Nat) : Nat → List (Nat × Nat)
  | 0 => []
  | n + 1 => (v0, first) :: slots (v0 + 1) (first + 1) n

theorem the_group_takes_consecutive_versions_and_positions :
    ∀ (n v0 first i : Nat), i < n → (slots v0 first n)[i]? = some (v0 + i, first + i)
  | 0, _, _, i, h => absurd h (Nat.not_lt_zero _)
  | n + 1, v0, first, 0, _ => by simp [slots]
  | n + 1, v0, first, i + 1, h => by
    have rest := the_group_takes_consecutive_versions_and_positions n (v0 + 1) (first + 1) i (by omega)
    have e1 : v0 + 1 + i = v0 + (i + 1) := by omega
    have e2 : first + 1 + i = first + (i + 1) := by omega
    simp only [slots, List.getElem?_cons_succ]
    rw [rest, e1, e2]

/-- `grant_on`'s first version: above the sequencer's last, and at least the stream's version at the next position. -/
def firstVersion (last streamAt : Nat) : Nat := max (last + 1) streamAt

theorem every_slot_lies_above_every_version_taken (last streamAt n i : Nat) (h : i < n) (first : Nat) :
    ∃ v p, (slots (firstVersion last streamAt) first n)[i]? = some (v, p) ∧ last < v := by
  refine ⟨firstVersion last streamAt + i, first + i,
    the_group_takes_consecutive_versions_and_positions n _ first i h, ?_⟩
  unfold firstVersion
  omega

/-- Home's log state: whether a group holds it, and the begun records in flight. -/
structure LogState where
  appending : Bool
  begun : List Nat

/-- `append_exclusive` takes the log only when no group holds it and no begun record is in flight. -/
def mayTake (s : LogState) : Bool := !s.appending && s.begun.isEmpty

theorem while_a_group_holds_the_log_no_other_takes_it (s : LogState) : mayTake { s with appending := true } = false :=
  rfl

theorem a_group_takes_the_log_only_with_nothing_in_flight (s : LogState) (takes : mayTake s = true) :
    s.appending = false ∧ s.begun = [] := by
  unfold mayTake at takes
  cases ha : s.appending with
  | true =>
    rw [ha] at takes
    simp at takes
  | false =>
    rw [ha] at takes
    refine ⟨rfl, ?_⟩
    cases hb : s.begun with
    | nil => rfl
    | cons x rest =>
      rw [hb] at takes
      simp at takes

/-- What the build answered. -/
inductive Built where
  | records (n : Nat)
  | failed

/-- `append_exclusive` after the build: the versions appended and those released as holes. -/
def afterBuild (count : Nat) (versions : List Nat) : Built → List Nat × List Nat
  | .records n => if n = count then (versions, []) else ([], [])
  | .failed => ([], versions)

theorem a_failed_build_appends_nothing_and_releases_its_versions (count : Nat) (versions : List Nat) :
    afterBuild count versions .failed = ([], versions) := rfl

/-! ## (c) The `RootPublish` names the `Beacon` right before it -/

/-- `append_rooted`'s check: the `RootPublish` at `at` covers the record right before it. -/
def coversTheRecordBefore (through at_ : Nat) : Bool := decide (through + 1 = at_)

theorem the_root_publish_covers_the_beacon_right_before_it (v0 first records dropping : Nat) :
    (slots v0 first (records + dropping + 2))[records + dropping]? =
        some (v0 + (records + dropping), first + (records + dropping)) ∧
      (slots v0 first (records + dropping + 2))[records + dropping + 1]? =
        some (v0 + (records + dropping) + 1, first + (records + dropping) + 1) ∧
      coversTheRecordBefore (first + (records + dropping)) (first + (records + dropping) + 1) = true := by
  refine ⟨the_group_takes_consecutive_versions_and_positions _ _ _ _ (by omega), ?_, ?_⟩
  · have h := the_group_takes_consecutive_versions_and_positions (records + dropping + 2) v0 first
      (records + dropping + 1) (by omega)
    have e1 : v0 + (records + dropping + 1) = v0 + (records + dropping) + 1 := by omega
    have e2 : first + (records + dropping + 1) = first + (records + dropping) + 1 := by omega
    rw [h, e1, e2]
  · unfold coversTheRecordBefore
    exact decide_eq_true rfl

/-- The entry `flush_home` returns, `(bound.through − 1, bound.lsn − 1)` from the root's slot, is the beacon's. -/
theorem the_returned_entry_names_the_beacon (beaconVersion beaconLsn : Nat) :
    (beaconVersion + 1) - 1 = beaconVersion ∧ (beaconLsn + 1) - 1 = beaconLsn := by
  omega

/-! ## (d) The root-of-roots read -/

/-- A catalog: its shard-root list and everything else. -/
structure Catalog where
  roots : List Nat
  rest : Nat
  deriving DecidableEq, Repr

/-- `make_resident`'s read: the shard roots of the published top page, installed when they differ. -/
def readRoots (head : Catalog) (published : List Nat) : Catalog :=
  if published = head.roots then head else { head with roots := published }

theorem the_read_changes_only_the_shard_roots (head : Catalog) (published : List Nat) :
    (readRoots head published).rest = head.rest ∧ (readRoots head published).roots = published := by
  unfold readRoots
  by_cases h : published = head.roots
  · rw [ite_eq_left h]
    exact ⟨rfl, h.symm⟩
  · rw [ite_eq_right h]
    exact ⟨rfl, rfl⟩

/-- With everything else folded alike from home's stream, the replay's image is the published one, field by field. -/
theorem the_replay_s_image_is_the_published_root (head published : Catalog) (alike : head.rest = published.rest) :
    (readRoots head published.roots).roots = published.roots ∧ (readRoots head published.roots).rest = published.rest :=
  ⟨(the_read_changes_only_the_shard_roots head published.roots).2,
    (the_read_changes_only_the_shard_roots head published.roots).1.trans alike⟩

/-! ## (e) At N = 1 -/

theorem at_one_shard_every_page_is_the_database_s (hash : Nat → Nat → Nat) (db : Nat) : catalogId hash db 0 = db :=
  home_s_catalog_is_the_database_s hash db

/-! ## Controls -/

namespace Controls

/-- Mutation: home's root in a shared group; another stream's frame between the beacon at 7 and the root at 9. -/
theorem a_shared_group_puts_a_frame_between_the_beacon_and_the_root :
    coversTheRecordBefore 7 9 = false ∧ coversTheRecordBefore 7 8 = true := by
  decide

/-- Mutation: a shard's root named under the database id; shards 1 and 2 then write the same pages. -/
def catalogIdOfDatabase (db shard : Nat) : Nat := db

theorem naming_by_the_database_collides_two_shards :
    catalogIdOfDatabase 7 1 = catalogIdOfDatabase 7 2 ∧
      catalogId (fun _ s => 100 + s) 7 1 ≠ catalogId (fun _ s => 100 + s) 7 2 := by
  decide

/-- Mutation: the shard roots taken from the head instead of the published page; the image then differs from the
published root, which the replay's digest check refuses. -/
def readFromHead (head : Catalog) (published : List Nat) : Catalog := head

theorem reading_the_roots_from_the_head_fails_the_image_check :
    readFromHead ⟨[1], 5⟩ [1, 2] ≠ ⟨[1, 2], 5⟩ ∧ readRoots ⟨[1], 5⟩ [1, 2] = ⟨[1, 2], 5⟩ := by
  decide

end Controls

end RTDB.Multi.ShardCatalogs
