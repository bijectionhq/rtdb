import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §6.2 (§4, §7): a session write's joined read across shards.

A session write resolves at the one linearizable read it opened and seals its claim at that read's cut. At one shard
the batch's base is the read itself. Across shards the batch's base is home's part of the read re-cut by `part_at` at
the read's version `v_r` (home wrote nothing between its part's cut and `v_r`, so the part reads the same rows), so the
claim's scope is `v_r`, the version every part reads at. `part_at` refuses a cut of another database or one below the
part's own. Materialization looks an entity up in home's part and in every other part holding its table and keeps the
first found; the parts holding a row agree on its `_id` and locality value (a split giver's stale copy names the same
ones), so the value kept is the row's. The request's anchor is the first place its operations name, at home when home
owns that place; it only chooses the shard that decides the request, never the claim.

Production correspondence (`shells/funded-clock-range.json`):
- `rust/crates/session/src/connection/placed_write.rs`: `open_batch` (one linearizable read, kept as the anchor's view),
  `batch_at` (`open_across` on the read's parts, else `open_batch` on the read), `Across::anchor`, `finish` (the anchor
  set on the effects, the claim sealed from the evidence alone).
- `rust/crates/session/src/node_runtime/database.rs`: `open_batch` and `open_across` hand the supplied read to the
  resolver.
- `rust/crates/resolve/src/resolver/writer_batch.rs`: `SqlResolve::open_across` (`part_at(home, shards.cut)`),
  `peers`, `WriterBatch::stage` (`entities_ever` on the base, then on each peer, `or_insert`; the claim's
  `ClaimEvidence::basis` is the base's cut, `base.cut().basis`, since f8c685522d replaced `claim_scope`).
- `rust/crates/fold-persisted/src/read.rs`: `part_at`.
- `rust/crates/database/src/placement.rs`: `Placement::anchor_write`.
-/

namespace RTDB.Multi.JoinedRead

def homeShard : Nat := 0

/-! ## The read, `part_at` and the claim's scope -/

structure Cut where
  db : Nat
  position : Nat
  deriving DecidableEq

/-- A read: the head it serves (opaque) at a cut. -/
structure Read (H : Type) where
  head : H
  cut : Cut

/-- `part_at`: `part` read at the read's cut `c`; refused for another database's cut or one below the part's own. -/
def partAt {H : Type} (part : Read H) (c : Cut) : Option (Read H) :=
  if c.db ≠ part.cut.db ∨ c.position < part.cut.position then none else some { head := part.head, cut := c }

/-- The linearizable read a session write opened: of one shard, or across shards at one version with each part. -/
inductive View (H : Type) where
  | one (read : Read H)
  | across (c : Cut) (parts : List (Nat × Read H))

/-- `ShardBase::home`. -/
def homePart {H : Type} (parts : List (Nat × Read H)) : Option (Read H) :=
  (parts.find? (fun p => p.1 == homeShard)).map Prod.snd

/-- `batch_at`, then `open` or `open_across`: the base the write's batch resolves against. -/
def batchBase {H : Type} : View H → Option (Read H)
  | .one r => some r
  | .across c parts => (homePart parts).bind (fun h => partAt h c)

/-- `ClaimEvidence { basis: base.cut().basis, .. }` (formerly `claim_scope(base.cut().basis)`). -/
def claimScope {H : Type} (b : Read H) : Cut := b.cut

theorem partAt_some {H : Type} (part : Read H) (c : Cut) (b : Read H) (h : partAt part c = some b) :
    b = { head := part.head, cut := c } ∧ c.db = part.cut.db ∧ part.cut.position ≤ c.position := by
  unfold partAt at h
  by_cases hc : c.db ≠ part.cut.db ∨ c.position < part.cut.position
  · rw [ite_eq_left hc] at h
    simp at h
  · rw [ite_eq_right hc] at h
    simp only [Option.some.injEq] at h
    refine ⟨h.symm, ?_, ?_⟩
    · exact Classical.byContradiction (fun hne => hc (Or.inl hne))
    · exact Nat.le_of_not_lt (fun hlt => hc (Or.inr hlt))

theorem part_at_refuses_a_cut_below_the_part (H : Type) (part : Read H) (c : Cut)
    (below : c.position < part.cut.position) : partAt part c = none := by
  simp [partAt, below]

theorem part_at_refuses_another_database_s_cut (H : Type) (part : Read H) (c : Cut) (other : c.db ≠ part.cut.db) :
    partAt part c = none := by
  simp [partAt, other]

/-- At one shard the write resolves against the read it opened, and seals its claim at that read's cut. -/
theorem a_one_shard_write_resolves_at_its_read {H : Type} (r : Read H) :
    batchBase (.one r) = some r ∧ claimScope r = r.cut :=
  ⟨rfl, rfl⟩

/-- Across shards the write resolves against home's part of the read, re-cut at the read's version: it serves home's
part's head, and its claim is scoped at the read's version `v_r`, at or above home's part's own cut. -/
theorem an_across_write_seals_its_claim_at_the_read_s_version {H : Type} (c : Cut) (parts : List (Nat × Read H))
    (b : Read H) (hb : batchBase (.across c parts) = some b) :
    claimScope b = c ∧ ∃ h, homePart parts = some h ∧ b.head = h.head ∧ h.cut.db = c.db ∧
      h.cut.position ≤ c.position := by
  change (homePart parts).bind (fun h => partAt h c) = some b at hb
  cases hh : homePart parts with
  | none =>
    rw [hh] at hb
    simp at hb
  | some h =>
    rw [hh] at hb
    change partAt h c = some b at hb
    obtain ⟨hbe, hdb, hpos⟩ := partAt_some h c b hb
    subst hbe
    exact ⟨rfl, h, rfl, rfl, hdb.symm, hpos⟩

/-- The writer's check of a claim over the log's writes: it refuses iff a write above the claim's scope touched the
claim's footprint. -/
def unchanged (scope : Nat) (writes : List Nat) (touches : Nat → Bool) : Bool :=
  writes.all (fun w => !(decide (scope < w) && touches w))

/-- A claim scoped at the read's version `v_r` passes while no write above `v_r` touched its footprint: every write the
read saw is at or below `v_r`. -/
theorem a_claim_at_the_read_s_version_passes_until_a_later_write (vr : Nat) (writes : List Nat) (touches : Nat → Bool)
    (quiet : ∀ w ∈ writes, touches w = true → w ≤ vr) : unchanged vr writes touches = true := by
  unfold unchanged
  rw [List.all_eq_true]
  intro w hw
  by_cases ht : touches w = true
  · have hle : ¬ vr < w := Nat.not_lt.mpr (quiet w hw ht)
    simp [hle]
  · simp [ht]

/-! ## Materialization across the parts -/

/-- `found.entry(iid).or_insert(id)`. -/
def orInsert {β : Type} (acc : Option β) (x : Option β) : Option β :=
  match acc with
  | some v => some v
  | none => x

def step {α β : Type} (look : α → Option β) (acc : Option β) (p : α) : Option β := orInsert acc (look p)

theorem fold_keeps_found {α β : Type} (look : α → Option β) (l : List α) (v : β) :
    l.foldl (step look) (some v) = some v := by
  induction l with
  | nil => rfl
  | cons q rest ih =>
    rw [List.foldl_cons]
    exact ih

theorem fold_found_from {α β : Type} (look : α → Option β) (l : List α) :
    ∀ (acc : Option β) (w : β), l.foldl (step look) acc = some w → acc = some w ∨ ∃ p ∈ l, look p = some w := by
  induction l with
  | nil => intro acc w h; exact Or.inl h
  | cons q rest ih =>
    intro acc w h
    rw [List.foldl_cons] at h
    rcases ih _ w h with h1 | ⟨p, hp, hlook⟩
    · cases acc with
      | some a => exact Or.inl h1
      | none => exact Or.inr ⟨q, by simp, h1⟩
    · exact Or.inr ⟨p, by simp [hp], hlook⟩

theorem fold_finds {α β : Type} (look : α → Option β) (l : List α) :
    (∃ p ∈ l, ∃ v, look p = some v) → ∀ acc, (l.foldl (step look) acc).isSome = true := by
  induction l with
  | nil =>
    intro h
    obtain ⟨p, hp, _⟩ := h
    simp at hp
  | cons q rest ih =>
    intro h acc
    rw [List.foldl_cons]
    cases acc with
    | some a =>
      have hk : rest.foldl (step look) (step look (some a) q) = some a := fold_keeps_found look rest a
      simp [hk]
    | none =>
      cases hq : look q with
      | some b =>
        have hs : step look none q = some b := hq
        have hk : rest.foldl (step look) (step look none q) = some b := by
          rw [hs]
          exact fold_keeps_found look rest b
        simp [hk]
      | none =>
        have hs : step look none q = none := hq
        rw [hs]
        apply ih
        obtain ⟨p, hp, v, hv⟩ := h
        rcases List.mem_cons.mp hp with hpq | hr
        · subst hpq
          simp [hq] at hv
        · exact ⟨p, hr, v, hv⟩

/-- When the heads holding a row agree on it, keeping the first found keeps the row. -/
theorem fold_takes_the_agreed_value {α β : Type} (look : α → Option β) (l : List α) (v : β)
    (held : ∃ p ∈ l, look p = some v) (agree : ∀ p ∈ l, ∀ w, look p = some w → w = v) :
    l.foldl (step look) none = some v := by
  obtain ⟨p, hp, hv⟩ := held
  have hs := fold_finds look l ⟨p, hp, v, hv⟩ none
  cases hr : l.foldl (step look) none with
  | none =>
    rw [hr] at hs
    simp at hs
  | some w =>
    rcases fold_found_from look l none w hr with h0 | ⟨q, hq, hw⟩
    · simp at h0
    · rw [agree q hq w hw]

/-- A shard's part as materialization reads it: the tables it holds and its rows `(table, iid, _id, locality)`. -/
structure PartRows where
  shard : Nat
  tables : List Nat
  rows : List (Nat × Nat × Nat × Nat)
  deriving DecidableEq

/-- `entities_ever` (with `located_entities_ever`) on one part: the row's `_id` and locality value. -/
def lookup (p : PartRows) (table iid : Nat) : Option (Nat × Nat) :=
  (p.rows.find? (fun r => r.1 == table && r.2.1 == iid)).map (fun r => (r.2.2.1, r.2.2.2))

/-- The heads an entity of `table` is looked up in: the base, then `peers`, every other shard's part holding it. -/
def heads (base : PartRows) (parts : List PartRows) (table : Nat) : List PartRows :=
  base :: parts.filter (fun p => decide (p.shard ≠ homeShard) && decide (table ∈ p.tables))

def materialize (base : PartRows) (parts : List PartRows) (table iid : Nat) : Option (Nat × Nat) :=
  (heads base parts table).foldl (step (fun q => lookup q table iid)) none

/-- Materialization finds a row held by the base or by any other part holding its table, and keeps the value the parts
holding it agree on. -/
theorem materialization_finds_a_row_on_any_part_holding_its_table (base : PartRows) (parts : List PartRows)
    (table iid : Nat) (p : PartRows) (v : Nat × Nat)
    (holds : p = base ∨ (p ∈ parts ∧ p.shard ≠ homeShard ∧ table ∈ p.tables))
    (held : lookup p table iid = some v)
    (agree : ∀ q ∈ heads base parts table, ∀ w, lookup q table iid = some w → w = v) :
    materialize base parts table iid = some v := by
  have mem : p ∈ heads base parts table := by
    rcases holds with h | ⟨hm, hs, ht⟩
    · subst h
      simp [heads]
    · simp [heads, hm, hs, ht]
  exact fold_takes_the_agreed_value (fun q => lookup q table iid) (heads base parts table) v ⟨p, mem, held⟩ agree

/-- At one shard there are no peers: materialization reads the base alone, as before. -/
theorem at_one_shard_materialization_reads_the_base (base : PartRows) (table iid : Nat) :
    materialize base [] table iid = lookup base table iid := by
  unfold materialize heads
  simp only [List.filter_nil, List.foldl_cons, List.foldl_nil]
  rfl

/-! ## The anchor -/

inductive Place where
  | home
  | placed (key : Nat)
  deriving DecidableEq

structure Route where
  shard : Nat
  anchor : Place

def route (owner : Place → Nat) (p : Place) : Route :=
  { shard := owner p, anchor := if owner p = homeShard then .home else p }

/-- `Placement::anchor_write` over the places named, first (least) first; `None` when they cannot be bounded. -/
def anchorWrite (owner : Place → Nat) : Option (List Place) → Option Route
  | none => some (route owner .home)
  | some [] => none
  | some (p :: _) => some (route owner p)

/-- `Across::anchor`. -/
def anchorOf (owner : Place → Nat) (places : Option (List Place)) : Place :=
  ((anchorWrite owner places).map Route.anchor).getD .home

/-- A write whose places all lie on one shard other than home is anchored at its first place, on that shard. -/
theorem a_write_on_another_shard_is_anchored_there (owner : Place → Nat) (homeOwned : owner .home = homeShard)
    (p : Place) (rest : List Place) (s : Nat) (other : s ≠ homeShard) (owned : ∀ q ∈ p :: rest, owner q = s) :
    anchorOf owner (some (p :: rest)) = p ∧ owner (anchorOf owner (some (p :: rest))) = s ∧
      anchorOf owner (some (p :: rest)) ≠ .home := by
  have hp : owner p = s := owned p (by simp)
  have ha : anchorOf owner (some (p :: rest)) = p := by
    simp [anchorOf, anchorWrite, route, hp, other]
  refine ⟨ha, by rw [ha, hp], ?_⟩
  rw [ha]
  intro h
  rw [h, homeOwned] at hp
  exact other hp.symm

/-- A write whose first place home owns is anchored at home. -/
theorem a_write_on_home_is_anchored_at_home (owner : Place → Nat) (p : Place) (rest : List Place)
    (homed : owner p = homeShard) : anchorOf owner (some (p :: rest)) = .home := by
  simp [anchorOf, anchorWrite, route, homed]

/-- `finish`: the effects carry the anchor, and the claim is sealed from the evidence alone. -/
structure Finished (E V : Type) where
  effects : E
  anchor : Place
  claim : V

def finish {E Ev V : Type} («seal» : Ev → V) (anchor : Place) (effects : E) (evidence : Ev) : Finished E V :=
  { effects := effects, anchor := anchor, claim := «seal» evidence }

/-- The anchor only chooses the shard that decides the request: two anchors seal the same claim. -/
theorem the_anchor_never_chooses_the_claim {E Ev V : Type} («seal» : Ev → V) (a b : Place) (effects : E)
    (evidence : Ev) : (finish «seal» a effects evidence).claim = (finish «seal» b effects evidence).claim :=
  rfl

/-! ## Controls -/

namespace Controls

/-- Mutation: `open_across` without `part_at`, sealing the claim at home's part's own cut. -/
def batchBaseWithoutPartAt {H : Type} : View H → Option (Read H)
  | .one r => some r
  | .across _ parts => homePart parts

/-- Mutation: `part_at` accepting a cut below the part's. -/
def partAtLoose {H : Type} (part : Read H) (c : Cut) : Option (Read H) :=
  if c.db ≠ part.cut.db then none else some { head := part.head, cut := c }

def homeAt3 : Read Unit := { head := (), cut := { db := 1, position := 3 } }
def peerAt5 : Read Unit := { head := (), cut := { db := 1, position := 5 } }
def readAt5 : View Unit := .across { db := 1, position := 5 } [(0, homeAt3), (1, peerAt5)]

/-- Without `part_at` the claim is scoped at home's part's cut 3; the peer's write at 5, which the read saw, then
refuses the claim on every later log, so the write reads stale forever. With `part_at` it is scoped at 5 and passes. -/
theorem dropping_part_at_reads_a_peer_s_seen_write_stale_forever :
    ((batchBaseWithoutPartAt readAt5).map (fun b => (claimScope b).position)) = some 3 ∧
      ((batchBase readAt5).map (fun b => (claimScope b).position)) = some 5 ∧
      (∀ later : List Nat, unchanged 3 (5 :: later) (fun _ => true) = false) ∧
      unchanged 5 [5] (fun _ => true) = true := by
  refine ⟨by decide, by decide, ?_, by decide⟩
  intro later
  simp [unchanged]

/-- A loose `part_at` re-cuts the peer's part below its own batch at 5, so the claim refuses the part's own write. -/
theorem a_part_at_below_the_part_refuses_the_part_s_own_write :
    partAt peerAt5 { db := 1, position := 3 } = none ∧
      ((partAtLoose peerAt5 { db := 1, position := 3 }).map (fun b => (claimScope b).position)) = some 3 ∧
      unchanged 3 [5] (fun _ => true) = false := by
  refine ⟨?_, by decide, by decide⟩
  simp [partAt, peerAt5]

def homeRows : PartRows := { shard := 0, tables := [3], rows := [] }
def peerRows : PartRows := { shard := 1, tables := [3], rows := [(3, 9, 42, 7)] }

/-- Mutation: look an entity up only in home's part. -/
def materializeHomeOnly (base : PartRows) (parts : List PartRows) (table iid : Nat) : Option (Nat × Nat) :=
  lookup base table iid

theorem a_home_only_lookup_misses_a_peer_s_row :
    materializeHomeOnly homeRows [peerRows] 3 9 = none ∧ materialize homeRows [peerRows] 3 9 = some (42, 7) := by
  decide

/-- Mutation: anchor every write at `Home`. -/
def anchorAtHome (owner : Place → Nat) (places : Option (List Place)) : Place := .home

def ownerByKey : Place → Nat
  | .home => 0
  | .placed key => if key < 5 then 0 else 1

theorem anchoring_at_home_sends_another_shard_s_write_to_home :
    ownerByKey (anchorAtHome ownerByKey (some [.placed 7])) = 0 ∧
      anchorOf ownerByKey (some [.placed 7]) = .placed 7 ∧ ownerByKey (anchorOf ownerByKey (some [.placed 7])) = 1 := by
  decide

end Controls

end RTDB.Multi.JoinedRead
