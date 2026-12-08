import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §8 ("Root of roots"), §11 F6/F7: home's `RootPublish` carries the frame chain at its beacon.

Home's root group is appended with the log to itself (`Home::append_exclusive`): its records, a `Beacon` at `p − 1` and
the `RootPublish` at `p` with `through = p − 1`. `Home::append_rooted` appends the records first, checks the
`RootPublish` lands right after the record it covers (`through + 1 = at`, `from ≤ at`), reads the chain
`fold(chain_link, c0, evidence(f) for f in from..=through)` back from the durable log (`HomeLog::chain`), seals it into
the `RootPublish` and appends that alone. `(c0, from)` is the anchor `CatalogFlush` holds: at the start the newest
root's `(chain, through + 1)` or `(chain_seed(database), log_floor)` (`FlushRead::chain_from`), after each flush the
sealed chain and the `RootPublish`'s own position, `(sealed, p)`.

Laws:
- the sealed chain is `FlushRead::chain_at`'s for a root covering `p − 1` (both link from the newest root's anchor);
- linking composes, so after any ascending sequence of flushes the anchor's chain is the chain linked from the seed over
  every frame below the anchor's position: each root's chain is the whole log's chain at its beacon, whatever roots
  came between;
- the `RootPublish` covers exactly the records before it: every record of its group lies in `from..=through`;
- a failed chain read appends no `RootPublish`, and its version leaves the outstanding set unappended: a hole.

Production correspondence (`shells/root-chain.json`):
- `rust/crates/writer/src/multi/shard/home.rs`: `Home::{append_exclusive, append_rooted}`, `sealed_root`;
- `rust/crates/writer/src/multi/shard/home_log.rs`: `SegmentHomeLog::chain` (and `HomeLog::chain`'s refusal);
- `rust/crates/writer/src/multi/shard/catalog_flush.rs`: `CatalogFlush::flush_home` (the `RootPublish` at the beacon,
  the anchor moved to `(sealed, bound.lsn)`);
- `rust/crates/writer/src/multi/flush.rs`: `FlushRead::{chain_from, chain_at}`;
- `rust/crates/writer/src/multi/shard/sharded.rs`: `start_shards` takes the anchor from `chain_from`.
The unit test `shards_flush_into_their_own_catalogs_and_home_publishes_the_root_of_roots_a_replay_opens`
(`rust/crates/writer/src/multi/tests/seated.rs`) checks the sealed chain against a link over the log.
-/

namespace RTDB.Multi.RootChain

variable {D : Type}

/-- `n` frames from `f`, linked into `c` in log order. -/
def linkN (link : D → D → D) (ev : Nat → D) : D → Nat → Nat → D
  | c, _, 0 => c
  | c, f, n + 1 => linkN link ev (link c (ev f)) (f + 1) n

/-- The chain `c` linked over `from..=through`. -/
def chainThrough (link : D → D → D) (ev : Nat → D) (c : D) (lo through : Nat) : D :=
  linkN link ev c lo (through + 1 - lo)

theorem linkN_add (link : D → D → D) (ev : Nat → D) : ∀ (m n : Nat) (c : D) (f : Nat),
    linkN link ev c f (m + n) = linkN link ev (linkN link ev c f m) (f + m) n
  | 0, n, c, f => by simp [linkN]
  | m + 1, n, c, f => by
    have h : m + 1 + n = (m + n) + 1 := by omega
    rw [h]
    simp only [linkN]
    rw [linkN_add link ev m n (link c (ev f)) (f + 1)]
    have h' : f + 1 + m = f + (m + 1) := by omega
    rw [h']

/-- Linking from a root's anchor continues the chain linked up to it. -/
theorem chains_compose (link : D → D → D) (ev : Nat → D) (c : D) (lo p q : Nat) (h1 : 1 ≤ p) (h2 : lo ≤ p)
    (h3 : p ≤ q) :
    chainThrough link ev (chainThrough link ev c lo (p - 1)) p (q - 1) = chainThrough link ev c lo (q - 1) := by
  unfold chainThrough
  have hi : p - 1 + 1 - lo = p - lo := by omega
  have ho : q - 1 + 1 - p = q - p := by omega
  have hw : q - 1 + 1 - lo = (p - lo) + (q - p) := by omega
  rw [hi, ho, hw, linkN_add]
  have hp : lo + (p - lo) = p := by omega
  rw [hp]

/-! ## One flush -/

/-- The chain `append_rooted` seals for a `RootPublish` at `p` (covering `p − 1`) from the anchor `(c0, from)`. -/
def seal (link : D → D → D) (ev : Nat → D) (anchor : D × Nat) (p : Nat) : D :=
  chainThrough link ev anchor.1 anchor.2 (p - 1)

/-- `FlushRead::chain_at(through)` from the newest root's `(chain, through + 1)`. -/
def chainAt (link : D → D → D) (ev : Nat → D) (newest : D × Nat) (through : Nat) : D :=
  chainThrough link ev newest.1 newest.2 through

/-- After a flush the anchor is the sealed chain and the `RootPublish`'s position. -/
def afterFlush (link : D → D → D) (ev : Nat → D) (anchor : D × Nat) (p : Nat) : D × Nat := (seal link ev anchor p, p)

theorem the_sealed_chain_is_chain_at_the_beacon (link : D → D → D) (ev : Nat → D) (anchor : D × Nat) (p : Nat) :
    seal link ev anchor p = chainAt link ev anchor (p - 1) := rfl

/-- The anchor after a flush is the new root's `(chain, through + 1)`, the one `chain_from` reads off it. -/
theorem the_anchor_is_the_new_root_s (link : D → D → D) (ev : Nat → D) (anchor : D × Nat) (p : Nat) (hp : 1 ≤ p) :
    afterFlush link ev anchor p = (seal link ev anchor p, (p - 1) + 1) := by
  simp only [afterFlush]
  congr 1
  omega

/-! ## Every flush after it -/

/-- Root positions after `start`, each at or after the one before. -/
def Ascending : Nat → List Nat → Prop
  | _, [] => True
  | s, p :: rest => s ≤ p ∧ Ascending p rest

def flushes (link : D → D → D) (ev : Nat → D) (anchor : D × Nat) (ps : List Nat) : D × Nat :=
  ps.foldl (afterFlush link ev) anchor

/-- From the seed `(c0, from0)`, every anchor's chain is the seed linked over every frame below the anchor's position. -/
theorem every_root_s_chain_is_the_log_s_chain_at_its_beacon (link : D → D → D) (ev : Nat → D) (c0 : D) (from0 : Nat)
    (h0 : 1 ≤ from0) : ∀ (ps : List Nat) (a : D × Nat), from0 ≤ a.2 → a.1 = chainThrough link ev c0 from0 (a.2 - 1) →
      Ascending a.2 ps →
      (flushes link ev a ps).1 = chainThrough link ev c0 from0 ((flushes link ev a ps).2 - 1) ∧
        from0 ≤ (flushes link ev a ps).2
  | [], a, hf, ha, _ => ⟨ha, hf⟩
  | p :: rest, a, hf, ha, hasc => by
    have hp : a.2 ≤ p := hasc.1
    have hnext : (afterFlush link ev a p).1 = chainThrough link ev c0 from0 ((afterFlush link ev a p).2 - 1) := by
      simp only [afterFlush, seal]
      rw [ha]
      exact chains_compose link ev c0 from0 a.2 p (by omega) hf hp
    have := every_root_s_chain_is_the_log_s_chain_at_its_beacon link ev c0 from0 h0 rest (afterFlush link ev a p)
      (by simp only [afterFlush]; omega) hnext hasc.2
    simpa only [flushes, List.foldl_cons] using this

/-- The seed anchor: nothing linked yet. -/
theorem the_seed_is_the_empty_chain (link : D → D → D) (ev : Nat → D) (c0 : D) (from0 : Nat) (h0 : 1 ≤ from0) :
    c0 = chainThrough link ev c0 from0 (from0 - 1) := by
  unfold chainThrough
  have : from0 - 1 + 1 - from0 = 0 := by omega
  rw [this] <;> rfl

/-! ## The group and its `RootPublish` -/

/-- `append_rooted`'s check: the `RootPublish` lands at `at`, right after the record it covers, and the anchor's position
is not above it. -/
def coversTheRecordBefore (through pos lo : Nat) : Prop := through + 1 = pos ∧ lo ≤ pos

/-- The group's records land at `next .. at − 1` and its `RootPublish` at `at`: when the check passes, every record of
the group lies in the linked range `from..=through`, and the root's frame itself does not. -/
theorem the_root_covers_every_record_of_its_group (through pos lo next : Nat) (hcheck : coversTheRecordBefore through pos lo)
    (hfrom : lo ≤ next) : ∀ q, next ≤ q → q < pos → lo ≤ q ∧ q ≤ through := by
  intro q hq hlt
  obtain ⟨h1, h2⟩ := hcheck
  omega

/-- `append_rooted`'s outcome: the frames appended and the sealed chain, or `none` when the chain read fails, after the
group's records were appended and before the `RootPublish` is. -/
def appendRooted (records : List Nat) (root : Nat) (chainRead : Option D) : List Nat × Option D :=
  match chainRead with
  | some sealed => (records ++ [root], some sealed)
  | none => (records, none)

/-- `append_exclusive` takes every version of the group out of the outstanding set, appended or not. -/
def afterGroup (outstanding versions : List Nat) : List Nat := outstanding.filter (fun v => decide (v ∉ versions))

theorem a_failed_chain_read_leaves_the_root_s_version_a_hole (records : List Nat) (root : Nat) (outstanding : List Nat)
    (fresh : root ∉ records) :
    root ∉ (appendRooted (D := D) records root none).1 ∧ root ∉ afterGroup outstanding (records ++ [root]) := by
  constructor
  · simpa [appendRooted] using fresh
  · simp [afterGroup]

/-! ## Controls -/

namespace Controls

def link (c e : Nat) : Nat := c + e + 1
def ev (i : Nat) : Nat := i

/-- From the seed 0 at position 1, a root at 4 seals the chain over frames 1, 2 and 3 (its beacon at 3). -/
theorem the_root_at_four_seals_frames_one_to_three : seal link ev (0, 1) 4 = 9 := by decide

/-- Mutation: the `RootPublish` keeps `chain: [0; 32]`. -/
theorem an_unsealed_root_differs : (0 : Nat) ≠ seal link ev (0, 1) 4 := by decide

/-- Mutation: linking from the beacon's successor (through `p − 2`) drops the beacon's evidence. -/
theorem dropping_the_beacon_differs : chainThrough link ev 0 1 (4 - 2) ≠ seal link ev (0, 1) 4 := by decide

/-- Mutation: after the first root the anchor keeps its old position, so the second root links frames 1 to 3 again. With
the anchor moved, the second root's chain is the log's chain at its beacon. -/
theorem a_stale_anchor_relinks_the_first_root_s_frames :
    chainThrough link ev (seal link ev (0, 1) 4) 1 (6 - 1) ≠ seal link ev (afterFlush link ev (0, 1) 4) 6 ∧
      seal link ev (afterFlush link ev (0, 1) 4) 6 = chainThrough link ev 0 1 (6 - 1) := by
  decide

/-- Ablation: an anchor never moved from the seed gives the same chain, by composition; it only reads the whole log,
which fails once the log is trimmed. -/
theorem a_frozen_seed_anchor_gives_the_same_chain :
    seal link ev (0, 1) 6 = seal link ev (afterFlush link ev (0, 1) 4) 6 := by
  decide

/-- Mutation: the `RootPublish` goes in the same append as its records; the chain read before that append sees only the
frames durable before the group (here frame 1 of a group at 2 and 3), not its records. -/
theorem sealing_before_the_records_land_misses_them :
    chainThrough link ev 0 1 (2 - 1) ≠ seal link ev (0, 1) 4 := by
  decide

end Controls

end RTDB.Multi.RootChain
