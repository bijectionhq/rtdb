import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §4 ("Fresh read, several shards"), §7 (iid prefix = place), V3: a read across shards serves each shard's
owned rows once, under every captured erase.

A read across shards holds one partition per share `PartitionShare::shares_of(s, placement)` of each shard `s` it reads.
An iid is its sixteen bytes read big-endian, so the derived byte order on `Iid` is `Nat`'s order on `i < TOP * REST`,
and its four-byte prefix is `i / REST`.

- `shares_of(s)` for a shard other than home is one share per prefix range `s` owns (`Self::prefixes`, from the start
  prefix's lowest iid `start ++ 0x00..` to the last prefix's highest `(end - 1) ++ 0xff..`). For home, while no other
  shard owns a range, it is `[Whole]`; otherwise it is the gaps the other shards' ranges leave, sorted and walked with
  `next = max(next, end)`, then the share of the tables placed at `Home`.
- `of_table` reads a `Home` table only in `Whole` or the share whose `home` holds, and a placed table only in `Whole` or
  in its share's iid range; `ScanCursor::open` skips a partition whose share reads none of the table and otherwise
  confines its read to the share (`read.confined`), and a confined partition scan yields only rows inside the range.
- A shared read takes no index acceleration and no fragment split (`shells/shard-shares.json`), so `scanRows` is every
  scan path it can take.
- Each partition is its shard's `Read` cloned (`Partition::new(read.clone(), share)`), and every such read went through
  the masking `read` or `open` of `fold-persisted/src/read.rs`, so a partition scans only its shard's masked rows.

Laws:
- (a) under a well-formed placement whose ranges of shards other than home are disjoint, the partitions of a read of
  distinct shards serve every iid at most once, and exactly once when the read holds home and every shard owning a
  range; a table placed at `Home` is served by exactly one partition, home's;
- (b) a partition yields only rows its share serves, so a stale copy (a split receiver's copy of its giver's rows, a
  giver's of the moved places) is never yielded, and each row its owner holds is yielded exactly once across the read;
- (c) a partition scans only its own snapshot's rows, so an erase captured in a shard's read masks the row in every
  partition of that shard (`shells/captured-erasure.json` per share);
- (d) at N = 1 home is read `Whole`, a whole share scans every row, and the statement cap is the one-shard cap; across
  shards each partition's cap is at most the read's and its own head's.

Production correspondence (`shells/shard-shares.json`):
- `rust/crates/fold-persisted/src/read/partition_share.rs`: `PartitionShare::{of_table, shares_of, prefixes}`, `TOP`;
- `rust/crates/fold-persisted/src/read/capture.rs`: `DatabaseCapture::{from_sharded, with_system_time_cap}`,
  `AdmittedRead::{unloaded, open}` (each part through `super::read` / `super::open`);
- `rust/crates/query/src/context.rs`: `DatabaseSnapshot::{from_capture, share, is_shared, narrowed_to}`,
  `cap_system_time`;
- `rust/crates/query/src/scan/open.rs`: `ScanCursor::open` (no acceleration or fragmenter on a shared read, the
  `of_table` skip, `read.confined = confined` on the primary path);
- `rust/crates/query-scan/src/partition.rs`: `path_matches` and the `range_lower`/`range_upper` clamp.
-/

namespace RTDB.Multi.ShardShares

/-- The exclusive end of the four-byte prefix space, `2^32` (`partition_share.rs` `TOP`). -/
def TOP : Nat := 4294967296

/-- The iids sharing one prefix, `2^96`: the twelve bytes after it. -/
def REST : Nat := 79228162514264337593543950336

/-- One prefix range of a shard other than home: `PlacedRange::Prefixes { start, end }`, `end = None` read as `TOP`. -/
structure PRange where
  shard : Nat
  start : Nat
  stop : Nat
deriving DecidableEq

/-- `PartitionShare`: `Whole`, or `Shard { placed, home }` with `placed` an inclusive iid range. -/
inductive Share where
  | whole
  | shard (placed : Option (Nat × Nat)) (home : Bool)

/-- A table's placement class: at `Home`, or placed into the prefix space. -/
inductive Cls where
  | home
  | placed

/-- `PartitionShare::of_table`. -/
def ofTable : Share → Cls → Option (Option (Nat × Nat))
  | .whole, _ => some none
  | .shard _ home, .home => if home then some none else none
  | .shard placed _, .placed => placed.map some

/-- A confined read admits an iid inside its inclusive range; an unconfined one every iid. -/
def inRange : Option (Nat × Nat) → Nat → Bool
  | none, _ => true
  | some (lo, hi), i => decide (lo ≤ i) && decide (i ≤ hi)

/-- The share serves iid `i` of a table of class `c`. -/
def serves (x : Share) (c : Cls) (i : Nat) : Bool :=
  match ofTable x c with
  | none => false
  | some confined => inRange confined i

/-- What a partition's scan yields of its snapshot's rows (their iids): nothing where `of_table` is `None` (the
`continue`), and otherwise the rows inside the confined range (`read.confined`, `path_matches`, the row clamp). -/
def scanRows (x : Share) (c : Cls) (rows : List Nat) : List Nat :=
  match ofTable x c with
  | none => []
  | some confined => rows.filter (inRange confined)

/-- `PartitionShare::prefixes(start, end)`: `iid(start, 0x00)` to `iid(end - 1, 0xff)`. -/
def prefixes (start stop : Nat) : Share := .shard (some (start * REST, stop * REST - 1)) false

/-- `shares_of`'s gap walk from `next`: a gap below each range that starts above `next`, `next = max(next, end)`, and
the last gap up to `TOP`. -/
def gapsFrom : Nat → List (Nat × Nat) → List (Nat × Nat)
  | n, [] => if n < TOP then [(n, TOP)] else []
  | n, r :: rest => if n < r.1 then (n, r.1) :: gapsFrom (max n r.2) rest else gapsFrom (max n r.2) rest

/-- `sort_unstable` on `(u64, u64)`: the lexicographic order. -/
def lexLe (a b : Nat × Nat) : Bool := decide (a.1 < b.1) || (decide (a.1 = b.1) && decide (a.2 ≤ b.2))

/-- `others`: every prefix range of a shard other than home. -/
def others (ranges : List PRange) : List (Nat × Nat) := ranges.map (fun ρ => (ρ.start, ρ.stop))

def sortedOthers (ranges : List PRange) : List (Nat × Nat) := (others ranges).mergeSort lexLe

/-- `PartitionShare::shares_of`. -/
def sharesOf (ranges : List PRange) (s : Nat) : List Share :=
  if s ≠ 0 then (ranges.filter (fun ρ => ρ.shard == s)).map (fun ρ => prefixes ρ.start ρ.stop)
  else if (others ranges).isEmpty then [.whole]
  else (gapsFrom 0 (sortedOthers ranges)).map (fun g => prefixes g.1 g.2) ++ [.shard none true]

/-- `DatabaseCapture::from_sharded`: one partition per share of each shard read, tagged with its shard. -/
def partsBy (f : Nat → List Share) (S : List Nat) : List (Nat × Share) :=
  S.flatMap (fun s => (f s).map (fun x => (s, x)))

def parts (ranges : List PRange) (S : List Nat) : List (Nat × Share) := partsBy (sharesOf ranges) S

/-- `DatabaseSnapshot::is_shared`. -/
def isShared (xs : List Share) : Bool :=
  xs.any (fun x => match x with
    | .whole => false
    | .shard _ _ => true)

/-- `cap_system_time`'s partition cap: `existing.min(cap)`, and across shards also the partition's own head. -/
def partitionCap (shared : Bool) (existing cap head : Nat) : Nat :=
  if shared then min (min existing cap) head else min existing cap

/-- The placement map's ranges: of shards other than home, nonempty, inside the prefix space. -/
def WellFormed (ranges : List PRange) : Prop := ∀ ρ ∈ ranges, ρ.shard ≠ 0 ∧ ρ.start < ρ.stop ∧ ρ.stop ≤ TOP

/-- No prefix lies in two ranges of the placement map. -/
def DisjointRanges (ranges : List PRange) : Prop :=
  ranges.Pairwise (fun a b => ∀ p, ¬(a.start ≤ p ∧ p < a.stop ∧ b.start ≤ p ∧ p < b.stop))

/-- The shard owning iid `i` of a table of class `c`: home for a `Home` table; for a placed table, the shard of the
range holding its prefix, else home. -/
def Owner (ranges : List PRange) : Cls → Nat → Nat → Prop
  | .home, _, s => s = 0
  | .placed, i, s => (s ≠ 0 ∧ ∃ ρ ∈ ranges, ρ.shard = s ∧ ρ.start ≤ i / REST ∧ i / REST < ρ.stop) ∨
      (s = 0 ∧ ∀ ρ ∈ ranges, ¬(ρ.start ≤ i / REST ∧ i / REST < ρ.stop))

/-! ## List facts -/

theorem pairwise_mem {α : Type} {R : α → α → Prop} {a b : α} (ne : a ≠ b) :
    ∀ {l : List α}, l.Pairwise R → a ∈ l → b ∈ l → R a b ∨ R b a
  | [], _, ha, _ => by simp at ha
  | x :: rest, pw, ha, hb => by
    have ⟨hx, hrest⟩ := List.pairwise_cons.mp pw
    rcases List.mem_cons.mp ha with rfl | ha'
    · rcases List.mem_cons.mp hb with rfl | hb'
      · exact absurd rfl ne
      · exact Or.inl (hx b hb')
    · rcases List.mem_cons.mp hb with rfl | hb'
      · exact Or.inr (hx a ha')
      · exact pairwise_mem ne hrest ha' hb'

theorem pairwise_map_of {α β : Type} {R : α → α → Prop} {S : β → β → Prop} (f : α → β) :
    ∀ {l : List α}, l.Pairwise R → (∀ a ∈ l, ∀ b ∈ l, R a b → S (f a) (f b)) → (l.map f).Pairwise S
  | [], _, _ => List.Pairwise.nil
  | x :: rest, pw, h => by
    have ⟨hx, hrest⟩ := List.pairwise_cons.mp pw
    show (f x :: rest.map f).Pairwise S
    refine List.pairwise_cons.mpr ⟨?_, pairwise_map_of f hrest
      (fun a ha b hb => h a (List.mem_cons_of_mem _ ha) b (List.mem_cons_of_mem _ hb))⟩
    intro y hy
    obtain ⟨b, hb, rfl⟩ := List.mem_map.mp hy
    exact h x List.mem_cons_self b (List.mem_cons_of_mem _ hb) (hx b hb)

theorem length_filter_le_one {α : Type} (P : α → Bool) :
    ∀ {l : List α}, l.Pairwise (fun a b => ¬(P a = true ∧ P b = true)) → (l.filter P).length ≤ 1
  | [], _ => by simp
  | a :: rest, pw => by
    have ⟨ha, hrest⟩ := List.pairwise_cons.mp pw
    cases hPa : P a with
    | true =>
      have empty : rest.filter P = [] := List.filter_eq_nil_iff.mpr (fun b hb hPb => ha b hb ⟨hPa, hPb⟩)
      rw [List.filter_cons_of_pos hPa, empty]
      simp
    | false =>
      have hn : ¬ P a = true := by rw [hPa]; decide
      rw [List.filter_cons_of_neg hn]
      exact length_filter_le_one P hrest

theorem length_filter_eq_one {α : Type} (P : α → Bool) :
    ∀ {l : List α}, l.Pairwise (fun a b => ¬(P a = true ∧ P b = true)) → (∃ a ∈ l, P a = true) →
      (l.filter P).length = 1
  | [], _, ex => by
    obtain ⟨a, ha, _⟩ := ex
    simp at ha
  | a :: rest, pw, ex => by
    have ⟨ha, hrest⟩ := List.pairwise_cons.mp pw
    cases hPa : P a with
    | true =>
      have empty : rest.filter P = [] := List.filter_eq_nil_iff.mpr (fun b hb hPb => ha b hb ⟨hPa, hPb⟩)
      rw [List.filter_cons_of_pos hPa, empty]
      rfl
    | false =>
      have hn : ¬ P a = true := by rw [hPa]; decide
      rw [List.filter_cons_of_neg hn]
      obtain ⟨w, hw, hPw⟩ := ex
      rcases List.mem_cons.mp hw with rfl | hw'
      · rw [hPa] at hPw
        exact absurd hPw (by decide)
      · exact length_filter_eq_one P hrest ⟨w, hw', hPw⟩

/-! ## A share's iid range -/

theorem in_prefixes (a b i : Nat) (hab : a < b) :
    (decide (a * REST ≤ i) && decide (i ≤ b * REST - 1)) = true ↔ a ≤ i / REST ∧ i / REST < b := by
  simp only [Bool.and_eq_true, decide_eq_true_eq]
  unfold REST
  constructor
  · intro h
    exact ⟨by omega, by omega⟩
  · intro h
    exact ⟨by omega, by omega⟩

/-- A prefix share serves exactly the placed iids whose prefix lies in `[a, b)`: the `0x00` and `0xff` fills make the
inclusive iid range cover every iid of the first and the last prefix. -/
theorem serves_prefixes (a b i : Nat) (hab : a < b) :
    serves (prefixes a b) .placed i = true ↔ a ≤ i / REST ∧ i / REST < b := by
  show (decide (a * REST ≤ i) && decide (i ≤ b * REST - 1)) = true ↔ a ≤ i / REST ∧ i / REST < b
  exact in_prefixes a b i hab

theorem prefixes_never_serve_home (a b i : Nat) : ¬ serves (prefixes a b) .home i = true := by
  intro h
  have h' : serves (prefixes a b) .home i = false := rfl
  rw [h'] at h
  exact absurd h (by decide)

theorem the_home_share_never_serves_a_placed_table (i : Nat) : ¬ serves (.shard none true) .placed i = true := by
  intro h
  have h' : serves (.shard none true) .placed i = false := rfl
  rw [h'] at h
  exact absurd h (by decide)

theorem the_home_share_serves_every_home_row (i : Nat) : serves (.shard none true) .home i = true := rfl

theorem a_whole_share_serves_every_row (c : Cls) (i : Nat) : serves .whole c i = true := by
  cases c <;> rfl

/-! ## The gap walk -/

theorem gaps_bounds : ∀ (l : List (Nat × Nat)) (n : Nat), (∀ r ∈ l, r.1 ≤ TOP) →
    ∀ g ∈ gapsFrom n l, n ≤ g.1 ∧ g.1 < g.2 ∧ g.2 ≤ TOP
  | [], n, _, g, hg => by
    simp only [gapsFrom] at hg
    split at hg
    · rename_i h
      rw [List.mem_singleton] at hg
      subst hg
      exact ⟨Nat.le_refl n, h, Nat.le_refl TOP⟩
    · simp at hg
  | r :: rest, n, wf, g, hg => by
    have tail := gaps_bounds rest (max n r.2) (fun r' hr' => wf r' (List.mem_cons_of_mem _ hr'))
    simp only [gapsFrom] at hg
    split at hg
    · rename_i h
      rcases List.mem_cons.mp hg with rfl | hg'
      · exact ⟨Nat.le_refl n, h, wf r List.mem_cons_self⟩
      · have ⟨h1, h2, h3⟩ := tail g hg'
        exact ⟨Nat.le_trans (Nat.le_max_left n r.2) h1, h2, h3⟩
    · have ⟨h1, h2, h3⟩ := tail g hg
      exact ⟨Nat.le_trans (Nat.le_max_left n r.2) h1, h2, h3⟩

theorem gaps_pairwise : ∀ (l : List (Nat × Nat)) (n : Nat), (∀ r ∈ l, r.1 < r.2 ∧ r.2 ≤ TOP) →
    (gapsFrom n l).Pairwise (fun g h => g.2 ≤ h.1)
  | [], n, _ => by
    simp only [gapsFrom]
    split
    · simp
    · exact List.Pairwise.nil
  | r :: rest, n, wf => by
    have wf' : ∀ r' ∈ rest, r'.1 < r'.2 ∧ r'.2 ≤ TOP := fun r' hr' => wf r' (List.mem_cons_of_mem _ hr')
    have tail := gaps_pairwise rest (max n r.2) wf'
    simp only [gapsFrom]
    split
    · refine List.pairwise_cons.mpr ⟨?_, tail⟩
      intro g hg
      have hb := gaps_bounds rest (max n r.2)
        (fun r' hr' => Nat.le_of_lt (Nat.lt_of_lt_of_le (wf' r' hr').1 (wf' r' hr').2)) g hg
      have hr := wf r List.mem_cons_self
      have hm := Nat.le_max_right n r.2
      show r.1 ≤ g.1
      exact Nat.le_of_lt (Nat.lt_of_lt_of_le hr.1 (Nat.le_trans hm hb.1))
    · exact tail

/-- No gap meets a range of the sorted list it walked. -/
theorem gaps_out : ∀ (l : List (Nat × Nat)) (n : Nat), l.Pairwise (fun a b => a.1 ≤ b.1) →
    (∀ r ∈ l, r.1 < r.2 ∧ r.2 ≤ TOP) →
    ∀ g ∈ gapsFrom n l, ∀ p, g.1 ≤ p → p < g.2 → ∀ r ∈ l, ¬(r.1 ≤ p ∧ p < r.2)
  | [], _, _, _, _, _, _, _, _, r, hr => by simp at hr
  | r0 :: rest, n, sorted, wf, g, hg, p, h1, h2, r, hr => by
    have ⟨hfirst, hrest⟩ := List.pairwise_cons.mp sorted
    have wf' : ∀ r' ∈ rest, r'.1 < r'.2 ∧ r'.2 ≤ TOP := fun r' hr' => wf r' (List.mem_cons_of_mem _ hr')
    have later : ∀ g' ∈ gapsFrom (max n r0.2) rest, g'.1 ≤ p → p < g'.2 →
        ∀ r' ∈ r0 :: rest, ¬(r'.1 ≤ p ∧ p < r'.2) := by
      intro g' hg' l1 l2 r' hr'
      have hb := gaps_bounds rest (max n r0.2)
        (fun r'' hr'' => Nat.le_of_lt (Nat.lt_of_lt_of_le (wf' r'' hr'').1 (wf' r'' hr'').2)) g' hg'
      have hm := Nat.le_max_right n r0.2
      rcases List.mem_cons.mp hr' with rfl | hr''
      · intro hc
        obtain ⟨c1, c2⟩ := hc
        exact Nat.lt_irrefl _ (Nat.lt_of_le_of_lt (Nat.le_trans hm (Nat.le_trans hb.1 l1)) c2)
      · exact gaps_out rest (max n r0.2) hrest wf' g' hg' p l1 l2 r' hr''
    simp only [gapsFrom] at hg
    split at hg
    · rcases List.mem_cons.mp hg with rfl | hg'
      · have hp : p < r0.1 := h2
        rcases List.mem_cons.mp hr with rfl | hr'
        · intro hc
          obtain ⟨c1, c2⟩ := hc
          omega
        · have hle := hfirst r hr'
          intro hc
          obtain ⟨c1, c2⟩ := hc
          omega
      · exact later g hg' h1 h2 r hr
    · exact later g hg h1 h2 r hr

/-- Every prefix of the space that no range holds lies in a gap. -/
theorem gaps_cover : ∀ (l : List (Nat × Nat)) (n p : Nat), n ≤ p → p < TOP →
    (∀ r ∈ l, ¬(r.1 ≤ p ∧ p < r.2)) → ∃ g ∈ gapsFrom n l, g.1 ≤ p ∧ p < g.2
  | [], n, p, hn, ht, _ => by
    have h : n < TOP := Nat.lt_of_le_of_lt hn ht
    exact ⟨(n, TOP), by simp [gapsFrom, h], hn, ht⟩
  | r :: rest, n, p, hn, ht, out => by
    have hr := out r List.mem_cons_self
    by_cases hp : p < r.1
    · have hlt : n < r.1 := Nat.lt_of_le_of_lt hn hp
      refine ⟨(n, r.1), ?_, hn, hp⟩
      simp only [gapsFrom]
      rw [ite_eq_left hlt]
      exact List.mem_cons_self
    · have hge : r.2 ≤ p := by
        rcases Nat.lt_or_ge p r.2 with h | h
        · exact (hr ⟨Nat.not_lt.mp hp, h⟩).elim
        · exact h
      obtain ⟨g, hg, g1, g2⟩ := gaps_cover rest (max n r.2) p (Nat.max_le.mpr ⟨hn, hge⟩) ht
        (fun r' hr' => out r' (List.mem_cons_of_mem _ hr'))
      refine ⟨g, ?_, g1, g2⟩
      simp only [gapsFrom]
      split
      · exact List.mem_cons_of_mem _ hg
      · exact hg

/-! ## The other shards' sorted ranges -/

theorem lexLe_trans (a b c : Nat × Nat) (ab : lexLe a b = true) (bc : lexLe b c = true) : lexLe a c = true := by
  simp only [lexLe, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq] at *
  omega

theorem lexLe_total (a b : Nat × Nat) : (lexLe a b || lexLe b a) = true := by
  simp only [lexLe, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq]
  omega

theorem sorted_others (ranges : List PRange) : (sortedOthers ranges).Pairwise (fun a b => a.1 ≤ b.1) := by
  unfold sortedOthers
  exact (List.pairwise_mergeSort lexLe_trans lexLe_total _).imp (fun {a b} h => by
    simp only [lexLe, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq] at h
    omega)

theorem mem_sortedOthers (ranges : List PRange) (r : Nat × Nat) :
    r ∈ sortedOthers ranges ↔ ∃ ρ ∈ ranges, (ρ.start, ρ.stop) = r := by
  unfold sortedOthers others
  exact List.mem_mergeSort.trans List.mem_map

theorem sorted_wf (ranges : List PRange) (wf : WellFormed ranges) :
    ∀ r ∈ sortedOthers ranges, r.1 < r.2 ∧ r.2 ≤ TOP := by
  intro r hr
  obtain ⟨ρ, hρ, rfl⟩ := (mem_sortedOthers ranges r).mp hr
  exact ⟨(wf ρ hρ).2.1, (wf ρ hρ).2.2⟩

theorem sorted_starts (ranges : List PRange) (wf : WellFormed ranges) :
    ∀ r ∈ sortedOthers ranges, r.1 ≤ TOP :=
  fun r hr => Nat.le_of_lt (Nat.lt_of_lt_of_le (sorted_wf ranges wf r hr).1 (sorted_wf ranges wf r hr).2)

/-! ## `shares_of` -/

theorem sharesOf_nonhome (ranges : List PRange) {s : Nat} (hs : s ≠ 0) :
    sharesOf ranges s = (ranges.filter (fun ρ => ρ.shard == s)).map (fun ρ => prefixes ρ.start ρ.stop) := by
  unfold sharesOf
  exact ite_eq_left hs

/-- Home alone is read whole. -/
theorem sharesOf_alone : sharesOf [] 0 = [.whole] := by
  first
    | rfl
    | (unfold sharesOf; simp [others])

theorem sharesOf_home (ranges : List PRange) (hne : ranges ≠ []) :
    sharesOf ranges 0 =
      (gapsFrom 0 (sortedOthers ranges)).map (fun g => prefixes g.1 g.2) ++ [.shard none true] := by
  have h0 : ¬ ((0 : Nat) ≠ 0) := fun h => h rfl
  have h1 : ¬ ((others ranges).isEmpty = true) := by
    cases ranges with
    | nil => exact absurd rfl hne
    | cons ρ rest => simp [others]
  unfold sharesOf
  rw [ite_eq_right h0, ite_eq_right h1]

theorem mem_parts {ranges : List PRange} {S : List Nat} {y : Nat × Share} (hy : y ∈ parts ranges S) :
    y.1 ∈ S ∧ y.2 ∈ sharesOf ranges y.1 := by
  unfold parts partsBy at hy
  obtain ⟨s, hs, hy'⟩ := List.mem_flatMap.mp hy
  obtain ⟨x, hx, rfl⟩ := List.mem_map.mp hy'
  exact ⟨hs, hx⟩

theorem parts_mem {ranges : List PRange} {S : List Nat} {s : Nat} {x : Share} (hs : s ∈ S)
    (hx : x ∈ sharesOf ranges s) : (s, x) ∈ parts ranges S := by
  unfold parts partsBy
  exact List.mem_flatMap.mpr ⟨s, hs, List.mem_map.mpr ⟨x, hx, rfl⟩⟩

/-! ## (a) Each iid is served once -/

/-- A share of shard `s` serving iid `i` names `s` as `i`'s owner. -/
theorem serving_owner (ranges : List PRange) (wf : WellFormed ranges) (s : Nat) (x : Share)
    (hx : x ∈ sharesOf ranges s) (c : Cls) (i : Nat) (h : serves x c i = true) : Owner ranges c i s := by
  by_cases hs : s = 0
  · subst hs
    cases c with
    | home => exact rfl
    | placed =>
      refine Or.inr ⟨rfl, ?_⟩
      by_cases hne : ranges = []
      · subst hne
        intro ρ hρ
        simp at hρ
      · rw [sharesOf_home ranges hne] at hx
        rcases List.mem_append.mp hx with hg | hh
        · obtain ⟨g, inGap, rfl⟩ := List.mem_map.mp hg
          have hb := gaps_bounds _ 0 (sorted_starts ranges wf) g inGap
          have ⟨lo, hi⟩ := (serves_prefixes g.1 g.2 i hb.2.1).mp h
          intro ρ hρ
          exact gaps_out _ 0 (sorted_others ranges) (sorted_wf ranges wf) g inGap (i / REST) lo hi
            (ρ.start, ρ.stop) ((mem_sortedOthers ranges _).mpr ⟨ρ, hρ, rfl⟩)
        · rw [List.mem_singleton] at hh
          subst hh
          exact absurd h (the_home_share_never_serves_a_placed_table i)
  · rw [sharesOf_nonhome ranges hs] at hx
    obtain ⟨ρ, hρ, rfl⟩ := List.mem_map.mp hx
    have ⟨mem, eq⟩ := List.mem_filter.mp hρ
    have wfρ := wf ρ mem
    cases c with
    | home => exact absurd h (prefixes_never_serve_home ρ.start ρ.stop i)
    | placed =>
      have ⟨lo, hi⟩ := (serves_prefixes ρ.start ρ.stop i wfρ.2.1).mp h
      exact Or.inl ⟨hs, ρ, mem, beq_iff_eq.mp eq, lo, hi⟩

/-- Under disjoint ranges an iid has one owner. -/
theorem owner_unique (ranges : List PRange) (dis : DisjointRanges ranges) (c : Cls) (i s s' : Nat)
    (h : Owner ranges c i s) (h' : Owner ranges c i s') : s = s' := by
  cases c with
  | home =>
    simp only [Owner] at h h'
    rw [h, h']
  | placed =>
    simp only [Owner] at h h'
    rcases h with ⟨hs, ρ, hρ, rfl, lo, hi⟩ | ⟨rfl, nobody⟩ <;>
      rcases h' with ⟨hs', ρ', hρ', rfl, lo', hi'⟩ | ⟨rfl, nobody'⟩
    · by_cases same : ρ.shard = ρ'.shard
      · exact same
      · have ne : ρ ≠ ρ' := fun e => same (congrArg PRange.shard e)
        rcases pairwise_mem ne dis hρ hρ' with d | d
        · exact (d (i / REST) ⟨lo, hi, lo', hi'⟩).elim
        · exact (d (i / REST) ⟨lo', hi', lo, hi⟩).elim
    · exact (nobody' ρ hρ ⟨lo, hi⟩).elim
    · exact (nobody ρ' hρ' ⟨lo', hi'⟩).elim
    · rfl

/-- Within one shard no two shares serve one iid. -/
theorem shares_pairwise (ranges : List PRange) (wf : WellFormed ranges) (dis : DisjointRanges ranges) (s : Nat)
    (c : Cls) (i : Nat) :
    (sharesOf ranges s).Pairwise (fun x y => ¬(serves x c i = true ∧ serves y c i = true)) := by
  by_cases hs : s = 0
  · subst hs
    by_cases hne : ranges = []
    · subst hne
      rw [sharesOf_alone]
      simp
    · rw [sharesOf_home ranges hne, List.pairwise_append]
      refine ⟨?_, by simp, ?_⟩
      · apply pairwise_map_of _ (gaps_pairwise _ 0 (sorted_wf ranges wf))
        intro g hg g' hg' gle hab
        obtain ⟨a, b⟩ := hab
        cases c with
        | home => exact prefixes_never_serve_home g.1 g.2 i a
        | placed =>
          have hb := gaps_bounds _ 0 (sorted_starts ranges wf) g hg
          have hb' := gaps_bounds _ 0 (sorted_starts ranges wf) g' hg'
          have ⟨l1, h1⟩ := (serves_prefixes g.1 g.2 i hb.2.1).mp a
          have ⟨l2, h2⟩ := (serves_prefixes g'.1 g'.2 i hb'.2.1).mp b
          have le' : g.2 ≤ g'.1 := gle
          generalize i / REST = p at l1 h1 l2 h2
          omega
      · intro x hx y hy hab
        obtain ⟨a, b⟩ := hab
        rw [List.mem_singleton] at hy
        subst hy
        obtain ⟨g, hg, rfl⟩ := List.mem_map.mp hx
        cases c with
        | home => exact prefixes_never_serve_home g.1 g.2 i a
        | placed => exact the_home_share_never_serves_a_placed_table i b
  · rw [sharesOf_nonhome ranges hs]
    apply pairwise_map_of _ (List.Pairwise.filter _ dis)
    intro ρ hρ ρ' hρ' d hab
    obtain ⟨a, b⟩ := hab
    have w := wf ρ (List.mem_filter.mp hρ).1
    have w' := wf ρ' (List.mem_filter.mp hρ').1
    cases c with
    | home => exact prefixes_never_serve_home ρ.start ρ.stop i a
    | placed =>
      have ⟨l1, h1⟩ := (serves_prefixes ρ.start ρ.stop i w.2.1).mp a
      have ⟨l2, h2⟩ := (serves_prefixes ρ'.start ρ'.stop i w'.2.1).mp b
      exact d (i / REST) ⟨l1, h1, l2, h2⟩

/-- Across the partitions of a read of distinct shards no two serve one iid. -/
theorem parts_pairwise (ranges : List PRange) (wf : WellFormed ranges) (dis : DisjointRanges ranges) (c : Cls)
    (i : Nat) : ∀ {S : List Nat}, S.Nodup →
      (parts ranges S).Pairwise (fun x y => ¬(serves x.2 c i = true ∧ serves y.2 c i = true))
  | [], _ => by simp [parts, partsBy]
  | s :: rest, nd => by
    have ⟨notin, nd'⟩ := List.nodup_cons.mp nd
    have unfolded : parts ranges (s :: rest) = (sharesOf ranges s).map (fun x => (s, x)) ++ parts ranges rest := by
      simp only [parts, partsBy, List.flatMap_cons]
    rw [unfolded, List.pairwise_append]
    refine ⟨?_, parts_pairwise ranges wf dis c i nd', ?_⟩
    · exact pairwise_map_of _ (shares_pairwise ranges wf dis s c i) (fun a _ b _ h => h)
    · intro x hx y hy hab
      obtain ⟨a, b⟩ := hab
      obtain ⟨x', hx', rfl⟩ := List.mem_map.mp hx
      have ⟨ys, yx⟩ := mem_parts hy
      have o := serving_owner ranges wf s x' hx' c i a
      have o' := serving_owner ranges wf y.1 y.2 yx c i b
      have e := owner_unique ranges dis c i s y.1 o o'
      apply notin
      rw [e]
      exact ys

/-- Some partition serves each iid of the space when the read holds home and every shard owning a range. -/
theorem some_partition_serves (ranges : List PRange) (wf : WellFormed ranges) (S : List Nat) (home : 0 ∈ S)
    (owners : ∀ ρ ∈ ranges, ρ.shard ∈ S) (c : Cls) (i : Nat) (hi : i < TOP * REST) :
    ∃ x ∈ parts ranges S, serves x.2 c i = true := by
  cases c with
  | home =>
    by_cases hne : ranges = []
    · subst hne
      exact ⟨(0, .whole), parts_mem home (by rw [sharesOf_alone]; simp), rfl⟩
    · exact ⟨(0, .shard none true), parts_mem home (by rw [sharesOf_home ranges hne]; simp), rfl⟩
  | placed =>
    rcases Classical.em (∃ ρ ∈ ranges, ρ.start ≤ i / REST ∧ i / REST < ρ.stop) with ⟨ρ, hρ, lo, hi'⟩ | nobody
    · have w := wf ρ hρ
      refine ⟨(ρ.shard, prefixes ρ.start ρ.stop), parts_mem (owners ρ hρ) ?_,
        (serves_prefixes ρ.start ρ.stop i w.2.1).mpr ⟨lo, hi'⟩⟩
      rw [sharesOf_nonhome ranges w.1]
      exact List.mem_map.mpr ⟨ρ, List.mem_filter.mpr ⟨hρ, by simp⟩, rfl⟩
    · have p_lt : i / REST < TOP := by
        have h := hi
        unfold REST TOP at h ⊢
        omega
      by_cases hne : ranges = []
      · subst hne
        exact ⟨(0, .whole), parts_mem home (by rw [sharesOf_alone]; simp), rfl⟩
      · have out : ∀ r ∈ sortedOthers ranges, ¬(r.1 ≤ i / REST ∧ i / REST < r.2) := by
          intro r hr
          obtain ⟨ρ, hρ, rfl⟩ := (mem_sortedOthers ranges r).mp hr
          exact fun h => nobody ⟨ρ, hρ, h⟩
        obtain ⟨g, hg, lo, hi'⟩ := gaps_cover _ 0 (i / REST) (Nat.zero_le _) p_lt out
        refine ⟨(0, prefixes g.1 g.2), parts_mem home ?_,
          (serves_prefixes g.1 g.2 i (Nat.lt_of_le_of_lt lo hi')).mpr ⟨lo, hi'⟩⟩
        rw [sharesOf_home ranges hne]
        exact List.mem_append.mpr (Or.inl (List.mem_map.mpr ⟨g, hg, rfl⟩))

/-- (a) The partitions of a read of distinct shards serve an iid at most once. -/
theorem at_most_one_partition_serves (ranges : List PRange) (wf : WellFormed ranges) (dis : DisjointRanges ranges)
    (S : List Nat) (nd : S.Nodup) (c : Cls) (i : Nat) :
    ((parts ranges S).filter (fun x => serves x.2 c i)).length ≤ 1 :=
  length_filter_le_one (fun x : Nat × Share => serves x.2 c i) (parts_pairwise ranges wf dis c i nd)

/-- (a) The shares of every running shard partition the iid space of a placed table, and exactly one partition, home's,
serves a table placed at `Home`. -/
theorem exactly_one_partition_serves (ranges : List PRange) (wf : WellFormed ranges) (dis : DisjointRanges ranges)
    (S : List Nat) (nd : S.Nodup) (home : 0 ∈ S) (owners : ∀ ρ ∈ ranges, ρ.shard ∈ S) (c : Cls) (i : Nat)
    (hi : i < TOP * REST) : ((parts ranges S).filter (fun x => serves x.2 c i)).length = 1 :=
  length_filter_eq_one (fun x : Nat × Share => serves x.2 c i) (parts_pairwise ranges wf dis c i nd)
    (some_partition_serves ranges wf S home owners c i hi)

theorem a_home_table_is_served_only_at_home (ranges : List PRange) (wf : WellFormed ranges) (s : Nat) (x : Share)
    (hx : x ∈ sharesOf ranges s) (i : Nat) (h : serves x .home i = true) : s = 0 :=
  serving_owner ranges wf s x hx .home i h

/-! ## (b) A scan yields each owned row once -/

theorem scanned_rows_are_served (x : Share) (c : Cls) (rows : List Nat) (i : Nat) (h : i ∈ scanRows x c rows) :
    serves x c i = true ∧ i ∈ rows := by
  unfold scanRows at h
  unfold serves
  cases hx : ofTable x c with
  | none =>
    rw [hx] at h
    simp at h
  | some confined =>
    rw [hx] at h
    have m := List.mem_filter.mp h
    exact ⟨m.2, m.1⟩

theorem served_rows_are_scanned (x : Share) (c : Cls) (rows : List Nat) (i : Nat) (hs : serves x c i = true)
    (hr : i ∈ rows) : i ∈ scanRows x c rows := by
  unfold scanRows
  unfold serves at hs
  cases hx : ofTable x c with
  | none =>
    rw [hx] at hs
    cases hs
  | some confined =>
    rw [hx] at hs
    exact List.mem_filter.mpr ⟨hr, hs⟩

/-- A stale copy is never read: a partition of a shard that does not own an iid never yields it, whatever its
snapshot holds (a split receiver's copy of its giver's files, a giver's copy of the moved places). -/
theorem a_stale_copy_is_never_read (ranges : List PRange) (wf : WellFormed ranges) (dis : DisjointRanges ranges)
    (s s' : Nat) (ne : s ≠ s') (x : Share) (hx : x ∈ sharesOf ranges s) (c : Cls) (i : Nat) (rows : List Nat)
    (own : Owner ranges c i s') : i ∉ scanRows x c rows :=
  fun h => ne (owner_unique ranges dis c i s s'
    (serving_owner ranges wf s x hx c i (scanned_rows_are_served x c rows i h).1) own)

/-- (b) Across a read holding home and every shard owning a range, a row its owner's snapshot holds is yielded by
exactly one partition. -/
theorem each_owned_row_is_read_once (ranges : List PRange) (wf : WellFormed ranges) (dis : DisjointRanges ranges)
    (S : List Nat) (nd : S.Nodup) (home : 0 ∈ S) (owners : ∀ ρ ∈ ranges, ρ.shard ∈ S) (c : Cls) (i : Nat)
    (hi : i < TOP * REST) (rows : Nat → List Nat) (held : ∀ s, Owner ranges c i s → i ∈ rows s) :
    ((parts ranges S).filter (fun x => decide (i ∈ scanRows x.2 c (rows x.1)))).length = 1 := by
  apply length_filter_eq_one
  · exact (parts_pairwise ranges wf dis c i nd).imp (fun {a b} h hab =>
      h ⟨(scanned_rows_are_served a.2 c (rows a.1) i (of_decide_eq_true hab.1)).1,
        (scanned_rows_are_served b.2 c (rows b.1) i (of_decide_eq_true hab.2)).1⟩)
  · obtain ⟨x, hx, hs⟩ := some_partition_serves ranges wf S home owners c i hi
    have o := serving_owner ranges wf x.1 x.2 (mem_parts hx).2 c i hs
    exact ⟨x, hx, decide_eq_true (served_rows_are_scanned x.2 c (rows x.1) i hs (held x.1 o))⟩

/-! ## (c) Captured erases mask every share -/

theorem a_scan_reads_only_its_snapshot (x : Share) (c : Cls) (rows : List Nat) (i : Nat)
    (h : i ∈ scanRows x c rows) : i ∈ rows :=
  (scanned_rows_are_served x c rows i h).2

/-- A partition's snapshot is its shard's read, masked under the erases that read captured; no share yields a masked
row. -/
theorem a_captured_erase_masks_every_share (x : Share) (c : Cls) (rows : List Nat) (erased : Nat → Bool) (i : Nat)
    (h : erased i = true) : i ∉ scanRows x c (rows.filter (fun j => !erased j)) := by
  intro hm
  have m := (List.mem_filter.mp (a_scan_reads_only_its_snapshot x c _ i hm)).2
  simp [h] at m

/-! ## (d) One shard, and the caps -/

theorem one_shard_is_read_whole : parts [] [0] = [(0, .whole)] := by
  first
    | rfl
    | simp [parts, partsBy, sharesOf_alone]

theorem one_shard_is_not_shared : isShared (sharesOf [] 0) = false := by
  rw [sharesOf_alone]
  rfl

theorem a_whole_share_scans_every_row (c : Cls) (rows : List Nat) : scanRows .whole c rows = rows := by
  cases c <;> exact List.filter_eq_self.mpr (fun j _ => rfl)

theorem a_shared_cap_is_at_most_the_read_s (existing cap head : Nat) :
    partitionCap true existing cap head ≤ cap :=
  Nat.le_trans (Nat.min_le_left _ _) (Nat.min_le_right _ _)

theorem a_shared_cap_is_at_most_the_partition_s_head (existing cap head : Nat) :
    partitionCap true existing cap head ≤ head :=
  Nat.min_le_right _ _

theorem one_shard_s_cap_is_as_before (existing cap head : Nat) :
    partitionCap false existing cap head = min existing cap := rfl

/-! ## Controls -/

namespace Controls

/-- Shard 1 owns prefixes `[64, 128)`; a row of prefix 100 is its own, and home holds a stale copy. -/
def placement : List PRange := [⟨1, 64, 128⟩]
def row : Nat := 100 * REST

theorem placement_wf : WellFormed placement := by
  intro ρ hρ
  simp only [placement, List.mem_singleton] at hρ
  subst hρ
  exact ⟨by decide, by decide, by decide⟩

theorem placement_disjoint : DisjointRanges placement := by
  unfold DisjointRanges placement
  simp

theorem the_real_read_serves_the_moved_row_once :
    ((parts placement [0, 1]).filter (fun x => serves x.2 .placed row)).length = 1 := by
  apply exactly_one_partition_serves placement placement_wf placement_disjoint [0, 1] (by decide) (by decide)
  · intro ρ hρ
    simp only [placement, List.mem_singleton] at hρ
    subst hρ
    decide
  · unfold row TOP REST
    omega

/-- Mutation: home's placed share is the whole prefix space (`owned` left empty). The moved row is then served by home
and by shard 1. -/
def sharesOfWholeHome (ranges : List PRange) (s : Nat) : List Share :=
  if s ≠ 0 then (ranges.filter (fun ρ => ρ.shard == s)).map (fun ρ => prefixes ρ.start ρ.stop)
  else if (others ranges).isEmpty then [.whole]
  else [prefixes 0 TOP, .shard none true]

theorem giving_home_the_whole_prefix_space_reads_a_moved_row_twice :
    ((partsBy (sharesOfWholeHome placement) [0, 1]).filter (fun x => serves x.2 .placed row)).length = 2 := by
  decide

/-- Mutation: every partition serves the tables placed at `Home`; shard 1's stale copy of a home table is then read
beside home's. -/
def ofTableHomeEverywhere : Share → Cls → Option (Option (Nat × Nat))
  | .whole, _ => some none
  | .shard _ _, .home => some none
  | .shard placed _, .placed => placed.map some

def servesHomeEverywhere (x : Share) (c : Cls) (i : Nat) : Bool :=
  match ofTableHomeEverywhere x c with
  | none => false
  | some confined => inRange confined i

theorem serving_home_tables_everywhere_reads_a_stale_copy :
    servesHomeEverywhere (prefixes 64 128) .home 0 = true ∧
      servesHomeEverywhere (.shard none true) .home 0 = true ∧
      serves (prefixes 64 128) .home 0 = false := by
  decide

/-- Mutation: an index answer on a shared read (acceleration kept) returns its rows whatever the share. The giver's
partition then yields its stale copy of the moved row. -/
def scanAccelerated (x : Share) (c : Cls) (rows : List Nat) : List Nat := rows

theorem accelerating_a_shared_read_yields_a_stale_copy :
    scanAccelerated (prefixes 0 64) .placed [row] = [row] ∧ scanRows (prefixes 0 64) .placed [row] = [] := by
  constructor
  · rfl
  · decide

/-- Mutation: a shared partition is capped at its own head's time rather than the read's; a batch above the read's cap
is then read. -/
def partitionCapAtHead (shared : Bool) (existing cap head : Nat) : Nat :=
  if shared then head else min existing cap

theorem capping_at_the_head_reads_a_later_batch :
    partitionCapAtHead true 10 5 10 = 10 ∧ partitionCap true 10 5 10 = 5 := by
  decide

/-- Mutation: the share's last iid fills with `0x00` instead of `0xff`; the range's last prefix then loses every row but
its first, which no partition serves. -/
def prefixesLowFill (start stop : Nat) : Share := .shard (some (start * REST, (stop - 1) * REST)) false

theorem filling_the_last_iid_with_zeros_drops_the_last_prefix_s_rows :
    serves (prefixesLowFill 64 128) .placed (127 * REST + 1) = false ∧
      serves (prefixes 64 128) .placed (127 * REST + 1) = true := by
  decide

/-- Mutation: the gap walk skips the sort. Over ranges listed out of order a gap then covers a prefix another shard
owns, which the sorted walk leaves. -/
def placement2 : List PRange := [⟨1, 128, 192⟩, ⟨2, 64, 128⟩]

theorem placement2_wf : WellFormed placement2 := by
  intro ρ hρ
  simp only [placement2, List.mem_cons, List.mem_singleton, List.not_mem_nil, or_false] at hρ
  rcases hρ with rfl | rfl
  · exact ⟨by decide, by decide, by decide⟩
  · exact ⟨by decide, by decide, by decide⟩

theorem skipping_the_sort_leaves_a_moved_prefix_in_home_s_gap :
    (gapsFrom 0 (others placement2)).any (fun g => decide (g.1 ≤ 100) && decide (100 < g.2)) = true := by
  decide

theorem the_sorted_walk_leaves_the_moved_prefix :
    ∀ g ∈ gapsFrom 0 (sortedOthers placement2), ¬(g.1 ≤ 100 ∧ 100 < g.2) := by
  intro g hg h
  have mem : ((64, 128) : Nat × Nat) ∈ sortedOthers placement2 :=
    (mem_sortedOthers placement2 _).mpr ⟨⟨2, 64, 128⟩, by simp [placement2], rfl⟩
  exact gaps_out _ 0 (sorted_others placement2) (sorted_wf placement2 placement2_wf) g hg 100 h.1 h.2 (64, 128) mem
    ⟨by decide, by decide⟩

end Controls

end RTDB.Multi.ShardShares
