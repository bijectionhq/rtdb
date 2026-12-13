import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §9 step 2, V8 (§8 merge steps 2 and 3, root of roots): a replay follows an `Adopted` reference, restricted to
the moved places.

(a) For an `Adopted{place = v, from = g, tail = Reference{first, last}}` of the scope's own stream, the replay
(`Committed::fold_adopted`) applies exactly g's frames at log positions in `[first, last]` whose versions lie in
`(max(frontier, applied), v]`, in version order, each restricted by `retaining_places` to the places the scope owns once
the `Place` at `v` folded. Its cut moves as it applies, but along one stream versions rise with log positions (V1), so
it skips exactly what the cut it started from skips. The live writer (`topology::adopt` then `apply_tail`) applies g's
frames in `(frontier, v]` above its head, restricted to `moved` or the places its placement map, which applied the
`Place` on `catch_up`, gives it: the same predicate. With the reference holding every frame of the tail
(`RTDB.Multi.SplitHandoff`, (e) of the V8 task) and the replay opened from the root the writer adopted over, both apply
the same list.
(b) `retaining_places` keeps a row effect iff its place is owned, the place being the iid prefix for a placed table and
`Home` otherwise, the class read from the head or from a `Place` effect earlier in the same transaction; it keeps every
definition and placement class, and a Store or erase-scope effect iff `Home` is owned; with every place owned it is the
identity.
(c) A merge's `Adopted` naming the giver's root re-admits, at its version, exactly the live files of the root the root
of roots lists under that shard and digest (refused when none is listed), and drops the giver's entry, keeping every
other shard's.
(d) A replay opened from a shard root folds no frame at or below the root's frontier, and the epoch check is skipped
only for those frames.
(e) At N = 1 the replay is not multiplexed, and the `Adopted` arm folds nothing.

Production correspondence (`shells/adopted-replay.json`):
- `rust/crates/tx/src/replay.rs`: `Committed::{open_shard, rooted_through, rooted, read_stream, make_resident,
  fold_adopted}`, the `Adopted` arm of `Committed::apply`.
- `rust/crates/tx/src/transact.rs`: `ResolvedTransact::retaining_places`, `class_of`, `row_place`.
- `rust/crates/shard/src/multi/writer/adoption.rs`: `ShardWriter::apply_tail`.
- `rust/crates/shard/src/multi/topology.rs`: `adopt` (`log.tail`, the `unapplied` filter).
- `rust/crates/fold-persisted/src/head.rs`: `HeadState::shard_root_head` (the opened cut sits at the root's frontier).

Not modelled: home's global records, which the replay folds where they lie in the log and `apply_tail` interleaves by
version (bound in `shells/split-handoff.json`); `CensusIndex`'s per-row filter, bound in the shell; a cross-shard
share, which folds at its slot's version.
-/

namespace RTDB.Multi.AdoptedReplay

/-! ## (b) `retaining_places` -/

/-- A row's place: `Home`, or a placed table's iid prefix. -/
inductive Place where
  | home
  | placed (pfx : Nat)
  deriving DecidableEq, Repr

/-- The effects `retaining_places` tells apart: a definition (`Effect::Meta`), a placement class (`Effect::Place`), a
row effect at an iid prefix (put, delete, erase, erase-versions, erase-iid, delete-placed), and a Store or erase-scope
effect (`CountGroup`, `EraseScope`). -/
inductive Effect where
  | metadata
  | declare (table : Nat) (isPlaced : Bool)
  | row (table : Nat) (pfx : Nat)
  | store
  deriving DecidableEq, Repr

/-- Each table's placement class: `true` for a placed table. -/
abbrev Classes := Nat → Bool

/-- `row_place`: the iid prefix for a placed table, `Home` otherwise. -/
def placeOf (cls : Classes) (table pfx : Nat) : Place := if cls table = true then .placed pfx else .home

/-- `class_of` after an effect: a `Place` effect declares its table's class for the effects after it. -/
def classAfter (cls : Classes) : Effect → Classes
  | .declare t b => fun u => if u = t then b else cls u
  | _ => cls

/-- `retaining_places`' `keep`. -/
def keeps (cls : Classes) (owns : Place → Bool) : Effect → Bool
  | .metadata => true
  | .declare _ _ => true
  | .row t p => owns (placeOf cls t p)
  | .store => owns .home

/-- `ResolvedTransact::retaining_places`: each effect judged by the class its table has at that point. -/
def retain (cls : Classes) (owns : Place → Bool) : List Effect → List Effect
  | [] => []
  | e :: rest =>
    if keeps cls owns e = true then e :: retain (classAfter cls e) owns rest else retain (classAfter cls e) owns rest

/-- Whether an effect is one every shard applies: a definition or a placement class. -/
def isGlobal : Effect → Bool
  | .metadata => true
  | .declare _ _ => true
  | _ => false

theorem keeps_everything_where_every_place_is_owned (cls : Classes) : ∀ (e : Effect), keeps cls (fun _ => true) e = true
  | .metadata => rfl
  | .declare _ _ => rfl
  | .row _ _ => rfl
  | .store => rfl

theorem owning_every_place_retains_everything : ∀ (cls : Classes) (es : List Effect), retain cls (fun _ => true) es = es
  | _, [] => rfl
  | cls, e :: rest => by
    simp only [retain]
    rw [ite_eq_left (keeps_everything_where_every_place_is_owned cls e),
      owning_every_place_retains_everything (classAfter cls e) rest]

/-- An effect kept under every class is kept wherever it lies in the transaction. -/
theorem an_effect_kept_under_every_class_survives (owns : Place → Bool) (e : Effect)
    (always : ∀ c : Classes, keeps c owns e = true) :
    ∀ (cls : Classes) (es : List Effect), e ∈ es → e ∈ retain cls owns es
  | _, [], h => by cases h
  | cls, x :: rest, h => by
    simp only [retain]
    rcases List.mem_cons.mp h with same | later
    · have kx : keeps cls owns x = true := same ▸ always cls
      rw [ite_eq_left kx]
      exact List.mem_cons.mpr (Or.inl same)
    · have ih := an_effect_kept_under_every_class_survives owns e always (classAfter cls x) rest later
      by_cases k : keeps cls owns x = true
      · rw [ite_eq_left k]
        exact List.mem_cons.mpr (Or.inr ih)
      · rw [ite_eq_right k]
        exact ih

theorem a_global_effect_is_kept_whatever_is_owned (cls : Classes) (owns : Place → Bool) :
    ∀ (e : Effect), isGlobal e = true → keeps cls owns e = true
  | .metadata, _ => rfl
  | .declare _ _, _ => rfl
  | .row _ _, h => by simp [isGlobal] at h
  | .store, h => by simp [isGlobal] at h

theorem every_definition_and_class_survives_the_restriction (cls : Classes) (owns : Place → Bool) (es : List Effect)
    (e : Effect) (member : e ∈ es) (global : isGlobal e = true) : e ∈ retain cls owns es :=
  an_effect_kept_under_every_class_survives owns e
    (fun c => a_global_effect_is_kept_whatever_is_owned c owns e global) cls es member

theorem a_store_effect_survives_where_home_is_owned (cls : Classes) (owns : Place → Bool) (es : List Effect)
    (home : owns .home = true) (member : Effect.store ∈ es) : Effect.store ∈ retain cls owns es :=
  an_effect_kept_under_every_class_survives owns .store (fun _ => home) cls es member

theorem a_store_effect_is_kept_only_where_home_is_owned (owns : Place → Bool) :
    ∀ (cls : Classes) (es : List Effect), Effect.store ∈ retain cls owns es → owns .home = true
  | _, [], h => by simp [retain] at h
  | cls, x :: rest, h => by
    simp only [retain] at h
    by_cases k : keeps cls owns x = true
    · rw [ite_eq_left k] at h
      rcases List.mem_cons.mp h with same | later
      · rw [← same] at k
        exact k
      · exact a_store_effect_is_kept_only_where_home_is_owned owns (classAfter cls x) rest later
    · rw [ite_eq_right k] at h
      exact a_store_effect_is_kept_only_where_home_is_owned owns (classAfter cls x) rest h

/-- A row effect is kept iff the place its table's current class gives it is owned. -/
theorem a_row_is_kept_iff_its_place_is_owned (cls : Classes) (owns : Place → Bool) (t p : Nat) (rest : List Effect) :
    retain cls owns (.row t p :: rest) =
      if owns (placeOf cls t p) = true then .row t p :: retain cls owns rest else retain cls owns rest := rfl

/-- A `Place` effect is kept, and the rows after it are placed by the class it declares. -/
theorem a_declared_class_places_the_rows_after_it (cls : Classes) (owns : Place → Bool) (t : Nat) (b : Bool)
    (rest : List Effect) :
    retain cls owns (.declare t b :: rest) = .declare t b :: retain (fun u => if u = t then b else cls u) owns rest := rfl

theorem a_home_table_s_row_lies_at_home (cls : Classes) (t p : Nat) (home : cls t = false) : placeOf cls t p = .home := by
  simp [placeOf, home]

theorem a_placed_table_s_row_lies_at_its_prefix (cls : Classes) (t p : Nat) (placed : cls t = true) :
    placeOf cls t p = .placed p := by
  unfold placeOf
  rw [ite_eq_left placed]

/-! ## (a) The replay and the writer restrict alike -/

/-- The placement map once `Place{R -> receiver}` folded. -/
def placedMap (owner : Place → Nat) (inR : Place → Bool) (receiver : Nat) : Place → Nat :=
  fun p => if inR p = true then receiver else owner p

/-- `fold_adopted`'s predicate: the scope owns a place by the placement map once the `Place` folded. -/
def replayOwns (owner : Place → Nat) (inR : Place → Bool) (receiver : Nat) : Place → Bool :=
  fun p => decide (placedMap owner inR receiver p = receiver)

/-- `apply_tail`'s predicate: a moved place, or one the receiver's placement map, which applied the `Place` on
`catch_up`, gives it. -/
def writerOwns (owner : Place → Nat) (inR : Place → Bool) (receiver : Nat) : Place → Bool :=
  fun p => inR p || decide (placedMap owner inR receiver p = receiver)

theorem the_writer_and_the_replay_restrict_alike (owner : Place → Nat) (inR : Place → Bool) (receiver : Nat) :
    writerOwns owner inR receiver = replayOwns owner inR receiver := by
  funext p
  unfold writerOwns replayOwns placedMap
  by_cases h : inR p = true <;> simp [h]

theorem the_receiver_owns_every_moved_place (owner : Place → Nat) (inR : Place → Bool) (receiver : Nat) (p : Place)
    (moved : inR p = true) : replayOwns owner inR receiver p = true := by
  simp [replayOwns, placedMap, moved]

/-! ## (a) The frames the replay applies -/

/-- A frame of the giver's stream in home's log: its log position, version and transaction's effects. -/
structure Frame where
  lsn : Nat
  version : Nat
  effects : List Effect
  deriving DecidableEq, Repr

/-- Whether `fold_adopted` applies a frame of the giver: inside the reference, at or below the `Place`, above the
opened root (`rooted`) and above the cut (`cut().basis.position()`). -/
def replayPicks (first last place rooted applied : Nat) (f : Frame) : Bool :=
  decide (first ≤ f.lsn ∧ f.lsn ≤ last ∧ f.version ≤ place ∧ rooted < f.version ∧ applied < f.version)

/-- `fold_adopted` over the giver's frames in log order; each applied frame moves the cut to its version. -/
def replayTail (first last place rooted : Nat) (keep : List Effect → List Effect) :
    Nat → List Frame → List (Nat × List Effect)
  | _, [] => []
  | applied, f :: rest =>
    if replayPicks first last place rooted applied f = true then
      (f.version, keep f.effects) :: replayTail first last place rooted keep f.version rest
    else replayTail first last place rooted keep applied rest

/-- The frames a predicate selects, applied in list order. -/
def pick (p : Frame → Bool) (keep : List Effect → List Effect) (l : List Frame) : List (Nat × List Effect) :=
  (l.filter p).map (fun f => (f.version, keep f.effects))

/-- `topology::adopt`: `log.tail(giver, frontier, place)` keeps `(frontier, place]`, `unapplied` drops what the
receiver's head holds. -/
def writerPicks (frontier place applied : Nat) (f : Frame) : Bool :=
  decide (frontier < f.version ∧ f.version ≤ place ∧ applied < f.version)

/-- What `apply_tail` applies. -/
def writerTail (frontier place applied : Nat) (keep : List Effect → List Effect) (l : List Frame) :
    List (Nat × List Effect) :=
  pick (writerPicks frontier place applied) keep l

/-- Versions rise with log positions along one stream (V1). -/
abbrev Ascending (l : List Frame) : Prop := l.Pairwise (fun a b => a.version < b.version)

theorem the_replay_s_moving_cut_skips_what_its_starting_cut_skips (first last place rooted : Nat)
    (keep : List Effect → List Effect) :
    ∀ (applied : Nat) (l : List Frame), Ascending l →
      replayTail first last place rooted keep applied l = pick (replayPicks first last place rooted applied) keep l
  | _, [], _ => rfl
  | applied, f :: rest, sorted => by
    have above := (List.pairwise_cons.mp sorted).1
    have restSorted : Ascending rest := (List.pairwise_cons.mp sorted).2
    by_cases h : replayPicks first last place rooted applied f = true
    · have step : replayTail first last place rooted keep applied (f :: rest) =
          (f.version, keep f.effects) :: replayTail first last place rooted keep f.version rest := by
        simp only [replayTail]
        rw [ite_eq_left h]
      have holds : first ≤ f.lsn ∧ f.lsn ≤ last ∧ f.version ≤ place ∧ rooted < f.version ∧ applied < f.version := by
        unfold replayPicks at h
        exact of_decide_eq_true h
      have same : rest.filter (replayPicks first last place rooted f.version) =
          rest.filter (replayPicks first last place rooted applied) :=
        List.filter_congr (fun g hg => by
          have fg : f.version < g.version := above g hg
          have ag : applied < g.version := Nat.lt_trans holds.2.2.2.2 fg
          unfold replayPicks
          apply decide_eq_decide.mpr
          exact ⟨fun ⟨a, b, c, d, _⟩ => ⟨a, b, c, d, ag⟩, fun ⟨a, b, c, d, _⟩ => ⟨a, b, c, d, fg⟩⟩)
      rw [step, the_replay_s_moving_cut_skips_what_its_starting_cut_skips first last place rooted keep f.version rest
        restSorted]
      unfold pick
      rw [List.filter_cons_of_pos h, List.map_cons, same]
    · have step : replayTail first last place rooted keep applied (f :: rest) =
          replayTail first last place rooted keep applied rest := by
        simp only [replayTail]
        rw [ite_eq_right h]
      rw [step, the_replay_s_moving_cut_skips_what_its_starting_cut_skips first last place rooted keep applied rest
        restSorted]
      unfold pick
      rw [List.filter_cons_of_neg h]

/-- With the reference holding every frame of the tail, the replay opened from the root the writer adopted over picks
the writer's frames. -/
theorem the_reference_holds_the_writer_s_tail (first last place frontier applied : Nat)
    (keep : List Effect → List Effect) (l : List Frame)
    (covered : ∀ f ∈ l, frontier < f.version → f.version ≤ place → first ≤ f.lsn ∧ f.lsn ≤ last) :
    pick (replayPicks first last place frontier applied) keep l = writerTail frontier place applied keep l := by
  have same : l.filter (replayPicks first last place frontier applied) = l.filter (writerPicks frontier place applied) :=
    List.filter_congr (fun f hf => by
      unfold replayPicks writerPicks
      apply decide_eq_decide.mpr
      constructor
      · intro ⟨_, _, hp, hr, ha⟩
        exact ⟨hr, hp, ha⟩
      · intro ⟨hr, hp, ha⟩
        exact ⟨(covered f hf hr hp).1, (covered f hf hr hp).2, hp, hr, ha⟩)
  unfold writerTail pick
  rw [same]

/-- (a), V8: the replay of an `Adopted` applies exactly the frames, restricted alike, that the writer's `adopt`
applied. -/
theorem the_replay_and_the_writer_apply_the_same_tail (cls : Classes) (owner : Place → Nat) (inR : Place → Bool)
    (receiver first last place frontier applied : Nat) (giver : List Frame) (sorted : Ascending giver)
    (covered : ∀ f ∈ giver, frontier < f.version → f.version ≤ place → first ≤ f.lsn ∧ f.lsn ≤ last) :
    replayTail first last place frontier (retain cls (replayOwns owner inR receiver)) applied giver =
      writerTail frontier place applied (retain cls (writerOwns owner inR receiver)) giver := by
  rw [the_writer_and_the_replay_restrict_alike,
    the_replay_s_moving_cut_skips_what_its_starting_cut_skips first last place frontier _ applied giver sorted,
    the_reference_holds_the_writer_s_tail first last place frontier applied _ giver covered]

/-- (a): every frame the replay applies is the giver's, in the reference, at or below the `Place` and above both the
root and the cut it started from. -/
theorem the_replay_applies_only_referenced_frames_above_its_state (first last place rooted applied : Nat)
    (keep : List Effect → List Effect) (giver : List Frame) (sorted : Ascending giver) (v : Nat) (es : List Effect)
    (applies : (v, es) ∈ replayTail first last place rooted keep applied giver) :
    ∃ f ∈ giver, f.version = v ∧ es = keep f.effects ∧ first ≤ f.lsn ∧ f.lsn ≤ last ∧ v ≤ place ∧ rooted < v ∧
      applied < v := by
  rw [the_replay_s_moving_cut_skips_what_its_starting_cut_skips first last place rooted keep applied giver sorted] at applies
  unfold pick at applies
  obtain ⟨f, hf, e⟩ := List.mem_map.mp applies
  have mem := List.mem_filter.mp hf
  have holds : first ≤ f.lsn ∧ f.lsn ≤ last ∧ f.version ≤ place ∧ rooted < f.version ∧ applied < f.version := by
    have picked := mem.2
    unfold replayPicks at picked
    exact of_decide_eq_true picked
  have hv : f.version = v := congrArg Prod.fst e
  have hes : keep f.effects = es := congrArg Prod.snd e
  rw [← hv]
  exact ⟨f, mem.1, rfl, hes.symm, holds.1, holds.2.1, holds.2.2.1, holds.2.2.2.1, holds.2.2.2.2⟩

/-- (a): the selected frames are applied in version order. -/
theorem the_tail_applies_in_version_order (p : Frame → Bool) (keep : List Effect → List Effect) :
    ∀ (l : List Frame), Ascending l → (pick p keep l).Pairwise (fun a b => a.1 < b.1)
  | [], _ => List.Pairwise.nil
  | f :: rest, sorted => by
    have above := (List.pairwise_cons.mp sorted).1
    have ih := the_tail_applies_in_version_order p keep rest (List.pairwise_cons.mp sorted).2
    unfold pick at ih ⊢
    by_cases h : p f = true
    · rw [List.filter_cons_of_pos h, List.map_cons]
      apply List.pairwise_cons.mpr
      refine ⟨?_, ih⟩
      intro b hb
      obtain ⟨g, hg, e⟩ := List.mem_map.mp hb
      rw [← e]
      exact above g (List.mem_filter.mp hg).1
    · rw [List.filter_cons_of_neg h]
      exact ih

/-! ## (c) A merge re-admits the listed root's files and drops the giver's entry -/

/-- An entry of the root of roots: a shard, its root's digest and that root's live files. -/
structure ShardRoot where
  shard : Nat
  digest : Nat
  files : List Nat
  deriving DecidableEq, Repr

/-- `make_resident`'s lookup: the first listed root of `giver` under `digest`. -/
def listed (giver digest : Nat) : List ShardRoot → Option ShardRoot
  | [] => none
  | r :: rest => if r.shard = giver ∧ r.digest = digest then some r else listed giver digest rest

/-- A merge's `Adopted{from = giver, root = Some digest}` at `version`: `make_resident` re-admits the listed root's
live files (`HeadState::readmitted`), refused when none is listed; `fold_adopted` then drops the giver's entry. -/
def mergeAdopted (roots : List ShardRoot) (own : List (Nat × Nat)) (giver digest version : Nat) :
    Option (List (Nat × Nat) × List ShardRoot) :=
  match listed giver digest roots with
  | none => none
  | some r => some (own ++ r.files.map (fun f => (f, version)), roots.filter (fun x => decide (x.shard ≠ giver)))

theorem the_listed_root_is_the_giver_s_under_its_digest (giver digest : Nat) :
    ∀ (roots : List ShardRoot) (r : ShardRoot), listed giver digest roots = some r →
      r ∈ roots ∧ r.shard = giver ∧ r.digest = digest
  | [], r, h => by simp [listed] at h
  | x :: rest, r, h => by
    simp only [listed] at h
    by_cases c : x.shard = giver ∧ x.digest = digest
    · rw [ite_eq_left c] at h
      have e : x = r := Option.some.inj h
      rw [← e]
      exact ⟨List.mem_cons.mpr (Or.inl rfl), c.1, c.2⟩
    · rw [ite_eq_right c] at h
      have later := the_listed_root_is_the_giver_s_under_its_digest giver digest rest r h
      exact ⟨List.mem_cons.mpr (Or.inr later.1), later.2⟩

theorem an_unlisted_root_is_refused (roots : List ShardRoot) (own : List (Nat × Nat)) (giver digest version : Nat)
    (unlisted : listed giver digest roots = none) : mergeAdopted roots own giver digest version = none := by
  simp [mergeAdopted, unlisted]

theorem a_listed_root_is_merged (roots : List ShardRoot) (own : List (Nat × Nat)) (giver digest version : Nat)
    (r : ShardRoot) (found : listed giver digest roots = some r) :
    mergeAdopted roots own giver digest version =
      some (own ++ r.files.map (fun f => (f, version)), roots.filter (fun x => decide (x.shard ≠ giver))) := by
  simp [mergeAdopted, found]

theorem a_merge_readmits_exactly_the_listed_root_s_files {roots : List ShardRoot} {own : List (Nat × Nat)}
    {giver digest version : Nat} {files : List (Nat × Nat)} {roots' : List ShardRoot}
    (h : mergeAdopted roots own giver digest version = some (files, roots')) :
    ∃ r ∈ roots, r.shard = giver ∧ r.digest = digest ∧ files = own ++ r.files.map (fun f => (f, version)) := by
  cases found : listed giver digest roots with
  | none =>
    rw [an_unlisted_root_is_refused roots own giver digest version found] at h
    cases h
  | some r =>
    rw [a_listed_root_is_merged roots own giver digest version r found] at h
    have e := Option.some.inj h
    have hf : own ++ r.files.map (fun f => (f, version)) = files := congrArg Prod.fst e
    have hr := the_listed_root_is_the_giver_s_under_its_digest giver digest roots r found
    exact ⟨r, hr.1, hr.2.1, hr.2.2, hf.symm⟩

theorem a_merge_drops_the_giver_s_entry_and_keeps_every_other {roots : List ShardRoot} {own : List (Nat × Nat)}
    {giver digest version : Nat} {files : List (Nat × Nat)} {roots' : List ShardRoot}
    (h : mergeAdopted roots own giver digest version = some (files, roots')) :
    (∀ r ∈ roots', r.shard ≠ giver) ∧ (∀ r ∈ roots, r.shard ≠ giver → r ∈ roots') := by
  cases found : listed giver digest roots with
  | none =>
    rw [an_unlisted_root_is_refused roots own giver digest version found] at h
    cases h
  | some r =>
    rw [a_listed_root_is_merged roots own giver digest version r found] at h
    have e := Option.some.inj h
    have hr : roots.filter (fun x => decide (x.shard ≠ giver)) = roots' := congrArg Prod.snd e
    rw [← hr]
    constructor
    · intro x hx
      exact of_decide_eq_true (List.mem_filter.mp hx).2
    · intro x hx other
      exact List.mem_filter.mpr ⟨hx, decide_eq_true other⟩

/-! ## (d) A replay opened from a shard root -/

/-- `Committed::rooted` over `rooted_through`: the home root's frontier, else the listed shard root's (`open_shard`
opens with no home root and `shard_frontier` set), else nothing. -/
def rooted (frontier : Option Nat) (v : Nat) : Bool :=
  match frontier with
  | none => false
  | some through => decide (v ≤ through)

/-- Whether an arm of `apply` (or `fold_global`, or `fold_adopted`) folds a frame at `v`. -/
def foldsFrame (frontier : Option Nat) (v : Nat) : Bool := !rooted frontier v

/-- `read_stream`'s epoch check (`check_epochs`), made only for a frame the opened root does not cover. -/
def epochAdmits (frontier : Option Nat) (v current named : Nat) : Bool := rooted frontier v || decide (current = named)

theorem a_frame_at_or_below_the_root_s_frontier_folds_nothing (through v : Nat) (below : v ≤ through) :
    foldsFrame (some through) v = false := by
  simp [foldsFrame, rooted, below]

theorem a_frame_above_the_root_s_frontier_is_folded_and_epoch_checked (through v current named : Nat)
    (above : through < v) :
    foldsFrame (some through) v = true ∧ epochAdmits (some through) v current named = decide (current = named) := by
  have notBelow : ¬ v ≤ through := Nat.not_le.mpr above
  simp [foldsFrame, epochAdmits, rooted, notBelow]

theorem the_epoch_check_is_skipped_only_for_rooted_frames (frontier : Option Nat) (v current named : Nat)
    (admitted : epochAdmits frontier v current named = true) (stale : current ≠ named) : rooted frontier v = true := by
  cases r : rooted frontier v with
  | true => rfl
  | false => simp [epochAdmits, r, stale] at admitted

/-- The opened cut sits at the root's frontier (`shard_root_head` keys the live index's flushed transaction there), so
the replay's tail starts above it whichever bound bites. -/
theorem a_root_opened_replay_applies_nothing_at_or_below_the_frontier (first last place frontier : Nat)
    (keep : List Effect → List Effect) (giver : List Frame) (sorted : Ascending giver) (v : Nat) (es : List Effect)
    (applies : (v, es) ∈ replayTail first last place frontier keep frontier giver) : frontier < v := by
  obtain ⟨_, _, _, _, _, _, _, hr, _⟩ :=
    the_replay_applies_only_referenced_frames_above_its_state first last place frontier frontier keep giver sorted v es
      applies
  exact hr

/-! ## (e) At N = 1 the `Adopted` arm folds nothing -/

/-- The `Adopted` arm of `apply`: `self.multiplexed && !self.rooted(frame_version)`. -/
def adoptedFolds (multiplexed : Bool) (frontier : Option Nat) (v : Nat) : Bool := multiplexed && foldsFrame frontier v

theorem at_one_shard_an_adopted_folds_nothing (frontier : Option Nat) (v : Nat) : adoptedFolds false frontier v = false :=
  rfl

/-! ## Controls -/

namespace Controls

/-- A placed table 0, places owned by shard 1, the place at prefix 5 moved to shard 2. -/
def owner : Place → Nat := fun _ => 1
def moved : Place → Bool := fun p => decide (p = .placed 5)

/-- Mutation: the tail applied whole; the receiver then holds a row at the giver's kept place 1. -/
theorem applying_the_tail_whole_holds_the_giver_s_kept_rows :
    retain (fun _ => true) (fun _ => true) [.row 0 1] = [.row 0 1] ∧
      retain (fun _ => true) (replayOwns owner moved 2) [.row 0 1] = [] := by
  decide

/-- Mutation: restricted by the placement before the `Place`; the receiver then holds none of the moved rows. -/
theorem restricting_by_the_old_placement_drops_the_moved_rows :
    retain (fun _ => true) (fun p => decide (owner p = 2)) [.row 0 5] = [] ∧
      retain (fun _ => true) (replayOwns owner moved 2) [.row 0 5] = [.row 0 5] := by
  decide

/-- Mutation: `fold_adopted` without its `rooted` test, over a cut below the root; the frame at 3, which the root at 3
already holds, is applied again. -/
theorem skipping_the_rooted_test_applies_a_rooted_frame_again :
    replayTail 0 20 5 0 id 0 [⟨10, 3, []⟩] = [(3, [])] ∧ replayTail 0 20 5 3 id 0 [⟨10, 3, []⟩] = [] := by
  decide

/-- Mutation: the epoch check made for rooted frames too; a shard root's newer map refuses an older epoch's frame below
it. -/
def epochAlways (current named : Nat) : Bool := decide (current = named)

theorem checking_rooted_frames_refuses_a_frame_the_root_holds :
    epochAlways 2 1 = false ∧ epochAdmits (some 5) 4 2 1 = true := by
  decide

/-- Mutation: the giver's entry kept in the root of roots after the merge; the re-admitted files are then listed
under the giver too. -/
def mergeKeeping (roots : List ShardRoot) (own : List (Nat × Nat)) (giver digest version : Nat) :
    Option (List (Nat × Nat) × List ShardRoot) :=
  match listed giver digest roots with
  | none => none
  | some r => some (own ++ r.files.map (fun f => (f, version)), roots)

theorem keeping_the_giver_s_entry_leaves_it_listed :
    mergeKeeping [⟨3, 9, [7]⟩] [] 3 9 4 = some ([(7, 4)], [⟨3, 9, [7]⟩]) ∧
      mergeAdopted [⟨3, 9, [7]⟩] [] 3 9 4 = some ([(7, 4)], []) := by
  decide

/-- Mutation: re-admitting the giver's root under any digest; a root the root of roots does not list is then merged. -/
def listedAnyDigest (giver : Nat) : List ShardRoot → Option ShardRoot
  | [] => none
  | r :: rest => if r.shard = giver then some r else listedAnyDigest giver rest

theorem ignoring_the_digest_merges_an_unlisted_root :
    listedAnyDigest 3 [⟨3, 8, [7]⟩] = some ⟨3, 8, [7]⟩ ∧ listed 3 9 [⟨3, 8, [7]⟩] = none := by
  decide

end Controls

end RTDB.Multi.AdoptedReplay
