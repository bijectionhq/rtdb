import Std
import RTDB.Multi.ShardFence

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 stage 1 (V1, V3, V6, V9, §0, §4 stage-1 tailing, §8 a root per shard): home's multiplexed log replays per
stream.

(a) At N = 1 `read_multiplexed` is never called: `folds` is `All` for every frame and the `Tx` arm applies the whole
record at the frame's aligned version, as before (`at_one_shard_every_frame_folds_whole`,
`at_one_shard_a_transaction_folds_whole`).
(b) Multiplexed, each frame's version is its own header's and lies above its stream's last (V1); a fresh frame of a
shard other than home is admitted only under that shard's epoch in the placement map as the frames before it leave it
and under home's writer epoch, the epoch its entry carries (V9, `rtdb/shard-frame-stale`). The placement map the check
reads is the same in every scope: every `Place` is home's, and both `All` and `Global` fold it.
(c) A replay of scope `Shard(k)` folds stream k's frames whole, home's frames only through `fold_global` (a `Place` and
the metadata effects that address no table) and nothing of another stream, while every frame still advances the applied
position; scope `Home` folds home's stream only. So the transactions a scope folds whole lie on its own stream, and their
versions strictly increase, as `TransactState::apply` requires.
(d) Retired with 67f2e3c84e and 9d2d9492d5 (no terminal record exists to look an original up for).
(e) `SegmentHomeLog::append` appends a group at consecutive log positions from `next`, and moves `next` past whatever
the log acknowledged or, after an error, past the head it reads back.

Production correspondence (`shells/multiplexed-replay.json`):
- `rust/crates/tx/src/replay.rs`: `folds` (`folds`), `check_epochs` (`checkEpochs`), `Committed::read_stream` (the epoch
  check before `StreamIndexes::push`, `pushLast`), `Committed::apply` (the `Global` and `Nothing` arms advance; the `Tx`
  arm applies at `frame_version`), `Committed::fold_global` (`selected .global`: the rooted skip, the table-less
  metadata effects and the `Place`), `Committed::read_multiplexed`.
- `rust/crates/shard/src/owner/home/log.rs`: `SegmentHomeLog::append` (`positions`, `nextAfter`), sealing each
  entry under `self.epoch` at `frame.coordinates` through `RecordLog::encode_placed`.

A frame is its log position, the writer epoch its entry carries, its stream, its header's version and its record. A
transaction's effects are rows (at a place), metadata addressing a table, or metadata addressing none (definitions,
custody). `through` is the frontier of the root the replay opened from (`rooted`).
-/

namespace RTDB.Multi.MultiplexedReplay

open RTDB.Multi.ShardFence (Placement)

/-- A frame's stream (`FrameStream`): home's, or a shard's with its epoch and the home epoch it names. -/
inductive Stream where
  | home
  | shard (s epoch homeEpoch : Nat)
  deriving DecidableEq, Repr

/-- `FrameStream::ordinal`: 0 for home, the shard number otherwise. -/
def Stream.ordinal : Stream → Nat
  | .home => 0
  | .shard s _ _ => s

/-- `FoldScope`: home's state, or one other shard's. -/
inductive Scope where
  | home
  | shard (k : Nat)
  deriving DecidableEq, Repr

/-- The stream ordinal a scope folds whole. -/
def Scope.own : Scope → Nat
  | .home => 0
  | .shard k => k

/-- `Folds`. -/
inductive Folds where
  | all
  | global
  | nothing
  deriving DecidableEq, Repr

/-- `folds(multiplexed, scope, stream)`. -/
def folds (multiplexed : Bool) (scope : Scope) (stream : Stream) : Folds :=
  match multiplexed with
  | false => .all
  | true =>
    match scope, stream with
    | .home, .home => .all
    | .shard _, .home => .global
    | .shard own, .shard s _ _ => if own = s then .all else .nothing
    | .home, .shard _ _ _ => .nothing

inductive Effect where
  | row (place : Nat)
  | tableMeta
  | globalMeta
  deriving DecidableEq, Repr

/-- `change.addressed_table().is_none()` for a metadata effect; never a row. -/
def Effect.isGlobal : Effect → Bool
  | .globalMeta => true
  | _ => false

inductive Record where
  | tx (effects : List Effect)
  | place (shard epoch : Nat)
  | beacon
  deriving DecidableEq, Repr

def Record.isTx : Record → Bool
  | .tx _ => true
  | _ => false

/-- What a frame folds of its transaction: the whole record (`All`), its metadata effects that address no table
(`fold_global_effects`), or nothing. -/
def selected (how : Folds) (r : Record) : List Effect :=
  match how with
  | .nothing => []
  | .all =>
    match r with
    | .tx es => es
    | _ => []
  | .global =>
    match r with
    | .tx es => es.filter Effect.isGlobal
    | _ => []

/-- The `Place` a frame folds into the placement map: under `All` and `Global` alike. -/
def placeOf (how : Folds) (r : Record) : Option (Nat × Nat) :=
  match how with
  | .nothing => none
  | _ =>
    match r with
    | .place s e => some (s, e)
    | _ => none

structure Frame where
  lsn : Nat
  entryEpoch : Nat
  stream : Stream
  version : Nat
  record : Record
  deriving DecidableEq, Repr

/-- `check_epochs(placement, entry.epoch, lsn, coordinates)`: home's frames pass; a shard's frame names home's writer
epoch, the one its entry carries, and the shard's current epoch in the map. -/
def checkEpochs (p : Placement) (writer : Nat) : Stream → Bool
  | .home => true
  | .shard s epoch homeEpoch => decide (homeEpoch = writer) && decide (p.epochs s = some epoch)

/-- `Committed::rooted`: a version the opened root already folds. -/
def rooted (through : Option Nat) (v : Nat) : Bool :=
  match through with
  | some t => decide (v ≤ t)
  | none => false

/-- The stream map with stream `o`'s last version moved to `v`. -/
def bumped (last : Nat → Option Nat) (o v x : Nat) : Option Nat :=
  if x = o then some v else last x

/-- `StreamIndexes::push`'s version rule: a frame above its stream's last, else `rtdb/stream-regressed` (`none`). The
log-position half is `RTDB.Multi.StreamOrder.push`. -/
def pushLast (last : Nat → Option Nat) (o v : Nat) : Option (Nat → Option Nat) :=
  match last o with
  | some l => if v ≤ l then none else some (bumped last o v)
  | none => some (bumped last o v)

/-- `fold_place`: a `Place` below the shard's current epoch is refused. -/
def applyPlace (p : Placement) : Option (Nat × Nat) → Option Placement
  | none => some p
  | some (s, e) => p.place s e

structure State where
  placement : Placement
  /-- The last version of each stream (`StreamIndexes::heads`). -/
  last : Nat → Option Nat
  /-- The applied positions (`records`). -/
  applied : List Nat
  /-- The effects folded, each at the version it folded at. -/
  folded : List (Nat × Effect)
  /-- The versions of the transactions folded whole (`TransactState::apply`). -/
  decided : List Nat

/-- What a frame contributes to the folded effects. -/
def contributionWith (fl : Stream → Folds) (through : Option Nat) (f : Frame) : List (Nat × Effect) :=
  if rooted through f.version = true then [] else (selected (fl f.stream) f.record).map (fun e => (f.version, e))

/-- The placement map after a frame. -/
def placed (fl : Stream → Folds) (through : Option Nat) (p : Placement) (f : Frame) : Option Placement :=
  if rooted through f.version = true then some p else applyPlace p (placeOf (fl f.stream) f.record)

def advanced (fl : Stream → Folds) (through : Option Nat) (st : State) (f : Frame) (last : Nat → Option Nat)
    (placement : Placement) : State :=
  { placement := placement, last := last, applied := st.applied ++ [f.lsn],
    folded := st.folded ++ contributionWith fl through f,
    decided := if rooted through f.version = false ∧ fl f.stream = .all ∧ f.record.isTx = true
      then st.decided ++ [f.version] else st.decided }

/-- `Committed::apply` of one multiplexed frame, with what it folds of each stream `fl` and whether the epoch check
runs (`checked`): the epoch check on a fresh frame, the stream index, the `Place`, then the frame's effects. -/
def stepWith (fl : Stream → Folds) (checked : Bool) (through : Option Nat) (st : State) (f : Frame) : Option State :=
  if checked = true ∧ rooted through f.version = false ∧ checkEpochs st.placement f.entryEpoch f.stream = false then none
  else
    match pushLast st.last f.stream.ordinal f.version with
    | none => none
    | some last =>
      match placed fl through st.placement f with
      | none => none
      | some placement => some (advanced fl through st f last placement)

def runWith (fl : Stream → Folds) (checked : Bool) (through : Option Nat) : State → List Frame → Option State
  | st, [] => some st
  | st, f :: rest =>
    match stepWith fl checked through st f with
    | none => none
    | some st' => runWith fl checked through st' rest

/-- The replay of `scope` on home's multiplexed log. -/
def step (scope : Scope) (through : Option Nat) (st : State) (f : Frame) : Option State :=
  stepWith (folds true scope) true through st f

def run (scope : Scope) (through : Option Nat) (st : State) (frames : List Frame) : Option State :=
  runWith (folds true scope) true through st frames

def contribution (scope : Scope) (through : Option Nat) (f : Frame) : List (Nat × Effect) :=
  contributionWith (folds true scope) through f

/-! ## Unfolding a step -/

theorem stepWith_some {fl : Stream → Folds} {checked : Bool} {through : Option Nat} {st st' : State} {f : Frame}
    (h : stepWith fl checked through st f = some st') :
    ¬ (checked = true ∧ rooted through f.version = false ∧ checkEpochs st.placement f.entryEpoch f.stream = false) ∧
      ∃ last placement, pushLast st.last f.stream.ordinal f.version = some last ∧
        placed fl through st.placement f = some placement ∧ st' = advanced fl through st f last placement := by
  unfold stepWith at h
  split at h
  · cases h
  · rename_i c
    split at h
    · cases h
    · rename_i last hp
      split at h
      · cases h
      · rename_i placement hq
        cases h
        exact ⟨c, last, placement, hp, hq, rfl⟩

theorem runWith_cons {fl : Stream → Folds} {checked : Bool} {through : Option Nat} {st st'' : State} {f : Frame}
    {rest : List Frame} (h : runWith fl checked through st (f :: rest) = some st'') :
    ∃ st', stepWith fl checked through st f = some st' ∧ runWith fl checked through st' rest = some st'' := by
  simp only [runWith] at h
  split at h
  · cases h
  · rename_i st' hs
    exact ⟨st', hs, h⟩

theorem pushLast_some {last last' : Nat → Option Nat} {o v : Nat} (h : pushLast last o v = some last') :
    last' = bumped last o v ∧ ∀ l, last o = some l → l < v := by
  unfold pushLast at h
  split at h
  · rename_i l hl
    split at h
    · cases h
    · rename_i hv
      cases h
      refine ⟨rfl, ?_⟩
      intro l' hl'
      rw [hl] at hl'
      cases hl'
      omega
  · rename_i hl
    cases h
    refine ⟨rfl, ?_⟩
    intro l' hl'
    rw [hl] at hl'
    cases hl'

/-! ## (a) At N = 1 every frame folds whole -/

theorem at_one_shard_every_frame_folds_whole (scope : Scope) (s : Stream) : folds false scope s = .all := rfl

/-- At N = 1 the `Tx` arm applies the whole record at the frame's version, which `read_stream`'s aligned branch reads
as `self.stream.version(lsn)`. -/
theorem at_one_shard_a_transaction_folds_whole (scope : Scope) (through : Option Nat) (f : Frame) (es : List Effect)
    (fresh : rooted through f.version = false) (tx : f.record = .tx es) :
    contributionWith (folds false scope) through f = es.map (fun e => (f.version, e)) := by
  simp [contributionWith, fresh, tx, folds, selected]

/-! ## (b) The frame's own version, above its stream's last, under its current epochs -/

theorem a_frame_at_or_below_its_stream_s_last_is_refused (scope : Scope) (through : Option Nat) (st : State) (f : Frame)
    {l : Nat} (held : st.last f.stream.ordinal = some l) (behind : f.version ≤ l) : step scope through st f = none := by
  have hp : pushLast st.last f.stream.ordinal f.version = none := by
    simp [pushLast, held, behind]
  unfold step stepWith
  split
  · rfl
  · simp [hp]

theorem an_admitted_frame_lies_above_its_stream_s_last {scope : Scope} {through : Option Nat} {st st' : State}
    {f : Frame} (h : step scope through st f = some st') :
    (∀ l, st.last f.stream.ordinal = some l → l < f.version) ∧ st'.last f.stream.ordinal = some f.version := by
  unfold step at h
  obtain ⟨_, last, placement, hp, _, e⟩ := stepWith_some h
  obtain ⟨hl, above⟩ := pushLast_some hp
  subst e
  subst hl
  refine ⟨above, ?_⟩
  show bumped st.last f.stream.ordinal f.version f.stream.ordinal = some f.version
  unfold bumped
  rw [ite_eq_left rfl]

theorem the_epoch_check_names_the_shard_s_current_epoch_and_home_s (p : Placement) (writer s epoch homeEpoch : Nat) :
    checkEpochs p writer (.shard s epoch homeEpoch) = true ↔ homeEpoch = writer ∧ p.epochs s = some epoch := by
  simp [checkEpochs]

theorem a_fresh_frame_off_its_current_epochs_is_refused (scope : Scope) (through : Option Nat) (st : State) (f : Frame)
    (fresh : rooted through f.version = false) (stale : checkEpochs st.placement f.entryEpoch f.stream = false) :
    step scope through st f = none := by
  have c : true = true ∧ rooted through f.version = false ∧ checkEpochs st.placement f.entryEpoch f.stream = false :=
    ⟨rfl, fresh, stale⟩
  unfold step stepWith
  rw [ite_eq_left c]

theorem an_admitted_fresh_frame_names_its_current_epochs {scope : Scope} {through : Option Nat} {st st' : State}
    {f : Frame} (h : step scope through st f = some st') (fresh : rooted through f.version = false) :
    checkEpochs st.placement f.entryEpoch f.stream = true := by
  unfold step at h
  obtain ⟨c, _⟩ := stepWith_some h
  cases hc : checkEpochs st.placement f.entryEpoch f.stream
  · exact (c ⟨rfl, fresh, hc⟩).elim
  · rfl

/-- The placement map a replay holds after `frames`: the fresh `Place` records folded in log order. -/
def placedAll (through : Option Nat) (p : Placement) (f : Frame) : Option Placement :=
  if rooted through f.version = true then some p else applyPlace p (placeOf .all f.record)

def placementAfter (through : Option Nat) : Placement → List Frame → Option Placement
  | p, [] => some p
  | p, f :: rest =>
    match placedAll through p f with
    | none => none
    | some q => placementAfter through q rest

theorem placeOf_in_every_scope (scope : Scope) (f : Frame) (homeOnly : f.stream ≠ .home → placeOf .all f.record = none) :
    placeOf (folds true scope f.stream) f.record = placeOf .all f.record := by
  cases hs : f.stream with
  | home =>
    cases scope with
    | home => rfl
    | shard k =>
      show placeOf .global f.record = placeOf .all f.record
      cases f.record <;> rfl
  | shard s e he =>
    have none_ : placeOf .all f.record = none := homeOnly (by rw [hs]; intro c; cases c)
    rw [none_]
    cases scope with
    | home => rfl
    | shard k =>
      show placeOf (if k = s then Folds.all else Folds.nothing) f.record = none
      by_cases hk : k = s
      · rw [ite_eq_left hk]
        exact none_
      · rw [ite_eq_right hk]
        rfl

/-- Every scope's replay holds the placement map home's stream leaves, so the epoch check (V9) reads the same map in
every scope: every `Place` is home's, and `All` and `Global` both fold it. -/
theorem the_placement_map_is_the_same_in_every_scope (scope : Scope) (through : Option Nat) :
    ∀ (frames : List Frame) (st st' : State),
      (∀ f ∈ frames, f.stream ≠ .home → placeOf .all f.record = none) →
      run scope through st frames = some st' → placementAfter through st.placement frames = some st'.placement := by
  intro frames
  induction frames with
  | nil =>
    intro st st' _ h
    simp only [run, runWith] at h
    cases h
    rfl
  | cons f rest ih =>
    intro st st' homeOnly h
    unfold run at h
    obtain ⟨mid, hs, hr⟩ := runWith_cons h
    obtain ⟨_, last, placement, _, hq, e⟩ := stepWith_some hs
    have hm : mid.placement = placement := by
      subst e
      rfl
    have same : placed (folds true scope) through st.placement f = placedAll through st.placement f := by
      unfold placed placedAll
      rw [placeOf_in_every_scope scope f (homeOnly f (by simp))]
    have hq' : placedAll through st.placement f = some placement := by
      rw [← same]
      exact hq
    simp only [placementAfter]
    rw [hq']
    rw [← hm]
    exact ih mid st' (fun g hg => homeOnly g (by simp [hg])) hr

/-! ## (c) What each scope folds -/

theorem every_frame_advances_and_contributes (fl : Stream → Folds) (checked : Bool) (through : Option Nat) :
    ∀ (frames : List Frame) (st st' : State), runWith fl checked through st frames = some st' →
      st'.folded = st.folded ++ frames.flatMap (contributionWith fl through) ∧
        st'.applied = st.applied ++ frames.map Frame.lsn := by
  intro frames
  induction frames with
  | nil =>
    intro st st' h
    simp only [runWith] at h
    cases h
    simp
  | cons f rest ih =>
    intro st st' h
    obtain ⟨mid, hs, hr⟩ := runWith_cons h
    obtain ⟨_, last, placement, _, _, e⟩ := stepWith_some hs
    obtain ⟨hf, ha⟩ := ih mid st' hr
    subst e
    simp only [advanced] at hf ha
    rw [hf, ha]
    simp [List.append_assoc]

theorem another_stream_s_frame_folds_nothing (scope : Scope) (through : Option Nat) (f : Frame)
    (other : f.stream ≠ .home) (notOwn : f.stream.ordinal ≠ scope.own) : contribution scope through f = [] := by
  have nothing : folds true scope f.stream = .nothing := by
    cases hs : f.stream with
    | home => exact absurd hs other
    | shard s e he =>
      rw [hs] at notOwn
      cases scope with
      | home => rfl
      | shard k =>
        show (if k = s then Folds.all else Folds.nothing) = .nothing
        have ne : k ≠ s := fun c => notOwn (by subst c; rfl)
        rw [ite_eq_right ne]
  unfold contribution contributionWith
  rw [nothing]
  simp [selected]

theorem home_s_frame_gives_a_shard_only_its_global_effects (k : Nat) (through : Option Nat) (f : Frame)
    (onHome : f.stream = .home) : ∀ x ∈ contribution (.shard k) through f, x.2.isGlobal = true := by
  intro x hx
  unfold contribution contributionWith at hx
  rw [onHome] at hx
  split at hx
  · cases hx
  · obtain ⟨e, he, rfl⟩ := List.mem_map.mp hx
    cases hr : f.record with
    | tx es =>
      rw [hr] at he
      have sel : selected (folds true (.shard k) .home) (.tx es) = es.filter Effect.isGlobal := rfl
      rw [sel] at he
      exact (List.mem_filter.mp he).2
    | place s ep =>
      rw [hr] at he
      simp [selected, folds] at he
    | beacon =>
      rw [hr] at he
      simp [selected, folds] at he

theorem a_shard_folds_no_row_of_home (k : Nat) (through : Option Nat) (f : Frame) (onHome : f.stream = .home) :
    ∀ x ∈ contribution (.shard k) through f, ∀ place, x.2 ≠ .row place := by
  intro x hx place hp
  have g := home_s_frame_gives_a_shard_only_its_global_effects k through f onHome x hx
  rw [hp] at g
  simp [Effect.isGlobal] at g

theorem a_scope_s_own_frame_folds_whole (scope : Scope) (through : Option Nat) (f : Frame) (es : List Effect)
    (own : folds true scope f.stream = .all) (fresh : rooted through f.version = false) (tx : f.record = .tx es) :
    contribution scope through f = es.map (fun e => (f.version, e)) := by
  simp [contribution, contributionWith, fresh, own, tx, selected]

theorem home_folds_its_own_stream_whole : folds true .home .home = .all := rfl

theorem home_folds_no_other_stream (s e he : Nat) : folds true .home (.shard s e he) = .nothing := rfl

theorem a_shard_folds_its_own_stream_whole (k e he : Nat) : folds true (.shard k) (.shard k e he) = .all := by
  show (if k = k then Folds.all else Folds.nothing) = .all
  rw [ite_eq_left rfl]

theorem a_shard_folds_home_s_stream_through_its_globals (k : Nat) : folds true (.shard k) .home = .global := rfl

theorem a_whole_fold_is_of_the_scope_s_own_stream (scope : Scope) (s : Stream) (h : folds true scope s = .all) :
    s.ordinal = scope.own := by
  cases scope with
  | home =>
    cases s with
    | home => rfl
    | shard a b c => simp [folds] at h
  | shard k =>
    cases s with
    | home => simp [folds] at h
    | shard a b c =>
      show a = k
      by_cases hk : k = a
      · exact hk.symm
      · have n : folds true (.shard k) (.shard a b c) = .nothing := by
          show (if k = a then Folds.all else Folds.nothing) = .nothing
          rw [ite_eq_right hk]
        rw [n] at h
        cases h

/-- The versions a scope decides whole increase, and each lies at or below its stream's last. -/
def Ordered (own : Nat) (st : State) : Prop :=
  st.decided.Pairwise (· < ·) ∧ ∀ v ∈ st.decided, ∃ l, st.last own = some l ∧ v ≤ l

theorem a_step_keeps_the_decided_versions_increasing {scope : Scope} {through : Option Nat} {st st' : State}
    {f : Frame} (h : step scope through st f = some st') (inv : Ordered scope.own st) : Ordered scope.own st' := by
  unfold step at h
  obtain ⟨_, last, placement, hp, _, e⟩ := stepWith_some h
  obtain ⟨hl, above⟩ := pushLast_some hp
  unfold Ordered at inv
  obtain ⟨pw, bound⟩ := inv
  subst e
  subst hl
  have keep : ∀ v ∈ st.decided, ∃ l, bumped st.last f.stream.ordinal f.version scope.own = some l ∧ v ≤ l := by
    intro v hv
    obtain ⟨l, hl0, hvl⟩ := bound v hv
    unfold bumped
    by_cases ho : scope.own = f.stream.ordinal
    · rw [ite_eq_left ho]
      rw [ho] at hl0
      exact ⟨f.version, rfl, Nat.le_of_lt (Nat.lt_of_le_of_lt hvl (above l hl0))⟩
    · rw [ite_eq_right ho]
      exact ⟨l, hl0, hvl⟩
  unfold Ordered
  by_cases c : rooted through f.version = false ∧ folds true scope f.stream = .all ∧ f.record.isTx = true
  · have ho : f.stream.ordinal = scope.own := a_whole_fold_is_of_the_scope_s_own_stream scope f.stream c.2.1
    have grown : (advanced (folds true scope) through st f (bumped st.last f.stream.ordinal f.version) placement).decided =
        st.decided ++ [f.version] := by
      unfold advanced
      exact ite_eq_left c
    have lastOwn :
        (advanced (folds true scope) through st f (bumped st.last f.stream.ordinal f.version) placement).last scope.own =
          some f.version := by
      show bumped st.last f.stream.ordinal f.version scope.own = some f.version
      unfold bumped
      rw [ite_eq_left ho.symm]
    refine ⟨?_, ?_⟩
    · rw [grown, List.pairwise_append]
      refine ⟨pw, by simp, ?_⟩
      intro a ha b hb
      have hb' : b = f.version := List.mem_singleton.mp hb
      rw [hb']
      obtain ⟨l, hl0, hal⟩ := bound a ha
      rw [← ho] at hl0
      exact Nat.lt_of_le_of_lt hal (above l hl0)
    · rw [grown, lastOwn]
      intro v hv
      rcases List.mem_append.mp hv with hv | hv
      · obtain ⟨l, hl0, hvl⟩ := bound v hv
        rw [← ho] at hl0
        exact ⟨f.version, rfl, Nat.le_of_lt (Nat.lt_of_le_of_lt hvl (above l hl0))⟩
      · have same : v = f.version := List.mem_singleton.mp hv
        exact ⟨f.version, rfl, by omega⟩
  · have kept : (advanced (folds true scope) through st f (bumped st.last f.stream.ordinal f.version) placement).decided =
        st.decided := by
      unfold advanced
      exact ite_eq_right c
    refine ⟨?_, ?_⟩
    · rw [kept]
      exact pw
    · rw [kept]
      exact keep

/-- A scope folds whole only its own stream's transactions, so their versions strictly increase through the replay,
as `TransactState::apply` requires (V1). -/
theorem the_scope_s_decided_versions_increase (scope : Scope) (through : Option Nat) :
    ∀ (frames : List Frame) (st st' : State), run scope through st frames = some st' → Ordered scope.own st →
      Ordered scope.own st' := by
  intro frames
  induction frames with
  | nil =>
    intro st st' h inv
    simp only [run, runWith] at h
    cases h
    exact inv
  | cons f rest ih =>
    intro st st' h inv
    unfold run at h
    obtain ⟨mid, hs, hr⟩ := runWith_cons h
    exact ih mid st' hr (a_step_keeps_the_decided_versions_increasing hs inv)

/-! ## (e) Home's log appends a group at consecutive positions -/

/-- The positions a group of `n` frames takes from `first`. -/
def positions : Nat → Nat → List Nat
  | _, 0 => []
  | first, n + 1 => first :: positions (first + 1) n

theorem a_group_takes_consecutive_positions : ∀ (n first i : Nat), i < n → (positions first n)[i]? = some (first + i)
  | 0, first, i, h => absurd h (Nat.not_lt_zero _)
  | n + 1, first, 0, _ => by simp [positions]
  | n + 1, first, i + 1, h => by
    have rest := a_group_takes_consecutive_positions n (first + 1) i (by omega)
    have shifted : first + 1 + i = first + (i + 1) := by omega
    simp only [positions, List.getElem?_cons_succ]
    rw [rest, shifted]

/-- What the log answered an append: the head it acknowledged, or an error and the head read back after it, if any. -/
inductive Answer where
  | acknowledged (head : Nat)
  | failed (head : Option Nat)

/-- `SegmentHomeLog::next` after appending `n` frames from `first`. -/
def nextAfter (first n : Nat) : Answer → Nat
  | .acknowledged head => if head = first + n - 1 then first + n else head + 1
  | .failed (some head) => head + 1
  | .failed none => first

theorem an_acknowledged_group_moves_next_past_it (first n : Nat) :
    nextAfter first n (.acknowledged (first + n - 1)) = first + n := by
  simp [nextAfter]

theorem another_acknowledged_head_moves_next_past_it (first n head : Nat) :
    head + 1 ≤ nextAfter first n (.acknowledged head) ∨ head = first + n - 1 := by
  by_cases h : head = first + n - 1
  · exact Or.inr h
  · left
    simp [nextAfter, h]

theorem after_an_error_the_next_group_starts_past_the_head_read_back (first n head : Nat) :
    nextAfter first n (.failed (some head)) = head + 1 := rfl

/-! ## Controls -/

namespace Controls

def map1 : Placement := ⟨fun s => if s = 1 then some 1 else none⟩

def empty (p : Placement) : State := { placement := p, last := fun _ => none, applied := [], folded := [], decided := [] }

/-- Home's transaction at version 5, then shard 1's at version 3: arrival order. -/
def arrival : List Frame :=
  [⟨1, 7, .home, 5, .tx [.row 0]⟩, ⟨2, 7, .shard 1 1 7, 3, .tx [.row 1]⟩]

/-- Mutation: another shard's frame folded into home's state; home's decided versions then go backwards. -/
theorem folding_another_shard_s_frame_into_home_regresses_its_versions :
    (runWith (fun _ => .all) true none (empty map1) arrival).map State.decided = some [5, 3] ∧
      ¬ [5, 3].Pairwise (· < ·) ∧ (run .home none (empty map1) arrival).map State.decided = some [5] := by
  decide

/-- A fencing `Place` of shard 1 to epoch 2 at version 4, then a frame of shard 1's epoch 1 at version 5. -/
def fenced : List Frame :=
  [⟨1, 7, .home, 4, .place 1 2⟩, ⟨2, 7, .shard 1 1 7, 5, .tx [.row 1]⟩]

/-- Mutation: the epoch check skipped; the fenced epoch's frame folds after its fence. -/
theorem skipping_the_epoch_check_folds_a_fenced_frame :
    (runWith (folds true (.shard 1)) false none (empty map1) fenced).map State.folded = some [(5, .row 1)] ∧
      (run (.shard 1) none (empty map1) fenced).isSome = false := by
  decide

/-- Home's transaction with a row and a table-less definition. -/
def homeWrite : List Frame := [⟨1, 7, .home, 4, .tx [.row 0, .globalMeta]⟩]

def foldsHomeWhole (scope : Scope) (s : Stream) : Folds :=
  match s with
  | .home => .all
  | other => folds true scope other

/-- Mutation: home's rows folded into a shard's state; the shard then holds a row of a place it does not own. -/
theorem folding_home_s_rows_into_a_shard_holds_its_rows :
    (runWith (foldsHomeWhole (.shard 1)) true none (empty map1) homeWrite).map State.folded =
        some [(4, .row 0), (4, .globalMeta)] ∧
      (run (.shard 1) none (empty map1) homeWrite).map State.folded = some [(4, .globalMeta)] := by
  decide

/-- Mutation: a multiplexed frame's version read through the one aligned map: the frame at log position 10 holding
version 4 (offset −6) then reads as version 10 under offset 0, or 13 under the hand-back's offset 3. -/
def throughTheStream (offset : Int) (lsn : Nat) : Int := lsn + offset

theorem reading_through_the_stream_maps_a_negative_offset_elsewhere :
    throughTheStream 0 10 ≠ 4 ∧ throughTheStream 3 10 ≠ 4 ∧ throughTheStream (-6) 10 = 4 := by
  decide

end Controls

end RTDB.Multi.MultiplexedReplay
