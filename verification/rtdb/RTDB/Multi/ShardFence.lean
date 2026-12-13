import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 V9 at home's append (stage 1; V5, §3 step 5, §9 "a shard writer dies"): epoch fencing.

(a) Home appends a batch only if its `(shard, epoch)` is the placement map's current one (home's own: the writer epoch)
and its home epoch is home's; every refusal is the definite `rtdb.shard/stale`, and a refused batch appends nothing of
itself. A grant is refused the same way.
(b) Once the unilateral `Place{places -> (shard, epoch + 1)}` of `Home::fence` commits, the shard's epoch in the map stays
above `epoch` whatever `Place` folds later (a `Place` below the current epoch is refused), so no frame and no grant of
`epoch` is accepted again; within one group the fence's `Place` already moves the map the later batches are checked
under. The old epoch's unwritten versions at or below the fence's version leave the outstanding set: they are holes that
need no record, and completeness (V5) holds through the fence's version as far as they go.
(c) Superseded by "SHARD-v1 V1 at home's append" (arrival order across streams, version order along each); not proved
here.
(d) A shard writer whose catch-up shows its epoch fenced fails its batch for good; one that is only behind re-admits it.
(e) At N = 1 no shard runtime runs: every request routed to it is refused `rtdb.shard/unsupported`.

Production correspondence (`shells/shard-fence.json`):
- `rust/crates/shard/src/multi/home.rs`: `Home::current` (`current`), `Home::admit_batch` (`admits`,
  `admitBatch`), `Home::append_group` (`offer`, `group_meta` as `Group.placement`), `Home::grant_for`'s and
  `Home::grant_slot_for`'s epoch check, `Home::fence` (`fence`, `holesAfterFence`).
- `rust/crates/fold-persisted/src/history/shard_placement.rs`: `ShardPlacement::place`'s epoch rule
  (`Placement.place`), `ShardPlacement::epoch`.
- `rust/crates/shard/src/owner/writer.rs`: `ShardWriter::transact_batch`'s re-admission (`readmits`),
  `ShardWriter::fenced` (`writerFenced`).
- `rust/crates/shard/src/owner/port.rs`: `is_definite` (`isDefinite`).
- `rust/crates/shard/src/multi/sharded.rs`: `WriterCore::shard_dispatch` (`dispatch`).

Shards, epochs and versions are naturals; home is shard 0. A batch's frames are its versions; the `Place` records among
home's frames are listed apart (`Batch.places`). A `Place` the map refuses leaves it as it was, as `append_group` keeps
the map when its fold fails.
-/

namespace RTDB.Multi.ShardFence

/-- Home's shard number, `ShardId::HOME`. -/
def home : Nat := 0

/-! ## The placement map's epochs -/

/-- The placement map's epochs (`ShardPlacement::epoch`): `none` for home and for a shard no `Place` named. -/
structure Placement where
  epochs : Nat → Option Nat

/-- Some epoch at least `a`. -/
def AtLeast (a : Nat) : Option Nat → Prop
  | some b => a ≤ b
  | none => False

/-- `epochs.get(&shard).is_some_and(|current| epoch < *current)`. -/
def belowCurrent (epoch : Nat) : Option Nat → Bool
  | some current => decide (epoch < current)
  | none => false

/-- The map once `shard` takes `epoch`. -/
def Placement.withEpoch (p : Placement) (shard epoch : Nat) : Placement :=
  ⟨fun s => if s = shard then some epoch else p.epochs s⟩

/-- `ShardPlacement::place`'s epoch rule: a `Place` naming an epoch below the shard's current one is refused (`none`);
otherwise a shard other than home takes the named epoch, and home's epoch is not in the map. -/
def Placement.place (p : Placement) (shard epoch : Nat) : Option Placement :=
  if shard = home then some p
  else if belowCurrent epoch (p.epochs shard) then none
  else some (p.withEpoch shard epoch)

/-- The map after the `Place` records `places`, in order; a refused one leaves it as it was. -/
def foldPlaces (p : Placement) : List (Nat × Nat) → Placement
  | [] => p
  | (shard, epoch) :: rest => foldPlaces ((p.place shard epoch).getD p) rest

theorem place_keeps_epochs_at_least {p q : Placement} {shard epoch s a : Nat}
    (placed : p.place shard epoch = some q) (held : AtLeast a (p.epochs s)) : AtLeast a (q.epochs s) := by
  unfold Placement.place at placed
  by_cases hh : shard = home
  · rw [ite_eq_left hh] at placed
    cases placed
    exact held
  · rw [ite_eq_right hh] at placed
    by_cases hb : belowCurrent epoch (p.epochs shard) = true
    · rw [ite_eq_left hb] at placed
      cases placed
    · rw [ite_eq_right hb] at placed
      cases placed
      show AtLeast a (if s = shard then some epoch else p.epochs s)
      by_cases hs : s = shard
      · rw [ite_eq_left hs]
        rw [hs] at held
        revert held hb
        cases p.epochs shard with
        | none =>
          intro held
          simp [AtLeast] at held
        | some c =>
          intro held hb
          simp only [AtLeast] at held ⊢
          simp only [belowCurrent, decide_eq_true_eq] at hb
          omega
      · rw [ite_eq_right hs]
        exact held

/-- A shard's epoch never falls: whatever `Place` records fold later, it stays at least what it was. -/
theorem foldPlaces_keeps (a s : Nat) :
    ∀ (places : List (Nat × Nat)) (p : Placement), AtLeast a (p.epochs s) → AtLeast a ((foldPlaces p places).epochs s) := by
  intro places
  induction places with
  | nil =>
    intro p h
    exact h
  | cons x rest ih =>
    intro p h
    obtain ⟨shard, epoch⟩ := x
    show AtLeast a ((foldPlaces ((p.place shard epoch).getD p) rest).epochs s)
    apply ih
    cases hq : p.place shard epoch with
    | none => exact h
    | some q => exact place_keeps_epochs_at_least hq h

/-! ## (a) Only the current epochs append -/

/-- `Home::current`: the home epoch is home's (`writer`), and the shard's epoch is the map's current one; home's own
epoch is the writer epoch. -/
def current (writer : Nat) (p : Placement) (shard epoch homeEpoch : Nat) : Bool :=
  decide (homeEpoch = writer) &&
    (if shard = home then decide (epoch = writer) else decide (p.epochs shard = some epoch))

/-- A frame batch: its shard, epochs, versions, and the `Place` records among home's frames. -/
structure Batch where
  shard : Nat
  epoch : Nat
  homeEpoch : Nat
  frames : List Nat
  places : List (Nat × Nat)

/-- `admit_batch`'s per-frame checks: above the last version appended for the stream, and still outstanding. -/
def framesFit (outstanding : List Nat) : Option Nat → List Nat → Bool
  | _, [] => true
  | previous, v :: rest =>
    (match previous with
      | some last => decide (last < v)
      | none => true) && decide (v ∈ outstanding) && framesFit outstanding (some v) rest

/-- The one refusal of `admit_batch` and of a grant's epoch check. -/
inductive Refusal where
  | stale
  deriving DecidableEq, Repr

/-- Whether `admit_batch` accepts `b` under the map `p`. -/
def admits (writer : Nat) (p : Placement) (streams : Nat → Option Nat) (outstanding : Nat → List Nat) (b : Batch) :
    Bool :=
  current writer p b.shard b.epoch b.homeEpoch && framesFit (outstanding b.shard) (streams b.shard) b.frames

/-- `Home::admit_batch`. -/
def admitBatch (writer : Nat) (p : Placement) (streams : Nat → Option Nat) (outstanding : Nat → List Nat)
    (b : Batch) : Except Refusal Unit :=
  if admits writer p streams outstanding b then .ok () else .error .stale

/-- The epoch check of `Home::grant_for` and `Home::grant_slot_for`. -/
def grantCheck (writer : Nat) (p : Placement) (shard epoch homeEpoch : Nat) : Except Refusal Unit :=
  if current writer p shard epoch homeEpoch then .ok () else .error .stale

/-- The codes `is_definite` takes as appending nothing of a submission, now or later. -/
inductive Code where
  | stale
  | overloaded
  | late
  | other
  deriving DecidableEq, Repr

/-- `is_definite`. -/
def isDefinite : Code → Bool
  | .stale => true
  | .overloaded => true
  | .late => true
  | .other => false

theorem a_stale_refusal_is_definite : isDefinite .stale = true := rfl

theorem every_refusal_is_stale (writer : Nat) (p : Placement) (streams : Nat → Option Nat)
    (outstanding : Nat → List Nat) (b : Batch) (r : Refusal) (refused : admitBatch writer p streams outstanding b = .error r) :
    r = .stale := by
  cases r
  rfl

theorem home_appends_its_own_frames_only_under_the_writer_epoch {writer : Nat} {p : Placement} {epoch homeEpoch : Nat}
    (cur : current writer p home epoch homeEpoch = true) : epoch = writer ∧ homeEpoch = writer := by
  unfold current at cur
  rw [ite_eq_left rfl] at cur
  simp only [Bool.and_eq_true, decide_eq_true_eq] at cur
  exact ⟨cur.2, cur.1⟩

theorem a_shard_appends_only_under_the_map_s_epoch {writer : Nat} {p : Placement} {shard epoch homeEpoch : Nat}
    (notHome : shard ≠ home) (cur : current writer p shard epoch homeEpoch = true) :
    p.epochs shard = some epoch ∧ homeEpoch = writer := by
  unfold current at cur
  rw [ite_eq_right notHome] at cur
  simp only [Bool.and_eq_true, decide_eq_true_eq] at cur
  exact ⟨cur.2, cur.1⟩

theorem admitted_is_current {writer : Nat} {p : Placement} {streams : Nat → Option Nat}
    {outstanding : Nat → List Nat} {b : Batch} (ok : admits writer p streams outstanding b = true) :
    current writer p b.shard b.epoch b.homeEpoch = true := by
  unfold admits at ok
  simp only [Bool.and_eq_true] at ok
  exact ok.1

/-- `append_group`'s pass over its queued batches: `placement` is `group_meta`, the map as the group's own accepted
`Place` records leave it; `appended` the accepted frames as `(shard, epoch, version)`; `replies` each batch's answer. -/
structure Group where
  placement : Placement
  appended : List (Nat × Nat × Nat)
  replies : List (Except Refusal Unit)

/-- One queued batch of the group: refused, it adds a stale reply and nothing else; accepted, its frames join the group
and home's `Place` records move the group's map. -/
def offer (writer : Nat) (streams : Nat → Option Nat) (outstanding : Nat → List Nat) (g : Group) (b : Batch) : Group :=
  if admits writer g.placement streams outstanding b then
    { placement := if b.shard = home then foldPlaces g.placement b.places else g.placement,
      appended := g.appended ++ b.frames.map (fun v => (b.shard, b.epoch, v)),
      replies := g.replies ++ [.ok ()] }
  else { g with replies := g.replies ++ [.error .stale] }

theorem a_refused_batch_appends_nothing_of_itself (writer : Nat) (streams : Nat → Option Nat)
    (outstanding : Nat → List Nat) (g : Group) (b : Batch)
    (refused : admitBatch writer g.placement streams outstanding b = .error .stale) :
    (offer writer streams outstanding g b).appended = g.appended ∧
      (offer writer streams outstanding g b).placement = g.placement ∧
      (offer writer streams outstanding g b).replies = g.replies ++ [.error .stale] := by
  have na : ¬ (admits writer g.placement streams outstanding b = true) := by
    intro ha
    unfold admitBatch at refused
    rw [ite_eq_left ha] at refused
    cases refused
  unfold offer
  rw [ite_eq_right na]
  exact ⟨rfl, rfl, rfl⟩

theorem offer_keeps_epochs_at_least {writer : Nat} {streams : Nat → Option Nat} {outstanding : Nat → List Nat}
    {g : Group} {b : Batch} {s a : Nat} (held : AtLeast a (g.placement.epochs s)) :
    AtLeast a ((offer writer streams outstanding g b).placement.epochs s) := by
  unfold offer
  by_cases ha : admits writer g.placement streams outstanding b = true
  · rw [ite_eq_left ha]
    show AtLeast a ((if b.shard = home then foldPlaces g.placement b.places else g.placement).epochs s)
    by_cases hh : b.shard = home
    · rw [ite_eq_left hh]
      exact foldPlaces_keeps a s b.places g.placement held
    · rw [ite_eq_right hh]
      exact held
  · rw [ite_eq_right ha]
    exact held

/-! ## (b) The fence -/

/-- `Home::fence`: a `Place` of the shard's ranges to the same shard under `epoch + 1`, `epoch` its current one. -/
def fence (p : Placement) (shard epoch : Nat) : Option Placement := p.place shard (epoch + 1)

theorem the_fence_bumps_the_epoch {p q : Placement} {shard epoch : Nat} (notHome : shard ≠ home)
    (now : p.epochs shard = some epoch) (fenced : fence p shard epoch = some q) : q.epochs shard = some (epoch + 1) := by
  unfold fence Placement.place at fenced
  rw [ite_eq_right notHome, now] at fenced
  have nb : ¬ (belowCurrent (epoch + 1) (some epoch) = true) := by
    simp only [belowCurrent, decide_eq_true_eq]
    omega
  rw [ite_eq_right nb] at fenced
  cases fenced
  show (if shard = shard then some (epoch + 1) else p.epochs shard) = some (epoch + 1)
  rw [ite_eq_left rfl]

theorem not_current_above {writer : Nat} {p : Placement} {shard epoch homeEpoch : Nat} (notHome : shard ≠ home)
    (fenced : AtLeast (epoch + 1) (p.epochs shard)) : current writer p shard epoch homeEpoch = false := by
  unfold current
  rw [ite_eq_right notHome]
  revert fenced
  cases p.epochs shard with
  | none =>
    intro h
    simp [AtLeast] at h
  | some b =>
    intro h
    simp only [AtLeast] at h
    have ne : b ≠ epoch := by omega
    simp [ne]

/-- After the fence commits, whatever `Place` records fold later, neither a frame batch nor a grant of the fenced epoch
is accepted: both are refused stale. -/
theorem after_the_fence_the_old_epoch_is_refused {p q : Placement} {shard epoch : Nat} (notHome : shard ≠ home)
    (now : p.epochs shard = some epoch) (fenced : fence p shard epoch = some q) (later : List (Nat × Nat))
    (writer homeEpoch : Nat) (streams : Nat → Option Nat) (outstanding : Nat → List Nat) (frames : List Nat)
    (places : List (Nat × Nat)) :
    admitBatch writer (foldPlaces q later) streams outstanding ⟨shard, epoch, homeEpoch, frames, places⟩ = .error .stale ∧
      grantCheck writer (foldPlaces q later) shard epoch homeEpoch = .error .stale := by
  have bumped : AtLeast (epoch + 1) ((foldPlaces q later).epochs shard) := by
    apply foldPlaces_keeps (epoch + 1) shard later q
    rw [the_fence_bumps_the_epoch notHome now fenced]
    show epoch + 1 ≤ epoch + 1
    exact Nat.le_refl _
  have stale := not_current_above (writer := writer) (homeEpoch := homeEpoch) notHome bumped
  constructor
  · unfold admitBatch admits
    show (if (current writer (foldPlaces q later) shard epoch homeEpoch &&
        framesFit (outstanding shard) (streams shard) frames) = true then Except.ok () else Except.error Refusal.stale) =
      Except.error Refusal.stale
    simp [stale]
  · unfold grantCheck
    simp [stale]

theorem offer_adds_no_fenced_frame {writer : Nat} {streams : Nat → Option Nat} {outstanding : Nat → List Nat}
    {g : Group} {b : Batch} {shard epoch v : Nat} (notHome : shard ≠ home)
    (fenced : AtLeast (epoch + 1) (g.placement.epochs shard))
    (h : (shard, epoch, v) ∈ (offer writer streams outstanding g b).appended) : (shard, epoch, v) ∈ g.appended := by
  unfold offer at h
  by_cases ha : admits writer g.placement streams outstanding b = true
  · rw [ite_eq_left ha] at h
    have h' : (shard, epoch, v) ∈ g.appended ++ b.frames.map (fun w => (b.shard, b.epoch, w)) := h
    rw [List.mem_append] at h'
    rcases h' with old | added
    · exact old
    · rw [List.mem_map] at added
      obtain ⟨w, _, hw⟩ := added
      simp only [Prod.mk.injEq] at hw
      have cur := admitted_is_current ha
      rw [hw.1, hw.2.1, not_current_above notHome fenced] at cur
      cases cur
  · rw [ite_eq_right ha] at h
    exact h

/-- Within one group and across later groups alike: once the map holds the shard above `epoch`, no batch the group
takes adds a frame of `(shard, epoch)`. -/
theorem no_frame_of_a_fenced_epoch_is_appended_after_its_fence (writer : Nat) (streams : Nat → Option Nat)
    (outstanding : Nat → List Nat) {shard epoch : Nat} (notHome : shard ≠ home) :
    ∀ (batches : List Batch) (g : Group), AtLeast (epoch + 1) (g.placement.epochs shard) →
      ∀ v, (shard, epoch, v) ∈ (batches.foldl (offer writer streams outstanding) g).appended →
        (shard, epoch, v) ∈ g.appended := by
  intro batches
  induction batches with
  | nil =>
    intro g _ v h
    exact h
  | cons b rest ih =>
    intro g fenced v h
    rw [List.foldl_cons] at h
    have kept : AtLeast (epoch + 1) ((offer writer streams outstanding g b).placement.epochs shard) :=
      offer_keeps_epochs_at_least fenced
    exact offer_adds_no_fenced_frame notHome fenced (ih (offer writer streams outstanding g b) kept v h)

/-- Home's batch holding the fence's `Place`, accepted, moves the group's map: every later batch of the old epoch in
the same group is checked under the bumped epoch. -/
theorem the_fence_s_place_fences_the_rest_of_its_group {writer : Nat} {streams : Nat → Option Nat}
    {outstanding : Nat → List Nat} {g : Group} {b : Batch} {shard epoch : Nat} (notHome : shard ≠ home)
    (homeBatch : b.shard = home) (accepted : admits writer g.placement streams outstanding b = true)
    (bumped : AtLeast (epoch + 1) ((foldPlaces g.placement b.places).epochs shard)) :
    AtLeast (epoch + 1) ((offer writer streams outstanding g b).placement.epochs shard) := by
  unfold offer
  rw [ite_eq_left accepted]
  show AtLeast (epoch + 1) ((if b.shard = home then foldPlaces g.placement b.places else g.placement).epochs shard)
  rw [ite_eq_left homeBatch]
  exact bumped

/-- `Home::fence`'s holes: the shard's outstanding versions at or below the fence's version leave the set. -/
def holesAfterFence (outstanding : List Nat) (through : Nat) : List Nat :=
  outstanding.filter (fun v => decide (through < v))

/-- After the fence, nothing the shard holds outstanding lies at or below the fence's version: completeness waits on
none of the old epoch's unwritten versions there, which need no record. -/
theorem the_fence_s_holes_need_no_record (outstanding : List Nat) (through v : Nat) (within : v ≤ through) :
    ∀ w ∈ holesAfterFence outstanding through, v < w := by
  intro w hw
  unfold holesAfterFence at hw
  rw [List.mem_filter] at hw
  have above := of_decide_eq_true hw.2
  omega

/-! ## (d) A fenced writer fails its batch for good -/

/-- `ShardWriter::fenced`. -/
def writerFenced (p : Placement) (shard epoch : Nat) : Bool :=
  decide (shard ≠ home) && decide (p.epochs shard ≠ some epoch)

/-- `transact_batch`'s re-admission: a stale refusal, re-admissions left, the catch-up succeeded, and not fenced. -/
def readmits (stale : Bool) (readmissions limit : Nat) (caughtUp fenced : Bool) : Bool :=
  stale && decide (readmissions < limit) && caughtUp && !fenced

theorem a_fenced_writer_never_readmits (stale : Bool) (readmissions limit : Nat) (caughtUp : Bool) :
    readmits stale readmissions limit caughtUp true = false := by
  simp [readmits]

theorem a_writer_of_a_fenced_epoch_is_fenced_once_caught_up {p : Placement} {shard epoch : Nat} (notHome : shard ≠ home)
    (fenced : AtLeast (epoch + 1) (p.epochs shard)) : writerFenced p shard epoch = true := by
  unfold writerFenced
  simp only [Bool.and_eq_true, decide_eq_true_eq]
  refine ⟨notHome, ?_⟩
  revert fenced
  cases p.epochs shard with
  | none =>
    intro h
    simp [AtLeast] at h
  | some b =>
    intro h same
    simp only [AtLeast] at h
    cases same
    omega

theorem a_writer_only_behind_readmits (readmissions limit : Nat) (budget : readmissions < limit) :
    readmits true readmissions limit true false = true := by
  simp [readmits, budget]

/-! ## (e) At N = 1 nothing passes through the runtime -/

/-- What `WriterCore::shard_dispatch` does with a request. -/
inductive Dispatch where
  | routed (shard : Nat)
  | unsupported
  deriving DecidableEq, Repr

/-- `WriterCore::shard_dispatch`: the shard runtime's owner of the anchor, or, with no runtime (N = 1), the
`rtdb.shard/unsupported` refusal. -/
def dispatch (runtime : Option (Nat → Nat)) (anchor : Nat) : Dispatch :=
  match runtime with
  | some owner => .routed (owner anchor)
  | none => .unsupported

theorem at_one_shard_nothing_passes_through_the_runtime (anchor : Nat) : dispatch none anchor = .unsupported := rfl

/-! ## Controls -/

namespace Controls

/-- A map holding `shard` at `epoch` alone. -/
def mapWith (shard epoch : Nat) : Placement := ⟨fun s => if s = shard then some epoch else none⟩

/-- Mutation: a frame accepted when its epoch is at or below the map's. -/
def currentAtMost (writer : Nat) (p : Placement) (shard epoch homeEpoch : Nat) : Bool :=
  decide (homeEpoch = writer) &&
    (if shard = home then decide (epoch = writer)
     else match p.epochs shard with
       | some e => decide (epoch ≤ e)
       | none => false)

theorem accepting_an_older_epoch_lands_a_fenced_frame :
    currentAtMost 7 (mapWith 1 3) 1 2 7 = true ∧ current 7 (mapWith 1 3) 1 2 7 = false := by
  decide

/-- Mutation: every batch of the group checked under the state's map, never the group's own `Place` records. -/
def offerUnderTheState (writer : Nat) (streams : Nat → Option Nat) (outstanding : Nat → List Nat) (g : Group)
    (b : Batch) : Group :=
  if admits writer g.placement streams outstanding b then
    { g with appended := g.appended ++ b.frames.map (fun v => (b.shard, b.epoch, v)), replies := g.replies ++ [.ok ()] }
  else { g with replies := g.replies ++ [.error .stale] }

def fencing : Batch := ⟨home, 7, 7, [4], [(1, 3)]⟩
def old : Batch := ⟨1, 2, 7, [5], []⟩
def streams : Nat → Option Nat := fun _ => none
def outstanding : Nat → List Nat := fun s => if s = home then [4] else [5]
def start : Group := ⟨mapWith 1 2, [], []⟩

theorem checking_the_group_under_the_state_s_map_lands_a_fenced_frame :
    ([fencing, old].foldl (offerUnderTheState 7 streams outstanding) start).appended = [(0, 7, 4), (1, 2, 5)] ∧
      ([fencing, old].foldl (offer 7 streams outstanding) start).appended = [(0, 7, 4)] := by
  decide

/-- Mutation: a fence that keeps the old epoch's outstanding versions; completeness then waits on a hole forever. -/
theorem keeping_the_holes_leaves_completeness_waiting :
    ([3].all (fun w => decide (3 < w))) = false ∧ ((holesAfterFence [3] 4).all (fun w => decide (3 < w))) = true := by
  decide

/-- Mutation: a writer re-admitting without the fence check loops under its old epoch. -/
def readmitsIgnoringTheFence (stale : Bool) (readmissions limit : Nat) (caughtUp fenced : Bool) : Bool :=
  stale && decide (readmissions < limit) && caughtUp

theorem readmitting_a_fenced_writer_retries_a_dead_epoch :
    readmitsIgnoringTheFence true 0 8 true true = true ∧ readmits true 0 8 true true = false := by
  decide

end Controls

end RTDB.Multi.ShardFence
