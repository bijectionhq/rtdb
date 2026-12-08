import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 V9 ("Only a writer whose `(shard, epoch)` is current at the read's version may answer"), §4 fresh read on one
shard: a shard reader reads under the epoch its writer holds now.

A `ShardReader` holds no epoch of its own: every `stream_round` it sends names `ShardProgress::epoch`, shared with its
writer through one `Arc`. The writer takes an epoch only through `ShardWriter::hold_epoch`, which sets its own epoch
and publishes it to the progress in the same step; its one caller, `reopen_lost`, holds the epoch `ShardPort::reopen`
returned, after home's fence committed it. Home answers a round only when the epoch it names is current
(`Home::current` under home's lock) and refuses it `Stale` otherwise.

The model follows one shard's `(shard, epoch)` at home (`cur`), its writer's epoch (`w`) and the progress's (`pe`)
through home's fences (a self-recovery fence the writer then holds, or a failover's fence it never holds) and the
writer's holds. Laws: the progress always names the writer's epoch and never an epoch above home's; a round under a
fenced epoch (below home's) is refused, so no fresh read is answered under it; after a self-recovery every reader of
the writer, built before or after it, names the fence's epoch; home's epoch never falls, so a writer fenced by a
failover is refused for good.

Production correspondence (`shells/reader-epoch.json`):
- `rust/crates/writer/src/multi/shard/read.rs`: `ShardProgress::{epoch, hold_epoch}`, `ShardReader` (no epoch field)
  and its rounds in `fresh`;
- `rust/crates/writer/src/multi/shard/writer.rs`: `ShardWriter::{hold_epoch, reader, reopen_lost}`;
- `rust/crates/writer/src/multi/shard/home.rs`: `<Home as ShardPort>::{stream_round, reopen}`, `Home::current`.
-/

namespace RTDB.Multi.ReaderEpoch

/-- Home's current epoch for the shard, the writer's and its progress's. -/
structure Sys where
  cur : Nat
  w : Nat
  pe : Nat
  deriving DecidableEq

inductive Ev where
  /-- Home commits a fence of the shard (`Home::fence`): its epoch moves on. -/
  | fence
  /-- The writer holds the epoch home's fence returned (`reopen_lost` → `hold_epoch`). -/
  | hold
  deriving DecidableEq

def step (s : Sys) : Ev → Sys
  | .fence => { s with cur := s.cur + 1 }
  | .hold => { s with w := s.cur, pe := s.cur }

def run (s : Sys) (evs : List Ev) : Sys := evs.foldl step s

def init (e : Nat) : Sys := { cur := e, w := e, pe := e }

/-- `stream_round`: answered iff the named epoch is home's current one. -/
def answered (s : Sys) (named : Nat) : Bool := named == s.cur

/-- A reader's round names the progress's epoch at the moment it is sent. -/
def readerNames (s : Sys) : Nat := s.pe

theorem step_keeps (s : Sys) (ev : Ev) (h : s.pe = s.w ∧ s.pe ≤ s.cur) :
    (step s ev).pe = (step s ev).w ∧ (step s ev).pe ≤ (step s ev).cur ∧ s.cur ≤ (step s ev).cur := by
  obtain ⟨h1, h2⟩ := h
  cases ev
  · simp only [step]; refine ⟨?_, ?_, ?_⟩ <;> omega
  · simp only [step]; refine ⟨?_, ?_, ?_⟩ <;> omega

theorem invariant : ∀ (evs : List Ev) (s : Sys), s.pe = s.w ∧ s.pe ≤ s.cur →
    (run s evs).pe = (run s evs).w ∧ (run s evs).pe ≤ (run s evs).cur ∧ s.cur ≤ (run s evs).cur
  | [], s, h => ⟨h.1, h.2, Nat.le_refl _⟩
  | ev :: rest, s, h => by
    have h1 := step_keeps s ev h
    have h2 := invariant rest (step s ev) ⟨h1.1, h1.2.1⟩
    exact ⟨h2.1, h2.2.1, Nat.le_trans h1.2.2 h2.2.2⟩

/-- The progress always names the writer's epoch, and never one home does not hold yet. -/
theorem the_progress_names_the_writer_s_epoch (e : Nat) (evs : List Ev) :
    (run (init e) evs).pe = (run (init e) evs).w ∧ (run (init e) evs).pe ≤ (run (init e) evs).cur :=
  let h := invariant evs (init e) ⟨rfl, Nat.le_refl _⟩
  ⟨h.1, h.2.1⟩

/-- A round under a fenced epoch is refused: no fresh read is answered under it. -/
theorem a_round_under_a_fenced_epoch_is_refused (s : Sys) (named : Nat) (fenced : named < s.cur) :
    answered s named = false := by
  simp only [answered]
  cases h : (named == s.cur)
  · rfl
  · have := beq_iff_eq.mp h; omega

/-- An answered round names home's current epoch, which the progress, hence the writer, holds. -/
theorem an_answered_round_is_the_writer_s_current_epoch (e : Nat) (evs : List Ev)
    (ok : answered (run (init e) evs) (readerNames (run (init e) evs)) = true) :
    readerNames (run (init e) evs) = (run (init e) evs).cur ∧ (run (init e) evs).w = (run (init e) evs).cur := by
  have hn : readerNames (run (init e) evs) = (run (init e) evs).cur := by
    unfold answered at ok
    exact beq_iff_eq.mp ok
  refine ⟨hn, ?_⟩
  have := (the_progress_names_the_writer_s_epoch e evs).1
  simp only [readerNames] at hn
  omega

/-- After a self-recovery (home's fence, then the writer holds its epoch), every reader of the writer, whenever it was
built, names the fence's epoch, which home answers. -/
theorem a_reader_after_a_self_recovery_names_the_fence_s_epoch (e : Nat) (evs : List Ev) :
    let s := run (init e) (evs ++ [.fence, .hold])
    readerNames s = s.cur ∧ answered s (readerNames s) = true := by
  simp [run, List.foldl_append, step, readerNames, answered]

/-- Between the fence's commit and the hold, the writer's readers are refused, never answered under the fenced epoch. -/
theorem between_the_fence_and_the_hold_a_round_is_refused (e : Nat) (evs : List Ev) :
    answered (run (init e) (evs ++ [.fence])) (readerNames (run (init e) (evs ++ [.fence]))) = false := by
  have h := (the_progress_names_the_writer_s_epoch e evs).2
  apply a_round_under_a_fenced_epoch_is_refused
  simp only [run, List.foldl_append, List.foldl_cons, List.foldl_nil, step, readerNames] at h ⊢
  omega

/-- Home's epoch never falls, so a writer fenced by a failover (a fence it never holds) stays refused for good. -/
theorem a_writer_fenced_by_a_failover_stays_refused (e : Nat) (pre post : List Ev) (quiet : Ev.hold ∉ post) :
    answered (run (init e) (pre ++ Ev.fence :: post)) (readerNames (run (init e) (pre ++ Ev.fence :: post))) = false := by
  apply a_round_under_a_fenced_epoch_is_refused
  -- With no hold after the fence, the progress keeps what it had before it, below the fenced epoch.
  have hpre := (the_progress_names_the_writer_s_epoch e pre).2
  have keep : ∀ (rest : List Ev) (s : Sys), Ev.hold ∉ rest → (run s rest).pe = s.pe ∧ s.cur ≤ (run s rest).cur := by
    intro rest
    induction rest with
    | nil => intro s _; exact ⟨rfl, Nat.le_refl _⟩
    | cons ev rest ih =>
      intro s hq
      have hev : ev ≠ Ev.hold := by intro h; apply hq; simp [h]
      have hrest : Ev.hold ∉ rest := by intro h; apply hq; simp [h]
      cases ev
      · have := ih (step s .fence) hrest
        simp only [run, List.foldl_cons, step] at this ⊢
        exact ⟨this.1, Nat.le_trans (Nat.le_succ _) this.2⟩
      · exact absurd rfl hev
  have hk := keep post (step (run (init e) pre) .fence) quiet
  simp only [run, List.foldl_append, List.foldl_cons] at hk hpre ⊢
  simp only [step] at hk ⊢
  simp only [readerNames]
  omega

/-! ## Controls -/

namespace Controls

/-- Mutation: a reader keeps the epoch it was built with. After the writer's self-recovery its rounds name the fenced
epoch and are refused for good, while a reader of the shared progress is answered. -/
theorem a_reader_with_a_copied_epoch_is_refused_after_a_self_recovery :
    answered (run (init 3) [.fence, .hold]) 3 = false ∧
      answered (run (init 3) [.fence, .hold]) (readerNames (run (init 3) [.fence, .hold])) = true := by
  decide

/-- Mutation: the writer takes the epoch without publishing it to its progress; its readers then name the fenced epoch. -/
def holdUnpublished (s : Sys) : Sys := { s with w := s.cur }

theorem an_unpublished_hold_leaves_readers_on_the_fenced_epoch :
    answered (holdUnpublished (step (init 3) .fence)) (readerNames (holdUnpublished (step (init 3) .fence))) = false := by
  decide

/-- Mutation: the epoch is published before the fence commits; a round then names an epoch home does not hold yet. -/
def publishEarly (s : Sys) : Sys := { s with pe := s.cur + 1 }

theorem publishing_before_the_fence_names_an_epoch_home_does_not_hold :
    answered (publishEarly (init 3)) (readerNames (publishEarly (init 3))) = false ∧
      (publishEarly (init 3)).cur < readerNames (publishEarly (init 3)) := by
  decide

/-- Mutation: home answers a round without its epoch check; a round under the fenced epoch is then answered. -/
def answeredUnchecked (s : Sys) (named : Nat) : Bool := true

theorem an_unchecked_round_answers_under_a_fenced_epoch :
    answeredUnchecked (step (init 3) .fence) 3 = true ∧ answered (step (init 3) .fence) 3 = false := by
  decide

end Controls

end RTDB.Multi.ReaderEpoch
