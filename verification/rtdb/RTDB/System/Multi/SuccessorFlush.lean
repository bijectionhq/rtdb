import RTDB.System.Multi.FreshFlush
import RTDB.System.Multi.NativeSegment

set_option autoImplicit false

/-!
Successor flush and settlement at an arbitrary predecessor end, for flush groups of any files.

A successor opens on a segment continuing a sealed predecessor whose physical end is `n`.
Its boundary occupies `n+1` and leaves a pending boundary cut through `n`.
Taking the seat appends nothing else: it is a compare-and-swap of the head register
(`rust/crates/writer/src/pipeline/seat.rs`, `FirstRecord`).
Then `k` decisions follow at `n+2 … n+k+1`.
The writer cannot emit Own while the boundary is pending (`W.onFlush`, `begin_cut` resuming through `flush_start`).
A flush group is any list of files, possibly empty: a cut that froze no row publishes no table and still
publishes and covers its root (`complete_boundary` in `rust/crates/writer/src/pipeline/flush.rs`).
Settlement lands the boundary root with its `a` files, a publication at `n+k+a+2` and its coverage at `n+k+a+3`.
Only then does Own freeze the last decision, at `n+k+a+4` through `n+k+a+3`.
Its own `b` files, publication and coverage end at `n+k+a+b+6`.
Own needs a decision. Without one the settled writer has nothing to flush and appends no Own (`resting`).
Every position here is computed from the replayed fold, never fixed in advance.
This is replay metadata, conditional on authenticated root identities and file contents.
Which files a cut writes is not decided here (`Schedule.files`, `flush_cut`): only their number places a record.
-/

namespace RTDB.System.Multi.SuccessorFlush

open Schedule
open _root_.RTDB.Writer.RootLife (acceptsCoverage)

/-- Decisions ordered one after another, each at the next position. -/
def decided (rs : RS) : List Decision → RS
  | [] => rs
  | d :: ds => decided (absorb rs (.tx d)) ds

theorem decided_lsn (rs : RS) (ds : List Decision) :
    (decided rs ds).lsn = rs.lsn + ds.length := by
  induction ds generalizing rs with
  | nil => rfl
  | cons d ds ih =>
    have step := ih (rs := absorb rs (.tx d))
    have one : (absorb rs (.tx d)).lsn = rs.lsn + 1 := rfl
    change (decided (absorb rs (.tx d)) ds).lsn = rs.lsn + (ds.length + 1)
    omega

theorem decided_cut (rs : RS) (ds : List Decision) : (decided rs ds).cut = rs.cut := by
  induction ds generalizing rs with
  | nil => rfl
  | cons d ds ih => exact ih (rs := absorb rs (.tx d))

theorem decided_owed (rs : RS) (ds : List Decision) : (decided rs ds).owed = rs.owed := by
  induction ds generalizing rs with
  | nil => rfl
  | cons d ds ih => exact ih (rs := absorb rs (.tx d))

theorem decided_dirty (rs : RS) (ds : List Decision) (dirty : rs.dirty = true) :
    (decided rs ds).dirty = true := by
  induction ds generalizing rs with
  | nil => exact dirty
  | cons d ds ih => exact ih (rs := absorb rs (.tx d)) rfl

/-- One decision is enough to leave rows to flush. -/
theorem decided_wrote (rs : RS) {ds : List Decision} (some_ : ds ≠ []) :
    (decided rs ds).dirty = true := by
  cases ds with
  | nil => exact absurd rfl some_
  | cons d ds => exact decided_dirty (absorb rs (.tx d)) ds rfl

theorem decided_good {rs : RS} (good : Good rs) (ds : List Decision) : Good (decided rs ds) := by
  induction ds generalizing rs with
  | nil => exact good
  | cons d ds ih => exact ih (rs := absorb rs (.tx d)) (good_tx good d)

theorem decided_append (rs : RS) (xs ys : List Decision) :
    decided rs (xs ++ ys) = decided (decided rs xs) ys := by
  induction xs generalizing rs with
  | nil => rfl
  | cons x xs ih => exact ih (rs := absorb rs (.tx x))

theorem decided_replay {base rs : RS} {log : List Entry} (trace : replay verify base log = some rs)
    (seat : rs.owed = false) (ds : List Decision) :
    replay verify base (log ++ ds.map Entry.tx) = some (decided rs ds) := by
  induction ds generalizing rs log with
  | nil =>
    rw [List.map_nil, List.append_nil]
    exact trace
  | cons d ds ih =>
    have one := replay_snoc (e := .tx d) trace (verify_tx seat d)
    have rest := ih (rs := absorb rs (.tx d)) (log := log ++ [.tx d]) one seat
    have eq : log ++ (d :: ds).map Entry.tx = (log ++ [.tx d]) ++ ds.map Entry.tx := by simp
    rw [eq]
    exact rest

/-- The boundary and the decisions ordered before settlement. -/
def applied (rs : RS) (apps : List Decision) := decided (absorb rs .boundary) apps

theorem applied_lsn (rs : RS) (apps : List Decision) :
    (applied rs apps).lsn = rs.lsn + apps.length + 1 := by
  have step := decided_lsn (absorb rs .boundary) apps
  have one : (absorb rs .boundary).lsn = rs.lsn + 1 := rfl
  change (decided (absorb rs .boundary) apps).lsn = _
  omega

theorem applied_cut (rs : RS) (apps : List Decision) :
    (applied rs apps).cut = some ⟨rs.lsn, rs.stamp, true⟩ :=
  (decided_cut (absorb rs .boundary) apps).trans rfl

theorem applied_owed (rs : RS) (apps : List Decision) : (applied rs apps).owed = false :=
  (decided_owed (absorb rs .boundary) apps).trans rfl

theorem applied_dirty (rs : RS) {apps : List Decision} (wrote : apps ≠ []) :
    (applied rs apps).dirty = true :=
  decided_wrote (absorb rs .boundary) wrote

theorem applied_good {rs : RS} (apps : List Decision) (good : Good rs) : Good (applied rs apps) :=
  decided_good (good_boundary good) apps

theorem applied_replay (rs : RS) (apps : List Decision) :
    replay verify rs ([.boundary] ++ apps.map Entry.tx) = some (applied rs apps) :=
  decided_replay (rfl : replay verify rs [.boundary] = some (absorb rs .boundary)) rfl apps

/-! ## One flush group -/

/-- The fold after a group of files: each takes one position and changes nothing else. -/
def filed (rs : RS) (ts : List Table) : RS := { rs with lsn := rs.lsn + ts.length }

theorem filed_cons (rs : RS) (t : Table) (ts : List Table) :
    filed (absorb rs (.file t)) ts = filed rs (t :: ts) := by
  have len : rs.lsn + 1 + ts.length = rs.lsn + (ts.length + 1) := by omega
  exact congrArg (fun n : Nat => ({ rs with lsn := n } : RS)) len

theorem filed_good {rs : RS} (good : Good rs) (ts : List Table) : Good (filed rs ts) := by
  induction ts generalizing rs with
  | nil => exact good
  | cons t ts ih =>
    rw [← filed_cons]
    exact ih (rs := absorb rs (.file t)) (good_control good (.inr (.inr ⟨t, rfl⟩)))

theorem filed_replay {base rs : RS} {log : List Entry} (trace : replay verify base log = some rs)
    (seat : rs.owed = false) (ts : List Table) :
    replay verify base (log ++ ts.map Entry.file) = some (filed rs ts) := by
  induction ts generalizing rs log with
  | nil =>
    rw [List.map_nil, List.append_nil]
    exact trace
  | cons t ts ih =>
    have one := replay_snoc (e := .file t) trace (by simp [verify, verifyWith, seat])
    have rest := ih (rs := absorb rs (.file t)) (log := log ++ [.file t]) one seat
    have eq : log ++ (t :: ts).map Entry.file = (log ++ [.file t]) ++ ts.map Entry.file := by simp
    rw [eq, ← filed_cons]
    exact rest

/-- The records that land a pending cut: its files, the publication and its cover. -/
def landing (rs : RS) (c : Cut) (ts : List Table) : List Entry :=
  ts.map Entry.file ++ [.publish ((filed rs ts).fresh c), .beacon]

/-- The fold after `landing`. -/
def landed (rs : RS) (c : Cut) (ts : List Table) :=
  absorb (absorb (filed rs ts) (.publish ((filed rs ts).fresh c))) .beacon

/-- Publish the predecessor boundary even though later records have arrived.
Only the next snapshot can contain the decisions. -/
def released (rs : RS) (apps : List Decision) (a : List Table) :=
  landed (applied rs apps) ⟨rs.lsn, rs.stamp, true⟩ a

theorem released_lsn (rs : RS) (apps : List Decision) (a : List Table) :
    (released rs apps a).lsn = rs.lsn + apps.length + a.length + 3 := by
  have step := applied_lsn rs apps
  change (applied rs apps).lsn + a.length + 1 + 1 = _
  omega

/-- The settled successor schedule: boundary, decisions, settlement of the boundary, Own and its landing. -/
def schedule (rs : RS) (apps : List Decision) (a b : List Table) : List Entry :=
  let r := released rs apps a
  [.boundary] ++ apps.map Entry.tx ++
    landing (applied rs apps) ⟨rs.lsn, rs.stamp, true⟩ a ++
    [.cut] ++ landing (absorb r .cut) ⟨r.lsn, r.stamp, false⟩ b

private theorem land {base rs : RS} {log : List Entry} {c : Cut}
    (trace : replay verify base log = some rs) (good : Good rs)
    (openSeat : rs.owed = false) (pending : rs.cut = some c) (ts : List Table) (digest : Nat) :
    replay verify base (log ++ landing rs c ts) = some (landed rs c ts) ∧
    Good (landed rs c ts) ∧ (landed rs c ts).cut = none ∧
    acceptsCoverage ⟨c.through, digest⟩ (rs.lsn + ts.length + 1) (rs.lsn + ts.length + 2)
      ⟨c.through, digest⟩ (rs.lsn + ts.length + 1) = true := by
  let r := filed rs ts
  have g : Good r := filed_good good ts
  have clear : r.owed = false := openSeat
  have cut : r.cut = some c := pending
  have ok := verify_named g cut clear Named.fresh
  have hit := pending_named g cut Named.fresh
  have accepted : r.accepts (r.fresh c) = true := by
    change (!r.owed && r.accepts (r.fresh c)) = true at ok
    rw [clear] at ok
    exact ok
  have pub := replay_snoc (e := .publish (r.fresh c)) (filed_replay trace openSeat ts) ok
  have done := replay_snoc (e := .beacon) pub (by
    change (!r.owed) = true
    rw [clear] <;> rfl)
  have last := good_publish g cut hit rfl
  refine ⟨?_, good_control (e := .beacon) last (.inr (.inl rfl)), absorb_publish_cut hit, ?_⟩
  · simp only [List.append_assoc] at done
    exact done
  · exact (coverage_after_publish accepted digest (r.lsn + 2)
      ⟨c.through, digest⟩ (r.lsn + 1)).mpr ⟨rfl, rfl, Nat.lt_succ_self _⟩

/-- Settlement of a successor opened at the predecessor end `n = w.rs.lsn` with `k = apps.length` decisions,
`a` files in the boundary's group and `b` in Own's.
The boundary root through `n` is published at `n+k+a+2` and covered at `n+k+a+3`.
Own is the next record and targets the settled head `n+k+a+3`.
Its root is published at `n+k+a+b+5` and covered at `n+k+a+b+6`.
The schedule costs exactly `k+a+b+6` records. -/
structure Settlement (w : W) (apps : List Decision) (a b : List Table) (prior next : Nat) : Prop where
  refused : W.onFlush fixed { w with rs := applied w.rs apps } = { w with rs := applied w.rs apps }
  boundary : acceptsCoverage ⟨w.rs.lsn, prior⟩ (w.rs.lsn + apps.length + a.length + 2)
    (w.rs.lsn + apps.length + a.length + 3) ⟨w.rs.lsn, prior⟩
    (w.rs.lsn + apps.length + a.length + 2) = true
  ready : let r := released w.rs apps a
          r.lsn = w.rs.lsn + apps.length + a.length + 3 ∧ r.cut = none ∧ r.dirty = true ∧
            (w.phase = .serving → W.onFlush fixed { w with rs := r } =
              W.emit { w with rs := r } .cut)
  own : acceptsCoverage ⟨w.rs.lsn + apps.length + a.length + 3, next⟩
    (w.rs.lsn + apps.length + a.length + b.length + 5)
    (w.rs.lsn + apps.length + a.length + b.length + 6)
    ⟨w.rs.lsn + apps.length + a.length + 3, next⟩
    (w.rs.lsn + apps.length + a.length + b.length + 5) = true
  replayed : ∃ final, replay verify w.rs (schedule w.rs apps a b) = some final ∧
    Good final ∧ final.lsn = w.rs.lsn + apps.length + a.length + b.length + 6 ∧ final.cut = none ∧
    final.stored.map Root.through = some (w.rs.lsn + apps.length + a.length + 3)
  budget : (schedule w.rs apps a b).length = apps.length + a.length + b.length + 6

theorem settle (w : W) {apps : List Decision} (a b : List Table) (prior next : Nat)
    (good : Good w.rs) (wrote : apps ≠ []) : Settlement w apps a b prior next := by
  let c : Cut := ⟨w.rs.lsn, w.rs.stamp, true⟩
  have headA := applied_lsn w.rs apps
  obtain ⟨path, basis, free, cover⟩ :=
    land (c := c) (applied_replay w.rs apps) (applied_good apps good)
      (applied_owed w.rs apps) (applied_cut w.rs apps) a prior
  have published : (applied w.rs apps).lsn + a.length + 1 =
      w.rs.lsn + apps.length + a.length + 2 := by omega
  have covering : (applied w.rs apps).lsn + a.length + 2 =
      w.rs.lsn + apps.length + a.length + 3 := by omega
  rw [published, covering] at cover
  have tip : (released w.rs apps a).lsn = w.rs.lsn + apps.length + a.length + 3 :=
    released_lsn w.rs apps a
  have vacant : (released w.rs apps a).cut = none := free
  have fresh : (released w.rs apps a).dirty = true := applied_dirty w.rs wrote
  have own := replay_snoc (e := .cut) path (verify_cut (applied_owed w.rs apps))
  let target : Cut := ⟨(released w.rs apps a).lsn, (released w.rs apps a).stamp, false⟩
  obtain ⟨done, final, clear, covered⟩ :=
    land (c := target) own (good_cut basis fresh) (applied_owed w.rs apps) rfl b next
  change acceptsCoverage ⟨(released w.rs apps a).lsn, next⟩
    ((released w.rs apps a).lsn + 1 + b.length + 1) ((released w.rs apps a).lsn + 1 + b.length + 2)
    ⟨(released w.rs apps a).lsn, next⟩ ((released w.rs apps a).lsn + 1 + b.length + 1) = true
    at covered
  have published' : (released w.rs apps a).lsn + 1 + b.length + 1 =
      w.rs.lsn + apps.length + a.length + b.length + 5 := by omega
  have covering' : (released w.rs apps a).lsn + 1 + b.length + 2 =
      w.rs.lsn + apps.length + a.length + b.length + 6 := by omega
  rw [published', covering', tip] at covered
  refine ⟨?_, cover, ⟨tip, vacant, fresh, ?_⟩, covered, ⟨_, done, final, ?_, clear, ?_⟩, ?_⟩
  · simp [W.onFlush, applied_cut]
  · intro serving
    unfold W.onFlush
    exact ite_eq_left (show canAppend fixed { w with rs := released w.rs apps a } ∧
        (released w.rs apps a).cut = none ∧ (released w.rs apps a).dirty = true from
      ⟨⟨serving, Or.inl (applied_owed w.rs apps)⟩, vacant, fresh⟩)
  · show (released w.rs apps a).lsn + 1 + b.length + 1 + 1 =
      w.rs.lsn + apps.length + a.length + b.length + 6
    omega
  · show some (released w.rs apps a).lsn = some (w.rs.lsn + apps.length + a.length + 3)
    rw [tip]
  · simp only [schedule, landing, List.length_append, List.length_map, List.length_cons,
      List.length_nil] <;> omega

/-- A successor that settles before any decision.
Its boundary root is published at `n+a+2` and covered at `n+a+3`, and then the flush handler appends
nothing: the settled head has no row to freeze, so there is no Own.
This is why `settle` needs a decision. -/
theorem resting (w : W) (a : List Table) (prior : Nat) (good : Good w.rs) :
    replay verify w.rs ([.boundary] ++ landing (absorb w.rs .boundary) ⟨w.rs.lsn, w.rs.stamp, true⟩ a) =
      some (released w.rs [] a) ∧
    Good (released w.rs [] a) ∧ (released w.rs [] a).lsn = w.rs.lsn + a.length + 3 ∧
    (released w.rs [] a).cut = none ∧
    (released w.rs [] a).stored.map Root.through = some w.rs.lsn ∧
    acceptsCoverage ⟨w.rs.lsn, prior⟩ (w.rs.lsn + a.length + 2) (w.rs.lsn + a.length + 3)
      ⟨w.rs.lsn, prior⟩ (w.rs.lsn + a.length + 2) = true ∧
    W.onFlush fixed { w with rs := released w.rs [] a } = { w with rs := released w.rs [] a } := by
  obtain ⟨path, basis, free, cover⟩ :=
    land (c := ⟨w.rs.lsn, w.rs.stamp, true⟩) (applied_replay w.rs []) (applied_good [] good)
      (applied_owed w.rs []) (applied_cut w.rs []) a prior
  have published : (applied w.rs []).lsn + a.length + 1 = w.rs.lsn + a.length + 2 := by
    show w.rs.lsn + 1 + a.length + 1 = _
    omega
  have covering : (applied w.rs []).lsn + a.length + 2 = w.rs.lsn + a.length + 3 := by
    show w.rs.lsn + 1 + a.length + 2 = _
    omega
  rw [published, covering] at cover
  have clean : (released w.rs [] a).dirty = false := rfl
  refine ⟨path, basis, ?_, free, rfl, cover, ?_⟩
  · show w.rs.lsn + 1 + a.length + 1 + 1 = _
    omega
  · unfold W.onFlush
    refine ite_eq_right fun ready => ?_
    have dirty : (released w.rs [] a).dirty = true := ready.2.2
    rw [clean] at dirty
    exact Bool.false_ne_true dirty

/-- Replay admission alone would accept an immediate Own after the decisions.
That Own would replace the pending boundary cut through the predecessor end with a cut through `n+k+1`,
so the boundary root would never be published. The writer refuses it (`Settlement.refused`). -/
theorem skipped (rs : RS) (apps : List Decision) :
    verify (applied rs apps) .cut = true ∧
    (absorb (applied rs apps) .cut).cut =
      some (Cut.mk (rs.lsn + apps.length + 1) (applied rs apps).stamp false) ∧
    (absorb (applied rs apps) .cut).cut ≠ some ⟨rs.lsn, rs.stamp, true⟩ := by
  refine ⟨verify_cut (applied_owed rs apps), ?_, fun same => ?_⟩
  · show some (Cut.mk (applied rs apps).lsn (applied rs apps).stamp false) =
      some (Cut.mk (rs.lsn + apps.length + 1) (applied rs apps).stamp false)
    rw [applied_lsn]
  · have flag : (absorb (applied rs apps) .cut).cut.map Cut.boundary = some false := rfl
    rw [same] at flag
    simp at flag

/-- At the held seat after the decisions, the flush handler resumes the pending boundary.
The reservation window names the next physical record and no Own is appended there. -/
theorem immediate {epoch ack : Nat} (r : RootPublication.Reservation epoch ack) (before : RS)
    (apps : List Decision) (atHead : r.writer.rs = applied before apps) :
    r.writer.rs.cut = some ⟨before.lsn, before.stamp, true⟩ ∧
    (apps ≠ [] → r.writer.rs.dirty = true) ∧
    r.writer.rs.lsn = before.lsn + apps.length + 1 ∧ r.window.position = ack + 1 ∧
    advance r.writer .cut = r.writer ∧ ¬ Appends r.writer .cut := by
  have pending : r.writer.rs.cut = some ⟨before.lsn, before.stamp, true⟩ := by
    rw [atHead]
    exact applied_cut before apps
  have dirty : apps ≠ [] → r.writer.rs.dirty = true := by
    intro wrote
    rw [atHead]
    exact applied_dirty before wrote
  have lsn : r.writer.rs.lsn = before.lsn + apps.length + 1 := by
    rw [atHead]
    exact applied_lsn before apps
  exact ⟨pending, dirty, lsn, r.next, FreshFlush.resume r _ pending⟩

/-- Ledger indices of the settled successor whose last decision is timed.
The Own root covers the settled head `n+k+a+3`, while the newest timed decision it freezes stays at `n+k+1`.
Under a stream basis these are the publication frontier and the grant, and they differ by `a+2`. -/
theorem frontier (rs : RS) (pre : List Decision) (kind : Timed) (at_ : Nat) (a : List Table)
    (basis : StreamBasis)
    (room : rs.lsn + pre.length + a.length + 4 + basis.offset ≤ 18446744073709551615) :
    (released rs (pre ++ [.at kind at_]) a).lsn = rs.lsn + pre.length + a.length + 4 ∧
    (released rs (pre ++ [.at kind at_]) a).stamp.row = rs.lsn + pre.length + 2 ∧
    (released rs (pre ++ [.at kind at_]) a).stamp.time = at_ ∧
    basis.version (released rs (pre ++ [.at kind at_]) a).lsn =
      some (rs.lsn + pre.length + a.length + 4 + basis.offset) ∧
    basis.version (released rs (pre ++ [.at kind at_]) a).stamp.row =
      some (rs.lsn + pre.length + 2 + basis.offset) ∧
    basis.version (released rs (pre ++ [.at kind at_]) a).lsn ≠
      basis.version (released rs (pre ++ [.at kind at_]) a).stamp.row := by
  have len : (pre ++ [Decision.at kind at_]).length = pre.length + 1 := by simp
  have head : (released rs (pre ++ [.at kind at_]) a).lsn =
      rs.lsn + pre.length + a.length + 4 := by
    have step := released_lsn rs (pre ++ [.at kind at_]) a
    omega
  have split : (decided (absorb rs .boundary) (pre ++ [.at kind at_])).stamp =
      (decided (decided (absorb rs .boundary) pre) [.at kind at_]).stamp :=
    congrArg RS.stamp (decided_append (absorb rs .boundary) pre [.at kind at_])
  have last : (decided (decided (absorb rs .boundary) pre) [.at kind at_]).stamp =
      ⟨(decided (absorb rs .boundary) pre).stamp.count + 1,
        (decided (absorb rs .boundary) pre).lsn + 1, at_⟩ := rfl
  have frozen : (released rs (pre ++ [.at kind at_]) a).stamp =
      ⟨(decided (absorb rs .boundary) pre).stamp.count + 1,
        (decided (absorb rs .boundary) pre).lsn + 1, at_⟩ := split.trans last
  have size := decided_lsn (absorb rs .boundary) pre
  have one : (absorb rs .boundary).lsn = rs.lsn + 1 := rfl
  have row : (released rs (pre ++ [.at kind at_]) a).stamp.row = rs.lsn + pre.length + 2 := by
    rw [frozen]
    show (decided (absorb rs .boundary) pre).lsn + 1 = _
    omega
  have low : rs.lsn + pre.length + 2 + basis.offset ≤ 18446744073709551615 := by omega
  have hi : basis.version (released rs (pre ++ [.at kind at_]) a).lsn =
      some (rs.lsn + pre.length + a.length + 4 + basis.offset) := by
    rw [head]
    unfold StreamBasis.version
    rw [ite_eq_left room]
  have lo : basis.version (released rs (pre ++ [.at kind at_]) a).stamp.row =
      some (rs.lsn + pre.length + 2 + basis.offset) := by
    rw [row]
    unfold StreamBasis.version
    rw [ite_eq_left low]
  refine ⟨head, row, by rw [frozen], hi, lo, fun same => ?_⟩
  have eq := Option.some.inj (hi.symm.trans (same.trans lo))
  omega

/-- The native successor flush at the predecessor end `n` selected by cut sampling. -/
structure Flush (w : W) (apps : List Decision) (a b : List Table) (n prior next : Nat) : Prop where
  head : w.rs.lsn = n
  opened : (absorb w.rs .boundary).lsn = n + 1
  pending : (applied w.rs apps).lsn = n + apps.length + 1 ∧
    (applied w.rs apps).cut = some ⟨n, w.rs.stamp, true⟩
  settlement : Settlement w apps a b prior next

variable {V : Type} {s : NativeSegment.Keeper V} {S T epoch time n : Nat}
  {g : _root_.Logkeeper.Ideal.Genesis Nat Nat} {votes : Nat → Bool}
  {e : NativeControl.Encoding V} {rows : List (NativeControl.Slot V)}

/-- Replay the native cut selection on the opened predecessor itself.
The writer fold must sit at the sampled physical end, the same end `select` returns.
Then the boundary is the keeper's `n+1`, the immediate Own is refused and settlement follows. -/
theorem native (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (w : W) {apps : List Decision} (a b : List Table) (prior next : Nat)
    (good : Good w.rs) (wrote : apps ≠ []) (atEnd : w.rs.lsn = rows.length) :
    Flush w apps a b n prior next ∧
    (NativeSegment.after e rows s T n votes).wlen T = n + 1 ∧
    (∀ live, NativeSegment.select e rows s S T live =
      some (⟨n, FrozenPredecessor.completed live⟩, NativeSegment.row e rows n)) := by
  have head : w.rs.lsn = n := atEnd.trans h.length
  have lsn : (applied w.rs apps).lsn = n + apps.length + 1 := by
    rw [applied_lsn, head]
  have cut : (applied w.rs apps).cut = some ⟨n, w.rs.stamp, true⟩ := by
    rw [applied_cut, head]
  exact ⟨⟨head, congrArg (· + 1) head, ⟨lsn, cut⟩, settle w a b prior next good wrote⟩,
    h.ready.tip, h.selection⟩

end RTDB.System.Multi.SuccessorFlush
