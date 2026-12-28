import RTDB.System.Multi.RepairedReentry
import RTDB.Log.Contract
import Logkeeper.Ideal.RepeatedFence
import Logkeeper.Ideal.WalRestart
import RTDB.System.Multi.PublicationReentry
import RTDB.System.Multi.InterruptedDurability
import RTDB.System.Multi.PhysicalRetirement

set_option autoImplicit false

namespace RTDB.System.Multi.InterruptedPrefixes

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Log.RootStore (Object RootDisk RootPolicy Transfer)

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 500000

variable {W R X D : Type} {H : ChainHash D R} {d0 : D}
  {s t : Sys Nat W R X} {S E q T : Nat}

/-- Logical evidence surviving an interruption. This says nothing about
the availability of a live key, physical bytes or a reply channel. -/
structure Cut (s t : Sys Nat W R X) : Prop where
  fact : ∀ f ∈ s.facts, f ∈ t.facts
  committed : ∀ i p, Committed s i p → Committed t i p
  written : ∀ i g, s.gen i = some g → ∀ p, p ≤ s.wlen i → t.log i p = s.log i p

theorem preserve (inj : ChainInjective H) (reach : Reachable H d0 s)
    (run : Steps H d0 s t) : Cut s t :=
  ⟨fun _ h => run.keeps_fact h,
   fun _ _ h => run.keeps_commit inj reach h,
   fun _ _ gen _ le => (run.keeps_written gen le).1⟩

/-- After collection, even a failed CAS leaves the old writer bounded.
Neither the orphan marker nor the live key decides whether to reissue.
Read the installation before treating the candidate as uninstalled. -/
theorem election (inj : ChainInjective H) (h : RepeatedFence.Input H d0 s S q E)
    (capacity : Nat) (writer : W) (key : X)
    (fresh : s.gen T = none) (absent : s.keys T = .absent) (draw : key ∉ s.drawn) :
    ∃ a b, Steps H d0 s a ∧ Steps H d0 s b ∧ Cut s a ∧ Cut s b ∧
      a.orphan T = b.orphan T ∧ a.keys T = b.keys T ∧ a.resp = b.resp ∧
      a.installed T = none ∧ b.installed T ≠ none ∧
      ∀ u, (Steps H d0 a u ∨ Steps H d0 b u) → ∀ p, Committed u S p → p ≤ E := by
  have col := RepeatedFence.collect h
  obtain ⟨cert, copies⟩ := RepeatedFence.guards inj h
  obtain ⟨prep, install, a, b, failed, lost, oa, ob, ka, kb, replies, _, _, no, yes⟩ :=
    Successor.ambiguous capacity writer key inj (col.reachable h.reached)
      h.hot cert copies (T := T) fresh absent draw
  have left := prep.tail failed
  have right := (prep.tail install).tail lost
  refine ⟨a, b, col.trans left, col.trans right, preserve inj h.reached (col.trans left),
    preserve inj h.reached (col.trans right), oa.trans ob.symm, ka.trans kb.symm,
    replies, no, ?_, ?_⟩
  · rw [yes]
    simp
  · intro u later p held
    exact RepeatedFence.excluded inj h
      (later.elim (fun l => left.trans l) (fun r => right.trans r)) held

open HistoryA

/-- One acceptance separates two indistinguishable writer journals.
The first row of the pair already has quorum at the earlier cut.
The later cut needs no writer step to protect the second row. -/
def PacketCuts (row : Nat → R) : Prop :=
  let a := native row 14
  let b := native row 15
  Reachable HistoryA.hash [] a ∧ Step HistoryA.hash [] a b ∧
    a.facts = b.facts ∧ a.wcommit 1 = b.wcommit 1 ∧ fact3 ∉ b.facts ∧
    Committed a 1 2 ∧ ¬ Committed a 1 3 ∧ Committed b 1 3 ∧
    ∀ u, Steps HistoryA.hash [] b u →
      Committed u 1 2 ∧ Committed u 1 3 ∧ u.log 1 2 = row 2 ∧ u.log 1 3 = row 3

theorem transfer (row : Nat → R) : PacketCuts row := by
  let a := native row 14
  let b := native row 15
  have reached := ((nativeLine row).prefixAt 14).rooted.syncTrace.reachable
  have edge := (native_step row (show 14 < 33 by decide)).step
  have two : Committed a 1 2 := by
    refine ⟨genesis, rfl, votes, by unfold Quorum; decide, ?_⟩
    intro k _ hk
    unfold votes at hk
    rcases of_decide_eq_true hk with rfl | rfl
    · exact (by decide : 2 ≤ 3)
    · exact Nat.le_refl 2
  have three : Committed b 1 3 := by
    refine ⟨genesis, rfl, votes, by unfold Quorum; decide, ?_⟩
    intro k _ hk
    unfold votes at hk
    rcases of_decide_eq_true hk with rfl | rfl <;> exact Nat.le_refl 3
  refine ⟨reached, edge, rfl, rfl, native_before_three row, two, ?_, three, ?_⟩
  · rintro ⟨g, gen, A, majority, admitted⟩
    change some genesis = some g at gen
    have same := Option.some.inj gen
    subst g
    obtain ⟨k, hk, yes, other⟩ := quorum_intersect majority
      (show Quorum genesis.members survivors by unfold Quorum; decide)
    have bound := admitted k hk yes
    unfold survivors at other
    rcases of_decide_eq_true other with rfl | rfl
    · exact (by decide : ¬ 3 ≤ 2) bound
    · exact (by decide : ¬ 3 ≤ 0) bound
  · intro u run
    have past := preserve inj reached ((Steps.tail .refl edge).trans run)
    have kept := preserve inj (reached.step edge) run
    exact ⟨past.committed 1 2 two, kept.committed 1 3 three,
      kept.written 1 genesis rfl 2 (by decide : 2 ≤ 3),
      kept.written 1 genesis rfl 3 (Nat.le_refl 3)⟩

/-- No classifier of the surviving writer journal and cursor can
decide commitment, even restricted to adjacent cuts of this packet. -/
theorem journal_insufficient (row : Nat → R) :
    ¬ ∃ classify : List (Fact Nat) → Nat → Prop,
      ∀ n, 14 ≤ n → n ≤ 15 →
        (classify (native row n).facts ((native row n).wcommit 1) ↔
          Committed (native row n) 1 3) := by
  rintro ⟨classify, correct⟩
  obtain ⟨_, _, facts, cursor, _, _, missing, present, _⟩ := transfer row
  have earlier := correct 14 (by decide) (by decide)
  rw [facts, cursor] at earlier
  exact missing (earlier.mp ((correct 15 (by decide) (by decide)).mpr present))

/-- After an applied promotion with a lost response, even changing
the edit or epoch cannot make the cached tag usable again. -/
theorem publication (x : PublishedSuccessor.Input R) (decoded : PublishedSuccessor.Decoded x) :
    let prior := RegisterObservation.stagedBook x
    let edit := RegisterObservation.promote x.written.catalog
    let current := (NativePublication.cas prior prior.tag 2 edit).2
    (prior.value.roots 11).winner = none ∧
      (current.value.roots 11).winner = some x.written.catalog ∧
      ∀ epoch op, NativePublication.cas current prior.tag epoch op = (.conflict, current) := by
  have consumed (prior current : NativePublication.Tagged (List R))
      (old : prior.tag = 3) (next : current.tag = 4) :
      ∀ epoch op, NativePublication.cas current prior.tag epoch op = (.conflict, current) := by
    intro epoch op
    apply NativePublication.conflict
    rw [old, next]
    decide
  obtain ⟨old, empty, _, next, _, _, _, _, won⟩ := InterruptedDurability.register x decoded
  exact ⟨empty, won, consumed _ _ old next⟩

open SuccessorRun PhysicalRetirement
open Reclaim.Replacement (Handoff)

/-- Follow the same unreported cover through the writer observation,
trim and key erasure. Even a restart before the final drop retains the
logical cover. The predecessor is already unreadable at that cut. -/
theorem retirement [DecidableEq R] (x : PublishedSuccessor.Input R)
    (decoded : PublishedSuccessor.Decoded x) {db : Core.Incarnation}
    {disk : RootDisk Nat (List R) (RecoveredImage.Header (List R))}
    {policy : RootPolicy Nat (List R)} {noRoot : List R}
    (permission : Handoff ⟨db, 11⟩ 0 11 15)
    (received : Transfer disk policy x.digest noRoot x.candidate x.object) :
    let done := through15 x.row x.first x.data x.suffix
    let erased := eraseSegment (trimmed x) 1
    ∃ before, Reachable HistoryA.hash [] before ∧ Committed before 2 15 ∧
      ¬ Acked before 2 15 ∧ Step HistoryA.hash [] before done ∧
      Step HistoryA.hash [] done (trimmed x) ∧ Step HistoryA.hash [] (trimmed x) erased ∧
      erased.dropped 1 = false ∧ (∀ p, ¬ SegmentOpenable erased 1 p) ∧
      Step HistoryA.hash [] erased (survivor x) ∧
      ∀ u, Steps HistoryA.hash [] erased u → Committed u 2 15 ∧ Acked u 2 15 := by
  intro done erased
  obtain ⟨w, v, before, write, first, second, held, silent, ack, _, seen, _⟩ :=
    InterruptedDurability.coverage x decoded
  have start := (control_prefix x.row x.first x.data x.suffix 14 (by decide)).reachable
    (SuccessorRun.reachable x.row x.first x.data)
  have reach := ((start.step write).step first).step second
  obtain ⟨trim, erase, drop, closed, _⟩ := ordered x permission received (by decide : 6 ≤ 11)
  refine ⟨before, reach, held, silent, ack, trim, erase, (material x).1, closed, drop, ?_⟩
  intro u run
  have later := ((Steps.tail .refl trim).tail erase).trans run
  obtain ⟨time, f, hf, src, seg, pos, stamp⟩ := seen
  exact ⟨(preserve inj reach ((Steps.tail .refl ack).trans later)).committed 2 15 held,
    time, f, (preserve inj (reach.step ack) later).fact f hf, src, seg, pos, stamp⟩

open _root_.Logkeeper.Ideal.WalRestart (reopened)

/-- Erase the visible note on the second voter at either side of the
last acceptance. Even after restart the same journal hides different
commitments. This is a keeper restart, not an arbitrary disk loss. -/
theorem restarted (row : Nat → R) :
    let a := native row 14
    let b := native row 15
    let left := reopened a 2 1 0
    let right := reopened b 2 1 0
    Step HistoryA.hash [] a left ∧ Step HistoryA.hash [] b right ∧
      Reachable HistoryA.hash [] left ∧ Reachable HistoryA.hash [] right ∧
      left.facts = right.facts ∧ left.wcommit 1 = right.wcommit 1 ∧
      left.cseen 2 1 = right.cseen 2 1 ∧ fact3 ∉ right.facts ∧
      ¬ Committed left 1 3 ∧ Committed right 1 3 := by
  intro a b left right
  obtain ⟨reach, edge, facts, cursor, absent, _, no, _, keep⟩ := transfer row
  have l : Step HistoryA.hash [] a left := .restart a 2 1 0 (Nat.zero_le _)
  have r : Step HistoryA.hash [] b right := .restart b 2 1 0 (Nat.zero_le _)
  exact ⟨l, r, reach.step l, (reach.step edge).step r, facts, cursor, rfl, absent,
    no, (keep right (.tail .refl r)).2.1⟩

/-- The voter holding 22 has only seen 21 counted. The writer has
counted 22. Neither observation is a page delivery. -/
theorem ordinaryViews (row : Nat → R) (boundary b : R) (suffix : Nat → R) :
    let start := controlState row boundary b suffix 18
    let done := controlState row boundary b suffix 22
    Acked done 2 22 ∧ Committed done 2 22 ∧ done.wcommit 2 = 22 ∧
      done.Present 1 2 ∧ done.acc 1 2 = 22 ∧ done.cseen 1 2 = 21 ∧
      ∀ u, Steps HistoryA.hash [] done u → u.lost 2 = none →
        Agree (history u) (history start) 18 ∧
        ∀ p, 18 < p → p ≤ 22 → history u p = suffix p := by
  intro start done
  let prev := controlState row boundary b suffix 21
  have first := readyAt row boundary b suffix 18 (by decide)
  have last := readyAt row boundary b suffix 21 (by decide)
  have path : Steps HistoryA.hash [] start prev :=
    first.steps HistoryA.hash [] suffix 3 (by decide)
  have startReach := PublicationReentry.reachable18 row boundary b suffix
  have reach := path.reachable startReach
  obtain ⟨_, ack, held, cursor, present, height, seen, _, keep⟩ :=
    last.reportedPrefix HistoryA.inj reach (suffix 22) (by decide : 22 ≤ 64)
  refine ⟨ack, held, cursor, present, height, seen.trans rfl, ?_⟩
  intro u later unlost
  obtain ⟨same, tip⟩ := keep u later unlost
  have prevHot : history prev = prev.log 2 := by unfold history; rw [show prev.head = .hot 2 from last.hot]
  have startHot : history start = start.log 2 := by unfold history; rw [show start.head = .hot 2 from first.hot]
  constructor
  · intro p pos le
    have old : history u p = history prev p := same p pos (by omega)
    rw [old, prevHot, startHot]
    exact (preserve HistoryA.inj startReach path).written 2 liveGen first.gen p
      (Nat.le_trans le (Nat.le_of_eq first.tip.symm))
  · intro p lo hi
    by_cases endSlot : p = 22
    · subst p
      exact tip
    · have old : history u p = history prev p := same p (by omega) (by omega)
      rw [old, prevHot]
      exact first.runRows suffix 3 p lo (by omega)

open RecoveredImage in
private theorem scanOrder {V A : Type} {states : Nat → Sys Nat Nat R Nat} {key : Nat → Nat}
    {line : Log.Logkeeper.Timeline HistoryA.hash [] key states}
    {src : Source R V A} {xs ys : List (Chunk V A)} {i j n k : Nat}
    (scan : Suffix line src i n xs j k ys) : i ≤ j := by
  induction scan with
  | start => exact Nat.le_refl _
  | next _ page ih =>
    cases page with
    | checked _ later _ _ _ => exact Nat.le_trans ih later

open RecoveredImage RTDB.Core.Resolve in
/-- The same checked continuation determines both the physically
positioned control bytes and the retained directory head. A voter note
or a writer fact cannot replace either decoder or the historical run. -/
theorem ordinaryRead (row : Nat → R) (boundary b : R) (suffix : Nat → R)
    {V A : Type} {states : Nat → Sys Nat Nat R Nat} {key : Nat → Nat}
    {line : Log.Logkeeper.Timeline HistoryA.hash [] key states}
    {src : Source R V A} {xs ys : List (Chunk V A)} {i j t seg : Nat}
    (basis : src.basis = HistoryA.basis)
    (prior : Run line src i 18 xs) (scan : Suffix line src i 18 xs j 22 ys)
    (controls : ∀ item ∈ ys.flatten, ∃ v c, item = .control v c)
    (later : Steps HistoryA.hash [] (controlState row boundary b suffix 22) (states t))
    (hot : (states t).head = .hot seg) (right : j ≤ t) :
    src.basis.version 22 = some 62 ∧ ys.flatten.length = 4 ∧
      Agree (history (states t)) (history (controlState row boundary b suffix 18)) 18 ∧
      (∃ frames, ([(suffix 19, 19), (suffix 20, 20), (suffix 21, 21), (suffix 22, 22)]).mapM
        (openSlot src.basis src.openFrame) = some frames ∧
        frames.mapM (src.codec.read src.basis) = some ys.flatten) ∧
      (directory (Retained.project (events (xs ++ ys)))).resumeState.lastTx =
        (directory (Retained.project (events xs))).resumeState.lastTx := by
  have full := scan.run prior
  have count := full.slot_count
  rw [List.flatten_append, List.length_append, prior.slot_count] at count
  have unlost : (states t).lost 2 = none := by
    cases loss : (states t).lost 2 with
    | none => rfl
    | some l =>
      have done := ((reachable_inv HistoryA.inj (line.prefixAt t).rooted.syncTrace.reachable).lost_ok 2 l loss).1
      rw [hot] at done
      contradiction
  obtain ⟨_, _, _, _, _, _, keep⟩ := ordinaryViews row boundary b suffix
  obtain ⟨same, rows⟩ := keep _ later unlost
  refine ⟨by simpa only [basis] using (show HistoryA.basis.version 22 = some 62 from rfl),
    by omega, same, ?_, ?_⟩
  · obtain ⟨frames, extra, opened, decoded, split⟩ :=
      prior.extension full HistoryA.inj hot (Nat.le_trans (scanOrder scan) right) right (by decide)
    rw [List.flatten_append] at split
    have eq : ys.flatten = extra := List.append_cancel_left split
    have slots : historySlots (states t) 18 22 =
        [(suffix 19, 19), (suffix 20, 20), (suffix 21, 21), (suffix 22, 22)] := by
      change [(history (states t) 19, 19), (history (states t) 20, 20),
        (history (states t) 21, 21), (history (states t) 22, 22)] = _
      rw [rows 19 (by decide) (by decide), rows 20 (by decide) (by decide),
        rows 21 (by decide) (by decide), rows 22 (by decide) (by decide)]
    rw [slots] at opened
    exact ⟨frames, opened, by rw [eq]; exact decoded⟩
  · rw [directory_head full.journal.serialized, directory_head prior.journal.serialized]
    have split : events (xs ++ ys) = events xs ++ events ys := by
      simp [events, List.flatten_append]
    rw [split, Retained.project, List.foldl_append]
    exact controls_lastTx (Retained.project (events xs)) ys.flatten controls

/-- At the ordinary rewrite slot, branch from exactly the same quorum.
Only the report branch reaches the supplied publication trace by these
edges. No checkpoint, trim or receipt is inferred on the restart branch. -/
theorem ordinary (row : Nat → R) (boundary b : R) (suffix : Nat → R) :
    let start := controlState row boundary b suffix 17
    let reported := controlState row boundary b suffix 18
    ∃ silent, Steps HistoryA.hash [] start silent ∧ Committed silent 2 18 ∧
      ¬ Acked silent 2 18 ∧ Step HistoryA.hash [] silent reported ∧
      Steps HistoryA.hash [] reported (controlState row boundary b suffix 22) ∧
      Step HistoryA.hash [] silent (reopened silent 1 2 0) ∧
      ¬ Acked (reopened silent 1 2 0) 2 18 ∧
      ∀ u, Steps HistoryA.hash [] (reopened silent 1 2 0) u →
        Committed u 2 18 ∧ u.log 2 18 = suffix 18 := by
  intro start reported
  have ready := readyAt row boundary b suffix 17 (by decide)
  have reach := PublicationReentry.reachable17 row boundary b suffix
  obtain ⟨write, first, second, held, _, report, _⟩ :=
    ready.packet HistoryA.hash [] (suffix 18) (by decide : 18 ≤ 64)
  have run := ((Steps.tail .refl write).tail first).tail second
  let silent := _root_.Logkeeper.ControlPackets.quorum start 2 17 (suffix 18)
  have crash : Step HistoryA.hash [] silent (reopened silent 1 2 0) :=
    .restart silent 1 2 0 (Nat.zero_le _)
  have quiet := ready.unreported HistoryA.inj reach (suffix 18)
  refine ⟨silent, run, held, quiet, report, PublicationReentry.steps22 row boundary b suffix,
    crash, quiet, ?_⟩
  intro u later
  have kept := preserve HistoryA.inj (run.reachable reach) ((Steps.tail .refl crash).trans later)
  exact ⟨kept.committed 2 18 held,
    (kept.written 2 liveGen ready.gen 18 (Nat.le_of_eq (ready.advance (suffix 18)).tip.symm)).trans (ready.slot (suffix 18))⟩

open _root_.Logkeeper.ControlPackets (write accept report)
open ThirdTenure (Keeper)

/-- Every boundary of the four ideal edges of a singleton packet.
The reported state is also the next packet's starting state. -/
inductive Phase where
  | start | written | first | quorum | reported

def stop (s : Keeper R) (n : Nat) (r : R) : Phase → Keeper R
  | .start => s
  | .written => write s 2 r
  | .first => accept (write s 2 r) 2 1 (n+1)
  | .quorum => _root_.Logkeeper.ControlPackets.quorum s 2 n r
  | .reported => report s 2 n r HistoryA.votes

variable (row : Nat → R) (boundary b : R) (suffix : Nat → R)

private theorem interval {n m : Nat} (lo : 8 ≤ n) (le : n ≤ m) (hi : m ≤ 64) :
    Steps HistoryA.hash [] (controlState row boundary b suffix n)
      (controlState row boundary b suffix m) := by
  induction m with
  | zero => omega
  | succ m ih =>
    by_cases same : n = m+1
    · rw [same]
      exact .refl
    have start := ih (by omega) (by omega)
    rw [SuccessorRun.nextState row boundary b suffix m (by omega)]
    obtain ⟨w, a, c, _, _, z, _⟩ :=
      (readyAt row boundary b suffix m (by omega)).packet HistoryA.hash [] (suffix (m+1)) hi
    exact (((start.tail w).tail a).tail c).tail z

/-- Split the actual run on both sides of any stop. The second path is
an option before restart, never an assumption that a report arrives. -/
theorem ordinaryPrefix (n : Nat) (lo : 17 ≤ n) (hi : n ≤ 21) (phase : Phase) :
    let s := controlState row boundary b suffix n
    let t := stop s n (suffix (n+1)) phase
    Steps HistoryA.hash [] (controlState row boundary b suffix 17) t ∧
    Steps HistoryA.hash [] t (controlState row boundary b suffix 22) ∧
    Reachable HistoryA.hash [] t ∧ Cut s t ∧
    (Committed t 2 (n+1) ↔ phase = .quorum ∨ phase = .reported) ∧
    (Acked t 2 (n+1) ↔ phase = .reported) ∧
    (∀ k c, c ≤ t.cseen k 2 →
      let u := reopened t k 2 c
      Step HistoryA.hash [] t u ∧
      (Committed u 2 (n+1) ↔ Committed t 2 (n+1)) ∧
      (Acked u 2 (n+1) ↔ Acked t 2 (n+1)) ∧
      ∀ v, Steps HistoryA.hash [] u v → Cut t v) ∧
    (phase ≠ .start → ∀ v, Steps HistoryA.hash [] t v → v.log 2 (n+1) = suffix (n+1)) ∧
    (Committed t 2 (n+1) → ∀ v, Steps HistoryA.hash [] t v → v.lost 2 = none →
      Agree (history v) (history s) n ∧ history v (n+1) = suffix (n+1)) := by
  intro s t
  let r := suffix (n+1)
  have before := interval row boundary b suffix (by decide : 8 ≤ 17) lo (by omega)
  have reach := before.reachable (PublicationReentry.reachable17 row boundary b suffix)
  have after := interval row boundary b suffix (show 8 ≤ n+1 by omega)
    (show n+1 ≤ 22 by omega) (by decide)
  rw [SuccessorRun.nextState row boundary b suffix n (by omega)] at after
  have ready := readyAt row boundary b suffix n (by omega)
  have room : n+1 ≤ liveGen.lastAllowed := show n+1 ≤ 64 by omega
  obtain ⟨w, a, c, _, _, z, _, ack⟩ := ready.packet HistoryA.hash [] r room
  obtain ⟨path, held, silent, _, _, keep⟩ := ready.silentPrefix HistoryA.inj reach r room
  have first := (first_only row boundary b suffix n (by omega) (by omega)).2.2
  have one := (Steps.tail .refl w).tail a
  have missing : ¬ Committed s 2 (n+1) :=
    fun h => first (one.keeps_commit HistoryA.inj reach h)
  have split : Steps HistoryA.hash [] s t ∧ Steps HistoryA.hash [] t
      (report s 2 n r HistoryA.votes) := by
    cases phase with
    | start => exact ⟨.refl, path.tail z⟩
    | written => exact ⟨.tail .refl w, .tail (.tail (.tail .refl a) c) z⟩
    | first => exact ⟨one, .tail (.tail .refl c) z⟩
    | quorum => exact ⟨path, .tail .refl z⟩
    | reported => exact ⟨path.tail z, .refl⟩
  have atStop := split.1.reachable reach
  have counted : Committed t 2 (n+1) ↔ phase = .quorum ∨ phase = .reported := by
    cases phase with
    | start => exact iff_of_false missing (by simp)
    | written => exact iff_of_false missing (by simp)
    | first => exact iff_of_false first (by simp)
    | quorum => exact iff_of_true held (.inl rfl)
    | reported => exact iff_of_true held (.inr rfl)
  refine ⟨before.trans split.1, split.2.trans after, atStop,
    preserve HistoryA.inj reach split.1, counted, ?_, ?_, ?_, ?_⟩
  · cases phase with
    | start | written | first | quorum => exact iff_of_false silent (by simp)
    | reported => exact iff_of_true ⟨_, ack⟩ rfl
  · intro k note visible u
    have edge : Step HistoryA.hash [] t u := .restart t k 2 note visible
    exact ⟨edge, Iff.rfl, Iff.rfl, fun v later =>
      preserve HistoryA.inj atStop ((Steps.tail .refl edge).trans later)⟩
  · intro started v later
    have written : Steps HistoryA.hash [] (write s 2 r) t := by
      cases phase with
      | start => exact False.elim (started rfl)
      | written => exact .refl
      | first => exact .tail .refl a
      | quorum => exact .tail (.tail .refl a) c
      | reported => exact .tail (.tail (.tail .refl a) c) z
    have tip : (write s 2 r).wlen 2 = n+1 := (ready.advance r).tip
    exact ((written.trans later).keeps_written ready.gen (Nat.le_of_eq tip.symm)).1.trans
      (ready.slot r)
  · intro committed v later intact
    rcases counted.mp committed with h | h
    · subst phase
      exact keep v later intact
    · subst phase
      exact keep v ((Steps.tail .refl z).trans later) intact

/-- Even the written row and the restarted second keeper's visible
cursor agree. Only the right branch has the admissions for a fresh
report at the new tick. No report delivery is assumed. -/
theorem ordinaryAmbiguous (n : Nat) (lo : 17 ≤ n) (hi : n ≤ 21) :
    let s := controlState row boundary b suffix n
    let left := reopened (stop s n (suffix (n+1)) .first) 2 2 0
    let right := reopened (stop s n (suffix (n+1)) .quorum) 2 2 0
    Reachable HistoryA.hash [] left ∧ Reachable HistoryA.hash [] right ∧
    left.facts = right.facts ∧ left.wcommit 2 = right.wcommit 2 ∧
    left.cseen 2 2 = right.cseen 2 2 ∧ left.log 2 = right.log 2 ∧
    ¬ Committed left 2 (n+1) ∧ Committed right 2 (n+1) ∧
    ¬ Acked right 2 (n+1) ∧
    ∃ v, Step HistoryA.hash [] right v ∧ AckedAt v 2 (n+1) right.now ∧
      ∀ u, Steps HistoryA.hash [] v u → u.lost 2 = none →
        Agree (history u) (history s) n ∧ history u (n+1) = suffix (n+1) := by
  intro s left right
  obtain ⟨_, _, l, _, early, _, restartL, _⟩ :=
    ordinaryPrefix row boundary b suffix n lo hi .first
  obtain ⟨_, _, r, _, late, quiet, restartR, _, keep⟩ :=
    ordinaryPrefix row boundary b suffix n lo hi .quorum
  obtain ⟨a, before, _⟩ := restartL 2 0 (Nat.zero_le _)
  obtain ⟨bump, after, seen, _⟩ := restartR 2 0 (Nat.zero_le _)
  have held := late.mpr (.inl rfl)
  have ready := readyAt row boundary b suffix n (by omega)
  have count := Step.commit (H := HistoryA.hash) (d0 := []) right 2 (n+1)
    HistoryA.votes liveGen 39 ready.gen ready.won ready.majority
    (ready.admitted (suffix (n+1))) ready.base (Nat.le.step ready.counted)
  refine ⟨l.step a, r.step bump, rfl, rfl, rfl, rfl,
    fun h => (by simp : ¬ (Phase.first = .quorum ∨ Phase.first = .reported))
      (early.mp (before.mp h)), after.mpr held,
    fun h => (by simp : Phase.quorum ≠ .reported) (quiet.mp (seen.mp h)),
    _, count, ⟨⟨2, n+1, HistoryA.votes, right.now, .writer⟩, List.mem_cons_self, rfl, rfl, rfl, rfl⟩, ?_⟩
  intro u later intact
  exact keep held u (((Steps.tail .refl bump).tail count).trans later) intact

/-- Continuing the selected packet schedule through the supplied
transfer gives the same repaired deployment from every stop. Wiping
one member preserves the fixed fence input exactly for member three.
This continuation does not splice a restarted clock into the old run. -/
theorem ordinaryContinuation [DecidableEq R] {V : Type}
    {disk : RootDisk Nat (List R) V} {policy : RootPolicy Nat (List R)}
    {hash : V → List R} {noRoot root : List R} {numeric mask base : Nat}
    {obj : Object Nat (List R) V} (scope : Nat → Core.Incarnation)
    (permission : Handoff ⟨scope numeric,18⟩ 11 18 22)
    (received : Transfer disk policy hash noRoot
      (PublicationReentry.candidate row boundary b suffix numeric root mask base) obj)
    (n : Nat) (lo : 17 ≤ n) (hi : n ≤ 21) (phase : Phase)
    (k : Nat) (member : k ∈ liveGen.members) :
    let s := controlState row boundary b suffix n
    let t := stop s n (suffix (n+1)) phase
    let u := RecoveryLoss.partialState row boundary b suffix
    let v := RecoveryLoss.wipe u k
    Steps HistoryA.hash [] t u ∧ Step HistoryA.hash [] u v ∧
    Cut t v ∧ Committed v 2 (n+1) ∧ Acked v 2 (n+1) ∧
    Agree (history v) (history s) n ∧ history v (n+1) = suffix (n+1) ∧
    (RepeatedFence.Input HistoryA.hash [] v 2 2 22 ↔ k = 3) := by
  intro s t u v
  obtain ⟨_, rest, reach, _⟩ := ordinaryPrefix row boundary b suffix n lo hi phase
  obtain ⟨path, input, _⟩ :=
    RepairedReentry.handoff row boundary b suffix permission received
  have loss : Step HistoryA.hash [] u v := .wipe u k 2 liveGen input.header
  have finish := rest.trans path
  obtain ⟨_, tail, reported, _, counted, seen, _, _, keep⟩ :=
    ordinaryPrefix row boundary b suffix n lo hi .reported
  have later := (tail.trans path).tail loss
  have held := counted.mpr (.inr rfl)
  have kept := preserve HistoryA.inj reported later
  obtain ⟨time, f, mem, src, seg, pos, stamp⟩ := seen.mpr rfl
  obtain ⟨prior, slot⟩ := keep held v later rfl
  exact ⟨finish, loss, preserve HistoryA.inj reach (finish.tail loss),
    kept.committed 2 (n+1) held, ⟨time, f, kept.fact f mem, src, seg, pos, stamp⟩,
    prior, slot, RepairedReentry.singleRoute (ThirdTenure.roundInput input) member⟩

end
end RTDB.System.Multi.InterruptedPrefixes
