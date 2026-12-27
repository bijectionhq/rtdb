import RTDB.System.Multi.FenceRenewal
import RTDB.System.Multi.LossInquiry
import RTDB.System.Multi.RepeatedFaults
import RTDB.System.Multi.RegisteredPublication

set_option autoImplicit false

namespace RTDB.System.Multi.RestartContract

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootFetch RootRef RootWitness)
open RTDB.Core.Resolve
open ThirdTenure (Keeper)
open RecoveredImage

noncomputable section

variable {R : Type} {s t : Keeper R}

/-- The page is constructed on the post-fault keeper. The direct read
can change holders, including a holder outside the original vote. -/
theorem page28 (h : ThirdTenure.Input s 22)
    (later : Steps HistoryA.hash [] (ThirdTenure.installed s 22) t)
    (same : t.installed = (ThirdTenure.installed s 22).installed)
    (hot : t.head = .hot 3) {cp : Checkpoint (List R) R}
    (verified : cp.Verified HistoryA.hash [] t) (covers : 28 ≤ cp.through)
    (read : ∀ p, 24 < p → p ≤ 28 → SegmentOpenable t 3 p) :
    RecoveryLoss.DurableHandoff s 22 t ∧
    ∃ page : Log.Logkeeper.VerifiedPage HistoryA.hash [] t,
      page.checkpoint = cp ∧ page.after = 24 ∧
      page.records = (List.range' 25 4).map (history t) := by
  have handoff := RecoveryLoss.durableHandoff h later same
  obtain ⟨page, checked, start, _, rows⟩ :=
    LossInquiry.readablePage handoff.reached verified covers (by decide : 24 ≤ 28) read
      (fun _ _ _ _ => by simp [history, hot])
  exact ⟨handoff, page, checked, start, rows⟩

/-- A surviving cover voter need only retain 25 through the report. A copy starting
at 25 cannot by itself seed a full segment repair starting at 23. -/
theorem voterSuffix {n : Nat} (handoff : RecoveryLoss.DurableHandoff s 22 t)
    {f : Fact Nat} (recorded : f ∈ t.facts) (writer : f.src = .writer)
    (seg : f.seg = 3) (pos : f.pos = n) (kept : t.dropped 3 = false)
    (key : KeyOpenable t 3) {j : Nat} (member : j ∈ (Successor.genesis (3 : Nat) 22 49).members)
    (vote : f.A j = true) (alive : t.gone j 3 = false) (trim : t.trimBase j 3 ≤ 25) :
    ∀ p, 24 < p → p ≤ n → SegmentOpenable t 3 p := by
  have whole : Membership.Whole t j 3 24 n :=
    (Membership.committed_survivor HistoryA.inj handoff.reached handoff.nextGen
      recorded writer seg pos member vote).mpr ⟨alive, trim⟩
  exact Membership.open_suffix handoff.nextGen kept key member whole

section Boot

variable {V A : Type} [DecidableEq (Compose.Database.Slot V)]
  {backend : Compose.Backend V} {before down replacement : Compose.State backend}
  {node : Compose.NodeId} {object : Compose.ObjectKey}
  {states : Nat → Keeper (Compose.Database.Slot V)}
  {line : Log.Logkeeper.Timeline HistoryA.hash [] id states}
  {src : Source (Compose.Database.Slot V) V A} {store : Store A (List (Compose.Database.Slot V))}
  {i digest : Nat} {xs : List (Chunk V A)} {m out : Material}
  {ref : RootRef Nat (List (Compose.Database.Slot V))}

omit [DecidableEq (Compose.Database.Slot V)] in
/-- The object is read at the same name after the boot increment.
The header request and object codec remain physical obligations. -/
theorem reboot {boot : Nat} {apps : Compose.DatabaseId → Compose.Database.Replica}
    (running : before.nodes node = .running boot apps)
    (crash : Compose.Next before (.crash node) down)
    (restart : Compose.Next down (.restart node) replacement) :
    replacement.log = before.log ∧ replacement.store = before.store ∧
    replacement.nodes node = .running (boot + 1) (fun _ => Compose.Database.freshReplica) := by
  cases crash with
  | crash was =>
    rw [running] at was
    cases was
    cases restart with
    | restart stopped =>
      simp only [Compose.update_at] at stopped
      cases stopped
      exact ⟨rfl, rfl, Compose.update_at _ _ _⟩

set_option maxRecDepth 16384 in
set_option maxHeartbeats 500000 in
/-- The selected publication and the keeper read end on one timeline.
The journal projection is an installation obligation. Neither the old
replica, a logical checkpoint command nor a replay result is supplied. -/
theorem openCut
    (publication : RootPublication.Publication line src store i (RegisteredPublication.plan digest)
      ⟨m, Retained.project (events xs)⟩ ref)
    (prior : RecoveredImage.Run line src i 24 xs) (folded : materialize src xs = some m)
    (kept : publication.evidence.Retained (states publication.j) 24)
    {start : Keeper (Compose.Database.Slot V)} (input : ThirdTenure.Input start 22)
    {k : Nat} (installed : states k = ThirdTenure.installed start 22) (ordered : k ≤ i)
    (same : (states publication.j).installed = (ThirdTenure.installed start 22).installed)
    (hot : (states publication.j).head = .hot 3)
    {cp : Checkpoint (List (Compose.Database.Slot V)) (Compose.Database.Slot V)}
    (verified : cp.Verified HistoryA.hash [] (states publication.j)) (covers : 28 ≤ cp.through)
    (read : ∀ p, 24 < p → p ≤ 28 → SegmentOpenable (states publication.j) 3 p)
    {boot : Nat} {apps : Compose.DatabaseId → Compose.Database.Replica}
    (running : before.nodes node = .running boot apps)
    (crash : Compose.Next before (.crash node) down)
    (restart : Compose.Next down (.restart node) replacement)
    (scope : (backend.journal before.log object.incarnation).recoveryDb = some src.db)
    (floor : (backend.journal before.log object.incarnation).view.floor ≤ 24)
    (journal : (backend.journal before.log object.incarnation).view.history =
      (historySlots (states publication.j) 0 28).map Prod.fst)
    (binding : Binding store) (got : RootFetch Nat (List (Compose.Database.Slot V))
      (Header (List (Compose.Database.Slot V))))
    {stored : RootWitness Nat (List (Compose.Database.Slot V))} {loss : Option (List Nat)}
    {base : Nat}
    (lookup : store.lookup ref = some ⟨got, stored, loss⟩)
    (completed : RootWitness.Completed store.policy store.hash store.noRoot
      ⟨ref, publication.evidence, base⟩ stored loss got)
    (valid : store.validHeader got.bytes)
    (decode : ByteArray → Option (Pages A)) {bytes : ByteArray} {pages : Pages A}
    (present : before.store.objects object = some bytes) (decoded : decode bytes = some pages)
    (media : store.pages got.bytes.catalog = retainedPages before object decode)
    (checked : store.digest pages = got.bytes.catalog) (canonical : store.validPages pages)
    {frames : List (Core.Framed V)} {items : Chunk V A}
    (opened : pageFrames src.basis src.openFrame 24
      ((List.range' 25 4).map (history (states publication.j))) = some frames)
    (links : linkedA 24 frames = true)
    (parsed : frames.mapM (src.codec.read src.basis) = some items)
    (applied : advance src (some m) items = some out) :
    let t := states publication.j
    let db := object.incarnation
    let j := backend.journal replacement.log db
    RecoveryLoss.DurableHandoff start 22 t ∧
    replacement.nodes node = .running (boot + 1) (fun _ => Compose.Database.freshReplica) ∧
    (Compose.Database.Command.checkpoint 24).allows j (replacement.store.ledgers db)
      ⟨node, boot + 1⟩ Compose.Database.freshReplica ∧
    Nonempty (Opened store ref) ∧ got.through = 24 ∧ pages = writePages ⟨m, Retained.project (events xs)⟩ ∧
    ∃ page : Log.Logkeeper.VerifiedPage HistoryA.hash [] t,
      page.checkpoint = cp ∧ page.after = 24 ∧ page.records = j.view.history.drop 24 ∧
      ((bootCatalog replacement object decode store.digest store.register got).bind fun image =>
        resumePage src.basis src.openFrame src.codec (advance src) linkedA page.after 28
          image page.records) =
        some (out, (events [items]).foldl Directory.step (directory (Retained.project (events xs)))) := by
  intro t db j
  have later : Steps HistoryA.hash [] (ThirdTenure.installed start 22) t := by
    rw [← installed]
    exact (line.interval (Nat.le_trans ordered publication.later)).steps
  obtain ⟨handoff, page, cert, after, rows⟩ := page28 input later same hot verified covers read
  obtain ⟨logEq, storeEq, fresh⟩ := reboot running crash restart
  have projection : j = backend.journal before.log db := by unfold j; rw [logEq]
  have historyEq : j.view.history = (historySlots t 0 28).map Prod.fst := by
    rw [projection]; exact journal
  have agreement : Agree (history t) (history (states i)) 24 :=
    publication.installed.successor HistoryA.inj (line.prefixAt i).rooted.syncTrace.reachable
      (line.interval publication.later).steps (Nat.le_refl 24) kept
  have prefixEq : j.view.history.take 24 = (historySlots (states i) 0 24).map Prod.fst := by
    rw [historyEq]
    change (historySlots t 0 24).map Prod.fst = _
    unfold historySlots
    rw [List.map_map, List.map_map]
    apply List.map_congr_left
    intro p member
    rw [List.mem_range'_1] at member
    exact agreement p (by omega) (by omega)
  have pub : Published line src store i 24 ⟨m, Retained.project (events xs)⟩ ref :=
    RootPublication.published publication
  obtain ⟨_, database, digestEq, through, _⟩ := RootRef.matches_exact completed.matched
  have named := congrArg (fun r : RootRef Nat (List (Compose.Database.Slot V)) => r.root) publication.emitted
  have headerEq := binding.header valid publication.canonical (digestEq.trans named)
  have mask : got.bytes.mask = ref.lastMasking := congrArg Header.mask headerEq
  have physical : retainedPages before object decode = some pages := by
    rw [retainedPages, present]; exact decoded
  let fetched : Opened store ref :=
    ⟨got, stored, loss, lookup, completed.matched, Nat.le_of_eq mask,
      fun lt => False.elim ((Nat.ne_of_lt lt) mask), pages, media.trans physical,
      checked, valid, canonical⟩
  have samePages : pages = writePages ⟨m, Retained.project (events xs)⟩ :=
    (pub.toProtected.selected binding fetched).2.1
  have position : got.through = 24 := through.trans (pub.history HistoryA.inj).1
  have identity : got.db = src.db := database.trans (pub.history HistoryA.inj).2.1
  have checkpoint : Compose.Database.Checkpoint j 24 :=
    .opened HistoryA.inj (by rw [projection]; exact scope) prior folded pub binding fetched prefixEq
  have length : j.view.head = 28 := by
    change j.view.history.length = 28
    rw [historyEq]; rfl
  refine ⟨handoff, fresh, ⟨rfl, checkpoint, by rw [projection]; exact floor,
    by rw [length]; decide⟩, ⟨fetched⟩, position, samePages, page, cert, after, ?_, ?_⟩
  · rw [rows, historyEq]; rfl
  · have loaded : retainedPages replacement object decode = some pages := by
      unfold retainedPages
      rw [storeEq]; exact physical
    have booted : bootCatalog replacement object decode store.digest store.register got =
        some (m, directory (Retained.project (events xs))) := by
      simp [bootCatalog, loaded, identity, position, headerEq, header, samePages, pub.won]
      exact decoded_write ⟨m, Retained.project (events xs)⟩
    rw [booted, Option.bind_some, after, rows,
      resumePage_replay src linkedA 24 28 _ _ (by rw [List.length_map]; rfl) opened links parsed]
    simp [replay, applied]

end Boot

open _root_.Logkeeper.ControlPackets (report quorum)
open _root_.Logkeeper.RecurringPublication (attest)
open RepeatedFaults (reported24 RepairFork survivor interrupted)

/-- The two wipe orders agree on the checkpoint and differ on custody. -/
abbrev CoverResult (s t : Keeper R) (n : Nat) : Prop :=
  let good := survivor t n
  let bad := interrupted t
  RecoveryLoss.DurableHandoff s 22 t ∧ t.head = .hot 3 ∧
  (∀ p, 24 < p → p ≤ n → SegmentOpenable t 3 p) ∧
  (t.inv 3 = none → _root_.Logkeeper.FiniteRenewal.Free t 4 4 4 →
    FenceRenewal.Renewed s t n) ∧
  RepairFork s t n ∧ Committed good 3 n ∧ Committed bad 3 n ∧
  LossInquiry.DirectPage good 3 24 n ∧ ¬ LossInquiry.DirectPage bad 3 24 n ∧
  ∃ cp : Checkpoint (List R) R, cp.through = n ∧ cp.Verified HistoryA.hash [] t ∧
    cp.Verified HistoryA.hash [] good ∧ cp.Verified HistoryA.hash [] bad

open _root_.Logkeeper.ControlPackets (run)

set_option maxRecDepth 16384 in
set_option maxHeartbeats 500000 in
/-- Count the actual reports before the cover, including the claim and data.
Only the final report supplies the cover certificate and its surviving voter. -/
theorem coverReport (h : ThirdTenure.Input s 22) (rows : Nat → R) (count : Nat) (cover : R)
    (nonempty : 24 < 22 + count + 1) (room : 22 + count + 1 ≤ 22 + 49) :
    let z := run (ThirdTenure.installed s 22) 3 22 HistoryA.votes rows count
    CoverResult s (report z 3 (22 + count) cover HistoryA.votes) (22 + count + 1) := by
  intro z
  let v := ThirdTenure.installed s 22
  let n := 22 + count + 1
  let t := report z 3 (22 + count) cover HistoryA.votes
  have available : s.gone 3 3 = false := by
    cases eq : s.gone 3 3 with
    | false => rfl
    | true =>
      obtain ⟨_, header⟩ := (reachable_inv HistoryA.inj h.reached).gone_gen 3 3 eq
      rw [h.fresh] at header
      cases header
  have stable : ∀ i,
      let u := run v 3 22 HistoryA.votes rows i
      u.installed = v.installed ∧ u.trimBase 2 3 = 23 ∧ u.created 3 3 = false ∧
      u.gone 3 3 = false ∧ u.trimBase 3 3 = 23 ∧ u.acc 3 3 = 22 := by
    intro i
    induction i with
    | zero => exact ⟨rfl, rfl, rfl, available, rfl, rfl⟩
    | succ i ih => exact ih
  obtain ⟨same, trim, unused, alive, base, empty⟩ := stable count
  obtain ⟨time, start⟩ := ThirdTenure.initial h
  have beforeCover := start.steps HistoryA.hash [] rows count (by change 22 + count ≤ 22 + 49; omega)
  have ready := start.repeatReady rows count
  have reached := beforeCover.reachable ((ThirdTenure.path h).reachable h.reached)
  obtain ⟨step, committed, ack, _, _, cert⟩ := attest HistoryA.inj reached ready cover room
  have path : Steps HistoryA.hash [] v t := beforeCover.trans step
  have handoff : RecoveryLoss.DurableHandoff s 22 t := RecoveryLoss.durableHandoff h path same
  have last := ready.advance cover
  let f : Fact Nat := ⟨3, n, HistoryA.votes, (quorum z 3 (22 + count) cover).now, .writer⟩
  have fork : RepairFork s t n :=
    RepeatedFaults.repairContinuity (f := f) h path same last.hot List.mem_cons_self
      rfl rfl rfl rfl last.present₂.2 (Nat.le_of_eq trim) unused alive base empty (by unfold n; omega)
  obtain ⟨kept, key, _⟩ := fork.access 25 (by decide) nonempty
  have direct := voterSuffix (n := n) (f := f) (j := 2) handoff List.mem_cons_self rfl rfl rfl
    kept key (by decide) rfl last.present₂.2 (Nat.le_trans (Nat.le_of_eq trim) (by decide : 23 ≤ 25))
  obtain ⟨yes, no, _⟩ := LossInquiry.repairedPage fork last.hot cert
    (by decide : 22 ≤ 24) nonempty
  obtain ⟨root, verified⟩ := cert.witness
  let batch := _root_.Logkeeper.RecurringPublication.attested HistoryA.hash [] z 3
    (22 + count) cover HistoryA.votes
  let cp : Checkpoint (List R) R := ⟨n, batch.chain, root, .committed 3 batch⟩
  exact ⟨handoff, last.hot, direct, fun idle free => FenceRenewal.renew handoff ⟨time, last⟩ ack idle free,
    fork, committed, committed, yes, no, cp, rfl, verified, verified, verified⟩

set_option maxRecDepth 16384 in
set_option maxHeartbeats 500000 in
theorem ordinary28 (h : ThirdTenure.Input s 22) (claim data a b pub cover : R) :
    CoverResult s (RegisteredPublication.tip28 (reported24 s claim data) a b pub cover) 28 :=
  coverReport h (fun | 23 => claim | 24 => data | 25 => a | 26 => b | _ => pub)
    5 cover (by decide) (by decide)

set_option maxRecDepth 16384 in
set_option maxHeartbeats 500000 in
/-- Preserve the actual pre-loss response. Its proof walks still verify
after either wipe order. Possessing that response is a separate premise. -/
theorem repair28 (h : ThirdTenure.Input s 22) (claim data a b pub cover : R) :
    let t := RegisteredPublication.tip28 (reported24 s claim data) a b pub cover
    let good := survivor t 28
    let bad := interrupted t
    RepairFork s t 28 ∧ Committed good 3 28 ∧ Committed bad 3 28 ∧
    LossInquiry.DirectPage good 3 24 28 ∧ ¬ LossInquiry.DirectPage bad 3 24 28 ∧
    ∃ page : Log.Logkeeper.VerifiedPage HistoryA.hash [] bad,
      page.checkpoint.through = 28 ∧ page.after = 24 ∧ page.records = [a,b,pub,cover] ∧
      page.checkpoint.Verified HistoryA.hash [] good ∧ page.checkpoint.Verified HistoryA.hash [] t := by
  intro t good bad
  obtain ⟨hand, hot, direct, _, fork, yes, still, read, missing, cp, pos, valid, left, right⟩ :=
    ordinary28 h claim data a b pub cover
  obtain ⟨page, named, offset, _, rows⟩ :=
    LossInquiry.readablePage hand.reached valid (Nat.le_of_eq pos.symm) (by decide : 24 ≤ 28) direct
      (fun _ _ _ _ => by simp [history, hot])
  have checked : page.checkpoint.Verified HistoryA.hash [] bad := named.symm ▸ right
  obtain ⟨_, ready, _⟩ := RegisteredPublication.ordinary h claim data a b pub cover
  obtain ⟨_, _, _, _, _, _, h25, h26, h27, h28⟩ := RegisteredPublication.packets ready a b pub cover
  have hRecs : (List.range' (24 + 1) (28 - 24)).map (history t) = [a, b, pub, cover] := by
    change [history t 25, history t 26, history t 27, history t 28] = [a, b, pub, cover]
    dsimp only [t, reported24]
    rw [h25, h26, h27, h28]
  exact ⟨fork, yes, still, read, missing,
    ⟨page.checkpoint, checked, page.after, page.records, page.available, page.proofAt,
      fun _ _ => trivial⟩,
    (congrArg Checkpoint.through named).trans pos, offset, rows.trans hRecs,
    named.symm ▸ left, page.verified⟩

variable {Site : Type}

/-- An independent response may cover just part of the suffix.
The read includes authentication under the selected keeper state. -/
def Fragment (live : Site → Prop)
    (read : Site → Option (Log.Logkeeper.VerifiedPage HistoryA.hash [] t)) (p : Nat) (r : R) : Prop :=
  ∃ site, live site ∧ ∃ page, read site = some page ∧
    ∃ i : Nat, ∃ hi : i < page.records.length, page.after + i + 1 = p ∧ page.records[i] = r

theorem Fragment.exactRecord {live : Site → Prop}
    {read : Site → Option (Log.Logkeeper.VerifiedPage HistoryA.hash [] t)} {p : Nat} {r : R}
    (frag : Fragment live read p r) (reach : Reachable HistoryA.hash [] t) :
    r = history t p := by
  obtain ⟨_, _, page, _, i, hi, rfl, rfl⟩ := frag
  exact (Log.Logkeeper.page_record_committed HistoryA.inj reach page i hi).1.symm

/-- Different sites can supply different positions. This is the exact
loss boundary for this four-record consumer with a fixed base and reader. -/
theorem resumeElsewhere {Answer : Type} (reach : Reachable HistoryA.hash [] t)
    (live : Site → Prop) (read : Site → Option (Log.Logkeeper.VerifiedPage HistoryA.hash [] t))
    (resume : List R → Option Answer) (out : Answer) :
    (∃ a b c d, Fragment live read 25 a ∧ Fragment live read 26 b ∧
      Fragment live read 27 c ∧ Fragment live read 28 d ∧ resume [a,b,c,d] = some out) ↔
    (∀ p, 24 < p → p ≤ 28 → ∃ r, Fragment live read p r) ∧
      resume [history t 25, history t 26, history t 27, history t 28] = some out := by
  constructor
  · rintro ⟨a,b,c,d,ha,hb,hc,hd,done⟩
    refine ⟨?_, ?_⟩
    · intro p lo hi
      have cases4 : p = 25 ∨ p = 26 ∨ p = 27 ∨ p = 28 := by omega
      rcases cases4 with rfl | rfl | rfl | rfl
      · exact ⟨_, ha⟩
      · exact ⟨_, hb⟩
      · exact ⟨_, hc⟩
      · exact ⟨_, hd⟩
    · rw [← ha.exactRecord reach, ← hb.exactRecord reach, ← hc.exactRecord reach,
        ← hd.exactRecord reach]
      exact done
  · rintro ⟨all, done⟩
    obtain ⟨a, ha⟩ := all 25 (by decide) (by decide)
    obtain ⟨b, hb⟩ := all 26 (by decide) (by decide)
    obtain ⟨c, hc⟩ := all 27 (by decide) (by decide)
    obtain ⟨d, hd⟩ := all 28 (by decide) (by decide)
    refine ⟨a,b,c,d,ha,hb,hc,hd,?_⟩
    rw [ha.exactRecord reach, hb.exactRecord reach, hc.exactRecord reach, hd.exactRecord reach]
    exact done

end
end RTDB.System.Multi.RestartContract
