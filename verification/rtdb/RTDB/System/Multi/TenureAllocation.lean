import Logkeeper.FiniteRenewal
import RTDB.System.Compose.Allocation
import RTDB.System.Multi.ThirdTenure
import RTDB.System.Multi.PhysicalRetirement
import RTDB.System.Multi.WriterActivation

set_option autoImplicit false

namespace RTDB.System.Multi.TenureAllocation

open Compose
open _root_.Logkeeper
open _root_.Logkeeper.Ideal (ChainInjective Reachable Snap Steps)
open _root_.Logkeeper.Ideal.Export (WriterFaithfulTenure)
open ThirdTenure (Keeper)

set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

variable {R : Type} {k : Keeper R} {q T key : Nat}

/-- Only the four relevant projections are compared, so reporting a packet
can change the history and acknowledgements without a transport premise. -/
def Free (k : Keeper R) (q T key : Nat) : Prop :=
  k.inv q = none ∧ k.gen T = none ∧ k.keys T = .absent ∧ key ∉ k.drawn

theorem Free.free (h : Free k q T key) : k.inv q = none := h.1
theorem Free.segment (h : Free k q T key) : k.gen T = none := h.2.1
theorem Free.absent (h : Free k q T key) : k.keys T = .absent := h.2.2.1
theorem Free.draw (h : Free k q T key) : key ∉ k.drawn := h.2.2.2

theorem nextFree (capacity owner : Nat) {s : Keeper R} {S q T E key q' U key' : Nat}
    (held : Free s q' U key') (round : q' ≠ q) (segment : U ≠ T) (secret : key' ≠ key) :
    Free (HotPublication.nextState s S q T E capacity owner key) q' U key' :=
  (RecurringPublication.nextFree s S q T E capacity owner key
    (q' := q') (U := U) (key' := key')).mpr
    ⟨round, segment, secret, held⟩

theorem afterD (x : PublishedSuccessor.Input R) :
    let k := ThirdTenure.installed (PhysicalRetirement.survivor x) 15
    Free k 3 4 4 ∧ Free k 4 5 5 := by
  intro k
  let prior := SuccessorRun.through15 x.row x.first x.data x.suffix
  have known : prior.gen 1 = some HistoryA.genesis := rfl
  have carry (j U y : Nat) (round : j ≠ 2) (segment : U ≠ 3) (secret : y ≠ 3)
      (held : Free prior j U y) : Free k j U y := by
    have retired := FiniteRenewal.retireFree (S := 2) (q := j) (T := U) (x := y) known 1 11
    have unused : Free (PhysicalRetirement.survivor x) j U y :=
      retired.2.2.2.mpr held
    exact nextFree (S := 2) (q := 2) (T := 3) (E := 15) (key := 3) 49 3
      unused round segment secret
  exact ⟨carry 3 4 4 (by decide) (by decide) (by decide)
      ⟨rfl, rfl, rfl, show 4 ∉ [2,1] by decide⟩,
    carry 4 5 5 (by decide) (by decide) (by decide)
      ⟨rfl, rfl, rfl, show 5 ∉ [2,1] by decide⟩⟩

theorem afterSource (x : PublishedSuccessor.Input R) {s : Keeper R}
    (source : s = PhysicalRetirement.survivor x) :
    Free (ThirdTenure.installed s 15) 3 4 4 ∧ Free (ThirdTenure.installed s 15) 4 5 5 := by
  rw [source]
  exact afterD x

theorem afterE (x : PublishedSuccessor.Input R) (capacity owner : Nat) :
    Free (HotPublication.nextState (ThirdTenure.installed (PhysicalRetirement.survivor x) 15)
      3 3 4 17 capacity owner 4) 4 5 5 :=
  nextFree (S := 3) (q := 3) (T := 4) (E := 17) (key := 4) capacity owner
    (afterD x).2 (by decide) (by decide) (by decide)

/-- A delayed snapshot already binds both a round and a genesis.
Neither can coincide with the reserved names, regardless of voter identity. -/
theorem Free.excludes {D : Type} {H : D → R → D} {d0 : D}
    (held : Free k q T key) (inj : ChainInjective H) (reach : Reachable H d0 k)
    {r voter : Nat} {sn : Snap} (reply : k.resp r voter = some sn) :
    r ≠ q ∧ sn.seg ≠ T := by
  obtain ⟨_, _, gen, inv, _⟩ := (Ideal.reachable_inv inj reach).resp_ok r voter sn reply
  constructor
  · intro same
    rw [same, held.free] at inv
    cases inv
  · intro same
    rw [same, held.segment] at gen
    cases gen

/-- Two packet reports spend no more names. Reusing even one component
of the opening triple prevents the next allocation. -/
theorem afterReports (S q T E capacity owner key : Nat) (a b : R) (votes : Nat → Bool)
    {q' U key' : Nat} :
    let u := HotPublication.nextState k S q T E capacity owner key
    let boundary := ControlPackets.report u T E a votes
    let written := ControlPackets.report boundary T (E + 1) b votes
    Free written q' U key' ↔ q' ≠ q ∧ U ≠ T ∧ key' ≠ key ∧ Free k q' U key' :=
  RecurringPublication.nextFree k S q T E capacity owner key (q' := q') (U := U) (key' := key')

/-- The survivor and the two third-tenure packets determine the next two
fence inputs. The packets are model values, with no registration claim. -/
theorem fixedFloor (x : PublishedSuccessor.Input R)
    (retired : Steps HistoryA.hash [] (SuccessorRun.through15 x.row x.first x.data x.suffix)
      (PhysicalRetirement.survivor x))
    (markD dataD markE dataE markF dataF : R) :
    let start := ThirdTenure.installed (PhysicalRetirement.survivor x) 15
    let boundary := ControlPackets.report start 3 15 markD HistoryA.votes
    let d := ControlPackets.report boundary 3 16 dataD HistoryA.votes
    Steps HistoryA.hash [] (PhysicalRetirement.survivor x) d ∧
      ∃ wf : WriterFaithfulTenure d,
        RecurringPublication.TwoTurns HistoryA.hash [] d 3 3 4 17 2 4 5 2 4 5 4 5
          markE dataE markF dataF wf := by
  intro start boundary d
  have tip := ThirdTenure.survivors x.row x.first x.data x.suffix retired
  obtain ⟨first, ready, _⟩ := ThirdTenure.packet (ThirdTenure.initial tip) markD (by decide)
  obtain ⟨second, ⟨_, sync⟩, _, ack, _⟩ := ThirdTenure.packet ready dataD (by decide)
  have path : Steps HistoryA.hash [] (PhysicalRetirement.survivor x) d :=
    ((ThirdTenure.path tip).trans first).trans second
  obtain ⟨prior, epoch, _⟩ := ThirdTenure.tenure tip
  let wf : WriterFaithfulTenure d := ThirdTenure.retain (t := d) prior rfl rfl
  have current : wf.epochOf 3 ≤ d.ver := Nat.le_of_eq (epoch.trans sync.version.symm)
  obtain ⟨one, two⟩ := afterD x
  have input : Ideal.RepeatedFence.Input HistoryA.hash [] d 3 3 17 :=
    ⟨path.reachable tip.reached, sync.hot, ⟨_, sync.gen, rfl⟩, sync.tip, ack,
      one.free, sync.present₁, sync.present₂, sync.first, sync.second⟩
  exact ⟨path, wf, RecurringPublication.fixed_floor markE dataE markF dataF HistoryA.inj
    input sync.version ⟨one.segment, one.absent, one.draw⟩ two wf current⟩

/-- Issue on this follower and consume the resulting singleton at the
keeper opening. The private delivery is still an external input. -/
theorem grant {D V : Type} {H : D → R → D} {d0 : D}
    {backend : Backend V} {s : State backend} {id : SessionId} {db : DatabaseId}
    {apps : DatabaseId → Database.Replica} {S E a : Nat}
    (owner capacity : Nat) (turn : SuccessorClaim.Turn) (delivery : SuccessorClaim.Delivery)
    (live : s.nodes id.node = .running id.boot apps)
    (follower : (apps db).writer = ⟨.follower, k.ver, a⟩)
    (inj : ChainInjective H) (input : Ideal.RepeatedFence.Input H d0 k S q E)
    (fresh : k.gen T = none) (absent : k.keys T = .absent) (draw : key ∉ k.drawn)
    (wf : WriterFaithfulTenure k) (current : wf.epochOf S ≤ k.ver)
    (epoch : k.ver < HeadAnnex.lastVersion) (ticket : 1 ≤ Allocation.proposals s)
    (space : E + 2 ≤ 2 ^ 64 - 1) (pair : 2 ≤ capacity)
    (observed : SuccessorClaim.Observed turn S T (k.ver + 1))
    (sent : delivery db T (wf.writerKey owner) turn.nonce = some s.nextProposal) :
    let cmd := Database.Command.claim .none none
    let issued := s.applyCommand db id apps cmd
    let u := HotPublication.nextState k S q T E capacity owner key
    Next s (.replica db id.node cmd) issued ∧
      Allocation.proposals issued + 1 = Allocation.proposals s ∧
      Steps H d0 k u ∧ HotPublication.Opened H d0 u S T E (k.ver + 1) owner ∧
      SuccessorClaim.Won u turn delivery (emitted s (.replica db id.node cmd))
        T (wf.writerKey owner) owner db id .none (k.ver + 1) E s.nextProposal ∧
      E + 2 ≤ min (Ideal.Successor.genesis owner E capacity).lastAllowed (2 ^ 64 - 1) := by
  intro cmd issued u
  have room : s.nextProposal ≤ maxProposal := (Allocation.proposalRoom (s := s) 0).mp ticket
  obtain ⟨edge, calls, advance⟩ :=
    (Allocation.issue_iff (id := id) (db := db) .none live follower).mpr ⟨epoch, room⟩
  obtain ⟨path, opened, won, _⟩ := WriterActivation.grant capacity owner key inj input
    fresh absent draw epoch wf current calls turn delivery observed sent
  exact ⟨edge, Allocation.proposalSpent room advance, path, opened, won,
    Nat.le_min.mpr ⟨((RecurringPublication.pairRoom owner E capacity).mpr pair).2, space⟩⟩

/-- Continue the exact fixed-floor witness. Each proposed replacement
below collides in just one coordinate with F. Changing the offer to
(5,6,6) lets writer 5 count two more records in a new generation.
This is the ideal keeper schedule only, without an RTDB registration. -/
theorem fixedRenewal (x : PublishedSuccessor.Input R)
    (retired : Steps HistoryA.hash [] (SuccessorRun.through15 x.row x.first x.data x.suffix)
      (PhysicalRetirement.survivor x))
    (markD dataD markE dataE markF dataF markG dataG : R) :
    let start := ThirdTenure.installed (PhysicalRetirement.survivor x) 15
    let boundary := ControlPackets.report start 3 15 markD HistoryA.votes
    let d := ControlPackets.report boundary 3 16 dataD HistoryA.votes
    let e := RecurringPublication.reportedPair
      (HotPublication.nextState d 3 3 4 17 2 4 4) 4 17 markE dataE
    let f := RecurringPublication.reportedPair
      (HotPublication.nextState e 4 4 5 19 2 5 5) 5 19 markF dataF
    let g := RecurringPublication.reportedPair
      (HotPublication.nextState f 5 5 6 21 2 5 6) 6 21 markG dataG
    Steps HistoryA.hash [] (PhysicalRetirement.survivor x) e ∧
    (∀ a ∈ [(4,6,6), (5,5,6), (5,6,5)], Free e a.1 a.2.1 a.2.2) ∧
    Steps HistoryA.hash [] e f ∧ Free f 5 6 6 ∧
    (∀ z, Steps HistoryA.hash [] f z →
      ¬ ∃ a ∈ [(4,6,6), (5,5,6), (5,6,5)], Free z a.1 a.2.1 a.2.2) ∧
    Steps HistoryA.hash [] f g ∧
    RecurringPublication.Reported HistoryA.hash [] g 6 21 6 5 2 markG dataG ∧
    ∀ z, Steps HistoryA.hash [] g z → z.wlen 5 = 21 ∧ z.wlen 6 = 23 := by
  intro start boundary d e f g
  obtain ⟨path, wf, turns⟩ := fixedFloor x retired markD dataD markE dataE markF dataF
  obtain ⟨_, _, _, _, pair, enter, one, again, two, ⟨last, _, epoch⟩, _⟩ := turns
  have fresh : FiniteRenewal.Free f 5 6 6 :=
    ⟨rfl, rfl, rfl, show 6 ∉ [5,4,3,2,1] by decide⟩
  have room : f.ver < HeadAnnex.lastVersion := by
    change 5 < HeadAnnex.lastVersion
    decide
  obtain ⟨advance, counted, _, full⟩ :=
    FiniteRenewal.renew HistoryA.inj pair last (Nat.le_of_eq epoch) fresh room markG dataG
  refine ⟨path.trans (enter.trans one), ?_, again.trans two, fresh, ?_, advance, counted, full⟩
  · intro a mem
    simp only [List.mem_cons, List.not_mem_nil, or_false] at mem
    rcases mem with rfl | rfl | rfl
    · exact ⟨rfl, rfl, rfl, show 6 ∉ [4,3,2,1] by decide⟩
    · exact ⟨rfl, rfl, rfl, show 6 ∉ [4,3,2,1] by decide⟩
    · exact ⟨rfl, rfl, rfl, show 5 ∉ [4,3,2,1] by decide⟩
  exact FiniteRenewal.exhausted (H := HistoryA.hash) (d0 := []) e 4 4 5 19 2 5 5 markF dataF
    [(4,6,6), (5,5,6), (5,6,5)] (by
      intro a mem _
      simp only [List.mem_cons, List.not_mem_nil, or_false] at mem
      rcases mem with rfl | rfl | rfl
      · exact Or.inl rfl
      · exact Or.inr (Or.inl rfl)
      · exact Or.inr (Or.inr rfl))

/-- The issued claim pays the last ticket if only one remains. No future
Compose action in a run through that state can emit another claim.
The ideal report schedule uses that grant's target, with an independent
last-version obstruction even if proposal tickets remain. -/
theorem grantPair {D V : Type} {H : D → R → D} {d0 : D}
    {backend : Backend V} {s : State backend} {id : SessionId} {db : DatabaseId}
    {apps : DatabaseId → Database.Replica} {S E a : Nat}
    (owner : Nat) (turn : SuccessorClaim.Turn) (delivery : SuccessorClaim.Delivery)
    (live : s.nodes id.node = .running id.boot apps)
    (follower : (apps db).writer = ⟨.follower, k.ver, a⟩)
    (inj : ChainInjective H) (input : Ideal.RepeatedFence.Input H d0 k S q E)
    (fresh : k.gen T = none) (absent : k.keys T = .absent) (draw : key ∉ k.drawn)
    (wf : WriterFaithfulTenure k) (current : wf.epochOf S ≤ k.ver)
    (epoch : k.ver < HeadAnnex.lastVersion) (ticket : 1 ≤ Allocation.proposals s)
    (space : E + 2 ≤ 2 ^ 64 - 1)
    (observed : SuccessorClaim.Observed turn S T (k.ver + 1))
    (sent : delivery db T (wf.writerKey owner) turn.nonce = some s.nextProposal)
    (b r : R) :
    let cmd := Database.Command.claim .none none
    let issued := s.applyCommand db id apps cmd
    let u := HotPublication.nextState k S q T E 2 owner key
    let m := RecurringPublication.reportedPair u T E b r
    Next s (.replica db id.node cmd) issued ∧
    Allocation.proposals issued + 1 = Allocation.proposals s ∧
    SuccessorClaim.Won u turn delivery (emitted s (.replica db id.node cmd))
      T (wf.writerKey owner) owner db id .none (k.ver + 1) E s.nextProposal ∧
    Steps H d0 k m ∧ RecurringPublication.Reported H d0 m T E (k.ver+1) owner 2 b r ∧
    (∀ z, Steps H d0 m z → z.wlen T = E+2 ∧
      (k.ver+1 = HeadAnnex.lastVersion → ¬ z.ver < HeadAnnex.lastVersion)) ∧
    (Allocation.proposals s = 1 → ∀ (run : Run (machine backend)) (i j : Nat),
      run.state i = issued → i ≤ j → ∀ db' id' v guard p,
      Request.mk db' id' (.claim v guard p) ∉ emitted (run.state j) (run.action j)) := by
  intro cmd issued u m
  obtain ⟨edge, spent, enter, _, won, _⟩ :=
    grant owner 2 turn delivery live follower inj input fresh absent draw wf current epoch ticket space
      (by decide) observed sent
  obtain ⟨_, writes, pair, _⟩ := RecurringPublication.openPair 2 owner key b r inj input
    fresh absent draw epoch (by decide) wf current
  obtain ⟨_, ready⟩ := pair.ready
  refine ⟨edge, spent, won, enter.trans writes, pair, ?_, ?_⟩
  · intro z later
    exact ⟨RecurringPublication.saturated ready.gen ready.tip later,
      fun last => FiniteRenewal.noEpoch (Nat.le_of_eq (ready.version.trans last).symm) later⟩
  · intro last run i j atIssue ordered db' id' v guard p claim
    have mono := proposal_monotone run ordered
    rw [atIssue] at mono
    obtain ⟨same, _, legal⟩ := (run.next j).emitted_claim_ticket claim
    have empty : Allocation.proposals issued = 0 := by omega
    unfold Allocation.proposals at empty
    omega

end RTDB.System.Multi.TenureAllocation
