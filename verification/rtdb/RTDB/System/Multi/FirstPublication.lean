import RTDB.System.Multi.PublishedSuccessor
import RTDB.System.Multi.RootAppend
import RTDB.System.Multi.TableCommit

set_option autoImplicit false

namespace RTDB.System.Multi.FirstPublication

open RootPublication CheckpointMaterial
open NativePublication (Tagged Job covered)
open PublishedSuccessor (Input)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

def request (db mark digest : Nat) (hash : Repr.Catalog.Pages.Bytes → Nat) (enc : Encoding) :
    RootAppend.Request :=
  ⟨db, 6, 8, mark, predecessor digest, hash, enc⟩

variable {R : Type} (x : Input R)

def root := request x.db x.mark x.oldDigest x.hash x.enc
def initial (R : Type) : Tagged (List R) := ⟨0, NativePublication.empty (List R)⟩
def pending := (root x).plan.pending (x.tag x.old) (initial R)

/-- Before any Own seal exists the applied table supplies the live file.
The cut remains at six even though the writer has already issued B. -/
structure Result (t : TableCommit.First x.oldDigest) (debt : Nat) (jobs : List Job) : Prop where
  clocks : x.earlier.tableIssued = t.issued ∧ x.earlier.tableCheck = t.checked
  table : t.reserve.window.position = 9
  catalog : (t.work.commit t.reserve {} (TableCommit.boundaryUpload x.oldDigest)).map
    (fun e => Repr.Catalog.publish {} (t.reserve.window.position + 40) e.2) =
      some (before x.oldDigest, .applied)
  live : required (root x).pages = (before x.oldDigest).live
  header : ∀ mark₆, (request x.db mark₆ x.oldDigest x.hash x.enc).header =
    ⟨6, 46, min mark₆ 6, x.old, []⟩
  pendingOnly : ((pending x).value.roots 6).protects (x.tag x.old) ∧
    ((pending x).value.roots 6).winner = none
  sections : (root x).sections x.earlier [] debt jobs =
    [(10, .publish ⟨6, x.old⟩ 46), (11, .cover ⟨6, x.old⟩ 10)]
  edit : (root x).edit x.tag (initial R) x.earlier [] debt jobs = x.prior
  generation : x.prior.tag = 2
  winner : (x.prior.value.roots 6).winner = some (x.tag x.old)

theorem complete (t : TableCommit.First x.oldDigest) (f : RootAppend.Fences x.earlier)
    (issued : x.earlier.tableIssued = t.issued) (checked : x.earlier.tableCheck = t.checked)
    (debt : Nat) (jobs : List Job) (done : covered jobs = true) : Result x t debt jobs := by
  have table : margin x.earlier.tableIssued x.earlier.tableCheck = true := by
    rw [issued, checked]
    exact t.margin_ok
  have gates : RootAppend.Fences x.earlier := { f with table := table }
  have path := RootAppend.quiet (root x) x.tag (initial R) x.earlier gates debt jobs done
    (x.reserve 9 (by decide) (by decide)) (x.reserve 10 (by decide) (by decide))
  rw [Reservation.next, Reservation.next] at path
  refine ⟨⟨issued, checked⟩, t.position, t.admitted, rfl, (fun _ => rfl),
    staged (p := (root x).plan) (prior := initial R) (catalog := x.tag x.old) (Nat.zero_le _),
    path.1, path.2, ?_, ?_⟩
  · rw [Input.prior, Plan.finish, ite_eq_left gates.accepts, Plan.registered,
      (covered_iff (boundary x.old) (by decide : 6 ≤ 8)).2 rfl] <;> rfl
  · exact RootAppend.registered (root x) x.tag (initial R) x.earlier gates (Nat.zero_le _)
      rfl (by decide : 6 ≤ 8)

/-- Construct the checks from the very upload that supplied slot nine.
The two samples after issuing the root lease remain independent. -/
theorem from_samples (t : TableCommit.First x.oldDigest)
    (issued : x.earlier.tableIssued = t.issued) (checked : x.earlier.tableCheck = t.checked)
    (bounded : x.earlier.rootIssued + 900000000 < 2 ^ 63)
    (put : x.earlier.beforePut + 300000000 < x.earlier.rootIssued + 900000000)
    (append : x.earlier.beforeAppend + 300000000 < x.earlier.rootIssued + 900000000)
    (current : x.earlier.planned = x.earlier.refreshed)
    (clean : x.earlier.sketchDrops = [])
    (debt : Nat) (jobs : List Job) (done : covered jobs = true) : Result x t debt jobs := by
  refine complete x t ?_ issued checked debt jobs done
  refine ⟨?_, bounded, put, append, current, clean⟩
  rw [issued, checked]
  exact t.margin_ok

/-- Reacquire two live grants on the table writer’s database.
The projection to a stream number is supplied by the deployment. -/
theorem live_groups (t : TableCommit.First x.oldDigest)
    (stream : Compose.DatabaseId → Nat) (db : stream t.work.db = x.db)
    (samples : ServingAuthority.Samples)
    (grant : samples.grants 9 = t.work.current)
    (seat : samples.occupant 9 t.work.db ⟨0, 2⟩ 2 = FrozenPredecessor.writer)
    (pub : ServingAuthority.Live samples t.work.db 1)
    (cov : ServingAuthority.Live samples t.work.db 2)
    (f : RootAppend.Fences x.earlier)
    (debt : Nat) (jobs : List Job) (done : covered jobs = true) :
    ServingAuthority.Live samples t.work.db 0 ∧
    (root x).sections x.earlier [] debt jobs =
      [(pub.reserve.window.position,
        (request (stream t.work.db) x.mark x.oldDigest x.hash x.enc).publish),
       (cov.reserve.window.position, .cover (root x).id pub.reserve.window.position)] := by
  refine ⟨t.live samples grant seat, ?_⟩
  rw [db]
  exact (RootAppend.quiet (root x) x.tag (initial R) x.earlier f debt jobs done
    pub.reserve cov.reserve).1

/-- Neither emitted section determines even the clipped masking field.
The put needs its actual last_masking sample, distinct from the erase mark. -/
theorem masking_pair :
    let a := request x.db 5 x.oldDigest x.hash x.enc
    let b := request x.db 6 x.oldDigest x.hash x.enc
    a.publish = b.publish ∧ a.cover = b.cover ∧ a.header.mask ≠ b.header.mask :=
  ⟨rfl, rfl, (by decide : (5 : Nat) ≠ 6)⟩

end

end RTDB.System.Multi.FirstPublication
