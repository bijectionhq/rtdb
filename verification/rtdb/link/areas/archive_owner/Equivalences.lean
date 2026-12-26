import RTDB.Link.Generated
import RTDB.Cell.ArchiveOwner

namespace RTDB.Link.archive_owner

open RTDB.Cell

theorem link_owns_archive (owner home : Nat) :
    owns_archive owner home ↔ ArchiveOwner.owns owner home := by
  simp [owns_archive, ArchiveOwner.owns]

theorem link_owns_counter (owner home requested database : Nat) :
    owns_counter owner home requested database ↔ ArchiveOwner.counterOwner owner home requested database := by
  simp [owns_counter, ArchiveOwner.counterOwner, link_owns_archive]

theorem link_installed_revision (hot : Bool) (revision : Nat) :
    installed_revision hot revision = ArchiveOwner.installed hot revision := by
  cases hot <;> simp [installed_revision, ArchiveOwner.installed]

#print axioms link_owns_archive
#print axioms link_owns_counter
#print axioms link_installed_revision

end RTDB.Link.archive_owner
