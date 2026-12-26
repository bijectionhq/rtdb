include!(concat!(env!("OUT_DIR"), "/rtdb.data.v1.rs"));

/// A hold's id tells that a person is under a hold, so a reply logged whole prints none.
impl std::fmt::Debug for held_losses::Loss {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Loss").field("kind", &self.kind).field("versions", &self.versions).finish_non_exhaustive()
    }
}
