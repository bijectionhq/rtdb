use std::io::{self, ErrorKind, IoSlice, Write};

pub(crate) fn write_all_vectored(writer: &mut impl Write, mut remaining: &mut [IoSlice<'_>]) -> io::Result<()> {
    while !remaining.is_empty() {
        match writer.write_vectored(&remaining[..remaining.len().min(1024)]) {
            Ok(0) => return Err(io::Error::new(ErrorKind::WriteZero, "failed to write whole buffer")),
            Ok(written) => IoSlice::advance_slices(&mut remaining, written),
            Err(error) if error.kind() == ErrorKind::Interrupted => (),
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
