"""Mutations of the production directory readers and writers."""

from shell_tests.base import ShellCase


class AlignedDirectoryTests(ShellCase):
    def test_wire_order_and_aligned_base_are_preserved(self):
        for law, original, mutant in (
            ("frame errors retain the refusal variant", "invalid aligned frame ({self:?})", "invalid aligned frame"),
            ("header validation receives the original frame alignment and exact magic",
             "bytes.first_chunk::<8>() == Some(MAGIC)", "true"),
            ("header validation receives the original frame alignment and exact magic",
             "bytes.as_ptr().align_offset(8)", "0"),
            ("directory words borrow four bytes and decode little endian", "u32::from_le_bytes(field)", "u32::from_be_bytes(field)"),
            ("the four offsets are read in wire order", "word(entry, 8)?, word(entry, 12)?", "word(entry, 12)?, word(entry, 8)?"),
            ("the parser lends the original frame only after validating the advertised count",
             "layout::check_directory(bytes, count)?;", "layout::check_directory(bytes, 0)?;"),
            ("each directory entry starts after the preceding epoch and ends within the same frame",
             "match read_entry(bytes, cursor, fields)", "match read_entry(bytes, HEADER, fields)"),
            ("each directory entry starts after the preceding epoch and ends within the same frame",
             "aligned_step::consumed(cursor, bytes.len())", "aligned_step::consumed(cursor, cursor)"),
            ("the reader passes exactly the checked slice to the offsets reader",
             "let entry = &bytes[at..end];", "let entry = &bytes[..end];"),
            ("the borrowed row exposes the same index and all four original slices",
             "layout::borrow_row(self.bytes, self.count, index)?", "layout::borrow_row(self.bytes, self.count, 0)?"),
            ("the borrowed row exposes the same index and all four original slices",
             "epoch: epoch.try_into().ok()?", "epoch: label.try_into().ok()?"),
            ("the writer addresses the same entry relative to the aligned base",
             "self.storage.get_mut(self.start..)", "self.storage.get_mut(0..)"),
            ("the writer addresses the same entry relative to the aligned base",
             "slot.copy_from_slice(&offset.to_le_bytes());", "slot.copy_from_slice(&offset.to_be_bytes());"),
            ("only a zero row count is empty", "self.count == 0", "self.count <= 1"),
            ("iteration visits each advertised row in order", "self.row(i).expect", "self.row(0).expect"),
            ("the infallible builder passes every row to the checked builder", "self.try_build(rows.map(Ok))", "self.try_build(rows.skip(1).map(Ok))"),
            ("the header and directory each use four words", "const ENTRY: usize = 16;", "const ENTRY: usize = 12;"),
        ):
            self.check_rejected_replacements("aligned-directory", law, original, (mutant,))
