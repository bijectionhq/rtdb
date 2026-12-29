use serde::{Deserialize, Serialize};

/// A stored row with a cell that cannot be read, by its page in the file and its internal id.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnjudgedRow {
    pub page: u64,
    pub iid: String,
    /// The column of the cell. Without one the cell is that of the row's units.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    /// Where the cell lies if not in this file: another version of the row, which the index entries are made of too.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elsewhere: Option<String>,
}

/// The row and its cell, as the refusal and the operator's report name them.
impl std::fmt::Display for UnjudgedRow {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "the row {}, whose ", self.iid)?;
        match &self.column { Some(column) => write!(formatter, "column {column}")?, None => formatter.write_str("units")? }
        if let Some(place) = &self.elsewhere { write!(formatter, " of another version in {place}")?; }
        formatter.write_str(" cannot be read")
    }
}
