mod metrics;

pub const FORMAT_VERSION: u32 = 7;

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    PutDocs,
    #[serde(rename = "erase")]
    Delete { id: u64 },
    #[serde(skip)]
    Internal,
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum Loose { A(u8), B(String) }

#[derive(Deserialize)]
pub struct Config {
    #[serde(rename = "storeRoot", alias = "store_root")]
    store_root: String,
}

#[derive(prost::Message)]
pub struct Frame {
    #[prost(uint64, tag = "1")]
    seq: u64,
    #[prost(bytes = "vec", tag = "3")]
    body: Vec<u8>,
}

pub fn root_key(db: &str) -> String { format!("roots/{db}") }

pub fn refuse() -> Anomaly { Anomaly::incorrect("rtdb.alpha/refused", "no") }

#[cfg(test)]
mod tests {
    #[derive(Serialize)]
    enum OnlyInTests { Ghost }

    fn t() { Anomaly::incorrect("rtdb.alpha/test-only", format!("tmp/{x}")); }
}
