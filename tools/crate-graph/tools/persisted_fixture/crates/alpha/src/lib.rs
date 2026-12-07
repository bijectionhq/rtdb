mod metrics;

pub const OP_V1_ID: SchemaId = SchemaId([1; 32]);
pub const OP_V2_ID: SchemaId = SchemaId([2; 32]);

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    PutDocs,
    #[serde(rename = "erase")]
    Delete { id: u64 },
    #[serde(skip)]
    Internal,
}

impl Schema for Op {
    const NAME: &'static str = "alpha.v1.Op";
    const ID: SchemaId = OP_V1_ID;
    const ANCESTORS: &'static [Ancestor<Self>] = &[];

    fn encode(&self) -> Result<Vec<u8>> { Ok(Vec::new()) }
    fn try_decode(_bytes: &[u8]) -> Result<Self> { Ok(Op::PutDocs) }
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
