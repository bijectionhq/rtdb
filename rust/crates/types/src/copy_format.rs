use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CopyFormat { TransitJson, TransitMsgpack, ArrowFile, ArrowStream }

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CopyOutFormat { ArrowStream, HistoryLabelDictionaryV1 }
