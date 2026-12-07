use std::sync::Arc;

use async_trait::async_trait;
use rtdb_plan::Expr;
use rtdb_value::{error::Result, value::Value};

/// Evaluates an expression with no column references, such as a literal or a bound parameter.
#[async_trait]
pub trait ConstantEvaluator: Send + Sync {
    async fn constant(&self, expression: &Expr) -> Result<Option<Value>>;

    /// The query a constant expression holds, tokenised by `analyzer`.
    async fn search_query(&self, expression: &Expr, analyzer: rtdb_text::Analyzer) -> Result<Option<Arc<PreparedSearchQuery>>> {
        Ok(match self.constant(expression).await? {
            Some(Value::Utf8(text)) => Some(Arc::new(PreparedSearchQuery::new(text, analyzer))),
            _ => None,
        })
    }
}

pub struct PreparedSearchQuery {
    text: String,
    query: Arc<rtdb_text::Query>,
    scorer: std::sync::OnceLock<Arc<rtdb_text::Scorer>>,
}

impl PreparedSearchQuery {
    pub fn new(text: String, analyzer: rtdb_text::Analyzer) -> Self {
        let query = Arc::new(rtdb_text::Query::analyzed(analyzer, &text));
        Self { text, query, scorer: Default::default() }
    }

    pub fn text(&self) -> &str { &self.text }

    pub fn query(&self) -> &rtdb_text::Query { &self.query }

    pub fn parsed(&self) -> Arc<rtdb_text::Query> { Arc::clone(&self.query) }

    pub fn scorer(&self) -> &Arc<rtdb_text::Scorer> {
        self.scorer.get_or_init(|| Arc::new(rtdb_text::Scorer::new(self.query.as_ref().clone(), rtdb_text::Statistics::Unit)))
    }
}

/// MATCH on the rows of one data file, by page and row within the page: `None` where the column is null or absent, as MATCH is.
pub trait FileMatches: Send + Sync {
    fn value(&self, page: usize, row: usize) -> Result<Option<bool>>;
}

/// The values of a MATCH the scan evaluates, on every row of some of the data files it reads, by the file's object key.
#[derive(Default)]
pub struct MatchAnswers { files: std::collections::BTreeMap<String, Arc<dyn FileMatches>> }

impl MatchAnswers {
    pub fn insert(&mut self, data_file: &rtdb_blob::key::ObjectKey, matches: Arc<dyn FileMatches>) { self.files.insert(data_file.as_str().to_string(), matches); }
    pub fn file(&self, data_file: &rtdb_blob::key::ObjectKey) -> Option<&Arc<dyn FileMatches>> { self.files.get(data_file.as_str()) }
    pub fn is_empty(&self) -> bool { self.files.is_empty() }
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Arc<dyn FileMatches>)> { self.files.iter().map(|(key, matches)| (key.as_str(), matches)) }
}
