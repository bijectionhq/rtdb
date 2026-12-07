pub fn rows() -> Vec<CatalogMetric> {
    vec![CatalogMetric::Counter { name: "alpha.requests.total".into() }]
}
