//! OTLP metrics v1. Field numbers and scalar wire types follow metrics.proto and metrics_service.proto.
use crate::metrics::trace::{OtlpInstrumentationScope, OtlpKeyValue, OtlpResource};
use prost::{Message, Oneof};

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpExportMetricsRequest {
    #[prost(message, repeated, tag = "1")]
    pub resources: Vec<OtlpResourceMetrics>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpResourceMetrics {
    #[prost(message, required, tag = "1")]
    pub resource: OtlpResource,
    #[prost(message, repeated, tag = "2")]
    pub scopes: Vec<OtlpScopeMetrics>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpScopeMetrics {
    #[prost(message, required, tag = "1")]
    pub scope: OtlpInstrumentationScope,
    #[prost(message, repeated, tag = "2")]
    pub metrics: Vec<OtlpMetric>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpMetric {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "3")]
    pub unit: String,
    #[prost(oneof = "OtlpMetricData", tags = "5, 7, 9, 11")]
    pub data: Option<OtlpMetricData>,
}

#[derive(Clone, PartialEq, Oneof)]
pub(super) enum OtlpMetricData {
    #[prost(message, tag = "5")]
    Gauge(OtlpGauge),
    #[prost(message, tag = "7")]
    Sum(OtlpSum),
    #[prost(message, tag = "9")]
    Histogram(OtlpHistogram),
    #[prost(message, tag = "11")]
    Summary(OtlpSummary),
}

pub(super) const CUMULATIVE: i32 = 2;

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpGauge {
    #[prost(message, repeated, tag = "1")]
    pub points: Vec<OtlpNumberPoint>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpSum {
    #[prost(message, repeated, tag = "1")]
    pub points: Vec<OtlpNumberPoint>,
    #[prost(int32, tag = "2")]
    pub temporality: i32,
    #[prost(bool, tag = "3")]
    pub monotonic: bool,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpNumberPoint {
    #[prost(message, repeated, tag = "7")]
    pub attributes: Vec<OtlpKeyValue>,
    #[prost(fixed64, tag = "2")]
    pub start: u64,
    #[prost(fixed64, tag = "3")]
    pub time: u64,
    // OTLP oneof as_double must be present even for zero.
    #[prost(double, required, tag = "4")]
    pub value: f64,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpHistogram {
    #[prost(message, repeated, tag = "1")]
    pub points: Vec<OtlpHistogramPoint>,
    #[prost(int32, tag = "2")]
    pub temporality: i32,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpHistogramPoint {
    #[prost(message, repeated, tag = "9")]
    pub attributes: Vec<OtlpKeyValue>,
    #[prost(fixed64, tag = "2")]
    pub start: u64,
    #[prost(fixed64, tag = "3")]
    pub time: u64,
    #[prost(fixed64, tag = "4")]
    pub count: u64,
    #[prost(double, required, tag = "5")]
    pub sum: f64,
    #[prost(fixed64, repeated, tag = "6")]
    pub buckets: Vec<u64>,
    #[prost(double, repeated, tag = "7")]
    pub bounds: Vec<f64>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpSummary {
    #[prost(message, repeated, tag = "1")]
    pub points: Vec<OtlpSummaryPoint>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpSummaryPoint {
    #[prost(message, repeated, tag = "7")]
    pub attributes: Vec<OtlpKeyValue>,
    #[prost(fixed64, tag = "2")]
    pub start: u64,
    #[prost(fixed64, tag = "3")]
    pub time: u64,
    #[prost(fixed64, tag = "4")]
    pub count: u64,
    #[prost(double, tag = "5")]
    pub sum: f64,
    #[prost(message, repeated, tag = "6")]
    pub quantiles: Vec<OtlpQuantile>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpQuantile {
    #[prost(double, tag = "1")]
    pub quantile: f64,
    #[prost(double, tag = "2")]
    pub value: f64,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpExportMetricsResponse {
    #[prost(message, optional, tag = "1")]
    pub partial_success: Option<OtlpExportMetricsPartialSuccess>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct OtlpExportMetricsPartialSuccess {
    #[prost(int64, tag = "1")]
    pub rejected_data_points: i64,
    #[prost(string, tag = "2")]
    pub error_message: String,
}
