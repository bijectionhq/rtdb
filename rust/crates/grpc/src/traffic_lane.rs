//! A request can name one traffic lane. Absence alone selects the default.

use rtdb_budget::traffic_lane::TrafficLane;
use rtdb_domain::traffic_lane::HEADER as TRAFFIC_LANE_HEADER;
use tonic::metadata::MetadataMap;

use crate::traffic_lane_step as step;

pub fn parse(metadata: &MetadataMap) -> Result<TrafficLane, &'static str> {
    let mut values = metadata.get_all(TRAFFIC_LANE_HEADER).iter();
    let first = values.next();
    let lane = first.and_then(|value| value.to_str().ok()).and_then(TrafficLane::parse);
    let told = match (first.is_some(), values.next().is_some()) {
        (false, _) => step::Values::None,
        (true, false) => step::Values::One,
        (true, true) => step::Values::More,
    };
    match (step::lane_named(told, lane.is_some()), lane) {
        (step::LaneNamed::Interactive, _) => Ok(TrafficLane::Interactive),
        (step::LaneNamed::Named, Some(lane)) => Ok(lane),
        _ => Err("traffic lane metadata must name one known lane"),
    }
}

#[cfg(test)]
#[test]
fn one_lane_or_the_interactive_default() {
    let mut headers = MetadataMap::new();
    assert_eq!(parse(&headers), Ok(TrafficLane::Interactive));
    headers.insert(TRAFFIC_LANE_HEADER, "BuLk".parse().unwrap());
    assert_eq!(parse(&headers), Ok(TrafficLane::Bulk));
    headers.append(TRAFFIC_LANE_HEADER, "bulk".parse().unwrap());
    assert!(parse(&headers).is_err());
    headers.insert(TRAFFIC_LANE_HEADER, "urgent".parse().unwrap());
    assert!(parse(&headers).is_err());
}
