use super::{TimeRefusal, TimeReq, assign};

#[test]
fn system_time_agrees_with_the_lean_reference_trace() {
    let input = match std::env::var_os("RTDB_TEMPORAL_TRACE") {
        Some(path) => std::fs::read_to_string(path).unwrap(),
        None => include_str!("../../../../../verification/rtdb/RTDB/Repr/fixtures/temporal.tsv").to_string(),
    };
    assert!(input.starts_with("temporal-v2\n"));

    let time = |field: &str| field.parse::<i64>().unwrap();
    let refusal = |field, predecessor: Option<i64>| match field {
        "predecessor" => TimeRefusal::NotAfterPredecessor { predecessor: predecessor.unwrap() },
        "lead" => TimeRefusal::LeadsTooFar,
        "exhausted" => TimeRefusal::Exhausted,
        _ => panic!("unknown time refusal {field}"),
    };
    let mut cases = 0;
    for line in input.lines().filter(|line| line.starts_with("time\t")) {
        let fields: Vec<_> = line.split('\t').collect();
        let [
            "time",
            previous,
            kind,
            supplied,
            observed,
            lead,
            outcome @ ..,
        ] = fields.as_slice()
        else {
            panic!("malformed time trace {line}");
        };
        let previous = (*previous != "-").then(|| time(previous));
        let lead = (*lead != "-").then(|| lead.parse::<u64>().unwrap());
        let observed = time(observed);
        let request = match *kind {
            "observed" => TimeReq::Observed(observed),
            "hint" => TimeReq::Hint {
                hint: time(supplied),
                observed,
            },
            "explicit" => TimeReq::Explicit {
                requested: time(supplied),
                observed,
            },
            _ => panic!("unknown time request {line}"),
        };
        let explicit = matches!(request, TimeReq::Explicit { .. });
        let result = assign(lead, previous, request);
        match outcome {
            ["committed", assigned] => assert_eq!(result, Ok(time(assigned)), "{line}"),
            ["aborted", assigned, reason] => {
                assert!(explicit, "{line}");
                assert_eq!(result, Err(refusal(reason, previous)), "{line}");
                assert_eq!(
                    assign(lead, previous, TimeReq::Observed(observed)),
                    Ok(time(assigned)),
                    "{line}"
                );
            }
            ["refused", reason] => {
                let selected = if explicit && result.is_err() {
                    assign(lead, previous, TimeReq::Observed(observed))
                } else {
                    result
                };
                assert_eq!(selected, Err(refusal(reason, previous)), "{line}");
            }
            _ => panic!("unknown time outcome {line}"),
        }
        cases += 1;
    }
    assert_eq!(cases, 16);
}
