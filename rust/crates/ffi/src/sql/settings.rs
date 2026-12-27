//! What the typed messages of `rtdb.session.v1` say to a session, in the session's own types.
#![forbid(unsafe_code)]

use rtdb_session::{settings::SettingsUpdate, txn::{ClientKey, TxnCharacteristics}};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_wire::session::v1 as wire;

/// The settings that a message states. Its database is not among them, because the caller resolves it to a catalog.
pub(super) fn update(settings: wire::Settings) -> Result<SettingsUpdate> {
    let mut update = SettingsUpdate {
        timezone: settings.timezone,
        search_path: settings.search_path,
        default_read_only: settings.default_read_only,
        application_name: settings.application_name,
        user_gucs: settings.user_gucs.into_iter().collect(),
        ..SettingsUpdate::default()
    };
    if let Some(timeout) = settings.statement_timeout {
        update = update.with_timeout_parts(timeout.seconds, timeout.nanos)?;
    }
    if let Some(clock) = settings.pinned_clock {
        update = update.with_clock_parts(clock.seconds, clock.nanos)?;
    }
    Ok(update)
}

/// The access that a message declares for a transaction. One that declares none is refused.
pub(super) fn characteristics(declared: wire::TxnCharacteristics) -> Result<TxnCharacteristics> {
    use wire::txn_characteristics::Access;
    match declared.access {
        Some(Access::ReadOnly(_)) => Ok(TxnCharacteristics::ReadOnly),
        Some(Access::ReadWrite(write)) => {
            let key = write.key.map(|key| ClientKey::until(Timestamp(key.horizon_micros), &key.key_nonce)).transpose()?;
            Ok(TxnCharacteristics::ReadWrite { key })
        }
        None => Err(Anomaly::from_code(
            rtdb_session::errors::MISSING_ACCESS_MODE, "TxnCharacteristics requires read_only or read_write",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_states_every_field_and_refuses_a_malformed_duration_or_clock() {
        let stated = update(wire::Settings {
            timezone: Some("Europe/Paris".into()),
            search_path: vec!["app".into()],
            default_read_only: Some(true),
            statement_timeout: Some(prost_types::Duration { seconds: 2, nanos: 1 }),
            pinned_clock: Some(prost_types::Timestamp { seconds: 0, nanos: 7_000 }),
            application_name: Some("app".into()),
            user_gucs: [("datestyle".to_owned(), "ISO".to_owned())].into(),
            ..Default::default()
        }).unwrap();
        assert_eq!(stated, SettingsUpdate {
            timezone: Some("Europe/Paris".into()),
            search_path: vec!["app".into()],
            default_read_only: Some(true),
            statement_timeout: Some(std::time::Duration::new(2, 1)),
            pinned_clock: Some(Timestamp(7)),
            application_name: Some("app".into()),
            user_gucs: [("datestyle".to_owned(), "ISO".to_owned())].into(),
        });
        let timeout = prost_types::Duration { seconds: -1, nanos: 0 };
        assert!(update(wire::Settings { statement_timeout: Some(timeout), ..Default::default() }).is_err());
        let clock = prost_types::Timestamp { seconds: 0, nanos: -1 };
        assert!(update(wire::Settings { pinned_clock: Some(clock), ..Default::default() }).is_err());
    }

    #[test]
    fn a_transaction_without_an_access_mode_is_refused() {
        let refused = characteristics(wire::TxnCharacteristics { access: None }).unwrap_err();
        assert_eq!(refused.code, rtdb_session::errors::MISSING_ACCESS_MODE);
    }
}
