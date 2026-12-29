//! The look at one standing record with the caller's own AWS credentials.

use bijection_object_store::{Objects, s3::S3Objects};
use rtdb_cell_registers::records::StandingRecord;
use rtdb_cell_registers::standing::{Standing, TerminalDecision};
use rtdb_effects::Effects;
use rtdb_head_look::{AskedHead, BirthLook, HeadEnd, HeadReader, Looked, SeenHead, look, look_at_birth, told_end::{EndPlace, NamedPlace}};
use rtdb_identity_aws::network::{AwsService, AwsSettings, sdk_config};
use rtdb_storage_encoding::{coord::DatabaseId, ordered_hex::hex_bytes};
use rtdb_store::register::{Cell, Db};
use rtdb_value::error::Result;

use crate::secret::Environment;

#[path = "head_look_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_look_step;
use head_look_step as step;

/// Reads the standing record of `asked` from the cell's registers bucket `bucket` in `region`. It uses the AWS settings of
/// `environment`, takes no configuration of a deployment and needs `s3:GetObject` on the one key.
///
/// It asks no keeper. No writer acknowledges a commit after the cell recorded an end, so a recorded end needs no second
/// witness. A record that says the database lives permits nothing.
pub async fn look_at_head(
    bucket: &str, region: &str, asked: &AskedHead, named: NamedPlace, environment: &Environment, effects: &Effects,
) -> Result<Looked> {
    let (target, asked, head_version, position) = step::head_request(bucket, region, asked, named.head_version, named.position);
    let reader = StandingObjects(registers(target, environment, effects).await?);
    Ok(look(&reader, asked, NamedPlace { head_version, position }).await)
}

/// Reads the signed birth of `asked` from the same key with the same right ([`look_at_head`]).
pub async fn look_at_signed_birth(
    bucket: &str, region: &str, asked: &AskedHead, environment: &Environment, effects: &Effects,
) -> Result<BirthLook> {
    let (target, asked) = step::birth_request(bucket, region, asked);
    let reader = StandingObjects(registers(target, environment, effects).await?);
    Ok(look_at_birth(&reader, asked).await)
}

async fn registers(target: step::Target<'_>, environment: &Environment, effects: &Effects) -> Result<S3Objects> {
    let settings = AwsSettings::decode(|name| step::setting(environment.get(name).map(|s| (s, s.len()))).map(str::to_owned));
    let (settings, target) = step::decoded(settings, target)?;
    let (aws, target) = step::bound(super::bind_aws(&settings, effects).await, target)?;
    let (scope, bucket) = step::scoped(aws.scope(AwsService::S3 { bucket: target.bucket }, target.region), target)?;
    Ok(S3Objects::new(aws_sdk_s3::Client::new(&sdk_config(&scope)), bucket, std::sync::Arc::clone(effects.monotonic())))
}

struct StandingObjects<O>(O);

impl<O: Objects> StandingObjects<O> {
    async fn record(&self, asked: &AskedHead) -> std::result::Result<StandingRecord, String> {
        let database = asked.database();
        let db = Db(database.db);
        let key = StandingRecord::object_key(&Cell::new(database.cell.as_str()), db).map_err(|error| error.to_string())?;
        let bytes = step::record_bytes(self.0.get(key.as_str()).await).map_err(|error| match error {
            step::ReadError::Missing => "The cell has no record of this database".to_owned(),
            step::ReadError::Failed(error) => format!("{error:?}"),
        })?;
        StandingRecord::from_object(db, &bytes).map_err(|error| error.to_string())
    }
}

fn state(standing: Standing) -> step::State<uuid::Uuid> {
    match standing {
        Standing::Live { .. } => step::State::Live,
        Standing::Ended(TerminalDecision::Unborn) => step::State::Unborn,
        Standing::Ended(TerminalDecision::Dropped { end_position }) => step::State::Dropped(end_position),
        Standing::Ended(TerminalDecision::Sealed { end_position, .. }) => step::State::Sealed(end_position),
        Standing::Ended(TerminalDecision::Lost { successor, end_position }) => step::State::Lost(end_position, successor),
    }
}

fn seen(record: &StandingRecord) -> Result<SeenHead> {
    let step::Head::Settled { version, position, end } = step::head_place(record.revision(), state(record.standing()?)) else {
        return Ok(SeenHead::Unborn);
    };
    let order = step::shown_order(record.end_order().map(|order| order.shown()))?;
    Ok(SeenHead::Settled {
        at: EndPlace { head_version: version, position },
        end: end.map(|end| match end {
            step::End::Dropped => HeadEnd::Dropped,
            step::End::Decided => HeadEnd::Decided,
            step::End::Lost(successor) => HeadEnd::Lost { successor: Some(DatabaseId::from(successor)) },
        }),
        order: order.map(|order| hex_bytes(order.bytes())),
    })
}

fn birth_report(record: &StandingRecord) -> Result<BirthLook> {
    Ok(match step::birth_evidence(state(record.standing()?), record.birth()) {
        step::Birth::NeverBorn => BirthLook::NeverBorn,
        step::Birth::Signed(signed) => BirthLook::Signed(bytes::Bytes::copy_from_slice(signed)),
        step::Birth::Unsigned => BirthLook::Unsigned,
    })
}

impl<O: Objects> HeadReader for StandingObjects<O> {
    async fn root(&self, asked: &AskedHead) -> std::result::Result<SeenHead, String> {
        seen(&self.record(asked).await?).map_err(|error| error.to_string())
    }

    async fn birth(&self, asked: &AskedHead) -> BirthLook {
        match self.record(asked).await.and_then(|record| birth_report(&record).map_err(|error| error.to_string())) {
            Ok(report) => report,
            Err(because) => BirthLook::Unreadable { because },
        }
    }
}
