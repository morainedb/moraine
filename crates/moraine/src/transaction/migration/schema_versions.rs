//! Backfills schema-version keys from surviving snapshot records.

use std::ops::Bound;

use futures::{FutureExt, future::BoxFuture};

use super::{MigrationUnit, StepOutcome, StepProgress};
use crate::{
    Error, MemoryReservation, Result,
    store::{
        StagedBytes,
        handle::ScanShape,
        key::{Key, Subspace, subspace_prefix},
        proto::{SchemaVersionValue, SnapshotValue},
        value,
    },
    transaction::{commit::FORMAT_WITH_COMPLETE_SCHEMA_VERSIONS, session::CommitSession},
};

pub(super) const MIGRATION: MigrationUnit = MigrationUnit {
    name: "backfill-schema-versions",
    from_format: 13,
    to_format: FORMAT_WITH_COMPLETE_SCHEMA_VERSIONS,
    step,
};

fn step<'a>(session: &'a CommitSession, cursor: &'a [u8]) -> BoxFuture<'a, Result<StepOutcome>> {
    async move {
        if !cursor.is_empty() && !matches!(Key::decode(cursor)?, Key::Snapshot { .. }) {
            return Err(Error::Corruption(
                "invalid schema-version migration cursor".into(),
            ));
        }
        let prefix = subspace_prefix(Subspace::Snapshot);
        let lower = cursor
            .strip_prefix(prefix.as_slice())
            .map_or(Bound::Unbounded, |suffix| Bound::Excluded(suffix.to_vec()));
        let mut rows = session
            .handle()
            .scan_prefix(
                prefix,
                (lower, Bound::<Vec<u8>>::Unbounded),
                ScanShape::bounded().reuse_only(),
            )
            .await?;
        let mut staged = StagedBytes::default();
        let mut last = None;
        for _ in 0..256 {
            let Some(row) = rows.next().await? else { break };
            let Key::Snapshot { snapshot_id } = Key::decode(&row.key)? else {
                return Err(Error::Corruption(
                    "invalid schema-version migration source".into(),
                ));
            };
            let _memory = MemoryReservation::reserve(
                (row.value.len() as u64)
                    .saturating_mul(8)
                    .saturating_add(256),
            )?;
            let mut snapshot: SnapshotValue = value::decode_value(&row.value)?;
            if snapshot.snapshot_id != snapshot_id {
                return Err(Error::Corruption(
                    "snapshot id differs from its migration key".into(),
                ));
            }
            snapshot.schema_changed_table_ids.sort_unstable();
            snapshot.schema_changed_table_ids.dedup();
            let bytes = value::encode_value(&SchemaVersionValue {
                schema_version: snapshot.schema_version,
            });
            for table_id in snapshot.schema_changed_table_ids {
                let key = Key::SchemaVersion {
                    table_id,
                    begin_snapshot: snapshot_id,
                }
                .encode();
                if session.handle().get(&key).await?.is_none() {
                    staged.add(key.len(), bytes.len());
                    session.put(key, &bytes)?;
                }
            }
            last = Some(row.key.to_vec());
            if staged.0 >= 1024 * 1024 {
                break;
            }
        }
        Ok(last.map(|cursor| StepProgress { cursor, staged }))
    }
    .boxed()
}
