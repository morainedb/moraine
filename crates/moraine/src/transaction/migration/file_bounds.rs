//! Bounded backfill of the per-file column bound entries.

use std::ops::Bound;

use futures::{FutureExt, future::BoxFuture};

use super::{MigrationUnit, StepOutcome, StepProgress, file_major};
use crate::{
    Error, MemoryReservation, Result,
    store::{
        StagedBytes,
        handle::ScanShape,
        key::{EntityKey, EntityKind, current_entity_kind_prefix},
    },
    transaction::{
        file_bounds::{self, ColumnTypes},
        session::CommitSession,
    },
};

pub(super) const MIGRATION: MigrationUnit = MigrationUnit {
    name: "index-file-column-bounds",
    from_format: 14,
    to_format: 15,
    step,
};

fn step<'a>(session: &'a CommitSession, cursor: &'a [u8]) -> BoxFuture<'a, Result<StepOutcome>> {
    async move {
        let prefix = current_entity_kind_prefix(EntityKind::FileColumnStats);
        if !cursor.is_empty() && !cursor.starts_with(&prefix) {
            return Err(Error::Corruption(
                "invalid file-bound migration cursor".into(),
            ));
        }
        let lower = cursor
            .strip_prefix(prefix.as_slice())
            .map_or(Bound::Unbounded, |suffix| Bound::Excluded(suffix.to_vec()));
        let mut rows = session
            .handle()
            .scan_prefix(
                prefix.clone(),
                (lower, Bound::<Vec<u8>>::Unbounded),
                ScanShape::bounded().reuse_only(),
            )
            .await?;

        let mut staged = StagedBytes::default();
        let mut types = ColumnTypes::of_writes(&[])?;
        let mut last = None;
        for _ in 0..256 {
            let Some(row) = rows.next().await? else { break };
            // The source rows predate the column-major rekey, so their ids
            // read in the order that writer stored them.
            let Some(suffix) = row.key.strip_prefix(prefix.as_slice()) else {
                return Err(Error::Corruption(
                    "invalid file-bound migration source".into(),
                ));
            };
            let (table_id, data_file_id, column_id, None) = file_major::ids(suffix)? else {
                return Err(Error::Corruption(
                    "invalid file-bound migration source".into(),
                ));
            };
            let entity = EntityKey::FileColumnStats {
                table_id,
                column_id,
                data_file_id,
            };
            let _memory = MemoryReservation::reserve(
                (row.value.len() as u64)
                    .saturating_mul(4)
                    .saturating_add(256),
            )?;

            if let Some(column_type) = types.stored(session, table_id, column_id).await? {
                for key in file_bounds::entries(entity, &row.value, &column_type)?
                    .into_iter()
                    .flatten()
                {
                    let key = key.encode();
                    staged.add(key.len(), 0);
                    session.put(key, [])?;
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
