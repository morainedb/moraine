//! Stores as older binaries left them, which is what a migration test
//! starts from. Every catalog open refuses a store below this binary's
//! floor, so the stamp goes on through the open the migrate verb uses:
//! the one open that does not check.

use std::sync::Arc;

use object_store::ObjectStore;
use slatedb::{Db, IsolationLevel};

use super::{MigrationUnit, delete_targets, file_bounds, names, orphan_deletion, schema_versions};
use crate::{
    CatalogOptions, Error, Result,
    store::{
        handle::{ReadHandle, ScanShape},
        key::{Key, Subspace, SysKey, subspace_prefix},
        proto, read, value,
    },
};

/// The unit that fills each subspace, by the newest format it runs from: a
/// store stamped at or below that format holds none of the subspace's
/// rows. A unit that fills no subspace of its own is absent here.
const FILLED_BY: [(&MigrationUnit, Subspace); 5] = [
    (&names::COMMIT_LOG, Subspace::Name),
    (&delete_targets::MIGRATION, Subspace::DeleteTarget),
    (&orphan_deletion::MIGRATION, Subspace::OrphanDeletion),
    (&schema_versions::MIGRATION, Subspace::SchemaVersion),
    (&file_bounds::MIGRATION, Subspace::FileBound),
];

/// Rewrites the store `options` names to look as a binary at
/// `format_version` left it: that format's stamp over the one standing,
/// and no rows in the subspaces that format did not fill. The commit log's
/// own origin survives, since the older binary would have written it too.
///
/// A log-backed store has its tail folded in first: the stamp goes
/// straight into the store, so what the log still holds would otherwise
/// land on top of it.
pub(crate) async fn stamp(
    object_store: Arc<dyn ObjectStore>,
    options: &CatalogOptions,
    format_version: u64,
) -> Result<()> {
    let (db, log) = crate::catalog::handle::migration_store::open(object_store, options).await?;
    let rewritten = async {
        if let Some(log) = &log {
            log.store.fold_tail().await?;
        }
        rewrite(&db, format_version).await
    }
    .await;
    let closed = match log {
        Some(log) => log.store.close().await,
        None => db.close().await.map_err(Error::from),
    };
    rewritten?;
    closed
}

async fn rewrite(db: &Db, format_version: u64) -> Result<()> {
    let tx = db.begin(IsolationLevel::Snapshot)?;
    let standing = read::read_format(ReadHandle::Tx(&tx))
        .await?
        .ok_or_else(|| Error::Corruption("fixture store carries no format".into()))?;
    tx.put(
        Key::Sys(SysKey::Format).encode(),
        value::encode_value(&proto::FormatValue {
            format_version,
            writer_version: "legacy".into(),
            commit_log_batch_origin: standing.commit_log_batch_origin,
        }),
    )?;

    for (unit, subspace) in FILLED_BY {
        if format_version > unit.from_format {
            continue;
        }
        let mut rows = ReadHandle::Tx(&tx)
            .scan_prefix(
                subspace_prefix(subspace),
                ..,
                ScanShape::bounded().reuse_only(),
            )
            .await?;
        let mut keys = Vec::new();
        while let Some(row) = rows.next().await? {
            keys.push(row.key.to_vec());
        }
        for key in keys {
            tx.delete(key)?;
        }
    }

    if let Some(durable) = tx.commit().await? {
        durable.await_durable().await?;
    }
    Ok(())
}
