//! Durable orphan-deletion reservations and publication validation.

#[cfg(test)]
use std::sync::Arc;

use crate::{
    Catalog, Error, MemoryReservation, Result,
    store::{
        handle::ReadHandle,
        key::{EntityKind, current_entity_kind_prefix},
        proto::{DataFileValue, DeleteFileValue},
        read, value,
    },
    transaction::commit::{self, StagedWrite},
};

mod paths;
mod references;
#[cfg(test)]
mod tests;

impl Catalog {
    /// Durably reserves unreferenced candidate paths for orphan deletion.
    /// Only the returned subset may be deleted. Reserved paths can never be
    /// published again; retries return still-unreferenced reserved paths.
    ///
    /// # Errors
    /// Returns an error for an older format, an invalid path, or a failed
    /// commit. An error authorizes no physical deletion.
    ///
    /// # Examples
    /// ```
    /// # async fn example() -> moraine::Result<()> {
    /// use std::sync::Arc;
    ///
    /// use moraine::{Catalog, CatalogOptions};
    /// use object_store::memory::InMemory;
    /// let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default()).await?;
    /// let candidates = vec!["s3://lake/data/abandoned.parquet".to_owned()];
    /// let approved = catalog.plan_orphan_deletion(&candidates).await?;
    /// assert_eq!(approved, candidates);
    /// // The caller may now remove these objects; their paths stay reserved.
    /// catalog.close().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn plan_orphan_deletion(&self, candidates: &[String]) -> Result<Vec<String>> {
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let _memory = MemoryReservation::reserve(candidates.iter().fold(0_u64, |bytes, path| {
            bytes.saturating_add(path.len() as u64 * 3 + 256)
        }))?;
        let mut canonical = references::Paths::new()?;
        let mut originals = Vec::new();
        for path in candidates {
            let identity = paths::identities(path)?;
            if identity.iter().all(|path| canonical.values.contains(path)) {
                continue;
            }
            for path in &identity {
                canonical.insert(path.clone())?;
            }
            originals.push((path.clone(), identity));
        }
        let store = self.store();
        let counters = self.cache_counters();
        // The committing attempt's approved paths, read back after it lands.
        let approved = std::sync::Mutex::new(Vec::new());
        commit::submit_snapshot_preserving(
            &store,
            self.projections(),
            &counters,
            self.commits(),
            commit::SnapshotPreservingOptions::default(),
            async |attempt| {
                if read::read_format(attempt.session.handle())
                    .await?
                    .is_none_or(|format| {
                        format.format_version < commit::FORMAT_WITH_ORPHAN_DELETION
                    })
                {
                    return Err(Error::Migration("safe orphan deletion requires format 13; quiesce writers and migrate the catalog first".into()));
                }
                let retained =
                    references::retained(attempt.session.handle(), &[], Some(&canonical.values))
                        .await?;
                let unreferenced: Vec<&(String, Vec<String>)> = originals
                    .iter()
                    .filter(|(_, paths)| !paths.iter().any(|path| retained.values.contains(path)))
                    .collect();
                let mut guard = approved
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if unreferenced.is_empty() {
                    guard.clear();
                    return Ok(None);
                }
                let mut writes: Vec<StagedWrite> = unreferenced
                    .iter()
                    .flat_map(|(_, paths)| {
                        paths.iter().map(|path| (paths::key(path), Some(Vec::new())))
                    })
                    .collect();
                writes.push((paths::key(""), Some(Vec::new())));
                *guard = unreferenced.iter().map(|(path, _)| path.clone()).collect();
                Ok(Some(writes))
            },
        )
        .await?;
        Ok(approved
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner))
    }
}

pub(super) async fn validate_publication(
    handle: ReadHandle<'_>,
    writes: &[StagedWrite],
) -> Result<()> {
    let file_prefix = current_entity_kind_prefix(EntityKind::File);
    let delete_prefix = current_entity_kind_prefix(EntityKind::DeleteFile);
    let parent_prefixes =
        [EntityKind::Schema, EntityKind::Table, EntityKind::Option].map(current_entity_kind_prefix);
    let mut files_changed = false;
    let mut parents_changed = false;
    for (key, bytes) in writes {
        if bytes.is_none() {
            continue;
        }
        files_changed |= key.starts_with(&file_prefix) || key.starts_with(&delete_prefix);
        parents_changed |= parent_prefixes.iter().any(|prefix| key.starts_with(prefix));
    }
    if (!files_changed && !parents_changed) || handle.get(paths::key("")).await?.is_none() {
        return Ok(());
    }
    let root = references::root(handle, writes).await?;
    for (key, bytes) in writes {
        let Some(bytes) = bytes else {
            continue;
        };
        if !key.starts_with(&file_prefix) && !key.starts_with(&delete_prefix) {
            continue;
        }
        let _memory =
            MemoryReservation::reserve((bytes.len() as u64).saturating_mul(3).saturating_add(256))?;
        let (table, path, relative, ended) = if key.starts_with(&file_prefix) {
            let file: DataFileValue = value::decode_value(bytes)?;
            (
                file.table_id,
                file.path,
                file.path_is_relative,
                file.end_snapshot.is_some(),
            )
        } else {
            let file: DeleteFileValue = value::decode_value(bytes)?;
            (
                file.table_id,
                file.path,
                file.path_is_relative,
                file.end_snapshot.is_some(),
            )
        };
        if !ended {
            let path =
                references::publication(handle, writes, &root, table, &path, relative).await?;
            for identity in path {
                refuse_reserved(handle, &identity).await?;
            }
        }
    }
    if parents_changed {
        let retained = references::retained(handle, writes, None).await?;
        for path in &retained.values {
            refuse_reserved(handle, path).await?;
        }
    }
    Ok(())
}

async fn refuse_reserved(handle: ReadHandle<'_>, path: &str) -> Result<()> {
    if handle.get(paths::key(path)).await?.is_some() {
        return Err(Error::Constraint(
            "orphan deletion reserved this file path; write a new object before retrying".into(),
        ));
    }
    Ok(())
}
