# Shared maintenance progress

Maintenance reports carry an optional kind (`routine` or `heavy`) and the
catalog boundary captured before the pass starts: snapshot ID and batch
sequence. The recording head remains separate. A pass must never claim a
concurrent commit as covered merely because that commit preceded its report.

`sys/maintenance_status` retains its bounded history and adds at most one
successful progress record per kind. Each contains the captured boundary,
completion time, and whether work remains. A successful pass has only `ran`
or `skipped` steps. Failures remain in history without advancing progress.
A bounded successful pass may advance its examined boundary while leaving
`work_pending`; that flag requires another pass even without new commits.

The report and progress update land in one head-preserving commit. Conflict
retries reread both records. A completion replaces progress only when its
captured batch sequence is newer, so overlapping or delayed completions
cannot regress coverage. A boundary beyond the recording head is rejected.

`ReadOnlyCatalog::maintenance_state` reads the current head and both progress
records from one fixed view. `MaintenanceStatusPass::with_coverage` associates
a report with its starting boundary. The SQL function accepts an explicit
`kind` argument; unclassified manual and timer passes only update history.
`moraine_maintenance_progress('lake')` exposes the retained successes, even
when their reports have left history. Enterprise owns what each kind runs
and when it is due.

Scheduling counts snapshot changes after coverage, not raw log slots: status
writes preserve the snapshot and must not schedule their own replacement.
Maintenance changes may produce snapshots too, so this deliberately provides
a conservative upper bound on outstanding commits. Folding still counts slots.

The protobuf fields are additive. Missing progress means unknown coverage,
never successful maintenance. Older report writers can discard the added
fields when rewriting the singleton; this safely causes extra work. All
maintenance report writers must be upgraded for progress to remain durable
through a rolling deployment. No file-safety rule depends on these records.
