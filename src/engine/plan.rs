//! 只读下载预检（plan）：读取本地状态与远端 HEAD 元数据，不创建或修改文件。

use std::fs;
use std::sync::Arc;

use reqwest::Method;
use reqwest::header::HeaderMap;

use crate::engine::Engine;
use crate::engine::checkpoint::{self, Loaded, Record, StagingPaths};
use crate::engine::digest::checksum_label;
use crate::engine::file::{initial_total, matches_file_plain};
use crate::engine::http;
use crate::engine::path::resolve_under_root;
use crate::engine::sys::is_link_like;
use crate::engine::util::{ErrorExt, error, io_error};
use crate::engine::validate::{ValidatedFile, validate_request};
use crate::{
    Checksum, DownloadError, DownloadPlan, DownloadRequest, ErrorKind, ExistingFile, FilePlan,
    JobId, PlannedAction, ResumePolicy,
};

impl Engine {
    pub(super) async fn plan_inner(
        self: Arc<Self>,
        request: DownloadRequest,
    ) -> Result<DownloadPlan, DownloadError> {
        let validated = validate_request(&request, &self.config)?;
        let mut file_plans = Vec::with_capacity(validated.len());
        for file in validated {
            let plan = self.plan_file(&request.id, &file).await?;
            file_plans.push(plan);
        }
        Ok(DownloadPlan {
            id: request.id,
            files: file_plans,
        })
    }

    async fn plan_file(
        &self,
        job: &JobId,
        file: &ValidatedFile,
    ) -> Result<FilePlan, DownloadError> {
        let fid = &file.request.id;
        let dest =
            resolve_under_root(&self.root, &file.path, false).map_err(|e| e.for_file(fid))?;
        let existing_len = match fs::symlink_metadata(&dest) {
            Ok(meta) => {
                if is_link_like(&meta) || !meta.is_file() {
                    return Err(error(
                        ErrorKind::UnsafePath,
                        "destination is a link or not a file",
                    )
                    .for_file(fid));
                }
                Some(meta.len())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(io_error(&e, "cannot inspect destination").for_file(fid)),
        };

        if existing_len.is_some() {
            match file.request.existing {
                ExistingFile::Fail => {
                    return Err(
                        error(ErrorKind::PathConflict, "destination already exists").for_file(fid)
                    );
                }
                ExistingFile::SkipIfVerified => {
                    let checksum = *file.request.checksum.as_ref().expect("validated");
                    let expected = file.request.expected_bytes;
                    let dest_clone = dest.clone();
                    let matched = tokio::task::spawn_blocking(move || {
                        matches_file_plain(&dest_clone, &checksum, expected)
                    })
                    .await
                    .unwrap_or_else(|_| {
                        Err(error(ErrorKind::Internal, "verification task panicked"))
                    })
                    .map_err(|e| e.for_file(fid))?;
                    if matched.is_some() {
                        return Ok(FilePlan {
                            id: fid.clone(),
                            destination: file.request.destination.clone(),
                            action: PlannedAction::SkipVerified,
                            total_bytes: existing_len,
                            transfer_bytes: Some(0),
                            additional_disk_bytes: Some(0),
                        });
                    }
                    return Err(error(
                        ErrorKind::PathConflict,
                        "existing destination does not match the checksum",
                    )
                    .for_file(fid));
                }
                ExistingFile::Replace => {}
            }
        }

        let identity = checkpoint::Identity {
            job: job.0.clone(),
            file: fid.0.clone(),
            destination: file.path.display(),
            range: file.request.range.map(|r| (r.start, r.length.get())),
            expected: file.request.expected_bytes,
            checksum: file.request.checksum.as_ref().map(checksum_label),
        };
        let staging = StagingPaths::new(&dest, &identity, &file.path.alias_key);
        let mut reusable = if file.request.resume == ResumePolicy::Never {
            None
        } else {
            inspect_checkpoint_readonly(&staging, &identity, file)?
        };

        // 探测首个来源的远端元数据（不启动正文下载，HEAD 拒绝或失败时保留未知值）。
        let remote = self.probe_head(file).await?;
        if let Some(remote_len) = remote.length {
            if let Some(range) = file.request.range {
                let wanted_end = range.start.checked_add(range.length.get()).ok_or_else(|| {
                    error(ErrorKind::InvalidRequest, "range overflows").for_file(fid)
                })?;
                if remote_len < wanted_end {
                    return Err(error(
                        ErrorKind::UnsupportedRange,
                        "requested range exceeds the resource",
                    )
                    .for_file(fid));
                }
            } else {
                if file
                    .request
                    .expected_bytes
                    .is_some_and(|expected| expected != remote_len)
                {
                    return Err(error(
                        ErrorKind::LengthMismatch,
                        "remote length differs from expected_bytes",
                    )
                    .for_file(fid));
                }
                if self
                    .config
                    .limits
                    .max_file_bytes
                    .is_some_and(|max| remote_len > max.get())
                {
                    return Err(
                        error(ErrorKind::SizeLimit, "remote file exceeds max_file_bytes")
                            .for_file(fid),
                    );
                }
            }
        }

        // 若有可用断点，核对远端版本及来源兼容性。
        if let Some((ref record, _)) = reusable {
            let source_fp = http::source_fingerprint(&file.sources[0].url);
            let same_source = record.source.as_deref().is_none_or(|p| p == source_fp);
            let trusted_checksum = matches!(
                file.request.checksum,
                Some(Checksum::Sha256(_) | Checksum::Sha512(_))
            );
            let etag_changed =
                record.etag.is_some() && remote.etag.is_some() && record.etag != remote.etag;
            let date_changed = record.etag.is_none()
                && record.last_modified.is_some()
                && remote.last_modified.is_some()
                && record.last_modified != remote.last_modified;
            let len_changed = file.request.range.is_none()
                && record.total.is_some()
                && remote.length.is_some()
                && record.total != remote.length;
            let cross_source_unproven = !record.done.is_empty()
                && !same_source
                && !trusted_checksum
                && (record.etag.is_none() || (remote.etag.is_some() && remote.etag != record.etag));
            if etag_changed || date_changed || len_changed || cross_source_unproven {
                if file.request.resume == ResumePolicy::RequireIfPresent {
                    return Err(error(
                        ErrorKind::StaleCheckpoint,
                        "remote resource changed or cannot verify cross-source resume",
                    )
                    .for_file(fid));
                }
                reusable = None;
            }
        }

        let (action, covered, part_len, record_total) = match reusable {
            Some((ref record, part_len)) if !record.done.is_empty() => (
                PlannedAction::Resume,
                record.done.covered(),
                part_len,
                record.total,
            ),
            _ => (PlannedAction::Download, 0, 0, None),
        };

        let remote_total = if file.request.range.is_none() {
            remote.length
        } else {
            None
        };
        let total_bytes = initial_total(file).or(record_total).or(remote_total);
        let transfer_bytes = match action {
            PlannedAction::Resume => total_bytes.map(|t| t.saturating_sub(covered.min(t))),
            PlannedAction::Download => total_bytes,
            PlannedAction::SkipVerified => Some(0),
        };
        let additional_disk_bytes = match action {
            PlannedAction::Resume => total_bytes.map(|t| t.saturating_sub(part_len)),
            PlannedAction::Download => total_bytes,
            PlannedAction::SkipVerified => Some(0),
        };

        Ok(FilePlan {
            id: fid.clone(),
            destination: file.request.destination.clone(),
            action,
            total_bytes,
            transfer_bytes,
            additional_disk_bytes,
        })
    }

    async fn probe_head(&self, file: &ValidatedFile) -> Result<HeadMeta, DownloadError> {
        let source = &file.sources[0];
        let timeout = self
            .config
            .network
            .request_timeout
            .map_or(self.config.network.idle_timeout, |r| {
                r.min(self.config.network.idle_timeout)
            });
        let key = self.scheduler.new_file_key();
        let _permit = self
            .scheduler
            .acquire_request(&http::host_key(&source.url), key)
            .await;
        let send = http::send(
            &self.client,
            &self.config.network,
            source,
            Method::HEAD,
            HeaderMap::new(),
        );
        let Ok(Ok(response)) = tokio::time::timeout(timeout, send).await else {
            return Ok(HeadMeta::default());
        };
        if !response.status().is_success() {
            return Ok(HeadMeta::default());
        }
        let headers = response.headers();
        Ok(HeadMeta {
            length: if http::has_content_encoding(headers) {
                None
            } else {
                http::content_length(headers)
            },
            etag: http::strong_etag(headers),
            last_modified: http::last_modified(headers),
        })
    }
}

#[derive(Default)]
struct HeadMeta {
    length: Option<u64>,
    etag: Option<String>,
    last_modified: Option<String>,
}

fn inspect_checkpoint_readonly(
    staging: &StagingPaths,
    identity: &checkpoint::Identity,
    file: &ValidatedFile,
) -> Result<Option<(Record, u64)>, DownloadError> {
    let fid = &file.request.id;
    let stale = |why: &str| -> Result<Option<(Record, u64)>, DownloadError> {
        if file.request.resume == ResumePolicy::RequireIfPresent {
            Err(error(ErrorKind::StaleCheckpoint, why).for_file(fid))
        } else {
            Ok(None)
        }
    };
    let loaded = checkpoint::load(staging)
        .map_err(|e| io_error(&e, "cannot read checkpoint").for_file(fid))?;
    let record = match loaded {
        Loaded::Missing => return Ok(None),
        Loaded::Corrupt => return stale("checkpoint is corrupt"),
        Loaded::Found(record) => *record,
    };
    if &record.identity != identity {
        return stale("checkpoint belongs to a different request");
    }
    let verifiable =
        record.etag.is_some() || record.last_modified.is_some() || identity.checksum.is_some();
    if !verifiable {
        return stale("checkpoint has no version validator or checksum");
    }
    let needed = record.done.ranges().last().map_or(0, |&(_, e)| e);
    let part_len = match fs::symlink_metadata(&staging.part) {
        Ok(meta) if meta.is_file() && !is_link_like(&meta) && meta.len() >= needed => meta.len(),
        _ => return stale("staging data is missing or shorter than recorded"),
    };
    if let (Some(known), Some(recorded)) = (initial_total(file), record.total)
        && known != recorded
    {
        return stale("checkpoint length disagrees with the request");
    }
    Ok(Some((record, part_len)))
}
