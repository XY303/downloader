//! 暂存文件、断点读写与空间检查。

use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use crate::engine::checkpoint::{self, Loaded, Record};
use crate::engine::path::resolve_under_root;
use crate::engine::sys::{available_space, is_link_like};
use crate::engine::util::io_error;
use crate::{DownloadError, ErrorKind, ExistingFile, ResumePolicy};

use super::publish::matches_file;
use super::{Done, FileCtx, Signals, Stop, fail, initial_total, lock};

impl FileCtx {
    pub(super) async fn prepare(self: &Arc<Self>) -> Result<Option<Done>, Stop> {
        let this = self.clone();
        let sig = self.signals();
        let result = tokio::task::spawn_blocking(move || this.prepare_blocking(&sig))
            .await
            .unwrap_or_else(|_| Err(fail(ErrorKind::Internal, "preparation task panicked")));
        if result.is_ok() {
            self.report_now();
        }
        result
    }

    fn prepare_blocking(&self, sig: &Signals) -> Result<Option<Done>, Stop> {
        let request = &self.spec.request;
        let dest =
            resolve_under_root(&self.engine.root, &self.spec.path, true).map_err(Stop::Fail)?;
        let exists = fs::symlink_metadata(&dest)
            .map(|m| m.is_file())
            .unwrap_or(false);
        if exists {
            match request.existing {
                ExistingFile::Fail => {
                    return Err(fail(ErrorKind::PathConflict, "destination already exists"));
                }
                ExistingFile::SkipIfVerified => {
                    let checksum = request.checksum.as_ref().expect("validated");
                    return match matches_file(&dest, checksum, request.expected_bytes, sig)? {
                        Some(len) => {
                            let mut inner = lock(&self.inner);
                            inner.total = Some(len);
                            inner.done.clear();
                            if len > 0 {
                                inner.done.insert(0, len);
                            }
                            Ok(Some(Done::Skipped))
                        }
                        None => Err(fail(
                            ErrorKind::PathConflict,
                            "existing destination does not match the checksum",
                        )),
                    };
                }
                ExistingFile::Replace => {}
            }
        }
        for path in [&self.staging.part, &self.staging.record] {
            if let Ok(meta) = fs::symlink_metadata(path)
                && (is_link_like(&meta) || !meta.is_file())
            {
                return Err(fail(
                    ErrorKind::UnsafePath,
                    "staging file is a link or not a file",
                ));
            }
        }
        let parent = dest.parent().map(PathBuf::from).unwrap_or_default();
        if let Ok(available) = available_space(&parent)
            && available < self.engine.config.limits.reserve_bytes
        {
            return Err(fail(
                ErrorKind::InsufficientSpace,
                "volume is below the reserved free space",
            ));
        }

        let restored = if request.resume == ResumePolicy::Never {
            self.staging
                .remove_all()
                .map_err(|e| Stop::Fail(io_error(&e, "cannot remove old checkpoint")))?;
            None
        } else {
            self.load_checkpoint()?
        };
        let file = match &restored {
            Some(_) => OpenOptions::new()
                .read(true)
                .write(true)
                .open(&self.staging.part),
            None => {
                let _ = self.staging.remove_record();
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&self.staging.part)
            }
        }
        .map_err(|e| Stop::Fail(io_error(&e, "cannot open staging file")))?;
        if let Some(record) = restored {
            let mut inner = lock(&self.inner);
            inner.persisted = !record.done.is_empty();
            inner.done = record.done;
            if inner.total.is_none() {
                inner.total = record.total;
            }
            inner.etag = record.etag;
            inner.last_modified = record.last_modified;
            inner.source = record.source;
        }
        *lock(&self.part) = Some(Arc::new(file));
        Ok(None)
    }

    /// 读取并核对断点。不可复用时按续传策略丢弃或报错。
    fn load_checkpoint(&self) -> Result<Option<Record>, Stop> {
        let request = &self.spec.request;
        let stale = |why: &str| -> Result<Option<Record>, Stop> {
            if request.resume == ResumePolicy::RequireIfPresent {
                return Err(fail(ErrorKind::StaleCheckpoint, why));
            }
            self.staging
                .remove_all()
                .map_err(|e| Stop::Fail(io_error(&e, "cannot remove stale checkpoint")))?;
            Ok(None)
        };
        let loaded = checkpoint::load(&self.staging)
            .map_err(|e| Stop::Fail(io_error(&e, "cannot read checkpoint")))?;
        let record = match loaded {
            Loaded::Missing => {
                // 没有可靠记录的字节一律忽略。
                let _ = fs::remove_file(&self.staging.part);
                return Ok(None);
            }
            Loaded::Corrupt => return stale("checkpoint is corrupt"),
            Loaded::Found(record) => *record,
        };
        if record.identity != self.identity {
            return stale("checkpoint belongs to a different request");
        }
        let verifiable = record.etag.is_some()
            || record.last_modified.is_some()
            || self.identity.checksum.is_some();
        if !verifiable {
            return stale("checkpoint has no version validator or checksum");
        }
        let needed = record.done.ranges().last().map_or(0, |&(_, e)| e);
        match fs::symlink_metadata(&self.staging.part) {
            Ok(meta) if meta.is_file() && meta.len() >= needed => {}
            _ => return stale("staging data is missing or shorter than recorded"),
        }
        if let (Some(known), Some(recorded)) = (initial_total(&self.spec), record.total)
            && known != recorded
        {
            return stale("checkpoint length disagrees with the request");
        }
        Ok(Some(record))
    }

    /// 从头开始：清空数据、断点与版本标识。
    pub(super) async fn reset_data(&self, disable_segments: bool) -> Result<(), Stop> {
        {
            let mut inner = lock(&self.inner);
            inner.done.clear();
            inner.total = initial_total(&self.spec);
            inner.etag = None;
            inner.last_modified = None;
            inner.source = None;
            inner.persisted = false;
            inner.unflushed = 0;
            if disable_segments {
                inner.segmented_ok = false;
            }
        }
        let file = lock(&self.part).clone();
        let staging = self.staging.clone();
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            staging.remove_record()?;
            if let Some(file) = file {
                file.set_len(0)?;
            }
            Ok(())
        })
        .await
        .unwrap_or_else(|_| Err(io::Error::other("reset task panicked")))
        .map_err(|e| Stop::Fail(io_error(&e, "cannot reset staging file")))?;
        self.report_now();
        Ok(())
    }

    pub(super) fn part_file(&self) -> Result<Arc<File>, Stop> {
        lock(&self.part)
            .clone()
            .ok_or_else(|| fail(ErrorKind::Internal, "staging file is not open"))
    }

    /// 已知长度时预分配暂存文件，先确认卷余量。
    pub(super) fn ensure_allocated(&self, total: u64) -> Result<(), Stop> {
        let part = lock(&self.part);
        let Some(file) = part.as_ref() else {
            return Err(fail(ErrorKind::Internal, "staging file is not open"));
        };
        let len = file
            .metadata()
            .map_err(|e| Stop::Fail(io_error(&e, "cannot inspect staging file")))?
            .len();
        if len >= total {
            return Ok(());
        }
        let needed = total - len;
        if let Some(parent) = self.destination.parent()
            && let Ok(available) = available_space(parent)
            && available < needed.saturating_add(self.engine.config.limits.reserve_bytes)
        {
            return Err(fail(
                ErrorKind::InsufficientSpace,
                "not enough free space for the file",
            ));
        }
        file.set_len(total)
            .map_err(|e| Stop::Fail(io_error(&e, "cannot allocate staging file")))
    }

    pub(super) fn check_space(&self) -> Result<(), Stop> {
        if let Some(parent) = self.destination.parent()
            && let Ok(available) = available_space(parent)
            && available < self.engine.config.limits.reserve_bytes
        {
            return Err(fail(
                ErrorKind::InsufficientSpace,
                "volume fell below the reserved free space",
            ));
        }
        Ok(())
    }

    /// 先刷新数据，再原子更新断点。`force` 为假时若已有刷新在进行则跳过。
    pub(super) async fn flush(&self, force: bool) -> Result<(), DownloadError> {
        let _guard = if force {
            self.flush_lock.lock().await
        } else {
            match self.flush_lock.try_lock() {
                Ok(guard) => guard,
                Err(_) => return Ok(()),
            }
        };
        let record = {
            let mut inner = lock(&self.inner);
            inner.unflushed = 0;
            inner.last_flush = Instant::now();
            if inner.done.is_empty() {
                return Ok(());
            }
            Record {
                identity: self.identity.clone(),
                total: inner.total,
                etag: inner.etag.clone(),
                last_modified: inner.last_modified.clone(),
                source: inner.source.clone(),
                done: inner.done.clone(),
            }
        };
        let file = lock(&self.part).clone();
        let staging = self.staging.clone();
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            if let Some(file) = file {
                file.sync_data()?;
            }
            checkpoint::store(&staging, &record)
        })
        .await
        .unwrap_or_else(|_| Err(io::Error::other("flush task panicked")))
        .map_err(|e| io_error(&e, "cannot persist checkpoint"))
    }
}
