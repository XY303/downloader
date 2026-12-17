//! 文件校验与原子发布。

use std::fs::{self, File};
use std::io;
use std::sync::Arc;

use tokio::sync::watch;

use crate::engine::digest::{Hasher, checksum_bytes};
use crate::engine::handle::Control;
use crate::engine::path::resolve_under_root;
use crate::engine::scheduler::FilePermit;
use crate::engine::sys::{is_link_like, read_at};
use crate::engine::util::{error, io_error};
use crate::{Checksum, DownloadError, ErrorKind, ExistingFile, FileState};

use super::{Done, FileCtx, Signals, Stop, VERIFY_BLOCK, fail, lock, restart};

impl FileCtx {
    pub(super) async fn verify(self: &Arc<Self>) -> Result<(), Stop> {
        self.set_phase(FileState::Verifying);
        let request = &self.spec.request;
        let total = lock(&self.inner)
            .total
            .ok_or_else(|| fail(ErrorKind::Internal, "length unknown after transfer"))?;
        if request.expected_bytes.is_some_and(|e| e != total)
            || request.range.is_some_and(|r| r.length.get() != total)
        {
            return Err(fail(
                ErrorKind::LengthMismatch,
                "downloaded length differs from the request",
            ));
        }
        if self
            .engine
            .config
            .limits
            .max_file_bytes
            .is_some_and(|m| total > m.get())
        {
            return Err(fail(ErrorKind::SizeLimit, "file exceeds max_file_bytes"));
        }
        let file = self.part_file()?;
        let checksum = request.checksum;
        let sig = self.signals();
        let result = tokio::task::spawn_blocking(move || -> Result<(), Stop> {
            let len = file
                .metadata()
                .map_err(|e| Stop::Fail(io_error(&e, "cannot inspect staging file")))?
                .len();
            if len > total {
                file.set_len(total)
                    .map_err(|e| Stop::Fail(io_error(&e, "cannot truncate staging file")))?;
            } else if len < total {
                return Err(fail(
                    ErrorKind::LengthMismatch,
                    "staging file is shorter than expected",
                ));
            }
            file.sync_all()
                .map_err(|e| Stop::Fail(io_error(&e, "cannot flush staging file")))?;
            if let Some(checksum) = checksum {
                match hash_open_file(&file, total, &checksum, &sig)
                    .map_err(|e| Stop::Fail(io_error(&e, "cannot read staging file")))?
                {
                    HashOutcome::Interrupted(stop) => return Err(stop),
                    HashOutcome::Digest(digest) if digest == checksum_bytes(&checksum) => {}
                    HashOutcome::Digest(_) => {
                        return Err(restart(
                            ErrorKind::ChecksumMismatch,
                            "checksum does not match",
                        ));
                    }
                }
            }
            Ok(())
        })
        .await
        .unwrap_or_else(|_| Err(fail(ErrorKind::Internal, "verification task panicked")));
        if result.is_ok() {
            let mut inner = lock(&self.inner);
            inner.done.clear();
            inner.done.insert(0, total);
        }
        result
    }

    pub(super) async fn publish(
        self: &Arc<Self>,
        permit: &mut Option<FilePermit>,
    ) -> Result<Done, Stop> {
        loop {
            let Some(guard) = self.handle.gate.enter() else {
                match self.signals().current() {
                    Some(Stop::Paused) | Some(Stop::Sibling) | None => {
                        self.pause_point(permit).await?;
                        continue;
                    }
                    Some(stop) => return Err(stop),
                }
            };
            self.set_phase(FileState::Publishing);
            // 关闭暂存句柄，Windows 上重命名前不得保留打开的句柄。
            *lock(&self.part) = None;
            let this = self.clone();
            return tokio::task::spawn_blocking(move || {
                let result = this.publish_blocking();
                drop(guard);
                result
            })
            .await
            .unwrap_or_else(|_| Err(fail(ErrorKind::Internal, "publish task panicked")));
        }
    }

    fn publish_blocking(&self) -> Result<Done, Stop> {
        let request = &self.spec.request;
        let dest =
            resolve_under_root(&self.engine.root, &self.spec.path, false).map_err(Stop::Fail)?;
        match fs::symlink_metadata(&self.staging.part) {
            Ok(meta) if meta.is_file() && !is_link_like(&meta) => {}
            _ => {
                return Err(fail(
                    ErrorKind::UnsafePath,
                    "staging file changed before publishing",
                ));
            }
        }
        let outcome = match request.existing {
            ExistingFile::Replace => {
                fs::rename(&self.staging.part, &dest)
                    .map_err(|e| Stop::Fail(io_error(&e, "cannot replace destination")))?;
                Done::Completed
            }
            ExistingFile::Fail | ExistingFile::SkipIfVerified => {
                match publish_no_clobber(&self.staging.part, &dest) {
                    Ok(()) => Done::Completed,
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                        if request.existing == ExistingFile::Fail {
                            return Err(fail(
                                ErrorKind::PathConflict,
                                "destination appeared during download",
                            ));
                        }
                        let checksum = request.checksum.as_ref().expect("validated");
                        let sig = self.signals();
                        if let Some(len) =
                            matches_file(&dest, checksum, request.expected_bytes, &sig)?
                        {
                            let _ = fs::remove_file(&self.staging.part);
                            let mut inner = lock(&self.inner);
                            inner.total = Some(len);
                            inner.done.clear();
                            if len > 0 {
                                inner.done.insert(0, len);
                            }
                            Done::Skipped
                        } else {
                            return Err(fail(
                                ErrorKind::PathConflict,
                                "existing destination does not match the checksum",
                            ));
                        }
                    }
                    Err(e) => return Err(Stop::Fail(io_error(&e, "cannot publish destination"))),
                }
            }
        };
        let _ = self.staging.remove_record();
        #[cfg(unix)]
        if let Some(parent) = dest.parent()
            && let Ok(dir) = File::open(parent)
        {
            let _ = dir.sync_all();
        }
        Ok(outcome)
    }
}

/// 以硬链接实现不覆盖的发布；文件系统不支持时退回检查后重命名。
fn publish_no_clobber(part: &std::path::Path, dest: &std::path::Path) -> io::Result<()> {
    match fs::hard_link(part, dest) {
        Ok(()) => {
            let _ = fs::remove_file(part);
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Err(e),
        Err(_) => {
            if fs::symlink_metadata(dest).is_ok() {
                return Err(io::Error::from(io::ErrorKind::AlreadyExists));
            }
            fs::rename(part, dest)
        }
    }
}

enum HashOutcome {
    Digest(Vec<u8>),
    Interrupted(Stop),
}

fn hash_open_file(
    file: &File,
    length: u64,
    checksum: &Checksum,
    sig: &Signals,
) -> io::Result<HashOutcome> {
    let mut hasher = Hasher::for_checksum(checksum);
    let mut buf = vec![0u8; VERIFY_BLOCK];
    let mut offset = 0u64;
    while offset < length {
        if let Some(stop) = sig.current()
            && !matches!(stop, Stop::Sibling)
        {
            return Ok(HashOutcome::Interrupted(stop));
        }
        let want = (length - offset).min(buf.len() as u64) as usize;
        let n = read_at(file, &mut buf[..want], offset)?;
        if n == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        hasher.update(&buf[..n]);
        offset += n as u64;
    }
    Ok(HashOutcome::Digest(hasher.finalize()))
}

/// 已有文件是否满足长度与摘要；匹配时返回文件长度。
pub(super) fn matches_file(
    path: &std::path::Path,
    checksum: &Checksum,
    expected: Option<u64>,
    sig: &Signals,
) -> Result<Option<u64>, Stop> {
    let file = File::open(path).map_err(|e| Stop::Fail(io_error(&e, "cannot read destination")))?;
    let len = file
        .metadata()
        .map_err(|e| Stop::Fail(io_error(&e, "cannot inspect destination")))?
        .len();
    if expected.is_some_and(|e| e != len) {
        return Ok(None);
    }
    match hash_open_file(&file, len, checksum, sig)
        .map_err(|e| Stop::Fail(io_error(&e, "cannot read destination")))?
    {
        HashOutcome::Digest(d) => Ok((d == checksum_bytes(checksum)).then_some(len)),
        HashOutcome::Interrupted(stop) => Err(stop),
    }
}

/// 无控制信号的摘要比对（用于预检）。
pub(crate) fn matches_file_plain(
    path: &std::path::Path,
    checksum: &Checksum,
    expected: Option<u64>,
) -> Result<Option<u64>, DownloadError> {
    let (_c, control) = watch::channel(Control::default());
    let (_a, abort) = watch::channel(false);
    let sig = Signals { control, abort };
    match matches_file(path, checksum, expected, &sig) {
        Ok(v) => Ok(v),
        Err(Stop::Fail(e)) => Err(e),
        Err(_) => Err(error(ErrorKind::Internal, "verification interrupted")),
    }
}
