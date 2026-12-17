//! 单文件下载流程与上下文管理。

mod publish;
mod storage;
mod transfer;

use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::watch;

use crate::engine::Engine;
use crate::engine::checkpoint::{Identity, StagingPaths};
use crate::engine::digest::checksum_label;
use crate::engine::handle::{Control, TaskHandle};
use crate::engine::intervals::IntervalSet;
use crate::engine::scheduler::{FileKey, FilePermit};
use crate::engine::util::{ErrorExt, error, is_retryable};
use crate::engine::validate::ValidatedFile;
use crate::{
    DownloadError, ErrorKind, FailurePolicy, FileId, FileState, JobId, PartialFiles, ResumePolicy,
};

pub(crate) use self::publish::matches_file_plain;

/// 检查点刷新阈值。
const FLUSH_BYTES: u64 = 8 * 1024 * 1024;
const FLUSH_INTERVAL: Duration = Duration::from_secs(2);
/// 写入过程中复查卷余量的间隔。
const SPACE_CHECK_BYTES: u64 = 16 * 1024 * 1024;
const VERIFY_BLOCK: usize = 1024 * 1024;

/// 中断当前阶段的原因。
#[derive(Debug)]
pub(crate) enum Stop {
    Paused,
    Cancelled(PartialFiles),
    /// FailFast 中止。
    Aborted,
    /// 同一文件的其他分段已停止。
    Sibling,
    /// 已有数据不可再信任，需要从头开始。
    Restart(DownloadError),
    Fail(DownloadError),
}

impl Stop {
    fn rank(&self) -> u8 {
        match self {
            Stop::Sibling => 0,
            Stop::Paused => 1,
            Stop::Restart(_) => 2,
            Stop::Fail(_) => 3,
            Stop::Aborted => 4,
            Stop::Cancelled(_) => 5,
        }
    }

    fn with_source(self, source_index: usize) -> Self {
        match self {
            Stop::Fail(e) => Stop::Fail(e.for_source(source_index)),
            Stop::Restart(e) => Stop::Restart(e.for_source(source_index)),
            other => other,
        }
    }
}

enum Attempt {
    Stop(Stop),
    Retry {
        error: DownloadError,
        retry_after: Option<Duration>,
    },
}

impl From<Stop> for Attempt {
    fn from(stop: Stop) -> Self {
        Attempt::Stop(stop)
    }
}

fn fail(kind: ErrorKind, message: &str) -> Stop {
    Stop::Fail(error(kind, message))
}

fn restart(kind: ErrorKind, message: &str) -> Stop {
    Stop::Restart(error(kind, message))
}

fn net_error(err: DownloadError) -> Attempt {
    if is_retryable(err.kind) {
        Attempt::Retry {
            error: err,
            retry_after: None,
        }
    } else {
        Attempt::Stop(Stop::Fail(err))
    }
}

pub(super) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) struct Signals {
    control: watch::Receiver<Control>,
    abort: watch::Receiver<bool>,
}

impl Signals {
    pub(crate) fn current(&self) -> Option<Stop> {
        let control = *self.control.borrow();
        if let Some(partial) = control.cancel {
            return Some(Stop::Cancelled(partial));
        }
        if control.abort {
            return Some(Stop::Aborted);
        }
        if *self.abort.borrow() {
            return Some(Stop::Sibling);
        }
        if control.paused {
            return Some(Stop::Paused);
        }
        None
    }

    async fn changed(&mut self) {
        tokio::select! {
            r = self.control.changed() => if r.is_err() { std::future::pending::<()>().await },
            r = self.abort.changed() => if r.is_err() { std::future::pending::<()>().await },
        }
    }

    async fn interrupted(&mut self) -> Stop {
        loop {
            if let Some(stop) = self.current() {
                return stop;
            }
            self.changed().await;
        }
    }
}

/// 文件结局。
pub(crate) enum Done {
    Completed,
    Skipped,
}

#[derive(Clone, Default)]
struct Probe {
    ranges: bool,
}

struct Inner {
    done: IntervalSet,
    total: Option<u64>,
    etag: Option<String>,
    last_modified: Option<String>,
    source: Option<String>,
    /// 已有数据来自持久断点。
    persisted: bool,
    probed: bool,
    probe: Option<Probe>,
    segmented_ok: bool,
    unflushed: u64,
    last_flush: Instant,
    since_space_check: u64,
    preferred_source: usize,
}

#[derive(Default)]
struct Streams {
    active: usize,
    stalled: usize,
    idle: Duration,
    retrying: Option<(Duration, DownloadError)>,
    phase: Option<FileState>,
}

pub(crate) struct FileCtx {
    engine: Arc<Engine>,
    handle: Arc<TaskHandle>,
    index: usize,
    job: JobId,
    policy: FailurePolicy,
    spec: ValidatedFile,
    identity: Identity,
    destination: PathBuf,
    staging: Arc<StagingPaths>,
    key: FileKey,
    inner: Mutex<Inner>,
    part: Mutex<Option<Arc<File>>>,
    received: AtomicU64,
    retries: AtomicU32,
    abort: watch::Sender<bool>,
    streams: Mutex<Streams>,
    flush_lock: tokio::sync::Mutex<()>,
}

impl FileCtx {
    pub(crate) fn new(
        engine: Arc<Engine>,
        handle: Arc<TaskHandle>,
        index: usize,
        job: JobId,
        policy: FailurePolicy,
        spec: ValidatedFile,
    ) -> Arc<Self> {
        let request = &spec.request;
        let identity = Identity {
            job: job.0.clone(),
            file: request.id.0.clone(),
            destination: spec.path.display(),
            range: request.range.map(|r| (r.start, r.length.get())),
            expected: request.expected_bytes,
            checksum: request.checksum.as_ref().map(checksum_label),
        };
        let destination = engine.root.join(spec.path.relative());
        let staging = Arc::new(StagingPaths::new(
            &destination,
            &identity,
            &spec.path.alias_key,
        ));
        let key = engine.scheduler.new_file_key();
        let total = initial_total(&spec);
        Arc::new(Self {
            engine,
            handle,
            index,
            job,
            policy,
            identity,
            destination,
            staging,
            key,
            inner: Mutex::new(Inner {
                done: IntervalSet::new(),
                total,
                etag: None,
                last_modified: None,
                source: None,
                persisted: false,
                probed: false,
                probe: None,
                segmented_ok: true,
                unflushed: 0,
                last_flush: Instant::now(),
                since_space_check: 0,
                preferred_source: 0,
            }),
            spec,
            part: Mutex::new(None),
            received: AtomicU64::new(0),
            retries: AtomicU32::new(0),
            abort: watch::Sender::new(false),
            streams: Mutex::new(Streams::default()),
            flush_lock: tokio::sync::Mutex::new(()),
        })
    }

    pub(crate) fn alias_key(&self) -> &str {
        &self.spec.path.alias_key
    }

    pub(crate) fn index(&self) -> usize {
        self.index
    }

    pub(crate) fn file_id(&self) -> &FileId {
        &self.spec.request.id
    }

    fn signals(&self) -> Signals {
        Signals {
            control: self.handle.subscribe_control(),
            abort: self.abort.subscribe(),
        }
    }

    fn fid(&self) -> &FileId {
        &self.spec.request.id
    }

    // ---------- 状态报告 ----------

    fn set_phase(&self, phase: FileState) {
        lock(&self.streams).phase = Some(phase);
        self.refresh_state();
    }

    fn refresh_state(&self) {
        let desired = {
            let s = lock(&self.streams);
            if s.active > 0 {
                if s.stalled >= s.active {
                    FileState::WaitingForNetwork { idle: s.idle }
                } else {
                    FileState::Downloading
                }
            } else if let Some((delay, cause)) = &s.retrying {
                FileState::Retrying {
                    delay: *delay,
                    cause: cause.clone(),
                }
            } else {
                s.phase.clone().unwrap_or(FileState::Queued)
            }
        };
        let current = self.handle.file_state(self.index);
        let same = match (&current, &desired) {
            (
                FileState::WaitingForNetwork { idle: a },
                FileState::WaitingForNetwork { idle: b },
            ) => a == b,
            (FileState::Retrying { .. }, FileState::Retrying { .. }) => false,
            (a, b) => std::mem::discriminant(a) == std::mem::discriminant(b),
        };
        if !same {
            let (completed, total) = {
                let inner = lock(&self.inner);
                (inner.done.covered(), inner.total)
            };
            let received = self.received.load(Ordering::Relaxed);
            let retries = self.retries.load(Ordering::Relaxed);
            self.handle.update_file(self.index, |f| {
                f.state = desired;
                f.completed_bytes = completed;
                f.total_bytes = total;
                f.received_bytes = received;
                f.retries = retries;
            });
        }
    }

    fn report_bytes(&self, completed: u64, total: Option<u64>) {
        let received = self.received.load(Ordering::Relaxed);
        self.handle.update_bytes(self.index, |f| {
            f.completed_bytes = completed;
            f.total_bytes = total;
            f.received_bytes = received;
        });
    }

    fn report_now(&self) {
        let (completed, total) = {
            let inner = lock(&self.inner);
            (inner.done.covered(), inner.total)
        };
        let received = self.received.load(Ordering::Relaxed);
        let retries = self.retries.load(Ordering::Relaxed);
        self.handle.update_file(self.index, |f| {
            f.completed_bytes = completed;
            f.total_bytes = total;
            f.received_bytes = received;
            f.retries = retries;
        });
    }

    fn add_retry(&self) {
        self.retries.fetch_add(1, Ordering::Relaxed);
    }

    fn stream_started(&self) -> StreamGuard<'_> {
        lock(&self.streams).active += 1;
        self.refresh_state();
        StreamGuard { ctx: self }
    }

    fn stream_stalled(&self, stalled: bool) {
        {
            let mut s = lock(&self.streams);
            if stalled {
                s.stalled += 1;
                s.idle = self.engine.config.network.stall_threshold;
            } else {
                s.stalled = s.stalled.saturating_sub(1);
            }
        }
        self.refresh_state();
    }

    fn set_retrying(&self, value: Option<(Duration, DownloadError)>) {
        lock(&self.streams).retrying = value;
        self.refresh_state();
    }

    // ---------- 主流程 ----------

    pub(crate) async fn run(self: Arc<Self>) {
        let mut permit = None;
        let outcome = self.drive(&mut permit).await;
        drop(permit);
        self.finish(outcome).await;
    }

    async fn drive(self: &Arc<Self>, permit: &mut Option<FilePermit>) -> Result<Done, Stop> {
        let retry = &self.engine.config.retry;
        let mut restarts_left = retry.max_retries;
        let mut free_stale_restart = true;
        let mut prepared = false;
        loop {
            self.pause_point(permit).await?;
            if !prepared {
                self.set_phase(FileState::Probing);
                match self.prepare().await {
                    Ok(Some(done)) => return Ok(done),
                    Ok(None) => prepared = true,
                    Err(Stop::Paused) => continue,
                    Err(stop) => return Err(stop),
                }
            }
            let result = match self.transfer().await {
                Ok(()) => self.verify().await,
                Err(stop) => Err(stop),
            };
            match result {
                Ok(()) => return self.publish(permit).await,
                Err(Stop::Paused | Stop::Sibling) => continue,
                Err(Stop::Restart(reason)) => {
                    let persisted = lock(&self.inner).persisted;
                    if persisted && self.spec.request.resume == ResumePolicy::RequireIfPresent {
                        return Err(Stop::Fail(error(
                            ErrorKind::StaleCheckpoint,
                            format!("checkpoint cannot be reused safely: {}", reason.message),
                        )));
                    }
                    if persisted && free_stale_restart {
                        free_stale_restart = false;
                    } else if restarts_left == 0 {
                        return Err(Stop::Fail(reason));
                    } else {
                        restarts_left -= 1;
                        self.add_retry();
                    }
                    self.reset_data(true).await?;
                }
                Err(stop) => return Err(stop),
            }
        }
    }

    /// 暂停时归还文件槽并等待；恢复后重新排队获取文件槽。
    async fn pause_point(&self, permit: &mut Option<FilePermit>) -> Result<(), Stop> {
        let mut sig = self.signals();
        let mut flushed = false;
        loop {
            match sig.current() {
                Some(Stop::Paused) => {
                    if !flushed {
                        flushed = true;
                        let _ = self.flush(true).await;
                    }
                    *permit = None;
                    self.set_phase(FileState::Paused);
                    sig.changed().await;
                }
                Some(Stop::Sibling) | None => {
                    if permit.is_none() {
                        self.set_phase(FileState::Queued);
                        tokio::select! {
                            p = self.engine.scheduler.acquire_file() => {
                                *permit = Some(p);
                                self.handle.mark_started();
                            }
                            _ = sig.changed() => continue,
                        }
                    }
                    return Ok(());
                }
                Some(stop) => return Err(stop),
            }
        }
    }

    async fn finish(&self, outcome: Result<Done, Stop>) {
        let state = match outcome {
            Ok(Done::Completed) => FileState::Completed,
            Ok(Done::Skipped) => FileState::SkippedVerified,
            Err(Stop::Cancelled(PartialFiles::Discard)) => {
                *lock(&self.part) = None;
                let staging = self.staging.clone();
                let _ = tokio::task::spawn_blocking(move || staging.remove_all()).await;
                FileState::Cancelled
            }
            Err(Stop::Cancelled(PartialFiles::Keep) | Stop::Aborted) => {
                self.persist_or_clean().await;
                FileState::Cancelled
            }
            Err(Stop::Fail(err)) => {
                if matches!(
                    err.kind,
                    ErrorKind::ChecksumMismatch | ErrorKind::LengthMismatch
                ) {
                    *lock(&self.part) = None;
                    let staging = self.staging.clone();
                    let _ = tokio::task::spawn_blocking(move || staging.remove_all()).await;
                } else {
                    self.persist_or_clean().await;
                }
                if self.policy == FailurePolicy::FailFast {
                    self.handle.abort();
                }
                FileState::Failed(err.for_file(self.fid()))
            }
            Err(other) => {
                self.persist_or_clean().await;
                FileState::Failed(
                    error(ErrorKind::Internal, format!("unexpected stop: {other:?}"))
                        .for_file(self.fid()),
                )
            }
        };
        *lock(&self.part) = None;
        let completed_state = matches!(state, FileState::Completed | FileState::SkippedVerified);
        let (mut completed, total) = {
            let inner = lock(&self.inner);
            (inner.done.covered(), inner.total)
        };
        if completed_state {
            completed = total.unwrap_or(completed);
        }
        let received = self.received.load(Ordering::Relaxed);
        let retries = self.retries.load(Ordering::Relaxed);
        self.handle.update_file(self.index, |f| {
            f.state = state;
            f.completed_bytes = completed;
            f.total_bytes = total;
            f.received_bytes = received;
            f.retries = retries;
            f.bytes_per_second = 0;
        });
        self.engine.release_claim(&self.job, self.alias_key());
    }

    /// 保留可恢复的断点；没有任何有效数据时清理暂存文件。
    async fn persist_or_clean(&self) {
        let empty = lock(&self.inner).done.is_empty();
        if empty {
            *lock(&self.part) = None;
            let staging = self.staging.clone();
            let _ = tokio::task::spawn_blocking(move || staging.remove_all()).await;
        } else {
            let _ = self.flush(true).await;
        }
    }
}

struct StreamGuard<'a> {
    ctx: &'a FileCtx,
}

impl Drop for StreamGuard<'_> {
    fn drop(&mut self) {
        {
            let mut s = lock(&self.ctx.streams);
            s.active = s.active.saturating_sub(1);
            if s.active == 0 {
                s.stalled = 0;
            }
        }
        self.ctx.refresh_state();
    }
}

pub(crate) fn initial_total(spec: &ValidatedFile) -> Option<u64> {
    spec.request
        .range
        .map(|r| r.length.get())
        .or(spec.request.expected_bytes)
}
