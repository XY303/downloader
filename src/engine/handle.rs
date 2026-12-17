//! 任务句柄：控制面、写入闸门与惰性快照发布。

use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use tokio::sync::{Notify, watch};

use crate::engine::util::{ErrorExt, error};
use crate::{
    DownloadError, DownloadTask, ErrorKind, FileSnapshot, FileState, JobId, Operation,
    PartialFiles, TaskSnapshot, TaskState,
};

/// 控制面状态。工作单元通过 watch 订阅变化。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Control {
    pub(crate) paused: bool,
    /// 调用方主动取消。
    pub(crate) cancel: Option<PartialFiles>,
    /// FailFast 触发的内部中止。
    pub(crate) abort: bool,
}

/// 写入闸门。暂停或取消后关闭，`drained` 返回时没有活动写入。
pub(crate) struct Gate {
    state: Mutex<GateState>,
    idle: Notify,
}

#[derive(Default)]
struct GateState {
    closed: bool,
    active: usize,
}

pub(crate) struct GateGuard {
    gate: Arc<Gate>,
}

impl Drop for GateGuard {
    fn drop(&mut self) {
        let mut state = lock(&self.gate.state);
        state.active -= 1;
        if state.active == 0 {
            self.gate.idle.notify_waiters();
        }
    }
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(GateState::default()),
            idle: Notify::new(),
        })
    }

    pub(crate) fn enter(self: &Arc<Self>) -> Option<GateGuard> {
        let mut state = lock(&self.state);
        if state.closed {
            return None;
        }
        state.active += 1;
        Some(GateGuard { gate: self.clone() })
    }

    fn set_closed(&self, closed: bool) {
        lock(&self.state).closed = closed;
    }

    async fn drained(&self) {
        loop {
            let notified = self.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if lock(&self.state).active == 0 {
                return;
            }
            notified.await;
        }
    }
}

struct Progress {
    started: bool,
    terminal: Option<TaskState>,
    files: Vec<FileSnapshot>,
    revision: u64,
    dirty: bool,
    speed: Vec<SpeedSample>,
    active_indices: HashSet<usize>,
    cached_snapshot: Option<Arc<TaskSnapshot>>,
}

#[derive(Clone, Copy)]
struct SpeedSample {
    at: Instant,
    received: u64,
    rate: f64,
}

pub(crate) struct TaskHandle {
    id: JobId,
    control: watch::Sender<Control>,
    revision: watch::Sender<u64>,
    pub(crate) gate: Arc<Gate>,
    progress: Mutex<Progress>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn is_speed_active(state: &FileState) -> bool {
    matches!(
        state,
        FileState::Downloading | FileState::WaitingForNetwork { .. }
    )
}

impl TaskHandle {
    pub(crate) fn new(id: JobId, files: Vec<FileSnapshot>) -> Arc<Self> {
        let now = Instant::now();
        let speed = vec![
            SpeedSample {
                at: now,
                received: 0,
                rate: 0.0,
            };
            files.len()
        ];
        Arc::new(Self {
            id,
            control: watch::Sender::new(Control::default()),
            revision: watch::Sender::new(0),
            gate: Gate::new(),
            progress: Mutex::new(Progress {
                started: false,
                terminal: None,
                files,
                revision: 0,
                dirty: false,
                speed,
                active_indices: HashSet::new(),
                cached_snapshot: None,
            }),
        })
    }

    pub(crate) fn subscribe_control(&self) -> watch::Receiver<Control> {
        self.control.subscribe()
    }

    pub(crate) fn is_terminal(&self) -> bool {
        lock(&self.progress).terminal.is_some()
    }

    fn derive_state(&self, progress: &Progress) -> TaskState {
        if let Some(state) = progress.terminal {
            return state;
        }
        if self.control.borrow().paused {
            TaskState::Paused
        } else if progress.started {
            TaskState::Running
        } else {
            TaskState::Queued
        }
    }

    fn publish_locked(&self, progress: &mut Progress) {
        progress.revision += 1;
        progress.dirty = false;
        progress.cached_snapshot = None;
        self.revision.send_replace(progress.revision);
    }

    pub(crate) fn snapshot(&self) -> TaskSnapshot {
        let mut progress = lock(&self.progress);
        if let Some(cached) = &progress.cached_snapshot {
            return (**cached).clone();
        }
        let snap = TaskSnapshot {
            id: self.id.clone(),
            revision: progress.revision,
            state: self.derive_state(&progress),
            files: progress.files.clone(),
        };
        progress.cached_snapshot = Some(Arc::new(snap.clone()));
        snap
    }

    /// 状态变化：O(1) 更新并立即广播新 revision。
    pub(crate) fn update_file(&self, index: usize, f: impl FnOnce(&mut FileSnapshot)) {
        let mut progress = lock(&self.progress);
        if progress.terminal.is_some() {
            return;
        }
        f(&mut progress.files[index]);
        let active = is_speed_active(&progress.files[index].state)
            || progress.files[index].bytes_per_second > 0;
        if active {
            if progress.active_indices.insert(index) {
                progress.speed[index] = SpeedSample {
                    at: Instant::now(),
                    received: progress.files[index].received_bytes,
                    rate: 0.0,
                };
            }
        } else {
            progress.active_indices.remove(&index);
        }
        self.publish_locked(&mut progress);
    }

    /// 普通字节变化：仅标记，由节拍器合并发布。
    pub(crate) fn update_bytes(&self, index: usize, f: impl FnOnce(&mut FileSnapshot)) {
        let mut progress = lock(&self.progress);
        if progress.terminal.is_some() {
            return;
        }
        f(&mut progress.files[index]);
        progress.dirty = true;
        progress.cached_snapshot = None;
    }

    pub(crate) fn file_state(&self, index: usize) -> FileState {
        lock(&self.progress).files[index].state.clone()
    }

    pub(crate) fn mark_started(&self) {
        let mut progress = lock(&self.progress);
        if !progress.started && progress.terminal.is_none() {
            progress.started = true;
            self.publish_locked(&mut progress);
        }
    }

    pub(crate) fn mark_file_failed(&self, index: usize, err: DownloadError) {
        let mut progress = lock(&self.progress);
        if progress.terminal.is_some() || index >= progress.files.len() {
            return;
        }
        let already_terminal = matches!(
            progress.files[index].state,
            FileState::Completed
                | FileState::SkippedVerified
                | FileState::Failed(_)
                | FileState::Cancelled
        );
        if already_terminal {
            return;
        }
        progress.files[index].state = FileState::Failed(err);
        progress.files[index].bytes_per_second = 0;
        progress.active_indices.remove(&index);
        self.publish_locked(&mut progress);
    }

    /// 节拍器调用：仅扫描活跃文件以更新速率并在有变化时发布。
    pub(crate) fn tick(&self) {
        let mut progress = lock(&self.progress);
        if progress.terminal.is_some() {
            return;
        }
        let now = Instant::now();
        let mut changed = progress.dirty;
        let indices: Vec<usize> = progress.active_indices.iter().copied().collect();
        for index in indices {
            let received = progress.files[index].received_bytes;
            let sample = progress.speed[index];
            let elapsed = now.duration_since(sample.at).as_secs_f64();
            if elapsed <= 0.0 {
                continue;
            }
            let instant = received.saturating_sub(sample.received) as f64 / elapsed;
            let active = is_speed_active(&progress.files[index].state);
            let rate = if active {
                if sample.rate == 0.0 {
                    instant
                } else {
                    sample.rate * 0.6 + instant * 0.4
                }
            } else {
                0.0
            };
            progress.speed[index] = SpeedSample {
                at: now,
                received,
                rate,
            };
            let bps = rate.round() as u64;
            if progress.files[index].bytes_per_second != bps {
                progress.files[index].bytes_per_second = bps;
                changed = true;
            }
            if !active && bps == 0 {
                progress.active_indices.remove(&index);
            }
        }
        if changed {
            self.publish_locked(&mut progress);
        }
    }

    /// 内部中止（FailFast）。
    pub(crate) fn abort(&self) {
        let progress = lock(&self.progress);
        if progress.terminal.is_none() {
            self.control.send_modify(|c| c.abort = true);
            self.gate.set_closed(true);
        }
    }

    /// 写入终态。结果由文件状态推导。
    pub(crate) fn finish(&self) -> TaskState {
        let mut progress = lock(&self.progress);
        if let Some(state) = progress.terminal {
            return state;
        }
        let control = *self.control.borrow();
        let expecting_cancel = control.cancel.is_some() || control.abort;
        let mut failed = false;
        let mut cancelled = false;
        for file in &mut progress.files {
            file.bytes_per_second = 0;
            match file.state {
                FileState::Failed(_) => failed = true,
                FileState::Completed | FileState::SkippedVerified => {}
                FileState::Cancelled => cancelled = true,
                _ if expecting_cancel => {
                    file.state = FileState::Cancelled;
                    cancelled = true;
                }
                _ => {
                    let err = error(ErrorKind::Internal, "file worker terminated unexpectedly")
                        .for_file(&file.id);
                    file.state = FileState::Failed(err);
                    failed = true;
                }
            }
        }
        progress.active_indices.clear();
        let state = if failed {
            TaskState::Failed
        } else if cancelled {
            TaskState::Cancelled
        } else {
            TaskState::Succeeded
        };
        progress.terminal = Some(state);
        self.publish_locked(&mut progress);
        state
    }

    async fn wait_terminal(&self) -> TaskSnapshot {
        let mut rx = self.revision.subscribe();
        loop {
            {
                let _ = *rx.borrow_and_update();
                if self.is_terminal() {
                    return self.snapshot();
                }
            }
            if rx.changed().await.is_err() {
                return self.snapshot();
            }
        }
    }

    pub(crate) async fn pause_inner(&self) -> Result<(), DownloadError> {
        {
            let mut progress = lock(&self.progress);
            if progress.terminal.is_some() {
                return Err(invalid_state("task already finished"));
            }
            let control = *self.control.borrow();
            if control.cancel.is_some() || control.abort {
                return Err(invalid_state("task is being cancelled"));
            }
            if !control.paused {
                self.control.send_modify(|c| c.paused = true);
                self.gate.set_closed(true);
                self.publish_locked(&mut progress);
            }
        }
        self.gate.drained().await;
        Ok(())
    }

    pub(crate) fn resume_inner(&self) -> Result<(), DownloadError> {
        let mut progress = lock(&self.progress);
        if progress.terminal.is_some() {
            return Err(invalid_state("task already finished"));
        }
        let control = *self.control.borrow();
        if control.cancel.is_some() || control.abort {
            return Err(invalid_state("task is being cancelled"));
        }
        if control.paused {
            self.control.send_modify(|c| c.paused = false);
            self.gate.set_closed(false);
            self.publish_locked(&mut progress);
        }
        Ok(())
    }

    pub(crate) async fn cancel_inner(&self, partial: PartialFiles) -> Result<(), DownloadError> {
        {
            let progress = lock(&self.progress);
            match progress.terminal {
                Some(TaskState::Cancelled) => return Ok(()),
                Some(_) => return Err(invalid_state("task already finished")),
                None => {}
            }
            if self.control.borrow().cancel.is_none() {
                self.control.send_modify(|c| c.cancel = Some(partial));
                self.gate.set_closed(true);
            }
        }
        let snapshot = self.wait_terminal().await;
        match snapshot.state {
            // 与最后一次发布竞争时，成功或失败优先。
            TaskState::Cancelled | TaskState::Succeeded | TaskState::Failed => Ok(()),
            _ => Err(error(
                ErrorKind::Internal,
                "task did not reach a final state",
            )),
        }
    }
}

fn invalid_state(message: &str) -> DownloadError {
    error(ErrorKind::InvalidState, message)
}

/// 对外暴露的句柄包装，持有任务共享状态。
pub(crate) struct PublicTask {
    pub(crate) handle: Arc<TaskHandle>,
}

impl DownloadTask for PublicTask {
    fn id(&self) -> &JobId {
        &self.handle.id
    }

    fn snapshot(&self) -> TaskSnapshot {
        self.handle.snapshot()
    }

    fn changed(&self, after: u64) -> Operation<'_, TaskSnapshot> {
        let mut rx = self.handle.revision.subscribe();
        Box::pin(async move {
            loop {
                {
                    let rev = *rx.borrow_and_update();
                    if rev > after || self.handle.is_terminal() {
                        return Ok(self.handle.snapshot());
                    }
                }
                if rx.changed().await.is_err() {
                    return Ok(self.handle.snapshot());
                }
            }
        })
    }

    fn pause(&self) -> Operation<'_, ()> {
        Box::pin(self.handle.pause_inner())
    }

    fn resume(&self) -> Operation<'_, ()> {
        Box::pin(async move { self.handle.resume_inner() })
    }

    fn cancel(&self, partial: PartialFiles) -> Operation<'_, ()> {
        Box::pin(self.handle.cancel_inner(partial))
    }

    fn wait(&self) -> Operation<'_, TaskSnapshot> {
        Box::pin(async move { Ok(self.handle.wait_terminal().await) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FileId;

    #[tokio::test]
    async fn large_batch_lazy_snapshots_and_observers() {
        let count = 2_000usize;
        let files: Vec<FileSnapshot> = (0..count)
            .map(|i| FileSnapshot {
                id: FileId(format!("f-{i}")),
                state: FileState::Queued,
                total_bytes: Some(100),
                completed_bytes: 0,
                received_bytes: 0,
                bytes_per_second: 0,
                retries: 0,
            })
            .collect();
        let handle = TaskHandle::new(JobId("batch".into()), files);
        let pub_task = PublicTask {
            handle: handle.clone(),
        };

        handle.mark_started();
        for i in 0..count {
            handle.update_file(i, |f| f.state = FileState::Downloading);
            handle.update_bytes(i, |f| {
                f.completed_bytes = 50;
                f.received_bytes = 50;
            });
            if i % 500 == 0 {
                handle.tick();
            }
        }
        handle.mark_file_failed(7, error(ErrorKind::Internal, "boom"));
        for i in 0..count {
            if i != 7 {
                handle.update_file(i, |f| {
                    f.state = FileState::Completed;
                    f.completed_bytes = 100;
                });
            }
        }
        let terminal = handle.finish();
        assert_eq!(terminal, TaskState::Failed);

        let s0 = pub_task.snapshot();
        let s1 = pub_task.changed(0).await.unwrap();
        let s2 = pub_task.wait().await.unwrap();
        assert_eq!(s0.revision, s1.revision);
        assert_eq!(s1.revision, s2.revision);
        assert_eq!(s2.state, TaskState::Failed);
        assert!(matches!(s2.files[7].state, FileState::Failed(_)));
    }
}
