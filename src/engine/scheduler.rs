//! 实例级资源调度器。
//!
//! 调度器同时约束活动文件数、总请求数、单主机请求数与单文件请求数，并提供共享限速。
//! 等待者按先来先服务排队；受某项限制阻塞的等待者不会挡住其后可立即运行的等待者。
//! 分段下载每完成一段就归还请求槽并重新排队，因此单个大文件无法长期独占队列。
//!
//! 调度器不依赖异步执行器：许可的等待 Future 只依靠 [`Waker`] 唤醒，
//! 外部代码可以与内置下载器共享同一个调度器，也可以单独使用它来管理自己的工作。
//!
//! ```
//! use std::num::NonZeroUsize;
//! use download_api::{Scheduler, SchedulerLimits};
//!
//! # async fn demo() {
//! let one = NonZeroUsize::new(1).unwrap();
//! let scheduler = Scheduler::new(SchedulerLimits {
//!     concurrent_files: one,
//!     concurrent_requests: NonZeroUsize::new(4).unwrap(),
//!     requests_per_host: NonZeroUsize::new(2).unwrap(),
//!     requests_per_file: NonZeroUsize::new(2).unwrap(),
//!     bytes_per_second: None,
//! });
//! let file = scheduler.acquire_file().await;
//! let key = scheduler.new_file_key();
//! let request = scheduler.acquire_request("example.com", key).await;
//! // ……执行请求……
//! drop(request);
//! drop(file);
//! # }
//! ```

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use crate::ResourceLimits;

/// 调度器的并发与带宽限制。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchedulerLimits {
    pub concurrent_files: NonZeroUsize,
    pub concurrent_requests: NonZeroUsize,
    pub requests_per_host: NonZeroUsize,
    pub requests_per_file: NonZeroUsize,
    /// 所有请求共享的正文速率上限，None 表示不限制。
    pub bytes_per_second: Option<NonZeroU64>,
}

impl From<&ResourceLimits> for SchedulerLimits {
    fn from(limits: &ResourceLimits) -> Self {
        Self {
            concurrent_files: limits.concurrent_files,
            concurrent_requests: limits.concurrent_requests,
            requests_per_host: limits.requests_per_host,
            requests_per_file: limits.requests_per_file,
            bytes_per_second: limits.bytes_per_second,
        }
    }
}

/// 标识同一文件的请求，用于单文件请求数限制。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FileKey(u64);

/// 某一时刻的调度器占用情况。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SchedulerStats {
    pub active_files: usize,
    pub active_requests: usize,
    pub queued_files: usize,
    pub queued_requests: usize,
}

pub struct Scheduler {
    limits: SchedulerLimits,
    state: Mutex<State>,
    bandwidth: Mutex<Option<Instant>>,
    next_key: AtomicU64,
}

#[derive(Default)]
struct State {
    active_files: usize,
    active_requests: usize,
    per_host: HashMap<String, usize>,
    per_file: HashMap<FileKey, usize>,
    waiters: VecDeque<Waiter>,
    next_id: u64,
}

struct Waiter {
    id: u64,
    kind: Kind,
    granted: bool,
    waker: Option<Waker>,
}

#[derive(Clone)]
enum Kind {
    File,
    Request { host: String, file: FileKey },
}

/// 带宽突发容量：允许领先于平均速率的时间。
const BURST: Duration = Duration::from_millis(100);

impl Scheduler {
    pub fn new(limits: SchedulerLimits) -> Arc<Self> {
        Arc::new(Self {
            limits,
            state: Mutex::new(State::default()),
            bandwidth: Mutex::new(None),
            next_key: AtomicU64::new(1),
        })
    }

    pub fn from_resource_limits(limits: &ResourceLimits) -> Arc<Self> {
        Self::new(SchedulerLimits::from(limits))
    }

    pub fn limits(&self) -> &SchedulerLimits {
        &self.limits
    }

    /// 分配新的文件键。
    pub fn new_file_key(&self) -> FileKey {
        FileKey(self.next_key.fetch_add(1, Ordering::Relaxed))
    }

    /// 非阻塞地尝试获取活动文件槽；若不满足限制或队列中有可立即运行的等待者则返回 None。
    pub fn try_acquire_file(self: &Arc<Self>) -> Option<FilePermit> {
        let mut state = lock(&self.state);
        if !self.fits(&state, &Kind::File)
            || state
                .waiters
                .iter()
                .any(|w| !w.granted && self.fits(&state, &w.kind))
        {
            return None;
        }
        Self::take(&mut state, &Kind::File);
        Some(FilePermit {
            scheduler: self.clone(),
        })
    }

    /// 非阻塞地尝试获取请求槽；若不满足限制或队列中有可立即运行的等待者则返回 None。
    pub fn try_acquire_request(
        self: &Arc<Self>,
        host: &str,
        file: FileKey,
    ) -> Option<RequestPermit> {
        let kind = Kind::Request {
            host: host.to_ascii_lowercase(),
            file,
        };
        let mut state = lock(&self.state);
        if !self.fits(&state, &kind)
            || state
                .waiters
                .iter()
                .any(|w| !w.granted && self.fits(&state, &w.kind))
        {
            return None;
        }
        Self::take(&mut state, &kind);
        Some(RequestPermit {
            scheduler: self.clone(),
            kind,
        })
    }

    /// 等待一个活动文件槽。丢弃返回的 Future 会撤销排队。
    pub fn acquire_file(self: &Arc<Self>) -> Acquire<FilePermit> {
        Acquire::new(self.clone(), Kind::File)
    }

    /// 等待一个请求槽，同时受总数、主机和文件三项限制。主机名不区分大小写。
    pub fn acquire_request(self: &Arc<Self>, host: &str, file: FileKey) -> Acquire<RequestPermit> {
        Acquire::new(
            self.clone(),
            Kind::Request {
                host: host.to_ascii_lowercase(),
                file,
            },
        )
    }

    /// 为即将处理的 `bytes` 字节预约带宽，返回调用方应等待的时长。
    /// 未设置限速时总是返回零。等待由调用方以任意计时器完成。
    pub fn reserve_bandwidth(&self, bytes: u64) -> Duration {
        let Some(rate) = self.limits.bytes_per_second else {
            return Duration::ZERO;
        };
        let cost = Duration::from_secs_f64(bytes as f64 / rate.get() as f64);
        let now = Instant::now();
        let mut tat = lock(&self.bandwidth);
        let start = match *tat {
            Some(t) if t > now => t,
            _ => now,
        };
        let next = start + cost;
        *tat = Some(next);
        next.saturating_duration_since(now + BURST)
    }

    pub fn stats(&self) -> SchedulerStats {
        let state = lock(&self.state);
        let mut stats = SchedulerStats {
            active_files: state.active_files,
            active_requests: state.active_requests,
            ..SchedulerStats::default()
        };
        for w in state.waiters.iter().filter(|w| !w.granted) {
            match w.kind {
                Kind::File => stats.queued_files += 1,
                Kind::Request { .. } => stats.queued_requests += 1,
            }
        }
        stats
    }

    fn fits(&self, state: &State, kind: &Kind) -> bool {
        match kind {
            Kind::File => state.active_files < self.limits.concurrent_files.get(),
            Kind::Request { host, file } => {
                state.active_requests < self.limits.concurrent_requests.get()
                    && state.per_host.get(host).copied().unwrap_or(0)
                        < self.limits.requests_per_host.get()
                    && state.per_file.get(file).copied().unwrap_or(0)
                        < self.limits.requests_per_file.get()
            }
        }
    }

    fn take(state: &mut State, kind: &Kind) {
        match kind {
            Kind::File => state.active_files += 1,
            Kind::Request { host, file } => {
                state.active_requests += 1;
                *state.per_host.entry(host.clone()).or_default() += 1;
                *state.per_file.entry(*file).or_default() += 1;
            }
        }
    }

    fn give_back(state: &mut State, kind: &Kind) {
        match kind {
            Kind::File => state.active_files = state.active_files.saturating_sub(1),
            Kind::Request { host, file } => {
                state.active_requests = state.active_requests.saturating_sub(1);
                if let Some(n) = state.per_host.get_mut(host) {
                    *n -= 1;
                    if *n == 0 {
                        state.per_host.remove(host);
                    }
                }
                if let Some(n) = state.per_file.get_mut(file) {
                    *n -= 1;
                    if *n == 0 {
                        state.per_file.remove(file);
                    }
                }
            }
        }
    }

    /// 按队列顺序授予所有当前可满足的等待者，返回需要唤醒的 Waker。
    fn dispatch(&self, state: &mut State) -> Vec<Waker> {
        let mut wake = Vec::new();
        for index in 0..state.waiters.len() {
            if state.waiters[index].granted {
                continue;
            }
            let kind = state.waiters[index].kind.clone();
            if self.fits(state, &kind) {
                Self::take(state, &kind);
                let waiter = &mut state.waiters[index];
                waiter.granted = true;
                if let Some(w) = waiter.waker.take() {
                    wake.push(w);
                }
            }
        }
        wake
    }

    fn release(&self, kind: &Kind) {
        let wake = {
            let mut state = lock(&self.state);
            Self::give_back(&mut state, kind);
            self.dispatch(&mut state)
        };
        wake.into_iter().for_each(Waker::wake);
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// 许可获取 Future。
pub struct Acquire<P> {
    scheduler: Arc<Scheduler>,
    kind: Kind,
    id: Option<u64>,
    done: bool,
    _permit: std::marker::PhantomData<fn() -> P>,
}

impl<P> Acquire<P> {
    fn new(scheduler: Arc<Scheduler>, kind: Kind) -> Self {
        Self {
            scheduler,
            kind,
            id: None,
            done: false,
            _permit: std::marker::PhantomData,
        }
    }
}

impl<P> Unpin for Acquire<P> {}

impl Future for Acquire<FilePermit> {
    type Output = FilePermit;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<FilePermit> {
        self.poll_grant(cx).map(|()| FilePermit {
            scheduler: self.scheduler.clone(),
        })
    }
}

impl Future for Acquire<RequestPermit> {
    type Output = RequestPermit;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<RequestPermit> {
        self.poll_grant(cx).map(|()| RequestPermit {
            scheduler: self.scheduler.clone(),
            kind: self.kind.clone(),
        })
    }
}

impl<P> Acquire<P> {
    fn poll_grant(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let this = self;
        assert!(!this.done, "Acquire polled after completion");
        let wake;
        {
            let mut state = lock(&this.scheduler.state);
            let id = match this.id {
                Some(id) => id,
                None => {
                    let id = state.next_id;
                    state.next_id += 1;
                    state.waiters.push_back(Waiter {
                        id,
                        kind: this.kind.clone(),
                        granted: false,
                        waker: None,
                    });
                    this.id = Some(id);
                    id
                }
            };
            wake = this.scheduler.dispatch(&mut state);
            let index = state
                .waiters
                .iter()
                .position(|w| w.id == id)
                .expect("waiter registered");
            if state.waiters[index].granted {
                state.waiters.remove(index);
                this.done = true;
                this.id = None;
            } else {
                state.waiters[index].waker = Some(cx.waker().clone());
            }
        }
        wake.into_iter().for_each(Waker::wake);
        if this.done {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

impl<P> Drop for Acquire<P> {
    fn drop(&mut self) {
        let Some(id) = self.id else { return };
        let wake = {
            let mut state = lock(&self.scheduler.state);
            let Some(index) = state.waiters.iter().position(|w| w.id == id) else {
                return;
            };
            let waiter = state.waiters.remove(index).expect("index valid");
            if waiter.granted {
                Scheduler::give_back(&mut state, &waiter.kind);
            }
            self.scheduler.dispatch(&mut state)
        };
        wake.into_iter().for_each(Waker::wake);
    }
}

/// 活动文件槽，丢弃时归还。
pub struct FilePermit {
    scheduler: Arc<Scheduler>,
}

impl Drop for FilePermit {
    fn drop(&mut self) {
        self.scheduler.release(&Kind::File);
    }
}

/// 请求槽，丢弃时归还。
pub struct RequestPermit {
    scheduler: Arc<Scheduler>,
    kind: Kind,
}

impl Drop for RequestPermit {
    fn drop(&mut self) {
        self.scheduler.release(&self.kind);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Wake;

    struct Flag(std::sync::atomic::AtomicBool);
    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn poll<F: Future + Unpin>(f: &mut F, flag: &Arc<Flag>) -> Poll<F::Output> {
        let waker = Waker::from(flag.clone());
        let mut cx = Context::from_waker(&waker);
        Pin::new(f).poll(&mut cx)
    }

    fn limits(requests: usize, per_host: usize, per_file: usize) -> SchedulerLimits {
        SchedulerLimits {
            concurrent_files: NonZeroUsize::new(1).unwrap(),
            concurrent_requests: NonZeroUsize::new(requests).unwrap(),
            requests_per_host: NonZeroUsize::new(per_host).unwrap(),
            requests_per_file: NonZeroUsize::new(per_file).unwrap(),
            bytes_per_second: None,
        }
    }

    #[test]
    fn host_limit_does_not_block_other_hosts() {
        let s = Scheduler::new(limits(3, 1, 3));
        let flag = Arc::new(Flag(Default::default()));
        let (fa, fb) = (s.new_file_key(), s.new_file_key());
        let mut a1 = s.acquire_request("a", fa);
        let p1 = match poll(&mut a1, &flag) {
            Poll::Ready(p) => p,
            Poll::Pending => panic!("first request must be granted"),
        };
        let mut a2 = s.acquire_request("A", fa);
        assert!(poll(&mut a2, &flag).is_pending());
        let mut b1 = s.acquire_request("b", fb);
        assert!(poll(&mut b1, &flag).is_ready());
        drop(p1);
        assert!(flag.0.load(Ordering::SeqCst));
        assert!(poll(&mut a2, &flag).is_ready());
    }

    #[test]
    fn dropping_a_granted_waiter_returns_the_slot() {
        let s = Scheduler::new(limits(1, 1, 1));
        let flag = Arc::new(Flag(Default::default()));
        let mut f1 = s.acquire_file();
        let p = match poll(&mut f1, &flag) {
            Poll::Ready(p) => p,
            Poll::Pending => panic!(),
        };
        let mut f2 = s.acquire_file();
        assert!(poll(&mut f2, &flag).is_pending());
        drop(p); // f2 获得授权但尚未被轮询
        drop(f2);
        assert_eq!(s.stats().active_files, 0);
        let mut f3 = s.acquire_file();
        assert!(poll(&mut f3, &flag).is_ready());
    }

    #[test]
    fn bandwidth_reservation_accumulates() {
        let s = Scheduler::new(SchedulerLimits {
            bytes_per_second: NonZeroU64::new(1000),
            ..limits(1, 1, 1)
        });
        assert_eq!(s.reserve_bandwidth(50), Duration::ZERO);
        let wait = s.reserve_bandwidth(1000);
        assert!(wait > Duration::from_millis(800) && wait <= Duration::from_millis(950));
    }

    #[test]
    fn try_acquire_and_per_file_limit() {
        let s = Scheduler::from_resource_limits(&ResourceLimits {
            concurrent_files: NonZeroUsize::new(1).unwrap(),
            concurrent_requests: NonZeroUsize::new(4).unwrap(),
            requests_per_host: NonZeroUsize::new(4).unwrap(),
            requests_per_file: NonZeroUsize::new(2).unwrap(),
            buffer_bytes: NonZeroUsize::new(1024).unwrap(),
            bytes_per_second: None,
            reserve_bytes: 0,
            max_file_bytes: None,
        });
        let f1 = s.try_acquire_file().expect("first file permit");
        assert!(s.try_acquire_file().is_none());
        drop(f1);
        assert!(s.try_acquire_file().is_some());

        let k1 = s.new_file_key();
        let k2 = s.new_file_key();
        let r1 = s.try_acquire_request("host", k1).unwrap();
        let r2 = s.try_acquire_request("host", k1).unwrap();
        assert!(s.try_acquire_request("host", k1).is_none());
        let r3 = s.try_acquire_request("host", k2).unwrap();
        drop((r1, r2, r3));
        assert_eq!(s.stats().active_requests, 0);
    }
}
