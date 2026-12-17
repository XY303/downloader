//! 单文件传输调度、请求超时与重试退避。

mod attempt;
mod probe;

use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::task::JoinSet;

use crate::engine::http::{self};
use crate::engine::util::{ErrorExt, backoff, timeout};
use crate::{DownloadError, ErrorKind, FileState, Segmentation, TimeoutKind};

use super::{Attempt, FileCtx, Signals, Stop, fail, lock, net_error};

impl FileCtx {
    pub(super) async fn transfer(self: &Arc<Self>) -> Result<(), Stop> {
        let complete_non_empty = {
            let inner = lock(&self.inner);
            inner
                .total
                .is_some_and(|total| total > 0 && inner.done.is_complete(total))
        };
        if complete_non_empty {
            self.validate_complete_checkpoint().await?;
            return Ok(());
        }
        self.maybe_probe().await?;
        let plan = self.segment_plan();
        self.set_phase(FileState::Downloading);
        match plan {
            Some((total, segment)) => self.clone().run_segmented(total, segment).await,
            None => {
                let start = lock(&self.inner).done.prefix_end();
                let end = self.spec.request.range.map(|r| r.length.get());
                self.fetch(start, end).await
            }
        }
    }

    fn segment_plan(&self) -> Option<(u64, u64)> {
        let Segmentation::Auto {
            threshold_bytes,
            segment_bytes,
        } = self.engine.config.segmentation
        else {
            return None;
        };
        if self.engine.config.limits.requests_per_file.get() < 2 {
            return None;
        }
        let inner = lock(&self.inner);
        let total = inner.total?;
        let ranges = inner.probe.as_ref().is_some_and(|p| p.ranges);
        let validator = inner.etag.is_some() || inner.last_modified.is_some();
        let remaining = total.saturating_sub(inner.done.covered());
        if !inner.segmented_ok
            || !ranges
            || !validator
            || total < threshold_bytes.get()
            || remaining <= segment_bytes.get()
        {
            return None;
        }
        Some((total, segment_bytes.get()))
    }

    async fn run_segmented(self: Arc<Self>, total: u64, segment: u64) -> Result<(), Stop> {
        self.ensure_allocated(total)?;
        let mut queue = VecDeque::new();
        for (start, end) in lock(&self.inner).done.gaps(total) {
            let mut s = start;
            while s < end {
                let e = s.saturating_add(segment).min(end);
                queue.push_back((s, e));
                s = e;
            }
        }
        let workers = self
            .engine
            .config
            .limits
            .requests_per_file
            .get()
            .min(queue.len());
        let queue = Arc::new(Mutex::new(queue));
        let mut set = JoinSet::new();
        for _ in 0..workers {
            let ctx = self.clone();
            let queue = queue.clone();
            set.spawn(async move {
                loop {
                    let next = lock(&queue).pop_front();
                    let Some((start, end)) = next else {
                        return Ok(());
                    };
                    ctx.fetch(start, Some(end)).await?;
                }
            });
        }
        let mut first: Option<Stop> = None;
        while let Some(joined) = set.join_next().await {
            let result =
                joined.unwrap_or_else(|_| Err(fail(ErrorKind::Internal, "segment task panicked")));
            if let Err(stop) = result {
                self.abort.send_replace(true);
                if first.as_ref().is_none_or(|f| stop.rank() > f.rank()) {
                    first = Some(stop);
                }
            }
        }
        self.abort.send_replace(false);
        if let Some(stop) = first {
            return Err(stop);
        }
        if !lock(&self.inner).done.is_complete(total) {
            return Err(fail(ErrorKind::Internal, "segments left a gap"));
        }
        Ok(())
    }

    /// 下载本地区间 `[start, end)`；`end` 为 None 表示读到流结束。含有界重试与镜像切换。
    async fn fetch(&self, start: u64, end: Option<u64>) -> Result<(), Stop> {
        let sources = self.spec.sources.len();
        let mut sig = self.signals();
        let mut pos = start;
        let mut retries = 0u32;
        let mut source = lock(&self.inner).preferred_source;
        loop {
            if let Some(stop) = sig.current() {
                return Err(stop);
            }
            if end.is_some_and(|e| pos >= e) {
                return Ok(());
            }
            let url = &self.spec.sources[source].url;
            let permit = tokio::select! {
                p = self.engine.scheduler.acquire_request(&http::host_key(url), self.key) => p,
                s = sig.interrupted() => return Err(s),
            };
            let result = self.attempt(source, &mut pos, end, &mut sig).await;
            drop(permit);
            match result {
                Ok(()) => {
                    lock(&self.inner).preferred_source = source;
                    return Ok(());
                }
                Err(Attempt::Stop(stop)) => return Err(stop.with_source(source)),
                Err(Attempt::Retry { error, retry_after }) => {
                    let error = error.for_file(self.fid()).for_source(source);
                    self.wait_retry_backoff(&mut retries, error, retry_after, &mut sig)
                        .await?;
                    if sources > 1 {
                        source = (source + 1) % sources;
                    }
                }
            }
        }
    }

    async fn wait_retry_backoff(
        &self,
        retries: &mut u32,
        err: DownloadError,
        retry_after: Option<Duration>,
        sig: &mut Signals,
    ) -> Result<(), Stop> {
        let policy = &self.engine.config.retry;
        if *retries >= policy.max_retries {
            return Err(Stop::Fail(err));
        }
        *retries += 1;
        self.add_retry();
        let mut delay = backoff(policy, *retries);
        if policy.respect_retry_after
            && let Some(wait) = retry_after
        {
            if wait > policy.max_delay {
                let mut e = err;
                e.message = format!(
                    "{}; Retry-After of {}s exceeds the allowed delay",
                    e.message,
                    wait.as_secs()
                );
                return Err(Stop::Fail(e));
            }
            delay = delay.max(wait);
        }
        self.set_retrying(Some((delay, err)));
        let interrupted = tokio::select! {
            _ = tokio::time::sleep(delay) => None,
            s = sig.interrupted() => Some(s),
        };
        self.set_retrying(None);
        match interrupted {
            Some(stop) => Err(stop),
            None => Ok(()),
        }
    }

    /// 等待网络 Future，处理停滞、空闲超时、请求时限与控制信号。
    async fn net<F: Future>(
        &self,
        fut: F,
        deadline: Option<tokio::time::Instant>,
        sig: &mut Signals,
    ) -> Result<F::Output, Attempt> {
        let net = &self.engine.config.network;
        tokio::pin!(fut);
        let started = tokio::time::Instant::now();
        let mut stalled = false;
        let result = loop {
            let mark = started
                + if stalled {
                    net.idle_timeout
                } else {
                    net.stall_threshold
                };
            let hard = async {
                match deadline {
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                out = &mut fut => break Ok(out),
                stop = sig.interrupted() => break Err(Attempt::Stop(stop)),
                _ = hard => break Err(net_error(timeout(TimeoutKind::Request))),
                _ = tokio::time::sleep_until(mark) => {
                    if stalled {
                        break Err(net_error(timeout(TimeoutKind::Idle)));
                    }
                    stalled = true;
                    self.stream_stalled(true);
                }
            }
        };
        if stalled {
            self.stream_stalled(false);
        }
        result
    }
}
