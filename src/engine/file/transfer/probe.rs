//! 完整断点校验与分段下载前的远端探测。

use reqwest::Method;
use reqwest::header::HeaderMap;

use crate::engine::http::{self};
use crate::engine::util::{ErrorExt, error, is_retryable};
use crate::{ErrorKind, FileState, Segmentation};

use super::super::{Attempt, FileCtx, Probe, Stop, fail, lock, restart};

impl FileCtx {
    /// 已有完整断点但无摘要时，必须向远端确认版本与长度未变化后方可发布。
    pub(super) async fn validate_complete_checkpoint(&self) -> Result<(), Stop> {
        let (persisted, total, etag, last_modified, pinned_source, preferred_source) = {
            let inner = lock(&self.inner);
            (
                inner.persisted,
                inner.total,
                inner.etag.clone(),
                inner.last_modified.clone(),
                inner.source.clone(),
                inner.preferred_source,
            )
        };
        if !persisted || self.spec.request.checksum.is_some() {
            return Ok(());
        }
        self.set_phase(FileState::Probing);
        let sources = self.spec.sources.len();
        let mut source_index = preferred_source;
        let mut retries = 0u32;
        let mut sig = self.signals();
        loop {
            if let Some(stop) = sig.current() {
                return Err(stop);
            }
            let source = &self.spec.sources[source_index];
            let permit = tokio::select! {
                p = self.engine.scheduler.acquire_request(&http::host_key(&source.url), self.key) => p,
                s = sig.interrupted() => return Err(s),
            };
            let deadline = self
                .engine
                .config
                .network
                .request_timeout
                .map(|t| tokio::time::Instant::now() + t);
            let stream = self.stream_started();
            let send = http::send(
                &self.engine.client,
                &self.engine.config.network,
                source,
                Method::HEAD,
                HeaderMap::new(),
            );
            let outcome = self.net(send, deadline, &mut sig).await;
            drop(stream);
            drop(permit);

            let response = match outcome {
                Ok(Ok(resp)) => resp,
                Ok(Err(mapped)) => {
                    if is_retryable(mapped.kind) {
                        self.wait_retry_backoff(
                            &mut retries,
                            mapped.for_file(self.fid()).for_source(source_index),
                            None,
                            &mut sig,
                        )
                        .await?;
                        if sources > 1 {
                            source_index = (source_index + 1) % sources;
                        }
                        continue;
                    }
                    return Err(Stop::Fail(mapped).with_source(source_index));
                }
                Err(Attempt::Stop(stop)) => return Err(stop.with_source(source_index)),
                Err(Attempt::Retry { error, retry_after }) => {
                    self.wait_retry_backoff(
                        &mut retries,
                        error.for_file(self.fid()).for_source(source_index),
                        retry_after,
                        &mut sig,
                    )
                    .await?;
                    if sources > 1 {
                        source_index = (source_index + 1) % sources;
                    }
                    continue;
                }
            };

            let status = response.status().as_u16();
            let headers = response.headers();
            if matches!(status, 405 | 501) {
                return Err(restart(
                    ErrorKind::StaleCheckpoint,
                    "server rejected HEAD so checkpoint version cannot be verified",
                )
                .with_source(source_index));
            }
            if !response.status().is_success() {
                let err = error(
                    ErrorKind::HttpStatus(status),
                    format!("server responded with HTTP {status}"),
                )
                .for_file(self.fid())
                .for_source(source_index);
                if is_retryable(err.kind) {
                    let retry_after = if matches!(status, 429 | 503) {
                        http::retry_after(headers)
                    } else {
                        None
                    };
                    self.wait_retry_backoff(&mut retries, err, retry_after, &mut sig)
                        .await?;
                    if sources > 1 {
                        source_index = (source_index + 1) % sources;
                    }
                    continue;
                }
                return Err(Stop::Fail(err));
            }

            let resp_etag = http::strong_etag(headers);
            let resp_modified = http::last_modified(headers);
            let length = if http::has_content_encoding(headers) {
                None
            } else {
                http::content_length(headers)
            };
            let fingerprint = http::source_fingerprint(&source.url);
            let same_source = pinned_source.as_deref().is_none_or(|p| p == fingerprint);

            if self.spec.request.range.is_none()
                && let (Some(known), Some(remote)) = (total, length)
                && known != remote
            {
                return Err(restart(ErrorKind::StaleCheckpoint, "remote length changed")
                    .with_source(source_index));
            }
            let matched = (etag.is_some() && resp_etag == etag)
                || (same_source
                    && etag.is_none()
                    && last_modified.is_some()
                    && resp_modified == last_modified);
            if matched {
                lock(&self.inner).preferred_source = source_index;
                return Ok(());
            }
            return Err(restart(
                ErrorKind::StaleCheckpoint,
                "remote resource version could not be verified",
            )
            .with_source(source_index));
        }
    }

    /// 仅在可能分段时发送 HEAD 探测。失败不影响后续 GET。
    pub(super) async fn maybe_probe(&self) -> Result<(), Stop> {
        let Segmentation::Auto {
            threshold_bytes, ..
        } = self.engine.config.segmentation
        else {
            return Ok(());
        };
        let (skip, source_index) = {
            let inner = lock(&self.inner);
            let small = inner.total.is_some_and(|t| t < threshold_bytes.get());
            (
                inner.probed
                    || !inner.segmented_ok
                    || small
                    || self.engine.config.limits.requests_per_file.get() < 2,
                inner.preferred_source,
            )
        };
        if skip {
            return Ok(());
        }
        self.set_phase(FileState::Probing);
        let source = &self.spec.sources[source_index];
        let mut sig = self.signals();
        let permit = tokio::select! {
            p = self.engine.scheduler.acquire_request(&http::host_key(&source.url), self.key) => p,
            s = sig.interrupted() => return Err(s),
        };
        let send = http::send(
            &self.engine.client,
            &self.engine.config.network,
            source,
            Method::HEAD,
            HeaderMap::new(),
        );
        let response = tokio::select! {
            r = tokio::time::timeout(self.engine.config.network.idle_timeout, send) => r,
            s = sig.interrupted() => return Err(s),
        };
        drop(permit);
        let mut inner = lock(&self.inner);
        inner.probed = true;
        let Ok(Ok(response)) = response else {
            return Ok(());
        };
        if !response.status().is_success() {
            return Ok(());
        }
        let headers = response.headers();
        let etag = http::strong_etag(headers);
        let modified = http::last_modified(headers);
        let has_data = !inner.done.is_empty();
        if has_data {
            if inner.etag.is_some() && etag.is_some() && inner.etag != etag {
                return Err(restart(
                    ErrorKind::StaleCheckpoint,
                    "remote resource changed",
                ));
            }
            if inner.etag.is_none()
                && inner.last_modified.is_some()
                && modified.is_some()
                && inner.last_modified != modified
            {
                return Err(restart(
                    ErrorKind::StaleCheckpoint,
                    "remote resource changed",
                ));
            }
        } else {
            inner.etag = etag;
            inner.last_modified = modified;
            inner.source = Some(http::source_fingerprint(&source.url));
        }
        let length = if http::has_content_encoding(headers) {
            None
        } else {
            http::content_length(headers)
        };
        if self.spec.request.range.is_none()
            && inner.total.is_none()
            && let Some(length) = length
        {
            if let Some(max) = self.engine.config.limits.max_file_bytes
                && length > max.get()
            {
                return Err(fail(
                    ErrorKind::SizeLimit,
                    "remote file exceeds max_file_bytes",
                ));
            }
            inner.total = Some(length);
        }
        inner.probe = Some(Probe {
            ranges: http::accepts_ranges(headers),
        });
        Ok(())
    }
}
