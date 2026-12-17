//! 单次 HTTP 下载、响应校验与数据写入。

use std::sync::atomic::Ordering;

use reqwest::Method;
use reqwest::header::{self, HeaderMap, HeaderValue};

use crate::engine::http::{self, ContentRange};
use crate::engine::sys::write_all_at;
use crate::engine::util::{error, io_error, is_retryable};
use crate::{Checksum, ErrorKind, ResumePolicy};

use super::super::{
    Attempt, FLUSH_BYTES, FLUSH_INTERVAL, FileCtx, SPACE_CHECK_BYTES, Signals, Stop, fail, lock,
    net_error, restart,
};

impl FileCtx {
    pub(super) async fn attempt(
        &self,
        source_index: usize,
        pos: &mut u64,
        end: Option<u64>,
        sig: &mut Signals,
    ) -> Result<(), Attempt> {
        let request = &self.spec.request;
        let source = &self.spec.sources[source_index];
        let config = &self.engine.config;
        let explicit = request.range;
        let remote_base = explicit.map_or(0, |r| r.start);
        let fingerprint = http::source_fingerprint(&source.url);
        let (mut total, mut etag, mut modified, pinned_source, persisted, mut has_data) = {
            let inner = lock(&self.inner);
            (
                inner.total,
                inner.etag.clone(),
                inner.last_modified.clone(),
                inner.source.clone(),
                inner.persisted,
                !inner.done.is_empty(),
            )
        };
        let mut same_source = pinned_source.as_deref().is_none_or(|p| p == fingerprint);
        let trusted_checksum = has_trusted_checksum(request.checksum.as_ref());
        let can_safely_resume =
            trusted_checksum || etag.is_some() || (same_source && modified.is_some());
        if has_data && !can_safely_resume {
            if persisted && request.resume == ResumePolicy::RequireIfPresent {
                return Err(fail(
                    ErrorKind::StaleCheckpoint,
                    "cannot verify resource version to resume safely",
                )
                .into());
            }
            if end.is_some() && explicit.is_none() {
                return Err(restart(
                    ErrorKind::StaleCheckpoint,
                    "cannot verify resource version to resume safely",
                )
                .into());
            }
            // 无法确认远端版本时，清空已有数据并从第 0 字节重新下载，禁止带 Range 拼接。
            self.reset_data(false).await?;
            *pos = 0;
            has_data = false;
            etag = None;
            modified = None;
            same_source = true;
            total = lock(&self.inner).total;
        }

        let use_range = explicit.is_some() || *pos > 0 || (end.is_some() && end != total);
        let mut transfer = HeaderMap::new();
        let mut first = 0u64;
        let mut last: Option<u64> = None;
        if use_range {
            first = remote_base
                .checked_add(*pos)
                .ok_or_else(|| fail(ErrorKind::InvalidRequest, "range offset overflows"))?;
            last = match end {
                Some(e) => Some(
                    remote_base
                        .checked_add(e)
                        .and_then(|v| v.checked_sub(1))
                        .ok_or_else(|| fail(ErrorKind::InvalidRequest, "range end overflows"))?,
                ),
                None => None,
            };
            let spec = match last {
                Some(l) => format!("bytes={first}-{l}"),
                None => format!("bytes={first}-"),
            };
            transfer.insert(header::RANGE, HeaderValue::from_str(&spec).expect("ascii"));
            let validator = match (&etag, &modified) {
                (Some(tag), _) => Some(tag.clone()),
                (None, Some(date)) if same_source => Some(date.clone()),
                _ => None,
            };
            if let Some(v) = validator.and_then(|v| HeaderValue::from_str(&v).ok()) {
                transfer.insert(header::IF_RANGE, v);
            }
        }

        let deadline = config
            .network
            .request_timeout
            .map(|t| tokio::time::Instant::now() + t);
        let _stream = self.stream_started();
        let send = http::send(
            &self.engine.client,
            &config.network,
            source,
            Method::GET,
            transfer,
        );
        let mut response = self.net(send, deadline, sig).await?.map_err(net_error)?;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let resp_etag = http::strong_etag(&headers);
        let resp_modified = http::last_modified(&headers);

        // 本次响应应交付的本地区间终点（不含）。
        let limit: Option<u64> = match status {
            206 if use_range => {
                let Some(ContentRange::Bytes {
                    start: cs,
                    end: ce,
                    total: ct,
                }) = http::content_range(&headers)
                else {
                    return Err(
                        restart(ErrorKind::UnsupportedRange, "invalid Content-Range").into(),
                    );
                };
                if cs != first || last.is_some_and(|l| ce != l) {
                    return Err(restart(
                        ErrorKind::UnsupportedRange,
                        "server returned a misaligned range",
                    )
                    .into());
                }
                let Some(slice_len) = ce.checked_sub(cs).and_then(|d| d.checked_add(1)) else {
                    return Err(
                        fail(ErrorKind::LengthMismatch, "Content-Range length overflows").into(),
                    );
                };
                if let Some(cl) = http::content_length(&headers)
                    && cl != slice_len
                {
                    return Err(fail(
                        ErrorKind::LengthMismatch,
                        "Content-Length disagrees with Content-Range",
                    )
                    .into());
                }
                match explicit {
                    Some(range) => {
                        let Some(wanted_end) = range.start.checked_add(range.length.get()) else {
                            return Err(fail(ErrorKind::InvalidRequest, "range overflows").into());
                        };
                        if ct.is_some_and(|t| t < wanted_end) {
                            return Err(fail(
                                ErrorKind::UnsupportedRange,
                                "requested range exceeds the resource",
                            )
                            .into());
                        }
                    }
                    None => {
                        if let Some(ct) = ct {
                            if last.is_none() && ce.checked_add(1) != Some(ct) {
                                return Err(restart(
                                    ErrorKind::UnsupportedRange,
                                    "server returned a truncated range",
                                )
                                .into());
                            }
                            self.accept_total(ct, has_data)?;
                        }
                    }
                }
                let Some(local_end) = ce.checked_sub(remote_base).and_then(|d| d.checked_add(1))
                else {
                    return Err(fail(
                        ErrorKind::LengthMismatch,
                        "Content-Range exceeds local range",
                    )
                    .into());
                };
                Some(local_end)
            }
            200 if !use_range => {
                let length = http::content_length(&headers);
                if let Some(length) = length {
                    self.accept_total(length, has_data)?;
                }
                lock(&self.inner).total
            }
            200 => {
                if explicit.is_some() {
                    return Err(fail(
                        ErrorKind::UnsupportedRange,
                        "server ignored the requested range",
                    )
                    .into());
                }
                if end.is_some() {
                    return Err(restart(
                        ErrorKind::StaleCheckpoint,
                        "server returned the full resource instead of the requested range",
                    )
                    .into());
                }
                let persisted_now = lock(&self.inner).persisted;
                if persisted_now && request.resume == ResumePolicy::RequireIfPresent {
                    return Err(fail(
                        ErrorKind::StaleCheckpoint,
                        "server returned the full resource instead of the requested range",
                    )
                    .into());
                }
                // 单流整文件续传收到 200 时，立即清空旧数据并从 0 字节开始接收当前响应。
                self.reset_data(false).await?;
                *pos = 0;
                if let Some(length) = http::content_length(&headers) {
                    self.accept_total(length, false)?;
                }
                lock(&self.inner).total
            }
            416 if use_range => {
                if explicit.is_some() && *pos == 0 {
                    return Err(fail(
                        ErrorKind::UnsupportedRange,
                        "requested range is not satisfiable",
                    )
                    .into());
                }
                if let Some(ContentRange::Unsatisfied { total: t }) = http::content_range(&headers)
                    && explicit.is_none()
                    && end.is_none()
                    && *pos == t
                    && total.is_none_or(|k| k == t)
                {
                    lock(&self.inner).total = Some(t);
                    return Ok(());
                }
                return Err(restart(
                    ErrorKind::StaleCheckpoint,
                    "requested range is not satisfiable",
                )
                .into());
            }
            206 => {
                return Err(
                    fail(ErrorKind::UnsupportedRange, "unexpected partial response").into(),
                );
            }
            _ => {
                let err = error(
                    ErrorKind::HttpStatus(status),
                    format!("server responded with HTTP {status}"),
                );
                if is_retryable(err.kind) {
                    let retry_after = if matches!(status, 429 | 503) {
                        http::retry_after(&headers)
                    } else {
                        None
                    };
                    return Err(Attempt::Retry {
                        error: err,
                        retry_after,
                    });
                }
                return Err(Stop::Fail(err).into());
            }
        };

        // 版本核对与固定：已有部分字节且无强摘要保护时，必须正向确认版本一致。
        {
            let mut inner = lock(&self.inner);
            let data_present = !inner.done.is_empty();
            if !data_present
                && (!same_source || (inner.etag.is_none() && inner.last_modified.is_none()))
            {
                inner.etag = resp_etag;
                inner.last_modified = resp_modified;
                inner.source = Some(fingerprint);
            } else if data_present && !trusted_checksum {
                let confirmed = if inner.etag.is_some() {
                    resp_etag.as_ref() == inner.etag.as_ref()
                } else if same_source && inner.last_modified.is_some() {
                    resp_modified.as_ref() == inner.last_modified.as_ref()
                } else {
                    false
                };
                if !confirmed {
                    return Err(restart(
                        ErrorKind::StaleCheckpoint,
                        "remote resource version changed or could not be verified",
                    )
                    .into());
                }
            } else if !data_present && (inner.etag.is_some() || inner.last_modified.is_some()) {
                let etag_changed =
                    inner.etag.is_some() && resp_etag.is_some() && inner.etag != resp_etag;
                let date_changed = inner.etag.is_none()
                    && inner.last_modified.is_some()
                    && resp_modified.is_some()
                    && inner.last_modified != resp_modified;
                if etag_changed || date_changed {
                    return Err(
                        restart(ErrorKind::StaleCheckpoint, "remote resource changed").into(),
                    );
                }
            }
        }
        if let Some(total) = lock(&self.inner).total {
            self.ensure_allocated(total)?;
        }

        let file = self.part_file()?;
        let buffer = config.limits.buffer_bytes.get();
        let max_file = config.limits.max_file_bytes.map(|m| m.get());
        loop {
            let chunk = self
                .net(response.chunk(), deadline, sig)
                .await?
                .map_err(|e| net_error(http::classify(e)))?;
            let Some(chunk) = chunk else { break };
            for piece in chunk.chunks(buffer) {
                let len = piece.len() as u64;
                let next = pos
                    .checked_add(len)
                    .ok_or_else(|| fail(ErrorKind::LengthMismatch, "offset overflows"))?;
                if limit.is_some_and(|l| next > l) {
                    return Err(fail(
                        ErrorKind::LengthMismatch,
                        "server sent more data than declared",
                    )
                    .into());
                }
                if max_file.is_some_and(|m| next > m) {
                    return Err(fail(ErrorKind::SizeLimit, "file exceeds max_file_bytes").into());
                }
                let wait = self.engine.scheduler.reserve_bandwidth(len);
                if !wait.is_zero() {
                    tokio::select! {
                        _ = tokio::time::sleep(wait) => {}
                        stop = sig.interrupted() => return Err(stop.into()),
                    }
                }
                let Some(guard) = self.handle.gate.enter() else {
                    return Err(sig.current().unwrap_or(Stop::Paused).into());
                };
                write_all_at(&file, piece, *pos)
                    .map_err(|e| Stop::Fail(io_error(&e, "cannot write staging file")))?;
                drop(guard);
                self.received.fetch_add(len, Ordering::Relaxed);
                let (completed, total_now, flush_due, space_due) = {
                    let mut inner = lock(&self.inner);
                    inner.done.insert(*pos, next);
                    inner.unflushed += len;
                    inner.since_space_check += len;
                    let flush_due = inner.unflushed >= FLUSH_BYTES
                        || inner.last_flush.elapsed() >= FLUSH_INTERVAL;
                    let space_due = inner.since_space_check >= SPACE_CHECK_BYTES;
                    if space_due {
                        inner.since_space_check = 0;
                    }
                    (inner.done.covered(), inner.total, flush_due, space_due)
                };
                *pos = next;
                self.report_bytes(completed, total_now);
                if space_due {
                    self.check_space()?;
                }
                if flush_due {
                    self.flush(false).await.map_err(Stop::Fail)?;
                }
            }
        }
        match limit {
            Some(l) if *pos < l => Err(net_error(error(
                ErrorKind::InterruptedBody,
                "connection closed before all data arrived",
            ))),
            Some(_) => Ok(()),
            None => {
                // 长度未知的流在正常结束时确定长度。
                let length = *pos;
                {
                    let mut inner = lock(&self.inner);
                    inner.total = Some(length);
                    inner.done.truncate(length);
                }
                file.set_len(length)
                    .map_err(|e| Stop::Fail(io_error(&e, "cannot finalise staging file")))?;
                Ok(())
            }
        }
    }

    /// 接受远端声明的总长；与已知值冲突时视为资源变化或长度错误。
    fn accept_total(&self, remote: u64, has_data: bool) -> Result<(), Stop> {
        let request = &self.spec.request;
        if request.range.is_some() {
            return Ok(());
        }
        if let Some(expected) = request.expected_bytes
            && expected != remote
        {
            return Err(fail(
                ErrorKind::LengthMismatch,
                "remote length differs from expected_bytes",
            ));
        }
        if let Some(max) = self.engine.config.limits.max_file_bytes
            && remote > max.get()
        {
            return Err(fail(
                ErrorKind::SizeLimit,
                "remote file exceeds max_file_bytes",
            ));
        }
        let mut inner = lock(&self.inner);
        match inner.total {
            Some(known) if known != remote => {
                if has_data {
                    return Err(restart(ErrorKind::StaleCheckpoint, "remote length changed"));
                }
                inner.total = Some(remote);
            }
            _ => inner.total = Some(remote),
        }
        Ok(())
    }
}

fn has_trusted_checksum(checksum: Option<&Checksum>) -> bool {
    matches!(checksum, Some(Checksum::Sha256(_) | Checksum::Sha512(_)))
}
