//! 错误构造、脱敏、退避与 Retry-After 解析。

use std::io;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::{DownloadError, ErrorKind, FileId, RetryPolicy, TimeoutKind};

pub(crate) fn error(kind: ErrorKind, message: impl Into<String>) -> DownloadError {
    DownloadError {
        kind,
        file: None,
        source_index: None,
        message: redact(&message.into()),
    }
}

pub(crate) trait ErrorExt {
    fn for_file(self, file: &FileId) -> Self;
    fn for_source(self, index: usize) -> Self;
}

impl ErrorExt for DownloadError {
    fn for_file(mut self, file: &FileId) -> Self {
        if self.file.is_none() {
            self.file = Some(file.clone());
        }
        self
    }

    fn for_source(mut self, index: usize) -> Self {
        if self.source_index.is_none() {
            self.source_index = Some(index);
        }
        self
    }
}

/// 本地文件系统错误。
pub(crate) fn io_error(err: &io::Error, context: &str) -> DownloadError {
    let kind = if crate::engine::sys::is_disk_full(err) {
        ErrorKind::InsufficientSpace
    } else if err.kind() == io::ErrorKind::PermissionDenied {
        ErrorKind::PermissionDenied
    } else {
        ErrorKind::Io
    };
    error(kind, format!("{context}: {err}"))
}

/// 可进入有界重试的错误。
pub(crate) fn is_retryable(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::Connect
            | ErrorKind::Timeout(_)
            | ErrorKind::InterruptedBody
            | ErrorKind::HttpStatus(408 | 429 | 500 | 502 | 503 | 504)
    )
}

pub(crate) fn timeout(kind: TimeoutKind) -> DownloadError {
    let what = match kind {
        TimeoutKind::Connect => "connect timed out",
        TimeoutKind::Idle => "no data received within the idle timeout",
        TimeoutKind::Request => "request exceeded its time limit",
    };
    error(ErrorKind::Timeout(kind), what)
}

/// 删除文本中可能出现的 URL、查询串与凭证。
pub(crate) fn redact(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for (i, word) in text.split(' ').enumerate() {
        if i > 0 {
            out.push(' ');
        }
        let lower = word.to_ascii_lowercase();
        if lower.contains("://")
            || lower.contains("authorization")
            || lower.contains("proxy-authorization")
            || lower.contains("bearer")
            || lower.contains("cookie")
            || lower.contains("token=")
            || lower.contains("secret=")
            || lower.contains("key=")
            || lower.contains("sig=")
            || lower.contains("signature=")
            || lower.contains("password=")
            || lower.contains("passwd=")
            || lower.contains("x-amz-signature")
            || lower.contains("x-amz-credential")
            || (word.contains('?') && word.contains('='))
            || (word.contains('@') && word.contains(':'))
        {
            out.push_str("<redacted>");
        } else {
            out.push_str(word);
        }
    }
    out
}

/// 第 `retry` 次重试（从 1 开始）的退避时长，按初值指数增长并饱和到上限。
pub(crate) fn backoff(policy: &RetryPolicy, retry: u32) -> Duration {
    let exp = retry.saturating_sub(1).min(62);
    let factor = 1u64 << exp;
    let base_nanos = policy.initial_delay.as_nanos();
    let raw = base_nanos.saturating_mul(factor as u128);
    let capped = raw.min(policy.max_delay.as_nanos());
    let mut delay = Duration::from_nanos(capped.min(u64::MAX as u128) as u64);
    if policy.jitter && !delay.is_zero() {
        // 等概率落在 [delay/2, delay]。
        let half = delay / 2;
        let extra = half.as_nanos() as f64 * fastrand::f64();
        delay = half + Duration::from_nanos(extra as u64);
    }
    delay
}

/// 解析 Retry-After：delta-seconds 或 IMF-fixdate。
pub(crate) fn parse_retry_after(value: &str, now: SystemTime) -> Option<Duration> {
    let value = value.trim();
    if let Ok(secs) = value.parse::<u64>() {
        return Some(Duration::from_secs(secs));
    }
    let at = parse_http_date(value)?;
    Some(at.duration_since(now).unwrap_or(Duration::ZERO))
}

/// 仅支持 RFC 9110 推荐的 IMF-fixdate，例如 `Sun, 06 Nov 1994 08:49:37 GMT`。
pub(crate) fn parse_http_date(value: &str) -> Option<SystemTime> {
    let parts: Vec<&str> = value.split_ascii_whitespace().collect();
    if parts.len() != 6 || !parts[0].ends_with(',') || parts[5] != "GMT" {
        return None;
    }
    let day: u32 = parts[1].parse().ok()?;
    let month = match parts[2] {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = parts[3].parse().ok()?;
    let hms: Vec<u64> = parts[4]
        .split(':')
        .map(|p| p.parse().ok())
        .collect::<Option<_>>()?;
    if hms.len() != 3 || hms[0] > 23 || hms[1] > 59 || hms[2] > 60 || !(1..=31).contains(&day) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    if days < 0 {
        return None;
    }
    let secs = (days as u64)
        .checked_mul(86_400)?
        .checked_add(hms[0] * 3600 + hms[1] * 60 + hms[2])?;
    UNIX_EPOCH.checked_add(Duration::from_secs(secs))
}

fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = month as i64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(jitter: bool) -> RetryPolicy {
        RetryPolicy {
            max_retries: 5,
            initial_delay: Duration::from_millis(100),
            max_delay: Duration::from_millis(1000),
            jitter,
            respect_retry_after: true,
        }
    }

    #[test]
    fn backoff_saturates() {
        let p = policy(false);
        assert_eq!(backoff(&p, 1), Duration::from_millis(100));
        assert_eq!(backoff(&p, 2), Duration::from_millis(200));
        assert_eq!(backoff(&p, 4), Duration::from_millis(800));
        assert_eq!(backoff(&p, 5), Duration::from_millis(1000));
        assert_eq!(backoff(&p, 500), Duration::from_millis(1000));
        let j = backoff(&policy(true), 3);
        assert!(j >= Duration::from_millis(200) && j <= Duration::from_millis(400));
    }

    #[test]
    fn retry_after_formats() {
        let now = UNIX_EPOCH + Duration::from_secs(784_111_770);
        assert_eq!(parse_retry_after("7", now), Some(Duration::from_secs(7)));
        assert_eq!(
            parse_retry_after("Sun, 06 Nov 1994 08:49:37 GMT", now),
            Some(Duration::from_secs(7))
        );
        assert_eq!(parse_retry_after("soon", now), None);
    }

    #[test]
    fn redacts_urls() {
        let s = redact("failed for https://u:p@host/x?sig=1 now");
        assert_eq!(s, "failed for <redacted> now");
        let q = redact("bad /path?foo=bar&secret=xyz Cookie: abc Proxy-Authorization: Basic");
        assert_eq!(q, "bad <redacted> <redacted> abc <redacted> Basic");
    }
}
