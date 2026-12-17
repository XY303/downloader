//! HTTP 客户端构建、受控重定向与响应解析。

use reqwest::header::{self, HeaderMap, HeaderValue};
use reqwest::{Client, Method, Response, StatusCode, Url};

use crate::engine::util::error;
use crate::engine::validate::{ParsedSource, check_url};
use crate::{DownloadError, ErrorKind, NetworkConfig, Protocol, Proxy, TimeoutKind};

pub(crate) fn build_client(net: &NetworkConfig) -> Result<Client, DownloadError> {
    let mut builder = Client::builder()
        .user_agent(concat!("download-api/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(net.connect_timeout)
        .redirect(reqwest::redirect::Policy::none())
        .https_only(!net.allow_plain_http)
        .tcp_keepalive(std::time::Duration::from_secs(30))
        .referer(false);
    builder = match &net.proxy {
        Proxy::System => builder,
        Proxy::Direct => builder.no_proxy(),
        Proxy::Custom(url) => {
            let proxy = reqwest::Proxy::all(url.as_str())
                .map_err(|_| error(ErrorKind::InvalidConfig, "custom proxy is invalid"))?;
            builder.proxy(proxy)
        }
    };
    if net.protocol == Protocol::Http1Only {
        builder = builder.http1_only();
    }
    builder.build().map_err(|_| {
        error(
            ErrorKind::InvalidConfig,
            "cannot initialise the HTTP client",
        )
    })
}

/// 将 reqwest 错误映射为不含 URL 的诊断。
pub(crate) fn classify(err: reqwest::Error) -> DownloadError {
    let err = err.without_url();
    let mut chain = String::new();
    let mut source: Option<&dyn std::error::Error> = Some(&err);
    while let Some(e) = source {
        if !chain.is_empty() {
            chain.push_str(": ");
        }
        chain.push_str(&e.to_string());
        source = e.source();
    }
    let lower = chain.to_ascii_lowercase();
    let certificate = [
        "certificate",
        "cert verify",
        "not trusted",
        "untrusted",
        "trust provider",
    ]
    .iter()
    .any(|k| lower.contains(k));
    if err.is_timeout() {
        return error(
            ErrorKind::Timeout(TimeoutKind::Connect),
            format!("connect timed out: {chain}"),
        );
    }
    if certificate {
        return error(ErrorKind::Tls, format!("TLS verification failed: {chain}"));
    }
    if err.is_builder() {
        return error(
            ErrorKind::InvalidRequest,
            format!("cannot build request: {chain}"),
        );
    }
    if err.is_body() || err.is_decode() {
        return error(
            ErrorKind::InterruptedBody,
            format!("response body interrupted: {chain}"),
        );
    }
    error(ErrorKind::Connect, format!("connection failed: {chain}"))
}

fn same_origin(a: &Url, b: &Url) -> bool {
    a.scheme() == b.scheme()
        && a.host_str() == b.host_str()
        && a.port_or_known_default() == b.port_or_known_default()
}

/// 发送请求并按配置跟随重定向。跨源后不再转发调用方头部，拒绝 HTTPS 降级。
pub(crate) async fn send(
    client: &Client,
    net: &NetworkConfig,
    source: &ParsedSource,
    method: Method,
    transfer: HeaderMap,
) -> Result<Response, DownloadError> {
    let mut url = source.url.clone();
    let mut forward_custom = true;
    let mut hops = 0u8;
    loop {
        let mut request = client.request(method.clone(), url.clone());
        if forward_custom {
            request = request.headers(source.headers.clone());
        }
        request = request
            .header(
                header::ACCEPT_ENCODING,
                HeaderValue::from_static("identity"),
            )
            .headers(transfer.clone());
        let response = request.send().await.map_err(classify)?;
        let status = response.status();
        let is_redirect = matches!(
            status,
            StatusCode::MOVED_PERMANENTLY
                | StatusCode::FOUND
                | StatusCode::SEE_OTHER
                | StatusCode::TEMPORARY_REDIRECT
                | StatusCode::PERMANENT_REDIRECT
        );
        if !is_redirect {
            return Ok(response);
        }
        let Some(location) = response
            .headers()
            .get(header::LOCATION)
            .and_then(|v| v.to_str().ok())
        else {
            return Ok(response);
        };
        if hops >= net.max_redirects {
            return Err(error(ErrorKind::Redirect, "too many redirects"));
        }
        hops += 1;
        let next = url
            .join(location)
            .map_err(|_| error(ErrorKind::Redirect, "redirect target is invalid"))?;
        if url.scheme() == "https" && next.scheme() != "https" {
            return Err(error(ErrorKind::Redirect, "redirect downgrades HTTPS"));
        }
        check_url(&next, net.allow_plain_http).map_err(|e| {
            error(
                ErrorKind::Redirect,
                format!("redirect rejected: {}", e.message),
            )
        })?;
        if !same_origin(&source.url, &next) {
            forward_custom = false;
        }
        url = next;
    }
}

/// `Content-Range` 的解析结果。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ContentRange {
    /// 包含式区间与可选总长。
    Bytes {
        start: u64,
        end: u64,
        total: Option<u64>,
    },
    /// `bytes */total`，用于 416。
    Unsatisfied { total: u64 },
}

pub(crate) fn content_range(headers: &HeaderMap) -> Option<ContentRange> {
    let value = headers.get(header::CONTENT_RANGE)?.to_str().ok()?.trim();
    let rest = value.strip_prefix("bytes ")?.trim();
    let (span, total) = rest.split_once('/')?;
    let total = match total.trim() {
        "*" => None,
        t => Some(t.parse::<u64>().ok()?),
    };
    if span.trim() == "*" {
        return Some(ContentRange::Unsatisfied { total: total? });
    }
    let (start, end) = span.split_once('-')?;
    let start: u64 = start.trim().parse().ok()?;
    let end: u64 = end.trim().parse().ok()?;
    if end < start
        || total.is_some_and(|t| end >= t)
        || end
            .checked_sub(start)
            .and_then(|d| d.checked_add(1))
            .is_none()
    {
        return None;
    }
    Some(ContentRange::Bytes { start, end, total })
}

pub(crate) fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// 仅返回强 ETag。
pub(crate) fn strong_etag(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(header::ETAG)?.to_str().ok()?.trim();
    if value.starts_with("W/") || !value.starts_with('"') || value.len() < 2 {
        return None;
    }
    Some(value.to_owned())
}

pub(crate) fn last_modified(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(header::LAST_MODIFIED)?.to_str().ok()?.trim();
    crate::engine::util::parse_http_date(value).map(|_| value.to_owned())
}

pub(crate) fn accepts_ranges(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT_RANGES)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(',').any(|t| t.trim().eq_ignore_ascii_case("bytes")))
}

pub(crate) fn has_content_encoding(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| !v.trim().eq_ignore_ascii_case("identity") && !v.trim().is_empty())
}

pub(crate) fn retry_after(headers: &HeaderMap) -> Option<std::time::Duration> {
    let value = headers.get(header::RETRY_AFTER)?.to_str().ok()?;
    crate::engine::util::parse_retry_after(value, std::time::SystemTime::now())
}

/// 来源的不可逆指纹：只取协议、主机、端口与路径，不含查询串和凭证。
pub(crate) fn source_fingerprint(url: &Url) -> String {
    let text = format!(
        "{}://{}:{}{}",
        url.scheme(),
        url.host_str().unwrap_or_default().to_ascii_lowercase(),
        url.port_or_known_default().unwrap_or(0),
        url.path()
    );
    crate::engine::digest::to_hex(&crate::engine::digest::sha256(text.as_bytes())[..16])
}

pub(crate) fn host_key(url: &Url) -> String {
    format!(
        "{}:{}",
        url.host_str().unwrap_or_default(),
        url.port_or_known_default().unwrap_or(0)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(name: header::HeaderName, value: &str) -> HeaderMap {
        let mut map = HeaderMap::new();
        map.insert(name, HeaderValue::from_str(value).unwrap());
        map
    }

    #[test]
    fn parses_content_range() {
        let h = headers(header::CONTENT_RANGE, "bytes 0-99/1000");
        assert_eq!(
            content_range(&h),
            Some(ContentRange::Bytes {
                start: 0,
                end: 99,
                total: Some(1000)
            })
        );
        let h = headers(header::CONTENT_RANGE, "bytes 5-9/*");
        assert_eq!(
            content_range(&h),
            Some(ContentRange::Bytes {
                start: 5,
                end: 9,
                total: None
            })
        );
        let h = headers(header::CONTENT_RANGE, "bytes */42");
        assert_eq!(
            content_range(&h),
            Some(ContentRange::Unsatisfied { total: 42 })
        );
        for bad in [
            "bytes 9-5/10",
            "bytes 0-10/10",
            "items 0-1/2",
            "bytes 0-18446744073709551616/1",
        ] {
            assert_eq!(
                content_range(&headers(header::CONTENT_RANGE, bad)),
                None,
                "{bad}"
            );
        }
    }

    #[test]
    fn etag_strength() {
        assert_eq!(
            strong_etag(&headers(header::ETAG, "\"a\"")),
            Some("\"a\"".into())
        );
        assert_eq!(strong_etag(&headers(header::ETAG, "W/\"a\"")), None);
    }
}
