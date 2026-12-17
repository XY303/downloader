//! 配置与请求的结构性校验。

use std::collections::HashSet;

use reqwest::Url;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

use crate::engine::path::{SafePath, aliases_conflict, validate_destination};
use crate::engine::util::{ErrorExt, error};
use crate::{
    DownloadConfig, DownloadError, DownloadRequest, ErrorKind, ExistingFile, FileRequest, Proxy,
};

/// 由后端控制、调用方不得覆盖的头部。
const RESERVED_HEADERS: &[&str] = &[
    "range",
    "if-range",
    "if-match",
    "if-none-match",
    "if-modified-since",
    "if-unmodified-since",
    "accept-encoding",
    "content-encoding",
    "content-length",
    "content-range",
    "transfer-encoding",
    "te",
    "trailer",
    "host",
    "connection",
    "keep-alive",
    "upgrade",
    "expect",
    "proxy-authorization",
    "proxy-connection",
];

pub(crate) fn validate_config(config: &DownloadConfig) -> Result<(), DownloadError> {
    let invalid = |msg: &str| Err(error(ErrorKind::InvalidConfig, msg));
    if !config.output_root.is_absolute() {
        return invalid("output_root must be an absolute path");
    }
    let net = &config.network;
    if net.connect_timeout.is_zero() {
        return invalid("connect_timeout must be greater than zero");
    }
    if net.idle_timeout.is_zero() {
        return invalid("idle_timeout must be greater than zero");
    }
    if net.stall_threshold.is_zero() {
        return invalid("stall_threshold must be greater than zero");
    }
    if net.stall_threshold >= net.idle_timeout {
        return invalid("stall_threshold must be less than idle_timeout");
    }
    if net.request_timeout.is_some_and(|t| t.is_zero()) {
        return invalid("request_timeout must be greater than zero when set");
    }
    if config.progress_interval.is_zero() {
        return invalid("progress_interval must be greater than zero");
    }
    if config.retry.initial_delay > config.retry.max_delay {
        return invalid("retry initial_delay must not exceed max_delay");
    }
    if let Proxy::Custom(proxy) = &net.proxy {
        match Url::parse(proxy) {
            Ok(url) if matches!(url.scheme(), "http" | "https") && url.host().is_some() => {}
            _ => return invalid("custom proxy must be an http or https URL"),
        }
    }
    Ok(())
}

/// 解析后的来源。
#[derive(Clone)]
pub(crate) struct ParsedSource {
    pub(crate) url: Url,
    pub(crate) headers: HeaderMap,
}

/// 通过结构性校验的文件请求。
#[derive(Clone)]
pub(crate) struct ValidatedFile {
    pub(crate) request: FileRequest,
    pub(crate) path: SafePath,
    pub(crate) sources: Vec<ParsedSource>,
}

pub(crate) fn validate_request(
    request: &DownloadRequest,
    config: &DownloadConfig,
) -> Result<Vec<ValidatedFile>, DownloadError> {
    let invalid = |msg: &str| error(ErrorKind::InvalidRequest, msg);
    if request.id.0.is_empty() {
        return Err(invalid("job id must not be empty"));
    }
    if request.files.is_empty() {
        return Err(invalid("request must contain at least one file"));
    }
    let mut ids = HashSet::new();
    let mut aliases: Vec<String> = Vec::with_capacity(request.files.len());
    let mut out = Vec::with_capacity(request.files.len());
    for file in &request.files {
        let validated = validate_file(file, config).map_err(|e| e.for_file(&file.id))?;
        if !ids.insert(file.id.0.clone()) {
            return Err(invalid("file ids must be unique within a job").for_file(&file.id));
        }
        if aliases
            .iter()
            .any(|existing| aliases_conflict(existing, &validated.path.alias_key))
        {
            return Err(error(
                ErrorKind::PathConflict,
                "two files in the job resolve to the same destination",
            )
            .for_file(&file.id));
        }
        aliases.push(validated.path.alias_key.clone());
        out.push(validated);
    }
    Ok(out)
}

fn validate_file(
    file: &FileRequest,
    config: &DownloadConfig,
) -> Result<ValidatedFile, DownloadError> {
    let invalid = |msg: &str| error(ErrorKind::InvalidRequest, msg);
    if file.id.0.is_empty() {
        return Err(invalid("file id must not be empty"));
    }
    if file.sources.is_empty() {
        return Err(invalid("file must have at least one source"));
    }
    let path = validate_destination(&file.destination)?;
    if let Some(range) = file.range {
        if range.start.checked_add(range.length.get()).is_none() {
            return Err(invalid("byte range overflows"));
        }
        if file.expected_bytes.is_some_and(|n| n != range.length.get()) {
            return Err(invalid("expected_bytes must equal the range length"));
        }
    }
    if file.existing == ExistingFile::SkipIfVerified && file.checksum.is_none() {
        return Err(invalid("SkipIfVerified requires a checksum"));
    }
    if let (Some(limit), Some(expected)) = (config.limits.max_file_bytes, file.expected_bytes)
        && expected > limit.get()
    {
        return Err(error(
            ErrorKind::SizeLimit,
            "expected size exceeds max_file_bytes",
        ));
    }
    if let (Some(limit), Some(range)) = (config.limits.max_file_bytes, file.range)
        && range.length.get() > limit.get()
    {
        return Err(error(
            ErrorKind::SizeLimit,
            "range length exceeds max_file_bytes",
        ));
    }
    let mut sources = Vec::with_capacity(file.sources.len());
    for (index, source) in file.sources.iter().enumerate() {
        let parsed = parse_source(
            &source.url,
            &source.headers,
            config.network.allow_plain_http,
        )
        .map_err(|e| e.for_source(index))?;
        sources.push(parsed);
    }
    Ok(ValidatedFile {
        request: file.clone(),
        path,
        sources,
    })
}

pub(crate) fn check_url(url: &Url, allow_plain_http: bool) -> Result<(), DownloadError> {
    match url.scheme() {
        "https" => {}
        "http" if allow_plain_http => {}
        "http" => {
            return Err(error(
                ErrorKind::InvalidRequest,
                "plain HTTP sources require allow_plain_http",
            ));
        }
        _ => {
            return Err(error(
                ErrorKind::InvalidRequest,
                "only http and https sources are supported",
            ));
        }
    }
    if url.host_str().is_none_or(str::is_empty) {
        return Err(error(ErrorKind::InvalidRequest, "source URL has no host"));
    }
    Ok(())
}

fn parse_source(
    url: &str,
    headers: &[(String, String)],
    allow_plain_http: bool,
) -> Result<ParsedSource, DownloadError> {
    let invalid = |msg: &str| error(ErrorKind::InvalidRequest, msg);
    if url.chars().any(char::is_control) {
        return Err(invalid("source URL contains control characters"));
    }
    let url = Url::parse(url).map_err(|_| invalid("source URL is invalid"))?;
    check_url(&url, allow_plain_http)?;
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        if value.contains(['\r', '\n', '\0']) || name.contains(['\r', '\n', '\0']) {
            return Err(invalid("header contains a line break"));
        }
        let header_name =
            HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid("invalid header name"))?;
        if RESERVED_HEADERS.contains(&header_name.as_str()) {
            return Err(invalid(
                "custom headers must not control transfer or encoding",
            ));
        }
        let header_value =
            HeaderValue::from_str(value).map_err(|_| invalid("invalid header value"))?;
        map.append(header_name, header_value);
    }
    Ok(ParsedSource { url, headers: map })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_bad_sources() {
        assert!(parse_source("https://h/x", &[], false).is_ok());
        assert!(parse_source("http://h/x", &[], false).is_err());
        assert!(parse_source("http://h/x", &[], true).is_ok());
        assert!(parse_source("ftp://h/x", &[], true).is_err());
        assert!(parse_source("not a url", &[], true).is_err());
        let range = [("Range".to_string(), "bytes=0-".to_string())];
        assert!(parse_source("https://h/x", &range, false).is_err());
        let crlf = [("X-A".to_string(), "a\r\nB: c".to_string())];
        assert!(parse_source("https://h/x", &crlf, false).is_err());
        let ok = [("Authorization".to_string(), "Bearer t".to_string())];
        assert!(parse_source("https://h/x", &ok, false).is_ok());
    }
}
