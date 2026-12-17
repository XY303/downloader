use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::time::Duration;

/// 实例级配置。所有已提交任务共享资源限制。
#[derive(Clone)]
pub struct DownloadConfig {
    pub output_root: PathBuf,
    pub network: NetworkConfig,
    pub retry: RetryPolicy,
    pub limits: ResourceLimits,
    pub segmentation: Segmentation,
    /// 普通进度快照的最短发布间隔，状态变化与终态不受限制。
    pub progress_interval: Duration,
}

/// 代理可能含凭证，本类型不派生 Debug。
#[derive(Clone)]
pub struct NetworkConfig {
    pub proxy: Proxy,
    pub protocol: Protocol,
    pub connect_timeout: Duration,
    /// 收到下一段正文前允许的最长无流量时间。
    pub idle_timeout: Duration,
    /// 单次请求的硬时限，不含排队和退避。
    pub request_timeout: Option<Duration>,
    /// 进入等待网络状态的无流量时长，必须小于 idle_timeout。
    pub stall_threshold: Duration,
    /// 设为 0 时不跟随重定向。
    pub max_redirects: u8,
    pub allow_plain_http: bool,
}

#[derive(Clone)]
pub enum Proxy {
    System,
    Direct,
    Custom(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    Auto,
    Http1Only,
}

#[derive(Clone, Debug)]
pub struct RetryPolicy {
    /// 每个分段首次尝试之外的次数，所有镜像共用。
    pub max_retries: u32,
    pub initial_delay: Duration,
    pub max_delay: Duration,
    pub jitter: bool,
    pub respect_retry_after: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Segmentation {
    SingleStream,
    /// 仅对长度已知且可安全定位的资源分段。
    Auto {
        threshold_bytes: NonZeroU64,
        segment_bytes: NonZeroU64,
    },
}

#[derive(Clone, Debug)]
pub struct ResourceLimits {
    pub concurrent_files: NonZeroUsize,
    pub concurrent_requests: NonZeroUsize,
    pub requests_per_host: NonZeroUsize,
    pub requests_per_file: NonZeroUsize,
    /// 单次读取的缓冲区上限。
    pub buffer_bytes: NonZeroUsize,
    /// 实例共享的响应正文限速，None 表示不限制。
    pub bytes_per_second: Option<NonZeroU64>,
    /// 每个目标卷应保留的可用空间。
    pub reserve_bytes: u64,
    /// 单文件输出硬上限，对未知长度的流同样生效。
    pub max_file_bytes: Option<NonZeroU64>,
}
