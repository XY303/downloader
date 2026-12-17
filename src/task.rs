use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::{DownloadConfig, DownloadRequest, FileId, JobId};

/// 不指定执行器，允许通过 dyn trait 注入后端。
pub type Operation<'a, T> = Pin<Box<dyn Future<Output = Result<T, DownloadError>> + Send + 'a>>;

/// 创建实例时校验配置，不启动下载。
pub trait DownloadProvider: Send + Sync {
    fn create(&self, config: DownloadConfig) -> Result<Arc<dyn Downloader>, DownloadError>;
}

pub trait Downloader: Send + Sync {
    /// 可探测远端元数据并读取已有文件和断点，不写入文件、不保留队列位置。
    fn plan<'a>(&'a self, request: &'a DownloadRequest) -> Operation<'a, DownloadPlan>;

    /// 校验请求并入队，返回可共享的任务句柄。
    fn submit(&self, request: DownloadRequest) -> Operation<'_, Arc<dyn DownloadTask>>;

    /// 查找本实例内仍被保留的任务。
    fn lookup<'a>(&'a self, id: &'a JobId) -> Operation<'a, Option<Arc<dyn DownloadTask>>>;

    /// 仅从实例记录中释放终态任务，不删除文件或断点。
    fn forget<'a>(&'a self, id: &'a JobId) -> Operation<'a, ()>;
}

pub trait DownloadTask: Send + Sync {
    fn id(&self) -> &JobId;

    /// 读取最近的完整快照。
    fn snapshot(&self) -> TaskSnapshot;

    /// 等待 revision 大于 after 的快照。终态时立即返回最终快照。
    fn changed(&self, after: u64) -> Operation<'_, TaskSnapshot>;

    /// 返回时该任务的活动写入已停止，或任务已到达终态。
    fn pause(&self) -> Operation<'_, ()>;
    fn resume(&self) -> Operation<'_, ()>;
    fn cancel(&self, partial: PartialFiles) -> Operation<'_, ()>;

    /// 允许重复等待。下载失败及取消均通过终态快照表达。
    fn wait(&self) -> Operation<'_, TaskSnapshot>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartialFiles {
    Keep,
    Discard,
}

#[derive(Clone, Debug)]
pub struct DownloadPlan {
    pub id: JobId,
    pub files: Vec<FilePlan>,
}

#[derive(Clone, Debug)]
pub struct FilePlan {
    pub id: FileId,
    pub destination: PathBuf,
    pub action: PlannedAction,
    pub total_bytes: Option<u64>,
    /// 不含重试的预计网络正文长度。
    pub transfer_bytes: Option<u64>,
    /// 目标卷上预计新增的峰值空间，包含临时文件。
    pub additional_disk_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlannedAction {
    Download,
    Resume,
    SkipVerified,
}

/// revision 在同一任务句柄内单调递增。快照允许合并，不是事件日志。
#[derive(Clone, Debug)]
pub struct TaskSnapshot {
    pub id: JobId,
    pub revision: u64,
    pub state: TaskState,
    pub files: Vec<FileSnapshot>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskState {
    Queued,
    Running,
    Paused,
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug)]
pub struct FileSnapshot {
    pub id: FileId,
    pub state: FileState,
    pub total_bytes: Option<u64>,
    /// 当前有效的、不重复的目标字节，断点失效时可以下降。
    pub completed_bytes: u64,
    /// 本次提交实际接收的正文总量，包含重试，不含本地复用。
    pub received_bytes: u64,
    pub bytes_per_second: u64,
    pub retries: u32,
}

#[derive(Clone, Debug)]
pub enum FileState {
    Queued,
    Probing,
    Downloading,
    WaitingForNetwork {
        idle: Duration,
    },
    Retrying {
        delay: Duration,
        cause: DownloadError,
    },
    Paused,
    Verifying,
    Publishing,
    Completed,
    SkippedVerified,
    Failed(DownloadError),
    Cancelled,
}

/// 可安全提供给调用方的诊断，禁止含 URL 查询、认证头和代理凭证。
#[derive(Clone, Debug)]
pub struct DownloadError {
    pub kind: ErrorKind,
    pub file: Option<FileId>,
    /// 请求中来源列表的下标，从 0 开始。
    pub source_index: Option<usize>,
    pub message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    InvalidConfig,
    InvalidRequest,
    InvalidState,
    DuplicateJob,
    PathConflict,
    UnsafePath,
    Connect,
    Tls,
    Redirect,
    HttpStatus(u16),
    Timeout(TimeoutKind),
    InterruptedBody,
    UnsupportedRange,
    StaleCheckpoint,
    LengthMismatch,
    ChecksumMismatch,
    SizeLimit,
    InsufficientSpace,
    PermissionDenied,
    Io,
    Internal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeoutKind {
    Connect,
    Idle,
    Request,
}

impl std::fmt::Display for DownloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.kind)?;
        if let Some(file) = &self.file {
            write!(f, " [file: {}]", file.0)?;
        }
        if let Some(source) = self.source_index {
            write!(f, " [source: {source}]")?;
        }
        write!(f, ": {}", self.message)
    }
}

impl std::error::Error for DownloadError {}
