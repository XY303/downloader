use std::num::NonZeroU64;
use std::path::PathBuf;

/// 调用方提供的稳定标识，不应包含签名或凭证。
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct JobId(pub String);

/// 在同一个任务内唯一。
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct FileId(pub String);

/// 单文件和批量下载共用此入口。来源可能包含认证信息，不派生 Debug。
#[derive(Clone)]
pub struct DownloadRequest {
    pub id: JobId,
    pub files: Vec<FileRequest>,
    pub on_error: FailurePolicy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailurePolicy {
    FailFast,
    Continue,
}

#[derive(Clone)]
pub struct FileRequest {
    pub id: FileId,
    /// 按优先级排列的等价来源，至少一个。
    pub sources: Vec<Source>,
    /// 相对于配置输出根目录的文件路径。
    pub destination: PathBuf,
    /// 可选的远端区间，下载到本地文件的第 0 字节开始。
    pub range: Option<ByteRange>,
    /// 最终文件长度。None 表示未知，Some(0) 表示空文件。
    pub expected_bytes: Option<u64>,
    /// 覆盖最终文件的完整内容，包括仅下载区间的场景。
    pub checksum: Option<Checksum>,
    pub existing: ExistingFile,
    pub resume: ResumePolicy,
}

#[derive(Clone)]
pub struct Source {
    pub url: String,
    /// 只适用于当前来源，禁止覆盖 Range、If-Range 等传输控制字段。
    pub headers: Vec<(String, String)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub length: NonZeroU64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Checksum {
    Sha256([u8; 32]),
    Sha512([u8; 64]),
    /// 仅用于与既有校验值兼容，不提供来源认证。
    Md5([u8; 16]),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExistingFile {
    Fail,
    /// 需要预期摘要。匹配时跳过，不匹配时报告冲突。
    SkipIfVerified,
    /// 新内容完整且通过所有指定校验后，原子替换旧文件。
    Replace,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResumePolicy {
    Never,
    /// 无法安全续传时，从头开始。
    IfPossible,
    /// 若存在断点而不能安全复用，则保留断点并报告错误。
    RequireIfPresent,
}
