//! 断点记录：与目标同目录暂存，原子替换，带完整性摘要。
//!
//! 记录不保存 URL、查询串或头部，仅保存来源的不可逆指纹。

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::engine::digest::{from_hex, sha256, to_hex};
use crate::engine::intervals::IntervalSet;
use crate::engine::sys::is_link_like;

const MAGIC: &str = "download-api-checkpoint 1";

/// 决定断点能否复用的请求身份。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Identity {
    pub(crate) job: String,
    pub(crate) file: String,
    pub(crate) destination: String,
    pub(crate) range: Option<(u64, u64)>,
    pub(crate) expected: Option<u64>,
    pub(crate) checksum: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Record {
    pub(crate) identity: Identity,
    pub(crate) total: Option<u64>,
    /// 强 ETag，原样保存（含引号）。
    pub(crate) etag: Option<String>,
    pub(crate) last_modified: Option<String>,
    /// 产生已落盘字节的来源指纹。
    pub(crate) source: Option<String>,
    pub(crate) done: IntervalSet,
}

pub(crate) struct StagingPaths {
    pub(crate) part: PathBuf,
    pub(crate) record: PathBuf,
    record_tmp: PathBuf,
}

impl StagingPaths {
    pub(crate) fn new(destination: &Path, identity: &Identity, alias_key: &str) -> Self {
        let parent = destination.parent().unwrap_or(Path::new("."));
        let name = destination
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let short: String = name.chars().take(80).collect();
        let mut seed = Vec::new();
        for part in [identity.job.as_str(), identity.file.as_str(), alias_key] {
            seed.extend_from_slice(part.as_bytes());
            seed.push(0);
        }
        let key = to_hex(&sha256(&seed)[..8]);
        let base = format!(".{short}.{key}");
        Self {
            part: parent.join(format!("{base}.dlpart")),
            record: parent.join(format!("{base}.dlstate")),
            record_tmp: parent.join(format!("{base}.dlstate.tmp")),
        }
    }

    /// 删除本身份拥有的暂存文件（忽略不存在的文件，拒绝删除链接或非普通文件）。
    pub(crate) fn remove_all(&self) -> io::Result<()> {
        for path in [&self.part, &self.record, &self.record_tmp] {
            match fs::symlink_metadata(path) {
                Ok(meta) if is_link_like(&meta) || !meta.is_file() => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "refusing to remove non-regular staging path",
                    ));
                }
                Ok(_) => match fs::remove_file(path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                },
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    pub(crate) fn remove_record(&self) -> io::Result<()> {
        for path in [&self.record, &self.record_tmp] {
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

pub(crate) enum Loaded {
    Missing,
    Corrupt,
    Found(Box<Record>),
}

pub(crate) fn load(paths: &StagingPaths) -> io::Result<Loaded> {
    let text = match fs::read(&paths.record) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Loaded::Missing),
        Err(e) => return Err(e),
    };
    let Ok(text) = String::from_utf8(text) else {
        return Ok(Loaded::Corrupt);
    };
    Ok(decode(&text).map_or(Loaded::Corrupt, |r| Loaded::Found(Box::new(r))))
}

/// 写入临时文件、刷新到磁盘，再原子替换旧记录。调用前应已刷新相应的数据。
pub(crate) fn store(paths: &StagingPaths, record: &Record) -> io::Result<()> {
    let text = encode(record);
    {
        let mut file = File::create(&paths.record_tmp)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
    }
    fs::rename(&paths.record_tmp, &paths.record)
}

fn opt_hex(v: &Option<String>) -> String {
    v.as_ref()
        .map_or_else(|| "-".to_owned(), |s| to_hex(s.as_bytes()))
}

fn opt_num(v: Option<u64>) -> String {
    v.map_or_else(|| "-".to_owned(), |n| n.to_string())
}

pub(crate) fn encode(record: &Record) -> String {
    let id = &record.identity;
    let mut body = String::new();
    body.push_str(MAGIC);
    body.push('\n');
    body.push_str(&format!("job {}\n", to_hex(id.job.as_bytes())));
    body.push_str(&format!("file {}\n", to_hex(id.file.as_bytes())));
    body.push_str(&format!("dest {}\n", to_hex(id.destination.as_bytes())));
    match id.range {
        Some((s, l)) => body.push_str(&format!("range {s} {l}\n")),
        None => body.push_str("range -\n"),
    }
    body.push_str(&format!("expected {}\n", opt_num(id.expected)));
    body.push_str(&format!("checksum {}\n", opt_hex(&id.checksum)));
    body.push_str(&format!("total {}\n", opt_num(record.total)));
    body.push_str(&format!("etag {}\n", opt_hex(&record.etag)));
    body.push_str(&format!("modified {}\n", opt_hex(&record.last_modified)));
    body.push_str(&format!("source {}\n", opt_hex(&record.source)));
    let done: Vec<String> = record
        .done
        .ranges()
        .iter()
        .map(|(s, e)| format!("{s}-{e}"))
        .collect();
    body.push_str(&format!(
        "done {}\n",
        if done.is_empty() {
            "-".into()
        } else {
            done.join(",")
        }
    ));
    let digest = to_hex(&sha256(body.as_bytes()));
    body.push_str(&format!("digest {digest}\n"));
    body
}

pub(crate) fn decode(text: &str) -> Option<Record> {
    let digest_at = text.rfind("digest ")?;
    let (body, tail) = text.split_at(digest_at);
    let digest = tail.strip_prefix("digest ")?.trim_end_matches('\n');
    if digest != to_hex(&sha256(body.as_bytes())) {
        return None;
    }
    let mut lines = body.lines();
    if lines.next()? != MAGIC {
        return None;
    }
    let mut field = |name: &str| -> Option<String> {
        let line = lines.next()?;
        line.strip_prefix(name)?
            .strip_prefix(' ')
            .map(str::to_owned)
    };
    let hex_str = |v: String| -> Option<String> { String::from_utf8(from_hex(&v)?).ok() };
    let opt_hex_str = |v: String| -> Option<Option<String>> {
        if v == "-" {
            Some(None)
        } else {
            hex_str(v).map(Some)
        }
    };
    let opt_num = |v: String| -> Option<Option<u64>> {
        if v == "-" {
            Some(None)
        } else {
            v.parse().ok().map(Some)
        }
    };
    let job = hex_str(field("job")?)?;
    let file = hex_str(field("file")?)?;
    let destination = hex_str(field("dest")?)?;
    let range_raw = field("range")?;
    let range = if range_raw == "-" {
        None
    } else {
        let (s, l) = range_raw.split_once(' ')?;
        Some((s.parse().ok()?, l.parse().ok()?))
    };
    let expected = opt_num(field("expected")?)?;
    let checksum = opt_hex_str(field("checksum")?)?;
    let total = opt_num(field("total")?)?;
    let etag = opt_hex_str(field("etag")?)?;
    let last_modified = opt_hex_str(field("modified")?)?;
    let source = opt_hex_str(field("source")?)?;
    let done_raw = field("done")?;
    let mut ranges = Vec::new();
    if done_raw != "-" {
        for item in done_raw.split(',') {
            let (s, e) = item.split_once('-')?;
            ranges.push((s.parse().ok()?, e.parse().ok()?));
        }
    }
    let done = IntervalSet::from_ranges(ranges)?;
    if let Some(total) = total
        && done.ranges().last().is_some_and(|&(_, e)| e > total)
    {
        return None;
    }
    Some(Record {
        identity: Identity {
            job,
            file,
            destination,
            range,
            expected,
            checksum,
        },
        total,
        etag,
        last_modified,
        source,
        done,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Record {
        let mut done = IntervalSet::new();
        done.insert(0, 10);
        done.insert(20, 30);
        Record {
            identity: Identity {
                job: "job\nnewline".into(),
                file: "f".into(),
                destination: "a/b.bin".into(),
                range: Some((5, 100)),
                expected: Some(100),
                checksum: Some("sha256:00".into()),
            },
            total: Some(100),
            etag: Some("\"abc\"".into()),
            last_modified: None,
            source: Some("ff".into()),
            done,
        }
    }

    #[test]
    fn round_trip_and_tamper_detection() {
        let record = sample();
        let text = encode(&record);
        assert_eq!(decode(&text), Some(record));
        let tampered = text.replace("done 0-10", "done 0-11");
        assert!(decode(&tampered).is_none());
        assert!(decode(&text[..text.len() - 3]).is_none());
    }
}
