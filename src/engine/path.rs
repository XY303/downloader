//! 目标路径的词法校验、别名键和落盘前的边界复核。

use std::path::{Component, Path, PathBuf};

use crate::DownloadError;
use crate::ErrorKind;
use crate::engine::sys::is_link_like;
use crate::engine::util::{error, io_error};

const RESERVED: [&str; 4] = ["CON", "PRN", "AUX", "NUL"];
const MAX_COMPONENT_BYTES: usize = 255;

/// 已通过词法校验的目标路径。
#[derive(Clone, Debug)]
pub(crate) struct SafePath {
    pub(crate) components: Vec<String>,
    /// 大小写折叠后的别名键，用于检测批次内与跨任务冲突。
    pub(crate) alias_key: String,
}

impl SafePath {
    pub(crate) fn relative(&self) -> PathBuf {
        self.components.iter().collect()
    }

    pub(crate) fn display(&self) -> String {
        self.components.join("/")
    }
}

/// 判断两个规范化别名键是否指向同一路径或互为父子路径。
pub(crate) fn aliases_conflict(a: &str, b: &str) -> bool {
    a == b
        || a.strip_prefix(b).is_some_and(|rest| rest.starts_with('/'))
        || b.strip_prefix(a).is_some_and(|rest| rest.starts_with('/'))
}

pub(crate) fn validate_destination(dest: &Path) -> Result<SafePath, DownloadError> {
    let unsafe_path = |why: &str| error(ErrorKind::UnsafePath, format!("destination {why}"));
    if dest.as_os_str().is_empty() {
        return Err(unsafe_path("is empty"));
    }
    if dest.is_absolute() || dest.has_root() {
        return Err(unsafe_path("must be relative to the output root"));
    }
    let mut components = Vec::new();
    for component in dest.components() {
        match component {
            Component::Normal(part) => {
                let Some(part) = part.to_str() else {
                    return Err(unsafe_path("is not valid Unicode"));
                };
                check_component(part).map_err(|why| unsafe_path(&why))?;
                components.push(part.to_owned());
            }
            Component::CurDir => return Err(unsafe_path("contains '.'")),
            Component::ParentDir => return Err(unsafe_path("escapes the output root")),
            Component::RootDir | Component::Prefix(_) => {
                return Err(unsafe_path("must be relative to the output root"));
            }
        }
    }
    // 尾随分隔符表示目录而非文件。
    let raw = dest.as_os_str().to_string_lossy();
    if raw.ends_with('/') || raw.ends_with('\\') {
        return Err(unsafe_path("must name a file"));
    }
    if components.is_empty() {
        return Err(unsafe_path("must name a file"));
    }
    let alias_key = components
        .iter()
        .map(|c| c.to_lowercase())
        .collect::<Vec<_>>()
        .join("/");
    Ok(SafePath {
        components,
        alias_key,
    })
}

fn check_component(part: &str) -> Result<(), String> {
    if part.len() > MAX_COMPONENT_BYTES {
        return Err("has a component that is too long".into());
    }
    if part.ends_with('.') || part.ends_with(' ') {
        return Err("has a component ending in '.' or space".into());
    }
    for ch in part.chars() {
        if ch.is_control() || matches!(ch, '<' | '>' | ':' | '"' | '|' | '?' | '*' | '\\' | '/') {
            return Err("contains a reserved character or alternate data stream".into());
        }
        if is_combining(ch) {
            return Err(
                "must use composed (NFC) characters without standalone combining marks".into(),
            );
        }
    }
    let stem = part.split('.').next().unwrap_or(part).trim_end();
    let upper = stem.to_ascii_uppercase();
    let is_device = RESERVED.contains(&upper.as_str())
        || ((upper.starts_with("COM") || upper.starts_with("LPT"))
            && upper.chars().count() == 4
            && upper
                .chars()
                .nth(3)
                .is_some_and(|c| c.is_ascii_digit() || matches!(c, '¹' | '²' | '³')))
        || upper == "CONIN$"
        || upper == "CONOUT$";
    if is_device {
        return Err("uses a reserved device name".into());
    }
    Ok(())
}

/// 常见组合符与谐音字母组合区段。拒绝这些字符后，同一名称不会同时存在 NFC 与 NFD 两种拼写。
fn is_combining(ch: char) -> bool {
    matches!(ch as u32,
        0x0300..=0x036F
        | 0x0483..=0x0489
        | 0x0591..=0x05BD
        | 0x0610..=0x061A
        | 0x064B..=0x065F
        | 0x0E31 | 0x0E34..=0x0E3A
        | 0x1160..=0x11FF
        | 0x1AB0..=0x1AFF
        | 0x1DC0..=0x1DFF
        | 0x20D0..=0x20FF
        | 0x302A..=0x302F
        | 0x3099..=0x309A
        | 0xFE20..=0xFE2F)
}

/// 自根目录逐级检查，拒绝符号链接与重解析点。`create` 为真时创建缺失的父目录。
/// 返回目标绝对路径。
pub(crate) fn resolve_under_root(
    root: &Path,
    path: &SafePath,
    create: bool,
) -> Result<PathBuf, DownloadError> {
    if let Ok(meta) = std::fs::metadata(root)
        && !meta.is_dir()
    {
        return Err(error(
            ErrorKind::PathConflict,
            "output_root exists and is not a directory",
        ));
    }
    if create {
        std::fs::create_dir_all(root).map_err(|e| io_error(&e, "cannot create output root"))?;
    }
    let mut current = root.to_path_buf();
    let last = path.components.len() - 1;
    for (index, part) in path.components.iter().enumerate() {
        current.push(part);
        let meta = match std::fs::symlink_metadata(&current) {
            Ok(meta) => Some(meta),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(io_error(&e, "cannot inspect destination path")),
        };
        if index == last {
            if let Some(meta) = meta {
                if is_link_like(&meta) {
                    return Err(error(
                        ErrorKind::UnsafePath,
                        "destination is a link or reparse point",
                    ));
                }
                if !meta.is_file() {
                    return Err(error(
                        ErrorKind::PathConflict,
                        "destination exists and is not a file",
                    ));
                }
            }
            break;
        }
        match meta {
            Some(meta) if is_link_like(&meta) => {
                return Err(error(
                    ErrorKind::UnsafePath,
                    "destination parent is a link or reparse point",
                ));
            }
            Some(meta) if !meta.is_dir() => {
                return Err(error(
                    ErrorKind::PathConflict,
                    "destination parent is not a directory",
                ));
            }
            Some(_) => {}
            None if create => {
                match std::fs::create_dir(&current) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(e) => return Err(io_error(&e, "cannot create destination directory")),
                }
                let meta = std::fs::symlink_metadata(&current)
                    .map_err(|e| io_error(&e, "cannot inspect destination path"))?;
                if is_link_like(&meta) || !meta.is_dir() {
                    return Err(error(
                        ErrorKind::UnsafePath,
                        "destination parent changed while being created",
                    ));
                }
            }
            None => {
                // 预检时父目录可以不存在，其下也不可能已有文件。
                current.extend(&path.components[index + 1..]);
                return Ok(current);
            }
        }
    }
    Ok(current)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unsafe_destinations() {
        for bad in [
            "",
            "../x",
            "a/../../x",
            "./a",
            "con",
            "dir/LPT1.txt",
            "Nul.tar.gz",
            "a:stream",
            "x.",
            "x ",
            "e\u{301}.txt",
            "a/",
        ] {
            assert!(validate_destination(Path::new(bad)).is_err(), "{bad:?}");
        }
        #[cfg(windows)]
        for bad in ["C:\\x", "\\\\server\\share\\x", "\\x"] {
            assert!(validate_destination(Path::new(bad)).is_err(), "{bad:?}");
        }
        #[cfg(unix)]
        assert!(validate_destination(Path::new("/etc/passwd")).is_err());
    }

    #[test]
    fn alias_key_folds_case() {
        let a = validate_destination(Path::new("Dir/File.TXT")).unwrap();
        let b = validate_destination(Path::new("dir/file.txt")).unwrap();
        assert_eq!(a.alias_key, b.alias_key);
        let c = validate_destination(Path::new("é/console.log")).unwrap();
        assert_eq!(c.components.len(), 2);
    }
}
