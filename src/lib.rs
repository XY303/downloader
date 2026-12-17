#![doc = include_str!("../REQUIREMENTS.md")]
#![deny(unsafe_code)]

mod config;
mod engine;
mod request;
mod task;

pub use config::*;
pub use engine::scheduler::{
    Acquire, FileKey, FilePermit, RequestPermit, Scheduler, SchedulerLimits, SchedulerStats,
};
pub use engine::{BuiltinDownloadProvider, BuiltinDownloader};
pub use request::*;
pub use task::*;
