//! 内置 HTTP 下载后端与公共资源调度器。

mod checkpoint;
mod digest;
mod file;
mod handle;
mod http;
mod intervals;
mod path;
mod plan;
pub mod scheduler;
mod sys;
mod util;
mod validate;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use reqwest::Client;
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::MissedTickBehavior;

use self::file::{FileCtx, initial_total};
use self::handle::{PublicTask, TaskHandle};
use self::path::aliases_conflict;
use self::scheduler::Scheduler;
use self::util::{ErrorExt, error};
use self::validate::{ValidatedFile, validate_config, validate_request};
use crate::{
    DownloadConfig, DownloadError, DownloadPlan, DownloadProvider, DownloadRequest, DownloadTask,
    Downloader, ErrorKind, FailurePolicy, FileId, FileSnapshot, FileState, JobId, Operation,
};

struct OwnedRuntime(Option<tokio::runtime::Runtime>);

impl OwnedRuntime {
    fn new() -> Result<Self, DownloadError> {
        let workers = std::thread::available_parallelism()
            .map(|n| n.get().clamp(2, 8))
            .unwrap_or(4);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_name("download-api")
            .enable_all()
            .build()
            .map_err(|e| {
                error(
                    ErrorKind::Internal,
                    format!("cannot start async runtime: {e}"),
                )
            })?;
        Ok(Self(Some(runtime)))
    }

    fn handle(&self) -> &tokio::runtime::Handle {
        self.0.as_ref().expect("runtime active").handle()
    }
}

impl Drop for OwnedRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

struct AbortOnDrop(Option<JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

#[derive(Default)]
struct Registry {
    jobs: HashMap<JobId, Arc<TaskHandle>>,
    claims: HashMap<String, JobId>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) struct Engine {
    pub(crate) config: DownloadConfig,
    pub(crate) root: PathBuf,
    pub(crate) client: Client,
    pub(crate) scheduler: Arc<Scheduler>,
    runtime: OwnedRuntime,
    registry: Mutex<Registry>,
}

impl Engine {
    fn new(config: DownloadConfig, scheduler: Arc<Scheduler>) -> Result<Arc<Self>, DownloadError> {
        validate_config(&config)?;
        let client = http::build_client(&config.network)?;
        let runtime = OwnedRuntime::new()?;
        let root = config.output_root.clone();
        Ok(Arc::new(Self {
            config,
            root,
            client,
            scheduler,
            runtime,
            registry: Mutex::new(Registry::default()),
        }))
    }

    fn claim_paths(
        &self,
        job: &JobId,
        files: &[ValidatedFile],
        handle: Arc<TaskHandle>,
    ) -> Result<(), DownloadError> {
        let mut reg = lock(&self.registry);
        if reg.jobs.contains_key(job) {
            return Err(error(ErrorKind::DuplicateJob, "job id already exists"));
        }
        for file in files {
            if reg
                .claims
                .keys()
                .any(|existing| aliases_conflict(existing, &file.path.alias_key))
            {
                return Err(error(
                    ErrorKind::PathConflict,
                    "destination is already in use by an active task",
                )
                .for_file(&file.request.id));
            }
        }
        reg.jobs.insert(job.clone(), handle);
        for file in files {
            reg.claims.insert(file.path.alias_key.clone(), job.clone());
        }
        Ok(())
    }

    pub(crate) fn release_claim(&self, job: &JobId, alias_key: &str) {
        let mut reg = lock(&self.registry);
        if reg.claims.get(alias_key) == Some(job) {
            reg.claims.remove(alias_key);
        }
    }

    pub(crate) fn release_all_claims(&self, job: &JobId) {
        let mut reg = lock(&self.registry);
        reg.claims.retain(|_, owner| owner != job);
    }
}

struct WorkerMeta {
    index: usize,
    file_id: FileId,
    alias_key: String,
}

async fn drive_join_set(
    engine: Arc<Engine>,
    job_id: JobId,
    on_error: FailurePolicy,
    task_handle: Arc<TaskHandle>,
    mut set: JoinSet<()>,
    mut task_map: HashMap<tokio::task::Id, WorkerMeta>,
) {
    let mut ticker = tokio::time::interval(engine.config.progress_interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker.tick().await;
    while !set.is_empty() {
        tokio::select! {
            res = set.join_next() => {
                match res {
                    None => break,
                    Some(Ok(())) => {}
                    Some(Err(join_err)) => {
                        if let Some(meta) = task_map.remove(&join_err.id()) {
                            engine.release_claim(&job_id, &meta.alias_key);
                            let msg = if join_err.is_panic() {
                                "file worker panicked"
                            } else {
                                "file worker was aborted"
                            };
                            let err = error(ErrorKind::Internal, msg).for_file(&meta.file_id);
                            task_handle.mark_file_failed(meta.index, err);
                            if on_error == FailurePolicy::FailFast {
                                task_handle.abort();
                            }
                        }
                    }
                }
            }
            _ = ticker.tick() => {
                task_handle.tick();
            }
        }
    }
    engine.release_all_claims(&job_id);
    task_handle.finish();
}

/// 库内置的 HTTP 下载器实现，持有实例级资源调度器与异步执行环境。
pub struct BuiltinDownloader {
    engine: Arc<Engine>,
}

impl BuiltinDownloader {
    /// 按给定配置创建下载器及其内置调度器。
    pub fn new(config: DownloadConfig) -> Result<Arc<Self>, DownloadError> {
        let scheduler = Scheduler::from_resource_limits(&config.limits);
        Self::with_scheduler(config, scheduler)
    }

    /// 按给定配置和外部提供的调度器创建下载器，使多组件可共享同一调度限制。
    pub fn with_scheduler(
        config: DownloadConfig,
        scheduler: Arc<Scheduler>,
    ) -> Result<Arc<Self>, DownloadError> {
        let engine = Engine::new(config, scheduler)?;
        Ok(Arc::new(Self { engine }))
    }

    /// 返回当前实例使用的调度器，可用于外部协同限流或查询占用统计。
    pub fn scheduler(&self) -> &Arc<Scheduler> {
        &self.engine.scheduler
    }

    /// 返回当前实例的配置。
    pub fn config(&self) -> &DownloadConfig {
        &self.engine.config
    }
}

impl Downloader for BuiltinDownloader {
    fn plan<'a>(&'a self, request: &'a DownloadRequest) -> Operation<'a, DownloadPlan> {
        let req = request.clone();
        let engine = self.engine.clone();
        Box::pin(async move {
            let (tx, rx) = oneshot::channel();
            let runtime_handle = engine.runtime.handle().clone();
            let join = runtime_handle.spawn(async move {
                let res = engine.plan_inner(req).await;
                let _ = tx.send(res);
            });
            let mut guard = AbortOnDrop(Some(join));
            let res = rx
                .await
                .unwrap_or_else(|_| Err(error(ErrorKind::Internal, "plan task aborted")));
            guard.0 = None;
            res
        })
    }

    fn submit(&self, request: DownloadRequest) -> Operation<'_, Arc<dyn DownloadTask>> {
        Box::pin(async move {
            let validated = validate_request(&request, &self.engine.config)?;
            let snapshots: Vec<FileSnapshot> = validated
                .iter()
                .map(|file| FileSnapshot {
                    id: file.request.id.clone(),
                    state: FileState::Queued,
                    total_bytes: initial_total(file),
                    completed_bytes: 0,
                    received_bytes: 0,
                    bytes_per_second: 0,
                    retries: 0,
                })
                .collect();
            let handle = TaskHandle::new(request.id.clone(), snapshots);
            self.engine
                .claim_paths(&request.id, &validated, handle.clone())?;

            let contexts: Vec<Arc<FileCtx>> = validated
                .into_iter()
                .enumerate()
                .map(|(index, file)| {
                    FileCtx::new(
                        self.engine.clone(),
                        handle.clone(),
                        index,
                        request.id.clone(),
                        request.on_error,
                        file,
                    )
                })
                .collect();

            let engine = self.engine.clone();
            let job_id = request.id;
            let on_error = request.on_error;
            let task_handle = handle.clone();
            self.engine.runtime.handle().spawn(async move {
                let mut set = JoinSet::new();
                let mut task_map = HashMap::with_capacity(contexts.len());
                for ctx in contexts {
                    let meta = WorkerMeta {
                        index: ctx.index(),
                        file_id: ctx.file_id().clone(),
                        alias_key: ctx.alias_key().to_owned(),
                    };
                    let handle = set.spawn(ctx.run());
                    task_map.insert(handle.id(), meta);
                }
                drive_join_set(engine, job_id, on_error, task_handle, set, task_map).await;
            });

            Ok(Arc::new(PublicTask { handle }) as Arc<dyn DownloadTask>)
        })
    }

    fn lookup<'a>(&'a self, id: &'a JobId) -> Operation<'a, Option<Arc<dyn DownloadTask>>> {
        Box::pin(async move {
            let found = lock(&self.engine.registry).jobs.get(id).cloned();
            Ok(found.map(|handle| Arc::new(PublicTask { handle }) as Arc<dyn DownloadTask>))
        })
    }

    fn forget<'a>(&'a self, id: &'a JobId) -> Operation<'a, ()> {
        Box::pin(async move {
            let mut reg = lock(&self.engine.registry);
            if let Some(handle) = reg.jobs.get(id) {
                if !handle.is_terminal() {
                    return Err(error(
                        ErrorKind::InvalidState,
                        "cannot forget an active task",
                    ));
                }
                reg.jobs.remove(id);
            }
            Ok(())
        })
    }
}

/// 内置 [`DownloadProvider`]，可创建独立或共享外部调度器的 [`BuiltinDownloader`]。
#[derive(Clone, Default)]
pub struct BuiltinDownloadProvider {
    scheduler: Option<Arc<Scheduler>>,
}

impl BuiltinDownloadProvider {
    pub fn new() -> Self {
        Self { scheduler: None }
    }

    /// 让创建的下载器实例共享同一个外部调度器。
    pub fn with_scheduler(scheduler: Arc<Scheduler>) -> Self {
        Self {
            scheduler: Some(scheduler),
        }
    }
}

impl DownloadProvider for BuiltinDownloadProvider {
    fn create(&self, config: DownloadConfig) -> Result<Arc<dyn Downloader>, DownloadError> {
        let downloader = match &self.scheduler {
            Some(scheduler) => BuiltinDownloader::with_scheduler(config, scheduler.clone())?,
            None => BuiltinDownloader::new(config)?,
        };
        Ok(downloader)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ExistingFile, FileRequest, NetworkConfig, Protocol, Proxy, ResourceLimits, ResumePolicy,
        RetryPolicy, Segmentation, Source, TaskState,
    };
    use std::num::NonZeroUsize;
    use std::time::Duration;

    fn test_config() -> DownloadConfig {
        let root = std::env::temp_dir().join("download-api-mod-test");
        DownloadConfig {
            output_root: root,
            network: NetworkConfig {
                proxy: Proxy::Direct,
                protocol: Protocol::Http1Only,
                connect_timeout: Duration::from_secs(1),
                idle_timeout: Duration::from_secs(1),
                request_timeout: Some(Duration::from_secs(2)),
                stall_threshold: Duration::from_millis(200),
                max_redirects: 2,
                allow_plain_http: true,
            },
            retry: RetryPolicy {
                max_retries: 1,
                initial_delay: Duration::from_millis(10),
                max_delay: Duration::from_millis(50),
                jitter: false,
                respect_retry_after: false,
            },
            limits: ResourceLimits {
                concurrent_files: NonZeroUsize::new(2).unwrap(),
                concurrent_requests: NonZeroUsize::new(2).unwrap(),
                requests_per_host: NonZeroUsize::new(2).unwrap(),
                requests_per_file: NonZeroUsize::new(1).unwrap(),
                buffer_bytes: NonZeroUsize::new(1024).unwrap(),
                bytes_per_second: None,
                reserve_bytes: 0,
                max_file_bytes: None,
            },
            segmentation: Segmentation::SingleStream,
            progress_interval: Duration::from_millis(20),
        }
    }

    #[tokio::test]
    async fn panicked_worker_marks_file_failed_and_aborts_fail_fast() {
        let cfg = test_config();
        let req = DownloadRequest {
            id: JobId("panic-job".into()),
            files: vec![
                FileRequest {
                    id: FileId("f0".into()),
                    sources: vec![Source {
                        url: "http://127.0.0.1/0".into(),
                        headers: vec![],
                    }],
                    destination: PathBuf::from("a.bin"),
                    range: None,
                    expected_bytes: None,
                    checksum: None,
                    existing: ExistingFile::Replace,
                    resume: ResumePolicy::IfPossible,
                },
                FileRequest {
                    id: FileId("f1".into()),
                    sources: vec![Source {
                        url: "http://127.0.0.1/1".into(),
                        headers: vec![],
                    }],
                    destination: PathBuf::from("b.bin"),
                    range: None,
                    expected_bytes: None,
                    checksum: None,
                    existing: ExistingFile::Replace,
                    resume: ResumePolicy::IfPossible,
                },
            ],
            on_error: FailurePolicy::FailFast,
        };
        let validated = validate_request(&req, &cfg).unwrap();
        let scheduler = Scheduler::from_resource_limits(&cfg.limits);
        let engine = Engine::new(cfg, scheduler).unwrap();
        let snapshots = validated
            .iter()
            .map(|f| FileSnapshot {
                id: f.request.id.clone(),
                state: FileState::Queued,
                total_bytes: None,
                completed_bytes: 0,
                received_bytes: 0,
                bytes_per_second: 0,
                retries: 0,
            })
            .collect();
        let handle = TaskHandle::new(req.id.clone(), snapshots);
        engine
            .claim_paths(&req.id, &validated, handle.clone())
            .unwrap();

        let mut set = JoinSet::new();
        let mut task_map = HashMap::new();
        let h0 = set.spawn(async {
            panic!("simulated worker panic");
        });
        task_map.insert(
            h0.id(),
            WorkerMeta {
                index: 0,
                file_id: FileId("f0".into()),
                alias_key: validated[0].path.alias_key.clone(),
            },
        );
        let mut ctrl = handle.subscribe_control();
        let h1_handle = handle.clone();
        let h1 = set.spawn(async move {
            loop {
                if ctrl.borrow().abort {
                    h1_handle.update_file(1, |f| f.state = FileState::Cancelled);
                    break;
                }
                if ctrl.changed().await.is_err() {
                    break;
                }
            }
        });
        task_map.insert(
            h1.id(),
            WorkerMeta {
                index: 1,
                file_id: FileId("f1".into()),
                alias_key: validated[1].path.alias_key.clone(),
            },
        );

        drive_join_set(
            engine.clone(),
            req.id.clone(),
            FailurePolicy::FailFast,
            handle.clone(),
            set,
            task_map,
        )
        .await;

        let snap = handle.snapshot();
        assert_eq!(snap.state, TaskState::Failed);
        match &snap.files[0].state {
            FileState::Failed(err) => {
                assert_eq!(err.kind, ErrorKind::Internal);
                assert_eq!(err.file, Some(FileId("f0".into())));
            }
            other => panic!("expected Failed, got {other:?}"),
        }
        assert!(matches!(snap.files[1].state, FileState::Cancelled));
        assert!(lock(&engine.registry).claims.is_empty());
    }
}
