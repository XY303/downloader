use std::collections::HashMap;
use std::fs;
use std::future::Future;
use std::net::SocketAddr;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use download_api::{
    BuiltinDownloadProvider, BuiltinDownloader, ByteRange, Checksum, DownloadConfig,
    DownloadProvider, DownloadRequest, Downloader, ErrorKind, ExistingFile, FailurePolicy, FileId,
    FileRequest, FileState, JobId, NetworkConfig, PartialFiles, Protocol, Proxy, ResourceLimits,
    ResumePolicy, RetryPolicy, Scheduler, SchedulerLimits, Segmentation, Source, TaskSnapshot,
    TaskState, TimeoutKind,
};
use sha2::{Digest, Sha256, Sha512};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

static COUNTER: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "download-api-test-{prefix}-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn sha256(data: &[u8]) -> Checksum {
    let mut h = Sha256::new();
    h.update(data);
    let out = h.finalize();
    let mut b = [0u8; 32];
    b.copy_from_slice(&out);
    Checksum::Sha256(b)
}

fn sha512(data: &[u8]) -> Checksum {
    let mut h = Sha512::new();
    h.update(data);
    let out = h.finalize();
    let mut b = [0u8; 64];
    b.copy_from_slice(&out);
    Checksum::Sha512(b)
}

fn md5(data: &[u8]) -> Checksum {
    use md5::{Digest as _, Md5};
    let mut h = Md5::new();
    h.update(data);
    let out = h.finalize();
    let mut b = [0u8; 16];
    b.copy_from_slice(&out);
    Checksum::Md5(b)
}

fn base_config(root: &Path) -> DownloadConfig {
    DownloadConfig {
        output_root: root.to_path_buf(),
        network: NetworkConfig {
            proxy: Proxy::Direct,
            protocol: Protocol::Http1Only,
            connect_timeout: Duration::from_secs(2),
            idle_timeout: Duration::from_millis(800),
            request_timeout: Some(Duration::from_secs(5)),
            stall_threshold: Duration::from_millis(200),
            max_redirects: 4,
            allow_plain_http: true,
        },
        retry: RetryPolicy {
            max_retries: 3,
            initial_delay: Duration::from_millis(20),
            max_delay: Duration::from_millis(200),
            jitter: false,
            respect_retry_after: true,
        },
        limits: ResourceLimits {
            concurrent_files: NonZeroUsize::new(4).unwrap(),
            concurrent_requests: NonZeroUsize::new(8).unwrap(),
            requests_per_host: NonZeroUsize::new(4).unwrap(),
            requests_per_file: NonZeroUsize::new(4).unwrap(),
            buffer_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
            bytes_per_second: None,
            reserve_bytes: 0,
            max_file_bytes: None,
        },
        segmentation: Segmentation::SingleStream,
        progress_interval: Duration::from_millis(25),
    }
}

fn file_req(id: &str, url: impl Into<String>, dest: &str) -> FileRequest {
    FileRequest {
        id: FileId(id.into()),
        sources: vec![Source {
            url: url.into(),
            headers: Vec::new(),
        }],
        destination: PathBuf::from(dest),
        range: None,
        expected_bytes: None,
        checksum: None,
        existing: ExistingFile::Replace,
        resume: ResumePolicy::IfPossible,
    }
}

fn job_req(id: &str, files: Vec<FileRequest>) -> DownloadRequest {
    DownloadRequest {
        id: JobId(id.into()),
        files,
        on_error: FailurePolicy::FailFast,
    }
}

#[derive(Clone, Debug)]
struct CapturedReq {
    method: String,
    target: String,
    headers: HashMap<String, String>,
}

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
type Handler = Arc<dyn Fn(CapturedReq, TcpStream) -> BoxFuture + Send + Sync>;

struct MockServer {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<CapturedReq>>>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
}

impl MockServer {
    async fn start(handler: Handler) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let reqs_clone = requests.clone();
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    accepted = listener.accept() => {
                        let Ok((mut stream, _)) = accepted else { break; };
                        let handler = handler.clone();
                        let reqs = reqs_clone.clone();
                        tokio::spawn(async move {
                            if let Some(req) = read_http_request(&mut stream).await {
                                reqs.lock().unwrap().push(req.clone());
                                handler(req, stream).await;
                            }
                        });
                    }
                }
            }
        });
        Self {
            addr,
            requests,
            shutdown: Some(tx),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    fn captured(&self) -> Vec<CapturedReq> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }
}

async fn read_http_request(stream: &mut TcpStream) -> Option<CapturedReq> {
    let mut buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 1024];
    loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..pos]);
            let mut lines = head.split("\r\n");
            let first = lines.next()?;
            let mut parts = first.split_whitespace();
            let method = parts.next()?.to_owned();
            let target = parts.next()?.to_owned();
            let mut headers = HashMap::new();
            for line in lines {
                if let Some((k, v)) = line.split_once(':') {
                    headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
                }
            }
            return Some(CapturedReq {
                method,
                target,
                headers,
            });
        }
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.len() > 64 * 1024 {
            return None;
        }
    }
}

async fn write_response(
    stream: &mut TcpStream,
    status: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) {
    let mut head = format!("HTTP/1.1 {status}\r\nConnection: close\r\n");
    for (k, v) in headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    let _ = stream.write_all(head.as_bytes()).await;
    if !body.is_empty() {
        let _ = stream.write_all(body).await;
    }
    let _ = stream.shutdown().await;
}

fn parse_range_header(val: &str, total: usize) -> Option<(usize, usize)> {
    let rest = val.strip_prefix("bytes=")?;
    let (s, e) = rest.split_once('-')?;
    let start: usize = s.parse().ok()?;
    let end = if e.is_empty() {
        total.checked_sub(1)?
    } else {
        e.parse::<usize>().ok()?.min(total.saturating_sub(1))
    };
    if start >= total || end < start {
        None
    } else {
        Some((start, end))
    }
}

fn static_range_handler(data: Vec<u8>, etag: &'static str) -> Handler {
    let data = Arc::new(data);
    Arc::new(move |req, mut stream| {
        let data = data.clone();
        Box::pin(async move {
            let len_str = data.len().to_string();
            if req.method == "HEAD" {
                write_response(
                    &mut stream,
                    "200 OK",
                    &[
                        ("Content-Length", &len_str),
                        ("Accept-Ranges", "bytes"),
                        ("ETag", etag),
                    ],
                    &[],
                )
                .await;
                return;
            }
            if let Some(range_hdr) = req.headers.get("range") {
                if let Some(if_range) = req.headers.get("if-range")
                    && if_range != etag
                {
                    write_response(
                        &mut stream,
                        "200 OK",
                        &[
                            ("Content-Length", &len_str),
                            ("Accept-Ranges", "bytes"),
                            ("ETag", etag),
                        ],
                        &data,
                    )
                    .await;
                    return;
                }
                if let Some((start, end)) = parse_range_header(range_hdr, data.len()) {
                    let slice = &data[start..=end];
                    let cr = format!("bytes {start}-{end}/{}", data.len());
                    let cl = slice.len().to_string();
                    write_response(
                        &mut stream,
                        "206 Partial Content",
                        &[
                            ("Content-Length", &cl),
                            ("Content-Range", &cr),
                            ("Accept-Ranges", "bytes"),
                            ("ETag", etag),
                        ],
                        slice,
                    )
                    .await;
                } else {
                    let cr = format!("bytes */{}", data.len());
                    write_response(
                        &mut stream,
                        "416 Range Not Satisfiable",
                        &[("Content-Range", &cr), ("Content-Length", "0")],
                        &[],
                    )
                    .await;
                }
            } else {
                write_response(
                    &mut stream,
                    "200 OK",
                    &[
                        ("Content-Length", &len_str),
                        ("Accept-Ranges", "bytes"),
                        ("ETag", etag),
                    ],
                    &data,
                )
                .await;
            }
        })
    })
}

fn minimal_block_on<F: Future>(fut: F) -> F::Output {
    struct ThreadWake(std::thread::Thread);
    impl Wake for ThreadWake {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut fut = std::pin::pin!(fut);
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(out) => return out,
            Poll::Pending => std::thread::park(),
        }
    }
}

#[tokio::test]
async fn validation_rejects_bad_config_and_requests() {
    let dir = TempDir::new("validate");
    let provider = BuiltinDownloadProvider::new();

    // Relative root
    let mut cfg = base_config(dir.path());
    cfg.output_root = PathBuf::from("relative/dir");
    assert_eq!(
        provider.create(cfg).err().unwrap().kind,
        ErrorKind::InvalidConfig
    );

    // stall >= idle
    let mut cfg = base_config(dir.path());
    cfg.network.stall_threshold = cfg.network.idle_timeout;
    assert_eq!(
        provider.create(cfg).err().unwrap().kind,
        ErrorKind::InvalidConfig
    );

    // Zero request_timeout
    let mut cfg = base_config(dir.path());
    cfg.network.request_timeout = Some(Duration::ZERO);
    assert_eq!(
        provider.create(cfg).err().unwrap().kind,
        ErrorKind::InvalidConfig
    );

    // initial_delay > max_delay
    let mut cfg = base_config(dir.path());
    cfg.retry.initial_delay = Duration::from_secs(2);
    cfg.retry.max_delay = Duration::from_secs(1);
    assert_eq!(
        provider.create(cfg).err().unwrap().kind,
        ErrorKind::InvalidConfig
    );

    // Invalid proxy
    let mut cfg = base_config(dir.path());
    cfg.network.proxy = Proxy::Custom("ftp://bad".into());
    assert_eq!(
        provider.create(cfg).err().unwrap().kind,
        ErrorKind::InvalidConfig
    );

    // Valid downloader, invalid requests
    let mut cfg = base_config(dir.path());
    cfg.network.allow_plain_http = false;
    let dl = provider.create(cfg).unwrap();

    // Plain http rejected
    let r = job_req("j1", vec![file_req("f1", "http://127.0.0.1/a", "a.bin")]);
    assert_eq!(
        dl.submit(r).await.err().unwrap().kind,
        ErrorKind::InvalidRequest
    );

    // Reserved header rejected
    let mut f = file_req("f1", "https://example.com/a", "a.bin");
    f.sources[0]
        .headers
        .push(("Range".into(), "bytes=0-1".into()));
    assert_eq!(
        dl.submit(job_req("j2", vec![f])).await.err().unwrap().kind,
        ErrorKind::InvalidRequest
    );

    // Header with newline rejected
    let mut f = file_req("f1", "https://example.com/a", "a.bin");
    f.sources[0]
        .headers
        .push(("X-Test".into(), "ok\r\nEvil: 1".into()));
    assert_eq!(
        dl.submit(job_req("j3", vec![f])).await.err().unwrap().kind,
        ErrorKind::InvalidRequest
    );

    // Batch parent/child path conflict rejected before any file starts
    let f1 = file_req("f1", "https://example.com/a", "sub");
    let f2 = file_req("f2", "https://example.com/b", "SUB/child.bin");
    assert_eq!(
        dl.submit(job_req("j4", vec![f1, f2]))
            .await
            .err()
            .unwrap()
            .kind,
        ErrorKind::PathConflict
    );

    // Batch case-alias conflict rejected
    let f1 = file_req("f1", "https://example.com/a", "Dir/File.bin");
    let f2 = file_req("f2", "https://example.com/b", "dir/file.bin");
    assert_eq!(
        dl.submit(job_req("j5", vec![f1, f2]))
            .await
            .err()
            .unwrap()
            .kind,
        ErrorKind::PathConflict
    );
}

#[tokio::test]
async fn single_empty_unknown_length_and_size_limit() {
    let dir = TempDir::new("basic");
    let payload: Vec<u8> = (0..150_000).map(|i| (i % 251) as u8).collect();
    let payload_clone = payload.clone();
    let srv = MockServer::start(Arc::new(move |req, mut stream| {
        let payload = payload_clone.clone();
        Box::pin(async move {
            match req.target.as_str() {
                "/data" => {
                    let cl = payload.len().to_string();
                    write_response(&mut stream, "200 OK", &[("Content-Length", &cl)], &payload)
                        .await;
                }
                "/empty" => {
                    write_response(&mut stream, "200 OK", &[("Content-Length", "0")], &[]).await;
                }
                "/chunked" => {
                    let head = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(head.as_bytes()).await;
                    let part = b"hello-";
                    let chunk1 = format!("{:x}\r\n", part.len());
                    let _ = stream.write_all(chunk1.as_bytes()).await;
                    let _ = stream.write_all(part).await;
                    let _ = stream.write_all(b"\r\n").await;
                    let part2 = b"world!";
                    let chunk2 = format!("{:x}\r\n", part2.len());
                    let _ = stream.write_all(chunk2.as_bytes()).await;
                    let _ = stream.write_all(part2).await;
                    let _ = stream.write_all(b"\r\n0\r\n\r\n").await;
                    let _ = stream.shutdown().await;
                }
                "/missing" => {
                    write_response(&mut stream, "404 Not Found", &[("Content-Length", "0")], &[]).await;
                }
                _ => unreachable!(),
            }
        })
    }))
    .await;

    let dl = BuiltinDownloader::new(base_config(dir.path())).unwrap();

    // SHA-256, SHA-512, MD5 single-file downloads
    for (idx, csum) in [sha256(&payload), sha512(&payload), md5(&payload)]
        .into_iter()
        .enumerate()
    {
        let mut f = file_req("f", srv.url("/data"), &format!("out_{idx}.bin"));
        f.checksum = Some(csum);
        f.expected_bytes = Some(payload.len() as u64);
        let task = dl
            .submit(job_req(&format!("hash-{idx}"), vec![f]))
            .await
            .unwrap();
        let snap = task.wait().await.unwrap();
        assert_eq!(snap.state, TaskState::Succeeded);
        assert_eq!(
            fs::read(dir.path().join(format!("out_{idx}.bin"))).unwrap(),
            payload
        );
    }

    // Empty file with Some(0) and None
    let mut e1 = file_req("e1", srv.url("/empty"), "empty1.bin");
    e1.expected_bytes = Some(0);
    let e2 = file_req("e2", srv.url("/empty"), "empty2.bin");
    let t_empty = dl.submit(job_req("empty", vec![e1, e2])).await.unwrap();
    let s_empty = t_empty.wait().await.unwrap();
    assert_eq!(s_empty.state, TaskState::Succeeded);
    assert_eq!(s_empty.files[0].total_bytes, Some(0));
    assert_eq!(s_empty.files[1].total_bytes, Some(0));
    assert_eq!(fs::read(dir.path().join("empty1.bin")).unwrap().len(), 0);
    assert_eq!(fs::read(dir.path().join("empty2.bin")).unwrap().len(), 0);

    // Empty file request against 404 MUST fail (never short-circuit before network!)
    let mut e_miss = file_req("em", srv.url("/missing"), "missing.bin");
    e_miss.expected_bytes = Some(0);
    let t_miss = dl.submit(job_req("empty-404", vec![e_miss])).await.unwrap();
    let s_miss = t_miss.wait().await.unwrap();
    assert_eq!(s_miss.state, TaskState::Failed);
    match &s_miss.files[0].state {
        FileState::Failed(err) => assert_eq!(err.kind, ErrorKind::HttpStatus(404)),
        other => panic!("unexpected state: {other:?}"),
    }

    // Unknown length (chunked)
    let f_chunk = file_req("c", srv.url("/chunked"), "chunked.bin");
    let t_chunk = dl.submit(job_req("chunked", vec![f_chunk])).await.unwrap();
    let s_chunk = t_chunk.wait().await.unwrap();
    assert_eq!(s_chunk.state, TaskState::Succeeded);
    assert_eq!(s_chunk.files[0].total_bytes, Some(12));
    assert_eq!(
        fs::read(dir.path().join("chunked.bin")).unwrap(),
        b"hello-world!"
    );

    // Unknown length exceeding max_file_bytes stops immediately
    let mut cfg = base_config(dir.path());
    cfg.limits.max_file_bytes = NonZeroU64::new(8);
    let dl_lim = BuiltinDownloader::new(cfg).unwrap();
    let f_over = file_req("o", srv.url("/chunked"), "over.bin");
    let t_over = dl_lim.submit(job_req("over", vec![f_over])).await.unwrap();
    let s_over = t_over.wait().await.unwrap();
    assert_eq!(s_over.state, TaskState::Failed);
    match &s_over.files[0].state {
        FileState::Failed(err) => assert_eq!(err.kind, ErrorKind::SizeLimit),
        other => panic!("unexpected state: {other:?}"),
    }
    assert!(!dir.path().join("over.bin").exists());
}

#[tokio::test]
async fn plan_has_no_side_effects_and_handles_head_rejection() {
    let dir = TempDir::new("plan");
    let srv = MockServer::start(Arc::new(|req, mut stream| {
        Box::pin(async move {
            assert_eq!(req.method, "HEAD", "plan must never send GET");
            if req.target == "/no-head" {
                write_response(
                    &mut stream,
                    "405 Method Not Allowed",
                    &[("Content-Length", "0")],
                    &[],
                )
                .await;
            } else {
                write_response(
                    &mut stream,
                    "200 OK",
                    &[("Content-Length", "1024"), ("ETag", "\"v1\"")],
                    &[],
                )
                .await;
            }
        })
    }))
    .await;

    fs::write(dir.path().join("verified.bin"), b"abc").unwrap();
    fs::write(dir.path().join("old.bin"), b"old-content").unwrap();

    let dl = BuiltinDownloader::new(base_config(dir.path())).unwrap();
    let mut f_skip = file_req("skip", srv.url("/known"), "verified.bin");
    f_skip.existing = ExistingFile::SkipIfVerified;
    f_skip.checksum = Some(sha256(b"abc"));

    let mut f_replace = file_req("rep", srv.url("/known"), "old.bin");
    f_replace.existing = ExistingFile::Replace;

    let f_unknown = file_req("unk", srv.url("/no-head"), "sub/unknown.bin");

    let plan = dl
        .plan(&job_req("plan-1", vec![f_skip, f_replace, f_unknown]))
        .await
        .unwrap();
    assert_eq!(plan.files.len(), 3);
    assert_eq!(
        plan.files[0].action,
        download_api::PlannedAction::SkipVerified
    );
    assert_eq!(plan.files[0].transfer_bytes, Some(0));
    assert_eq!(plan.files[0].additional_disk_bytes, Some(0));

    assert_eq!(plan.files[1].action, download_api::PlannedAction::Download);
    assert_eq!(plan.files[1].total_bytes, Some(1024));
    assert_eq!(plan.files[1].transfer_bytes, Some(1024));
    assert_eq!(plan.files[1].additional_disk_bytes, Some(1024));

    assert_eq!(plan.files[2].action, download_api::PlannedAction::Download);
    assert_eq!(plan.files[2].total_bytes, None);
    assert_eq!(plan.files[2].transfer_bytes, None);
    assert_eq!(plan.files[2].additional_disk_bytes, None);
    assert!(
        !dir.path().join("sub").exists(),
        "plan must not create directories"
    );
}

#[tokio::test]
async fn byte_ranges_and_out_of_order_segmentation() {
    let dir = TempDir::new("segments");
    let full: Vec<u8> = (0..120_000).map(|i| ((i * 7) % 251) as u8).collect();
    let full_clone = full.clone();

    let range_count = Arc::new(AtomicUsize::new(0));
    let rc_clone = range_count.clone();
    let srv = MockServer::start(Arc::new(move |req, mut stream| {
        let full = full_clone.clone();
        let rc = rc_clone.clone();
        Box::pin(async move {
            if req.target == "/200-for-range" {
                let cl = full.len().to_string();
                write_response(&mut stream, "200 OK", &[("Content-Length", &cl)], &full).await;
                return;
            }
            if req.target == "/bad-206" {
                write_response(
                    &mut stream,
                    "206 Partial Content",
                    &[
                        ("Content-Length", "10"),
                        ("Content-Range", "bytes 1-10/120000"),
                    ],
                    &full[1..=10],
                )
                .await;
                return;
            }
            if req.method == "HEAD" {
                let cl = full.len().to_string();
                write_response(
                    &mut stream,
                    "200 OK",
                    &[
                        ("Content-Length", &cl),
                        ("Accept-Ranges", "bytes"),
                        ("ETag", "\"seg-v1\""),
                    ],
                    &[],
                )
                .await;
                return;
            }
            if let Some(r) = req.headers.get("range") {
                rc.fetch_add(1, Ordering::Relaxed);
                if let Some((s, e)) = parse_range_header(r, full.len()) {
                    // Delay the very first segment so later segments complete out of order.
                    if s == 0 {
                        tokio::time::sleep(Duration::from_millis(80)).await;
                    }
                    let slice = &full[s..=e];
                    let cr = format!("bytes {s}-{e}/{}", full.len());
                    let cl = slice.len().to_string();
                    write_response(
                        &mut stream,
                        "206 Partial Content",
                        &[
                            ("Content-Length", &cl),
                            ("Content-Range", &cr),
                            ("Accept-Ranges", "bytes"),
                            ("ETag", "\"seg-v1\""),
                        ],
                        slice,
                    )
                    .await;
                    return;
                }
                let cr = format!("bytes */{}", full.len());
                write_response(
                    &mut stream,
                    "416 Range Not Satisfiable",
                    &[("Content-Range", &cr), ("Content-Length", "0")],
                    &[],
                )
                .await;
            }
        })
    }))
    .await;

    let mut cfg = base_config(dir.path());
    cfg.segmentation = Segmentation::Auto {
        threshold_bytes: NonZeroU64::new(32 * 1024).unwrap(),
        segment_bytes: NonZeroU64::new(25 * 1024).unwrap(),
    };
    let dl = BuiltinDownloader::new(cfg).unwrap();

    // Segmented download (out-of-order segments + trailing shorter segment)
    let mut f_seg = file_req("seg", srv.url("/file"), "seg.bin");
    f_seg.checksum = Some(sha256(&full));
    let t_seg = dl.submit(job_req("seg-job", vec![f_seg])).await.unwrap();
    let s_seg = t_seg.wait().await.unwrap();
    assert_eq!(s_seg.state, TaskState::Succeeded);
    assert!(range_count.load(Ordering::Relaxed) >= 5);
    assert_eq!(fs::read(dir.path().join("seg.bin")).unwrap(), full);

    // Explicit ByteRange covering middle and tail
    let mut f_mid = file_req("mid", srv.url("/file"), "mid.bin");
    f_mid.range = Some(ByteRange {
        start: 1000,
        length: NonZeroU64::new(5000).unwrap(),
    });
    f_mid.checksum = Some(sha256(&full[1000..6000]));

    let mut f_tail = file_req("tail", srv.url("/file"), "tail.bin");
    f_tail.range = Some(ByteRange {
        start: full.len() as u64 - 777,
        length: NonZeroU64::new(777).unwrap(),
    });
    f_tail.checksum = Some(sha256(&full[full.len() - 777..]));

    let t_rng = dl
        .submit(job_req("rng-job", vec![f_mid, f_tail]))
        .await
        .unwrap();
    let s_rng = t_rng.wait().await.unwrap();
    assert_eq!(s_rng.state, TaskState::Succeeded);
    assert_eq!(
        fs::read(dir.path().join("mid.bin")).unwrap(),
        &full[1000..6000]
    );
    assert_eq!(
        fs::read(dir.path().join("tail.bin")).unwrap(),
        &full[full.len() - 777..]
    );

    // Explicit range getting 200 -> UnsupportedRange
    let mut f_200 = file_req("r200", srv.url("/200-for-range"), "r200.bin");
    f_200.range = Some(ByteRange {
        start: 0,
        length: NonZeroU64::new(10).unwrap(),
    });
    let s_200 = dl
        .submit(job_req("r200", vec![f_200]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_200.state, TaskState::Failed);
    match &s_200.files[0].state {
        FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::UnsupportedRange),
        other => panic!("unexpected: {other:?}"),
    }

    // Explicit range out of bounds -> 416 -> UnsupportedRange
    let mut f_416 = file_req("r416", srv.url("/file"), "r416.bin");
    f_416.range = Some(ByteRange {
        start: full.len() as u64 + 100,
        length: NonZeroU64::new(10).unwrap(),
    });
    let s_416 = dl
        .submit(job_req("r416", vec![f_416]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_416.state, TaskState::Failed);
    match &s_416.files[0].state {
        FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::UnsupportedRange),
        other => panic!("unexpected: {other:?}"),
    }

    // Misaligned 206 -> UnsupportedRange
    let mut f_bad = file_req("rbad", srv.url("/bad-206"), "rbad.bin");
    f_bad.range = Some(ByteRange {
        start: 0,
        length: NonZeroU64::new(10).unwrap(),
    });
    let s_bad = dl
        .submit(job_req("rbad", vec![f_bad]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_bad.state, TaskState::Failed);
    match &s_bad.files[0].state {
        FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::UnsupportedRange),
        other => panic!("unexpected: {other:?}"),
    }
}

#[tokio::test]
async fn interrupted_body_retries_and_mirror_fallback() {
    let dir = TempDir::new("retry");
    let body = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789".to_vec();
    let body_clone = body.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let att_clone = attempts.clone();

    let srv = MockServer::start(Arc::new(move |req, mut stream| {
        let body = body_clone.clone();
        let attempts = att_clone.clone();
        Box::pin(async move {
            match req.target.as_str() {
                "/flaky" => {
                    let n = attempts.fetch_add(1, Ordering::SeqCst);
                    let cl = body.len().to_string();
                    if n == 0 {
                        // Send partial body and close TCP connection abruptly
                        let head = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {cl}\r\nConnection: close\r\n\r\n"
                        );
                        let _ = stream.write_all(head.as_bytes()).await;
                        let _ = stream.write_all(&body[..10]).await;
                        let _ = stream.shutdown().await;
                    } else {
                        // Second attempt returns full 200 OK even if Range was requested (server ignores range)
                        write_response(&mut stream, "200 OK", &[("Content-Length", &cl)], &body)
                            .await;
                    }
                }
                "/retry-after-ok" => {
                    let n = attempts.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        write_response(
                            &mut stream,
                            "503 Service Unavailable",
                            &[("Retry-After", "1"), ("Content-Length", "0")],
                            &[],
                        )
                        .await;
                    } else {
                        write_response(&mut stream, "200 OK", &[("Content-Length", "2")], b"ok")
                            .await;
                    }
                }
                "/retry-after-too-long" => {
                    write_response(
                        &mut stream,
                        "503 Service Unavailable",
                        &[("Retry-After", "999"), ("Content-Length", "0")],
                        &[],
                    )
                    .await;
                }
                "/mirror-bad" => {
                    write_response(
                        &mut stream,
                        "503 Service Unavailable",
                        &[("Content-Length", "0")],
                        &[],
                    )
                    .await;
                }
                "/mirror-good" => {
                    write_response(&mut stream, "200 OK", &[("Content-Length", "4")], b"good")
                        .await;
                }
                "/not-found" => {
                    write_response(
                        &mut stream,
                        "404 Not Found",
                        &[("Content-Length", "0")],
                        &[],
                    )
                    .await;
                }
                "/corrupt" => {
                    write_response(&mut stream, "200 OK", &[("Content-Length", "4")], b"xxxx")
                        .await;
                }
                _ => unreachable!(),
            }
        })
    }))
    .await;

    let dl = BuiltinDownloader::new(base_config(dir.path())).unwrap();

    // Truncated body followed by full 200 OK recovery
    let mut f = file_req("flaky", srv.url("/flaky"), "flaky.bin");
    f.checksum = Some(sha256(&body));
    let s = dl
        .submit(job_req("j-flaky", vec![f]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s.state, TaskState::Succeeded);
    assert_eq!(fs::read(dir.path().join("flaky.bin")).unwrap(), body);
    assert!(s.files[0].received_bytes >= body.len() as u64 + 10);

    // Mirror fallback + Retry-After respected (allow 1.2s max_delay)
    let mut cfg = base_config(dir.path());
    cfg.retry.max_delay = Duration::from_millis(1500);
    let dl2 = BuiltinDownloader::new(cfg).unwrap();

    attempts.store(0, Ordering::SeqCst);
    let t0 = Instant::now();
    let f_ra = file_req("ra", srv.url("/retry-after-ok"), "ra.bin");
    let s_ra = dl2
        .submit(job_req("j-ra", vec![f_ra]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_ra.state, TaskState::Succeeded);
    assert!(t0.elapsed() >= Duration::from_millis(850));

    // Retry-After exceeding max_delay fails immediately
    let f_long = file_req("rl", srv.url("/retry-after-too-long"), "rl.bin");
    let s_long = dl2
        .submit(job_req("j-rl", vec![f_long]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_long.state, TaskState::Failed);
    match &s_long.files[0].state {
        FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::HttpStatus(503)),
        other => panic!("unexpected: {other:?}"),
    }

    // Mirror fallback
    let mut f_mir = file_req("mir", srv.url("/mirror-bad"), "mir.bin");
    f_mir.sources.push(Source {
        url: srv.url("/mirror-good"),
        headers: vec![],
    });
    let s_mir = dl
        .submit(job_req("j-mir", vec![f_mir]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_mir.state, TaskState::Succeeded);
    assert_eq!(fs::read(dir.path().join("mir.bin")).unwrap(), b"good");

    // 404 is non-retryable and preserves file & source_index
    let mut f_404 = file_req("f404", srv.url("/not-found"), "404.bin");
    f_404.sources.insert(
        0,
        Source {
            url: srv.url("/mirror-bad"),
            headers: vec![],
        },
    );
    let s_404 = dl
        .submit(job_req("j-404", vec![f_404]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_404.state, TaskState::Failed);
    match &s_404.files[0].state {
        FileState::Failed(e) => {
            assert_eq!(e.kind, ErrorKind::HttpStatus(404));
            assert_eq!(e.file, Some(FileId("f404".into())));
            assert_eq!(e.source_index, Some(1));
        }
        other => panic!("unexpected: {other:?}"),
    }

    // Always-corrupt checksum hits finite retry budget and fails
    let mut f_bad = file_req("bad", srv.url("/corrupt"), "bad.bin");
    f_bad.checksum = Some(sha256(b"good"));
    let s_bad = dl
        .submit(job_req("j-bad", vec![f_bad]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_bad.state, TaskState::Failed);
    assert_eq!(s_bad.files[0].retries, 3);
    match &s_bad.files[0].state {
        FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::ChecksumMismatch),
        other => panic!("unexpected: {other:?}"),
    }
}

#[tokio::test]
async fn slow_connection_wait_recover_and_timeout_isolation() {
    let dir = TempDir::new("slow");
    let srv = MockServer::start(Arc::new(|req, mut stream| {
        Box::pin(async move {
            match req.target.as_str() {
                "/stall-then-recover" => {
                    let head = "HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(b"12345").await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    let _ = stream.write_all(b"67890").await;
                    let _ = stream.shutdown().await;
                }
                "/hang" => {
                    let head =
                        "HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(b"123").await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
                "/fast" => {
                    write_response(&mut stream, "200 OK", &[("Content-Length", "4")], b"fast")
                        .await;
                }
                _ => unreachable!(),
            }
        })
    }))
    .await;

    let mut cfg = base_config(dir.path());
    cfg.network.stall_threshold = Duration::from_millis(80);
    cfg.network.idle_timeout = Duration::from_millis(450);
    cfg.retry.max_retries = 1;
    let dl = BuiltinDownloader::new(cfg).unwrap();

    // Observe WaitingForNetwork -> Downloading -> Succeeded
    let t = dl
        .submit(job_req(
            "recover",
            vec![file_req("f", srv.url("/stall-then-recover"), "rec.bin")],
        ))
        .await
        .unwrap();
    let mut saw_waiting = false;
    let mut rev = 0;
    loop {
        let snap = t.changed(rev).await.unwrap();
        rev = snap.revision;
        if matches!(snap.files[0].state, FileState::WaitingForNetwork { .. }) {
            saw_waiting = true;
        }
        if matches!(
            snap.state,
            TaskState::Succeeded | TaskState::Failed | TaskState::Cancelled
        ) {
            assert_eq!(snap.state, TaskState::Succeeded);
            break;
        }
    }
    assert!(saw_waiting, "should observe WaitingForNetwork during stall");
    assert_eq!(fs::read(dir.path().join("rec.bin")).unwrap(), b"1234567890");

    // Hang times out with Timeout(Idle) while fast file in Continue policy succeeds
    let t2 = dl
        .submit(DownloadRequest {
            id: JobId("hang-and-fast".into()),
            files: vec![
                file_req("hang", srv.url("/hang"), "hang.bin"),
                file_req("fast", srv.url("/fast"), "fast.bin"),
            ],
            on_error: FailurePolicy::Continue,
        })
        .await
        .unwrap();
    let s2 = t2.wait().await.unwrap();
    assert_eq!(s2.state, TaskState::Failed);
    match &s2.files[0].state {
        FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::Timeout(TimeoutKind::Idle)),
        other => panic!("unexpected: {other:?}"),
    }
    assert!(matches!(s2.files[1].state, FileState::Completed));
    assert_eq!(fs::read(dir.path().join("fast.bin")).unwrap(), b"fast");
}

#[tokio::test]
async fn lifecycle_pause_resume_cancel_forget_and_fail_fast() {
    let dir = TempDir::new("lifecycle");
    let srv = MockServer::start(Arc::new(|req, mut stream| {
        Box::pin(async move {
            match req.target.as_str() {
                "/slow-stream" => {
                    let head = "HTTP/1.1 200 OK\r\nContent-Length: 50000\r\nAccept-Ranges: bytes\r\nETag: \"lc\"\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(head.as_bytes()).await;
                    let chunk = vec![b'x'; 5000];
                    for _ in 0..10 {
                        if stream.write_all(&chunk).await.is_err() {
                            break;
                        }
                        let _ = stream.flush().await;
                        tokio::time::sleep(Duration::from_millis(40)).await;
                    }
                    let _ = stream.shutdown().await;
                }
                "/fail-fast" => {
                    write_response(&mut stream, "404 Not Found", &[("Content-Length", "0")], &[]).await;
                }
                _ => unreachable!(),
            }
        })
    }))
    .await;

    let dl = BuiltinDownloader::new(base_config(dir.path())).unwrap();
    let task = dl
        .submit(job_req(
            "pause-job",
            vec![file_req("f", srv.url("/slow-stream"), "slow.bin")],
        ))
        .await
        .unwrap();

    // Duplicate job rejected
    assert_eq!(
        dl.submit(job_req(
            "pause-job",
            vec![file_req("f2", srv.url("/slow-stream"), "other.bin")],
        ))
        .await
        .err()
        .unwrap()
        .kind,
        ErrorKind::DuplicateJob
    );

    // Wait until some bytes arrive, then pause (idempotent)
    loop {
        let s = task.snapshot();
        if s.files[0].completed_bytes > 0 {
            break;
        }
        task.changed(s.revision).await.unwrap();
    }
    task.pause().await.unwrap();
    task.pause().await.unwrap();
    assert_eq!(task.snapshot().state, TaskState::Paused);
    let paused_bytes = task.snapshot().files[0].completed_bytes;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        task.snapshot().files[0].completed_bytes,
        paused_bytes,
        "no writes while paused"
    );

    // Forget while active must fail
    assert_eq!(
        dl.forget(&JobId("pause-job".into()))
            .await
            .err()
            .unwrap()
            .kind,
        ErrorKind::InvalidState
    );

    // Resume and drop handle — download still finishes and can be waited via lookup
    task.resume().await.unwrap();
    task.resume().await.unwrap();
    drop(task);
    let looked = dl
        .lookup(&JobId("pause-job".into()))
        .await
        .unwrap()
        .unwrap();
    let done = looked.wait().await.unwrap();
    assert_eq!(done.state, TaskState::Succeeded);
    assert_eq!(fs::read(dir.path().join("slow.bin")).unwrap().len(), 50_000);

    // Terminal state rejects pause/resume; cancel returns InvalidState on Succeeded
    assert_eq!(
        looked.pause().await.err().unwrap().kind,
        ErrorKind::InvalidState
    );
    assert_eq!(
        looked.resume().await.err().unwrap().kind,
        ErrorKind::InvalidState
    );
    assert_eq!(
        looked
            .cancel(PartialFiles::Discard)
            .await
            .err()
            .unwrap()
            .kind,
        ErrorKind::InvalidState
    );

    // Forget allows resubmitting same JobId; old handle keeps old snapshot
    dl.forget(&JobId("pause-job".into())).await.unwrap();
    assert!(
        dl.lookup(&JobId("pause-job".into()))
            .await
            .unwrap()
            .is_none()
    );
    let new_task = dl
        .submit(job_req(
            "pause-job",
            vec![file_req("f", srv.url("/fail-fast"), "fail.bin")],
        ))
        .await
        .unwrap();
    let new_snap = new_task.wait().await.unwrap();
    assert_eq!(new_snap.state, TaskState::Failed);
    assert_eq!(looked.snapshot().state, TaskState::Succeeded);

    // Cancel with Discard cleans staging files
    let c_task = dl
        .submit(job_req(
            "cancel-discard",
            vec![file_req("f", srv.url("/slow-stream"), "discard.bin")],
        ))
        .await
        .unwrap();
    loop {
        let s = c_task.snapshot();
        if s.files[0].completed_bytes > 0 {
            break;
        }
        c_task.changed(s.revision).await.unwrap();
    }
    c_task.cancel(PartialFiles::Discard).await.unwrap();
    // Cancel on Cancelled is idempotent
    c_task.cancel(PartialFiles::Discard).await.unwrap();
    assert_eq!(c_task.snapshot().state, TaskState::Cancelled);
    let entries: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().contains("discard.bin"))
        .collect();
    assert!(entries.is_empty(), "Discard must remove staging files");

    // FailFast aborts sibling slow stream quickly
    let t_ff = Instant::now();
    let ff = dl
        .submit(DownloadRequest {
            id: JobId("ff".into()),
            files: vec![
                file_req("bad", srv.url("/fail-fast"), "ff_bad.bin"),
                file_req("slow", srv.url("/slow-stream"), "ff_slow.bin"),
            ],
            on_error: FailurePolicy::FailFast,
        })
        .await
        .unwrap();
    let s_ff = ff.wait().await.unwrap();
    assert_eq!(s_ff.state, TaskState::Failed);
    assert!(t_ff.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn checkpoint_resume_version_change_and_cross_source() {
    let dir = TempDir::new("resume");
    let data_v1: Vec<u8> = (0..60_000).map(|i| (i % 199) as u8).collect();
    let data_v2: Vec<u8> = (0..60_000).map(|i| ((i + 7) % 199) as u8).collect();
    let etag_state = Arc::new(Mutex::new((data_v1.clone(), "\"v1\"".to_owned())));
    let es_clone = etag_state.clone();

    let srv1 = MockServer::start(Arc::new(move |req, mut stream| {
        let es = es_clone.clone();
        Box::pin(async move {
            let (data, etag) = es.lock().unwrap().clone();
            let cl_full = data.len().to_string();
            if req.method == "HEAD" {
                write_response(
                    &mut stream,
                    "200 OK",
                    &[
                        ("Content-Length", &cl_full),
                        ("Accept-Ranges", "bytes"),
                        ("ETag", &etag),
                    ],
                    &[],
                )
                .await;
                return;
            }
            if let Some(r) = req.headers.get("range")
                && let Some((s, e)) = parse_range_header(r, data.len())
            {
                let slice = &data[s..=e];
                let cr = format!("bytes {s}-{e}/{}", data.len());
                let cl = slice.len().to_string();
                write_response(
                    &mut stream,
                    "206 Partial Content",
                    &[
                        ("Content-Length", &cl),
                        ("Content-Range", &cr),
                        ("Accept-Ranges", "bytes"),
                        ("ETag", &etag),
                    ],
                    slice,
                )
                .await;
                return;
            }
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {cl_full}\r\nAccept-Ranges: bytes\r\nETag: {etag}\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(head.as_bytes()).await;
            for chunk in data.chunks(10_000) {
                if stream.write_all(chunk).await.is_err() {
                    break;
                }
                let _ = stream.flush().await;
                tokio::time::sleep(Duration::from_millis(35)).await;
            }
            let _ = stream.shutdown().await;
        })
    }))
    .await;

    // Second server: supports no ETag, serves data_v1
    let srv2_no_etag = MockServer::start(Arc::new({
        let data = data_v1.clone();
        move |req, mut stream| {
            let data = data.clone();
            Box::pin(async move {
                if let Some(r) = req.headers.get("range")
                    && let Some((s, e)) = parse_range_header(r, data.len())
                {
                    let slice = &data[s..=e];
                    let cr = format!("bytes {s}-{e}/{}", data.len());
                    let cl = slice.len().to_string();
                    write_response(
                        &mut stream,
                        "206 Partial Content",
                        &[("Content-Length", &cl), ("Content-Range", &cr)],
                        slice,
                    )
                    .await;
                    return;
                }
                let cl = data.len().to_string();
                write_response(&mut stream, "200 OK", &[("Content-Length", &cl)], &data).await;
            })
        }
    }))
    .await;

    let dl = BuiltinDownloader::new(base_config(dir.path())).unwrap();
    let t1 = dl
        .submit(job_req(
            "res-job",
            vec![file_req("f", srv1.url("/file?sig=old"), "res.bin")],
        ))
        .await
        .unwrap();
    loop {
        let s = t1.snapshot();
        if s.files[0].completed_bytes >= 10_000 {
            break;
        }
        t1.changed(s.revision).await.unwrap();
    }
    t1.cancel(PartialFiles::Keep).await.unwrap();
    dl.forget(&JobId("res-job".into())).await.unwrap();

    // Plan shows Resume even with updated signature URL
    let req_signed = job_req(
        "res-job",
        vec![file_req("f", srv1.url("/file?sig=new"), "res.bin")],
    );
    let plan = dl.plan(&req_signed).await.unwrap();
    assert_eq!(plan.files[0].action, download_api::PlannedAction::Resume);

    // Switching to another source without ETag/SHA-256 must NOT reuse under RequireIfPresent
    let mut req_cross_fail = job_req(
        "res-job",
        vec![file_req("f", srv2_no_etag.url("/file"), "res.bin")],
    );
    req_cross_fail.files[0].resume = ResumePolicy::RequireIfPresent;
    let s_cross = dl
        .submit(req_cross_fail)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_cross.state, TaskState::Failed);
    match &s_cross.files[0].state {
        FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::StaleCheckpoint),
        other => panic!("unexpected: {other:?}"),
    }
    dl.forget(&JobId("res-job".into())).await.unwrap();

    // Resubmit on same source (new signature URL) with matching ETag resumes cleanly!
    let t2 = dl.submit(req_signed).await.unwrap();
    let s2 = t2.wait().await.unwrap();
    assert_eq!(s2.state, TaskState::Succeeded);
    assert!(s2.files[0].received_bytes < data_v1.len() as u64);
    assert_eq!(fs::read(dir.path().join("res.bin")).unwrap(), data_v1);
    dl.forget(&JobId("res-job".into())).await.unwrap();

    // Now test resource version change during resume (ETag changes from v1 -> v2)
    fs::remove_file(dir.path().join("res.bin")).unwrap();
    let t3 = dl
        .submit(job_req(
            "chg-job",
            vec![file_req("f", srv1.url("/file"), "chg.bin")],
        ))
        .await
        .unwrap();
    loop {
        let s = t3.snapshot();
        if s.files[0].completed_bytes >= 10_000 {
            break;
        }
        t3.changed(s.revision).await.unwrap();
    }
    t3.cancel(PartialFiles::Keep).await.unwrap();
    dl.forget(&JobId("chg-job".into())).await.unwrap();

    *etag_state.lock().unwrap() = (data_v2.clone(), "\"v2\"".to_owned());

    // RequireIfPresent rejects stale checkpoint
    let mut req_req = job_req("chg-job", vec![file_req("f", srv1.url("/file"), "chg.bin")]);
    req_req.files[0].resume = ResumePolicy::RequireIfPresent;
    let s_req = dl.submit(req_req).await.unwrap().wait().await.unwrap();
    assert_eq!(s_req.state, TaskState::Failed);
    match &s_req.files[0].state {
        FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::StaleCheckpoint),
        other => panic!("unexpected: {other:?}"),
    }
    dl.forget(&JobId("chg-job".into())).await.unwrap();

    // IfPossible safely discards old bytes and downloads v2 cleanly (no mixed content)
    let mut f_v2 = file_req("f", srv1.url("/file"), "chg.bin");
    f_v2.checksum = Some(sha256(&data_v2));
    let s_v2 = dl
        .submit(job_req("chg-job", vec![f_v2]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_v2.state, TaskState::Succeeded);
    assert_eq!(fs::read(dir.path().join("chg.bin")).unwrap(), data_v2);
}

#[tokio::test]
async fn write_failures_existing_files_and_cross_task_conflicts() {
    let dir = TempDir::new("fs");
    let srv = MockServer::start(static_range_handler(b"new-payload".to_vec(), "\"e1\"")).await;

    // Existing file: Fail, SkipIfVerified (match & mismatch), Replace
    let dl = BuiltinDownloader::new(base_config(dir.path())).unwrap();
    fs::write(dir.path().join("existing.bin"), b"old-data").unwrap();

    let mut f_fail = file_req("f", srv.url("/a"), "existing.bin");
    f_fail.existing = ExistingFile::Fail;
    let s_fail = dl
        .submit(job_req("ef-fail", vec![f_fail]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_fail.state, TaskState::Failed);
    match &s_fail.files[0].state {
        FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::PathConflict),
        other => panic!("unexpected: {other:?}"),
    }
    assert_eq!(
        fs::read(dir.path().join("existing.bin")).unwrap(),
        b"old-data"
    );

    let mut f_skip_bad = file_req("f", srv.url("/a"), "existing.bin");
    f_skip_bad.existing = ExistingFile::SkipIfVerified;
    f_skip_bad.checksum = Some(sha256(b"new-payload"));
    let s_skip_bad = dl
        .submit(job_req("ef-skip-bad", vec![f_skip_bad]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_skip_bad.state, TaskState::Failed);
    match &s_skip_bad.files[0].state {
        FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::PathConflict),
        other => panic!("unexpected: {other:?}"),
    }

    let mut f_skip_ok = file_req("f", srv.url("/a"), "existing.bin");
    f_skip_ok.existing = ExistingFile::SkipIfVerified;
    f_skip_ok.checksum = Some(sha256(b"old-data"));
    let s_skip_ok = dl
        .submit(job_req("ef-skip-ok", vec![f_skip_ok]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_skip_ok.state, TaskState::Succeeded);
    assert!(matches!(
        s_skip_ok.files[0].state,
        FileState::SkippedVerified
    ));
    assert_eq!(s_skip_ok.files[0].completed_bytes, 8);
    assert_eq!(s_skip_ok.files[0].received_bytes, 0);

    // Replace fails on checksum mismatch -> original file untouched
    let mut f_rep_fail = file_req("f", srv.url("/a"), "existing.bin");
    f_rep_fail.existing = ExistingFile::Replace;
    f_rep_fail.checksum = Some(sha256(b"wrong"));
    let s_rep_fail = dl
        .submit(job_req("ef-rep-fail", vec![f_rep_fail]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_rep_fail.state, TaskState::Failed);
    assert_eq!(
        fs::read(dir.path().join("existing.bin")).unwrap(),
        b"old-data"
    );

    // InsufficientSpace via reserve_bytes = u64::MAX
    let mut cfg_space = base_config(dir.path());
    cfg_space.limits.reserve_bytes = u64::MAX;
    let dl_space = BuiltinDownloader::new(cfg_space).unwrap();
    let s_space = dl_space
        .submit(job_req(
            "space",
            vec![file_req("f", srv.url("/a"), "sp.bin")],
        ))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_space.state, TaskState::Failed);
    match &s_space.files[0].state {
        FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::InsufficientSpace),
        other => panic!("unexpected: {other:?}"),
    }

    // Two active tasks competing for same destination (case alias)
    let slow_srv = MockServer::start(Arc::new(|_req, mut stream| {
        Box::pin(async move {
            let head = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
            let _ = stream.write_all(head.as_bytes()).await;
            tokio::time::sleep(Duration::from_millis(120)).await;
            let _ = stream.write_all(b"hello").await;
            let _ = stream.shutdown().await;
        })
    }))
    .await;
    let t1 = dl
        .submit(job_req(
            "c1",
            vec![file_req("f", slow_srv.url("/a"), "Compete.bin")],
        ))
        .await
        .unwrap();
    let err2 = dl
        .submit(job_req(
            "c2",
            vec![file_req("f", slow_srv.url("/a"), "compete.bin")],
        ))
        .await
        .err()
        .unwrap();
    assert_eq!(err2.kind, ErrorKind::PathConflict);
    assert_eq!(t1.wait().await.unwrap().state, TaskState::Succeeded);

    // Once active task finishes, another task can target the same path
    let t3 = dl
        .submit(job_req(
            "c3",
            vec![file_req("f", slow_srv.url("/a"), "compete.bin")],
        ))
        .await
        .unwrap();
    assert_eq!(t3.wait().await.unwrap().state, TaskState::Succeeded);
}

#[tokio::test]
async fn security_redirects_header_stripping_redaction_and_links() {
    let dir = TempDir::new("sec");
    let srv_other = MockServer::start(Arc::new(|_req, mut stream| {
        Box::pin(async move {
            write_response(&mut stream, "200 OK", &[("Content-Length", "5")], b"other").await;
        })
    }))
    .await;
    let other_url = srv_other.url("/target?token=secret2");

    let srv_main = MockServer::start(Arc::new(move |req, mut stream| {
        let other_url = other_url.clone();
        Box::pin(async move {
            match req.target.as_str() {
                "/redir-cross?token=secret1" => {
                    write_response(
                        &mut stream,
                        "302 Found",
                        &[("Location", &other_url), ("Content-Length", "0")],
                        &[],
                    )
                    .await;
                }
                "/redir-loop" => {
                    write_response(
                        &mut stream,
                        "302 Found",
                        &[("Location", "/redir-loop"), ("Content-Length", "0")],
                        &[],
                    )
                    .await;
                }
                "/secret-fail?token=my_secret_value" => {
                    write_response(
                        &mut stream,
                        "404 Not Found",
                        &[("Content-Length", "0")],
                        &[],
                    )
                    .await;
                }
                _ => {
                    write_response(
                        &mut stream,
                        "404 Not Found",
                        &[("Content-Length", "0")],
                        &[],
                    )
                    .await;
                }
            }
        })
    }))
    .await;

    let dl = BuiltinDownloader::new(base_config(dir.path())).unwrap();

    // Cross-origin redirect strips Authorization and custom headers
    let mut f_cross = file_req(
        "cross",
        srv_main.url("/redir-cross?token=secret1"),
        "cross.bin",
    );
    f_cross.sources[0].headers = vec![
        ("Authorization".into(), "Bearer supersecret".into()),
        ("X-Custom-Auth".into(), "topsecret".into()),
    ];
    let s_cross = dl
        .submit(job_req("sec-cross", vec![f_cross]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_cross.state, TaskState::Succeeded);
    let other_reqs = srv_other.captured();
    assert_eq!(other_reqs.len(), 1);
    assert!(!other_reqs[0].headers.contains_key("authorization"));
    assert!(!other_reqs[0].headers.contains_key("x-custom-auth"));

    // Redirect limit exceeded
    let s_loop = dl
        .submit(job_req(
            "sec-loop",
            vec![file_req("loop", srv_main.url("/redir-loop"), "loop.bin")],
        ))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_loop.state, TaskState::Failed);
    match &s_loop.files[0].state {
        FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::Redirect),
        other => panic!("unexpected: {other:?}"),
    }

    // max_redirects == 0 rejects even a single redirect
    let mut cfg0 = base_config(dir.path());
    cfg0.network.max_redirects = 0;
    let dl0 = BuiltinDownloader::new(cfg0).unwrap();
    let s_r0 = dl0
        .submit(job_req(
            "sec-r0",
            vec![file_req("r0", srv_main.url("/redir-loop"), "r0.bin")],
        ))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_r0.state, TaskState::Failed);
    match &s_r0.files[0].state {
        FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::Redirect),
        other => panic!("unexpected: {other:?}"),
    }

    // Error message never contains secret query tokens
    let s_sec = dl
        .submit(job_req(
            "sec-err",
            vec![file_req(
                "s",
                srv_main.url("/secret-fail?token=my_secret_value"),
                "s.bin",
            )],
        ))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    match &s_sec.files[0].state {
        FileState::Failed(e) => {
            assert!(!e.message.contains("my_secret_value"));
            assert!(!e.message.contains("token="));
        }
        other => panic!("unexpected: {other:?}"),
    }

    // Symlink / junction escape blocked
    let outside = TempDir::new("outside");
    let link_path = dir.path().join("escape");
    #[cfg(windows)]
    let link_created = std::process::Command::new("cmd")
        .args(["/C", "mklink", "/J"])
        .arg(&link_path)
        .arg(outside.path())
        .output()
        .is_ok_and(|o| o.status.success());
    #[cfg(unix)]
    let link_created = std::os::unix::fs::symlink(outside.path(), &link_path).is_ok();

    if link_created {
        let s_link = dl
            .submit(job_req(
                "sec-link",
                vec![file_req("l", srv_other.url("/x"), "escape/pwn.txt")],
            ))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(s_link.state, TaskState::Failed);
        match &s_link.files[0].state {
            FileState::Failed(e) => assert_eq!(e.kind, ErrorKind::UnsafePath),
            other => panic!("unexpected: {other:?}"),
        }
        assert!(!outside.path().join("pwn.txt").exists());
    }
}

#[tokio::test]
async fn shared_scheduler_and_multi_observer_consistency() {
    let dir = TempDir::new("sched");
    let srv = MockServer::start(static_range_handler(b"scheduled-data".to_vec(), "\"sc\"")).await;

    let scheduler = Scheduler::new(SchedulerLimits {
        concurrent_files: NonZeroUsize::new(1).unwrap(),
        concurrent_requests: NonZeroUsize::new(2).unwrap(),
        requests_per_host: NonZeroUsize::new(1).unwrap(),
        requests_per_file: NonZeroUsize::new(1).unwrap(),
        bytes_per_second: None,
    });
    let provider = BuiltinDownloadProvider::with_scheduler(scheduler.clone());
    let dl = provider.create(base_config(dir.path())).unwrap();

    // External caller holds the only file permit
    let ext_permit = scheduler.acquire_file().await;
    assert_eq!(scheduler.stats().active_files, 1);

    let task = dl
        .submit(job_req(
            "sched-job",
            vec![file_req("f", srv.url("/x"), "s.bin")],
        ))
        .await
        .unwrap();

    // Give coordinator a moment to spawn file task and queue on scheduler
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(scheduler.stats().queued_files, 1);
    assert_eq!(task.snapshot().state, TaskState::Queued);

    // Multiple observers waiting concurrently
    let t_a = task.clone();
    let t_b = task.clone();
    let obs_a = tokio::spawn(async move { t_a.wait().await.unwrap() });
    let obs_b = tokio::spawn(async move {
        let mut rev = 0;
        loop {
            let s = t_b.changed(rev).await.unwrap();
            assert!(s.revision > rev || s.state == TaskState::Succeeded);
            rev = s.revision;
            if s.state == TaskState::Succeeded {
                return s;
            }
        }
    });

    drop(ext_permit);
    let (sa, sb): (TaskSnapshot, TaskSnapshot) =
        tokio::join!(async { obs_a.await.unwrap() }, async {
            obs_b.await.unwrap()
        });
    assert_eq!(sa.state, TaskState::Succeeded);
    assert_eq!(sb.state, TaskState::Succeeded);
    assert_eq!(sa.revision, sb.revision);

    // Late observer calling changed(0) after terminal returns immediately
    let late = task.changed(0).await.unwrap();
    assert_eq!(late.state, TaskState::Succeeded);
}

#[test]
fn runtime_independent_custom_executor_works() {
    let dir = TempDir::new("custom-exec");
    // Spin up mock server on a dedicated background Tokio runtime
    let rt = tokio::runtime::Runtime::new().unwrap();
    let srv = rt.block_on(MockServer::start(static_range_handler(
        b"executor-independent".to_vec(),
        "\"ei\"",
    )));
    let dl = BuiltinDownloader::new(base_config(dir.path())).unwrap();
    let req = job_req("ei", vec![file_req("f", srv.url("/ei"), "ei.bin")]);

    let plan = minimal_block_on(dl.plan(&req)).unwrap();
    assert_eq!(plan.files[0].total_bytes, Some(20));

    let task = minimal_block_on(dl.submit(req)).unwrap();
    let snap = minimal_block_on(task.wait()).unwrap();
    assert_eq!(snap.state, TaskState::Succeeded);
    assert_eq!(
        fs::read(dir.path().join("ei.bin")).unwrap(),
        b"executor-independent"
    );
}

#[tokio::test]
async fn unverified_retry_does_not_mix_updated_content() {
    let dir = TempDir::new("p0-unverified-retry");
    let attempts = Arc::new(AtomicUsize::new(0));
    let att1 = attempts.clone();

    // Case 1: 服务端返回 AAAAAAAA，发到第 4 字节断流，随后更新为 BBBBBBBB（无 ETag/Last-Modified/摘要）
    let srv_no_ver = MockServer::start(Arc::new(move |req, mut stream| {
        let attempts = att1.clone();
        Box::pin(async move {
            let n = attempts.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                let head = "HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(b"AAAA").await;
                let _ = stream.shutdown().await;
            } else {
                let updated = b"BBBBBBBB";
                if let Some(r) = req.headers.get("range")
                    && let Some((s, e)) = parse_range_header(r, updated.len())
                {
                    let slice = &updated[s..=e];
                    let cr = format!("bytes {s}-{e}/{}", updated.len());
                    let cl = slice.len().to_string();
                    write_response(
                        &mut stream,
                        "206 Partial Content",
                        &[("Content-Length", &cl), ("Content-Range", &cr)],
                        slice,
                    )
                    .await;
                    return;
                }
                write_response(&mut stream, "200 OK", &[("Content-Length", "8")], updated).await;
            }
        })
    }))
    .await;

    let dl = BuiltinDownloader::new(base_config(dir.path())).unwrap();
    let snap = dl
        .submit(job_req(
            "no-ver",
            vec![file_req("f", srv_no_ver.url("/file"), "out.bin")],
        ))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(snap.state, TaskState::Succeeded);
    assert_eq!(fs::read(dir.path().join("out.bin")).unwrap(), b"BBBBBBBB");
    let captured = srv_no_ver.captured();
    assert_eq!(captured.len(), 2);
    assert!(
        !captured[1].headers.contains_key("range"),
        "without version validator or checksum, retry must not send Range"
    );

    // Case 2: 带 ETag 断流后，服务端忽略 If-Range 且返回不带 ETag 的 206，禁止拼接旧数据
    let att2 = Arc::new(AtomicUsize::new(0));
    let att2_clone = att2.clone();
    let srv_buggy_206 = MockServer::start(Arc::new(move |req, mut stream| {
        let attempts = att2_clone.clone();
        Box::pin(async move {
            let n = attempts.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                let head = "HTTP/1.1 200 OK\r\nContent-Length: 8\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(b"AAAA").await;
                let _ = stream.shutdown().await;
            } else if req.headers.contains_key("range") {
                write_response(
                    &mut stream,
                    "206 Partial Content",
                    &[("Content-Length", "4"), ("Content-Range", "bytes 4-7/8")],
                    b"BBBB",
                )
                .await;
            } else {
                write_response(
                    &mut stream,
                    "200 OK",
                    &[("Content-Length", "8"), ("ETag", "\"v2\"")],
                    b"BBBBBBBB",
                )
                .await;
            }
        })
    }))
    .await;

    let snap2 = dl
        .submit(job_req(
            "buggy-206",
            vec![file_req("f", srv_buggy_206.url("/file"), "out2.bin")],
        ))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(snap2.state, TaskState::Succeeded);
    assert_eq!(fs::read(dir.path().join("out2.bin")).unwrap(), b"BBBBBBBB");
}

#[tokio::test]
async fn complete_checkpoint_validation_is_fail_closed() {
    let dir = TempDir::new("p0-complete-checkpoint");
    let dest_path = dir.path().join("complete.bin");
    let dest_for_srv = dest_path.clone();

    #[derive(Clone, Copy)]
    enum HeadMode {
        CreateConflictAndServeV1,
        Status(u16),
        Timeout,
        MissingEtag,
        ValidV1,
    }
    let mode = Arc::new(Mutex::new(HeadMode::CreateConflictAndServeV1));
    let mode_srv = mode.clone();
    let get_count = Arc::new(AtomicUsize::new(0));
    let get_srv = get_count.clone();

    let srv = MockServer::start(Arc::new(move |req, mut stream| {
        let mode = *mode_srv.lock().unwrap();
        let dest_for_srv = dest_for_srv.clone();
        let get_srv = get_srv.clone();
        Box::pin(async move {
            if req.method == "HEAD" {
                match mode {
                    HeadMode::CreateConflictAndServeV1 | HeadMode::ValidV1 => {
                        write_response(
                            &mut stream,
                            "200 OK",
                            &[("Content-Length", "8"), ("ETag", "\"v1\"")],
                            &[],
                        )
                        .await;
                    }
                    HeadMode::MissingEtag => {
                        write_response(&mut stream, "200 OK", &[("Content-Length", "8")], &[])
                            .await;
                    }
                    HeadMode::Status(503) => {
                        write_response(
                            &mut stream,
                            "503 Service Unavailable",
                            &[("Content-Length", "0")],
                            &[],
                        )
                        .await;
                    }
                    HeadMode::Status(404) => {
                        write_response(
                            &mut stream,
                            "404 Not Found",
                            &[("Content-Length", "0")],
                            &[],
                        )
                        .await;
                    }
                    HeadMode::Status(405) => {
                        write_response(
                            &mut stream,
                            "405 Method Not Allowed",
                            &[("Content-Length", "0")],
                            &[],
                        )
                        .await;
                    }
                    HeadMode::Status(code) => {
                        let status = format!("{code} Error");
                        write_response(&mut stream, &status, &[("Content-Length", "0")], &[]).await;
                    }
                    HeadMode::Timeout => {
                        tokio::time::sleep(Duration::from_secs(3)).await;
                    }
                }
                return;
            }
            get_srv.fetch_add(1, Ordering::SeqCst);
            if matches!(mode, HeadMode::CreateConflictAndServeV1) {
                // 在发布前制造目标文件冲突，使完整暂存文件与断点被安全保留
                fs::write(&dest_for_srv, b"conflict").unwrap();
                write_response(
                    &mut stream,
                    "200 OK",
                    &[("Content-Length", "8"), ("ETag", "\"v1\"")],
                    b"AAAAAAAA",
                )
                .await;
            } else {
                write_response(
                    &mut stream,
                    "200 OK",
                    &[("Content-Length", "8"), ("ETag", "\"v2\"")],
                    b"BBBBBBBB",
                )
                .await;
            }
        })
    }))
    .await;

    let mut cfg = base_config(dir.path());
    cfg.network.stall_threshold = Duration::from_millis(60);
    cfg.network.idle_timeout = Duration::from_millis(200);
    cfg.retry.max_retries = 1;
    let dl = BuiltinDownloader::new(cfg).unwrap();

    let mut seed_f = file_req("f", srv.url("/item"), "complete.bin");
    seed_f.existing = ExistingFile::Fail;
    let seed_snap = dl
        .submit(job_req("cp-job", vec![seed_f]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(seed_snap.state, TaskState::Failed);
    dl.forget(&JobId("cp-job".into())).await.unwrap();
    fs::remove_file(&dest_path).unwrap();

    let run_require = |m: HeadMode| {
        let dl = dl.clone();
        let mode = mode.clone();
        let url = srv.url("/item");
        async move {
            *mode.lock().unwrap() = m;
            let mut f = file_req("f", url, "complete.bin");
            f.resume = ResumePolicy::RequireIfPresent;
            let snap = dl
                .submit(job_req("cp-job", vec![f]))
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            dl.forget(&JobId("cp-job".into())).await.unwrap();
            snap
        }
    };

    // HEAD 503 -> 失败，绝不发布
    let s503 = run_require(HeadMode::Status(503)).await;
    assert_eq!(s503.state, TaskState::Failed);
    assert!(matches!(
        s503.files[0].state,
        FileState::Failed(ref e) if e.kind == ErrorKind::HttpStatus(503)
    ));
    assert!(!dest_path.exists());

    // HEAD 超时 -> 失败，绝不发布
    let stimeout = run_require(HeadMode::Timeout).await;
    assert_eq!(stimeout.state, TaskState::Failed);
    assert!(matches!(
        stimeout.files[0].state,
        FileState::Failed(ref e) if e.kind == ErrorKind::Timeout(TimeoutKind::Idle)
    ));
    assert!(!dest_path.exists());

    // HEAD 404 -> 失败，绝不发布
    let s404 = run_require(HeadMode::Status(404)).await;
    assert_eq!(s404.state, TaskState::Failed);
    assert!(matches!(
        s404.files[0].state,
        FileState::Failed(ref e) if e.kind == ErrorKind::HttpStatus(404)
    ));
    assert!(!dest_path.exists());

    // HEAD 405 -> RequireIfPresent 返回 StaleCheckpoint，绝不发布
    let s405 = run_require(HeadMode::Status(405)).await;
    assert_eq!(s405.state, TaskState::Failed);
    assert!(matches!(
        s405.files[0].state,
        FileState::Failed(ref e) if e.kind == ErrorKind::StaleCheckpoint
    ));
    assert!(!dest_path.exists());

    // HEAD 200 缺少 ETag -> RequireIfPresent 返回 StaleCheckpoint，绝不发布
    let sno_etag = run_require(HeadMode::MissingEtag).await;
    assert_eq!(sno_etag.state, TaskState::Failed);
    assert!(matches!(
        sno_etag.files[0].state,
        FileState::Failed(ref e) if e.kind == ErrorKind::StaleCheckpoint
    ));
    assert!(!dest_path.exists());

    // HEAD 200 带匹配 ETag 与长度 -> 无需 GET 直接安全发布
    let gets_before = get_count.load(Ordering::SeqCst);
    let sok = run_require(HeadMode::ValidV1).await;
    assert_eq!(sok.state, TaskState::Succeeded);
    assert_eq!(get_count.load(Ordering::SeqCst), gets_before);
    assert_eq!(fs::read(&dest_path).unwrap(), b"AAAAAAAA");

    // 验证 IfPossible 在 HEAD 405 时不直接发布旧断点，而是丢弃旧断点重新 GET 最新内容
    fs::remove_file(&dest_path).unwrap();
    *mode.lock().unwrap() = HeadMode::CreateConflictAndServeV1;
    let mut seed2 = file_req("f", srv.url("/item"), "complete.bin");
    seed2.existing = ExistingFile::Fail;
    let _ = dl
        .submit(job_req("cp-job-2", vec![seed2]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    dl.forget(&JobId("cp-job-2".into())).await.unwrap();
    fs::remove_file(&dest_path).unwrap();

    *mode.lock().unwrap() = HeadMode::Status(405);
    let mut f_if = file_req("f", srv.url("/item"), "complete.bin");
    f_if.resume = ResumePolicy::IfPossible;
    let s_if = dl
        .submit(job_req("cp-job-2", vec![f_if]))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(s_if.state, TaskState::Succeeded);
    assert_eq!(fs::read(&dest_path).unwrap(), b"BBBBBBBB");
}
