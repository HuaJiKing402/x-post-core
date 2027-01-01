//! 下载队列。
//!
//! 设计要点：
//! - **文件级全局有界并发**：默认 8 个 worker 共享一个通道，每个 worker 一次处理一个媒体文件
//!   （并发度可由 `XPM_DOWNLOAD_CONCURRENCY` 覆盖）。任务按「展开 → 逐文件下载 → 聚合收尾」
//!   三段推进，同一帖的多个媒体可以并行，收尾时统一判定 gone、写 Markdown 和总览。
//! - **单文件失败不连坐**：一条帖子里有图片 403，剩下的照常下载，帖子状态记为 `partial`。
//! - **重试 + 续传**：网络错误 / 429 / 5xx / 403 按服务端提示或指数退避重试；半截的 `.part`
//!   带 `If-Range` 与 Range 接着下，并校验内容总量一致。
//! - **完整性校验**：下载字节数必须等于 Content-Length / Content-Range 总量，否则不算完成。
//! - **即时取消**：每个任务持有独立的 watch 取消通道，worker 在请求、收块、退避时都会响应取消。
//! - **不阻塞 tokio 线程**：索引保存、目录清单、Markdown 生成与原子写盘都在 spawn_blocking 中执行。
//! - **Markdown 在下载之后生成**：旧实现在下载前就生成了，文件大小全是 0.0 MB。

use crate::model::Media;
use crate::store::Store;
use crate::util;
use reqwest::header::HeaderMap;
use reqwest::StatusCode;
use serde::Serialize;
use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, oneshot, watch, Notify, RwLock};

/// 同时下载多少个媒体文件（跨帖子共享）。可由 `XPM_DOWNLOAD_CONCURRENCY` 覆盖。
pub const DEFAULT_WORKERS: usize = 8;
const MAX_WORKERS: usize = 32;
/// 单个文件最多尝试次数
const MAX_ATTEMPTS: u32 = 3;
/// 失败原因最长保留多少字符（界面提示用）
const MAX_ERROR_LEN: usize = 400;
/// 任务表里最多保留多少条已完成（DONE）记录
const KEEP_DONE: usize = 64;
/// 任务表里最多保留多少条非 DONE 终态（error / partial / cancelled）记录
const KEEP_TERMINAL: usize = 200;
/// 重试退避基数（毫秒）
const DEFAULT_BACKOFF_MS: u64 = 600;
/// 合并多个帖子的 gone 写盘时的等待窗口
const GONE_FLUSH_WINDOW: Duration = Duration::from_millis(60);

pub const QUEUED: &str = "queued";
pub const RUNNING: &str = "running";
pub const DONE: &str = "done";
/// 部分媒体成功
pub const PARTIAL: &str = "partial";
pub const ERROR: &str = "error";
pub const CANCELLED: &str = "cancelled";

#[derive(Clone, Serialize, Debug, Default, PartialEq)]
pub struct Job {
    pub post_id: String,
    pub status: String,
    pub total: usize,
    pub done: usize,
    pub bytes: u64,
    pub error: String,
    /// 最近采样的下载速率（字节/秒），0 表示暂无数据
    pub speed_bps: u64,
    /// 当前正在下载的媒体序号（1 起），0 表示无
    pub current_file: usize,
    /// 已发生的重试次数
    pub retries: u32,
}

/// 一条帖子内部的文件级同步状态（不进序列化任务表）。
struct Run {
    /// 一旦取消就置 true；worker 通过 watch 立即感知
    cancel: watch::Sender<bool>,
    /// 尚未结束的媒体文件任务数；归零后 Finalize 才写 md / 结算
    remaining: AtomicUsize,
    finished: Notify,
    /// 是否有媒体 404 / 410
    gone: AtomicBool,
    errors: Mutex<Vec<String>>,
}

#[derive(Default)]
struct Jobs {
    map: HashMap<String, Job>,
    /// 按完成先后排列的 DONE 任务 id
    done: VecDeque<String>,
    /// 按完成先后排列的非 DONE 终态任务 id
    terminal: VecDeque<String>,
    /// 每条帖子的运行时句柄
    runs: HashMap<String, Arc<Run>>,
}

struct GoneReq {
    updates: Vec<(String, bool)>,
    ack: Option<oneshot::Sender<()>>,
}

/// 队列分发单位。Expand 拆出若干 File 与一个 Finalize，使文件级并发不与 store 读取耦合。
enum TaskItem {
    Expand(String),
    File { id: String, idx: usize },
    Finalize(String),
}

pub struct Queue {
    jobs: Mutex<Jobs>,
    tx: mpsc::UnboundedSender<TaskItem>,
    gone_tx: mpsc::UnboundedSender<GoneReq>,
    backoff_ms: AtomicU64,
    /// 重建 index.md 的串行锁
    index_lock: tokio::sync::Mutex<()>,
}

enum Fail {
    /// 等一下再试可能就好；`wait` 为服务端提示的等待时长
    Transient { msg: String, wait: Option<Duration> },
    /// 链接失效、磁盘写不进去之类，重试没有意义
    Permanent(String),
    /// 404 / 410：媒体已下架，把整条帖子标成「已失效」
    Gone(String),
    /// 用户取消了
    Cancelled,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn is_live(status: &str) -> bool {
    status == QUEUED || status == RUNNING
}

fn err_text(errors: &[String]) -> String {
    errors.join("；").chars().take(MAX_ERROR_LEN).collect()
}

/// 把同步重 IO 移出 tokio worker 线程，避免保存大索引时卡住整个运行时。
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(f)
        .await
        .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()))
}

/// 等待任务被取消；watch 保存最新值，因此不存在通知竞态。
async fn wait_cancel(cancel: &mut watch::Receiver<bool>) {
    while !*cancel.borrow() {
        if cancel.changed().await.is_err() {
            return;
        }
    }
}

/// 等待所有文件任务结束；先注册通知再检查计数，避免丢失唤醒。
async fn wait_remaining(run: &Run) {
    loop {
        let notified = run.finished.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if run.remaining.load(Ordering::Acquire) == 0 {
            return;
        }
        notified.await;
    }
}

impl Queue {
    /// 启动常驻 worker。空闲时它们只是等在通道上。
    pub fn spawn(store: Arc<RwLock<Store>>, client: reqwest::Client) -> Arc<Queue> {
        let workers = std::env::var("XPM_DOWNLOAD_CONCURRENCY")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(DEFAULT_WORKERS)
            .clamp(1, MAX_WORKERS);
        Self::spawn_with_workers(store, client, workers)
    }

    pub fn spawn_with_workers(
        store: Arc<RwLock<Store>>,
        client: reqwest::Client,
        workers: usize,
    ) -> Arc<Queue> {
        let (tx, rx) = mpsc::unbounded_channel::<TaskItem>();
        let (gone_tx, gone_rx) = mpsc::unbounded_channel::<GoneReq>();
        let rx = Arc::new(tokio::sync::Mutex::new(rx));
        let queue = Arc::new(Queue {
            jobs: Mutex::new(Jobs::default()),
            tx,
            gone_tx,
            backoff_ms: AtomicU64::new(DEFAULT_BACKOFF_MS),
            index_lock: tokio::sync::Mutex::new(()),
        });

        for _ in 0..workers.clamp(1, MAX_WORKERS) {
            let queue = queue.clone();
            let store = store.clone();
            let client = client.clone();
            let rx = rx.clone();
            tokio::spawn(async move {
                loop {
                    let item = rx.lock().await.recv().await;
                    match item {
                        Some(TaskItem::Expand(id)) => queue.expand(&store, &id).await,
                        Some(TaskItem::File { id, idx }) => {
                            queue.run_file(&store, &client, &id, idx).await
                        }
                        Some(TaskItem::Finalize(id)) => queue.finalize(&store, &id).await,
                        None => break,
                    }
                }
            });
        }
        tokio::spawn(gone_writer(store, gone_rx));
        queue
    }

    #[cfg(test)]
    pub(crate) fn set_backoff_ms(&self, ms: u64) {
        self.backoff_ms.store(ms, Ordering::Relaxed);
    }

    /// 等待所有 pending 的 gone 状态写入 posts.json（退出前或测试中用）。
    pub async fn flush(&self) {
        let (tx, rx) = oneshot::channel();
        if self
            .gone_tx
            .send(GoneReq {
                updates: vec![],
                ack: Some(tx),
            })
            .is_ok()
        {
            let _ = rx.await;
        }
    }

    fn set(&self, job: Job) {
        lock(&self.jobs).map.insert(job.post_id.clone(), job);
    }

    fn patch(&self, id: &str, f: impl FnOnce(&mut Job)) {
        let mut jobs = lock(&self.jobs);
        if let Some(j) = jobs.map.get_mut(id) {
            f(j);
        }
    }

    fn run_of(&self, id: &str) -> Option<Arc<Run>> {
        lock(&self.jobs).runs.get(id).cloned()
    }

    fn push_error(&self, run: &Run, msg: String) {
        lock(&run.errors).push(msg);
    }

    fn mark_running(&self, id: &str) -> bool {
        let mut jobs = lock(&self.jobs);
        match jobs.map.get_mut(id) {
            Some(j) if j.status == QUEUED => {
                j.status = RUNNING.into();
                true
            }
            Some(j) if j.status == RUNNING => true,
            _ => false,
        }
    }

    fn finish_file(&self, id: &str) {
        if let Some(run) = self.run_of(id) {
            run.remaining.fetch_sub(1, Ordering::AcqRel);
            run.finished.notify_waiters();
        }
    }

    /// 写入终态并裁剪任务表：DONE 与非 DONE 终态分别按窗口保留。
    fn settle(&self, id: &str, status: &str, error: &str) {
        let mut jobs = lock(&self.jobs);
        {
            let Some(j) = jobs.map.get_mut(id) else { return };
            j.status = status.into();
            j.error = error.into();
            j.speed_bps = 0;
            j.current_file = 0;
            j.retries = 0;
        }
        jobs.runs.remove(id);
        if status == DONE {
            jobs.terminal.retain(|x| x != id);
            jobs.done.push_back(id.to_string());
            while jobs.done.len() > KEEP_DONE {
                let Some(old) = jobs.done.pop_front() else { break };
                if jobs.map.get(&old).is_some_and(|j| j.status == DONE) {
                    jobs.map.remove(&old);
                }
            }
        } else {
            jobs.done.retain(|x| x != id);
            jobs.terminal.push_back(id.to_string());
            while jobs.terminal.len() > KEEP_TERMINAL {
                let Some(old) = jobs.terminal.pop_front() else { break };
                if jobs.map.get(&old).is_some_and(|j| !is_live(&j.status)) {
                    jobs.map.remove(&old);
                }
            }
        }
    }

    /// 查询任务状态。已完成的任务只在完成后的窗口内保留，被裁掉之后再查返回 `None`。
    pub fn status_of(&self, id: &str) -> Option<String> {
        lock(&self.jobs).map.get(id).map(|j| j.status.clone())
    }

    /// 清空所有非活跃任务记录，返回删掉的条数。
    pub fn clear_finished(&self) -> usize {
        let mut jobs = lock(&self.jobs);
        let before = jobs.map.len();
        jobs.map.retain(|_, j| is_live(&j.status));
        jobs.done.clear();
        jobs.terminal.clear();
        before - jobs.map.len()
    }

    #[cfg(test)]
    fn job_of(&self, id: &str) -> Option<Job> {
        lock(&self.jobs).map.get(id).cloned()
    }

    fn done_of(&self, id: &str) -> usize {
        lock(&self.jobs).map.get(id).map(|j| j.done).unwrap_or(0)
    }

    /// 入队。已经在排队或下载中的帖子跳过。返回实际排进去的条数。
    pub fn enqueue(&self, ids: &[String]) -> usize {
        let mut count = 0;
        for id in ids {
            if self.status_of(id).map(|s| is_live(&s)).unwrap_or(false) {
                continue;
            }
            self.set(Job {
                post_id: id.clone(),
                status: QUEUED.into(),
                ..Default::default()
            });
            if self.tx.send(TaskItem::Expand(id.clone())).is_err() {
                self.patch(id, |j| {
                    j.status = ERROR.into();
                    j.error = "下载队列不可用，请重启程序".into();
                });
                continue;
            }
            count += 1;
        }
        count
    }

    /// 取消任务：`ids` 为 None 时取消全部。排队中的立即取消；下载中的在下一个请求/数据块前停下。
    pub fn cancel(&self, ids: Option<&[String]>) -> usize {
        let mut jobs = lock(&self.jobs);
        let matched: Vec<String> = jobs
            .map
            .iter()
            .filter(|(id, j)| is_live(&j.status) && ids.map(|l| l.contains(*id)).unwrap_or(true))
            .map(|(id, _)| id.clone())
            .collect();
        for id in &matched {
            if let Some(j) = jobs.map.get_mut(id) {
                j.status = CANCELLED.into();
            }
            if let Some(run) = jobs.runs.get(id) {
                run.cancel.send_replace(true);
            }
        }
        matched.len()
    }

    /// 还没 `done` 的任务（界面要展示排队中/下载中/失败原因；已完成的不用再传）
    pub fn open_jobs(&self) -> Vec<Job> {
        lock(&self.jobs)
            .map
            .values()
            .filter(|j| j.status != DONE)
            .cloned()
            .collect()
    }

    pub fn is_busy(&self) -> bool {
        self.live_count() > 0
    }

    /// 排队中 + 下载中的任务数
    fn live_count(&self) -> usize {
        lock(&self.jobs)
            .map
            .values()
            .filter(|j| is_live(&j.status))
            .count()
    }

    /// 展开一条帖子：读取媒体数，建立 Run 并把每个媒体与收尾任务送入通道。
    async fn expand(&self, store: &Arc<RwLock<Store>>, id: &str) {
        let found = {
            let s = store.read().await;
            s.posts.iter().find(|p| p.id == id).map(|p| p.media.len())
        };
        let Some(total) = found else {
            self.settle(id, ERROR, "帖子不在库里");
            return;
        };
        {
            let mut jobs = lock(&self.jobs);
            let Some(j) = jobs.map.get_mut(id) else { return };
            if !is_live(&j.status) {
                return;
            }
            j.total = total;
            j.speed_bps = 0;
            j.current_file = 0;
            let run = Arc::new(Run {
                cancel: watch::channel(false).0,
                remaining: AtomicUsize::new(total),
                finished: Notify::new(),
                gone: AtomicBool::new(false),
                errors: Mutex::new(Vec::new()),
            });
            jobs.runs.insert(id.to_string(), run);
        }
        for idx in 0..total {
            if self.tx.send(TaskItem::File { id: id.into(), idx }).is_err() {
                break;
            }
        }
        let _ = self.tx.send(TaskItem::Finalize(id.into()));
    }

    /// 下载帖子的第 idx 个媒体文件。
    async fn run_file(
        &self,
        store: &Arc<RwLock<Store>>,
        client: &reqwest::Client,
        id: &str,
        idx: usize,
    ) {
        let Some(run) = self.run_of(id) else {
            self.finish_file(id);
            return;
        };
        let mut cancel = run.cancel.subscribe();
        if !self.mark_running(id) || *cancel.borrow() {
            self.patch(id, |j| j.current_file = 0);
            self.finish_file(id);
            return;
        }
        let task = {
            let s = store.read().await;
            s.posts
                .iter()
                .find(|p| p.id == id)
                .map(|p| (p.clone(), s.post_dir(p), s.names(p)))
        };
        let Some((post, dir, names)) = task else {
            self.push_error(&run, "帖子不在库里".into());
            self.finish_file(id);
            return;
        };
        let Some(name) = names.get(idx) else {
            self.finish_file(id);
            return;
        };
        let dst = dir.join(name);
        self.patch(id, |j| j.current_file = idx + 1);
        if let Err(e) = tokio::fs::create_dir_all(&dir).await {
            self.push_error(&run, format!("创建目录失败：{e}"));
            self.patch(id, |j| j.current_file = 0);
            self.finish_file(id);
            return;
        }

        // 直接问文件系统（不走缓存）：下载时刻必须以磁盘为准。
        if let Ok(md) = fs::metadata(&dst) {
            if md.len() > 0 {
                self.patch(id, |j| {
                    j.done += 1;
                    j.bytes += md.len();
                    j.current_file = 0;
                });
                self.finish_file(id);
                return;
            }
        }

        let media = &post.media[idx];
        let queue = self;
        let mut last = Instant::now();
        let mut last_bytes = 0u64;
        let mut speed = 0u64;
        let got = fetch_file(
            client,
            &media.best,
            &dst,
            &mut cancel,
            self.backoff_ms.load(Ordering::Relaxed),
            |n| {
                let now = Instant::now();
                let dt = now.duration_since(last).as_millis();
                if dt >= 250 {
                    let bps = last_bytes.saturating_mul(1000) / dt.max(1) as u64;
                    speed = (speed.saturating_mul(3) + bps) / 4;
                    last = now;
                    last_bytes = 0;
                }
                last_bytes += n;
                queue.patch(id, |j| {
                    j.bytes += n;
                    j.speed_bps = speed;
                });
                queue.status_of(id).as_deref() == Some(RUNNING)
            },
            |n| queue.patch(id, |j| j.bytes = j.bytes.saturating_sub(n)),
            || queue.patch(id, |j| j.retries += 1),
        )
        .await;

        match got {
            Ok(_) => {
                self.patch(id, |j| {
                    j.done += 1;
                    j.speed_bps = 0;
                    j.current_file = 0;
                });
                save_cover(client, media, &dir, id, idx, &cancel).await;
            }
            Err(Fail::Cancelled) => {}
            Err(Fail::Gone(msg)) => {
                run.gone.store(true, Ordering::Release);
                self.push_error(&run, format!("媒体 {}：{msg}（已下架）", idx + 1));
            }
            Err(Fail::Transient { msg, .. }) | Err(Fail::Permanent(msg)) => {
                self.push_error(&run, format!("媒体 {}：{msg}", idx + 1));
            }
        }
        self.patch(id, |j| j.current_file = 0);
        self.finish_file(id);
    }

    /// 收尾：等本帖所有文件结束，持久化 gone、生成 Markdown、必要时重建 index.md 并结算。
    async fn finalize(&self, store: &Arc<RwLock<Store>>, id: &str) {
        let Some(run) = self.run_of(id) else { return };
        wait_remaining(&run).await;

        let live = self
            .status_of(id)
            .as_deref()
            .is_some_and(is_live);
        let cancelled = *run.cancel.borrow() || !live;
        let failures = std::mem::take(&mut *lock(&run.errors));
        let gone = run.gone.load(Ordering::Acquire);
        let all_ok = failures.is_empty() && !cancelled;
        let gone_change = if gone || all_ok { Some(gone) } else { None };

        // 合并一批帖子的 gone 更新，避免每标一条失效就全量重写一次 posts.json；
        // 等写盘确认后再结算，保证界面读到的状态与索引一致。
        let ack = gone_change.map(|g| {
            let (tx, rx) = oneshot::channel();
            let _ = self.gone_tx.send(GoneReq {
                updates: vec![(id.to_string(), g)],
                ack: Some(tx),
            });
            rx
        });

        let post_info = {
            let s = store.read().await;
            s.posts
                .iter()
                .find(|p| p.id == id)
                .map(|p| (p.clone(), s.post_dir(p)))
        };
        let Some((post, dir)) = post_info else {
            self.settle(id, ERROR, "帖子不在库里");
            return;
        };

        // 不论成败都写 Markdown：正文里的「未下载」清单就是磁盘的真实状态。
        let s = store.clone();
        let d = dir.clone();
        let p = post.clone();
        let md = blocking(move || {
            let guard = s.blocking_read();
            guard.invalidate(&d);
            guard.md_body(&p)
        })
        .await;
        let md_path = dir.join(format!("{id}.md"));
        let mut failures = failures;
        if let Err(e) = blocking(move || util::write_atomic(&md_path, md.as_bytes())).await {
            failures.push(format!("写 Markdown 失败：{e}"));
        }
        {
            let s = store.clone();
            let d = dir.clone();
            blocking(move || s.blocking_read().invalidate(&d)).await;
        }

        if let Some(rx) = ack {
            let _ = rx.await;
        }

        // 唯一活跃任务时先重建总览再结算，调用方看到终态即可读到最新 index.md；
        // 多帖并发收尾时由最后一个收尾的任务在 settle 后补建。
        let sole_live = self.live_count() == 1;
        if sole_live {
            self.rebuild_index(store).await;
        }

        let status = if cancelled {
            CANCELLED
        } else if failures.is_empty() {
            DONE
        } else if self.done_of(id) > 0 {
            PARTIAL
        } else {
            ERROR
        };
        self.settle(id, status, &err_text(&failures));
        if !sole_live {
            self.rebuild_index(store).await;
        }
    }

    /// 只剩 0~1 个活跃任务时重建总览；持锁避免并发重复写。
    async fn rebuild_index(&self, store: &Arc<RwLock<Store>>) {
        let _guard = self.index_lock.lock().await;
        if self.live_count() <= 1 {
            let s = store.clone();
            blocking(move || s.blocking_read().write_index()).await;
        }
    }
}

/// 批量把 gone 状态落进 posts.json：一批更新只做一次全量索引写入。
async fn gone_writer(store: Arc<RwLock<Store>>, mut rx: mpsc::UnboundedReceiver<GoneReq>) {
    while let Some(first) = rx.recv().await {
        let mut batch = vec![first];
        if let Ok(Some(next)) = tokio::time::timeout(GONE_FLUSH_WINDOW, rx.recv()).await {
            batch.push(next);
            while let Ok(next) = rx.try_recv() {
                batch.push(next);
            }
        }
        let mut updates = Vec::new();
        let mut acks = Vec::new();
        for req in batch {
            updates.extend(req.updates);
            if let Some(ack) = req.ack {
                acks.push(ack);
            }
        }
        if !updates.is_empty() {
            let s = store.clone();
            let _ = blocking(move || {
                let mut guard = s.blocking_write();
                let mut changed = false;
                for (id, gone) in updates {
                    if let Some(p) = guard.posts.iter_mut().find(|p| p.id == id) {
                        if p.gone != gone {
                            p.gone = gone;
                            changed = true;
                        }
                    }
                }
                if changed {
                    if let Err(e) = guard.save() {
                        util::log(&format!("记录失效状态失败：{e}"));
                    }
                }
            })
            .await;
        }
        for ack in acks {
            let _ = ack.send(());
        }
    }
}

/// 视频顺带存一张官方封面图（卡片和播放器用它做预览）。失败不影响整体。
async fn save_cover(
    client: &reqwest::Client,
    media: &Media,
    dir: &Path,
    id: &str,
    idx: usize,
    cancel: &watch::Receiver<bool>,
) {
    if media.thumb.is_empty() {
        return;
    }
    let path = dir.join(format!("{}_{:02}_thumb.jpg", id, idx + 1));
    if fs::metadata(&path).map(|m| m.len() > 0).unwrap_or(false) {
        return;
    }
    let mut c = cancel.clone();
    let resp = tokio::select! {
        _ = wait_cancel(&mut c) => return,
        r = client
            .get(&media.thumb)
            .header("Referer", "https://x.com/")
            .timeout(Duration::from_secs(30))
            .send() => match r { Ok(r) if r.status().is_success() => r, _ => return }
    };
    let mut c = cancel.clone();
    let body = tokio::select! {
        _ = wait_cancel(&mut c) => return,
        b = resp.bytes() => match b { Ok(b) if !b.is_empty() => b, _ => return }
    };
    let _ = blocking(move || util::write_atomic(&path, &body)).await;
}

/// `Content-Range: bytes 100-999/1000` → 1000
fn range_total(value: &str) -> Option<u64> {
    value.rsplit('/').next()?.trim().parse().ok()
}

/// 用时间戳低位做一点抖动，避免几个 worker 同时重试。
fn jitter(max_ms: u64) -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64 % max_ms.max(1))
        .unwrap_or(0)
}

/// 429 优先按 Retry-After / x-rate-limit-reset 等待，夹在 2~60 秒；5xx 短等。
/// 测试把退避基数调得极小时按比例缩短，避免单测真的睡几十秒。
fn retry_wait(status: StatusCode, headers: &HeaderMap, base_ms: u64) -> Duration {
    if base_ms <= 10 {
        return Duration::from_millis(base_ms * 4);
    }
    let wait = if status == StatusCode::TOO_MANY_REQUESTS {
        headers
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .or_else(|| {
                headers
                    .get("x-rate-limit-reset")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<i64>().ok())
                    .map(|reset| (reset - chrono::Utc::now().timestamp()).max(0) as u64)
            })
            .unwrap_or(15)
            .clamp(2, 60)
    } else {
        2
    };
    Duration::from_secs(wait)
}

fn forbidden_wait(base_ms: u64) -> Duration {
    if base_ms <= 10 {
        return Duration::from_millis(base_ms * 8 + jitter(base_ms));
    }
    Duration::from_millis((base_ms * 12).min(30_000) + jitter(1_000))
}

fn exp_backoff(base_ms: u64, attempt: u32) -> Duration {
    Duration::from_millis(
        base_ms
            .saturating_mul(1u64 << (attempt - 1))
            .saturating_add(jitter(250)),
    )
}

/// 下载一个文件到 `dst`。进行中的数据写在 `<dst>.part`，完成后原子落位。
async fn fetch_file(
    client: &reqwest::Client,
    url: &str,
    dst: &Path,
    cancel: &mut watch::Receiver<bool>,
    backoff_ms: u64,
    mut progress: impl FnMut(u64) -> bool,
    mut rollback: impl FnMut(u64),
    mut on_retry: impl FnMut(),
) -> Result<u64, Fail> {
    let mut part_name = dst.file_name().unwrap_or_default().to_os_string();
    part_name.push(".part");
    let part = dst.with_file_name(part_name);

    let mut attempt: u32 = 0;
    let mut known_total: Option<u64> = None;
    let mut validator: Option<String> = None;
    loop {
        if *cancel.borrow() {
            return Err(Fail::Cancelled);
        }
        attempt += 1;
        // 上次没下完的部分：带 If-Range 让服务器从断点接着给
        let have = fs::metadata(&part).map(|m| m.len()).unwrap_or(0);
        let mut req = client.get(url).header("Referer", "https://x.com/");
        if have > 0 {
            req = req.header("Range", format!("bytes={have}-"));
            if let Some(v) = &validator {
                req = req.header("If-Range", v);
            }
        }
        let mut attempt_bytes: u64 = 0;
        let mut watch_wait = cancel.clone();
        let outcome = tokio::select! {
            _ = wait_cancel(&mut watch_wait) => Err(Fail::Cancelled),
            r = once(
                req,
                &part,
                have,
                &mut attempt_bytes,
                &mut progress,
                &mut known_total,
                &mut validator,
                cancel,
                backoff_ms,
            ) => r,
        };
        if outcome.is_err() && attempt_bytes > 0 {
            // 这次尝试作废，进度条把它的字节数退回去
            rollback(attempt_bytes);
        }
        match outcome {
            Ok(n) => return Ok(n),
            Err(e @ (Fail::Permanent(_) | Fail::Gone(_) | Fail::Cancelled)) => return Err(e),
            Err(Fail::Transient { msg, wait }) => {
                if attempt >= MAX_ATTEMPTS {
                    return Err(Fail::Transient {
                        msg: format!("{msg}（已重试 {} 次）", attempt - 1),
                        wait: None,
                    });
                }
                on_retry();
                let delay = wait.unwrap_or_else(|| exp_backoff(backoff_ms, attempt));
                let mut sleep_cancel = cancel.clone();
                tokio::select! {
                    _ = wait_cancel(&mut sleep_cancel) => return Err(Fail::Cancelled),
                    _ = tokio::time::sleep(delay) => {}
                }
            }
        }
    }
}

async fn once(
    req: reqwest::RequestBuilder,
    part: &Path,
    have: u64,
    attempt_bytes: &mut u64,
    progress: &mut impl FnMut(u64) -> bool,
    known_total: &mut Option<u64>,
    validator: &mut Option<String>,
    cancel: &watch::Receiver<bool>,
    backoff_ms: u64,
) -> Result<u64, Fail> {
    let mut send_cancel = cancel.clone();
    let mut resp = tokio::select! {
        _ = wait_cancel(&mut send_cancel) => return Err(Fail::Cancelled),
        r = req.send() => match r {
            Ok(r) => r,
            Err(e) => return Err(Fail::Transient { msg: util::describe(&e), wait: None }),
        },
    };
    let status = resp.status();
    if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
        return Err(Fail::Transient {
            msg: format!("HTTP {status}"),
            wait: Some(retry_wait(status, resp.headers(), backoff_ms)),
        });
    }
    if !status.is_success() {
        // 半截文件没有保留的价值
        let _ = fs::remove_file(part);
        *known_total = None;
        *validator = None;
        // 404 / 410 才是「这条媒体不存在了」——只有它够格标成已失效
        if status == StatusCode::NOT_FOUND || status == StatusCode::GONE {
            return Err(Fail::Gone(format!("HTTP {status}")));
        }
        // 403 是「不让你取」而不是「没有」：限流、节点被 pbs 拦、防盗链都会回 403。
        // 当成可重试的失败，帖子留在「未下载」里，用户换个时间（或换个网络）还能再下。
        if status == StatusCode::FORBIDDEN {
            return Err(Fail::Transient {
                msg: "HTTP 403（节点被拒，稍后重试）".into(),
                wait: Some(forbidden_wait(backoff_ms)),
            });
        }
        return Err(Fail::Permanent(format!("HTTP {status}")));
    }

    // 记录资源校验器，供后续续传带 If-Range
    if let Some(etag) = resp
        .headers()
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
    {
        *validator = Some(etag.to_string());
    } else if let Some(lm) = resp
        .headers()
        .get(reqwest::header::LAST_MODIFIED)
        .and_then(|v| v.to_str().ok())
    {
        *validator = Some(lm.to_string());
    }

    let partial = status == StatusCode::PARTIAL_CONTENT;
    let expected: Option<u64> = if partial {
        let header = resp
            .headers()
            .get(reqwest::header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !header.starts_with(&format!("bytes {have}-")) {
            let _ = fs::remove_file(part);
            *known_total = None;
            return Err(Fail::Transient {
                msg: "服务器返回的分段与请求不一致，从头重下".into(),
                wait: None,
            });
        }
        let total = range_total(header);
        // 服务端中途换了资源：已下载的字节不能和新内容拼接，丢弃 .part 从头来。
        if let (Some(prev), Some(now)) = (*known_total, total) {
            if prev != now {
                let _ = fs::remove_file(part);
                *known_total = None;
                return Err(Fail::Transient {
                    msg: "服务器文件已变化，从头重下".into(),
                    wait: None,
                });
            }
        }
        *known_total = total;
        total
    } else {
        let len = resp.content_length();
        *known_total = len;
        len
    };
    // 服务器不支持 Range（回了 200）就从头来，把旧的半截覆盖掉
    let append = partial && have > 0;

    let std_file = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .append(append)
        .truncate(!append)
        .open(part);
    let std_file = match std_file {
        Ok(f) => f,
        Err(e) => return Err(Fail::Permanent(format!("创建文件失败：{e}"))),
    };
    let mut file = tokio::fs::File::from_std(std_file);
    let mut written: u64 = if append { have } else { 0 };

    let mut outcome: Result<(), Fail> = Ok(());
    loop {
        let mut chunk_cancel = cancel.clone();
        let chunk = tokio::select! {
            _ = wait_cancel(&mut chunk_cancel) => {
                outcome = Err(Fail::Cancelled);
                break;
            }
            c = resp.chunk() => c,
        };
        match chunk {
            Ok(Some(chunk)) => {
                if let Err(e) = file.write_all(&chunk).await {
                    outcome = Err(Fail::Permanent(format!("写入失败：{e}")));
                    break;
                }
                let n = chunk.len() as u64;
                written += n;
                *attempt_bytes += n;
                if !progress(n) {
                    outcome = Err(Fail::Cancelled);
                    break;
                }
            }
            Ok(None) => break,
            Err(e) => {
                outcome = Err(Fail::Transient {
                    msg: format!("传输中断：{}", util::describe(&e)),
                    wait: None,
                });
                break;
            }
        }
    }
    // 句柄必须真的关掉再改名：tokio 的 File 在 drop 时是异步关闭的
    if outcome.is_ok() && file.flush().await.is_err() {
        outcome = Err(Fail::Permanent("写入失败：flush".into()));
    }
    drop(file.into_std().await);
    outcome?;

    if let Some(exp) = expected {
        if written != exp {
            if written > exp {
                let _ = fs::remove_file(part);
            }
            return Err(Fail::Transient {
                msg: format!("文件不完整（{written}/{exp} 字节）"),
                wait: None,
            });
        }
    }
    if written == 0 {
        let _ = fs::remove_file(part);
        return Err(Fail::Permanent("服务器返回了空文件".into()));
    }
    // `<id>_01.jpg.part` → `<id>_01.jpg`
    let name = part.file_name().unwrap_or_default().to_string_lossy();
    let final_path = part.with_file_name(name.strip_suffix(".part").unwrap_or(&name));
    util::rename_retry_async(&part, &final_path).await.map_err(|e| {
        Fail::Permanent(format!("保存文件失败：{e} → {}", final_path.display()))
    })?;
    Ok(written)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Post;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::path::PathBuf;

    /// 假媒体服务器：按路径给内容，支持 Range。可以指定某条路径「前 N 次返回错误码」，
    /// 或者「声明 Content-Length 但只发一半就断开」。每个请求都记进 hits 供断言。
    #[derive(Default)]
    struct Mock {
        data: Vec<(&'static str, &'static str)>,
        fail_first: Vec<(&'static str, u16, u32)>,
        cut: Vec<(&'static str, usize)>,
        /// 只对第一次请求生效的截断（配合 mutate_after 使用）
        cut_first: Vec<(&'static str, usize)>,
        /// 第 N 次之后换成另一份内容（用来测续传时服务端换了资源）
        mutate_after: Vec<(&'static str, &'static str, u32)>,
        /// 命中这些前缀时只接受连接、不回响应（用来测卡住时的取消）
        hang: Vec<&'static str>,
        /// 等到累计收到这么多个请求才回响应（用来测文件级并发）
        hold_until_hits: usize,
        /// 附加在错误响应上的响应头（如 Retry-After）
        fail_headers: Vec<(&'static str, &'static str)>,
    }

    impl Mock {
        fn start(self) -> (String, Arc<Mutex<Vec<String>>>) {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let hits = Arc::new(Mutex::new(Vec::new()));
            let rules = Arc::new(self);
            let seen = Arc::new(Mutex::new(HashMap::<String, u32>::new()));
            let log = hits.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(s) = stream else { break };
                    let (rules, hits, seen) = (rules.clone(), log.clone(), seen.clone());
                    std::thread::spawn(move || serve(s, rules, hits, seen));
                }
            });
            (format!("http://{addr}"), hits)
        }
    }

    fn serve(mut s: std::net::TcpStream, rules: Arc<Mock>, hits: Arc<Mutex<Vec<String>>>, seen: Arc<Mutex<HashMap<String, u32>>>) {
        s.set_read_timeout(Some(Duration::from_secs(5))).ok();
        let mut buf = [0u8; 8192];
        let n = s.read(&mut buf).unwrap_or(0);
        let text = String::from_utf8_lossy(&buf[..n]).to_string();
        let path = text.lines().next().and_then(|l| l.split_whitespace().nth(1)).unwrap_or("/").to_string();
        let range = text
            .lines()
            .find(|l| l.to_ascii_lowercase().starts_with("range:"))
            .map(|l| l.splitn(2, ':').nth(1).unwrap_or("").trim().to_string());
        hits.lock().unwrap().push(format!("{path}{}", range.as_deref().map(|r| format!(" [{r}]")).unwrap_or_default()));
        let nth = { let mut m = seen.lock().unwrap(); let e = m.entry(path.clone()).or_insert(0); *e += 1; *e };

        if rules.hang.iter().any(|p| path.starts_with(p)) {
            std::thread::sleep(Duration::from_secs(3));
            return;
        }
        if rules.hold_until_hits > 0 {
            for _ in 0..75 {
                if hits.lock().unwrap().len() >= rules.hold_until_hits {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        if let Some((_, code, times)) = rules.fail_first.iter().find(|(p, _, _)| *p == path) {
            if nth <= *times {
                let body = "try later";
                let mut resp = format!("HTTP/1.1 {code} X\r\ncontent-length: {}\r\n", body.len());
                for (k, v) in &rules.fail_headers {
                    resp.push_str(&format!("{k}: {v}\r\n"));
                }
                resp.push_str("connection: close\r\n\r\n");
                let _ = s.write_all(resp.as_bytes());
                return;
            }
        }
        let mut chosen = rules.data.iter().find(|(p, _)| *p == path).map(|(_, d)| *d).unwrap_or("");
        for (p, d, after) in &rules.mutate_after {
            if p == &path && nth > *after {
                chosen = d;
            }
        }
        let data: Vec<u8> = chosen.as_bytes().to_vec();
        if data.is_empty() {
            let resp = "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
            let _ = s.write_all(resp.as_bytes());
            return;
        }
        let (status, start, body) = match range {
            Some(r) if r.starts_with("bytes=") => {
                let st: usize = r[6..].split('-').next().unwrap_or("0").parse().unwrap_or(0);
                ("206 Partial Content", st, data[st.min(data.len())..].to_vec())
            }
            _ => ("200 OK", 0, data.clone()),
        };
        let cut = rules
            .cut_first
            .iter()
            .find(|(p, _)| *p == path)
            .filter(|_| nth == 1)
            .map(|(_, n)| *n)
            .or_else(|| rules.cut.iter().find(|(p, _)| *p == path).map(|(_, n)| *n))
            .unwrap_or(0);
        let declared = if cut > 0 { body.len() + cut } else { body.len() };
        let mut resp = format!("HTTP/1.1 {status}\r\ncontent-type: application/octet-stream\r\ncontent-length: {declared}\r\n");
        if status.starts_with("206") {
            resp.push_str(&format!("content-range: bytes {start}-{}/{}/{}\r\n", data.len().saturating_sub(1), data.len(), data.len()));
        }
        resp.push_str("connection: close\r\n\r\n");
        let _ = s.write_all(resp.as_bytes());
        let _ = s.write_all(&body);
    }

    fn temp_root(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("xpm-queue-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn media(base: &str, file: &str, ext: &str, thumb: &str) -> Media {
        Media {
            kind: if ext == "mp4" { "video".into() } else { "photo".into() },
            best: format!("{base}/{file}"),
            ext: ext.into(),
            w: 0,
            h: 0,
            bitrate: 0,
            thumb: if thumb.is_empty() { String::new() } else { format!("{base}/{thumb}") },
        }
    }

    fn post(id: &str, media: Vec<Media>) -> Post {
        Post {
            id: id.into(),
            sn: "someone".into(),
            name: "Someone".into(),
            text: "hello".into(),
            iso: "2026-11-02T00:00:00Z".into(),
            date: "2026-11-02".into(),
            fav: 0,
            rt: 0,
            reply: 0,
            views: 0,
            media,
            imported_at: String::new(),
            gone: false,
        }
    }

    async fn setup(tag: &str, posts: Vec<Post>) -> (Arc<RwLock<Store>>, Arc<Queue>) {
        let root = temp_root(tag);
        let (mut store, _) = Store::open(root);
        for p in posts {
            store.merge(vec![p], "now");
        }
        let store = Arc::new(RwLock::new(store));
        let queue = Queue::spawn(store.clone(), reqwest::Client::new());
        queue.set_backoff_ms(5);
        (store, queue)
    }

    async fn wait_settled(queue: &Queue, id: &str) -> Job {
        for _ in 0..2000 {
            let st = queue.status_of(id).unwrap_or_default();
            if !is_live(&st) {
                return queue.job_of(id).unwrap();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("任务没有结束：{id}");
    }

    async fn post_dir(store: &RwLock<Store>, id: &str) -> PathBuf {
        let s = store.read().await;
        s.post_dir(s.posts.iter().find(|p| p.id == id).unwrap())
    }

    #[tokio::test]
    async fn downloads_everything_then_writes_markdown() {
        let (base, hits) = Mock {
            data: vec![("/a.jpg", "AAAA"), ("/b.mp4", "BBBBBBBB"), ("/cover.jpg", "JPEGJPEG")],
            ..Default::default()
        }
        .start();
        let id = "100";
        let (store, queue) = setup("ok", vec![post(id, vec![media(&base, "a.jpg", "jpg", ""), media(&base, "b.mp4", "mp4", "cover.jpg")])]).await;
        queue.enqueue(&[id.into()]);
        let job = wait_settled(&queue, id).await;
        assert_eq!(job.status, DONE, "{}", job.error);
        assert_eq!((job.done, job.total), (2, 2));
        assert_eq!(job.bytes, 4 + 8, "媒体字节数");
        let dir = post_dir(&store, id).await;
        assert_eq!(fs::read(dir.join("100_01.jpg")).unwrap(), b"AAAA");
        assert_eq!(fs::read(dir.join("100_02.mp4")).unwrap(), b"BBBBBBBB");
        assert_eq!(fs::read(dir.join("100_02_thumb.jpg")).unwrap(), b"JPEGJPEG");
        let md = fs::read_to_string(dir.join("100.md")).unwrap();
        assert!(md.contains("![图片 1"), "{md}");
        assert!(md.contains("- [▶ 视频 2"), "{md}");
        assert!(!md.contains("未下载"), "{md}");
        let names: Vec<String> = fs::read_dir(&dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().to_string()).collect();
        assert!(names.iter().all(|n| !n.contains(".part") && !n.contains(".tmp")), "{names:?}");
        assert_eq!(hits.lock().unwrap().len(), 3);
        assert!(!queue.is_busy());
        let root = dir.parent().unwrap().parent().unwrap();
        let index = fs::read_to_string(root.join("index.md")).unwrap();
        assert!(index.contains("共 1 条已存档（库中 1 条）") && index.contains("status/100|"), "下载结束后总览要重建：{index}");
        let _ = fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn retries_transient_server_errors() {
        let (base, hits) = Mock {
            data: vec![("/flaky.mp4", "XYZ")],
            fail_first: vec![("/flaky.mp4", 503, 1)],
            ..Default::default()
        }
        .start();
        let (store, queue) = setup("retry", vec![post("1", vec![media(&base, "flaky.mp4", "mp4", "")])]).await;
        queue.enqueue(&["1".into()]);
        let job = wait_settled(&queue, "1").await;
        assert_eq!(job.status, DONE, "{}", job.error);
        assert_eq!(hits.lock().unwrap().iter().filter(|h| h.starts_with("/flaky.mp4")).count(), 2);
        let _ = fs::remove_dir_all(post_dir(&store, "1").await.parent().unwrap().parent().unwrap());
    }

    #[tokio::test]
    async fn one_dead_link_does_not_block_the_rest() {
        let (base, _) = Mock {
            data: vec![("/ok.jpg", "OKOK")],
            ..Default::default()
        }
        .start();
        let (store, queue) = setup("partial", vec![post("2", vec![media(&base, "gone.jpg", "jpg", ""), media(&base, "ok.jpg", "jpg", "")])]).await;
        queue.enqueue(&["2".into()]);
        let job = wait_settled(&queue, "2").await;
        assert_eq!(job.status, PARTIAL);
        assert_eq!(job.done, 1);
        assert!(job.error.contains("媒体 1：HTTP 404"), "{}", job.error);
        let dir = post_dir(&store, "2").await;
        assert_eq!(fs::read(dir.join("2_02.jpg")).unwrap(), b"OKOK");
        let md = fs::read_to_string(dir.join("2.md")).unwrap();
        assert!(md.contains("- 未下载：图片 1"), "{md}");
        assert!(md.contains("![图片 2"), "{md}");
        let _ = fs::remove_dir_all(dir.parent().unwrap().parent().unwrap());
    }

    #[tokio::test]
    async fn not_found_marks_the_post_as_gone() {
        // 404 / 410 = 媒体在 X 上没了：不重试，并且要把帖子标成「已失效」落进索引
        let (base, hits) = Mock {
            fail_first: vec![("/del.jpg", 404, 99)],
            ..Default::default()
        }
        .start();
        let (store, queue) =
            setup("gone", vec![post("9", vec![media(&base, "del.jpg", "jpg", "")])]).await;
        queue.enqueue(&["9".into()]);
        let job = wait_settled(&queue, "9").await;
        assert_eq!(job.status, ERROR);
        assert!(job.error.contains("404") && job.error.contains("已下架"), "{}", job.error);
        assert_eq!(hits.lock().unwrap().len(), 1, "404 不该重试");
        {
            let s = store.read().await;
            let p = s.posts.iter().find(|p| p.id == "9").unwrap();
            assert!(p.gone, "404 要把帖子标成已失效");
            let text = fs::read_to_string(s.data_dir().join("posts.json")).unwrap();
            assert!(text.contains("\"gone\": true"), "失效状态要落盘：{text}");
        }
        let _ = fs::remove_dir_all(post_dir(&store, "9").await.parent().unwrap().parent().unwrap());
    }

    #[tokio::test]
    async fn forbidden_is_retried_but_never_marks_gone() {
        // 403 是「不让你取」（限流 / 节点被拒），不是「没有」：
        // 必须照常重试，而且绝不能把帖子标成失效——这条是 35 条误判换来的。
        let (base, hits) = Mock {
            fail_first: vec![("/blocked.jpg", 403, 99)],
            ..Default::default()
        }
        .start();
        let (store, queue) =
            setup("blocked", vec![post("9", vec![media(&base, "blocked.jpg", "jpg", "")])]).await;
        queue.enqueue(&["9".into()]);
        let job = wait_settled(&queue, "9").await;
        assert_eq!(job.status, ERROR);
        assert!(job.error.contains("403"), "{}", job.error);
        assert!(hits.lock().unwrap().len() > 1, "403 要重试");
        let s = store.read().await;
        let p = s.posts.iter().find(|p| p.id == "9").unwrap();
        assert!(!p.gone, "403 不能把帖子标成失效");
        drop(s);
        let _ = fs::remove_dir_all(post_dir(&store, "9").await.parent().unwrap().parent().unwrap());
    }

    #[tokio::test]
    async fn a_successful_rerun_clears_the_gone_flag() {
        // 误判过的帖子：重新下一次成功后应当自动恢复，不用手工改 posts.json
        let (base, _) = Mock {
            data: vec![("/ok.jpg", "ok")],
            ..Default::default()
        }
        .start();
        let (store, queue) =
            setup("heal", vec![post("9", vec![media(&base, "ok.jpg", "jpg", "")])]).await;
        {
            let mut s = store.write().await;
            s.posts.iter_mut().find(|p| p.id == "9").unwrap().gone = true;
            s.save().unwrap();
        }
        queue.enqueue(&["9".into()]);
        let job = wait_settled(&queue, "9").await;
        assert_eq!(job.status, DONE, "{}", job.error);
        let s = store.read().await;
        assert!(!s.posts.iter().find(|p| p.id == "9").unwrap().gone, "下成功要清掉旧标记");
        drop(s);
        let _ = fs::remove_dir_all(post_dir(&store, "9").await.parent().unwrap().parent().unwrap());
    }

    #[tokio::test]
    async fn resumes_half_downloaded_file_with_range() {
        let (base, hits) = Mock {
            data: vec![("/big.mp4", "0123456789")],
            ..Default::default()
        }
        .start();
        let (store, queue) = setup("resume", vec![post("3", vec![media(&base, "big.mp4", "mp4", "")])]).await;
        let dir = post_dir(&store, "3").await;
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("3_01.mp4.part"), b"01234").unwrap();
        queue.enqueue(&["3".into()]);
        let job = wait_settled(&queue, "3").await;
        assert_eq!(job.status, DONE, "{}", job.error);
        assert!(hits.lock().unwrap().contains(&"/big.mp4 [bytes=5-]".to_string()), "{:?}", hits.lock().unwrap());
        assert_eq!(fs::read(dir.join("3_01.mp4")).unwrap(), b"0123456789");
        assert!(!dir.join("3_01.mp4.part").exists());
        let _ = fs::remove_dir_all(dir.parent().unwrap().parent().unwrap());
    }

    #[tokio::test]
    async fn truncated_body_is_rejected_and_kept_for_resume() {
        let (base, hits) = Mock {
            data: vec![("/cut.mp4", "AAAABBBB")],
            cut: vec![("/cut.mp4", 8)],
            ..Default::default()
        }
        .start();
        let (store, queue) = setup("cut", vec![post("4", vec![media(&base, "cut.mp4", "mp4", "")])]).await;
        queue.enqueue(&["4".into()]);
        let job = wait_settled(&queue, "4").await;
        assert_eq!(job.status, ERROR);
        assert!(job.error.contains("已重试 2 次"), "{}", job.error);
        let dir = post_dir(&store, "4").await;
        assert!(!dir.join("4_01.mp4").exists(), "不完整的文件不能冒充成品");
        assert!(dir.join("4_01.mp4.part").exists(), "半截文件留着下次续传");
        let h = hits.lock().unwrap();
        assert!(h[1].starts_with("/cut.mp4 [bytes=8-]"), "第二次应当带着已有长度去续传：{h:?}");
        let _ = fs::remove_dir_all(dir.parent().unwrap().parent().unwrap());
    }

    #[tokio::test]
    async fn cancelled_job_never_touches_the_network() {
        let (base, hits) = Mock {
            data: vec![("/x.jpg", "XX")],
            ..Default::default()
        }
        .start();
        let (_store, queue) = setup("cancel", vec![post("5", vec![media(&base, "x.jpg", "jpg", "")])]).await;
        assert_eq!(queue.enqueue(&["5".into()]), 1);
        assert_eq!(queue.enqueue(&["5".into()]), 0, "排队中的不重复入队");
        assert_eq!(queue.cancel(None), 1);
        assert!(!queue.is_busy());
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(queue.status_of("5").as_deref(), Some(CANCELLED));
        assert!(hits.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn text_only_post_still_gets_a_note() {
        let (_store, queue) = setup("textonly", vec![post("7", vec![])]).await;
        queue.enqueue(&["7".into()]);
        let job = wait_settled(&queue, "7").await;
        assert_eq!(job.status, DONE, "{}", job.error);
        assert_eq!((job.done, job.total), (0, 0));
        let md = fs::read_to_string(post_dir(&_store, "7").await.join("7.md")).unwrap();
        assert!(md.contains("hello"), "{md}");
        let _ = fs::remove_dir_all(post_dir(&_store, "7").await.parent().unwrap().parent().unwrap());
    }

    #[tokio::test]
    async fn all_links_dead_still_writes_note_with_missing_list() {
        let (store, queue) = setup("dead", vec![post("8", vec![media("http://127.0.0.1:9/dead.jpg", "dead.jpg", "jpg", "")])]).await;
        queue.enqueue(&["8".into()]);
        let job = wait_settled(&queue, "8").await;
        assert_eq!(job.status, ERROR);
        let md = fs::read_to_string(post_dir(&store, "8").await.join("8.md")).unwrap();
        assert!(md.contains("- 未下载：图片 1"), "{md}");
        let _ = fs::remove_dir_all(post_dir(&store, "8").await.parent().unwrap().parent().unwrap());
    }

    #[tokio::test]
    async fn existing_files_are_skipped() {
        let (base, hits) = Mock {
            data: vec![("/a.jpg", "AAAA"), ("/b.jpg", "BBBB")],
            ..Default::default()
        }
        .start();
        let (store, queue) = setup("skip", vec![post("6", vec![media(&base, "a.jpg", "jpg", ""), media(&base, "b.jpg", "jpg", "")])]).await;
        let dir = post_dir(&store, "6").await;
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("6_01.jpg"), b"AAAA").unwrap();
        queue.enqueue(&["6".into()]);
        let job = wait_settled(&queue, "6").await;
        assert_eq!(job.status, DONE, "{}", job.error);
        assert_eq!(job.done, 2);
        assert_eq!(hits.lock().unwrap().as_slice(), ["/b.jpg".to_string()].as_slice());
        let _ = fs::remove_dir_all(dir.parent().unwrap().parent().unwrap());
    }

    #[tokio::test]
    async fn finished_jobs_are_pruned_so_the_map_stays_bounded() {
        // 已完成的任务不能随历史帖子数无限堆积：只留最近 KEEP_DONE 条，老的从任务表剔除
        let total = KEEP_DONE + 8;
        let ids: Vec<String> = (0..total).map(|i| format!("{}", 2000 + i)).collect();
        let posts: Vec<Post> = ids.iter().map(|id| post(id, vec![])).collect();
        let (store, queue) = setup("prune", posts).await;

        for id in &ids {
            queue.enqueue(std::slice::from_ref(id));
            let job = wait_settled(&queue, id).await;
            assert_eq!(job.status, DONE, "{}", job.error);
        }

        let (len, oldest_kept) = {
            let jobs = queue.jobs.lock().unwrap();
            (jobs.map.len(), jobs.map.contains_key(&ids[0]))
        };
        assert_eq!(len, KEEP_DONE, "任务表要被裁剪到窗口大小");
        assert!(!oldest_kept, "最早的已完成任务应当已被剔除");
        assert_eq!(queue.status_of(&ids[0]), None);
        assert_eq!(queue.status_of(ids.last().unwrap()).as_deref(), Some(DONE));
        assert!(queue.open_jobs().is_empty(), "裁剪不影响界面看到的未完成任务");
        let root = store.read().await.root.clone();
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn range_total_and_error_text() {
        assert_eq!(range_total("bytes 5-9/10"), Some(10));
        assert_eq!(range_total("bytes 5-9/*"), None);
        assert_eq!(range_total("garbage"), None);
        let long: String = std::iter::repeat_n('x', MAX_ERROR_LEN + 50).collect();
        assert_eq!(err_text(&[long]).chars().count(), MAX_ERROR_LEN);
    }

    #[test]
    fn retry_wait_uses_retry_after() {
        let mut h = HeaderMap::new();
        h.insert(reqwest::header::RETRY_AFTER, "12".parse().unwrap());
        assert_eq!(
            retry_wait(StatusCode::TOO_MANY_REQUESTS, &h, 600),
            Duration::from_secs(12)
        );
        assert_eq!(
            retry_wait(StatusCode::TOO_MANY_REQUESTS, &h, 5),
            Duration::from_millis(20),
            "测试用小退避基数时按比例缩短"
        );
        assert_eq!(
            retry_wait(StatusCode::INTERNAL_SERVER_ERROR, &h, 600),
            Duration::from_secs(2)
        );
    }

    async fn wait_finalized(queue: &Queue) {
        for _ in 0..2000 {
            if lock(&queue.jobs).runs.is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("任务没有完成收尾");
    }

    #[tokio::test]
    async fn cancel_during_stalled_response_is_immediate() {
        let (base, hits) = Mock {
            hang: vec!["/slow"],
            ..Default::default()
        }
        .start();
        let (store, queue) = setup(
            "cancel-hang",
            vec![post("1", vec![media(&base, "slow.jpg", "jpg", "")])],
        )
        .await;
        queue.enqueue(&["1".into()]);
        for _ in 0..200 {
            if !hits.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(hits.lock().unwrap().len(), 1, "请求已发出但服务端不响应");
        let t0 = Instant::now();
        assert_eq!(queue.cancel(Some(&["1".into()])), 1);
        wait_finalized(&queue).await;
        assert_eq!(queue.status_of("1").as_deref(), Some(CANCELLED));
        assert!(
            t0.elapsed() < Duration::from_secs(1),
            "取消应当毫秒级生效，实际 {:?}",
            t0.elapsed()
        );
        let root = store.read().await.root.clone();
        let _ = fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn cancel_during_backoff_does_not_retry() {
        let (base, hits) = Mock {
            fail_first: vec![("/flaky.jpg", 503, 99)],
            ..Default::default()
        }
        .start();
        let (store, queue) = setup(
            "cancel-backoff",
            vec![post("1", vec![media(&base, "flaky.jpg", "jpg", "")])],
        )
        .await;
        queue.set_backoff_ms(3000);
        queue.enqueue(&["1".into()]);
        for _ in 0..200 {
            if !hits.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(hits.lock().unwrap().len(), 1);
        queue.cancel(None);
        wait_finalized(&queue).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(hits.lock().unwrap().len(), 1, "取消后不应再发重试请求");
        let root = store.read().await.root.clone();
        let _ = fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn resume_discards_part_when_server_changes_resource() {
        let (base, hits) = Mock {
            data: vec![("/x.mp4", "AAAABBBB")],
            cut_first: vec![("/x.mp4", 4)],
            mutate_after: vec![("/x.mp4", "0123456789ABCDEF", 1)],
            ..Default::default()
        }
        .start();
        let (store, queue) =
            setup("resume-change", vec![post("4", vec![media(&base, "x.mp4", "mp4", "")])]).await;
        queue.enqueue(&["4".into()]);
        let job = wait_settled(&queue, "4").await;
        assert_eq!(job.status, DONE, "{}", job.error);
        assert_eq!(
            hits.lock().unwrap().as_slice(),
            ["/x.mp4", "/x.mp4 [bytes=8-]", "/x.mp4"],
            "发现总量不一致后应丢弃 .part 从头重下"
        );
        let dir = post_dir(&store, "4").await;
        assert_eq!(fs::read(dir.join("4_01.mp4")).unwrap(), b"0123456789ABCDEF");
        assert!(!dir.join("4_01.mp4.part").exists());
        let root = store.read().await.root.clone();
        let _ = fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn media_files_download_concurrently() {
        let (base, hits) = Mock {
            data: vec![("/a.jpg", "AAAA"), ("/b.jpg", "BBBB")],
            hold_until_hits: 2,
            ..Default::default()
        }
        .start();
        let (store, queue) = setup(
            "parallel",
            vec![post(
                "1",
                vec![media(&base, "a.jpg", "jpg", ""), media(&base, "b.jpg", "jpg", "")],
            )],
        )
        .await;
        let t0 = Instant::now();
        queue.enqueue(&["1".into()]);
        let job = wait_settled(&queue, "1").await;
        assert_eq!(job.status, DONE, "{}", job.error);
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "同一帖的两个文件应并行下载，实际 {:?}",
            t0.elapsed()
        );
        assert_eq!(hits.lock().unwrap().len(), 2);
        let dir = post_dir(&store, "1").await;
        assert_eq!(fs::read(dir.join("1_01.jpg")).unwrap(), b"AAAA");
        assert_eq!(fs::read(dir.join("1_02.jpg")).unwrap(), b"BBBB");
        let root = store.read().await.root.clone();
        let _ = fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn concurrent_posts_rebuild_index() {
        let (base, _) = Mock {
            data: vec![("/a.jpg", "AAAA"), ("/b.jpg", "BBBB")],
            ..Default::default()
        }
        .start();
        let posts: Vec<Post> = ["1", "2", "3"]
            .iter()
            .map(|id| {
                post(
                    id,
                    vec![media(&base, "a.jpg", "jpg", ""), media(&base, "b.jpg", "jpg", "")],
                )
            })
            .collect();
        let (store, queue) = setup("concurrent-index", posts).await;
        queue.enqueue(&["1".into(), "2".into(), "3".into()]);
        for id in ["1", "2", "3"] {
            let job = wait_settled(&queue, id).await;
            assert_eq!(job.status, DONE, "{}", job.error);
        }
        let root = store.read().await.root.clone();
        let index = fs::read_to_string(root.join("index.md")).unwrap();
        assert!(index.contains("共 3 条已存档（库中 3 条）"), "{index}");
        let _ = fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn terminal_non_done_jobs_are_pruned_and_clear_finished() {
        let (_store, queue) = setup("prune-terminal", vec![]).await;
        for i in 0..KEEP_TERMINAL + 5 {
            let id = format!("e{i}");
            queue.set(Job {
                post_id: id.clone(),
                status: CANCELLED.into(),
                ..Default::default()
            });
            queue.settle(&id, ERROR, "boom");
        }
        assert_eq!(lock(&queue.jobs).map.len(), KEEP_TERMINAL);
        assert_eq!(queue.clear_finished(), KEEP_TERMINAL);
        assert!(lock(&queue.jobs).map.is_empty());
    }
}
