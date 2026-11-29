mod config;
mod db;
mod handlers;
mod logger;
mod metrics;
mod middleware;
mod opencode_identity;
mod probe;
mod proxy;
mod settings;
mod state;
use dashmap::DashMap;

use crate::{
    config::RoutingConfig,
    logger::{LogBuffer, LogLayer},
    metrics::MetricsStore,
    proxy::ProxyPool,
    settings::RuntimeSettings,
    state::AppState,
};
use axum::{
    middleware as axum_middleware,
    routing::{get, post},
    Router,
};
use std::{
    collections::HashMap,
    env,
    path::Path,
    sync::{Arc, RwLock},
    time::Duration,
};
use tracing::info;
use tracing_subscriber::{layer::SubscriberExt, EnvFilter};

#[tokio::main]
async fn main() {
    let log_buffer = Arc::new(LogBuffer::new());
    let filter = env::var("RUST_LOG").unwrap_or_else(|_| config::LOG_LEVEL.to_string());

    // 文件日志：按天滚动写入 LOG_DIR（tracing-appender 自动建目录），保留 N 天
    // ⭐ 必须包一层 non_blocking：rolling::daily 的 writer 是同步写盘的，
    // 直接挂到 layer 上会让每条日志都在 tokio worker 线程上做一次磁盘 IO。
    // _log_guard 必须活到 main 结束，drop 时才会把缓冲 flush 到磁盘。
    let mut _log_guard = None;
    let file_layer = if config::LOG_DIR.is_empty() {
        None
    } else {
        let (writer, guard) = tracing_appender::non_blocking(tracing_appender::rolling::daily(
            &*config::LOG_DIR,
            "zen.log",
        ));
        _log_guard = Some(guard);
        Some(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(writer),
        )
    };

    let subscriber = tracing_subscriber::registry()
        .with(EnvFilter::new(filter))
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout())),
        )
        .with(file_layer)
        .with(LogLayer::new(log_buffer.clone()));
    tracing::subscriber::set_global_default(subscriber).unwrap();

    info!("============================================================");
    info!("Zen Proxy (Rust version v1.2.6 - WebUI Integrated)");
    info!("============================================================");

    // ── SQLite（代理信誉 + 请求明细；ZEN_DB 为空串时禁用） ──
    let db = Arc::new(db::Db::open(&config::ZEN_DB));
    db.prune_requests(*config::REQUEST_LOG_DAYS);
    cleanup_old_logs(&config::LOG_DIR, *config::LOG_RETENTION_DAYS);
    {
        let db_prune = db.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(86400)).await;
                db_prune.prune_requests(*config::REQUEST_LOG_DAYS);
                cleanup_old_logs(&config::LOG_DIR, *config::LOG_RETENTION_DAYS);
            }
        });
    }

    // ── 上游健康探测（PROBE_INTERVAL_SECS=0 关闭） ──
    if *config::PROBE_INTERVAL_SECS > 0 {
        let probe_db = db.clone();
        tokio::spawn(async move {
            // 避开启动高峰，30s 后开始第一针
            tokio::time::sleep(Duration::from_secs(30)).await;
            loop {
                probe::probe_once(&probe_db).await;
                tokio::time::sleep(Duration::from_secs(*config::PROBE_INTERVAL_SECS)).await;
            }
        });
    }

    // ── 代理池 ──
    let proxy_pool = ProxyPool::new(&config::PROXY_FILE, db.clone());
    let pool_clone = proxy_pool.clone();
    tokio::spawn(async move {
        pool_clone.load_proxies().await;
        // 从数据库恢复的代理若缺 IP 情报（如旧数据导入），启动后补一轮富化
        pool_clone.enrich_pending().await;
    });

    let pool_refresh = proxy_pool.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(3600)).await;
            info!("Periodic proxy pool refresh triggered (1-hour interval)...");
            if !Path::new(&*config::PROXY_FILE).exists() {
                pool_refresh.fetch_free_proxies().await;
            } else {
                info!("Local proxies file is active. Skipping auto public refresh.");
            }
        }
    });

    // ── 模型路由 ──
    let routing = RoutingConfig::from_file_or_env();
    if routing.mapping.is_empty() {
        info!("Routing: no rules configured, models will be passed through as-is.");
    } else {
        let keys: Vec<_> = routing.mapping.keys().cloned().collect();
        info!(
            "Routing: {} rule(s) loaded (fallback_chain={}), keys={:?}",
            routing.mapping.len(),
            routing.enable_fallback_chain,
            keys,
        );
    }

    // ── 运行时设置（匿名/实名模式 + API Key + 代理过滤规则） ──
    let settings = Arc::new(RwLock::new(RuntimeSettings::load()));
    {
        // 把 settings.json 里的过滤规则同步进代理池（立即生效）
        let s = settings.read().unwrap();
        proxy_pool.set_filters(proxy::ProxyFilters {
            country_whitelist: s.proxy_country_whitelist.clone(),
            max_risk: s.proxy_max_risk,
        });
    }

    // ── Metrics ──
    let metrics_path = if *config::PERSIST_METRICS {
        Some(std::path::PathBuf::from(&*config::METRICS_FILE))
    } else {
        None
    };
    let metrics = Arc::new(MetricsStore::with_persistence(metrics_path));

    // 定时 flush 任务持有自己的一份克隆（async move 会拿走所有权）；
    // `metrics_for_flush` 单独克隆一份，留给停机时的 flush_blocking 用。
    let metrics_flusher = metrics.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            metrics_flusher.flush_if_dirty().await;
        }
    });
    let metrics_for_flush = metrics.clone();

    // ── AppState ──
    let state = AppState {
        pool: proxy_pool,
        log_buffer: log_buffer.clone(),
        metrics,
        db,
        client_cache: Arc::new(DashMap::new()),
        routing: Arc::new(RwLock::new(routing)),
        upstream_models: Arc::new(RwLock::new(Default::default())),
        session_proxy_binding: Arc::new(RwLock::new(HashMap::new())),
        settings,
    };

    let app = Router::new()
        .route("/", get(handlers::root))
        .route("/static/*path", get(handlers::static_handler))
        .route("/health", get(handlers::health))
        .route("/api/status", get(handlers::api_status))
        .route("/api/logs", get(handlers::api_logs))
        .route("/api/metrics", get(handlers::api_metrics))
        .route("/api/toggle", post(handlers::api_toggle))
        .route(
            "/api/routing",
            get(handlers::api_get_routing).post(handlers::api_set_routing),
        )
        .route("/api/upstream/models", get(handlers::api_upstream_models))
        .route("/api/upstream/refresh", post(handlers::api_upstream_refresh))
        // 数据库报表
        .route("/api/proxies", get(handlers::api_proxies))
        .route("/api/proxies/action", post(handlers::api_proxy_action))
        .route(
            "/api/proxies/filters",
            get(handlers::api_get_filters).post(handlers::api_set_filters),
        )
        .route("/api/upstream/health", get(handlers::api_upstream_health))
        .route("/api/usage", get(handlers::api_usage))
        // 运行时设置
        .route("/api/settings", get(handlers::api_get_settings))
        .route("/api/settings/mode", post(handlers::api_set_mode))
        .route("/api/settings/apikey", post(handlers::api_set_api_key))
        // OpenAI 兼容端点
        .route("/v1/models", get(handlers::list_models))
        .route("/v1/chat/completions", post(handlers::chat_completions))
        .layer(axum_middleware::from_fn(middleware::strip_auth_middleware))
        .with_state(state);

    let addr = format!("{}:{}", *config::LISTEN_HOST, *config::LISTEN_PORT);
    info!("Listen:    http://{}", addr);
    info!("WebUI:     http://{}/", addr);
    info!("Upstream:  {}", *config::ZEN_UPSTREAM);
    info!("============================================================");

    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .unwrap();

    // 优雅退出：把最近 5s 窗口内还没落盘的累计指标写掉
    info!("Shutdown: flushing metrics totals...");
    metrics_for_flush.flush_blocking();
}

/// 清理过期的滚动日志文件（按文件修改时间判断，而非解析文件名）。
fn cleanup_old_logs(dir: &str, keep_days: i64) {
    if dir.is_empty() || keep_days <= 0 {
        return;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let cutoff = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64 - keep_days * 86400)
        .unwrap_or(0);
    let mut removed = 0usize;
    for entry in entries.flatten() {
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        // 只清理本程序的滚动日志（zen.log.YYYY-MM-DD），目录里用户自己的文件不动
        if !entry.file_name().to_string_lossy().starts_with("zen.log") {
            continue;
        }
        let Ok(modified) = meta.modified() else {
            continue;
        };
        let Ok(secs) = modified.duration_since(std::time::UNIX_EPOCH) else {
            continue;
        };
        if (secs.as_secs() as i64) < cutoff {
            if std::fs::remove_file(entry.path()).is_ok() {
                removed += 1;
            }
        }
    }
    if removed > 0 {
        info!("Removed {} log files older than {}d from {}", removed, keep_days, dir);
    }
}

/// Ctrl+C（以及 Unix 下的 SIGTERM）触发优雅停机。
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c().await.ok();
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}