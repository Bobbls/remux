#![allow(warnings)]

use axum::response::Html;
use reqwest;

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use axum::{
    Json, Router, ServiceExt,
    body::Body,
    extract::{FromRequestParts, Request},
    http::{
        HeaderName, StatusCode,
        header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, RANGE},
        request::Parts,
    },
    middleware,
    middleware::Next,
    response::{IntoResponse, Redirect, Response},
    routing::{get, post},
};
use axum_anyhow::{ApiError, ApiResult, on_error, set_expose_errors};
pub mod result_ext;
use chrono::Utc;
use config;
use remux_utils::Store;
pub use result_ext::{IntoApiError, OptionExt, ResultExt};
use serde::{Deserialize, Serialize};
use std::{self, env, sync::Arc};
use tower::{Layer, util::MapRequestLayer};
use tower_http::{
    cors::{Any, CorsLayer},
    services::{ServeDir, ServeFile},
};
use tracing::{self, debug, error, info, warn};
use tracing_subscriber::{
    EnvFilter, Layer as TracingLayer, fmt, layer::SubscriberExt,
    util::SubscriberInitExt,
};

mod conversions;
pub mod device_profile;
mod errors;
mod keyed_lock;
pub mod metrics;
pub mod signals;
pub mod sdks {
    pub use remux_sdks::*;
}
mod addons;
pub mod api;
mod common;
pub use common::stable_media_uuid;
pub mod db;
#[cfg(feature = "desktop")]
pub mod embedded_static;
pub mod ids;
pub mod intro;
mod iptv;
mod jellyfin_client;
pub mod localization;
pub mod logging;
pub mod playback;
pub mod playback_session;
pub mod services;
pub mod stream;
mod subtitle_selection;
pub mod tasks;
pub mod tools;
mod torrent;
mod web_client;
mod web_patches;
mod web_transform;
mod ws;

/// Paths to web assets served from the filesystem (non-desktop builds).
#[derive(Deserialize, Serialize, Debug, Clone)]
pub struct FilesystemPaths {
    #[serde(default = "default_web_path")]
    pub web_path: String,
    #[serde(default = "default_dashboard_path")]
    pub dashboard_path: String,
    /// The Remux web client, served at `/remux/`. Optional: without it the
    /// server runs Jellyfin Web only.
    #[serde(default = "default_remux_web_path")]
    pub remux_web_path: String,
}

impl Default for FilesystemPaths {
    fn default() -> Self {
        Self {
            web_path: default_web_path(),
            dashboard_path: default_dashboard_path(),
            remux_web_path: default_remux_web_path(),
        }
    }
}

/// Opaque service type for the `/admin` static file handler.
pub type AdminService = tower::util::BoxCloneSyncService<
    axum::extract::Request,
    axum::response::Response,
    std::convert::Infallible,
>;

/// Build an `AdminService` that serves dashboard files from the filesystem.
/// Does not inject user custom JS (admin panel is remux's own UI).
pub fn admin_from_filesystem(dashboard_path: &str) -> AdminService {
    let index = format!("{dashboard_path}/index.html");
    tower::util::BoxCloneSyncService::new(
        web_transform::TransformLayer::new(None)
            .layer(ServeDir::new(dashboard_path).fallback(ServeFile::new(index))),
    )
}

pub use web_client::{RemuxWeb, WebClientService};

/// Route auto-registration via `#[get("/path")]`, `#[post("/path")]`, etc.
pub struct RouteRegistration(pub fn(axum::Router<AppState>) -> axum::Router<AppState>);
inventory::collect!(RouteRegistration);

pub fn collect_routes() -> axum::Router<AppState> {
    let mut router = axum::Router::new();
    for entry in inventory::iter::<RouteRegistration> {
        router = (entry.0)(router);
    }
    router
}

/// [`init_app`] with the web assets read from the filesystem paths in
/// `config.paths`.
async fn init_app_from_filesystem(config: Config) -> Result<(Router, AppContext)> {
    let paths = config
        .paths
        .clone();
    let admin = admin_from_filesystem(&paths.dashboard_path);
    let web_path = paths
        .web_path
        .clone();
    let remux_web = RemuxWeb::from_filesystem(&paths.remux_web_path);
    init_app(config, Some(paths), admin, Some(remux_web), move |pool| {
        WebClientService::from_filesystem(&web_path, pool)
    })
    .await
}

pub async fn init_app_with_config(config: Config) -> Result<Router> {
    Ok(init_app_from_filesystem(config)
        .await?
        .0)
}

pub async fn init_app_with_ctx(config: Config) -> Result<(Router, AppContext)> {
    init_app_from_filesystem(config).await
}

/// Start the HTTP server with web assets served from the filesystem.
/// Binds to `0.0.0.0:{port}` (default 3000, or `PORT` env var).
pub async fn serve(config: Config) -> Result<()> {
    let addr = std::net::SocketAddr::new(config.host, config.port);
    let (router, ctx) = init_app_from_filesystem(config).await?;
    tokio::select! {
        result = bind_and_serve(router, addr) => result,
        Ok(()) = shutdown_signal() => {
            // HLS ffmpeg writes to files and never notices remux exiting.
            info!("shutting down");
            ctx.shutdown()
                .await;
            Ok(())
        }
    }
}

/// Resolves on Ctrl-C, SIGTERM on Unix, or console close on Windows.
async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    let mut terminate =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    #[cfg(windows)]
    let mut terminate = tokio::signal::windows::ctrl_close()?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

pub async fn bind_and_serve(router: Router, addr: std::net::SocketAddr) -> Result<()> {
    let app = MapRequestLayer::new(rewrite_request_uri).layer(router);
    info!("starting webserver at {addr}");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app.into_make_service()).await?;
    Ok(())
}

pub async fn init_app(
    config: Config,
    web_paths: Option<FilesystemPaths>,
    admin: AdminService,
    remux_web: Option<RemuxWeb>,
    make_web_client: impl FnOnce(sqlx::SqlitePool) -> WebClientService,
) -> Result<(Router, AppContext)> {
    info!("starting remux {}", env!("CARGO_PKG_VERSION"));
    info!("config: {}", serde_json::to_string_pretty(&config).unwrap());

    let conn = db::connect(
        config
            .database_url
            .as_deref()
            .expect("Config::resolve() must be called before init_app"),
        config.slow_query_threshold_ms,
        config.db_max_connections,
    )
    .await?;
    info!(
        db_max_connections = config.db_max_connections,
        "database pool ready"
    );

    info!("Running database migrations. Do not interrupt!");
    db::migrate(&conn).await?;
    info!("migrations complete");

    // Checkpoint the WAL before accepting any requests. At this point no
    // other readers exist, so TRUNCATE is guaranteed to succeed and the WAL
    // is cleared to zero — preventing large WALs left over from previous
    // write-heavy tasks (metadata refresh, library scan) from slowing down
    // the first queries after a restart.
    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(&conn)
        .await
        .ok();
    crate::db::Settings::init_server_id(&conn).await?;

    // Probe hardware and persist results at startup. vaapi_driver is re-detected
    // (regardless of auto_detect) whenever a VAAPI-based accel is in play, because
    // it is a runtime property of the host, not a user preference.
    {
        let mut enc_opts = db::Settings::get_encoding_config(&conn).await?;
        if enc_opts
            .auto_detect_hardware_acceleration
            .unwrap_or(true)
        {
            let detected =
                crate::playback::engine::detect_hardware_acceleration().await;
            enc_opts.hardware_acceleration_type = Some(detected);
        }
        // Only probe the VAAPI driver when an accel type actually uses it —
        // otherwise this spawns an ffmpeg process at every startup to answer a
        // question nothing will ask (e.g. on NVENC hosts).
        if matches!(
            enc_opts.hardware_acceleration_type,
            Some(remux_sdks::remux::HardwareAccelerationType::Vaapi)
                | Some(remux_sdks::remux::HardwareAccelerationType::Qsv)
        ) {
            let device = enc_opts
                .vaapi_device
                .as_deref()
                .unwrap_or("/dev/dri/renderD128");
            let driver = crate::playback::engine::detect_vaapi_driver(device).await;
            enc_opts.vaapi_driver = Some(driver);
        }
        db::Settings::set_encoding_config(&conn, &enc_opts).await?;
    }

    let saved_config = db::Settings::get_config(&conn).await?;

    let torrent_mgr = torrent::TorrentManager::new(
        std::path::PathBuf::from(
            config
                .torrent_data_dir
                .as_deref()
                .expect("Config::resolve() must be called before init_app"),
        ),
        config
            .data_dir
            .join("cache"),
        config.torrent_http_port,
        config.disable_dht,
        config.torrent_peer_port,
    )
    .await?;
    if saved_config
        .p2p_enabled
        .unwrap_or(true)
    {
        torrent_mgr.update_limits(
            saved_config
                .p2p_upload_speed_kbps
                .unwrap_or(0),
            saved_config
                .p2p_download_speed_kbps
                .unwrap_or(0),
        );
    }

    let web_client = make_web_client(conn.clone());
    // The Remux client has its own UI, so no branding scripts are injected.
    let remux_web_installed = remux_web
        .as_ref()
        .is_some_and(|r| r.installed);
    let remux_web = remux_web.map(|r| r.service);

    let addons = addons::AddonService::from_db(&conn, &config).await?;
    let ctx = AppContext {
        config,
        db: conn.clone(),
        store: Store::new_weighted(128 * 1024 * 1024),
        metrics: metrics::Metrics::default(),
        signals: signals::Signals::default(),
        sessions: playback_session::PlaybackSessionManager::new("transcode_sessions"),
        torrent: Arc::new(torrent_mgr),
        ws_tx: tokio::sync::broadcast::channel(128).0,
        default_web_client: Arc::new(tokio::sync::RwLock::new(
            web_client::normalize_web_client(saved_config.default_web_client)
                .as_str()
                .to_string(),
        )),
        web_paths,
        remux_web_installed,
        addons,
        started_at: Utc::now(),
    };

    // Sync intro items at startup (best-effort; errors are logged not fatal).
    if let Err(e) = intro::sync_intros(&ctx).await {
        warn!(err = ?e, "intro sync failed at startup");
    }

    // Reap sessions idle for 15 minutes (a "stepped away" scenario; pings keep
    // active sessions alive indefinitely). The same task also reaps transcodes
    // stuck in startup with no output, so a short interval keeps those from
    // holding an upstream connection for long.
    ctx.sessions
        .clone()
        .spawn_cleanup_task(
            std::time::Duration::from_secs(20),
            std::time::Duration::from_secs(60 * 15),
        );

    db::StreamGroup::migrate_from_settings(&conn).await;

    let task_service = tasks::TaskService::new(ctx.clone()).await?;

    task_service
        .start()
        .await?;
    if !ctx
        .config
        .disable_startup_tasks
    {
        task_service
            .run_startup_tasks()
            .await?;
    }

    let state = AppState {
        ctx: ctx.clone(),
        tasks: task_service,
    };

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any)
        .expose_headers(Any);

    let base = Router::new()
        .route("/websocket", get(ws::ws_handler))
        .route("/socket", get(ws::ws_handler))
        .merge(collect_routes());

    let mut router = base
        .nest_service("/admin", admin)
        .with_state(state.clone())
        .fallback_service(web_client);

    let router = router
        // Innermost app layer: wraps the routes after axum has matched them, so
        // `MatchedPath` is populated and the recorded latency is the handler +
        // extractor time (auth is a per-handler extractor) without the outer
        // trace/cors layers. No-op unless `config.metrics_enabled`.
        .layer(middleware::from_fn_with_state(state, metrics::track))
        .layer(on_error(log_api_error))
        .layer(axum::middleware::from_fn(scope_request))
        .layer(
            tower_http::trace::TraceLayer::new_for_http()
                .make_span_with(|_request: &axum::http::Request<axum::body::Body>| {
                    // let uri = _request.uri();
                    // let path = uri.path();
                    // let uri_str = match uri.query() {
                    //     Some(q) => format!("{path}?{q}"),
                    //     None => path.to_string(),
                    // };
                    tracing::info_span!(
                        "request",
                        user = tracing::field::Empty,
                        method = tracing::field::Empty,
                        uri = tracing::field::Empty
                    )
                })
                .on_request(|request: &axum::http::Request<axum::body::Body>, _span: &tracing::Span| {
                    debug!(target: "remux_server::request", method = %request.method(), "→");
                })
                .on_response(|response: &axum::http::Response<axum::body::Body>, latency: std::time::Duration, span: &tracing::Span| {
                    span.in_scope(|| {
                        debug!(target: "remux_server::request", status = %response.status().as_u16(), latency_ms = %latency.as_millis(), "←");
                    });
                }),
        )
        .layer(cors);

    Ok((router, ctx))
}

#[derive(Clone)]
pub struct AppContext {
    pub config: Config,
    pub db: sqlx::SqlitePool,
    pub store: Store,
    /// Per-endpoint latency metrics. Collection is gated behind
    /// [`Config::metrics_enabled`]; see [`metrics`].
    pub metrics: metrics::Metrics,
    pub signals: signals::Signals,
    pub sessions: playback_session::PlaybackSessionManager,
    pub torrent: Arc<torrent::TorrentManager>,
    pub ws_tx: tokio::sync::broadcast::Sender<ws::WsEvent>,
    pub default_web_client: Arc<tokio::sync::RwLock<String>>,
    /// Present in filesystem builds; `None` in desktop (assets are embedded).
    pub web_paths: Option<FilesystemPaths>,
    /// Whether Remux Web is served at `/remux` with an `index.html` to open.
    pub remux_web_installed: bool,
    pub addons: addons::AddonService,
    /// When this server process started.
    pub started_at: chrono::DateTime<chrono::Utc>,
}

impl AppContext {
    /// Stop every playback session (exiting runs no destructors, so ffmpeg
    /// would outlive remux) and refuse new transcodes, then shut down
    /// background services (torrent DHT, etc.) to release sockets immediately.
    /// Call this when the server is stopping.
    pub async fn shutdown(&self) {
        self.torrent
            .shutdown()
            .await;
    }
}

#[derive(Clone)]
pub struct AppState {
    pub ctx: AppContext,
    pub tasks: tasks::TaskService,
}

fn default_data_dir() -> std::path::PathBuf {
    dirs::data_dir()
        .map(|d| d.join("remux"))
        .unwrap_or_else(|| std::path::PathBuf::from("/data"))
}

fn default_web_path() -> String {
    default_data_dir()
        .join("jellyfin-web")
        .to_str()
        .map(str::to_owned)
        .unwrap_or_else(|| "/data/jellyfin-web".to_string())
}

fn default_remux_web_path() -> String {
    default_data_dir()
        .join("remux-web")
        .to_str()
        .map(str::to_owned)
        .unwrap_or_else(|| "/data/remux-web".to_string())
}

fn default_dashboard_path() -> String {
    default_data_dir()
        .join("dashboard")
        .to_str()
        .map(str::to_owned)
        .unwrap_or_else(|| "/data/dashboard".to_string())
}

fn default_host() -> std::net::IpAddr {
    std::net::Ipv4Addr::UNSPECIFIED.into()
}

fn default_port() -> u16 {
    3000
}

fn default_hls_first_segment_secs() -> Option<u32> {
    None // Disabled: short first segment creates a gap (2s then wait for next 6s keyframe)
    // which prevents the player from building a buffer. Enable explicitly for
    // low-bitrate or live content where fast first-frame is critical.
}

fn default_torrent_http_port() -> u16 {
    9876
}

/// Serializes a set secret as `"<redacted>"`, so the logged config doesn't
/// carry it.
fn serialize_redacted<S: serde::Serializer>(
    value: &Option<String>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match value {
        Some(_) => serializer.serialize_some("<redacted>"),
        None => serializer.serialize_none(),
    }
}

#[derive(Deserialize, Serialize, Debug, Clone)]
pub struct Config {
    #[serde(default = "default_music_cache_bytes")]
    pub music_cache_bytes: u64,
    /// Number of upcoming queue tracks to acquire after playback starts (0 disables).
    #[serde(default = "default_music_prefetch_tracks")]
    pub music_prefetch_tracks: usize,
    #[serde(default = "default_music_cache_entry_bytes")]
    pub music_cache_entry_bytes: u64,
    #[serde(default = "default_data_dir")]
    pub data_dir: std::path::PathBuf,
    /// `None` means derive from `data_dir` — call `resolve()` after loading.
    pub database_url: Option<String>,
    /// Read-only path to a retired Jellyfin database used to migrate passwords
    /// during a short, explicitly configured cutover window.
    #[serde(default)]
    pub legacy_jellyfin_db_path: Option<std::path::PathBuf>,
    /// Short first HLS segment in seconds for faster first frame. Encoded
    /// video forces keyframes so only the opener is short; copied video runs
    /// the whole stream at this cadence. Set to `null` or `0` to disable.
    #[serde(default = "default_hls_first_segment_secs")]
    pub hls_first_segment_secs: Option<u32>,
    /// RFC 3339 deadline for legacy Jellyfin password migration.
    #[serde(default)]
    pub legacy_jellyfin_auth_expires_at: Option<String>,
    /// `None` means derive from `data_dir` — call `resolve()` after loading.
    pub torrent_data_dir: Option<String>,
    /// Address the HTTP server listens on. Defaults to every IPv4 interface;
    /// `127.0.0.1` keeps it behind a reverse proxy on the same host, `::`
    /// listens on IPv6 as well.
    #[serde(default = "default_host")]
    pub host: std::net::IpAddr,
    #[serde(default = "default_port")]
    pub port: u16,
    /// Explicit port for the internal torrent HTTP server.
    /// When absent the OS picks a free ephemeral port.
    #[serde(default = "default_torrent_http_port_opt")]
    pub torrent_http_port: Option<u16>,
    /// Log queries that exceed this threshold in milliseconds. Defaults to 10 000 ms.
    #[serde(default = "default_slow_query_threshold_ms")]
    pub slow_query_threshold_ms: u64,
    /// Disable the DHT gossip socket. Useful when no Torznab sources are
    /// configured or when running in a restricted network environment.
    #[serde(default)]
    pub disable_dht: bool,
    /// Skip running `StartupTrigger`-tagged tasks (e.g. the default library
    /// refresh) during `init_app`. Only meant for test/benchmark harnesses
    /// that bulk-write their own fixture data immediately after startup —
    /// letting the real startup tasks run concurrently races the same
    /// tables and can corrupt fixture writes.
    #[serde(default)]
    pub disable_startup_tasks: bool,
    /// TCP port range for librqbit peer connections.  Announced to trackers so
    /// they return us in peer lists.  Defaults to 6881.  Does not need to be
    /// forwarded/open for outbound-only operation, but must be a real port
    /// (not 0) or many trackers will reject the announce.
    #[serde(default = "default_torrent_peer_port")]
    pub torrent_peer_port: Option<u16>,
    /// Path to the bgutil-pot binary used by yt-dlp for YouTube POT token generation.
    #[serde(default = "default_bgutil_script_path")]
    pub bgutil_script_path: std::path::PathBuf,
    #[serde(default = "default_ytdlp_executable")]
    pub ytdlp_executable: std::path::PathBuf,
    #[serde(default, skip_serializing)]
    pub ytdlp_extra_args: Vec<String>,
    /// Base URL for the TMDB API. Overridable for testing.
    #[serde(default = "default_tmdb_base_url")]
    pub tmdb_base_url: String,
    /// Base URL for the Trakt API. Overridable for testing.
    #[serde(default = "default_trakt_base_url")]
    pub trakt_base_url: String,
    /// Optional cap on how many orphaned local tracks the `GroupLocalMusic`
    /// task groups per run. `None` (the default) processes every orphaned
    /// local track; set a small value to validate tag-based grouping on a
    /// subset before committing to a full library pass.
    #[serde(default)]
    pub group_local_music_limit: Option<i64>,
    /// Request timeout (seconds) for the shared addon HTTP client used by
    /// metadata, lyrics, and stream-resolver addons. Bounds how long a single
    /// upstream request may hang before it becomes a retryable failure, so a
    /// stalled resolver cannot pin a playback resolution indefinitely.
    /// Defaults to 20.
    #[serde(default = "default_addon_http_timeout_secs")]
    pub addon_http_timeout_secs: u64,
    /// Connect timeout (seconds) for the shared addon HTTP client. Defaults to 8.
    #[serde(default = "default_addon_http_connect_timeout_secs")]
    pub addon_http_connect_timeout_secs: u64,
    /// Per-addon budget (seconds) for one stream resolution of a video item.
    /// Torrent indexers are legitimately slow, so this stays generous.
    /// Defaults to 10.
    #[serde(default = "default_stream_addon_timeout_secs")]
    pub stream_addon_timeout_secs: u64,
    /// Per-addon budget (seconds) for one stream resolution of a music item
    /// (track, album, artist). Music clients resolve song by song, so a
    /// video-sized budget makes a track list unusable and lets a single dead
    /// provider cost seconds per song. Defaults to 3.
    #[serde(default = "default_music_stream_addon_timeout_secs")]
    pub music_stream_addon_timeout_secs: u64,
    /// Total resolution and complete-object qualification budget (seconds)
    /// for a track, including local lookup and bounded remote fallback races.
    /// Also used by legacy album/artist fallback resolution. Defaults to 20.
    #[serde(default = "default_music_fallback_stream_addon_timeout_secs")]
    pub music_fallback_stream_addon_timeout_secs: u64,
    /// Directory for server log files (daily-rolled `remux.log`), surfaced by
    /// the admin dashboard's Logs page. `None` derives `<data_dir>/log` in
    /// [`Config::resolve`]. Kept separate from client-log uploads
    /// (`<data_dir>/logs`, see `api/client_log.rs`).
    pub log_dir: Option<String>,
    /// Enable per-endpoint latency collection ([`metrics`]) and the
    /// admin-gated `GET /remux/metrics` snapshot endpoint. Off by default so
    /// production pays only a single bool check per request. Meant for
    /// benchmarking and A/B profiling.
    #[serde(default)]
    pub metrics_enabled: bool,
    /// Persist sampled request and playback telemetry for the admin dashboard.
    /// Unlike the legacy in-memory benchmark metrics this survives restarts.
    #[serde(default = "default_telemetry_enabled")]
    pub telemetry_enabled: bool,
    /// Healthy request sample rate. Errors and slow requests are always kept.
    #[serde(default = "default_telemetry_sample_rate")]
    pub telemetry_sample_rate: f64,
    #[serde(default = "default_telemetry_slow_request_ms")]
    pub telemetry_slow_request_ms: u64,
    /// Base URL for RemuxDB. When set, probe results are submitted after each
    /// live probe. Set to null to disable submission.
    #[serde(default = "default_remuxdb_url")]
    pub remuxdb_url: Option<String>,
    #[serde(default = "default_db_max_connections")]
    pub db_max_connections: u32,
    #[serde(default)]
    pub discord_client_id: String,
    #[serde(default, skip_serializing)]
    pub discord_client_secret: String,
    #[serde(default, skip_serializing)]
    pub discord_bot_token: String,
    #[serde(default)]
    pub discord_guild_id: String,
    #[serde(default)]
    pub discord_redirect_uri: String,
    #[serde(default)]
    pub discord_jellyflix_role_id: String,
    #[serde(default, skip_serializing)]
    pub gateway_attribution_key: String,
    #[serde(default)]
    pub gateway_attribution_origin: String,
    #[serde(default = "default_activity_log_retention_days")]
    pub activity_log_retention_days: u32,
    #[serde(default = "default_jellyfin_version")]
    pub jellyfin_version: String,
    /// Log file output is best-effort; stdout logging remains enabled when false.
    #[serde(default = "default_log_file_enabled")]
    pub log_file_enabled: bool,
    /// Optional log directory; defaults to `<data_dir>/logs` after `resolve()`.
    #[serde(default)]
    pub log_dir: Option<std::path::PathBuf>,
    /// Maximum number of rolling log files retained. Zero disables the count cap.
    #[serde(default = "default_log_file_max_files")]
    pub log_file_max_files: usize,
    /// Age-based log retention in days; zero disables age-based cleanup.
    #[serde(default = "default_log_file_retention_days")]
    pub log_file_retention_days: u32,
    /// OTLP gRPC endpoint (e.g. `http://jaeger-collector:4317`) to export
    /// tracing spans to. `None` (the default) disables tracing export
    /// entirely — normal log output is unaffected either way.
    pub otlp_endpoint: Option<String>,
}

fn default_jellyfin_version() -> String {
    "12.4.0".to_string()
}

fn default_remuxdb_url() -> Option<String> {
    Some("https://remuxdb.1632022.xyz".to_string())
}

fn default_activity_log_retention_days() -> u32 {
    90
}

fn default_db_max_connections() -> u32 {
    5
}

fn default_telemetry_enabled() -> bool {
    true
}

fn default_telemetry_sample_rate() -> f64 {
    1.0
}

fn default_telemetry_slow_request_ms() -> u64 {
    1_000
}

fn default_addon_http_timeout_secs() -> u64 {
    20
}

fn default_addon_http_connect_timeout_secs() -> u64 {
    8
}

fn default_stream_addon_timeout_secs() -> u64 {
    10
}

fn default_music_stream_addon_timeout_secs() -> u64 {
    3
}

fn default_music_fallback_stream_addon_timeout_secs() -> u64 {
    20
}

fn default_tmdb_base_url() -> String {
    "https://api.themoviedb.org/3/".to_string()
}

fn default_cinemeta_base_url() -> String {
    sdks::cinemeta::DEFAULT_BASE_URL.to_string()
}

fn default_bgutil_script_path() -> std::path::PathBuf {
    std::path::PathBuf::from("/usr/local/bin/bgutil-pot")
}

fn default_slow_query_threshold_ms() -> u64 {
    10_000
}

fn default_torrent_http_port_opt() -> Option<u16> {
    Some(default_torrent_http_port())
}

fn default_torrent_peer_port() -> Option<u16> {
    Some(6881)
}

impl Config {
    pub fn legacy_jellyfin_auth_enabled(&self) -> bool {
        self.legacy_jellyfin_db_path
            .is_some()
            && self
                .legacy_jellyfin_auth_expires_at
                .as_deref()
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .is_some_and(|expires_at| expires_at > chrono::Utc::now())
    }

    /// Fill in `None` fields that derive from `data_dir`. Call once after loading.
    pub fn resolve(mut self) -> Self {
        if self
            .database_url
            .is_none()
        {
            self.database_url = Some(format!(
                "sqlite://{}?mode=rwc",
                self.data_dir
                    .join("db.sqlite")
                    .display()
            ));
        }
        if self
            .torrent_data_dir
            .is_none()
        {
            self.torrent_data_dir = Some(
                self.data_dir
                    .join("torrents")
                    .to_string_lossy()
                    .into_owned(),
            );
        }
        if self
            .log_dir
            .is_none()
        {
            self.log_dir = Some(
                self.data_dir
                    .join("log")
                    .to_string_lossy()
                    .into_owned(),
            );
        }
        self
    }
}

fn default_ytdlp_executable() -> std::path::PathBuf {
    "yt-dlp".into()
}

fn default_music_prefetch_tracks() -> usize {
    2
}

fn default_music_cache_bytes() -> u64 {
    10 * 1024 * 1024 * 1024
}
fn default_music_cache_entry_bytes() -> u64 {
    512 * 1024 * 1024
}

impl Default for Config {
    fn default() -> Self {
        Self {
            music_cache_bytes: default_music_cache_bytes(),
            music_prefetch_tracks: default_music_prefetch_tracks(),
            music_cache_entry_bytes: default_music_cache_entry_bytes(),
            data_dir: default_data_dir(),
            database_url: None,
            legacy_jellyfin_db_path: None,
            legacy_jellyfin_auth_expires_at: None,
            hls_first_segment_secs: default_hls_first_segment_secs(),
            torrent_data_dir: None,
            host: default_host(),
            port: default_port(),
            torrent_http_port: default_torrent_http_port_opt(),
            slow_query_threshold_ms: default_slow_query_threshold_ms(),
            disable_dht: false,
            disable_startup_tasks: false,
            torrent_peer_port: default_torrent_peer_port(),
            bgutil_script_path: default_bgutil_script_path(),
            ytdlp_executable: default_ytdlp_executable(),
            ytdlp_extra_args: Vec::new(),
            tmdb_base_url: default_tmdb_base_url(),
            trakt_base_url: default_trakt_base_url(),
            group_local_music_limit: None,
            addon_http_timeout_secs: default_addon_http_timeout_secs(),
            addon_http_connect_timeout_secs: default_addon_http_connect_timeout_secs(),
            stream_addon_timeout_secs: default_stream_addon_timeout_secs(),
            music_stream_addon_timeout_secs: default_music_stream_addon_timeout_secs(),
            music_fallback_stream_addon_timeout_secs:
                default_music_fallback_stream_addon_timeout_secs(),
            log_dir: None,
            metrics_enabled: false,
            telemetry_enabled: default_telemetry_enabled(),
            telemetry_sample_rate: default_telemetry_sample_rate(),
            telemetry_slow_request_ms: default_telemetry_slow_request_ms(),
            remuxdb_url: default_remuxdb_url(),
            db_max_connections: default_db_max_connections(),
            discord_client_id: String::new(),
            discord_client_secret: String::new(),
            discord_bot_token: String::new(),
            discord_guild_id: String::new(),
            discord_redirect_uri: String::new(),
            discord_jellyflix_role_id: String::new(),
            gateway_attribution_key: String::new(),
            gateway_attribution_origin: String::new(),
            activity_log_retention_days: default_activity_log_retention_days(),
            jellyfin_version: default_jellyfin_version(),
            log_file_enabled: default_log_file_enabled(),
            log_dir: None,
            log_file_max_files: default_log_file_max_files(),
            log_file_retention_days: default_log_file_retention_days(),
            otlp_endpoint: None,
        }
        .resolve()
    }
}

pub fn rewrite_request_uri<B>(mut req: http::Request<B>) -> http::Request<B> {
    let uri = req.uri();
    let mut path = uri
        .path()
        .replace("/emby", "");
    if path.is_empty() {
        path = "/".to_string();
    }

    // Keep file paths case-sensitive (Linux filesystems are case-sensitive).
    // Only normalize API-style routes that don't look like files, plus known
    // API file endpoints (for example /Videos/.../Stream.vtt).
    let last_segment = path
        .rsplit('/')
        .next()
        .unwrap_or_default();
    let is_file_like = last_segment.contains('.');
    let lower_path = path.to_ascii_lowercase();
    let api_file_like = is_file_like
        && (lower_path.starts_with("/videos/")
            || lower_path.starts_with("/audio/")
            || lower_path.starts_with("/items/")
            || lower_path.starts_with("/mediasegments/")
            || lower_path.starts_with("/sessions/"));
    let smart_lower_path: String = path
        .split('/')
        .map(|seg| {
            if seg
                .chars()
                .all(|c| c.is_ascii_alphanumeric())
            {
                seg.to_ascii_lowercase()
            } else {
                seg.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("/");

    // Remux Web has path routes whose segments are case-sensitive (names,
    // ids), unlike the API keywords normalised below. Leave its paths alone.
    let is_remux_web = path.eq_ignore_ascii_case("/remux")
        || path
            .to_ascii_lowercase()
            .starts_with("/remux/");

    let new_path = if path == "/" || is_remux_web {
        path
    } else if is_file_like && !api_file_like {
        // Static file — preserve original casing.
        path
    } else if api_file_like {
        // Known API file endpoint (HLS, VTT …) — full lowercase so the route
        // and file-extension both match our lowercase handler definitions.
        lower_path
    } else {
        // Regular API route — lowercase route keywords, preserve param values.
        smart_lower_path
    };

    let query = uri
        .query()
        .map(|q| format!("?{}", q))
        .unwrap_or_default();

    let new_uri = http::Uri::builder()
        .path_and_query(format!("{}{}", new_path, query))
        .build()
        .unwrap_or_else(|_| uri.clone());

    *req.uri_mut() = new_uri;
    req
}

/// Initialise tracing: a compact stdout layer plus, when `log_dir` is given, a
/// daily-rolled `remux-<date>.log` file layer (ANSI stripped, so downloaded
/// logs are clean text).
///
/// The returned [`WorkerGuard`](tracing_appender::non_blocking::WorkerGuard)
/// **must be held for the process lifetime** — dropping it stops the background
/// writer and silently discards buffered log lines. Returns `None` when no file
/// layer was installed (no `log_dir`, or the directory could not be created).
#[must_use = "hold the returned WorkerGuard for the process lifetime or file logs are dropped"]
pub fn setup_logging(
    log_dir: Option<&std::path::Path>,
) -> Option<tracing_appender::non_blocking::WorkerGuard> {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("warn,remux=info"));

    let fmt_layer = fmt::layer()
        .with_timer(fmt::time::ChronoLocal::new("%H:%M:%S".to_string()))
        .with_target(true)
        .with_line_number(true)
        .with_file(false)
        .compact();

    // Optional rolling file layer. Keep upstream's desktop-friendly filename
    // convention while retaining a non-blocking writer guard for safe flushes.
    let (file_layer, guard) = match log_dir {
        Some(dir) => match std::fs::create_dir_all(dir) {
            Ok(()) => {
                let appender = tracing_appender::rolling::Builder::new()
                    .rotation(tracing_appender::rolling::Rotation::DAILY)
                    .filename_prefix("remux-")
                    // No leading dot: tracing-appender joins prefix/date/suffix
                    // with `.`, so ".log" would yield `..log` filenames.
                    .filename_suffix("log")
                    .build(dir)
                    .expect("failed to create log appender");
                let (writer, guard) = tracing_appender::non_blocking(appender);
                let layer = fmt::layer()
                    .with_ansi(false)
                    .with_writer(writer)
                    .with_timer(fmt::time::ChronoLocal::new(
                        "%Y-%m-%d %H:%M:%S%.3f".to_string(),
                    ))
                    .with_target(true)
                    .with_line_number(true)
                    .with_file(false)
                    .compact();
                (Some(layer), Some(guard))
            }
            Err(e) => {
                eprintln!(
                    "warning: could not create log dir {}: {e}; file logging disabled",
                    dir.display()
                );
                (None, None)
            }
        },
        None => (None, None),
    };

    // FmtSpan::CLOSE makes every span passing through a layer log its own
    // duration on exit. Scoped to the `remux_server::metadata_refresh`
    // target only (every refresh-pipeline span sets this explicitly) via a
    // dedicated layer + per-layer filter, rather than applied to fmt_layer/
    // file_layer above — those cover the whole app, and every other
    // `#[instrument]`'d function (playback, subtitles, etc.) would otherwise
    // start emitting close events too, at whatever level it happens to be
    // instrumented at (often its default of INFO).
    let refresh_span_layer = fmt::layer()
        .with_timer(fmt::time::ChronoLocal::new("%H:%M:%S".to_string()))
        .with_target(true)
        .with_line_number(true)
        .with_file(false)
        .with_span_events(fmt::format::FmtSpan::CLOSE)
        .compact()
        .with_filter(
            tracing_subscriber::filter::Targets::new()
                .with_target("remux_server::metadata_refresh", tracing::Level::TRACE),
        );

    let otel_layer = otlp_endpoint.and_then(build_otel_layer);

    tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer)
        .with(file_layer)
        .with(refresh_span_layer)
        .with(otel_layer)
        .try_init()
        .ok(); // try_init + ok() so tests don't panic on repeated calls

    guard
}

tokio::task_local! {
    /// Method and URI of the request being handled, so a server error can
    /// name the request that failed without putting the URI on every log line.
    static REQUEST: (axum::http::Method, axum::http::Uri);
}

async fn scope_request(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let current = (
        request
            .method()
            .clone(),
        request
            .uri()
            .clone(),
    );
    REQUEST
        .scope(current, next.run(request))
        .await
}

fn record_request_on_span() {
    let _ = REQUEST.try_with(|(method, uri)| {
        let span = tracing::Span::current();
        span.record("method", tracing::field::display(method));
        span.record("uri", tracing::field::display(logging::loggable_uri(uri)));
    });
}

fn log_api_error(err: &axum_anyhow::ApiError) {
    let status = err.status();
    let is_server_error = status.is_server_error();
    if is_server_error {
        record_request_on_span();
    }
    if let Some(cause) = err.error() {
        if is_server_error {
            error!(
                status = %status,
                title = %err.title(),
                detail = %err.detail(),
                cause = %format!("{:#}", cause),
                "api error"
            );
        } else {
            debug!(
                status = %status,
                title = %err.title(),
                detail = %err.detail(),
                cause = %format!("{:#}", cause),
                "api error"
            );
        }
    } else if is_server_error {
        error!(
            status = %status,
            title = %err.title(),
            detail = %err.detail(),
            "api error"
        );
    } else {
        debug!(
            status = %status,
            title = %err.title(),
            detail = %err.detail(),
            "api error"
        );
    }
}

#[cfg(test)]
mod api_error_log_tests {
    use super::{log_api_error, scope_request};
    use axum::http::StatusCode;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Capture {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap()
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Capture {
        type Writer = Capture;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    async fn logged(status: StatusCode) -> String {
        use tower::ServiceExt;
        use tracing::Instrument;

        let capture = Capture::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(capture.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .finish();
        let _default = tracing::subscriber::set_default(subscriber);
        let router = axum::Router::new()
            .route(
                "/Items",
                axum::routing::get(move || async move {
                    let err = axum_anyhow::ApiError::builder()
                        .status(status)
                        .build();
                    log_api_error(&err);
                    err
                }),
            )
            .layer(axum::middleware::from_fn(scope_request));
        let request = axum::http::Request::builder()
            .uri("/Items?ParentId=1&api_key=secret")
            .body(axum::body::Body::empty())
            .unwrap();
        let span = tracing::info_span!(
            "request",
            user = tracing::field::Empty,
            method = tracing::field::Empty,
            uri = tracing::field::Empty
        );
        let response = router
            .oneshot(request)
            .instrument(span)
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        String::from_utf8(
            capture
                .0
                .lock()
                .unwrap()
                .clone(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn server_errors_log_the_request_method_and_redacted_uri() {
        let line = logged(StatusCode::INTERNAL_SERVER_ERROR).await;
        assert!(line.contains("method=GET"), "{line}");
        assert!(
            line.contains("uri=/Items?ParentId=1&api_key=<redacted>"),
            "{line}"
        );
        assert!(!line.contains("secret"), "{line}");
    }

    #[tokio::test]
    async fn client_errors_do_not_log_the_request_uri() {
        let line = logged(StatusCode::NOT_FOUND).await;
        assert!(line.contains("api error"), "{line}");
        assert!(!line.contains("uri="), "{line}");
    }
}

#[cfg(test)]
pub mod integration_test;

#[cfg(test)]
mod rewrite_uri_tests {
    use super::rewrite_request_uri;

    fn rewrite(path: &str) -> String {
        let req = http::Request::builder()
            .method("GET")
            .uri(path)
            .body(())
            .unwrap();
        rewrite_request_uri(req)
            .uri()
            .path()
            .to_string()
    }

    /// `/remux/` lost its trailing slash here, so the web client service
    /// redirected it back to `/remux/` and the browser looped.
    #[test]
    fn keeps_the_remux_web_mount_and_its_paths_untouched() {
        assert_eq!(rewrite("/remux/"), "/remux/");
        assert_eq!(rewrite("/remux"), "/remux");
        assert_eq!(rewrite("/remux/assets/App.js"), "/remux/assets/App.js");
        assert_eq!(
            rewrite("/remux/library/Some-Name"),
            "/remux/library/Some-Name"
        );
        assert_eq!(
            rewrite("/remux/library/Some-Name/"),
            "/remux/library/Some-Name"
        );
    }

    #[test]
    fn lowercases_alpha_keyword_segments() {
        assert_eq!(rewrite("/Items/Sessions"), "/items/sessions");
        assert_eq!(rewrite("/Genres"), "/genres");
    }

    #[test]
    fn lowercases_keyword_with_digits() {
        assert_eq!(rewrite("/Items/Filters2"), "/items/filters2");
        assert_eq!(rewrite("/Hls1"), "/hls1");
    }

    #[test]
    fn preserves_uuid_param_values() {
        assert_eq!(
            rewrite("/Items/f27caa37-e514-2225-cced-ed48f6553502"),
            "/items/f27caa37-e514-2225-cced-ed48f6553502"
        );
        assert_eq!(
            rewrite("/Items/F27CAA37-E514-2225-CCED-ED48F6553502"),
            "/items/F27CAA37-E514-2225-CCED-ED48F6553502"
        );
    }

    #[test]
    fn leaves_special_char_device_ids_alone() {
        let path = "/Sessions/Play/YWJjMTIz%7Cabc";
        let rewritten = rewrite(path);
        assert!(rewritten.starts_with("/sessions/play/"));
        assert!(rewritten.contains("YWJjMTIz%7Cabc"));
    }
}

#[cfg(test)]
mod config_log_tests {
    use super::Config;

    #[test]
    fn the_logged_config_hides_ytdlp_extra_args() {
        let config = Config {
            ytdlp_extra_args: Some("--password hunter2".into()),
            ..Default::default()
        };
        let logged = serde_json::to_string(&config).unwrap();
        assert!(!logged.contains("hunter2"), "{logged}");
        assert!(
            logged.contains(r#""ytdlp_extra_args":"<redacted>""#),
            "{logged}"
        );
    }
}
