#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use anyhow::Result;
use clap::Parser;
use remux_server::{Config, FilesystemPaths, serve, setup_logging};
use serde::Deserialize;
use std::path::PathBuf;

#[derive(Parser)]
#[command(about = "Remux media server")]
struct Cli {
    #[arg(long, help = "Data directory")]
    datadir: Option<PathBuf>,
    #[arg(long, help = "Bind address")]
    host: Option<std::net::IpAddr>,
    #[arg(long, help = "HTTP port")]
    port: Option<u16>,
    #[arg(long, help = "SQLite database URL")]
    database_url: Option<String>,
    #[arg(long, help = "Path to ffmpeg binary")]
    ffmpeg: Option<PathBuf>,
    #[arg(long, help = "Path to ffprobe binary")]
    ffprobe: Option<PathBuf>,
}

#[derive(Deserialize)]
struct CliConfig {
    #[serde(flatten)]
    base: Config,
    #[serde(flatten)]
    paths: FilesystemPaths,
}

fn load_cli_config(
    cfg: &str,
    env: config::Environment,
) -> Result<CliConfig, config::ConfigError> {
    config::Config::builder()
        .add_source(config::File::with_name(cfg).required(false))
        .add_source(env.try_parsing(true))
        .build()?
        .try_deserialize()
}

fn load_paths() -> FilesystemPaths {
    FilesystemPaths::load_from_env()
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let cli = Cli::parse();

    // Bootstrap ffmpeg paths before Config loads (they're read as bare env vars).
    remux_server::tools::set_paths(
        cli.ffmpeg
            .as_ref()
            .map(|p| {
                p.to_string_lossy()
                    .into_owned()
            }),
        cli.ffprobe
            .as_ref()
            .map(|p| {
                p.to_string_lossy()
                    .into_owned()
            }),
    );

    let cfg = std::env::var("CONFIG").unwrap_or_else(|_| "/data/config".to_string());
    let cli_config = load_cli_config(&cfg, config::Environment::default())?;
    let mut config = cli_config.base;

    // CLI args win over env.
    if let Some(v) = cli.datadir {
        config.data_dir = v;
    }
    if let Some(v) = cli.host {
        config.host = v;
    }
    if let Some(v) = cli.port {
        config.port = v;
    }
    if let Some(v) = cli.database_url {
        config.database_url = Some(v);
    }
    if let Some(v) = cli.otlp_endpoint {
        config.otlp_endpoint = Some(v);
    }

    let config = config.resolve();
    // Logging starts after config and CLI resolution so file logs use the
    // final directory; retain the guard through the server lifetime.
    let _log_guard = setup_logging(
        config
            .log_dir
            .as_deref()
            .map(std::path::Path::new),
    );
    serve(config, cli_config.paths).await
}

#[cfg(test)]
mod tests {
    use remux_server::load_config;
    #[test]
    fn parses_port_from_string_environment_value() {
        let env = config::Environment::default().source(Some({
            let mut env = config::Map::new();
            env.insert("PORT".into(), "5000".into());
            env
        }));

        let config = load_cli_config("/tmp/remux-missing-test-config", env).unwrap();

        assert_eq!(
            config
                .base
                .port,
            5000
        );
    }

    #[test]
    fn parses_host_from_environment_value() {
        let env = config::Environment::default().source(Some({
            let mut env = config::Map::new();
            env.insert("HOST".into(), "::".into());
            env
        }));

        let config = load_config(env).unwrap();

        assert_eq!(
            config.host,
            std::net::IpAddr::from(std::net::Ipv6Addr::UNSPECIFIED)
        );
    }

    #[test]
    fn parses_log_file_settings_from_environment_values() {
        let env = config::Environment::default().source(Some({
            let mut env = config::Map::new();
            env.insert("LOG_FILE_ENABLED".into(), "false".into());
            env.insert("LOG_DIR".into(), "/tmp/remux-logs".into());
            env.insert("LOG_FILE_MAX_FILES".into(), "7".into());
            env
        }));

        let config = load_config(env)
            .unwrap()
            .resolve();
        assert!(!config.log_file_enabled);
        assert_eq!(
            config
                .log_dir
                .unwrap(),
            std::path::PathBuf::from("/tmp/remux-logs")
        );
        assert_eq!(config.log_file_max_files, 7);
    }

    #[test]
    fn web_paths_and_ytdlp_args_come_from_the_environment() {
        let env = config::Environment::default().source(Some({
            let mut env = config::Map::new();
            env.insert("WEB_PATH".into(), "/srv/web".into());
            env.insert("REMUX_WEB_PATH".into(), "/srv/remux-web".into());
            env.insert("YTDLP_EXTRA_ARGS".into(), "--a --b".into());
            env
        }));

        let config = load_config(env).unwrap();

        assert_eq!(
            config
                .paths
                .web_path,
            "/srv/web"
        );
        assert_eq!(
            config
                .paths
                .remux_web_path,
            "/srv/remux-web"
        );
        assert_eq!(
            config
                .ytdlp_extra_args
                .as_deref(),
            Some("--a --b")
        );
    }

    #[test]
    fn host_defaults_to_every_ipv4_interface() {
        let config = load_config(
            config::Environment::default().source(Some(config::Map::new())),
        )
        .unwrap();

        assert_eq!(
            config.host,
            std::net::IpAddr::from(std::net::Ipv4Addr::UNSPECIFIED)
        );
    }
}
