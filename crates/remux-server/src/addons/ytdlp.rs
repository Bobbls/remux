use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use serde::Deserialize;
use std::{path::PathBuf, sync::Arc};
use tokio::process::Command;
use tracing::{debug, warn};
use uuid::Uuid;

use super::{
    AddonCapabilities, AddonKind, AddonMetadata, AddonOption, AddonOptionType,
    AddonPreset, AddonPresetRegistration, MediaKind, MetaAddon, ResourceType,
    SearchAddon, StreamAddon,
};
use crate::{
    AppContext, api,
    common::{HideConsole, TickUnit, ToRunTimeTicks},
    db,
};

pub struct YtDlpPreset;

impl AddonPreset for YtDlpPreset {
    fn id(&self) -> &'static str {
        "ytdlp"
    }

    fn metadata(&self) -> AddonMetadata {
        AddonMetadata {
            id: "ytdlp".to_string(),
            display_name: "yt-dlp".to_string(),
            description: "yt-dlp powered music stream resolution. Used \
                 for music via YouTube Music."
                .to_string(),
            icon: None,
            supported_resources: vec![AddonMetadata::simple_resource(
                ResourceType::Stream,
            )],
            supported_types: vec![MediaKind::Track],
            supported_resources_user: vec![ResourceType::Stream],
            supported_types_user: vec![MediaKind::Track],
            options: vec![
                AddonOption {
                    id: "cookies".to_string(),
                    name: "Cookies file".to_string(),
                    description: Some(
                        "Path to a Netscape-format cookies file passed to yt-dlp via \
                         --cookies."
                            .to_string(),
                    ),
                    required: false,
                    default: None,
                    kind: AddonOptionType::String,
                },
                AddonOption {
                    id: "cookies_content".to_string(),
                    name: "Cookies content".to_string(),
                    description: Some(
                        "Raw Netscape-format cookie text. Saved to the data directory \
                         and passed to yt-dlp via --cookies. Ignored when 'Cookies \
                         file' is set."
                            .to_string(),
                    ),
                    required: false,
                    default: None,
                    kind: AddonOptionType::String,
                },
            ],
        }
    }

    fn from_cfg(
        &self,
        _addon_id: Uuid,
        cfg: &serde_json::Value,
        config: &crate::Config,
    ) -> Result<AddonCapabilities> {
        let cookies = cfg
            .get("cookies")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                // Fallback for records saved before normalize_cfg was introduced.
                let content = cfg
                    .get("cookies_content")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())?;
                let path = config
                    .data_dir
                    .join("yt-dlp-cookies.txt");
                std::fs::write(&path, content).ok()?;
                Some(
                    path.to_string_lossy()
                        .into_owned(),
                )
            });
        let addon = Arc::new(YtDlpAddon {
            cookies,
            executable: config
                .ytdlp_executable
                .clone(),
            extra_args: config
                .ytdlp_extra_args
                .clone(),
            bgutil_script_path: config
                .bgutil_script_path
                .clone(),
            cache_dir: config
                .data_dir
                .join("cache/yt-dlp"),
        });
        Ok(AddonCapabilities {
            kind: Some(addon.clone()),
            meta: Some(addon.clone()),
            search: Some(addon.clone()),
            stream: Some(addon),
            ..Default::default()
        })
    }

    fn normalize_cfg(
        &self,
        mut cfg: serde_json::Value,
        config: &crate::Config,
    ) -> Result<serde_json::Value> {
        let content = cfg
            .get("cookies_content")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_owned);

        if let Some(content) = content {
            let path = config
                .data_dir
                .join("yt-dlp-cookies.txt");
            std::fs::write(&path, content)
                .context("failed to write cookies content to data dir")?;
            if let Some(obj) = cfg.as_object_mut() {
                obj.insert(
                    "cookies".to_string(),
                    serde_json::Value::String(
                        path.to_string_lossy()
                            .into_owned(),
                    ),
                );
                obj.remove("cookies_content");
            }
        }

        Ok(cfg)
    }
}

inventory::submit! {
    AddonPresetRegistration(|| Box::new(YtDlpPreset))
}

pub struct YtDlpAddon {
    cookies: Option<String>,
    /// `Config::ytdlp_extra_args`, split on whitespace.
    extra_args: Vec<String>,
    executable: PathBuf,
    extra_args: Vec<String>,
    bgutil_script_path: PathBuf,
    cache_dir: PathBuf,
}

impl YtDlpAddon {
    fn cache_args(&self) -> Vec<String> {
        vec![
            "--cache-dir".to_string(),
            self.cache_dir
                .to_string_lossy()
                .into_owned(),
        ]
    }
}

impl YtDlpAddon {
    fn bgutil_args(&self) -> Vec<String> {
        if !self
            .bgutil_script_path
            .exists()
        {
            return vec![];
        }
        vec![
            "--extractor-args".to_string(),
            format!(
                "youtubepot-bgutilscript:script_path={}",
                self.bgutil_script_path
                    .display()
            ),
        ]
    }

    fn cookies_args(&self) -> Vec<String> {
        match &self.cookies {
            Some(path) => vec!["--cookies".to_string(), path.clone()],
            None => vec![],
        }
    }
}

// ---------------------------------------------------------------------------
// Meta types
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct YtDlpMeta {
    #[serde(default)]
    title: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    duration: Option<f64>,
    #[serde(default)]
    thumbnail: Option<String>,
    #[serde(default)]
    thumbnails: Vec<YtDlpThumbnail>,
}

#[derive(Debug, Deserialize)]
struct YtDlpThumbnail {
    #[serde(default)]
    url: String,
    #[serde(default)]
    preference: Option<i64>,
    #[serde(default)]
    width: Option<u64>,
}

impl YtDlpMeta {
    fn best_thumbnail(&self) -> Option<&str> {
        if let Some(t) = self
            .thumbnails
            .iter()
            .filter(|t| {
                !t.url
                    .is_empty()
            })
            .max_by_key(|t| {
                (
                    t.preference
                        .unwrap_or(0),
                    t.width
                        .unwrap_or(0) as i64,
                )
            })
        {
            return Some(&t.url);
        }
        self.thumbnail
            .as_deref()
    }
}

// ---------------------------------------------------------------------------
// Search types
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct YtDlpEntry {
    #[serde(default)]
    id: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    thumbnail: Option<String>,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    webpage_url: Option<String>,
    #[serde(default)]
    duration: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct YtDlpPlaylist {
    #[serde(default)]
    id: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    thumbnail: Option<String>,
    #[serde(default)]
    entries: Vec<YtDlpEntry>,
}

// ---------------------------------------------------------------------------
// Stream types
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct YtDlpVideo {
    #[serde(default)]
    webpage_url: Option<String>,
    /// Needed to verify a *search* hit before serving it as the track.
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    duration: Option<f64>,
    /// Where the artist actually lives on YouTube: uploads are usually titled
    /// with just the song, and the artist is the channel.
    #[serde(default)]
    uploader: Option<String>,
    #[serde(default)]
    channel: Option<String>,
    #[serde(default)]
    artist: Option<String>,
    #[serde(default)]
    formats: Vec<YtDlpFormat>,
}

#[derive(Debug, Deserialize)]
struct YtDlpFormat {
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    vcodec: Option<String>,
    #[serde(default)]
    acodec: Option<String>,
    #[serde(default)]
    tbr: Option<f64>,
    #[serde(default)]
    abr: Option<f64>,
    #[serde(default)]
    asr: Option<f64>,
    #[serde(default)]
    audio_channels: Option<i32>,
    #[serde(default)]
    format_note: Option<String>,
    #[serde(default)]
    format_id: Option<String>,
    #[serde(default)]
    ext: Option<String>,
    #[serde(default)]
    container: Option<String>,
    /// Headers this format's CDN requires. YouTube's media hosts reject a
    /// request that does not carry the browser User-Agent yt-dlp negotiated
    /// with, so proxying the bare URL gets a 403.
    #[serde(default)]
    http_headers: std::collections::HashMap<String, String>,
}

impl YtDlpFormat {
    fn is_audio_only(&self) -> bool {
        let no_video = self
            .vcodec
            .as_deref()
            .map_or(false, |v| v == "none");
        let has_audio = self
            .acodec
            .as_deref()
            .map_or(false, |a| a != "none" && !a.is_empty());
        no_video && has_audio
    }

    fn bitrate(&self) -> Option<i64> {
        self.tbr
            .or(self.abr)
            .map(|b| (b * 1000.0) as i64)
    }

    fn label(&self) -> String {
        self.format_note
            .clone()
            .or_else(|| {
                self.format_id
                    .clone()
            })
            .unwrap_or_else(|| "audio".to_string())
    }

    fn container(&self) -> Option<String> {
        let raw = self
            .container
            .as_deref()
            .or(self
                .ext
                .as_deref());
        match raw {
            Some("mp3") => Some("mp3".to_string()),
            Some("m4a") | Some("mp4") => Some("mp4".to_string()),
            Some("opus") | Some("webm") => Some("webm".to_string()),
            Some(other) => Some(other.to_string()),
            None => None,
        }
    }

    fn normalized_codec(&self) -> Option<String> {
        self.acodec
            .as_deref()
            .filter(|c| *c != "none")
            .map(|c| normalize_codec(c).to_string())
    }
}

fn normalize_codec(codec: &str) -> &str {
    if codec.starts_with("mp4a") {
        "aac"
    } else {
        codec
    }
}

// ---------------------------------------------------------------------------
// YtDlpAddon methods
// ---------------------------------------------------------------------------

impl YtDlpAddon {
    async fn dump_json(&self, url_or_query: &str) -> Result<YtDlpVideo> {
        self.dump_videos(url_or_query)
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("yt-dlp returned no videos"))
    }

    async fn dump_videos(&self, url_or_query: &str) -> Result<Vec<YtDlpVideo>> {
        let output = Command::new(&self.executable)
            .kill_on_drop(true)
            .hide_console()
            .args([
                "--dump-json",
                "--no-playlist",
                "--quiet",
                "--no-warnings",
                url_or_query,
            ])
            .args(self.cookies_args())
            .args(self.cache_args())
            .args(&self.extra_args)
            .args(self.bgutil_args())
            .output()
            .await
            .context("failed to spawn yt-dlp")?;

        if !output
            .status
            .success()
        {
            let stderr = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("yt-dlp exited with {}: {}", output.status, stderr.trim());
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        stdout
            .lines()
            .filter(|line| {
                !line
                    .trim()
                    .is_empty()
            })
            .map(|line| {
                serde_json::from_str(line).context("failed to parse yt-dlp video JSON")
            })
            .collect()
    }

    async fn resolve_video(&self, media: &db::Media) -> Result<YtDlpVideo> {
        if let Some(url) = media
            .stream_info
            .as_ref()
            .and_then(|si| {
                si.descriptor
                    .as_http_url()
            })
        {
            return self
                .dump_json(url)
                .await;
        }
        if let Some(id) = &media
            .external_ids
            .youtube_id
        {
            if id.len() == 11
                && id
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
            {
                return self
                    .dump_json(&format!("https://www.youtube.com/watch?v={id}"))
                    .await;
            }
        }
        let query = format!("ytsearch3:{}", media.track_search_query());
        // One extraction supplies both identity evidence and negotiated formats.
        // Reject a bad first result without discarding later exact recordings.
        self.dump_videos(&query)
            .await?
            .into_iter()
            .find(|video| {
                youtube_search_matches(
                    &media.title,
                    media.artist_name(),
                    media.runtime,
                    CandidateArtist {
                        title: video
                            .title
                            .as_deref(),
                        uploader: video
                            .uploader
                            .as_deref(),
                        channel: video
                            .channel
                            .as_deref(),
                        artist: video
                            .artist
                            .as_deref(),
                    },
                    video.duration,
                )
            })
            .ok_or_else(|| super::RecordingUnavailable.into())
    }

    async fn run_flat_playlist(
        &self,
        url_or_query: &str,
        limit: usize,
    ) -> Result<YtDlpPlaylist> {
        let limit_str = limit.to_string();
        let output = Command::new(&self.executable)
            .kill_on_drop(true)
            .hide_console()
            .args([
                "--dump-single-json",
                "--flat-playlist",
                "--no-warnings",
                "--quiet",
                "--playlist-end",
                &limit_str,
                url_or_query,
            ])
            .args(self.cookies_args())
            .args(self.cache_args())
            .args(&self.extra_args)
            .args(self.bgutil_args())
            .output()
            .await
            .context("failed to spawn yt-dlp")?;

        if !output
            .status
            .success()
        {
            let stderr = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("yt-dlp exited with {}: {}", output.status, stderr.trim());
        }

        serde_json::from_slice(&output.stdout).with_context(|| {
            format!(
                "failed to parse yt-dlp flat-playlist JSON for '{}'",
                url_or_query
            )
        })
    }

    fn meta_can_refresh(&self, media: &db::Media) -> bool {
        media.kind == db::MediaKind::Track
            && media
                .stream_info
                .is_some()
    }

    async fn fetch_meta(&self, media: &db::Media) -> Result<Option<db::Media>> {
        if media.kind != db::MediaKind::Track {
            return Ok(None);
        }
        let url = media
            .stream_info
            .as_ref()
            .and_then(|si| {
                si.descriptor
                    .as_http_url()
                    .map(str::to_owned)
            })
            .or_else(|| {
                media
                    .external_ids
                    .youtube_id
                    .as_deref()
                    .map(|id| format!("https://www.youtube.com/watch?v={}", id))
            })
            .ok_or_else(|| {
                anyhow::anyhow!("track has no URL or youtube_id for metadata fetch")
            })?;

        let output = Command::new(&self.executable)
            .kill_on_drop(true)
            .hide_console()
            .args([
                "--dump-json",
                "--no-playlist",
                "--skip-download",
                "--quiet",
                "--no-warnings",
                &url,
            ])
            .args(self.cookies_args())
            .args(self.cache_args())
            .args(&self.extra_args)
            .args(self.bgutil_args())
            .output()
            .await
            .context("failed to spawn yt-dlp for metadata")?;

        if !output
            .status
            .success()
        {
            let stderr = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("yt-dlp metadata failed for '{}': {}", url, stderr.trim());
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        let line = stdout
            .lines()
            .find(|l| {
                !l.trim()
                    .is_empty()
            })
            .ok_or_else(|| {
                anyhow::anyhow!("yt-dlp produced no output for '{}'", url)
            })?;
        let meta: YtDlpMeta = serde_json::from_str(line).with_context(|| {
            format!("failed to parse yt-dlp metadata JSON for '{}'", url)
        })?;

        let thumbnail_url = meta
            .best_thumbnail()
            .map(|s| s.to_owned());
        let mut patch = db::Media {
            title: if meta
                .title
                .is_empty()
            {
                media
                    .title
                    .clone()
            } else {
                meta.title
            },
            description: meta
                .description
                .and_then(|d| db::NonEmptyString::try_new(d).ok()),
            runtime: meta
                .duration
                .map(|d| d as i64),
            ..Default::default()
        };
        if let Some(url) = thumbnail_url {
            patch.set_image(db::ImageKind::Primary, url);
        }
        Ok(Some(patch))
    }

    async fn search_tracks(&self, query: &str, limit: usize) -> Result<Vec<db::Media>> {
        let t = std::time::Instant::now();
        let yt_query = format!("ytsearch{}:{}", limit, query);

        let playlist = match self
            .run_flat_playlist(&yt_query, limit)
            .await
        {
            Ok(p) => p,
            Err(e) => {
                warn!(query, error = %e, "yt-dlp search failed");
                return Err(e);
            }
        };

        let results: Vec<_> = playlist
            .entries
            .into_iter()
            .map(|entry| {
                let watch_url = entry
                    .webpage_url
                    .or(entry.url)
                    .or_else(|| {
                        if !entry
                            .id
                            .is_empty()
                        {
                            Some(format!(
                                "https://www.youtube.com/watch?v={}",
                                entry.id
                            ))
                        } else {
                            None
                        }
                    });
                let mut media = db::Media {
                    id: crate::common::stable_media_uuid(
                        &db::MediaKind::Track,
                        &entry.id,
                    ),
                    title: entry.title,
                    kind: db::MediaKind::Track,
                    stream_info: watch_url.map(|u| crate::stream::StreamInfo {
                        descriptor: crate::stream::StreamDescriptor::http(u),
                        ..Default::default()
                    }),
                    runtime: entry
                        .duration
                        .map(|d| d as i64),
                    external_ids: db::ExternalIds {
                        youtube_id: Some(
                            entry
                                .id
                                .clone(),
                        ),
                        ..Default::default()
                    },
                    ..Default::default()
                };
                if let Some(url) = entry.thumbnail {
                    media.set_image(db::ImageKind::Primary, url);
                }
                media
            })
            .collect();

        debug!(
            query,
            count = results.len(),
            elapsed_ms = t
                .elapsed()
                .as_millis(),
            "yt-dlp track search done"
        );
        Ok(results)
    }

    async fn search_albums(&self, query: &str, limit: usize) -> Result<Vec<db::Media>> {
        debug!(query, limit, "yt-dlp album search starting");
        let t = std::time::Instant::now();

        let search_url = format!(
            "https://music.youtube.com/search?q={}&filter=albums",
            urlencoding::encode(query)
        );

        let output = Command::new(&self.executable)
            .kill_on_drop(true)
            .hide_console()
            .args([
                "--dump-single-json",
                "--flat-playlist",
                "--no-warnings",
                "--quiet",
                &search_url,
            ])
            .args(self.cookies_args())
            .args(self.cache_args())
            .args(&self.extra_args)
            .args(self.bgutil_args())
            .output()
            .await
            .context("failed to spawn yt-dlp for album search")?;

        if !output
            .status
            .success()
        {
            let stderr = String::from_utf8_lossy(&output.stderr);
            warn!(query, error = %stderr.trim(), "yt-dlp album stub search failed");
            return Ok(vec![]);
        }

        let json: serde_json::Value = serde_json::from_slice(&output.stdout)?;
        let album_urls: Vec<String> = json["entries"]
            .as_array()
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(|e| e["id"].as_str())
                    .filter(|id| id.starts_with("MPREb_"))
                    .take(limit.min(5))
                    .map(|id| format!("https://music.youtube.com/browse/{}", id))
                    .collect()
            })
            .unwrap_or_default();

        debug!(
            query,
            count = album_urls.len(),
            elapsed_ms = t
                .elapsed()
                .as_millis(),
            "yt-dlp album stubs fetched"
        );

        if album_urls.is_empty() {
            return Ok(vec![]);
        }

        let exe = self
            .executable
            .clone();
        let cookies_args = self.cookies_args();
        let futures: Vec<_> = album_urls
            .into_iter()
            .map(|url| {
                let exe = exe.clone();
                let cookies_args = cookies_args.clone();
                async move {
                    let output = Command::new(&exe)
                        .kill_on_drop(true)
                        .hide_console()
                        .args([
                            "--dump-single-json",
                            "--flat-playlist",
                            "--no-warnings",
                            "--quiet",
                            &url,
                        ])
                        .args(&cookies_args)
                        .args(&self.extra_args)
                        .args(self.bgutil_args())
                        .output()
                        .await
                        .ok()?;
                    if !output
                        .status
                        .success()
                    {
                        return None;
                    }
                    let playlist: YtDlpPlaylist =
                        serde_json::from_slice(&output.stdout).ok()?;
                    Some((url, playlist))
                }
            })
            .collect();

        let albums = futures_util::future::join_all(futures).await;

        let results: Vec<_> = albums
            .into_iter()
            .flatten()
            .map(|(url, playlist)| {
                let thumbnail = playlist
                    .thumbnail
                    .or_else(|| {
                        playlist
                            .entries
                            .first()
                            .and_then(|e| {
                                e.thumbnail
                                    .clone()
                            })
                    });
                let mut media = db::Media {
                    id: crate::common::stable_media_uuid(
                        &db::MediaKind::Album,
                        &playlist.id,
                    ),
                    title: playlist.title,
                    kind: db::MediaKind::Album,
                    stream_info: Some(crate::stream::StreamInfo {
                        descriptor: crate::stream::StreamDescriptor::http(url),
                        ..Default::default()
                    }),
                    external_ids: db::ExternalIds {
                        youtube_id: Some(
                            playlist
                                .id
                                .clone(),
                        ),
                        ..Default::default()
                    },
                    ..Default::default()
                };
                if let Some(url) = thumbnail {
                    media.set_image(db::ImageKind::Primary, url);
                }
                media
            })
            .collect();

        debug!(
            query,
            count = results.len(),
            elapsed_ms = t
                .elapsed()
                .as_millis(),
            "yt-dlp album search done"
        );
        Ok(results)
    }

    async fn get_streams_for(
        &self,
        media: &db::Media,
    ) -> Result<Vec<crate::stream::StreamInfo>> {
        let video = match self
            .resolve_video(media)
            .await
        {
            Ok(video) => video,
            Err(error) if error.is::<super::RecordingUnavailable>() => {
                return Ok(vec![]);
            }
            Err(error) => return Err(error),
        };

        let to_source = |f: &YtDlpFormat| -> crate::stream::StreamInfo {
            let codec = f.normalized_codec();
            let display_title = match (codec.as_deref(), f.audio_channels) {
                (Some(c), Some(ch)) => format!("{} - {}ch", c.to_uppercase(), ch),
                (Some(c), None) => c.to_uppercase(),
                _ => f.label(),
            };
            crate::stream::StreamInfo {
                // Carry yt-dlp's negotiated headers through to the proxy fetch;
                // without them the CDN answers 403 and the source looks dead.
                descriptor: crate::stream::StreamDescriptor::Http {
                    url: f
                        .url
                        .clone()
                        .unwrap_or_default(),
                    request_headers: f
                        .http_headers
                        .clone(),
                    response_headers: Default::default(),
                },
                name: Some(f.label()),
                // Stream dedup keys on filename/size/addon; without a per-format
                // filename every format of a video collapses into the first one.
                filename: f
                    .format_id
                    .as_ref()
                    .map(|id| format!("ytdlp-{id}")),
                probe_data: Some(api::MediaSourceInfo {
                    container: f
                        .container()
                        .and_then(|s| {
                            s.parse()
                                .ok()
                        }),
                    run_time_ticks: media
                        .runtime
                        .and_then(|r| r.to_ticks(TickUnit::Seconds)),
                    bitrate: f.bitrate(),
                    media_streams: vec![api::MediaStream {
                        index: 0,
                        type_: api::MediaStreamType::Audio,
                        codec,
                        channels: f
                            .audio_channels
                            .map(|c| c as i64),
                        sample_rate: f
                            .asr
                            .map(|r| r as i64),
                        is_default: true,
                        display_title: Some(display_title),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }
        };

        // yt-dlp lists formats worst-first; offer the best audio first.
        let audio_only: Vec<crate::stream::StreamInfo> = video
            .formats
            .iter()
            .rev()
            .filter(|f| {
                f.url
                    .is_some()
                    && f.is_audio_only()
            })
            .map(&to_source)
            .collect();

        if !audio_only.is_empty() {
            return Ok(audio_only);
        }

        Ok(video
            .formats
            .iter()
            .filter(|f| {
                f.url
                    .is_some()
            })
            .map(&to_source)
            .collect())
    }
}

// ---------------------------------------------------------------------------
// AddonKind impl
// ---------------------------------------------------------------------------

#[async_trait]
impl AddonKind for YtDlpAddon {
    fn id(&self) -> &'static str {
        "ytdlp"
    }
}

#[async_trait]
impl MetaAddon for YtDlpAddon {
    async fn supports(&self, media: &db::Media) -> bool {
        self.meta_can_refresh(media)
    }

    async fn meta_fetch(
        &self,
        media: &db::Media,
        _ctx: &AppContext,
        _config: &crate::api::ServerConfiguration,
    ) -> Result<Option<db::Media>> {
        self.fetch_meta(media)
            .await
    }
}

#[async_trait]
impl SearchAddon for YtDlpAddon {
    async fn search_supports(&self, kind: &db::MediaKind) -> bool {
        matches!(kind, db::MediaKind::Track | db::MediaKind::Album)
    }

    async fn search(
        &self,
        kind: &db::MediaKind,
        query: &str,
        limit: usize,
        _ctx: &AppContext,
    ) -> Result<Option<Vec<db::Media>>> {
        match kind {
            db::MediaKind::Track => Ok(Some(
                self.search_tracks(query, limit)
                    .await?,
            )),
            db::MediaKind::Album => Ok(Some(
                self.search_albums(query, limit)
                    .await?,
            )),
            _ => Ok(None),
        }
    }
}

/// Tolerance for a duration match, in seconds. Wide enough for differing
/// encodes and a little lead-in silence, tight enough to reject an extended
/// mix or a full-album upload.
const DURATION_TOLERANCE_SECS: f64 = 5.0;

/// The artist attribution carried by a search hit.
///
/// Checked across every field it can appear in: a YouTube upload is usually
/// titled with just the song, and the artist is the *channel*. Looking only at
/// the title rejects the correct result.
#[derive(Debug, Default, Clone, Copy)]
struct CandidateArtist<'a> {
    title: Option<&'a str>,
    uploader: Option<&'a str>,
    channel: Option<&'a str>,
    artist: Option<&'a str>,
}

/// Whether a YouTube search hit is trustworthy enough to serve as this track.
///
/// Requires the expected title to appear in the candidate title (uploads
/// routinely add "(Official Video)"), the expected artist to appear somewhere
/// in the hit's attribution, and — when both are known — the durations to
/// agree. An unknown duration is not evidence of a mismatch and does not veto
/// on its own; a title or artist that appears nowhere always does.
fn youtube_search_matches(
    expected_title: &str,
    expected_artist: Option<&str>,
    expected_runtime_secs: Option<i64>,
    candidate: CandidateArtist<'_>,
    candidate_duration_secs: Option<f64>,
) -> bool {
    let normalize = super::opendal::normalize_music_identity;
    let Some(candidate_title) = candidate
        .title
        .map(normalize)
    else {
        return false;
    };
    let title = normalize(expected_title);
    if title.is_empty() || !candidate_title.contains(&title) {
        return false;
    }

    if let Some(expected_artist) = expected_artist {
        let artist = normalize(expected_artist);
        let attributed = [
            Some(candidate_title.as_str()),
            candidate
                .uploader
                .as_ref()
                .map(|s| *s),
            candidate
                .channel
                .as_ref()
                .map(|s| *s),
            candidate
                .artist
                .as_ref()
                .map(|s| *s),
        ];
        let matched = attributed
            .into_iter()
            .flatten()
            .any(|field| normalize(field).contains(&artist));
        if !artist.is_empty() && !matched {
            return false;
        }
    }

    match (expected_runtime_secs, candidate_duration_secs) {
        (Some(expected), Some(actual)) => {
            (actual - expected as f64).abs() <= DURATION_TOLERANCE_SECS
        }
        _ => true,
    }
}

#[async_trait]
impl StreamAddon for YtDlpAddon {
    fn supports(&self, media: &db::Media) -> bool {
        // Any track. Previously this required a `youtube_id` that had to have
        // been resolved by something else, which meant yt-dlp could never act
        // as a fallback for the catalog tracks that most need one — a
        // Deezer-sourced row carries only `deezer_track`. `resolve_watch_url`
        // already searches by artist+title, and `youtube_search_matches` keeps
        // that search honest.
        media.kind == db::MediaKind::Track
    }

    async fn get_streams(
        &self,
        media: &db::Media,
        _ctx: &AppContext,
        _id_prefixes: Option<&[String]>,
    ) -> Result<Vec<crate::stream::StreamInfo>> {
        self.get_streams_for(media)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::{CandidateArtist, YtDlpAddon, youtube_search_matches};

    /// A hit whose title carries the song only, artist in the channel — the
    /// shape YouTube actually returns.
    fn hit(title: &'static str, channel: &'static str) -> CandidateArtist<'static> {
        CandidateArtist {
            title: Some(title),
            uploader: Some(channel),
            channel: Some(channel),
            artist: None,
        }
    }
    use crate::addons::StreamAddon;
    use crate::db;

    #[test]
    fn a_deezer_only_track_is_now_eligible_for_the_ytdlp_fallback() {
        // Previously rejected for lacking a youtube_id, which is exactly the
        // case that needs a fallback.
        let addon = YtDlpAddon {
            cookies: None,
            executable: "yt-dlp".into(),
            extra_args: Vec::new(),
            bgutil_script_path: "".into(),
            cache_dir: "".into(),
        };
        let deezer_track = db::Media {
            kind: db::MediaKind::Track,
            title: "When the Day Met the Night".into(),
            ..Default::default()
        };
        assert!(StreamAddon::supports(&addon, &deezer_track));

        let album = db::Media {
            kind: db::MediaKind::Album,
            ..Default::default()
        };
        assert!(!StreamAddon::supports(&addon, &album));
    }

    #[test]
    fn a_search_hit_matches_through_the_usual_upload_decoration() {
        assert!(youtube_search_matches(
            "When the Day Met the Night",
            Some("Panic! At The Disco"),
            Some(293),
            hit(
                "Panic! At The Disco - When the Day Met the Night (Official Audio)",
                "P!ATD",
            ),
            Some(293.0),
        ));
    }

    #[test]
    fn the_artist_is_found_in_the_channel_when_the_title_omits_it() {
        // The real shape of the search hit for the track that regressed this:
        // title "When the Day Met the Night", channel "Panic! At The Disco",
        // duration 294 against an expected 293. Requiring the artist in the
        // *title* rejected the correct result.
        assert!(youtube_search_matches(
            "When the Day Met the Night",
            Some("Panic! At The Disco"),
            Some(293),
            hit("When the Day Met the Night", "Panic! At The Disco"),
            Some(294.0),
        ));
    }

    #[test]
    fn a_different_song_by_the_same_artist_is_rejected() {
        assert!(!youtube_search_matches(
            "When the Day Met the Night",
            Some("Panic! At The Disco"),
            Some(293),
            hit(
                "Panic! At The Disco - I Write Sins Not Tragedies",
                "Panic! At The Disco",
            ),
            Some(186.0),
        ));
    }

    #[test]
    fn the_right_title_by_the_wrong_artist_is_rejected() {
        assert!(!youtube_search_matches(
            "Victorious",
            Some("Panic! At The Disco"),
            Some(179),
            hit("Someone Else - Victorious", "Someone Else"),
            Some(179.0),
        ));
    }

    #[test]
    fn a_duration_mismatch_rejects_extended_and_live_versions() {
        // An extended mix or a live cut carries the right title and artist, so
        // duration is the only thing that catches it.
        assert!(!youtube_search_matches(
            "Victorious",
            Some("Panic! At The Disco"),
            Some(179),
            hit("Victorious (Live)", "Panic! At The Disco"),
            Some(240.0),
        ));
        // A few seconds of lead-in silence is not a mismatch.
        assert!(youtube_search_matches(
            "Victorious",
            Some("Panic! At The Disco"),
            Some(179),
            hit("Victorious", "Panic! At The Disco"),
            Some(183.0),
        ));
    }

    #[test]
    fn an_unknown_duration_does_not_veto_a_good_title_match() {
        assert!(youtube_search_matches(
            "Victorious",
            Some("Panic! At The Disco"),
            None,
            hit("Victorious", "Panic! At The Disco"),
            None,
        ));
    }

    #[test]
    fn a_missing_candidate_title_is_never_trusted() {
        assert!(!youtube_search_matches(
            "Victorious",
            Some("Panic! At The Disco"),
            Some(179),
            CandidateArtist::default(),
            Some(179.0),
        ));
    }

    fn track(artist_name: Option<&str>, description: Option<&str>) -> db::Media {
        db::Media {
            title: "Hello".to_string(),
            description: description.and_then(|d| db::NonEmptyString::try_new(d).ok()),
            external_ids: db::ExternalIds {
                artist_name: artist_name.map(String::from),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn prefers_flat_artist_name() {
        // Playlist import: no artist row, but artist_name is set on the track.
        let media = track(Some("Adele"), None);
        assert_eq!(media.artist_name(), Some("Adele"));
    }

    #[test]
    fn falls_back_to_description_prefix() {
        let media = track(None, Some("by Adele"));
        assert_eq!(media.artist_name(), Some("Adele"));
    }

    #[test]
    fn flat_artist_name_wins_over_description() {
        let media = track(Some("Adele"), Some("by Someone Else"));
        assert_eq!(media.artist_name(), Some("Adele"));
    }

    #[test]
    fn no_artist_is_empty() {
        let media = track(None, None);
        assert_eq!(media.artist_name(), None);
    }
}
