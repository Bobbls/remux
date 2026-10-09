use crate::{
    AppContext, api, db,
    playback::probe::{probe_stream, resolve_stream_root},
    stream::{StreamDescriptor, StreamInfo},
};
use remux_sdks::{
    remux::{MediaStreamType, StreamFilter, VideoRangeType},
    remuxdb,
};
use tracing::{debug, warn};
use uuid::Uuid;

/// Warm a bounded lookahead through the same user-scoped resolver as playback.
/// Runs after playback starts; never delays the response to the client.
pub(crate) fn prefetch_music(
    ctx: AppContext,
    user: db::User,
    data: &api::PlaybackInfo,
) {
    let Some(queue) = data
        .now_playing_queue
        .as_ref()
    else {
        return;
    };
    let ids = upcoming_music_ids(
        queue,
        data.item_id,
        data.playlist_item_id
            .as_deref(),
        ctx.config
            .music_prefetch_tracks
            .min(8),
    );
    if ids.is_empty() {
        return;
    }
    static PREFETCH: std::sync::LazyLock<tokio::sync::Semaphore> =
        std::sync::LazyLock::new(|| tokio::sync::Semaphore::new(2));
    let Ok(permit) = PREFETCH.try_acquire() else {
        return;
    };
    let dedup = format!("music-prefetch:{}:{}:{ids:?}", user.id, data.item_id);
    if !ctx
        .store
        .insert(dedup, true, std::time::Duration::from_secs(60))
    {
        return;
    }
    let current = data.item_id;
    tokio::spawn(async move {
        let _permit = permit;
        let Ok(Some(current)) = db::Media::get_by_id(&ctx.db, &current).await else {
            return;
        };
        if current.kind != db::MediaKind::Track {
            return;
        }
        for id in ids {
            let Ok(Some(media)) = db::Media::get_by_id(&ctx.db, &id).await else {
                continue;
            };
            if media.kind != db::MediaKind::Track {
                continue;
            }
            let mut service = StreamService::new(StreamServiceConfig {
                ctx: ctx.clone(),
                item_id: id,
                requested_id: None,
                show_ungrouped: true,
                stream_filter: user
                    .policy
                    .as_ref()
                    .and_then(|p| {
                        p.stream_filter
                            .clone()
                    }),
                user_id: Some(user.id),
            });
            if let Err(error) = service
                .load(media)
                .await
            {
                debug!(item_id = %id, %error, "music queue prefetch unavailable");
            }
        }
    });
}

fn upcoming_music_ids(
    queue: &[api::QueueItem],
    current: Uuid,
    playlist_item: Option<&str>,
    count: usize,
) -> Vec<Uuid> {
    let position = playlist_item
        .filter(|s| !s.is_empty())
        .and_then(|id| {
            queue
                .iter()
                .position(|q| q.id == current && q.playlist_item_id == id)
        })
        .or_else(|| {
            queue
                .iter()
                .position(|q| q.id == current)
        });
    let Some(position) = position else {
        return vec![];
    };
    queue
        .iter()
        .skip(position + 1)
        .take(count)
        .map(|q| q.id)
        .filter(|id| !id.is_nil())
        .collect()
}

fn track_source_is_servable(info: &StreamInfo, user_id: Option<Uuid>) -> bool {
    info.access_user_id
        .is_none_or(|owner| Some(owner) == user_id)
        && match &info.descriptor {
            StreamDescriptor::Local(path) => std::fs::File::open(path).is_ok(),
            // SLSKD's growing descriptor is an authenticated, live acquisition
            // served by its addon. It must be visible before the complete file
            // has been verified and published to the local cache.
            StreamDescriptor::SlskdGrowing { .. } => true,
            _ => false,
        }
}

/// Every candidate source for an item failed to resolve: no provider had it, or
/// the ones that did are down.
///
/// A distinct type rather than a bare `anyhow!` string so handlers can answer
/// truthfully. This used to surface as `500 Something went wrong`, which is a
/// claim that the *server* broke — clients then invented their own explanations
/// for it ("Not allowed to transcode audio" in Manet, `-1008` in Finamp) and
/// sent users chasing the wrong problem.
#[derive(Debug, thiserror::Error)]
#[error("no playable sources for {item_id}{detail}")]
pub struct NoPlayableSources {
    pub item_id: Uuid,
    /// Trailing parenthetical; empty when there is nothing more to say.
    detail: String,
}

impl NoPlayableSources {
    pub fn new(item_id: Uuid) -> Self {
        Self {
            item_id,
            detail: String::new(),
        }
    }

    pub fn with_detail(item_id: Uuid, detail: &str) -> Self {
        Self {
            item_id,
            detail: format!(" ({detail})"),
        }
    }

    /// Whether `err` is, or wraps, this failure.
    pub fn is_cause_of(err: &anyhow::Error) -> bool {
        err.downcast_ref::<Self>()
            .is_some()
    }
}

/// Result of probing a single stream candidate.
pub(crate) struct ProbeResult {
    /// Probed source info with id/name/path/remux already stamped.
    pub source: api::MediaSourceInfo,
    /// Original candidate stream (needed for RTSP check, subtitle extraction).
    pub stream: db::Media,
    /// Effective stream post-fallback (may differ from `stream` if probe failed over).
    pub effective_stream: db::Media,
}

/// Result of `StreamService::probe_candidates`.
pub(crate) struct ProbedStreams {
    pub results: Vec<ProbeResult>,
    /// True when the client named a specific stream — keep its UUID, don't override to item_id.
    pub specific_requested: bool,
}

pub(crate) struct StreamServiceConfig {
    pub ctx: AppContext,
    pub item_id: Uuid,
    pub requested_id: Option<Uuid>,
    pub show_ungrouped: bool,
    pub stream_filter: Option<StreamFilter>,
    pub user_id: Option<Uuid>,
}

/// Central service for stream selection on a single playback request.
///
/// Construct with `new()`, then call `resolve()` to do all async work (group detection,
/// stream loading, policy filtering). After that the selection and ID-mapping methods
/// are available with no further parameters.
pub(crate) struct StreamService {
    ctx: AppContext,
    pub item_id: Uuid,
    pub requested_id: Option<Uuid>,
    show_ungrouped: bool,
    stream_filter: Option<StreamFilter>,
    user_id: Option<Uuid>,
    // Populated by resolve()
    group: Option<(Uuid, String, Vec<db::Media>)>,
    stream: Option<db::Media>,
    pub streams: Vec<db::Media>,
}

impl StreamService {
    async fn reusable_track_source(
        ctx: &AppContext,
        media: &mut db::Media,
        device_key: Option<&str>,
        user_id: Option<Uuid>,
    ) -> anyhow::Result<Option<db::Media>> {
        let mut sources = media
            .streams(&ctx.db)
            .await?;
        sources.retain(|source| {
            source
                .stream_info
                .as_ref()
                .is_some_and(|info| {
                    info.access_user_id
                        .is_none_or(|owner| Some(owner) == user_id)
                })
        });
        if let Some(key) = device_key {
            if let Some(saved_id) = ctx
                .store
                .get::<Uuid>(&format!("pstream:{}:{}", media.id, key))
            {
                sources.sort_by_key(|source| source.id != *saved_id);
            }
        }

        for source in &sources {
            let Some(info) = source
                .stream_info
                .as_ref()
            else {
                continue;
            };
            if let StreamDescriptor::Local(path) = &info.descriptor
                && let Ok(file) = tokio::fs::File::open(path).await
                && file
                    .metadata()
                    .await
                    .is_ok_and(|m| m.is_file())
            {
                crate::services::music_cache::touch(ctx, path);
                return Ok(Some(source.clone()));
            }
        }

        // Remote locators must pass complete-object qualification before reuse.
        Ok(None)
    }

    pub fn new(cfg: StreamServiceConfig) -> Self {
        Self {
            ctx: cfg.ctx,
            item_id: cfg.item_id,
            requested_id: cfg.requested_id,
            show_ungrouped: cfg.show_ungrouped,
            stream_filter: cfg.stream_filter,
            user_id: cfg.user_id,
            group: None,
            stream: None,
            streams: vec![],
        }
    }

    /// Load the service from a pre-fetched media item (playbackinfo path).
    ///
    /// Populates `self.group`, `self.stream`, and `self.streams`. Must be called
    /// before any of the selection or ID-mapping methods.
    pub async fn load(&mut self, media: db::Media) -> anyhow::Result<()> {
        if media.kind == db::MediaKind::StreamGroup {
            if let Ok(Some(mut parent)) = db::Media::get_by_id(
                &self
                    .ctx
                    .db,
                &self.item_id,
            )
            .await
            {
                self.ctx
                    .addons
                    .refresh_streams(&mut parent, &self.ctx, self.user_id)
                    .await
                    .inspect_err(|e| tracing::error!("refresh_streams failed: {e:#}"));
            }
            self.resolve_stream_group(media)
                .await?;
            return Ok(());
        }

        let mut root = resolve_stream_root(
            &media,
            self.item_id,
            &self
                .ctx
                .db,
        )
        .await;

        let reusable = if root.kind == db::MediaKind::Track {
            Self::reusable_track_source(&self.ctx, &mut root, None, self.user_id)
                .await?
        } else {
            None
        };
        root.sources = None;
        if reusable.is_none() {
            self.ctx
                .addons
                .refresh_streams(&mut root, &self.ctx, self.user_id)
                .await
                .inspect_err(|e| tracing::error!("refresh_streams failed: {e:#}"));
        }
        let db_streams = root
            .streams(
                &self
                    .ctx
                    .db,
            )
            .await?;
        let is_track = root.kind == db::MediaKind::Track;
        let raw = if db_streams.is_empty() {
            // Root item can be the stream itself (e.g. locally-imported files)
            // but only when it carries a URL. Addon content uses the root as a
            // container — falling back to it when the addon returned no streams
            // would queue a probe against an item with no stream_info.
            if root
                .stream_info
                .is_some()
            {
                vec![root]
            } else {
                vec![]
            }
        } else {
            db_streams
        };

        let raw = if is_track {
            raw.into_iter()
                .filter(|source| {
                    source
                        .stream_info
                        .as_ref()
                        .is_some_and(|info| track_source_is_servable(info, self.user_id))
                })
                .collect()
        } else {
            raw
        };

        let streams = db::StreamGroup::filter_sources(
            &self
                .ctx
                .db,
            raw,
            self.show_ungrouped,
        )
        .await;
        let streams = if let Some(sf) = self
            .stream_filter
            .as_ref()
            .filter(|sf| {
                !sf.rules
                    .is_empty()
            }) {
            let before = streams.len();
            let filtered = db::apply_stream_filter(sf, streams);
            debug!(
                streams_before = before,
                streams_after = filtered.len(),
                rules = sf
                    .rules
                    .len(),
                "stream filter applied"
            );
            filtered
        } else {
            debug!(
                has_filter = self
                    .stream_filter
                    .is_some(),
                "stream filter skipped"
            );
            streams
        };

        if streams.is_empty() {
            return Err(NoPlayableSources::with_detail(
                self.item_id,
                "no streams from addon, or filtered out by grouping/stream policy",
            )
            .into());
        }
        self.stream = streams
            .first()
            .cloned();
        self.streams = streams;
        Ok(())
    }

    /// One-shot lookup for handlers that only need a single resolved stream (subtitles, video).
    ///
    /// Handles StreamGroup → best candidate, device preference, and explicit stream UUID.
    /// Returns the concrete `db::Media` to stream.
    pub async fn lookup(
        ctx: &AppContext,
        item_id: Uuid,
        requested_id: Option<Uuid>,
        device_key: Option<&str>,
        user_id: Option<Uuid>,
    ) -> anyhow::Result<db::Media> {
        let lookup_id = requested_id.unwrap_or(item_id);
        let media = db::Media::get_by_id(&ctx.db, &lookup_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("stream not found: {}", lookup_id))?;
        if media.kind == db::MediaKind::Stream
            && let Some(parent_id) = media.parent_id
            && let Some(parent) = db::Media::get_by_id(&ctx.db, &parent_id).await?
            && parent.kind == db::MediaKind::Track
        {
            // Explicit stale source IDs need the same recovery and user scope as item IDs.
            if let Some(info) = &media.stream_info
                && info
                    .access_user_id
                    .is_none_or(|owner| Some(owner) == user_id)
                && matches!(&info.descriptor, StreamDescriptor::Local(path) if std::fs::File::open(path).is_ok())
            {
                return Ok(media);
            }
            return Self::dispatch_lookup(
                ctx, parent_id, None, device_key, user_id, parent,
            )
            .await;
        }
        Self::dispatch_lookup(ctx, item_id, requested_id, device_key, user_id, media)
            .await
    }

    async fn dispatch_lookup(
        ctx: &AppContext,
        item_id: Uuid,
        requested_id: Option<Uuid>,
        device_key: Option<&str>,
        user_id: Option<Uuid>,
        media: db::Media,
    ) -> anyhow::Result<db::Media> {
        match media.kind {
            db::MediaKind::StreamGroup => {
                let gid = media.id;
                let mut candidates =
                    db::StreamGroup::streams_for(&ctx.db, &gid, &item_id).await?;
                if candidates.is_empty() {
                    return Err(anyhow::anyhow!(
                        "no streams available for group {}",
                        gid
                    ));
                }
                let cascade =
                    db::StreamGroup::streams_for_groups_after(&ctx.db, &gid, &item_id)
                        .await
                        .unwrap_or_default();
                candidates.extend(cascade);
                Ok(candidates.remove(0))
            }
            db::MediaKind::Movie | db::MediaKind::Episode | db::MediaKind::Track => {
                let mut media = media;
                // Legacy direct-file clients (notably Manet) do not request
                // PlaybackInfo first. Refresh here as well so their source lookup
                // observes the same 60-second TTL as the PlaybackInfo path instead
                // of reading an empty or expired cached source indefinitely.
                if requested_id.is_none() || requested_id == Some(item_id) {
                    if media.kind == db::MediaKind::Track {
                        if let Some(source) = Self::reusable_track_source(
                            ctx, &mut media, device_key, user_id,
                        )
                        .await?
                        {
                            debug!(
                                item_id = %item_id,
                                stream_id = %source.id,
                                "reusing stable cached track source"
                            );
                            return Ok(source);
                        }
                        // `streams()` populated the in-memory relation cache. A
                        // refresh may replace those rows, so force the later
                        // selection to reload the post-refresh source set.
                        media.sources = None;
                    }
                    let _ = ctx
                        .addons
                        .refresh_streams(&mut media, ctx, user_id)
                        .await
                        .inspect_err(|error| {
                            tracing::error!(
                                item_id = %item_id,
                                "direct stream refresh failed: {error:#}"
                            );
                        });
                }
                let mut sources = media
                    .streams(&ctx.db)
                    .await?;
                if media.kind == db::MediaKind::Track {
                    sources.retain(|source| {
                        source
                            .stream_info
                            .as_ref()
                            .is_some_and(|info| track_source_is_servable(info, user_id))
                    });
                }
                if let Some(sid) = requested_id.filter(|&sid| sid != item_id) {
                    sources
                        .into_iter()
                        .find(|s| s.id == sid)
                        .ok_or_else(|| anyhow::anyhow!("stream not found: {}", sid))
                } else if let Some(key) = device_key {
                    let saved = ctx
                        .store
                        .get::<Uuid>(&format!("pstream:{}:{}", item_id, key));
                    let by_pref = saved.and_then(|sid| {
                        sources
                            .iter()
                            .find(|s| s.id == *sid)
                            .cloned()
                    });
                    by_pref
                        .or_else(|| {
                            sources
                                .into_iter()
                                .next()
                        })
                        .ok_or_else(|| NoPlayableSources::new(item_id).into())
                } else {
                    sources
                        .into_iter()
                        .next()
                        .ok_or_else(|| NoPlayableSources::new(item_id).into())
                }
            }
            _ => Ok(media),
        }
    }

    async fn resolve_stream_group(&mut self, media: db::Media) -> anyhow::Result<()> {
        let gid = media.id;
        let gtitle = media
            .title
            .clone();
        let mut candidates = db::StreamGroup::streams_for(
            &self
                .ctx
                .db,
            &gid,
            &self.item_id,
        )
        .await?;
        if candidates.is_empty() {
            return Err(anyhow::anyhow!("no streams available for group {}", gid));
        }
        let cascade = db::StreamGroup::streams_for_groups_after(
            &self
                .ctx
                .db,
            &gid,
            &self.item_id,
        )
        .await
        .unwrap_or_default();
        candidates.extend(cascade);
        self.stream = Some(candidates[0].clone());
        self.group = Some((gid, gtitle, candidates));
        Ok(())
    }

    /// The concrete resolved stream. Panics if called before `resolve()`.
    pub fn candidate(&self) -> &db::Media {
        self.stream
            .as_ref()
            .expect("StreamService::load() must be called first")
    }

    /// The StreamGroup context, if the request was for a group.
    pub fn group(&self) -> Option<&(Uuid, String, Vec<db::Media>)> {
        self.group
            .as_ref()
    }

    /// UUID the client should see in `MediaSources[0].Id` and `TranscodingUrl MediaSourceId`.
    pub fn client_facing_id(&self) -> Uuid {
        self.group
            .as_ref()
            .map(|(gid, _, _)| *gid)
            .unwrap_or_else(|| {
                self.candidate()
                    .id
            })
    }

    /// UUID for `MediaSources[idx].Id`, using the probe-fallback effective stream.
    pub fn source_id_for(&self, effective: &db::Media) -> Uuid {
        self.group
            .as_ref()
            .map(|(gid, _, _)| *gid)
            .unwrap_or(effective.id)
    }

    /// Display name for `MediaSources[idx].Name`.
    pub fn source_name_for(&self, effective: &db::Media) -> String {
        self.group
            .as_ref()
            .map(|(_, t, _)| t.clone())
            .unwrap_or_else(|| {
                effective
                    .title
                    .clone()
            })
    }

    fn candidates(&self) -> &[db::Media] {
        self.group
            .as_ref()
            .map(|(_, _, c)| c.as_slice())
            .unwrap_or(&[])
    }

    /// Partition `self.streams` into candidate/probe lists and compute selection flags.
    pub(crate) fn select_streams(&self) -> StreamSelection {
        let all_streams = self
            .streams
            .clone();
        let item_id = self.item_id;
        let requested_id = self.requested_id;

        let specific_requested = self
            .group
            .is_some()
            || requested_id
                .map(|sid| {
                    sid != item_id
                        && all_streams
                            .iter()
                            .any(|s| s.id == sid)
                })
                .unwrap_or(false);

        if self
            .group
            .is_some()
        {
            return StreamSelection {
                candidates: vec![
                    self.candidate()
                        .clone(),
                ],
                probe_pool: self
                    .candidates()
                    .to_vec(),
                restrict_resolution: false,
                probe_only_first: false,
                specific_requested: true,
            };
        }

        let probe_pool = all_streams.clone();

        let (candidates, probe_only_first) = if specific_requested {
            let sid = requested_id.unwrap();
            (
                all_streams
                    .into_iter()
                    .filter(|s| s.id == sid)
                    .collect(),
                false,
            )
        } else if requested_id.is_some() {
            // media_source_id == item_id is an Android TV/Jellyfin auto-play pattern,
            // but it is not a request for one specific version. Keep every source so
            // clients can display the version picker; playbackinfo still rewrites the
            // first source ID to item_id for auto-play compatibility.
            (all_streams, true)
        } else {
            // No stream ID: return all versions for the selection UI,
            // probe only the first to avoid spawning N FFmpeg processes.
            (all_streams, true)
        };

        // Sort candidates so streams with cached probe data come first.
        // A pre-probed stream is a verified working source — trying it first
        // avoids wasting time on sources that may be dead or take minutes to
        // probe (common with debrid-based addons like ObnoxiousTV).
        let mut candidates = candidates;
        candidates.sort_by_key(|s| {
            if s.probe_data
                .as_ref()
                .is_some_and(|p| {
                    p.video_stream()
                        .is_some()
                        || p.audio_stream()
                            .is_some()
                })
            {
                0u8
            } else {
                1u8
            }
        });

        StreamSelection {
            candidates,
            probe_pool,
            restrict_resolution: true,
            probe_only_first,
            specific_requested,
        }
    }

    /// Probe all stream candidates and return stamped results.
    ///
    /// Internally calls `select_streams()`, loads probe config, then invokes `probe_stream`
    /// for each candidate. Source ID/name/path/remux are stamped before returning so the
    /// handler only deals with playback-decision work.
    pub async fn probe_candidates(&self) -> anyhow::Result<ProbedStreams> {
        let sel = self.select_streams();
        let probe_cfg = db::Settings::get_config_or_default(
            &self
                .ctx
                .db,
        )
        .await;
        let timeout = probe_cfg
            .probe_timeout_secs
            .unwrap_or(20) as u64;
        let timeout_p2p = probe_cfg
            .probe_timeout_p2p_secs
            .unwrap_or(60) as u64;
        let auto_next = probe_cfg
            .auto_next_stream_on_probe_fail
            .unwrap_or(true);
        let max_retries = probe_cfg
            .max_probe_fallback_streams
            .unwrap_or(3) as usize;
        let port = self
            .ctx
            .config
            .port;
        let mut item = db::Media::get_by_id(
            &self
                .ctx
                .db,
            &self.item_id,
        )
        .await
        .ok()
        .flatten();
        if let Some(ref mut it) = item {
            it.grandparent(
                &self
                    .ctx
                    .db,
            )
            .await
            .ok();
        }

        let mut results = Vec::with_capacity(
            sel.candidates
                .len(),
        );
        let mut has_probed_source = false;
        for (idx, stream) in sel
            .candidates
            .into_iter()
            .enumerate()
        {
            let url_opt = stream
                .stream_info
                .as_ref()
                .map(|si| {
                    si.descriptor
                        .server_input(stream.id, port)
                });
            let skip_probe = sel.probe_only_first && has_probed_source;
            let was_cached = stream
                .probe_data
                .as_ref()
                .and_then(|pd| pd.video_stream())
                .is_some();
            let timeout_secs = if stream
                .stream_info
                .as_ref()
                .map_or(false, |si| si.is_p2p())
            {
                timeout_p2p
            } else {
                timeout
            };
            let probe_result = probe_stream(
                &stream,
                url_opt,
                skip_probe,
                timeout_secs,
                auto_next,
                max_retries,
                &sel.probe_pool,
                sel.restrict_resolution,
                port,
                &self
                    .ctx
                    .db,
            )
            .await;
            let (mut source, effective_stream) = match probe_result {
                Ok(result) => {
                    if !skip_probe {
                        has_probed_source = true;
                    }
                    result
                }
                Err(error) if sel.probe_only_first => {
                    warn!(
                        stream_id = %stream.id,
                        candidate_index = idx,
                        error = ?error,
                        "catalog source probe failed, trying next catalog entry"
                    );
                    continue;
                }
                Err(error) => return Err(anyhow::anyhow!("{error:?}")),
            };

            // Use the StreamGroup UUID when this candidate is a group representative
            // (group_id is set by filter_sources). This ensures the client sends back
            // the stable group UUID, not a stream UUID that can change after a refresh.
            let (cid, name) = if let Some(gid) = stream.group_id {
                (
                    gid,
                    stream
                        .title
                        .clone(),
                )
            } else {
                (
                    self.source_id_for(&effective_stream),
                    self.source_name_for(&effective_stream),
                )
            };
            source.id = cid;
            source.e_tag = cid;
            source.name = Some(name);
            source.has_segments = true;
            source.path = Some(format!("/remux/{}", effective_stream.id));
            source.is_remote = false;
            // Re-apply binge-group headers — ffmpeg probing produces a fresh
            // MediaSourceInfo and would otherwise drop provider hints.
            source.remux = Some(api::MediaSourceRemuxInfo {
                provider_info: stream
                    .stream_info
                    .as_ref()
                    .and_then(|si| serde_json::to_value(si).ok()),
                pre_probed: was_cached,
            });

            let remuxdb_enabled = probe_cfg
                .remuxdb_enabled
                .unwrap_or(true);
            let is_remuxdb_kind = item
                .as_ref()
                .map_or(false, |it| {
                    matches!(it.kind, db::MediaKind::Movie | db::MediaKind::Episode)
                });
            if was_cached {
                debug!(id = %effective_stream.id, "remuxdb: skipping (probe cache hit)");
            } else if !remuxdb_enabled {
                debug!(id = %effective_stream.id, "remuxdb: skipping (disabled)");
            } else if !is_remuxdb_kind {
                debug!(id = %effective_stream.id, kind = ?item.as_ref().map(|it| &it.kind), "remuxdb: skipping (not movie/episode)");
            } else if let Some(url) = self
                .ctx
                .config
                .remuxdb_url
                .clone()
            {
                match media_info_from_probe(&source, &effective_stream, item.as_ref()) {
                    Some(mi) => {
                        debug!(id = %effective_stream.id, url, "remuxdb: submitting mediainfo");
                        let token = probe_cfg
                            .remuxdb_token
                            .clone();
                        tokio::spawn(mi.submit(url, token));
                    }
                    None => {
                        debug!(id = %effective_stream.id, "remuxdb: skipping (no stream_info or missing required fields)");
                    }
                }
            }

            results.push(ProbeResult {
                source,
                stream,
                effective_stream,
            });
        }

        if results.is_empty() {
            // Candidates existed but every one failed to probe, so there is
            // still nothing to play. Same user-visible condition as having no
            // candidates at all, and it must report the same way — this path
            // alone produced 2,998 spurious 500s in the production logs.
            return Err(NoPlayableSources::with_detail(
                self.item_id,
                "every candidate source failed to probe",
            )
            .into());
        }

        Ok(ProbedStreams {
            results,
            specific_requested: sel.specific_requested,
        })
    }

    /// Persist the resolved stream UUID in the device-preference store (24 h TTL).
    /// Also records the group→item association so /Items/{group_uuid} can redirect
    /// to the correct content item without a DB scan.
    /// No-op when this was not a group request.
    pub fn save_preference(&self, device_key: &str) {
        let Some((gid, _, _)) = &self.group else {
            return;
        };
        self.ctx
            .store
            .save(
                format!("pstream:{}:{}", self.item_id, device_key),
                self.candidate()
                    .id,
                std::time::Duration::from_secs(24 * 3600),
            );
        if let Some(uid) = self.user_id {
            Self::save_group_item(
                &self
                    .ctx
                    .store,
                uid,
                *gid,
                self.item_id,
            );
        }
    }

    /// Record that `group_id` (a stream group UUID) belongs to `item_id` for the given user.
    ///
    /// Keyed per-user to avoid collisions when the same global group appears across multiple
    /// media items. Used by `/Items/{group_uuid}` to redirect back to the owning content item.
    /// TTL is 7 days — long enough to survive normal browsing sessions.
    pub fn save_group_item(
        store: &remux_utils::Store,
        user_id: Uuid,
        group_id: Uuid,
        item_id: Uuid,
    ) {
        store.save(
            format!("gitem:{}:{}", user_id, group_id),
            item_id,
            std::time::Duration::from_secs(7 * 24 * 3600),
        );
    }

    /// Look up the content item that owns `group_id` for `user_id`.
    ///
    /// Returns `None` when the user has not yet browsed an item that carries this stream group,
    /// or the mapping has expired. Callers should surface a 404 in that case.
    pub fn get_group_item(
        store: &remux_utils::Store,
        user_id: Uuid,
        group_id: Uuid,
    ) -> Option<Uuid> {
        store
            .get::<Uuid>(format!("gitem:{}:{}", user_id, group_id))
            .map(|id| *id)
    }
}

/// Result of `StreamService::select_streams` — partitioned candidate/probe lists and flags.
pub(crate) struct StreamSelection {
    /// Streams to present to the client and probe.
    pub candidates: Vec<db::Media>,
    /// Full pool used for probe-fallback across sibling streams.
    pub probe_pool: Vec<db::Media>,
    /// When false (group requests), cross-resolution fallback is intentional.
    pub restrict_resolution: bool,
    /// Probe only the first candidate to avoid N parallel FFmpeg processes.
    pub probe_only_first: bool,
    /// True when the client named a specific stream — keep its UUID, don't override to item_id.
    pub specific_requested: bool,
}

fn media_info_from_probe(
    probe: &api::MediaSourceInfo,
    stream: &db::Media,
    item: Option<&db::Media>,
) -> Option<remuxdb::MediaInfoPayload> {
    let (info_hash, file_idx, nzb, filename) = match stream
        .stream_info
        .as_ref()
    {
        Some(si) => {
            let (hash, idx) = match &si.descriptor {
                StreamDescriptor::Torrent {
                    info_hash,
                    file_idx,
                    ..
                } => (Some(info_hash.clone()), file_idx.map(|i| i as i32)),
                _ => (None, None),
            };
            let nzb = si
                .usenet_guid
                .as_ref()
                .zip(
                    si.usenet_indexer
                        .as_ref(),
                )
                .map(|(guid, indexer)| remuxdb::NzbSubmission {
                    indexer: indexer.clone(),
                    indexer_guid: guid.clone(),
                    title: si
                        .filename
                        .clone(),
                });
            (
                hash,
                idx,
                nzb,
                si.filename
                    .clone()
                    .unwrap_or_else(|| {
                        stream
                            .title
                            .clone()
                    }),
            )
        }
        None => (
            None,
            None,
            None,
            stream
                .title
                .clone(),
        ),
    };

    if info_hash.is_none() && nzb.is_none() {
        return None;
    }

    let (kind, external_ids, season, episode) = if let Some(item) = item {
        let kind = match item.kind {
            db::MediaKind::Episode => "episode",
            _ => "movie",
        }
        .to_string();
        let imdb_id = item
            .external_ids
            .imdb
            .as_ref()
            .map(|v| v.to_string())
            .or_else(|| {
                item.grandparent
                    .as_deref()
                    .and_then(|gp| {
                        gp.external_ids
                            .imdb
                            .as_ref()
                    })
                    .map(|v| v.to_string())
            });
        let ids = (imdb_id.is_some()
            || item
                .external_ids
                .tmdb
                .is_some()
            || item
                .external_ids
                .tvdb
                .is_some()
            || item
                .external_ids
                .kitsu
                .is_some())
        .then(|| remuxdb::ExternalIds {
            imdb_id,
            tmdb_id: item
                .external_ids
                .tmdb,
            tvdb_id: item
                .external_ids
                .tvdb,
            kitsu_id: item
                .external_ids
                .kitsu,
        });
        let season = if item.kind == db::MediaKind::Episode {
            item.parent_idx
                .map(|v| v as i32)
        } else {
            None
        };
        let episode = if item.kind == db::MediaKind::Episode {
            item.idx
                .map(|v| v as i32)
        } else {
            None
        };
        (kind, ids, season, episode)
    } else {
        ("movie".to_string(), None, None, None)
    };

    let tracks = probe
        .media_streams
        .iter()
        .filter_map(|ms| remuxdb::TrackPayload::try_from(ms).ok())
        .collect();

    Some(remuxdb::MediaInfoPayload {
        client_id: Some(crate::common::server_id()),
        kind,
        filename,
        torrent_info_hash: info_hash,
        torrent_file_idx: file_idx,
        nzb,
        container: probe
            .container
            .clone()
            .unwrap_or_default(),
        size: probe
            .size
            .or_else(|| {
                stream
                    .stream_info
                    .as_ref()
                    .and_then(|si| si.size)
            })
            .filter(|&s| s > 0)?,
        duration: crate::common::ticks_to_seconds(
            probe
                .run_time_ticks
                .unwrap_or(0),
        ),
        bitrate: probe.bitrate,
        season,
        episode,
        external_ids,
        tracks,
    })
}

#[cfg(test)]
mod prefetch_tests {
    use super::*;

    #[test]
    fn growing_soulseek_track_is_playable_during_acquisition_and_user_scoped() {
        let owner = Uuid::new_v4();
        let info = StreamInfo {
            access_user_id: Some(owner),
            descriptor: StreamDescriptor::SlskdGrowing {
                addon_id: Uuid::new_v4(),
                batch_id: Uuid::new_v4(),
                cache_key: Uuid::new_v4(),
                username: "peer".into(),
                filename: "song.flac".into(),
                size: 1024,
                required_rate: 0,
            },
            ..Default::default()
        };

        assert!(track_source_is_servable(&info, Some(owner)));
        assert!(!track_source_is_servable(&info, Some(Uuid::new_v4())));
        assert!(!track_source_is_servable(&info, None));
    }

    #[test]
    fn lookahead_is_bounded_and_disambiguates_repeated_tracks() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let c = Uuid::new_v4();
        let queue = vec![
            api::QueueItem {
                id: a,
                playlist_item_id: "first".into(),
            },
            api::QueueItem {
                id: b,
                ..Default::default()
            },
            api::QueueItem {
                id: a,
                playlist_item_id: "repeat".into(),
            },
            api::QueueItem {
                id: c,
                ..Default::default()
            },
        ];
        assert_eq!(upcoming_music_ids(&queue, a, Some("repeat"), 2), vec![c]);
        assert_eq!(upcoming_music_ids(&queue, a, None, 1), vec![b]);
        assert!(upcoming_music_ids(&queue, a, None, 0).is_empty());
        assert!(upcoming_music_ids(&queue, Uuid::new_v4(), None, 2).is_empty());
    }
}
