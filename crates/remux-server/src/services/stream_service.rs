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
    /// Whether on-demand subtitle extraction is feasible for `effective_stream`.
    pub allow_subtitle_extraction: bool,
    /// Addon subtitles fetched for `effective_stream`'s release, alongside its
    /// probe. Empty for candidates that were not probed.
    pub external_subtitles: Vec<crate::addons::SubtitleInfo>,
}

/// The source for a live HLS stream the client plays itself (see
/// `ProbeOrigin::Passthrough`): what the stream row knows, as an `hls`
/// container, as Jellyfin labels HLS sources; Jellyfin Web's `isHls` checks it
/// to play the source with hls.js.
fn hls_passthrough_source(stream: &db::Media) -> api::MediaSourceInfo {
    let mut source = api::MediaSourceInfo::from(stream.clone());
    source.container = Some(api::VideoContainer::Other("hls".to_string()));
    source.remux = Some(api::MediaSourceRemuxInfo {
        provider_info: None,
        source: Some(remux_sdks::remux::ProbeOrigin::Passthrough),
    });
    source
}

/// What a subtitle addon needs to match subtitles to this exact release.
fn subtitle_query_for(stream: &db::Media) -> crate::addons::SubtitleQuery {
    let info = stream
        .stream_info
        .as_ref();
    crate::addons::SubtitleQuery {
        filename: info.and_then(|info| {
            info.filename
                .clone()
        }),
        video_size: info.and_then(|info| info.size),
    }
}

impl StreamService {
    /// The add-on subtitles for one stream's release: what PlaybackInfo
    /// advertises and what the subtitle download endpoint resolves an index
    /// against, so both ask with the same query and share a cache entry.
    pub(crate) async fn subtitles_for_stream(
        ctx: &AppContext,
        item: &mut db::Media,
        stream: &db::Media,
        background: bool,
        user_id: Option<Uuid>,
    ) -> Vec<crate::addons::SubtitleInfo> {
        ctx.addons
            .fetch_subtitles(
                item,
                &subtitle_query_for(stream),
                ctx,
                background,
                user_id,
            )
            .await
    }
}

/// Result of `StreamService::probe_candidates`.
pub(crate) struct ProbedStreams {
    pub results: Vec<ProbeResult>,
    /// True when the client named a specific stream — keep its UUID, don't override to item_id.
    pub specific_requested: bool,
}

/// The inputs `MediaSourceInfo::resolve_default_streams` takes, so ranking
/// judges each source by the audio/subtitle tracks the caller will actually
/// resolve for it (e.g. a subtitle default that would need burn-in).
#[derive(Clone, Copy)]
pub(crate) struct DefaultStreamPrefs<'a> {
    pub user_cfg: &'a api::UserConfiguration,
    pub server_metadata_language: Option<&'a str>,
    pub original_language: Option<&'a str>,
    pub requested_audio: Option<i64>,
    pub requested_subtitle: Option<i64>,
    pub remembered_audio: Option<i64>,
    pub remembered_subtitle: Option<i64>,
    pub remembered_languages: &'a remux_sdks::remux::RememberedLanguages,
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
    /// Rank group representatives too (`stream_groups_auto_sort`); read in `load`.
    sort_groups: bool,
    // Populated by resolve()
    group: Option<(Uuid, String, Vec<db::Media>)>,
    stream: Option<db::Media>,
    pub streams: Vec<db::Media>,
}

fn quality_ordered_probe_pool(streams: &[db::Media]) -> Vec<db::Media> {
    let mut pool = streams.to_vec();
    pool.sort_by_cached_key(|stream| std::cmp::Reverse(stream.quality_weight()));
    pool
}

/// A track PlaybackInfo listed for a session.
#[derive(Clone)]
struct AdvertisedTrack {
    index: i64,
    kind: api::MediaStreamType,
    language: Option<String>,
}

/// How long a playback session may go without a report and still count as the
/// one a PlaybackInfo continues.
const RUNNING_RELEASE_WINDOW: chrono::Duration = chrono::Duration::minutes(5);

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
            sort_groups: false,
            group: None,
            stream: None,
            streams: vec![],
        }
    }

    /// Load the service from a pre-fetched media item (playbackinfo path).
    ///
    /// Populates `self.group`, `self.stream`, and `self.streams`. Must be called
    /// before any of the selection or ID-mapping methods.
    pub async fn load(
        &mut self,
        media: db::Media,
        ranking: Option<SourceRankingContext<'_>>,
        prefs: DefaultStreamPrefs<'_>,
    ) -> anyhow::Result<()> {
        self.sort_groups = db::Settings::get_config_or_default(
            &self
                .ctx
                .db,
        )
        .await
        .stream_groups_auto_sort
        .unwrap_or(false);
        if media.kind == db::MediaKind::StreamGroup {
            if let Ok(Some(mut parent)) = db::Media::get_by_id(
                &self
                    .ctx
                    .db,
                &self.item_id,
            )
            .await
            {
                let _ = self
                    .ctx
                    .addons
                    .refresh_streams(&mut parent, &self.ctx, self.user_id)
                    .await
                    .inspect_err(|e| tracing::error!("refresh_streams failed: {e:#}"));
            }
            self.resolve_stream_group(media, ranking, prefs)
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

    /// A client that picked a version holds that version's id as the item id
    /// (see `MediaResolveService::playable_item_id`). Playback is keyed by the
    /// item the version belongs to plus the version as the requested source, so
    /// swap them back: `(owner, Some(version))`. A group's [`VersionId`] comes
    /// back as its title and the plain group id, also when it is sent as the
    /// source. Any other id is returned as is.
    ///
    /// [`VersionId`]: crate::services::VersionId
    pub(crate) async fn version_target(
        ctx: &AppContext,
        user_id: Option<UserId>,
        item_id: Uuid,
        requested_id: Option<Uuid>,
    ) -> (Uuid, Option<Uuid>) {
        let requested_id = match requested_id {
            Some(requested) if requested != item_id => Some(
                match db::Media::get_by_id(&ctx.db, &requested)
                    .await
                    .ok()
                    .flatten()
                {
                    Some(_) => requested,
                    None => crate::services::VersionId::decode(&ctx.db, requested)
                        .await
                        .map_or(requested, |v| v.group),
                },
            ),
            requested => requested,
        };
        let owner = match db::Media::get_by_id(&ctx.db, &item_id)
            .await
            .ok()
            .flatten()
        {
            Some(row) => match row.kind {
                db::MediaKind::Stream => row
                    .parent_id
                    .map(|owner| (owner, item_id)),
                db::MediaKind::StreamGroup => user_id
                    .and_then(|user_id| {
                        Self::get_group_item(&ctx.store, user_id, StreamGroupId(row.id))
                    })
                    .map(ItemId::uuid)
                    .map(|owner| (owner, item_id)),
                _ => None,
            },
            None => crate::services::VersionId::decode(&ctx.db, item_id)
                .await
                .map(|v| (v.owner, v.group)),
        };
        match owner {
            Some((owner, version)) => (
                owner,
                Some(
                    requested_id
                        .filter(|r| *r != item_id)
                        .unwrap_or(version),
                ),
            ),
            None => (item_id, requested_id),
        }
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
        let (item_id, requested_id) =
            Self::version_target(ctx, user_id.map(UserId), item_id, requested_id).await;
        let lookup_id = requested_id.unwrap_or(item_id);
        // Resolve the id the way PlaybackInfo does: `resolve_item` is
        // `get_by_id` plus the synthetic-id path (search/catalog ids that have
        // no row yet), so a client playing such an item reaches its streams.
        let media = crate::services::MediaResolveService::resolve_item(lookup_id, ctx)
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
                let scope = Some(
                    ctx.addons
                        .stream_scope(&ctx.db, user_id)
                        .await,
                );
                let mut candidates = db::StreamGroup::streams_for(
                    &ctx.db,
                    &gid,
                    &item_id,
                    scope.clone(),
                )
                .await?;
                if candidates.is_empty() {
                    return Err(anyhow::anyhow!(
                        "no streams available for group {}",
                        gid
                    ));
                }
                let cascade = db::StreamGroup::streams_for_groups_after(
                    &ctx.db, &gid, &item_id, scope,
                )
                .await
                .unwrap_or_default();
                candidates.extend(cascade);
                Ok(candidates.remove(0))
            }
            db::MediaKind::Movie
            | db::MediaKind::Episode
            | db::MediaKind::Track
            | db::MediaKind::TvChannel
            | db::MediaKind::TvProgram => {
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
                } else {
                    // The device's PlaybackInfo pick first, then stored order.
                    let saved = device_key.and_then(|key| {
                        ctx.store
                            .get::<Uuid>(crate::store_keys::device_stream(item_id, key))
                    });
                    if let Some(pos) = saved.and_then(|sid| {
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

    /// `streams` best first by the media source sort mode, or as given when
    /// there is no ranking context (or sorting is disabled).
    async fn ranked(
        &self,
        mut streams: Vec<db::Media>,
        ranking: Option<SourceRankingContext<'_>>,
        prefs: DefaultStreamPrefs<'_>,
    ) -> Vec<db::Media> {
        if let Some(ranking) = ranking {
            Self::rank_media_sources(
                &self
                    .ctx
                    .db,
                &mut streams,
                ranking,
                prefs,
            )
            .await;
        }
        streams
    }

    async fn resolve_stream_group(
        &mut self,
        media: db::Media,
        ranking: Option<SourceRankingContext<'_>>,
        prefs: DefaultStreamPrefs<'_>,
    ) -> anyhow::Result<()> {
        let gid = media.id;
        let gtitle = media
            .title
            .clone();
        let scope = Some(
            self.ctx
                .addons
                .stream_scope(
                    &self
                        .ctx
                        .db,
                    self.user_id,
                )
                .await,
        );
        let candidates = db::StreamGroup::streams_for(
            &self
                .ctx
                .db,
            &gid,
            &self.item_id,
            scope.clone(),
        )
        .await?;
        if candidates.is_empty() {
            return Err(anyhow::anyhow!("no streams available for group {}", gid));
        }
        let cascade = db::StreamGroup::streams_per_group_after(
            &self
                .ctx
                .db,
            &gid,
            &self.item_id,
            scope,
        )
        .await
        .unwrap_or_default();
        // The group's own streams best first, then those of each later group,
        // ranked within their own group so the fallback still goes group by
        // group, in the admin's order.
        let mut candidates = self
            .ranked(candidates, ranking, prefs)
            .await;
        for later in cascade {
            candidates.extend(
                self.ranked(later, ranking, prefs)
                    .await,
            );
        }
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
                specific_requested: true,
            };
        }

        let mut probe_pool = all_streams.clone();

        let candidates = if specific_requested {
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
            // No specific stream requested — either no ID at all, or
            // media_source_id == item_id (Android TV auto-play sends this
            // instead of omitting the field; specific_requested is already
            // false for it, so source[0].id still gets overridden to item_id
            // by the caller). Both cases mean the same thing: let capability
            // ranking pick the best version, not just whichever happened to
            // be first in DB order — that used to be special-cased to
            // truncate to `all_streams[0]` unranked, which raced ahead of
            // playback.rs's post-probe SourceRankingContext sort by leaving
            // it nothing else to rank.
            //
            // Return all versions for the selection UI. `probe_candidates`
            // real-probes the one PlaybackInfo will list first, since that
            // is the one auto-play plays. Probe fallback tries siblings best
            // filename quality first.
            probe_pool = quality_ordered_probe_pool(&all_streams);
            all_streams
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
            specific_requested,
        }
    }

    /// Puts `candidates` in the order PlaybackInfo lists them: addon order
    /// without `ranking`, else `rank_media_sources`. Also returns the
    /// subtitle-extraction flags ranking looked up.
    async fn rank_candidates(
        &self,
        mut candidates: Vec<db::Media>,
        ranking: Option<SourceRankingContext<'_>>,
        prefs: DefaultStreamPrefs<'_>,
    ) -> (Vec<db::Media>, std::collections::HashMap<Uuid, bool>) {
        let extraction = match ranking {
            Some(ranking) => {
                Self::rank_media_sources_with_groups(
                    &self
                        .ctx
                        .db,
                    &mut candidates,
                    ranking,
                    prefs,
                    self.sort_groups,
                )
                .await
            }
            None => Default::default(),
        };
        (candidates, extraction)
    }

    /// Probe all stream candidates and return stamped results.
    ///
    /// Internally calls `select_streams()`, loads probe config, then invokes `probe_stream`
    /// for each candidate. Results come back in the order PlaybackInfo lists
    /// them (see `rank_candidates`; `ranking` is `None` for addon order).
    /// Without a specific request only the first one, the source auto-play
    /// plays, gets a real probe. Source ID/name/path/remux are stamped before
    /// returning so the handler only deals with playback-decision work.
    pub async fn probe_candidates(
        &self,
        ranking: Option<SourceRankingContext<'_>>,
        prefs: DefaultStreamPrefs<'_>,
    ) -> anyhow::Result<ProbedStreams> {
        let mut sel = self.select_streams();
        let (candidates, extraction) = self
            .rank_candidates(std::mem::take(&mut sel.candidates), ranking, prefs)
            .await;
        sel.candidates = candidates;
        let preferred_probe_id = if sel.specific_requested {
            None
        } else {
            sel.candidates
                .first()
                .map(|s| s.id)
        };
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
        // Alias-aware: search and catalog ids resolve to a persisted item.
        let mut item =
            crate::services::MediaResolveService::resolve_item(self.item_id, &self.ctx)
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

        // Addon subtitles are fetched for every candidate that is probed or
        // already has real probe data: those are the sources that list
        // embedded tracks, so they must list the add-on ones too or a
        // download would rebuild a different menu than the one advertised.
        // The fetches start now, concurrently, so each overlaps the probe
        // loop below instead of adding to it.
        let mut subtitle_fetches: std::collections::HashMap<
            Uuid,
            tokio::task::JoinHandle<Vec<crate::addons::SubtitleInfo>>,
        > = sel
            .candidates
            .iter()
            .filter(|stream| {
                let probed =
                    !preferred_probe_id.is_some_and(|preferred| stream.id != preferred);
                let real_probe_data = stream
                    .probe_data
                    .as_ref()
                    .is_some_and(|pd| {
                        pd.video_stream()
                            .is_some()
                            && !pd.is_filename_guess()
                    });
                probed || real_probe_data
            })
            .filter_map(|stream| {
                let mut media = item
                    .clone()
                    .filter(|it| !it.is_live())?;
                let ctx = self
                    .ctx
                    .clone();
                let user_id = self.user_id;
                let stream = stream.clone();
                Some((
                    stream.id,
                    tokio::spawn(async move {
                        Self::subtitles_for_stream(
                            &ctx, &mut media, &stream, false, user_id,
                        )
                        .await
                    }),
                ))
            })
            .collect();

        let mut results = Vec::with_capacity(
            sel.candidates
                .len(),
        );
        let mut has_probed_source = false;
        for (idx, stream) in sel
            .candidates
            .into_iter()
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
                &self
                    .ctx
                    .store,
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
                provider_info: effective_stream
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
            let item_runtime = item
                .as_ref()
                .and_then(|it| it.runtime);
            if outcome == ProbeOutcome::Cached {
                debug!(id = %effective_stream.id, "remuxdb: skipping (cached probe or filename guess)");
            } else if !remuxdb_enabled {
                debug!(id = %effective_stream.id, "remuxdb: skipping (disabled)");
            } else if !is_remuxdb_kind {
                debug!(id = %effective_stream.id, kind = ?item.as_ref().map(|it| &it.kind), "remuxdb: skipping (not movie/episode)");
            } else if source.is_filename_guess() {
                debug!(id = %effective_stream.id, "remuxdb: skipping (filename guess, not a real probe)");
            } else if effective_stream
                .stream_info
                .as_ref()
                .is_some_and(|si| si.is_other_file(source.size))
            {
                debug!(id = %effective_stream.id, "remuxdb: skipping (probed file is not the listed release)");
            } else if implausible_runtime(item_runtime, source.run_time_ticks) {
                debug!(id = %effective_stream.id, runtime_secs = ?item_runtime, probed_ticks = ?source.run_time_ticks, "remuxdb: skipping (probed duration implausible for the item)");
            } else if let Some(url) = self
                .ctx
                .config
                .remuxdb_url
                .clone()
            {
                match media_info_from_probe(&source, &effective_stream, item.as_ref()) {
                    Ok(mi) => {
                        debug!(id = %effective_stream.id, url = %crate::playback::probe::redact_url(&url), "remuxdb: submitting mediainfo");
                        let token = probe_cfg
                            .remuxdb_token
                            .clone();
                        tokio::spawn(mi.submit(url, token));
                    }
                    Err(reason) => {
                        warn!(id = %effective_stream.id, reason, "remuxdb: skipping submission");
                    }
                }
            }

            let allow_subtitle_extraction = match extraction.get(&effective_stream.id) {
                Some(allow) => *allow,
                None => {
                    effective_stream
                        .allows_subtitle_extraction(
                            &self
                                .ctx
                                .db,
                        )
                        .await
                }
            };
            results.push(ProbeResult {
                source,
                stream,
                effective_stream,
                allow_subtitle_extraction,
                external_subtitles,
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

    /// Remember which stream a PlaybackInfo answer told the client to play,
    /// after probe fallback and ordering. Clients may request the item ID
    /// (auto-play: PlaybackInfo rewrites `MediaSources[0].Id` to it), a
    /// stream-group ID, or the originally selected stream ID even after
    /// PlaybackInfo returned a fallback. Keying by the play session and that
    /// requested ID makes every playback endpoint serve the stream whose media
    /// info was returned to the client.
    ///
    /// `stream_id` is the candidate as listed; `effective_stream_id` is the
    /// stream probed for it (they differ after a probe fallback).
    pub fn save_selected_stream(
        &self,
        play_session_id: &str,
        device_id: &str,
        specific_requested: bool,
        stream_id: Uuid,
        effective_stream_id: Uuid,
    ) {
        let source_id = match &self.group {
            Some((gid, _, _)) => *gid,
            None if specific_requested => self
                .requested_id
                .unwrap_or(self.item_id),
            None => self.item_id,
        };
        self.ctx
            .store
            .save(
                crate::store_keys::session_selected_stream(play_session_id, source_id),
                effective_stream_id,
                std::time::Duration::from_secs(24 * 3600),
            );
        // A client continuing playback (audio switch) asks again by item id,
        // so the release must be findable under it as well as under the
        // release id the answer carried.
        if self
            .group
            .is_none()
            && source_id != self.item_id
        {
            self.ctx
                .store
                .save(
                    crate::store_keys::session_selected_stream(
                        play_session_id,
                        self.item_id,
                    ),
                    effective_stream_id,
                    std::time::Duration::from_secs(24 * 3600),
                );
        }
        // Infuse's direct stream URL has MediaSourceId but no PlaySessionId or
        // DeviceId query parameter, and subtitle downloads carry no
        // PlaySessionId either. Keep a mapping for those requests too, keyed
        // by the device its access token belongs to, for as long as a
        // playback can run; the next PlaybackInfo replaces it. Deduped: for a
        // specific-stream request, source_id and the listed candidate's own id
        // are frequently identical.
        let device_source_ids: std::collections::HashSet<Uuid> = [source_id, stream_id]
            .into_iter()
            .collect();
        for device_source_id in device_source_ids {
            Self::save_device_selection(
                &self.ctx,
                device_id,
                self.item_id,
                device_source_id,
                effective_stream_id,
            );
        }
    }

    /// The device-keyed mapping for `source_id`; see `save_selected_stream`.
    /// Also used for the source ids PlaybackInfo puts in subtitle URLs, which
    /// may differ from the ones above and must not keep an older selection.
    pub fn save_device_selection(
        ctx: &AppContext,
        device_id: &str,
        item_id: Uuid,
        source_id: Uuid,
        effective_stream_id: Uuid,
    ) {
        ctx.store
            .save(
                crate::store_keys::device_selected_stream(
                    device_id, item_id, source_id,
                ),
                effective_stream_id,
                std::time::Duration::from_secs(24 * 3600),
            );
    }

    /// The stream PlaybackInfo selected when it answered `play_session_id`
    /// with `source_id` (item, group, or stream ID), if any.
    pub fn selected_stream_for(
        ctx: &AppContext,
        play_session_id: &str,
        source_id: Uuid,
    ) -> Option<Uuid> {
        ctx.store
            .get::<Uuid>(crate::store_keys::session_selected_stream(
                play_session_id,
                source_id,
            ))
            .map(|id| *id)
    }

    /// Fallback for clients that omit PlaySessionId from the stream URL.
    /// Scoped by device, not user: two devices of one user can call
    /// PlaybackInfo for the same item with different capabilities, and each
    /// must get its own selection. A device belongs to one user, so this
    /// also never answers another user's request.
    pub fn device_selected_stream_for(
        ctx: &AppContext,
        device_id: &str,
        item_id: Uuid,
        source_id: Uuid,
    ) -> Option<Uuid> {
        ctx.store
            .get::<Uuid>(crate::store_keys::device_selected_stream(
                device_id, item_id, source_id,
            ))
            .map(|id| *id)
    }

    /// The stream a playback request for `item_id` / `media_source_id` must
    /// serve, as selected by the PlaybackInfo that answered it: looked up by
    /// play session when the request carries one, otherwise by the requesting
    /// device's recent request. A request with a PlaySessionId PlaybackInfo
    /// never answered for this source resolves on its own terms — a recent
    /// selection from an earlier session must not override it.
    pub fn selected_stream_id(
        ctx: &AppContext,
        device_id: Option<&str>,
        item_id: Uuid,
        media_source_id: Option<Uuid>,
        play_session_id: Option<&str>,
    ) -> Option<Uuid> {
        let source_id = media_source_id.unwrap_or(item_id);
        match play_session_id {
            Some(psid) => Self::selected_stream_for(ctx, psid, source_id),
            None => device_id.and_then(|device_id| {
                Self::device_selected_stream_for(ctx, device_id, item_id, source_id)
            }),
        }
    }

    /// Remember the audio/subtitle language the user just switched to, so the
    /// next play (of any release or title) starts with it. Only an explicit
    /// change counts: a report that merely repeats the track the session
    /// started on, or names one for the first time, may be the server's own
    /// default echoed back and must not turn into the user's choice.
    pub async fn remember_track_choice(
        ctx: &AppContext,
        user: &db::User,
        before: &crate::playback_session::PlaybackSession,
        report: &api::PlaybackInfo,
    ) {
        let cfg = user
            .configuration
            .as_ref()
            .map(|c| {
                c.0.clone()
            })
            .unwrap_or_default();
        let changed =
            |before: Option<i32>, reported: Option<i32>| match (before, reported) {
                (Some(before), Some(reported)) if before != reported => Some(reported),
                _ => None,
            };
        let audio = changed(before.audio_stream_index, report.audio_stream_index)
            .filter(|_| cfg.remember_audio_selections)
            .filter(|index| *index >= 0);
        let subtitle =
            changed(before.subtitle_stream_index, report.subtitle_stream_index)
                .filter(|_| cfg.remember_subtitle_selections);
        if audio.is_none() && subtitle.is_none() {
            return;
        }
        let item_id = if report
            .item_id
            .is_nil()
        {
            before.item_id
        } else {
            report.item_id
        };
        let psid = &before.play_session_id;
        let audio_lang = match audio {
            Some(index) => {
                Self::track_language(
                    ctx,
                    psid,
                    item_id,
                    before
                        .media_source_id
                        .as_deref(),
                    index,
                    api::MediaStreamType::Audio,
                )
                .await
            }
            None => None,
        };
        let subtitle_choice = match subtitle {
            Some(index) if index < 0 => {
                Some(remux_sdks::remux::RememberedSubtitle::Off)
            }
            Some(index) => Self::track_language(
                ctx,
                psid,
                item_id,
                before
                    .media_source_id
                    .as_deref(),
                index,
                api::MediaStreamType::Subtitle,
            )
            .await
            .map(remux_sdks::remux::RememberedSubtitle::Language),
            None => None,
        };
        let Ok(Some(media)) = db::Media::get_by_id(&ctx.db, &item_id).await else {
            return;
        };
        if let Err(err) = db::UserMediaState::remember_languages(
            &ctx.db,
            user,
            &media,
            audio_lang.as_deref(),
            subtitle_choice.as_ref(),
        )
        .await
        {
            tracing::warn!(%err, "failed to remember the chosen track language");
        }
    }

    /// Remember the tracks PlaybackInfo advertised for `play_session_id`, with
    /// the language of each. Addon and sidecar subtitles are added after the
    /// probe, so their indexes exist nowhere else.
    pub fn save_advertised_tracks(
        ctx: &AppContext,
        play_session_id: &str,
        streams: &[api::MediaStream],
    ) {
        let tracks: Vec<AdvertisedTrack> = streams
            .iter()
            .filter_map(|s| {
                Some(AdvertisedTrack {
                    index: s.index,
                    kind: s
                        .type_
                        .clone(),
                    language: s
                        .language
                        .clone(),
                })
            })
            .collect();
        ctx.store
            .save(
                crate::store_keys::play_session_tracks(play_session_id),
                tracks,
                std::time::Duration::from_secs(24 * 3600),
            );
    }

    /// Two-letter language of track `index` in what `play_session_id` was
    /// told, if it has one.
    async fn track_language(
        ctx: &AppContext,
        play_session_id: &str,
        item_id: Uuid,
        media_source_id: Option<&str>,
        index: i32,
        kind: api::MediaStreamType,
    ) -> Option<String> {
        let index = i64::from(index);
        if let Some(tracks) = ctx
            .store
            .get::<Vec<AdvertisedTrack>>(crate::store_keys::play_session_tracks(
                play_session_id,
            ))
        {
            return tracks
                .iter()
                .find(|t| t.index == index && t.kind == kind)?
                .language
                .as_deref()
                .and_then(remux_sdks::remux::lang_to_two_letter);
        }
        // No PlaybackInfo answered this session (a client that skipped it):
        // the probed release is the best there is.
        let release =
            Self::played_release(ctx, play_session_id, item_id, media_source_id)?;
        let release = db::Media::get_by_id(&ctx.db, &release)
            .await
            .ok()??;
        let language = release
            .probe_data?
            .media_streams
            .into_iter()
            .find(|s| s.type_ == kind && s.index == index)?
            .language?;
        remux_sdks::remux::lang_to_two_letter(&language)
    }

    /// The release (stream) `play_session_id` plays for `item_id`: the one its
    /// PlaybackInfo answer selected, else the source the client named. The
    /// reported `MediaSourceId` alone is not enough, as auto-play answers
    /// stamp the first source with the item id.
    pub fn played_release(
        ctx: &AppContext,
        play_session_id: &str,
        item_id: Uuid,
        media_source_id: Option<&str>,
    ) -> Option<Uuid> {
        Self::selected_stream_for(ctx, play_session_id, item_id).or_else(|| {
            let source = media_source_id.and_then(|id| Uuid::parse_str(id).ok())?;
            Self::selected_stream_for(ctx, play_session_id, source).or(Some(source))
        })
    }

    /// The release `device_id` is playing for `item_id` right now, when a
    /// PlaybackInfo for that item should stay on it.
    ///
    /// Auto-play answers stamp the first source's id with the item id, so a
    /// client that changes audio track or restarts mid-playback asks again with
    /// `MediaSourceId == item_id`. Ranking the releases anew would pick another
    /// release whenever the requested track index favours it, and the index
    /// (valid for the old release only) would then land on the wrong language.
    /// A request that names a specific source is never overridden, and neither
    /// is one for an item the device is not playing, or whose session went
    /// quiet (a client that died without reporting a stop): a fresh play ranks
    /// anew.
    pub fn running_release(
        ctx: &AppContext,
        device_id: &str,
        item_id: Uuid,
        requested: Option<Uuid>,
    ) -> Option<Uuid> {
        if requested.is_some_and(|id| id != item_id) {
            return None;
        }
        let running = ctx
            .sessions
            .get_by_device(device_id)
            .filter(|session| session.item_id == item_id)
            .filter(|session| {
                chrono::Utc::now() - session.last_activity < RUNNING_RELEASE_WINDOW
            })?;
        Self::selected_stream_for(ctx, &running.play_session_id, item_id)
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
                crate::store_keys::device_stream(self.item_id, device_key),
                self.candidate()
                    .id,
                std::time::Duration::from_secs(24 * 3600),
            );
        if let Some(uid) = self.user_id {
            Self::save_group_item(
                &self
                    .ctx
                    .store,
                UserId(uid),
                StreamGroupId(*gid),
                ItemId(self.item_id),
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
        user_id: UserId,
        group_id: StreamGroupId,
        item_id: ItemId,
    ) {
        store.save(
            crate::store_keys::group_item(user_id, group_id),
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
        user_id: UserId,
        group_id: StreamGroupId,
    ) -> Option<ItemId> {
        store
            .get::<ItemId>(crate::store_keys::group_item(user_id, group_id))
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
    /// True when the client named a specific stream — keep its UUID, don't override to item_id.
    pub specific_requested: bool,
}

/// Probed durations outside 2/3..2x the item's runtime are of another title:
/// RemuxDB has such entries (a 92 min file for 169 min Interstellar), while
/// extended cuts stay within ~1.4x.
const MIN_RUNTIME_RATIO: f64 = 2.0 / 3.0;
const MAX_RUNTIME_RATIO: f64 = 2.0;

pub(crate) fn implausible_runtime(
    runtime_secs: Option<i64>,
    probed_ticks: Option<i64>,
) -> bool {
    let (Some(runtime), Some(probed)) = (
        runtime_secs
            .filter(|&s| s > 0)
            .and_then(|s| s.to_ticks(TickUnit::Seconds)),
        probed_ticks.filter(|&t| t > 0),
    ) else {
        return false;
    };
    let ratio = probed as f64 / runtime as f64;
    !(MIN_RUNTIME_RATIO..=MAX_RUNTIME_RATIO).contains(&ratio)
}

fn media_info_from_probe(
    probe: &api::MediaSourceInfo,
    stream: &db::Media,
    item: Option<&db::Media>,
) -> Result<remuxdb::MediaInfoPayload, &'static str> {
    let (info_hash, file_idx, nzb, filename) = match stream
        .stream_info
        .as_ref()
    {
        Some(si) => {
            let (hash, idx) = match si.torrent_identity() {
                Some((hash, idx)) => (Some(hash.to_owned()), idx),
                None => (None, None),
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
        return Err(
            if stream
                .stream_info
                .is_none()
            {
                "stream has no stream_info at all"
            } else {
                "stream_info has neither a torrent hash nor a usenet nzb identity"
            },
        );
    }

    let (kind, external_ids, season, episode) = if let Some(item) = item {
        let kind = match item.kind {
            db::MediaKind::Episode => "episode",
            _ => "movie",
        }
        .to_string();
        let own_imdb = item
            .external_ids
            .imdb
            .as_ref()
            .map(|v| v.to_string());
        let series_imdb = item
            .grandparent
            .as_deref()
            .and_then(|gp| {
                gp.external_ids
                    .imdb
                    .as_ref()
            })
            .map(|v| v.to_string());
        // RemuxDB stores episodes under the series id: an episode's own
        // tconst would 404.
        let imdb_id = if item.kind == db::MediaKind::Episode {
            series_imdb.or(own_imdb)
        } else {
            own_imdb.or(series_imdb)
        };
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

    let size = probe
        .size
        .or_else(|| {
            stream
                .stream_info
                .as_ref()
                .and_then(|si| si.size)
        })
        .filter(|&s| s > 0)
        .ok_or("no positive size on probe or stream_info")?;

    let tracks: Vec<remuxdb::TrackPayload> = probe
        .media_streams
        .iter()
        .filter_map(|ms| remuxdb::TrackPayload::try_from(ms).ok())
        .collect();

    Ok(remuxdb::MediaInfoPayload {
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
        size,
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
