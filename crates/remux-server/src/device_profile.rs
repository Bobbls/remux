pub(crate) use remux_sdks::remux::{AudioCodec, SubtitleCodec, VideoCodec};
use remux_sdks::remux::{
    CodecProfile, DeviceProfile, DirectPlayProfile, MediaSourceInfo, MediaStream,
    MediaStreamType, ProfileCondition, SubtitleDeliveryMethod, TranscodeReason,
    TranscodeReasons, TranscodingProfile,
};

pub trait DeviceProfileExt {
    fn video_transcoding_profile(&self) -> Option<&TranscodingProfile>;
    fn audio_transcoding_profile(&self) -> Option<&TranscodingProfile>;
    fn subtitle_delivery_method(&self, codec: &str) -> Option<SubtitleDeliveryMethod>;
    fn supports_direct_play(&self, media_source: &MediaSourceInfo) -> bool;
    fn check_direct_play(&self, media_source: &MediaSourceInfo) -> TranscodeReasons;
    fn hevc_copy_tag(&self, media_source: &MediaSourceInfo) -> &'static str;
}
pub(crate) fn subtitle_codec_matches_profile(
    codec: &str,
    profile_format: &str,
) -> bool {
    match (
        codec
            .trim()
            .parse::<SubtitleCodec>(),
        profile_format
            .trim()
            .parse::<SubtitleCodec>(),
    ) {
        (Ok(a), Ok(b)) => a == b,
        _ => codec
            .trim()
            .eq_ignore_ascii_case(profile_format.trim()),
    }
}

/// Whether `device_profile` declares `codec` in a `subtitle_profiles` entry
/// (strict `SubtitleCodec` parse on both sides — no raw-string fallback),
/// restricted to entries using `method` when given, or any method for
/// `None`.
pub(crate) fn profile_declares_subtitle_codec(
    device_profile: Option<&DeviceProfile>,
    codec: &SubtitleCodec,
    method: Option<SubtitleDeliveryMethod>,
) -> bool {
    device_profile.is_some_and(|dp| {
        dp.subtitle_profiles
            .iter()
            .filter(|p| method.is_none() || p.method == method)
            .filter_map(|p| {
                p.format
                    .as_deref()
            })
            .any(|f| {
                f.parse::<SubtitleCodec>()
                    .ok()
                    .as_ref()
                    == Some(codec)
            })
    })
}

/// Whether `device_profile` embeds `codec` (an `Embed` entry for this exact
/// codec). This is `apply_subtitle_delivery`'s actual embed decision, pulled
/// out so other code that needs to predict it (e.g. deciding whether an
/// unsupported-embedded subtitle can be dropped in favor of a matching
/// external one) can't drift from what playback will really do.
pub(crate) fn profile_embeds_subtitle_codec(
    device_profile: Option<&DeviceProfile>,
    codec: &SubtitleCodec,
) -> bool {
    profile_declares_subtitle_codec(
        device_profile,
        codec,
        Some(SubtitleDeliveryMethod::Embed),
    )
}

/// Whether an embedded subtitle stream with `codec` can actually be
/// delivered to `device_profile`, given whether on-demand extraction is
/// feasible for this source right now (`allow_extraction` — only ever true
/// for a local source). This
/// is the single source of truth for "is this embedded subtitle usable" —
/// used to decide whether a burn-in transcode reason is needed
/// (`subtitle_burn_reason`), whether Strip mode should drop the stream
/// (`api/playback.rs`'s pre-`resolve_default_streams` filter), and mirrors
/// what `apply_subtitle_delivery` actually offers. These three call sites
/// drifted apart before by each reimplementing this check slightly
/// differently — route them all through here instead.
///
/// - Text subtitles: deliverable via Embed, or via External whenever
///   extraction is feasible (extraction always converts a text codec to
///   vtt/srt/ass on demand — no profile format match required for that).
/// - Image subtitles: only PGS has any external delivery path at all (raw
///   passthrough into an HLS "sup" file; DVD/DVB subtitle bitstreams don't
///   fit that container and have no conversion path either). So an image
///   subtitle is deliverable via Embed, or via External only when it's PGS,
///   extraction is feasible, AND the profile explicitly declares PGS
///   support for External — there's no OCR/text fallback to rely on
///   otherwise, so a "some subtitle_profiles entry merely mentions pgs"
///   check (regardless of method) isn't enough.
pub(crate) fn subtitle_codec_deliverable(
    codec: &SubtitleCodec,
    device_profile: Option<&DeviceProfile>,
    allow_extraction: bool,
) -> bool {
    if profile_embeds_subtitle_codec(device_profile, codec) {
        return true;
    }
    if !allow_extraction {
        return false;
    }
    if codec.is_image() {
        *codec == SubtitleCodec::Pgs
            && profile_declares_subtitle_codec(
                device_profile,
                codec,
                Some(SubtitleDeliveryMethod::External),
            )
    } else {
        true
    }
}

/// Whether PlaybackInfo keeps `stream` in a source's `media_streams`. Drops
/// an embedded subtitle that can't be delivered (see
/// `subtitle_codec_deliverable`) unless it's an image subtitle that Burn mode
/// can still burn in. The subtitle endpoint numbers add-on externals after
/// the streams this keeps, so both must use this same rule.
pub(crate) fn keeps_embedded_subtitle(
    stream: &MediaStream,
    device_profile: Option<&DeviceProfile>,
    allow_extraction: bool,
    subtitle_mode: EmbeddedSubtitleHandling,
) -> bool {
    if !matches!(stream.type_, MediaStreamType::Subtitle) || stream.is_external {
        return true;
    }
    let codec = SubtitleCodec::from_codec_name(
        stream
            .codec
            .as_deref()
            .unwrap_or_default(),
    );
    if subtitle_codec_deliverable(&codec, device_profile, allow_extraction) {
        return true;
    }
    !stream.is_text_subtitle_stream() && subtitle_mode == EmbeddedSubtitleHandling::Burn
}

impl DeviceProfileExt for DeviceProfile {
    fn video_transcoding_profile(&self) -> Option<&TranscodingProfile> {
        let is_video = |p: &&TranscodingProfile| {
            p.type_
                .as_deref()
                .map(|t| t.eq_ignore_ascii_case("Video"))
                .unwrap_or(false)
        };
        // Prefer HTTP progressive over HLS: clients like Streamyfin hardcode
        // contentType "video/mp4", so an HLS URL causes the Chromecast to reject.
        self.transcoding_profiles
            .iter()
            .find(|p| {
                is_video(p)
                    && p.protocol
                        .as_deref()
                        .map(|pr| pr.eq_ignore_ascii_case("http"))
                        .unwrap_or(false)
            })
            .or_else(|| {
                self.transcoding_profiles
                    .iter()
                    .find(|p| is_video(p))
            })
    }

    fn audio_transcoding_profile(&self) -> Option<&TranscodingProfile> {
        self.transcoding_profiles
            .iter()
            .find(|p| {
                p.type_
                    .as_deref()
                    .map(|t| t.eq_ignore_ascii_case("Audio"))
                    .unwrap_or(false)
            })
    }

    fn subtitle_delivery_method(&self, codec: &str) -> Option<SubtitleDeliveryMethod> {
        self.subtitle_profiles
            .iter()
            .find(|p| {
                p.format
                    .as_deref()
                    .map(|f| subtitle_codec_matches_profile(codec, f))
                    .unwrap_or(false)
            })
            .and_then(|p| {
                p.method
                    .clone()
            })
    }

    fn supports_direct_play(&self, media_source: &MediaSourceInfo) -> bool {
        self.check_direct_play(media_source)
            .is_empty()
    }

    fn check_direct_play(&self, media_source: &MediaSourceInfo) -> TranscodeReasons {
        let source_has_video = media_source
            .video_stream()
            .is_some();
        let mut best: Option<TranscodeReasons> = None;
        for profile in &self.direct_play_profiles {
            if let Some(t) = &profile.type_ {
                if t.eq_ignore_ascii_case("Video") && !source_has_video {
                    continue;
                }
                if t.eq_ignore_ascii_case("Audio") && source_has_video {
                    continue;
                }
            }
            let reasons = profile.check_reasons(media_source);
            if reasons.is_empty() {
                return reasons;
            }
            best = Some(match best {
                None => reasons,
                Some(prev) => {
                    let reasons_cost = transcode_cost_tier(&reasons);
                    let previous_cost = transcode_cost_tier(&prev);
                    if reasons_cost > previous_cost
                        || (reasons_cost == previous_cost
                            && reasons
                                .0
                                .len()
                                < prev
                                    .0
                                    .len())
                    {
                        reasons
                    } else {
                        prev
                    }
                }
            });
        }
        let mut reasons = best.unwrap_or_else(|| {
            let mut r = TranscodeReasons::default();
            r.insert(TranscodeReason::ContainerNotSupported(
                "no matching profile".into(),
            ));
            r
        });

        check_codec_profiles(self, media_source, &mut reasons);
        check_subtitle_codec(self, media_source, &mut reasons);

        reasons
    }

    /// Which HEVC sample-entry tag to write when we stream-copy HEVC into fMP4.
    ///
    /// Two independent questions decide this, and `hvc1` — today's behaviour,
    /// and what Apple's HLS authoring spec mandates — wins unless both come
    /// back clean:
    ///
    /// 1. *What will the client accept?* Apple clients advertise a
    ///    `VideoCodecTag` condition on their hevc codec profile (Safari sends
    ///    `EqualsAny hvc1|dvh1`); most clients omit it entirely. Asked through
    ///    the client's own conditions, so `Equals`/`NotEquals`/`EqualsAny` are
    ///    all honoured without re-implementing them here.
    /// 2. *Is `hvc1` true for this file?* `hvc1` promises the `hvcC` carries
    ///    VPS/SPS/PPS out-of-band, which is a lie for sources that keep
    ///    parameter sets in-band (some WEB-DL repackages). ffmpeg copies the
    ///    header-only record through verbatim and the resulting empty `hvcC`
    ///    leaves ExoPlayer unable to initialise a decoder. A muxer that put the
    ///    parameter sets in-band said so in its own sample entry, so the
    ///    source's fourcc is the signal.
    ///
    /// A silent client on an ordinary `hvc1` source therefore stays on `hvc1`;
    /// only a source that is itself `hev1` moves, and only when the client
    /// hasn't ruled `hev1` out.
    fn hevc_copy_tag(&self, media_source: &MediaSourceInfo) -> &'static str {
        let client_rejects = |tag: &str| {
            let Some(video_stream) = media_source.video_stream() else {
                return false;
            };
            self.codec_profiles
                .iter()
                .filter(|cp| matches!(cp.type_, None | Some(CodecProfileType::Video)))
                .filter(|cp| cp.applies_to_media(media_source, video_stream, "hevc"))
                .flat_map(|cp| &cp.conditions)
                .filter(|cond| {
                    cond.property
                        .as_ref()
                        == Some(&ProfileConditionProperty::VideoCodecTag)
                })
                .any(|cond| !cond.is_satisfied_opt(Some(tag)))
        };

        // A declared constraint is the client telling us outright. Checked
        // hvc1-first so a contradictory profile that rejects both still lands
        // on today's behaviour.
        if client_rejects(HEVC_TAG_HEV1) {
            return HEVC_TAG_HVC1;
        }
        if client_rejects(HEVC_TAG_HVC1) {
            return HEVC_TAG_HEV1;
        }

        // The client takes either, so keep hvc1 unless the source itself says
        // its parameter sets are in-band.
        let source_is_hev1 = media_source
            .video_stream()
            .and_then(|s| {
                s.codec_tag
                    .as_deref()
            })
            .is_some_and(|tag| tag.eq_ignore_ascii_case(HEVC_TAG_HEV1));

        if source_is_hev1 {
            HEVC_TAG_HEV1
        } else {
            HEVC_TAG_HVC1
        }
    }
}

fn check_codec_profiles(
    profile: &DeviceProfile,
    media_source: &MediaSourceInfo,
    reasons: &mut TranscodeReasons,
) {
    let has_video = media_source
        .video_stream()
        .is_some();
    for cp in &profile.codec_profiles {
        let type_ = cp
            .type_
            .as_deref()
            .unwrap_or("");
        if type_.eq_ignore_ascii_case("Video") {
            if let Some(stream) = media_source.video_stream() {
                let codec = stream
                    .codec
                    .as_deref()
                    .unwrap_or("");
                if cp.applies_to_codec(codec) {
                    for r in cp
                        .check_reasons(stream)
                        .0
                    {
                        reasons.insert(r);
                    }
                }
            }
        } else if type_.eq_ignore_ascii_case("Audio") {
            if let Some(stream) = media_source.audio_stream() {
                let codec = stream
                    .codec
                    .as_deref()
                    .unwrap_or("");
                if cp.applies_to_codec(codec) {
                    for r in cp
                        .check_reasons(stream)
                        .0
                    {
                        reasons.insert(r);
                    }
                }
            }
        }
    }
}

fn check_subtitle_codec(
    profile: &DeviceProfile,
    media_source: &MediaSourceInfo,
    reasons: &mut TranscodeReasons,
) {
    let sub_idx = match media_source.default_subtitle_stream_index {
        Some(idx) => idx,
        None => return,
    };
    let sub_stream = media_source
        .media_streams
        .iter()
        .find(|s| {
            s.index == sub_idx && matches!(s.type_, Some(MediaStreamType::Subtitle))
        });
    let sub_codec = match sub_stream.and_then(|s| {
        s.codec
            .as_deref()
    }) {
        Some(c) => c,
        None => return,
    };

    // Drop/External/Embed are passthrough-compatible; Encode and Hls require transcoding.
    let supported = profile
        .subtitle_profiles
        .iter()
        .any(|p| {
            let format_matches = p
                .format
                .as_deref()
                .map(|f| subtitle_codec_matches_profile(sub_codec, f))
                .unwrap_or(false);
            if !format_matches {
                return false;
            }
            matches!(
                p.method,
                Some(
                    SubtitleDeliveryMethod::Drop
                        | SubtitleDeliveryMethod::External
                        | SubtitleDeliveryMethod::Embed
                )
            )
        });

    if !supported {
        reasons.insert(TranscodeReason::SubtitleCodecNotSupported(
            sub_codec.to_string(),
        ));
    }
}

pub trait DirectPlayProfileExt {
    fn supports_media_source(&self, media_source: &MediaSourceInfo) -> bool;
    fn check_reasons(&self, media_source: &MediaSourceInfo) -> TranscodeReasons;
    fn supports_container(&self, container: &str) -> bool;
    fn supports_video_codec(&self, codec: &str) -> bool;
    fn supports_audio_codec(&self, codec: &str) -> bool;
}

impl DirectPlayProfileExt for DirectPlayProfile {
    fn supports_media_source(&self, media_source: &MediaSourceInfo) -> bool {
        self.check_reasons(media_source)
            .is_empty()
    }

    fn check_reasons(&self, media_source: &MediaSourceInfo) -> TranscodeReasons {
        let mut reasons = TranscodeReasons::default();

        match (&self.container, &media_source.container) {
            (Some(profile_container), None) => {
                reasons.insert(TranscodeReason::ContainerNotSupported(format!(
                    "profile={profile_container} source=(none)"
                )));
            }
            (Some(profile_container), Some(source_container)) => {
                if !self.supports_container(source_container) {
                    reasons.insert(TranscodeReason::ContainerNotSupported(format!(
                        "profile={profile_container} source={source_container}"
                    )));
                }
            }
            _ => {}
        }

        if let (Some(profile_codec), Some(video_stream)) =
            (&self.video_codec, media_source.video_stream())
        {
            if let Some(video_codec) = &video_stream.codec {
                if !self.supports_video_codec(video_codec) {
                    reasons.insert(TranscodeReason::VideoCodecNotSupported(format!(
                        "profile={profile_codec} source={video_codec}"
                    )));
                }
            }
        }

        if let (Some(profile_codec), Some(audio_stream)) =
            (&self.audio_codec, media_source.audio_stream())
        {
            if let Some(audio_codec) = &audio_stream.codec {
                if !self.supports_audio_codec(audio_codec) {
                    reasons.insert(TranscodeReason::AudioCodecNotSupported(format!(
                        "profile={profile_codec} source={audio_codec}"
                    )));
                }
            }
        }

        reasons
    }

    fn supports_container(&self, container: &str) -> bool {
        // Normalize aliases: mp4 and m4a are the same format.
        let aliases: &[&str] = match container
            .to_ascii_lowercase()
            .as_str()
        {
            "mp4" => &["mp4", "m4a"],
            "m4a" => &["m4a", "mp4"],
            _ => &[],
        };
        self.container
            .as_ref()
            .map(|c| {
                c == "*"
                    || c.split(',')
                        .any(|c| {
                            let c = c.trim();
                            c.eq_ignore_ascii_case(container)
                                || aliases
                                    .iter()
                                    .any(|a| c.eq_ignore_ascii_case(a))
                        })
            })
            .unwrap_or(true)
    }

    fn supports_video_codec(&self, codec: &str) -> bool {
        self.video_codec
            .as_ref()
            .map(|v| {
                v == "*"
                    || v.split(',')
                        .any(|v| {
                            v.trim()
                                .eq_ignore_ascii_case(codec)
                        })
            })
            .unwrap_or(true)
    }

    fn supports_audio_codec(&self, codec: &str) -> bool {
        self.audio_codec
            .as_ref()
            .map(|a| {
                a == "*"
                    || a.split(',')
                        .any(|a| {
                            a.trim()
                                .eq_ignore_ascii_case(codec)
                        })
            })
            .unwrap_or(true)
    }
}

pub trait CodecProfileExt {
    fn applies_to_codec(&self, codec: &str) -> bool;
    fn applies_to_media(
        &self,
        media_source: &MediaSourceInfo,
        stream: &MediaStream,
        codec: &str,
    ) -> bool;
    fn check_reasons(
        &self,
        media_source: &MediaSourceInfo,
        stream: &MediaStream,
    ) -> TranscodeReasons;
}

impl CodecProfileExt for CodecProfile {
    fn applies_to_codec(&self, codec: &str) -> bool {
        self.codec
            .as_deref()
            .map(|c| {
                c == "*"
                    || c.split(',')
                        .any(|v| {
                            v.trim()
                                .eq_ignore_ascii_case(codec)
                        })
            })
            .unwrap_or(true)
    }

    fn applies_to_media(
        &self,
        media_source: &MediaSourceInfo,
        stream: &MediaStream,
        codec: &str,
    ) -> bool {
        if !self.applies_to_codec(codec) {
            return false;
        }
        if let Some(containers) = self
            .container
            .as_deref()
            .filter(|value| {
                !value
                    .trim()
                    .is_empty()
            })
        {
            let Some(source_container) = media_source
                .container
                .as_ref()
            else {
                return false;
            };
            if !containers
                .split(',')
                .map(str::trim)
                .any(|candidate| {
                    candidate == "*"
                        || container_name_matches(candidate, source_container)
                })
            {
                return false;
            }
        }
        self.apply_conditions
            .iter()
            .all(|condition| condition_satisfied(condition, media_source, stream))
    }

    fn check_reasons(
        &self,
        media_source: &MediaSourceInfo,
        stream: &MediaStream,
    ) -> TranscodeReasons {
        let mut reasons = TranscodeReasons::default();
        for cond in &self.conditions {
            let property = match cond
                .property
                .as_ref()
            {
                Some(p) => p,
                None => continue,
            };
            let actual = condition_property_value(media_source, stream, property);
            if !condition_satisfied_for_value(cond, property, &actual) {
                let condition = cond
                    .condition
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default();
                let detail = format!(
                    "property={property} condition={} value={} actual={}",
                    condition,
                    cond.value
                        .as_deref()
                        .unwrap_or(""),
                    actual.detail(),
                );
                let reason = match property {
                    "VideoRangeType" => {
                        TranscodeReason::VideoRangeTypeNotSupported(detail)
                    }
                    "VideoCodecTag" => {
                        TranscodeReason::VideoCodecTagNotSupported(detail)
                    }
                    _ => TranscodeReason::VideoCodecNotSupported(detail),
                };
                reasons.insert(reason);
            }
        }
        reasons
    }
}

fn stream_property_value(stream: &MediaStream, property: &str) -> Option<String> {
    match property {
        "VideoRangeType" => stream
            .video_range_type
            .as_ref()
            .map(|v| {
                v.as_str()
                    .to_string()
            }),
        "VideoCodecTag" => stream
            .codec_tag
            .clone(),
        "IsAnamorphic" => Some(
            stream
                .is_anamorphic
                .unwrap_or(false)
                .to_string(),
        ),
        "IsInterlaced" => Some(
            stream
                .is_interlaced
                .to_string(),
        ),
        "IsAVC" | "IsAvc" => Some(
            stream
                .is_avc
                .unwrap_or(false)
                .to_string(),
        ),
        "BitDepth" => stream
            .bit_depth
            .map(|v| v.to_string()),
        "RefFrames" => stream
            .ref_frames
            .map(|v| v.to_string()),
        "NumAudioStreams" | "NumVideoStreams" => None,
        "VideoLevel" | "Level" => stream
            .level
            .map(|v| v.to_string()),
        "VideoProfile" | "Profile" => stream
            .profile
            .clone(),
        "Height" => stream
            .height
            .map(|v| v.to_string()),
        "Width" => stream
            .width
            .map(|v| v.to_string()),
        "VideoFramerate" | "Framerate" => stream
            .real_frame_rate
            .map(|v| v.to_string()),
        "VideoBitrate" | "Bitrate" | "AudioBitrate" => stream
            .bit_rate
            .map(|v| v.to_string()),
        "AudioChannels" => stream
            .channels
            .map(|v| v.to_string()),
        "AudioSampleRate" => stream
            .sample_rate
            .map(|v| v.to_string()),
        _ => None,
    }
}

fn condition_satisfied(
    condition: &ProfileCondition,
    media_source: &MediaSourceInfo,
    stream: &MediaStream,
) -> bool {
    let Some(property) = condition
        .property
        .as_ref()
    else {
        return true;
    };
    let actual = condition_property_value(media_source, stream, property);
    condition_satisfied_for_value(condition, property, &actual)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ConditionValue {
    Known(String),
    Missing,
    Unsupported,
}

impl ConditionValue {
    fn as_deref(&self) -> Option<&str> {
        match self {
            Self::Known(value) => Some(value),
            Self::Missing | Self::Unsupported => None,
        }
    }

    fn detail(&self) -> &str {
        match self {
            Self::Known(value) => value,
            Self::Missing => "(unknown)",
            Self::Unsupported => "(unsupported)",
        }
    }
}

fn optional_condition_value<T: ToString>(value: Option<T>) -> ConditionValue {
    value
        .map(|value| ConditionValue::Known(value.to_string()))
        .unwrap_or(ConditionValue::Missing)
}

fn condition_satisfied_for_value(
    condition: &ProfileCondition,
    property: &ProfileConditionProperty,
    actual: &ConditionValue,
) -> bool {
    if matches!(actual, ConditionValue::Unsupported) {
        return true;
    }
    let actual = actual.as_deref();
    // A range a device doesn't list still plays as the base layer under it:
    // HDR10+ as HDR10 (as Jellyfin treats it), and Dolby Vision with an
    // HDR10, HLG or SDR base layer as that layer. Keep this rule shared by
    // both Conditions and ApplyConditions.
    if property == &ProfileConditionProperty::VideoRangeType
        && actual
            .and_then(VideoRangeType::from_jellyfin_name)
            .is_some_and(|range| {
                range
                    .fallbacks()
                    .iter()
                    .any(|fallback| condition.is_satisfied_opt(Some(fallback.as_str())))
            })
    {
        return true;
    }
    condition.is_satisfied_opt(actual)
}

fn condition_property_value(
    media_source: &MediaSourceInfo,
    stream: &MediaStream,
    property: &ProfileConditionProperty,
) -> ConditionValue {
    match property {
        ProfileConditionProperty::VideoRangeType => optional_condition_value(
            stream
                .video_range_type
                .as_ref()
                .map(|value| value.as_str()),
        ),
        ProfileConditionProperty::VideoCodecTag => optional_condition_value(
            stream
                .codec_tag
                .as_deref(),
        ),
        ProfileConditionProperty::IsAnamorphic => {
            optional_condition_value(stream.is_anamorphic)
        }
        ProfileConditionProperty::IsInterlaced => {
            optional_condition_value(Some(stream.is_interlaced))
        }
        ProfileConditionProperty::IsAvc => optional_condition_value(stream.is_avc),
        ProfileConditionProperty::VideoBitDepth
        | ProfileConditionProperty::BitDepth
        | ProfileConditionProperty::AudioBitDepth => {
            optional_condition_value(stream.bit_depth)
        }
        ProfileConditionProperty::RefFrames => optional_condition_value(
            stream
                .ref_frames
                .filter(|frames| *frames > 0),
        ),
        ProfileConditionProperty::NumStreams => ConditionValue::Known(
            media_source
                .media_streams
                .len()
                .to_string(),
        ),
        ProfileConditionProperty::NumAudioStreams => ConditionValue::Known(
            media_source
                .media_streams
                .iter()
                .filter(|stream| matches!(stream.type_, MediaStreamType::Audio))
                .count()
                .to_string(),
        ),
        ProfileConditionProperty::NumVideoStreams => ConditionValue::Known(
            media_source
                .media_streams
                .iter()
                .filter(|stream| matches!(stream.type_, MediaStreamType::Video))
                .count()
                .to_string(),
        ),
        ProfileConditionProperty::VideoLevel | ProfileConditionProperty::Level => {
            optional_condition_value(stream.level)
        }
        ProfileConditionProperty::VideoProfile | ProfileConditionProperty::Profile => {
            optional_condition_value(
                stream
                    .profile
                    .as_deref(),
            )
        }
        ProfileConditionProperty::Height => optional_condition_value(stream.height),
        ProfileConditionProperty::Width => optional_condition_value(stream.width),
        ProfileConditionProperty::VideoFramerate
        | ProfileConditionProperty::Framerate => {
            optional_condition_value(stream.real_frame_rate)
        }
        ProfileConditionProperty::VideoRotation => {
            optional_condition_value(stream.rotation)
        }
        ProfileConditionProperty::VideoBitrate
        | ProfileConditionProperty::Bitrate
        | ProfileConditionProperty::AudioBitrate => {
            optional_condition_value(stream.bit_rate)
        }
        ProfileConditionProperty::AudioChannels => {
            optional_condition_value(stream.channels)
        }
        ProfileConditionProperty::AudioProfile => optional_condition_value(
            stream
                .profile
                .as_deref(),
        ),
        ProfileConditionProperty::AudioSampleRate => {
            optional_condition_value(stream.sample_rate)
        }
        ProfileConditionProperty::PacketLength => {
            optional_condition_value(stream.packet_length)
        }
        ProfileConditionProperty::IsSecondaryAudio => {
            optional_condition_value(is_secondary_audio(media_source, stream))
        }
        ProfileConditionProperty::Has64BitOffsets
        | ProfileConditionProperty::VideoTimestamp
        | ProfileConditionProperty::Other(_) => ConditionValue::Unsupported,
    }
}

fn failed_condition_reason(
    property: &ProfileConditionProperty,
    stream: &MediaStream,
    detail: String,
) -> Option<TranscodeReason> {
    match property {
        ProfileConditionProperty::VideoRangeType => {
            Some(TranscodeReason::VideoRangeTypeNotSupported(detail))
        }
        ProfileConditionProperty::VideoCodecTag => {
            Some(TranscodeReason::VideoCodecTagNotSupported(detail))
        }
        ProfileConditionProperty::VideoProfile | ProfileConditionProperty::Profile => {
            Some(TranscodeReason::VideoProfileNotSupported(detail))
        }
        ProfileConditionProperty::VideoBitDepth
        | ProfileConditionProperty::BitDepth => {
            Some(TranscodeReason::VideoBitDepthNotSupported(detail))
        }
        ProfileConditionProperty::VideoLevel | ProfileConditionProperty::Level => {
            Some(TranscodeReason::VideoLevelNotSupported(detail))
        }
        ProfileConditionProperty::Width | ProfileConditionProperty::Height => {
            Some(TranscodeReason::VideoResolutionNotSupported(detail))
        }
        ProfileConditionProperty::VideoFramerate
        | ProfileConditionProperty::Framerate => {
            Some(TranscodeReason::VideoFramerateNotSupported(detail))
        }
        ProfileConditionProperty::VideoRotation => {
            Some(TranscodeReason::VideoRotationNotSupported(detail))
        }
        ProfileConditionProperty::VideoBitrate => {
            Some(TranscodeReason::VideoBitrateNotSupported(detail))
        }
        ProfileConditionProperty::RefFrames => {
            Some(TranscodeReason::RefFramesNotSupported(detail))
        }
        ProfileConditionProperty::IsAnamorphic => {
            Some(TranscodeReason::AnamorphicVideoNotSupported(detail))
        }
        ProfileConditionProperty::IsInterlaced => {
            Some(TranscodeReason::InterlacedVideoNotSupported(detail))
        }
        ProfileConditionProperty::AudioChannels => {
            Some(TranscodeReason::AudioChannelsNotSupported(detail))
        }
        ProfileConditionProperty::AudioProfile => {
            Some(TranscodeReason::AudioProfileNotSupported(detail))
        }
        ProfileConditionProperty::AudioSampleRate => {
            Some(TranscodeReason::AudioSampleRateNotSupported(detail))
        }
        ProfileConditionProperty::AudioBitDepth => {
            Some(TranscodeReason::AudioBitDepthNotSupported(detail))
        }
        ProfileConditionProperty::AudioBitrate => {
            Some(TranscodeReason::AudioBitrateNotSupported(detail))
        }
        ProfileConditionProperty::IsSecondaryAudio => {
            Some(TranscodeReason::SecondaryAudioNotSupported(detail))
        }
        ProfileConditionProperty::NumStreams => {
            Some(TranscodeReason::StreamCountExceedsLimit(detail))
        }
        ProfileConditionProperty::Bitrate => {
            if matches!(stream.type_, MediaStreamType::Audio) {
                Some(TranscodeReason::AudioBitrateNotSupported(detail))
            } else {
                Some(TranscodeReason::VideoBitrateNotSupported(detail))
            }
        }
        ProfileConditionProperty::Has64BitOffsets
        | ProfileConditionProperty::PacketLength
        | ProfileConditionProperty::VideoTimestamp
        | ProfileConditionProperty::IsAvc
        | ProfileConditionProperty::NumAudioStreams
        | ProfileConditionProperty::NumVideoStreams => None,
        ProfileConditionProperty::Other(_) => None,
    }
}

fn selected_audio_stream(source: &MediaSourceInfo) -> Option<&MediaStream> {
    source
        .default_audio_stream_index
        .and_then(|index| {
            source
                .media_streams
                .iter()
                .find(|stream| {
                    stream.index == index
                        && matches!(stream.type_, MediaStreamType::Audio)
                })
        })
        .or_else(|| source.audio_stream())
}

fn is_secondary_audio(source: &MediaSourceInfo, stream: &MediaStream) -> Option<bool> {
    if stream.is_external {
        return Some(false);
    }
    source
        .media_streams
        .iter()
        .find(|candidate| {
            matches!(candidate.type_, MediaStreamType::Audio) && !candidate.is_external
        })
        .map(|primary| primary.index != stream.index)
}

pub trait ProfileConditionExt {
    fn is_satisfied_opt(&self, actual: Option<&str>) -> bool;
}

impl ProfileConditionExt for ProfileCondition {
    fn is_satisfied_opt(&self, actual: Option<&str>) -> bool {
        let cond = match self
            .condition
            .as_ref()
        {
            Some(c) => c,
            None => return true,
        };
        let actual = match actual {
            Some(v) if !v.is_empty() => v,
            _ => {
                return !self
                    .is_required
                    .unwrap_or(false);
            }
        };
        let expected = self
            .value
            .as_deref()
            .unwrap_or("");

        match cond {
            ProfileConditionType::Equals => actual.eq_ignore_ascii_case(expected),
            ProfileConditionType::NotEquals => !actual.eq_ignore_ascii_case(expected),
            ProfileConditionType::EqualsAny => expected
                .split('|')
                .any(|v| actual.eq_ignore_ascii_case(v.trim())),
            ProfileConditionType::LessThanEqual => {
                if let (Ok(a), Ok(e)) = (actual.parse::<f64>(), expected.parse::<f64>())
                {
                    a <= e
                } else {
                    false
                }
            }
            ProfileConditionType::GreaterThanEqual => {
                if let (Ok(a), Ok(e)) = (actual.parse::<f64>(), expected.parse::<f64>())
                {
                    a >= e
                } else {
                    false
                }
            }
            _ => true,
        }
    }
}

/// Individual quality/compatibility signals for one `MediaSourceInfo`, from
/// which a `SortMediaSourcesMode`-specific sort key is built via `.sort_key()`.
/// Every field is "higher is better".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaSourceRank {
    four_k_fit: FourKFit,
    cached: bool,
    /// A stream with no service behind it (`StreamInfo::is_direct`). Only
    /// `AddonOrder` counts it as ready to play alongside a cache hit.
    direct: bool,
    bitrate_plausibility_tier: u8,
    transcode_cost_tier: u8,
    resolution_tier: u8,
    hdr_class: u8,
    hdr_tier: u8,
    bit_depth: i64,
    quality_source_tier: u8,
    audio_tier: u8,
    audio_channels: i64,
    bitrate: i64,
}

/// Compared lexicographically. Best/Compatibility/AddonOrder put resolution
/// fit ahead of cache availability and playback cost. Quality ignores
/// resolution fit. AddonOrder fills only the first four fields.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct MediaSourceSortKey {
    resolution_fit: u8,
    /// A confirmed cache hit; under AddonOrder also a direct stream.
    ready: bool,
    plausibility_before_cost: u8,
    cost: u8,
    plausibility_after_cost: u8,
    resolution: u8,
    /// Ties on resolution go to the source the screen can show as is.
    native: bool,
    hdr_class: u8,
    release_quality: u8,
    bitrate: i64,
    bit_depth: i64,
    audio_tier: u8,
    audio_channels: i64,
    hdr_variant: u8,
}

/// All inputs used to rank sources for this request. `max_bitrate` is the
/// same effective cap (request `MaxStreamingBitrate` combined with the
/// device profile's own) the real transcode decision uses — a source that
/// cap forces into a re-encode needs to rank the same as any other
/// transcode-needing source, or the sort order disagrees with what playback
/// is actually about to do.
#[derive(Debug, Clone, Copy)]
pub struct SourceRankingContext<'a> {
    pub mode: SortMediaSourcesMode,
    pub device_profile: Option<&'a DeviceProfile>,
    pub is_4k_capable: bool,
    pub subtitle_mode: EmbeddedSubtitleHandling,
    pub explicit_subtitle_index: Option<i64>,
    pub max_bitrate: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct SourceAssessment {
    pub reasons: TranscodeReasons,
    rank: MediaSourceRank,
}

impl SourceAssessment {
    /// Legacy eight-element ranking tuple retained for callers using the
    /// public API. Internal source ordering uses `sort_key` instead.
    pub fn key(
        &self,
        mode: SortMediaSourcesMode,
    ) -> (u8, u8, u8, i64, u8, u8, i64, i64) {
        self.rank
            .key(mode)
    }

    pub fn sort_key(&self, mode: SortMediaSourcesMode) -> MediaSourceSortKey {
        self.rank
            .sort_key(mode)
    }

    pub fn playback_label(&self) -> &'static str {
        playback_decision_label(&self.reasons)
    }
}

impl SourceRankingContext<'_> {
    /// `allow_subtitle_extraction`: whether on-demand subtitle extraction is
    /// feasible for this source (only ever true for a local one). It decides
    /// whether an unsupported embedded image subtitle counts as a burn-in
    /// transcode — it doesn't, if extraction will be used instead.
    pub fn assess(
        &self,
        source: &MediaSourceInfo,
        allow_subtitle_extraction: bool,
    ) -> SourceAssessment {
        let reasons = compute_transcode_reasons(
            source,
            self.device_profile,
            self.subtitle_mode,
            self.explicit_subtitle_index,
            self.max_bitrate,
            allow_subtitle_extraction,
        );
        let mut rank = source.capability_rank(self.device_profile, &reasons);
        rank.four_k_fit = four_k_fit(source, self.device_profile, self.is_4k_capable);
        SourceAssessment { reasons, rank }
    }

    pub fn sort_key(
        &self,
        source: &MediaSourceInfo,
        allow_subtitle_extraction: bool,
    ) -> MediaSourceSortKey {
        self.assess(source, allow_subtitle_extraction)
            .sort_key(self.mode)
    }
}

impl MediaSourceRank {
    /// Legacy public tuple key, preserving its shape and ordering semantics.
    /// It projects the current sort key into the old eight-field shape, so
    /// cache status and bitrate plausibility cannot be represented here.
    /// New source sorting uses `sort_key` instead.
    pub fn key(
        &self,
        mode: SortMediaSourcesMode,
    ) -> (u8, u8, u8, i64, u8, u8, i64, i64) {
        let key = self.sort_key(mode);
        (
            key.cost,
            key.resolution,
            key.hdr_variant,
            key.bit_depth,
            key.release_quality,
            key.audio_tier,
            key.audio_channels,
            key.bitrate,
        )
    }

    /// Sort key for `mode` — a *greater* value is a *better* match. Compared
    /// lexicographically, most significant tier first.
    ///
    /// Best/Compatibility/AddonOrder favor a suitable resolution first. A
    /// confirmed upstream cache hit wins among sources with the same fit
    /// tier. Then `Compatibility` puts
    /// `transcode_cost_tier` first: a version that direct
    /// plays (or only needs a cheap remux) always outranks one that needs a
    /// real re-encode, no matter how much better it looks on paper. `Best`
    /// and `Quality` first demote only severely under-bitrated video sources.
    /// `Quality` drops cost from the key entirely — best quality wins even if
    /// it means transcoding. `AddonOrder` stops after resolution fit,
    /// readiness, bitrate plausibility and `Best`'s cost, and counts a direct
    /// stream as ready like a cache hit; every other tie is left to the
    /// stable sort, so the addons' order decides. `Disabled` has no key;
    /// callers must not sort.
    /// All HDR formats share a primary tier; release quality and bitrate
    /// outrank HDR subtype, which is only a late tie-breaker.
    ///
    /// There's no separate subtitle field: whether the resolved default
    /// subtitle needs burning in is already reflected in
    /// `transcode_cost_tier` via `TranscodeReason::SubtitleCodecNotSupported`
    /// (inserted in `api/playback.rs`, scoped to the one subtitle stream that
    /// will actually be used and to `EmbeddedSubtitleHandling::Burn` mode) —
    /// re-deriving it here from every embedded subtitle stream would ignore
    /// which one is actually selected and double-count the same fact.
    pub fn sort_key(&self, mode: SortMediaSourcesMode) -> MediaSourceSortKey {
        let cost = match mode {
            SortMediaSourcesMode::Compatibility => self.transcode_cost_tier,
            // Collapse Direct Play (4) and Direct Stream (3) into one tier —
            // both are low-overhead, so quality (the rest of the tuple)
            // picks the winner between them. Audio (2) and video (1)
            // re-encodes stay distinct and still rank below both.
            SortMediaSourcesMode::Best | SortMediaSourcesMode::AddonOrder => {
                match self.transcode_cost_tier {
                    4 | 3 => 2,
                    2 => 1,
                    _ => 0,
                }
            }
            // Every source ties on this field, so the rest of the tuple
            // (pure quality) decides the order.
            SortMediaSourcesMode::Quality => 0,
            SortMediaSourcesMode::Disabled => {
                debug_assert!(
                    false,
                    "capability_rank().key() called with mode Disabled"
                );
                0
            }
        };
        let (plausibility_before_cost, plausibility_after_cost) = match mode {
            SortMediaSourcesMode::Compatibility => (1, self.bitrate_plausibility_tier),
            _ => (self.bitrate_plausibility_tier, 0),
        };
        // A screen below 4K scales a 4K source down itself, so it is worth
        // what a 1080p source is — not less than SD, but no more than 1080p.
        // Quality mode ranks the pure source quality and ignores the screen.
        let downscaled = self.four_k_fit == FourKFit::Downscaled
            && matches!(
                mode,
                SortMediaSourcesMode::Best | SortMediaSourcesMode::Compatibility
            );
        let resolution_fit = match mode {
            SortMediaSourcesMode::Best
            | SortMediaSourcesMode::Compatibility
            | SortMediaSourcesMode::AddonOrder => {
                u8::from(self.four_k_fit != FourKFit::Unsupported)
            }
            _ => 0,
        };
        if mode == SortMediaSourcesMode::AddonOrder {
            return MediaSourceSortKey {
                resolution_fit,
                ready: self.cached || self.direct,
                plausibility_before_cost,
                cost,
                ..Default::default()
            };
        }
        MediaSourceSortKey {
            resolution_fit,
            ready: self.cached,
            plausibility_before_cost,
            cost,
            plausibility_after_cost,
            resolution: if downscaled {
                self.resolution_tier
                    .min(RESOLUTION_TIER_1080P)
            } else {
                self.resolution_tier
            },
            native: !downscaled,
            hdr_class: self.hdr_class,
            release_quality: self.quality_source_tier,
            bitrate: self.bitrate,
            bit_depth: self.bit_depth,
            audio_tier: self.audio_tier,
            audio_channels: self.audio_channels,
            hdr_variant: self.hdr_tier,
        }
    }
}

/// How expensive the transcode implied by `reasons` is — higher is cheaper.
/// Grouped by which part of the pipeline actually has to do work: a
/// container/tag/subtitle mismatch is a remux (near-free, video and audio both
/// copied); an audio-codec mismatch means re-encoding just the audio track
/// (video still copied); anything touching the video codec/profile/HDR
/// range/bit depth forces a full video re-encode — by far the most expensive
/// and quality-lossy case, and the one "Compatibility" mode exists to avoid.
fn transcode_cost_tier(reasons: &TranscodeReasons) -> u8 {
    if reasons.is_empty() {
        return 4;
    }
    // SubtitleCodecNotSupported is only ever inserted when the resolved
    // default subtitle must be burned in (see api/playback.rs) — burning
    // text into frames means re-encoding the video, same cost as an
    // incompatible video codec/profile/range/bit depth. ContainerBitrateExceedsLimit
    // belongs here too: `build_video_transcode` (playback/decision.rs) treats it
    // as needing a video re-encode (drops to H.264), not a plain remux.
    let needs_video_reencode = reasons
        .0
        .iter()
        .any(TranscodeReason::is_video)
        || reasons
            .0
            .iter()
            .any(|reason| {
                matches!(
                    reason,
                    TranscodeReason::SubtitleCodecNotSupported(_)
                        | TranscodeReason::ContainerBitrateExceedsLimit
                )
            });
    if needs_video_reencode {
        return 1;
    }
    let needs_audio_reencode = reasons
        .0
        .iter()
        .any(TranscodeReason::is_audio);
    if needs_audio_reencode {
        return 2;
    }
    // Only cheap reasons left: ContainerNotSupported, VideoCodecTagNotSupported —
    // a remux, not a re-encode (video and audio both copied).
    3
}

/// Whether the subtitle stream that will actually be used needs to be burned
/// into the video for `device_profile` — shared by `PlaybackInfo` (the real
/// transcode decision) and item-details ranking, so both agree on the same
/// fact instead of one of them silently ignoring subtitles.
///
/// Only ever fires in `EmbeddedSubtitleHandling::Burn`: `Extract` converts
/// the subtitle instead (OCR/sidecar) and `Strip` drops it, so neither ever
/// forces a transcode. `explicit_subtitle_index` (a client's requested
/// `SubtitleStreamIndex`, if any) takes priority over
/// `source.default_subtitle_stream_index` — call `resolve_default_streams`
/// first so that fallback reflects the real selection, not container order.
pub fn subtitle_burn_reason(
    source: &MediaSourceInfo,
    device_profile: Option<&DeviceProfile>,
    subtitle_mode: EmbeddedSubtitleHandling,
    explicit_subtitle_index: Option<i64>,
    allow_extraction: bool,
) -> Option<TranscodeReason> {
    if subtitle_mode != EmbeddedSubtitleHandling::Burn {
        return None;
    }
    let idx = explicit_subtitle_index.or(source.default_subtitle_stream_index)?;
    let stream = source
        .media_streams
        .iter()
        .find(|s| s.index == idx && matches!(s.type_, MediaStreamType::Subtitle))?;
    if stream.is_external || stream.is_text_subtitle_stream() {
        return None;
    }
    let codec = stream
        .codec
        .as_deref()?;
    // Deliverable (Embed, or External when extraction is feasible) means no
    // burn-in transcode is actually needed — apply_subtitle_delivery prefers
    // extraction over burning in even in Burn mode, so a burn-in reason here
    // would be wrong whenever extraction is what will really happen.
    let parsed = SubtitleCodec::from_codec_name(codec);
    if subtitle_codec_deliverable(&parsed, device_profile, allow_extraction) {
        None
    } else {
        Some(TranscodeReason::SubtitleCodecNotSupported(
            codec.to_string(),
        ))
    }
}

/// The full set of device-profile-driven transcode reasons for `source`:
/// container/codec incompatibility (`check_direct_play`), the bitrate cap,
/// and (in Burn mode) the resolved subtitle needing to be burned in. This is
/// the single source of truth both `PlaybackInfo` and item-details ranking
/// build from, so neither one silently ignores a reason the other applies —
/// call `resolve_default_streams` on `source` first so the subtitle check
/// judges the real selection, not container order.
///
/// Deliberately does *not* include transport-specific cases like "RTSP can
/// never direct play" — those depend on the raw stream descriptor, not
/// anything `MediaSourceInfo` carries, and only matter to the real playback
/// decision, not to ranking.
pub fn compute_transcode_reasons(
    source: &MediaSourceInfo,
    device_profile: Option<&DeviceProfile>,
    subtitle_mode: EmbeddedSubtitleHandling,
    explicit_subtitle_index: Option<i64>,
    max_bitrate: Option<i64>,
    allow_subtitle_extraction: bool,
) -> TranscodeReasons {
    let mut reasons = device_profile
        .map(|profile| profile.check_direct_play(source))
        .unwrap_or_default();
    // Only flag bitrate exceeded when the source bitrate is known and
    // actually exceeds the cap. An unknown bitrate is treated as within
    // limits so that clients with a high/unlimited cap aren't forced into
    // transcoding unnecessarily.
    let bitrate_exceeded = max_bitrate.is_some_and(|max| {
        source
            .bitrate
            .is_some_and(|b| b > max)
    });
    if bitrate_exceeded {
        reasons.insert(TranscodeReason::ContainerBitrateExceedsLimit);
    }
    if let Some(reason) = subtitle_burn_reason(
        source,
        device_profile,
        subtitle_mode,
        explicit_subtitle_index,
        allow_subtitle_extraction,
    ) {
        reasons.insert(reason);
    }
    reasons
}

/// The three-way playback decision as Jellyfin names it, derived from the
/// same cost tiering used for ranking: tier 4 (no reasons) is Direct Play,
/// tiers 3 and 2 (the video is copied, with only the container or the audio
/// changed) are Direct Stream, and only a video re-encode is Transcode.
pub fn playback_decision_label(reasons: &TranscodeReasons) -> &'static str {
    match transcode_cost_tier(reasons) {
        4 => "Direct Play",
        2 | 3 => "Direct Stream",
        _ => "Transcode",
    }
}

/// Appends "<bitrate> Mbps (Direct Play|Direct Stream|Transcode)" to a video
/// stream's `DisplayTitle` — the bitrate first, decision label last.
/// `source_bitrate` is the MediaSource's overall bitrate, used when the video
/// stream itself doesn't report its own (common: many releases only carry an
/// overall container bitrate, dominated by video, not a per-stream one).
pub fn annotate_video_display_title(
    video: &mut MediaStream,
    source_bitrate: Option<i64>,
    reasons: &TranscodeReasons,
) {
    let label = playback_decision_label(reasons);
    let bitrate_str = video
        .bit_rate
        .or(source_bitrate)
        .filter(|b| *b > 0)
        .map(|b| format!("{:.1} Mbps ", b as f64 / 1_000_000.0))
        .unwrap_or_default();
    let title = video
        .display_title
        .get_or_insert_with(String::new);
    *title = format!("{title} {bitrate_str}({label})");
}

/// Explicit width/height ceilings for this source's codec take precedence
/// over the device-wide observation. An absent ceiling or a VideoLevel alone
/// says nothing about the device's usable display resolution.
fn explicit_4k_resolution_support(
    profile: &DeviceProfile,
    source: &MediaSourceInfo,
    video: &MediaStream,
) -> Option<bool> {
    let (width, height) = (video.width, video.height);
    let mut width_cap = None::<i64>;
    let mut height_cap = None::<i64>;
    for codec_profile in &profile.codec_profiles {
        if !matches!(codec_profile.type_, None | Some(CodecProfileType::Video))
            || !codec_profile.applies_to_media(
                source,
                video,
                video
                    .codec
                    .as_deref()
                    .unwrap_or(""),
            )
        {
            continue;
        }
        for condition in &codec_profile.conditions {
            if condition.condition != Some(ProfileConditionType::LessThanEqual) {
                continue;
            }
            let Some(cap) = condition
                .value
                .as_deref()
                .and_then(|value| {
                    value
                        .parse::<i64>()
                        .ok()
                })
                .filter(|value| *value > 0)
            else {
                continue;
            };
            let limit = match condition
                .property
                .as_ref()
            {
                Some(ProfileConditionProperty::Width) => &mut width_cap,
                Some(ProfileConditionProperty::Height) => &mut height_cap,
                _ => continue,
            };
            *limit = Some(limit.map_or(cap, |previous| previous.min(cap)));
        }
    }
    if width.is_some_and(|width| width_cap.is_some_and(|cap| width > cap))
        || height.is_some_and(|height| height_cap.is_some_and(|cap| height > cap))
    {
        Some(false)
    } else if width.is_some()
        && height.is_some()
        && width_cap.is_some()
        && height_cap.is_some()
    {
        Some(true)
    } else {
        None
    }
}

/// `resolution_tier` of a 1080p source.
const RESOLUTION_TIER_1080P: u8 = 3;

/// How a 4K source relates to what the device can show.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FourKFit {
    /// Not a 4K source (or no video stream).
    NotFourK,
    /// The device is known to handle 4K.
    Native,
    /// Nothing rules 4K out, so the device decodes it and scales it down to
    /// its screen. Direct play still works; codec and bitrate limits are
    /// handled by the transcode reasons and the bitrate ceiling.
    Downscaled,
    /// The profile's own width/height ceiling is below this source.
    Unsupported,
}

fn four_k_fit(
    source: &MediaSourceInfo,
    profile: Option<&DeviceProfile>,
    is_4k_capable: bool,
) -> FourKFit {
    let Some(video) = primary_video_stream(source) else {
        return FourKFit::NotFourK;
    };
    let long_side = video
        .width
        .unwrap_or(0)
        .max(
            video
                .height
                .unwrap_or(0),
        );
    if long_side < 3200 {
        return FourKFit::NotFourK;
    }
    match profile
        .and_then(|profile| explicit_4k_resolution_support(profile, source, video))
    {
        Some(false) => FourKFit::Unsupported,
        Some(true) => FourKFit::Native,
        None if is_4k_capable => FourKFit::Native,
        None => FourKFit::Downscaled,
    }
}

fn primary_video_stream(source: &MediaSourceInfo) -> Option<&MediaStream> {
    source
        .media_streams
        .iter()
        .find(|s| matches!(s.type_, MediaStreamType::Video))
}

fn hdr_tier(stream: Option<&MediaStream>) -> u8 {
    match stream.and_then(|s| {
        s.video_range_type
            .as_ref()
    }) {
        Some(VideoRangeType::Dovi)
        | Some(VideoRangeType::DoviWithHdr10)
        | Some(VideoRangeType::DoviWithEl)
        | Some(VideoRangeType::DoviWithHdr10Plus)
        | Some(VideoRangeType::DoviWithElHdr10Plus) => 5,
        Some(VideoRangeType::Hdr10Plus) => 4,
        Some(VideoRangeType::Hdr10) => 3,
        Some(VideoRangeType::Hlg) | Some(VideoRangeType::DoviWithHlg) => 2,
        Some(VideoRangeType::Sdr)
        | Some(VideoRangeType::DoviWithSdr)
        | Some(VideoRangeType::Other) => 1,
        None => 0,
    }
}

fn audio_codec_tier(stream: Option<&MediaStream>) -> u8 {
    let Some(codec) = stream.and_then(|s| {
        s.codec
            .as_deref()
    }) else {
        return 0;
    };
    match codec.parse::<AudioCodec>() {
        Ok(AudioCodec::TrueHd) | Ok(AudioCodec::Dts) => 3,
        Ok(AudioCodec::Eac3) => 2,
        Ok(AudioCodec::Ac3) => 1,
        _ => 0,
    }
}

/// Rank a `MediaSourceInfo` against a device's capabilities — call as
/// `source.capability_rank(profile, reasons)` and sort with
/// `sort_by_key(|s| Reverse(s.capability_rank(profile, reasons).sort_key(mode)))`,
/// higher is better.
///
/// `reasons` is taken as a parameter rather than read from
/// `self.transcoding_reasons` on purpose: the profile used for *ranking* can
/// differ from the one used for the actual transcode decision (a request
/// missing a live DeviceProfile falls back to a persisted one for sorting
/// only, to avoid a stale profile causing a wrong transcode action) — pass
/// `compute_transcode_reasons(source, profile, ...)` built against whichever
/// profile you're ranking with.
pub trait MediaSourceCapabilityExt {
    fn capability_rank(
        &self,
        profile: Option<&DeviceProfile>,
        reasons: &TranscodeReasons,
    ) -> MediaSourceRank;
}

/// Release-source weight (remux > BluRay > WEB-DL > WEBRip > ...), parsed from
/// the original release filename the same way pre-probe candidate ordering
/// does. `MediaSourceInfo` has no filename field of its own, but
/// `conversions.rs` always stamps the original `StreamInfo` (as JSON) into
/// `remux.provider_info`, so that's recovered here instead of threading a
/// second parameter through every call site.
fn source_stream_info(source: &MediaSourceInfo) -> Option<crate::stream::StreamInfo> {
    source
        .remux
        .as_ref()
        .and_then(|r| {
            r.provider_info
                .as_ref()
        })
        .and_then(|v| serde_json::from_value(v.clone()).ok())
}

/// Below this a stream tagged HDR is squeezed too hard for the tag to be worth
/// anything: the typical SDR 1080p release already has more (about 8 Mbps), and
/// a 4 Mbps "HDR10" downscale of a 4K master looks worse than it. Such a stream
/// gets no head start on `hdr_class`; it still plays and still ranks by the
/// rest. 10 Mbps leaves out about a third of HDR 1080p and one in twelve HDR 4K
/// releases in a real library. An unknown bitrate stays neutral.
const MIN_HDR_BITRATE: i64 = 10_000_000;

fn hdr_is_fed(bitrate: Option<i64>) -> bool {
    bitrate
        .filter(|bps| *bps > 0)
        .is_none_or(|bps| bps >= MIN_HDR_BITRATE)
}

/// Only demote extreme bitrate/resolution mismatches. One bit per four pixels
/// per second corresponds to about 0.5 Mbps at 1080p or 2 Mbps at 4K; this
/// is a plausibility check, not an estimate of visual quality. Below 100 Kbps
/// is suspect even without dimensions; otherwise missing facts stay neutral.
fn bitrate_plausibility_tier(
    source: &MediaSourceInfo,
    video: Option<&MediaStream>,
) -> u8 {
    let Some(bitrate) = source
        .bitrate
        .filter(|bps| *bps > 0)
    else {
        return 1;
    };
    if bitrate < 100_000 {
        return 0;
    }
    let Some((width, height)) = video.and_then(|stream| {
        Some((
            stream
                .width
                .filter(|v| *v > 0)?,
            stream
                .height
                .filter(|v| *v > 0)?,
        ))
    }) else {
        return 1;
    };
    u8::from((bitrate as i128) * 4 >= (width as i128) * (height as i128))
}

impl MediaSourceCapabilityExt for MediaSourceInfo {
    /// A missing profile disables capability-specific checks but still leaves
    /// the intrinsic quality fields available as deterministic tie-breakers.
    fn capability_rank(
        &self,
        profile: Option<&DeviceProfile>,
        reasons: &TranscodeReasons,
    ) -> MediaSourceRank {
        let video = primary_video_stream(self);
        let audio = selected_audio_stream(self);
        let stream_info = source_stream_info(self);

        let (width, height) = video
            .map(|stream| {
                (
                    stream
                        .width
                        .unwrap_or(0),
                    stream
                        .height
                        .unwrap_or(0),
                )
            })
            .unwrap_or_default();
        // Release dimensions are often cropped (e.g. 3836x2072 or
        // 1920x800). Bucket by the longer side instead of exact display
        // dimensions so these remain 4K and 1080p respectively.
        let long_side = width.max(height);
        let raw_resolution_tier = if long_side >= 3200 {
            5 // 4K
        } else if long_side >= 2300 {
            4 // 1440p
        } else if long_side >= 1600 {
            RESOLUTION_TIER_1080P
        } else if long_side >= 1100 {
            2
        } else if long_side > 0 {
            1
        } else {
            0
        };
        // An absent video-range tag is not evidence of quality below SDR.
        // Treat it as the SDR baseline for ordering, without claiming the
        // source was actually probed as SDR.
        let known_bit_depth = video.and_then(|s| {
            s.bit_depth
                .or_else(|| {
                    s.pixel_format
                        .as_deref()
                        .and_then(crate::playback::probe::bit_depth_from_pix_fmt)
                })
        });
        // HDR10, HLG and Dolby Vision are 10-bit or deeper. An 8-bit stream
        // tagged with one (bad remote probe data) is SDR, or it outranks
        // every genuine SDR source on `hdr_class`.
        let hdr_tier = match known_bit_depth {
            Some(depth) if depth < 10 => 1,
            _ => hdr_tier(video).max(1),
        };

        MediaSourceRank {
            four_k_fit: four_k_fit(self, profile, false),
            cached: stream_info
                .as_ref()
                .and_then(|info| info.service_cached)
                == Some(true),
            direct: stream_info
                .as_ref()
                .is_some_and(crate::stream::StreamInfo::is_direct),
            bitrate_plausibility_tier: bitrate_plausibility_tier(self, video),
            transcode_cost_tier: transcode_cost_tier(reasons),
            resolution_tier: raw_resolution_tier,
            // HDR vs SDR matters; Dolby Vision vs HDR10 only breaks otherwise
            // equal ranks after release quality, bitrate, bit depth and audio.
            hdr_class: if hdr_tier > 1 && hdr_is_fed(self.bitrate) {
                2
            } else {
                1
            },
            hdr_tier,
            // A missing BitDepth is common for remote (RemuxDB-sourced)
            // probe data that never explicitly set it — fall back to
            // deriving it from PixelFormat (e.g. "yuv420p10le" -> 10), the
            // same way a local ffprobe conversion already does. Only when
            // neither is present do we assume 8-bit, the near-universal
            // baseline — that "unknown" default must never outrank a
            // genuinely-known higher bit depth, but also must not make an
            // unknown stream look worse than an ordinary 8-bit one.
            bit_depth: known_bit_depth.unwrap_or(8),
            quality_source_tier: crate::db::detect_source_quality_weight(
                stream_info.as_ref(),
            ),
            audio_tier: audio_codec_tier(audio),
            audio_channels: audio
                .and_then(|s| s.channels)
                .unwrap_or(0),
            bitrate: self
                .bitrate
                .unwrap_or(0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CodecProfileExt, DeviceProfileExt, FourKFit, MediaSourceCapabilityExt,
        MediaSourceRank, MediaSourceSortKey, SourceAssessment, SourceRankingContext,
        SubtitleCodec, explicit_4k_resolution_support, failed_condition_reason,
        four_k_fit, keeps_embedded_subtitle, subtitle_burn_reason,
        subtitle_codec_deliverable, transcode_cost_tier,
    };
    use remux_sdks::remux::{
        DeviceProfile, DirectPlayProfile, MediaSourceInfo, MediaStream,
        MediaStreamType, SubtitleDeliveryMethod, SubtitleProfile, TranscodeReason,
    };

    #[test]
    fn subtitle_delivery_method_accepts_pgs_aliases() {
        let profile = DeviceProfile {
            subtitle_profiles: vec![SubtitleProfile {
                format: Some("pgs".to_string()),
                method: Some(SubtitleDeliveryMethod::External),
            }],
            ..Default::default()
        };

        assert_eq!(
            profile.subtitle_delivery_method("hdmv_pgs_subtitle"),
            Some(SubtitleDeliveryMethod::External)
        );
    }

    /// A codec profile without dimensions neither proves nor rules out 4K.
    #[test]
    fn codec_profile_without_resolution_ceiling_is_downscaled() {
        let profile = DeviceProfile {
            codec_profiles: vec![CodecProfile {
                type_: Some(CodecProfileType::Video),
                codec: Some(vec!["hevc".to_string()]),
                conditions: vec![ProfileCondition {
                    condition: Some(ProfileConditionType::EqualsAny),
                    property: Some(ProfileConditionProperty::VideoProfile),
                    value: Some("main|main 10".to_string()),
                    is_required: Some(false),
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut video = video_stream(3840, Some(VideoRangeType::Sdr));
        video.height = Some(2160);
        video.codec = Some("hevc".to_string());
        let source = source_with(video, audio_stream("aac", 2), true);
        assert_eq!(
            four_k_fit(&source, Some(&profile), false),
            FourKFit::Downscaled
        );
    }

    #[test]
    fn codec_video_level_is_downscaled() {
        let profile = DeviceProfile {
            codec_profiles: vec![CodecProfile {
                type_: Some(CodecProfileType::Video),
                codec: Some(vec!["hevc".to_string()]),
                conditions: vec![ProfileCondition {
                    condition: Some(ProfileConditionType::LessThanEqual),
                    property: Some(ProfileConditionProperty::VideoLevel),
                    value: Some("153".to_string()),
                    is_required: Some(true),
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut video = video_stream(3840, Some(VideoRangeType::Sdr));
        video.height = Some(2160);
        video.codec = Some("hevc".to_string());
        let source = source_with(video, audio_stream("aac", 2), true);
        assert_eq!(
            four_k_fit(&source, Some(&profile), false),
            FourKFit::Downscaled
        );
    }

    #[test]
    fn explicit_resolution_ceiling_overrides_learned_4k() {
        let profile = DeviceProfile {
            codec_profiles: vec![CodecProfile {
                type_: Some(CodecProfileType::Video),
                codec: Some(vec!["hevc".to_string()]),
                conditions: vec![
                    ProfileCondition {
                        condition: Some(ProfileConditionType::LessThanEqual),
                        property: Some(ProfileConditionProperty::Width),
                        value: Some("1920".to_string()),
                        is_required: Some(true),
                    },
                    ProfileCondition {
                        condition: Some(ProfileConditionType::LessThanEqual),
                        property: Some(ProfileConditionProperty::Height),
                        value: Some("1080".to_string()),
                        is_required: Some(true),
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut video = video_stream(3840, Some(VideoRangeType::Sdr));
        video.height = Some(2160);
        video.codec = Some("hevc".to_string());
        let source = source_with(video, audio_stream("aac", 2), true);
        assert_eq!(
            four_k_fit(&source, Some(&profile), true),
            FourKFit::Unsupported
        );
    }

    #[test]
    fn explicit_4k_resolution_ceiling_proves_4k_for_matching_codec() {
        let profile = DeviceProfile {
            codec_profiles: vec![CodecProfile {
                type_: Some(CodecProfileType::Video),
                codec: Some(vec!["hevc".to_string()]),
                conditions: vec![
                    ProfileCondition {
                        condition: Some(ProfileConditionType::LessThanEqual),
                        property: Some(ProfileConditionProperty::Width),
                        value: Some("3840".to_string()),
                        is_required: Some(true),
                    },
                    ProfileCondition {
                        condition: Some(ProfileConditionType::LessThanEqual),
                        property: Some(ProfileConditionProperty::Height),
                        value: Some("2160".to_string()),
                        is_required: Some(true),
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut video = video_stream(3840, Some(VideoRangeType::Sdr));
        video.height = Some(2160);
        video.codec = Some("hevc".to_string());
        let source = source_with(video, audio_stream("aac", 2), true);
        assert_eq!(four_k_fit(&source, Some(&profile), false), FourKFit::Native);
        assert_eq!(
            explicit_4k_resolution_support(&profile, &source, &source.media_streams[0]),
            Some(true)
        );
    }

    fn hevc_resolution_ceiling(width: &str, height: &str) -> DeviceProfile {
        let at_most =
            |property: ProfileConditionProperty, value: &str| ProfileCondition {
                condition: Some(ProfileConditionType::LessThanEqual),
                property: Some(property),
                value: Some(value.to_string()),
                is_required: Some(true),
            };
        DeviceProfile {
            codec_profiles: vec![CodecProfile {
                type_: Some(CodecProfileType::Video),
                codec: Some(vec!["hevc".to_string()]),
                conditions: vec![
                    at_most(ProfileConditionProperty::Width, width),
                    at_most(ProfileConditionProperty::Height, height),
                ],
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    /// A device's stored 4K value (unknown, supported, or not) counts only
    /// where the profile states no resolution limit of its own.
    #[test]
    fn stored_4k_value_yields_to_an_explicit_profile() {
        let silent = DeviceProfile::default();
        let hd_ceiling = hevc_resolution_ceiling("1920", "1080");
        let uhd_ceiling = hevc_resolution_ceiling("3840", "2160");
        let mut video = video_stream(3840, Some(VideoRangeType::Sdr));
        video.height = Some(2160);
        video.codec = Some("hevc".to_string());
        let source = source_with(video, audio_stream("aac", 2), true);

        // (stored value, fit when the profile states no ceiling)
        let cases = [
            (None, FourKFit::Downscaled),
            (Some(true), FourKFit::Native),
            (Some(false), FourKFit::Downscaled),
        ];
        for (stored, without_ceiling) in cases {
            // As the callers pass the session device's `is_4k_capable`.
            let is_4k_capable = stored == Some(true);
            assert_eq!(
                four_k_fit(&source, Some(&silent), is_4k_capable),
                without_ceiling,
                "{stored:?}, no ceiling"
            );
            assert_eq!(
                four_k_fit(&source, None, is_4k_capable),
                without_ceiling,
                "{stored:?}, no profile"
            );
            assert_eq!(
                four_k_fit(&source, Some(&hd_ceiling), is_4k_capable),
                FourKFit::Unsupported,
                "{stored:?}, 1080p ceiling"
            );
            assert_eq!(
                four_k_fit(&source, Some(&uhd_ceiling), is_4k_capable),
                FourKFit::Native,
                "{stored:?}, 4K ceiling"
            );
        }
    }

    #[test]
    fn direct_play_does_not_reject_aliased_subtitle_codecs() {
        let profile = DeviceProfile {
            direct_play_profiles: vec![DirectPlayProfile {
                container: Some("mkv".to_string()),
                video_codec: Some("h264".to_string()),
                audio_codec: Some("aac".to_string()),
                type_: Some("Video".to_string()),
            }],
            subtitle_profiles: vec![SubtitleProfile {
                format: Some("pgs".to_string()),
                method: Some(SubtitleDeliveryMethod::Embed),
            }],
            ..Default::default()
        };
        let media_source = MediaSourceInfo {
            container: Some("mkv".to_string()),
            default_subtitle_stream_index: Some(2),
            media_streams: vec![
                MediaStream {
                    codec: Some("h264".to_string()),
                    type_: MediaStreamType::Video,
                    index: 0,
                    ..Default::default()
                },
                MediaStream {
                    codec: Some("aac".to_string()),
                    type_: MediaStreamType::Audio,
                    index: 1,
                    ..Default::default()
                },
                MediaStream {
                    codec: Some("hdmv_pgs_subtitle".to_string()),
                    type_: MediaStreamType::Subtitle,
                    index: 2,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let reasons = profile.check_direct_play(&media_source);
        assert!(
            !reasons.contains(&TranscodeReason::SubtitleCodecNotSupported(
                "hdmv_pgs_subtitle".to_string()
            )),
            "alias-matched subtitle should remain direct-play eligible: {reasons:?}"
        );
    }
}
