use remux_sdks::remux::{AudioCodec, TranscodeReasons, VideoCodec};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32},
    },
    time::Instant,
};
use tokio::sync::{Notify, watch};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq)]
pub enum TranscodeState {
    Starting,
    Running,
    Complete,
    Error(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HlsSegmentFormat {
    MpegTs,
    FragmentedMp4,
}

impl HlsSegmentFormat {
    pub fn extension(self) -> &'static str {
        match self {
            Self::MpegTs => "ts",
            Self::FragmentedMp4 => "m4s",
        }
    }

    pub fn content_type(self) -> &'static str {
        match self {
            Self::MpegTs => "video/mp2t",
            Self::FragmentedMp4 => "video/mp4",
        }
    }
}

/// A validated HLS media segment filename. Keeping the extension with the
/// request prevents fMP4 sessions from silently falling back to MPEG-TS paths
/// when the in-memory transcode session is no longer available.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HlsSegmentFile {
    filename: String,
    stem: String,
    index: u32,
    format: HlsSegmentFormat,
}

impl HlsSegmentFile {
    pub fn parse(filename: &str) -> Option<Self> {
        let (stem, extension) = filename.rsplit_once('.')?;
        let format = match extension {
            "ts" => HlsSegmentFormat::MpegTs,
            "m4s" => HlsSegmentFormat::FragmentedMp4,
            _ => return None,
        };
        let index = stem
            .strip_prefix("segment_")?
            .parse::<u32>()
            .ok()?;
        Some(Self {
            filename: filename.to_string(),
            stem: stem.to_string(),
            index,
            format,
        })
    }

    pub fn filename(&self) -> &str {
        &self.filename
    }

    pub fn stem(&self) -> &str {
        &self.stem
    }

    pub fn index(&self) -> u32 {
        self.index
    }

    pub fn format(&self) -> HlsSegmentFormat {
        self.format
    }

    pub fn path_in(&self, directory: &Path) -> PathBuf {
        directory.join(&self.filename)
    }
}

pub struct TranscodeSession {
    pub audio_sample_rate: Option<u32>,
    pub id: String,
    /// The user whose request created this transcode.
    pub user_id: Uuid,
    pub item_id: Uuid,
    pub media_source_id: Uuid,
    pub output_dir: PathBuf,
    pub input_url: String,
    /// When the current source fails with an upstream error (429, connection
    /// refused, read error in first 60s), try these URLs in order before
    /// giving up. Populated from sibling stream sources at session creation.
    pub fallback_urls: Vec<String>,
    pub state: TranscodeState,
    /// Broadcasts state transitions so waiters can react immediately.
    pub state_tx: Arc<watch::Sender<TranscodeState>>,
    /// Monotonic output-directory change counter. Playlist and fragment
    /// handlers subscribe once and wake as soon as ffmpeg writes data instead
    /// of each request polling the filesystem every 250-500 ms.
    pub output_tx: Arc<watch::Sender<u64>>,
    pub created_at: Instant,
    pub video_codec: crate::playback::codec::CodecTarget,
    pub audio_codec: crate::playback::codec::CodecTarget,
    pub audio_stream_index: Option<i32>,
    /// Channel count the audio is re-encoded to (None when the audio is copied).
    pub audio_channels: Option<u32>,
    /// Stream index of the audio track the session actually maps, which is the
    /// source's default when the client named none.
    pub source_audio_index: Option<i32>,
    /// The client takes HEVC copies in MPEG-TS segments rather than fMP4.
    pub hevc_in_ts: bool,
    /// See `TranscodeParams::input_is_hls`.
    pub input_is_hls: bool,
    pub subtitle_stream_index: Option<i32>,
    pub burn_subtitle: bool,
    pub segment_length: u32,
    pub transcode_reasons: TranscodeReasons,
    /// Kill channel and done notifier for the ffmpeg subprocess.
    pub kill_tx: Option<tokio::sync::oneshot::Sender<()>>,
    pub wait_done: Arc<Notify>,
    /// Set when the session is stopped, so ffmpeg is never (re)spawned
    /// afterwards.
    pub stopped: bool,
    /// Index of the last segment the client has requested (0-based).
    pub last_segment_index: Arc<AtomicU32>,
    /// Start offset of this transcode in seconds (from start_time_ticks).
    pub start_time_secs: u32,
    /// Exact StartTimeTicks the running ffmpeg process was started with
    /// (0 = from the beginning). This is the value the seek acknowledgement
    /// must echo: when a prewarm session is claimed it can differ from the
    /// claiming request's ticks, and truncating to `start_time_secs` would
    /// lose sub-second precision.
    pub requested_start_ticks: i64,
    /// Measured timeline anchor in ticks: the earliest audio/video packet
    /// PTS of the first produced segment, which is where hls.js anchors its
    /// zero-based clock. With `-c:v copy` the video keyframe can land on
    /// either side of the request, and a cluster-skipped audio track can
    /// start seconds later; the minimum of the two tracks is the value
    /// subtitle offsets and the startup skip must use. Probed by the
    /// playback-start endpoint; None until measured (or when measurement is
    /// not needed, e.g. accurate-seeked transcodes).
    pub actual_start_ticks: Option<i64>,
    /// Set when the session was deliberately stopped (client Stop, seek
    /// replacement, ActiveEncodings DELETE). The engine loop checks this
    /// before auto-restarting a failed ffmpeg so a stopped session never
    /// respawns behind the client's back.
    pub stopped: bool,
    /// Playback offset in seconds relative to start_time_secs, updated from progress reports.
    pub playback_offset_secs: Arc<AtomicU32>,
    /// True while this is a speculative Item Details prewarm. The buffer
    /// monitor uses a small ceiling until the real player claims the session.
    pub prewarm: Arc<AtomicBool>,
    /// Total runtime of the media in Jellyfin ticks (100-ns units).
    pub runtime_ticks: i64,
    /// Whether runtime_ticks came from probing the selected media source.
    /// Unprobed runtimes are metadata estimates and must not define a VOD timeline.
    pub runtime_is_probed: bool,
    /// True for live TV — variant playlist is served from the ffmpeg-written EVENT file.
    pub is_live: bool,
    /// Codec name of the source video stream (e.g. "hevc", "h264"), used when
    /// rebuilding `TranscodeParams` on seek-restart.
    pub source_video_codec: Option<String>,
    /// Codec name of the source audio stream (e.g. "eac3", "aac").
    pub source_audio_codec: Option<String>,
    /// HEVC sample-entry tag (`hvc1`/`hev1`) resolved from the client's
    /// DeviceProfile, used when stream-copying HEVC into fMP4.
    pub hevc_copy_tag: Option<String>,
    /// Profile of the source video stream (e.g. "Main 10"), used to generate
    /// the correct HLS CODECS attribute string for HEVC.
    pub source_video_profile: Option<String>,
    /// Level of the source video stream (e.g. 150.0 for level 5.0).
    pub source_video_level: Option<f64>,
    /// HDR type of the source video (SDR/HDR10/HLG/…), used for VIDEO-RANGE in master playlist.
    pub source_video_range_type: Option<remux_sdks::remux::VideoRangeType>,
    /// Source video width in pixels, used for RESOLUTION in master playlist.
    pub source_video_width: Option<i64>,
    /// Source video height in pixels, used for RESOLUTION in master playlist.
    pub source_video_height: Option<i64>,
    /// Source video frame rate (fps), used for FRAME-RATE in master playlist.
    pub source_frame_rate: Option<f32>,
    /// Target output video bitrate in bps (None for direct-copy or unknown).
    pub video_bitrate: Option<u32>,
    /// Hardware acceleration type used for this transcode, e.g. "VAAPI", "QSV".
    pub hardware_acceleration_type: Option<String>,
}

impl TranscodeSession {
    pub fn new(
        play_session_id: String,
        user_id: Uuid,
        item_id: Uuid,
        media_source_id: Uuid,
        input_url: String,
        output_dir: PathBuf,
        video_codec: crate::playback::codec::CodecTarget,
        audio_codec: crate::playback::codec::CodecTarget,
        audio_stream_index: Option<i32>,
        subtitle_stream_index: Option<i32>,
        burn_subtitle: bool,
        segment_length: u32,
        transcode_reasons: TranscodeReasons,
        runtime_ticks: i64,
        runtime_is_probed: bool,
        prewarm: bool,
        is_live: bool,
        source_video_codec: Option<String>,
        source_audio_codec: Option<String>,
        hevc_copy_tag: Option<String>,
        source_video_profile: Option<String>,
        source_video_level: Option<f64>,
        source_video_range_type: Option<remux_sdks::remux::VideoRangeType>,
        source_video_width: Option<i64>,
        source_video_height: Option<i64>,
        source_frame_rate: Option<f32>,
        video_bitrate: Option<u32>,
        hardware_acceleration_type: Option<String>,
    ) -> Arc<tokio::sync::RwLock<Self>> {
        let _ = std::fs::create_dir_all(&output_dir);
        let (state_tx, _) = watch::channel(TranscodeState::Starting);
        let (output_tx, _) = watch::channel(0);
        Arc::new(tokio::sync::RwLock::new(Self {
            audio_sample_rate: None,
            id: play_session_id,
            user_id,
            item_id,
            media_source_id,
            output_dir,
            input_url,
            fallback_urls: vec![],
            state: TranscodeState::Starting,
            state_tx: Arc::new(state_tx),
            output_tx: Arc::new(output_tx),
            created_at: Instant::now(),
            video_codec,
            audio_codec,
            audio_stream_index,
            audio_channels: None,
            source_audio_index: None,
            hevc_in_ts: false,
            input_is_hls: false,
            subtitle_stream_index,
            burn_subtitle,
            segment_length,
            transcode_reasons,
            kill_tx: None,
            wait_done: Arc::new(Notify::new()),
            stopped: false,
            last_segment_index: Arc::new(AtomicU32::new(0)),
            start_time_secs: 0,
            requested_start_ticks: 0,
            actual_start_ticks: None,
            stopped: false,
            playback_offset_secs: Arc::new(AtomicU32::new(0)),
            prewarm: Arc::new(AtomicBool::new(prewarm)),
            runtime_ticks,
            runtime_is_probed,
            is_live,
            source_video_codec,
            source_audio_codec,
            hevc_copy_tag,
            source_video_profile,
            source_video_level,
            source_video_range_type,
            source_video_width,
            source_video_height,
            source_frame_rate,
            video_bitrate,
            hardware_acceleration_type,
        }))
    }

    pub fn master_playlist_path(&self) -> PathBuf {
        self.output_dir
            .join("master.m3u8")
    }

    pub fn variant_playlist_path(&self) -> PathBuf {
        self.output_dir
            .join("main.m3u8")
    }

    pub fn segment_container(&self) -> SegmentContainer {
        SegmentContainer::for_codecs(
            self.video_codec
                .is_copy(),
            self.source_video_codec
                .as_deref(),
            self.hevc_in_ts,
        )
    }

    /// Returns true if this session should use fragmented MP4 (fMP4) segments
    /// rather than MPEG-TS.
    pub fn use_fmp4(&self) -> bool {
        self.segment_container() == SegmentContainer::Fmp4
    }

    pub fn segment_path(&self, segment_id: &str) -> PathBuf {
        let ext = if self.use_fmp4() {
            HlsSegmentFormat::FragmentedMp4.extension()
        } else {
            HlsSegmentFormat::MpegTs.extension()
        };
        self.output_dir
            .join(format!("{}.{}", segment_id, ext))
    }

    /// Path of the fMP4 initialization segment written by ffmpeg.
    pub fn init_segment_path(&self) -> PathBuf {
        self.output_dir
            .join("init.mp4")
    }

    /// Generate a Jellyfin-compatible transcoding URL
    pub fn transcoding_url(&self) -> String {
        format!(
            "/videos/{}/master.m3u8?PlaySessionId={}&VideoCodec={}&AudioCodec=aac&SegmentContainer=ts&SegmentLength={}&MediaSourceId={}",
            self.item_id
                .as_simple(),
            self.id,
            self.video_codec,
            self.segment_length,
            self.media_source_id
                .as_simple(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{HlsSegmentFile, HlsSegmentFormat};

    #[test]
    fn parses_only_supported_hls_media_segments() {
        let ts = HlsSegmentFile::parse("segment_00025.ts").unwrap();
        assert_eq!(ts.index(), 25);
        assert_eq!(ts.stem(), "segment_00025");
        assert_eq!(ts.format(), HlsSegmentFormat::MpegTs);

        let fmp4 = HlsSegmentFile::parse("segment_00025.m4s").unwrap();
        assert_eq!(fmp4.index(), 25);
        assert_eq!(fmp4.format(), HlsSegmentFormat::FragmentedMp4);

        assert!(HlsSegmentFile::parse("init.mp4").is_none());
        assert!(HlsSegmentFile::parse("../segment_00025.m4s").is_none());
        assert!(HlsSegmentFile::parse("segment_bad.m4s").is_none());
        assert!(HlsSegmentFile::parse("segment_00025.mp4").is_none());
    }
}
