//! A call with media: Vermiculatum does the Matrix side, LiveKit's SDK the
//! rest. It publishes a moving test picture and counts the video frames it
//! gets from the others, on its own SFU and on those of members who
//! publish elsewhere.
//!
//! Takes `HOMESERVER`, `USERNAME`, `PASSWORD` and `ROOM_ID` from the
//! environment, and optionally `SECONDS`, how long to stay in the call. With
//! `CAMERA` set to a video device (`/dev/video0`) it publishes that instead
//! of the test picture, and with `MICROPHONE` set to a PulseAudio source or an
//! ALSA device (`hw:1`) it publishes that too; both are read through `ffmpeg`. With
//! `STICKY` set its membership goes out as sticky events, as `m.rtc.member`
//! or, with `STICKY_TYPE=msc4143`, as `org.matrix.msc4143.rtc.member`. With
//! `KEYS` set it encrypts its media in a room that is not encrypted too.

#![recursion_limit = "256"]

use std::collections::HashSet;
use std::env;
use std::error::Error;
use std::process::Stdio;
use std::time::Duration;

use futures_util::StreamExt;
use livekit::e2ee::key_provider::{KeyDerivationAlgorithm, KeyProvider, KeyProviderOptions};
use livekit::e2ee::{E2eeOptions, EncryptionType};
use livekit::id::ParticipantIdentity;
use livekit::options::{TrackPublishOptions, VideoCodec};
use livekit::track::{LocalAudioTrack, LocalTrack, LocalVideoTrack, RemoteTrack, TrackSource};
use livekit::webrtc::audio_frame::AudioFrame;
use livekit::webrtc::audio_source::native::NativeAudioSource;
use livekit::webrtc::audio_source::{AudioSourceOptions, RtcAudioSource};
use livekit::webrtc::audio_stream::native::NativeAudioStream;
use livekit::webrtc::video_frame::{I420Buffer, VideoFrame, VideoRotation};
use livekit::webrtc::video_source::native::NativeVideoSource;
use livekit::webrtc::video_source::{RtcVideoSource, VideoResolution};
use livekit::webrtc::video_stream::native::NativeVideoStream;
use livekit::{Room, RoomEvent, RoomOptions};
use matrix_sdk::Client;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::ruma::RoomId;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use vermiculatum::Slot;
use vermiculatum::call::Event;

const WIDTH: u32 = 640;
const HEIGHT: u32 = 360;
const CAMERA_WIDTH: u32 = 640;
const CAMERA_HEIGHT: u32 = 480;
const SAMPLE_RATE: u32 = 48_000;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let homeserver = env::var("HOMESERVER")?;
    let username = env::var("USERNAME")?;
    let password = env::var("PASSWORD")?;
    let room_id = env::var("ROOM_ID")?;
    let seconds = env::var("SECONDS").map_or(Ok(30), |seconds| seconds.parse())?;

    let client = Client::builder()
        .homeserver_url(homeserver)
        // So that a homeserver's logs tell it apart from other matrix-rust-sdk apps.
        .user_agent(concat!(
            "vermiculatum-livekit-call/",
            env!("CARGO_PKG_VERSION")
        ))
        .build()
        .await?;
    client
        .matrix_auth()
        .login_username(&username, &password)
        .initial_device_display_name("Vermiculatum media example")
        .await?;
    let response = client.sync_once(SyncSettings::default()).await?;
    let matrix_room = client
        .get_room(<&RoomId>::try_from(room_id.as_str())?)
        .ok_or("the user is not in that room")?;
    let sync = tokio::spawn({
        let client = client.clone();
        let settings = SyncSettings::default().token(response.next_batch);
        async move { client.sync(settings).await }
    });

    // The Matrix side: announce ourselves and start exchanging keys.
    let encrypted = matrix_room.latest_encryption_state().await?.is_encrypted();
    let mut config = vermiculatum_matrix_sdk::default_config(&matrix_room).await?;
    // Some clients encrypt their media in every room.
    let encrypted = encrypted || env::var_os("KEYS").is_some();
    if encrypted {
        config.keys.get_or_insert_default();
    }
    // For watching keys being replaced without waiting an hour for it.
    if let (Some(keys), Ok(seconds)) = (&mut config.keys, env::var("ROTATE_SECONDS")) {
        keys.rotation_interval_ms = Some(seconds.parse::<u64>()? * 1000);
    }
    // For seeing which clients need more in a key message than the
    // reference client sends.
    if let (Some(keys), true) = (&mut config.keys, env::var_os("NO_KEY_SESSION").is_some()) {
        keys.with_session = false;
    }
    if env::var_os("STICKY").is_some() {
        config.membership = vermiculatum::Format::Sticky;
    }
    // For clients that read only the name sticky memberships had before.
    if env::var("STICKY_TYPE").is_ok_and(|name| name == "msc4143") {
        config.sticky_event_type = vermiculatum_matrix_sdk::StickyEventType::Msc4143;
    }
    let join = vermiculatum_matrix_sdk::join(&matrix_room, Slot::room_call(), Some(config));
    let mut call = Box::pin(join).await?;

    // The media side. The keys Vermiculatum hands us go into LiveKit's key
    // provider, set up the way MSC4195 says.
    let key_provider = KeyProvider::new(KeyProviderOptions {
        // `KEY_RING` is for trying another size than the MSC's.
        key_ring_size: env::var("KEY_RING").map_or(Ok(256), |size| size.parse())?,
        key_derivation_algorithm: KeyDerivationAlgorithm::HKDF,
        ..KeyProviderOptions::default()
    });
    let options = room_options(encrypted.then_some(&key_provider));
    let mut sfu = call.own_sfu().await?;
    // For finding out what stands between us and an SFU: go to it directly.
    if let Ok(url) = env::var("SFU_URL") {
        sfu.url = url;
    }
    println!("connecting to the SFU at {}", sfu.url);
    let own_url = sfu.url.clone();
    let (room, mut room_events) = connect(&sfu, options).await?;
    println!("connected as {}", room.local_participant().identity());

    let camera = env::var("CAMERA").ok();
    let (width, height) = if camera.is_some() {
        (CAMERA_WIDTH, CAMERA_HEIGHT)
    } else {
        (WIDTH, HEIGHT)
    };
    let source = NativeVideoSource::new(VideoResolution { width, height }, false);
    let track =
        LocalVideoTrack::create_video_track("video", RtcVideoSource::Native(source.clone()));
    let publish_options = TrackPublishOptions {
        source: TrackSource::Camera,
        video_codec: VideoCodec::VP8,
        ..TrackPublishOptions::default()
    };
    room.local_participant()
        .publish_track(LocalTrack::Video(track), publish_options)
        .await?;
    let picture = match camera {
        Some(device) => tokio::spawn(camera_picture(source, device)),
        None => tokio::spawn(test_picture(source)),
    };
    let sound = match env::var("MICROPHONE") {
        Ok(device) => {
            let options = AudioSourceOptions::default();
            let source = NativeAudioSource::new(options, SAMPLE_RATE, 1, 1000);
            let track = LocalAudioTrack::create_audio_track(
                "microphone",
                RtcAudioSource::Native(source.clone()),
            );
            let publish_options = TrackPublishOptions {
                source: TrackSource::Microphone,
                ..TrackPublishOptions::default()
            };
            room.local_participant()
                .publish_track(LocalTrack::Audio(track), publish_options)
                .await?;
            Some(tokio::spawn(microphone_sound(source, device)))
        }
        Err(_) => None,
    };

    let stay = tokio::time::sleep(Duration::from_secs(seconds));
    tokio::pin!(stay);
    let mut own_key_index = None;
    let mut other_sfus = HashSet::new();
    let mut elsewhere = Vec::new();
    loop {
        // What we send is encrypted with the key of the index its cryptor
        // is at, and LiveKit leaves moving that along to us: without it
        // our media stays on a key that newcomers never got.
        // `NO_KEY_INDEX` leaves it out, to see what happens then.
        if let Some(index) = own_key_index.filter(|_| env::var_os("NO_KEY_INDEX").is_none()) {
            let own_identity = room.local_participant().identity();
            for ((identity, _), cryptor) in room.e2ee_manager().frame_cryptors() {
                if identity == own_identity && cryptor.key_index() != index {
                    cryptor.set_key_index(index);
                }
            }
        }
        tokio::select! {
            event = call.events().next() => match event {
                Some(Event::Status(status)) => println!("status: {status:?}"),
                Some(Event::Members(members)) => {
                    let devices: Vec<_> = members
                        .iter()
                        .map(|m| format!("{} {} {:?}", m.user_id, m.device_id, m.format))
                        .collect();
                    println!("in the call: {devices:?}");
                    // Members of other homeservers publish on SFUs of their
                    // own, where their media has to be fetched.
                    for member in &members {
                        let sfu = match call.sfu_of(member).await {
                            Ok(Some(sfu)) => sfu,
                            Ok(None) => continue,
                            Err(error) => {
                                println!("no way into the SFU of {}: {error}", member.user_id);
                                continue;
                            }
                        };
                        if sfu.url != own_url && other_sfus.insert(sfu.url.clone()) {
                            println!("{} publishes on {}", member.user_id, sfu.url);
                            let options = room_options(encrypted.then_some(&key_provider));
                            match connect(&sfu, options).await {
                                Ok((room, events)) => {
                                    println!("connected there as {}", room.local_participant().identity());
                                    elsewhere.push((room, tokio::spawn(watch(events))));
                                }
                                Err(error) => {
                                    println!("could not connect there: {error}");
                                    other_sfus.remove(&sfu.url);
                                }
                            }
                        }
                    }
                }
                Some(Event::Key(key)) => {
                    println!(
                        "{} key {} of {} {}",
                        if key.own { "our" } else { "their" },
                        key.index,
                        key.user_id,
                        key.device_id,
                    );
                    // A device goes by one of these on the SFU, depending
                    // on how it got its token.
                    for identity in &key.livekit_identities {
                        let identity = ParticipantIdentity(identity.clone());
                        key_provider.set_key(&identity, key.index.into(), key.key.clone());
                    }
                    if key.own {
                        own_key_index = Some(i32::from(key.index));
                    }
                }
                Some(_) => {}
                None => break,
            },
            event = room_events.recv() => match event {
                Some(RoomEvent::ParticipantConnected(participant)) => {
                    println!("on the SFU: {}", participant.identity());
                }
                Some(RoomEvent::TrackSubscribed { track: RemoteTrack::Video(track), participant, .. }) => {
                    println!("video track from {}", participant.identity());
                    tokio::spawn(count_frames(
                        participant.identity().to_string(),
                        NativeVideoStream::new(track.rtc_track()),
                    ));
                }
                Some(RoomEvent::TrackSubscribed { track: RemoteTrack::Audio(track), participant, .. }) => {
                    println!("audio track from {}", participant.identity());
                    tokio::spawn(hear_sound(
                        participant.identity().to_string(),
                        NativeAudioStream::new(track.rtc_track(), SAMPLE_RATE as i32, 1),
                    ));
                }
                Some(RoomEvent::E2eeStateChanged { participant, state }) => {
                    println!("encryption of {}: {state:?}", participant.identity());
                }
                Some(RoomEvent::Disconnected { reason }) => {
                    println!("disconnected from the SFU: {reason:?}");
                    break;
                }
                Some(_) => {}
                None => break,
            },
            () = &mut stay => break,
        }
    }

    picture.abort();
    if let Some(sound) = sound {
        sound.abort();
    }
    for (room, watching) in elsewhere {
        watching.abort();
        room.close().await?;
    }
    room.close().await?;
    let end = call.leave().await;
    println!("left: {end:?}");
    sync.abort();
    client.matrix_auth().logout().await?;
    Ok(())
}

fn room_options(key_provider: Option<&KeyProvider>) -> RoomOptions {
    let mut options = RoomOptions::default();
    // Not every SFU has the newer signalling that goes with a single peer
    // connection, and the SDK does not fall back by itself everywhere.
    // `SINGLE_PC` leaves the SDK's own choice in place, to see how it fares.
    options.single_peer_connection = env::var_os("SINGLE_PC").is_some();
    options.encryption = key_provider.map(|key_provider| E2eeOptions {
        encryption_type: EncryptionType::Gcm,
        key_provider: key_provider.clone(),
    });
    options
}

type RoomEvents = tokio::sync::mpsc::UnboundedReceiver<RoomEvent>;

async fn connect(
    sfu: &vermiculatum_matrix_sdk::SfuAccess,
    options: RoomOptions,
) -> Result<(Room, RoomEvents), livekit::RoomError> {
    // LiveKit's native SDKs send the token in a header, browsers in the
    // URL. An SFU behind a relay that only passes the URL on needs the
    // latter, and an SFU reached directly accepts both.
    // `HEADER_ONLY` is for checking that a relay passes the header on.
    if env::var_os("HEADER_ONLY").is_some() {
        return Room::connect(&sfu.url, &sfu.jwt, options).await;
    }
    let separator = if sfu.url.contains('?') { '&' } else { '?' };
    let url = format!("{}{separator}access_token={}", sfu.url, sfu.jwt);
    Room::connect(&url, &sfu.jwt, options).await
}

/// Reports what comes in on an SFU that we only listen on.
async fn watch(mut events: RoomEvents) {
    while let Some(event) = events.recv().await {
        match event {
            RoomEvent::TrackSubscribed {
                track: RemoteTrack::Video(track),
                participant,
                ..
            } => {
                println!("video track from {} on its own SFU", participant.identity());
                tokio::spawn(count_frames(
                    participant.identity().to_string(),
                    NativeVideoStream::new(track.rtc_track()),
                ));
            }
            RoomEvent::E2eeStateChanged { participant, state } => {
                println!("encryption of {}: {state:?}", participant.identity());
            }
            RoomEvent::Disconnected { reason } => {
                println!("disconnected from the other SFU: {reason:?}");
                break;
            }
            _ => {}
        }
    }
}

/// Feeds the source what a camera sees, read as raw frames from `ffmpeg`.
async fn camera_picture(source: NativeVideoSource, device: String) {
    let size = format!("{CAMERA_WIDTH}x{CAMERA_HEIGHT}");
    let ffmpeg = Command::new("ffmpeg")
        .args(["-loglevel", "error", "-f", "v4l2", "-framerate", "15"])
        .args(["-video_size", &size, "-i", &device])
        .args(["-pix_fmt", "yuv420p", "-f", "rawvideo", "-"])
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn();
    let Ok(mut ffmpeg) = ffmpeg else {
        println!("could not start ffmpeg for the camera");
        return;
    };
    let mut frames = ffmpeg.stdout.take().expect("the output is piped");
    let (width, height) = (CAMERA_WIDTH as usize, CAMERA_HEIGHT as usize);
    let mut raw = vec![0; width * height * 3 / 2];
    let mut count = 0u32;
    while frames.read_exact(&mut raw).await.is_ok() {
        let mut buffer = I420Buffer::new(CAMERA_WIDTH, CAMERA_HEIGHT);
        let (luma_stride, blue_stride, red_stride) = buffer.strides();
        let (luma, blue, red) = buffer.data_mut();
        let (raw_luma, raw_chroma) = raw.split_at(width * height);
        let (raw_blue, raw_red) = raw_chroma.split_at(width * height / 4);
        copy_plane(raw_luma, width, luma, luma_stride as usize);
        copy_plane(raw_blue, width / 2, blue, blue_stride as usize);
        copy_plane(raw_red, width / 2, red, red_stride as usize);
        let frame = VideoFrame {
            rotation: VideoRotation::VideoRotation0,
            timestamp_us: 0,
            frame_metadata: None,
            buffer,
        };
        source.capture_frame(&frame);
        count += 1;
        if count.is_multiple_of(75) {
            println!("{count} frames from the camera so far");
        }
    }
    println!("the camera stopped");
}

/// Copies a plane of a picture into one whose rows may be longer.
fn copy_plane(from: &[u8], width: usize, to: &mut [u8], stride: usize) {
    for (from, to) in from.chunks(width).zip(to.chunks_mut(stride)) {
        to[..width].copy_from_slice(from);
    }
}

/// Feeds the source what a microphone hears, read as raw samples from
/// `ffmpeg`, ten milliseconds at a time.
async fn microphone_sound(source: NativeAudioSource, device: String) {
    // A sound server usually has the device, and is then the one to ask.
    let format = if device.contains("hw:") {
        "alsa"
    } else {
        "pulse"
    };
    let rate = SAMPLE_RATE.to_string();
    let ffmpeg = Command::new("ffmpeg")
        .args(["-loglevel", "error", "-f", format, "-i", &device])
        .args(["-ar", &rate, "-ac", "1", "-f", "s16le", "-"])
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn();
    let Ok(mut ffmpeg) = ffmpeg else {
        println!("could not start ffmpeg for the microphone");
        return;
    };
    let mut samples = ffmpeg.stdout.take().expect("the output is piped");
    let per_frame = SAMPLE_RATE / 100;
    let mut raw = vec![0; per_frame as usize * 2];
    let (mut count, mut loudest) = (0u32, 0u16);
    while samples.read_exact(&mut raw).await.is_ok() {
        let data: Vec<i16> = raw
            .as_chunks::<2>()
            .0
            .iter()
            .map(|sample| i16::from_le_bytes(*sample))
            .collect();
        loudest = data
            .iter()
            .map(|s| s.unsigned_abs())
            .fold(loudest, u16::max);
        let frame = AudioFrame {
            data: data.into(),
            sample_rate: SAMPLE_RATE,
            num_channels: 1,
            samples_per_channel: per_frame,
        };
        if source.capture_frame(&frame).await.is_err() {
            break;
        }
        count += 1;
        if count.is_multiple_of(500) {
            println!(
                "{} seconds from the microphone so far, loudest sample {loudest}",
                count / 100
            );
            loudest = 0;
        }
    }
    println!("the microphone stopped");
}

/// Feeds the source a picture whose colours shift, fifteen times a second.
async fn test_picture(source: NativeVideoSource) {
    let mut interval = tokio::time::interval(Duration::from_millis(66));
    let mut tick: u32 = 0;
    loop {
        interval.tick().await;
        tick = tick.wrapping_add(1);
        let mut buffer = I420Buffer::new(WIDTH, HEIGHT);
        let (luma, blue, red) = buffer.data_mut();
        for (row, line) in luma.chunks_mut(WIDTH as usize).enumerate() {
            for (column, pixel) in line.iter_mut().enumerate() {
                // Diagonal bars that move.
                *pixel = if ((row + column + tick as usize * 4) / 40).is_multiple_of(2) {
                    200
                } else {
                    60
                };
            }
        }
        blue.fill((tick * 2 % 256) as u8);
        red.fill(255 - (tick * 2 % 256) as u8);
        let frame = VideoFrame {
            rotation: VideoRotation::VideoRotation0,
            timestamp_us: 0,
            frame_metadata: None,
            buffer,
        };
        source.capture_frame(&frame);
    }
}

/// Reports every few seconds how loud an audio track has been, which is
/// silence unless it could be decrypted.
async fn hear_sound(identity: String, mut stream: NativeAudioStream) {
    let mut loudest = 0u16;
    let mut report = tokio::time::interval(Duration::from_secs(5));
    report.tick().await;
    loop {
        tokio::select! {
            frame = stream.next() => match frame {
                Some(frame) => {
                    let peak = frame.data.iter().map(|s| s.unsigned_abs()).max();
                    loudest = loudest.max(peak.unwrap_or(0));
                }
                None => break,
            },
            _ = report.tick() => {
                println!("loudest sample from {identity} these five seconds: {loudest}");
                loudest = 0;
            }
        }
    }
}

/// Reports every few seconds how many frames of a video track came through,
/// which they only do when they could be decrypted.
async fn count_frames(identity: String, mut stream: NativeVideoStream) {
    let mut frames = 0u32;
    let mut size = (0, 0);
    let mut report = tokio::time::interval(Duration::from_secs(5));
    report.tick().await;
    loop {
        tokio::select! {
            frame = stream.next() => match frame {
                Some(frame) => {
                    frames += 1;
                    size = (frame.buffer.width(), frame.buffer.height());
                }
                None => break,
            },
            _ = report.tick() => {
                println!("{frames} video frames so far from {identity}, {}x{}", size.0, size.1);
            }
        }
    }
}
