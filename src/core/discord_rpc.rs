use crate::core::types::{PlaybackSnapshot, TrackMeta, TrackSource, TransportState};
use crate::core::ytm::innertube::MusicApi;
use crate::core::ytm::model::{BrowseTarget, YtmItem, YtmPage};
use crossbeam_channel::{Receiver, Sender, bounded};
use regex::Regex;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use url::Url;

const HANDSHAKE: u32 = 0;
const FRAME: u32 = 1;
const CLOSE: u32 = 2;
const PING: u32 = 3;
const PONG: u32 = 4;
const MAX_PAYLOAD: usize = 64 * 1024;
const POLL: Duration = Duration::from_millis(100);
const FALLBACK_IMAGE: &str = "music_cli";
const MAX_COVER_CACHE: usize = 256;

#[derive(Clone, PartialEq, Eq)]
struct Activity {
    title: String,
    artist: String,
    album: String,
    cover_url: Option<String>,
    start_ms: u64,
    duration_ms: Option<u64>,
}

impl Activity {
    fn matches(
        &self,
        track: &TrackMeta,
        cover_url: Option<&str>,
        start_ms: u64,
        duration_ms: Option<u64>,
    ) -> bool {
        self.title == track.title
            && self.artist == track.artist
            && self.album == track.album
            && self.cover_url.as_deref() == cover_url
            && self.duration_ms == duration_ms
            && self.start_ms.abs_diff(start_ms) < 1_500
    }

    fn payload(&self) -> Value {
        let details = safe_label(&self.title);
        let state = [safe_label(&self.artist), safe_label(&self.album)]
            .into_iter()
            .filter(|label| !label.is_empty())
            .collect::<Vec<_>>()
            .join(" · ");
        let large_image = self
            .cover_url
            .as_deref()
            .filter(|url| is_valid_image_url(url))
            .unwrap_or(FALLBACK_IMAGE);
        let mut assets = json!({ "large_image": large_image });
        let large_text_raw = if !self.album.is_empty() && !self.album.eq_ignore_ascii_case("Radio")
        {
            &self.album
        } else {
            &self.title
        };
        let large_text = safe_label(large_text_raw);
        if large_text.chars().count() >= 2 {
            assets["large_text"] = json!(large_text);
        }
        let mut activity = json!({
            "type": 2,
            "details": if details.is_empty() { "music-cli" } else { &details },
            "timestamps": { "start": self.start_ms / 1000 },
            "assets": assets,
        });
        if !state.is_empty() {
            activity["state"] = json!(state.chars().take(128).collect::<String>());
        }
        if let Some(duration) = self.duration_ms {
            activity["timestamps"]["end"] = json!(self.start_ms.saturating_add(duration) / 1000);
        }
        activity
    }
}

fn is_valid_image_url(raw: &str) -> bool {
    if raw.len() > 256 {
        return false;
    }
    let Ok(url) = Url::parse(raw) else {
        return false;
    };
    url.scheme() == "https" && url.has_host() && url.username().is_empty() && url.password().is_none()
}

fn normalize_cover_url(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let mut url = Url::parse(trimmed).ok()?;
    if url.host_str() == Some("i.ytimg.com") && url.query().is_some() {
        url.set_query(None);
        url.set_fragment(None);
    } else if url.host_str() == Some("lh3.googleusercontent.com") {
        let s = url.as_str();
        if let Some(pos) = s.rfind("=w")
            && let Ok(upgraded) = Url::parse(&format!("{}=w544-h544-l90-rj", &s[..pos]))
        {
            url = upgraded;
        }
    }
    let normalized = url.to_string();
    is_valid_image_url(&normalized).then_some(normalized)
}

fn direct_cover_url(track: &TrackMeta) -> Option<String> {
    match &track.source {
        TrackSource::HttpVod {
            cover_url: Some(url),
            ..
        } => normalize_cover_url(url),
        _ => None,
    }
}

fn safe_label(label: &str) -> String {
    static PRIVATE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"(?i)[a-z][a-z0-9+.-]*://[^\s"'<>]+|\b(?:bearer|basic)\s+[^\s"',;<>]+"#)
            .unwrap()
    });
    static SECRET_FIELD: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r#"(?i)\b((?:access_token|refresh_token|token|api_key|secret|password)=)[^\s"',;<>]+"#,
        )
        .unwrap()
    });
    let clean = SECRET_FIELD.replace_all(label, "${1}[redacted]");
    PRIVATE
        .replace_all(&clean, "[redacted]")
        .trim()
        .chars()
        .filter(|ch| !ch.is_control())
        .take(128)
        .collect()
}

#[derive(Clone, Default)]
struct State {
    client_id: Option<String>,
    activity: Option<Activity>,
}

struct Worker {
    wake: Sender<()>,
    done: Receiver<()>,
}

#[derive(Default)]
pub struct DiscordPresence {
    state: Arc<Mutex<State>>,
    worker: Option<Worker>,
}

pub fn valid_client_id(id: &str) -> bool {
    matches!(id.parse::<u64>(), Ok(value) if value > 0)
        && id.bytes().all(|byte| byte.is_ascii_digit())
}

impl DiscordPresence {
    pub fn configure(&mut self, enabled: bool, id: &str) {
        if enabled && valid_client_id(id) {
            if self.worker.is_none() {
                let (wake, wake_rx) = bounded(1);
                let (done_tx, done) = bounded(1);
                let state = self.state.clone();
                let wake_worker = wake.clone();
                if std::thread::Builder::new()
                    .name("discord-rpc".into())
                    .spawn(move || {
                        run_worker(&state, &wake_rx, wake_worker);
                        let _ = done_tx.send(());
                    })
                    .is_ok()
                {
                    self.worker = Some(Worker { wake, done });
                }
            }
            self.state.lock().unwrap().client_id = Some(id.into());
        } else {
            *self.state.lock().unwrap() = State::default();
        }
        self.wake();
    }

    pub fn update(&self, snapshot: &PlaybackSnapshot, track: Option<&TrackMeta>) {
        if self.worker.is_none() {
            return;
        }
        let mut state = self.state.lock().unwrap();
        if state.client_id.is_none() {
            return;
        }
        if let Some(track) = track.filter(|_| snapshot.state == TransportState::Playing) {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default();
            let start_ms = (now.as_millis() as u64).saturating_sub(snapshot.position_ms);
            let duration_ms = snapshot.duration_ms.or(track.duration_ms);
            let cover_url = direct_cover_url(track);
            if state.activity.as_ref().is_some_and(|activity| {
                activity.matches(track, cover_url.as_deref(), start_ms, duration_ms)
            }) {
                return;
            }
            state.activity = Some(Activity {
                title: track.title.clone(),
                artist: track.artist.clone(),
                album: track.album.clone(),
                cover_url,
                start_ms,
                duration_ms,
            });
        } else if state.activity.take().is_none() {
            return;
        }
        drop(state);
        self.wake();
    }

    fn wake(&self) {
        if let Some(worker) = &self.worker {
            let _ = worker.wake.try_send(());
        }
    }

    pub fn shutdown(&mut self) {
        if let Some(Worker { wake, done }) = self.worker.take() {
            drop(wake);
            let _ = done.recv_timeout(Duration::from_millis(250));
        }
    }
}

fn run_worker(state: &Mutex<State>, wake: &Receiver<()>, wake_tx: Sender<()>) {
    let covers = CoverLookup::spawn(wake_tx);
    let mut client_id = None;
    let mut connection = None;
    let mut backoff = Duration::from_secs(1);
    let mut retry_at = Instant::now();

    loop {
        let mut desired = state.lock().unwrap().clone();
        if let Some(activity) = desired.activity.as_mut()
            && activity.cover_url.is_none()
        {
            activity.cover_url = covers.resolve(activity);
        }
        if desired.client_id != client_id {
            clear_connection(connection.take());
            client_id = desired.client_id;
            backoff = Duration::from_secs(1);
            retry_at = Instant::now();
        }

        if let Some(id) = &client_id {
            if connection.is_some() || Instant::now() >= retry_at {
                let result = match connection.as_mut() {
                    Some(session) => session.update(desired.activity.as_ref()),
                    None => Session::connect(id).map(|session| connection = Some(session)),
                };
                if result.is_err() {
                    if connection.as_ref().is_some_and(|session| session.ready) {
                        backoff = Duration::from_secs(1);
                    }
                    connection = None;
                    retry_at = Instant::now() + backoff;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
            }
            let wait = if connection.is_some() {
                POLL
            } else {
                retry_at.saturating_duration_since(Instant::now())
            };
            if matches!(
                wake.recv_timeout(wait),
                Err(crossbeam_channel::RecvTimeoutError::Disconnected)
            ) {
                break;
            }
        } else if wake.recv().is_err() {
            break;
        }
    }
    clear_connection(connection);
}

fn clear_connection(connection: Option<Session>) {
    if let Some(mut session) = connection
        && session.ready
        && session.published.is_some()
    {
        let _ = session.publish(None);
    }
}

type CoverKey = (String, String, String);

#[derive(Clone)]
struct CoverRequest {
    key: CoverKey,
    artist: String,
    album: String,
    title: String,
}

#[derive(Default)]
struct CoverShared {
    cache: HashMap<CoverKey, Option<String>>,
    pending: Option<CoverRequest>,
    in_flight: Option<CoverKey>,
}

struct CoverLookup {
    shared: Arc<Mutex<CoverShared>>,
    req_tx: Sender<()>,
}

impl CoverLookup {
    fn spawn(wake: Sender<()>) -> Self {
        let shared = Arc::new(Mutex::new(CoverShared::default()));
        let worker_shared = shared.clone();
        let (req_tx, req_rx) = bounded(1);
        let _ = std::thread::Builder::new()
            .name("discord-cover".into())
            .spawn(move || {
                let agent = ureq::Agent::config_builder()
                    .timeout_global(Some(Duration::from_secs(5)))
                    .user_agent("music-cli/0.3.1")
                    .build()
                    .new_agent();
                let ytm_agent = ureq::Agent::config_builder()
                    .timeout_connect(Some(Duration::from_secs(5)))
                    .timeout_global(Some(Duration::from_secs(6)))
                    .max_redirects(0)
                    .user_agent("Mozilla/5.0")
                    .build()
                    .new_agent();
                while req_rx.recv().is_ok() {
                    loop {
                        let req = {
                            let mut guard = worker_shared.lock().unwrap();
                            let Some(req) = guard.pending.take() else {
                                break;
                            };
                            guard.in_flight = Some(req.key.clone());
                            req
                        };
                        let found = lookup_cover_url(&agent, &ytm_agent, &req);
                        let mut guard = worker_shared.lock().unwrap();
                        if guard.cache.len() >= MAX_COVER_CACHE {
                            guard.cache.clear();
                        }
                        guard.cache.insert(req.key, found);
                        guard.in_flight = None;
                        drop(guard);
                        let _ = wake.try_send(());
                    }
                }
            });
        Self { shared, req_tx }
    }

    fn resolve(&self, activity: &Activity) -> Option<String> {
        if activity.cover_url.is_some() {
            return activity.cover_url.clone();
        }
        let req = cover_request_for(activity)?;
        let mut guard = self.shared.lock().unwrap();
        if let Some(cached) = guard.cache.get(&req.key) {
            return cached.clone();
        }
        if guard.in_flight.as_ref() != Some(&req.key)
            && guard.pending.as_ref().map(|p| &p.key) != Some(&req.key)
        {
            guard.pending = Some(req);
            let _ = self.req_tx.try_send(());
        }
        None
    }
}

fn cover_request_for(activity: &Activity) -> Option<CoverRequest> {
    if activity.cover_url.is_some() {
        return None;
    }
    let artist = activity.artist.trim();
    let title = activity.title.trim();
    if title.is_empty() || artist.starts_with("RADIO · ") {
        return None;
    }
    if artist.is_empty() && significant_tokens(&clean_title(title)).len() < 2 {
        return None;
    }
    let album_raw = activity.album.trim();
    let album = if album_raw.eq_ignore_ascii_case("Radio") {
        ""
    } else {
        album_raw
    };
    Some(CoverRequest {
        key: (
            artist.to_lowercase(),
            album.to_lowercase(),
            title.to_lowercase(),
        ),
        artist: artist.to_owned(),
        album: album.to_owned(),
        title: title.to_owned(),
    })
}

fn update_best(best: &mut Option<(u32, String)>, cand: Option<(u32, String)>) {
    if let Some((score, url)) = cand
        && best
            .as_ref()
            .is_none_or(|(best_score, _)| score > *best_score)
    {
        *best = Some((score, url));
    }
}

fn lookup_cover_url(
    agent: &ureq::Agent,
    ytm_agent: &ureq::Agent,
    req: &CoverRequest,
) -> Option<String> {
    let cleaned = clean_title(&req.title);
    let mut best: Option<(u32, String)> = None;

    if !req.artist.is_empty() {
        let song_q = format!("{} {}", req.artist, cleaned);
        update_best(
            &mut best,
            fetch_itunes_cover(agent, &song_q, "song", &req.artist, &cleaned, &req.album),
        );
        if best.as_ref().is_some_and(|(s, _)| *s >= 400) {
            return best.map(|(_, u)| u);
        }
        update_best(
            &mut best,
            fetch_deezer_cover(
                agent,
                "https://api.deezer.com/search",
                &song_q,
                &req.artist,
                &cleaned,
                &req.album,
            ),
        );
        if best.as_ref().is_some_and(|(s, _)| *s >= 400) {
            return best.map(|(_, u)| u);
        }
        update_best(
            &mut best,
            fetch_ytm_cover(ytm_agent, &song_q, &req.artist, &cleaned, &req.album),
        );
        if let Some((_, url)) = best {
            return Some(url);
        }
    }

    // Dirty-tag / uploader-artist / title-only fallback
    if significant_tokens(&cleaned).len() >= 2 {
        update_best(
            &mut best,
            fetch_itunes_cover(agent, &cleaned, "song", "", &cleaned, &req.album),
        );
        if best.as_ref().is_some_and(|(s, _)| *s >= 250) {
            return best.map(|(_, u)| u);
        }
        update_best(
            &mut best,
            fetch_deezer_cover(
                agent,
                "https://api.deezer.com/search",
                &cleaned,
                "",
                &cleaned,
                &req.album,
            ),
        );
        if best.as_ref().is_some_and(|(s, _)| *s >= 250) {
            return best.map(|(_, u)| u);
        }
        update_best(
            &mut best,
            fetch_ytm_cover(ytm_agent, &cleaned, "", &cleaned, &req.album),
        );
        if let Some((_, url)) = best {
            return Some(url);
        }
    }

    if !req.artist.is_empty() && !req.album.is_empty() {
        let album_q = format!("{} {}", req.artist, req.album);
        update_best(
            &mut best,
            fetch_itunes_album_cover(agent, &album_q, &req.artist, &req.album),
        );
        if best.as_ref().is_some_and(|(s, _)| *s >= 350) {
            return best.map(|(_, u)| u);
        }
        update_best(
            &mut best,
            fetch_deezer_album_cover(agent, &album_q, &req.artist, &req.album),
        );
    }

    best.map(|(_, u)| u)
}

fn fetch_itunes_cover(
    agent: &ureq::Agent,
    query: &str,
    entity: &str,
    artist: &str,
    title: &str,
    album: &str,
) -> Option<(u32, String)> {
    let mut url = Url::parse("https://itunes.apple.com/search").ok()?;
    url.query_pairs_mut()
        .append_pair("media", "music")
        .append_pair("entity", entity)
        .append_pair("limit", "10")
        .append_pair("term", query);
    let mut resp = agent.get(url.as_str()).call().ok()?;
    let json: Value = resp.body_mut().read_json().ok()?;
    parse_itunes_cover_url(&json, artist, title, album)
}

fn fetch_itunes_album_cover(
    agent: &ureq::Agent,
    query: &str,
    artist: &str,
    album: &str,
) -> Option<(u32, String)> {
    let mut url = Url::parse("https://itunes.apple.com/search").ok()?;
    url.query_pairs_mut()
        .append_pair("media", "music")
        .append_pair("entity", "album")
        .append_pair("limit", "10")
        .append_pair("term", query);
    let mut resp = agent.get(url.as_str()).call().ok()?;
    let json: Value = resp.body_mut().read_json().ok()?;
    parse_itunes_album_cover_url(&json, artist, album)
}

fn parse_itunes_cover_url(
    json: &Value,
    artist: &str,
    title: &str,
    album: &str,
) -> Option<(u32, String)> {
    let results = json.get("results")?.as_array()?;
    let mut best: Option<(u32, String)> = None;

    for item in results {
        let Some(raw_art) = item.get("artworkUrl100").and_then(Value::as_str) else {
            continue;
        };
        let Some(url) = normalize_cover_url(&raw_art.replace("100x100bb", "600x600bb")) else {
            continue;
        };
        let item_artist = item
            .get("artistName")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let item_title = item
            .get("trackName")
            .or_else(|| item.get("collectionName"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let item_album = item
            .get("collectionName")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let score = score_song_match(artist, title, album, item_artist, item_title, item_album);
        if score >= 180 {
            update_best(&mut best, Some((score, url)));
        }
    }
    best
}

fn parse_itunes_album_cover_url(json: &Value, artist: &str, album: &str) -> Option<(u32, String)> {
    let results = json.get("results")?.as_array()?;
    let mut best: Option<(u32, String)> = None;

    for item in results {
        let Some(raw_art) = item.get("artworkUrl100").and_then(Value::as_str) else {
            continue;
        };
        let Some(url) = normalize_cover_url(&raw_art.replace("100x100bb", "600x600bb")) else {
            continue;
        };
        let item_artist = item
            .get("artistName")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let item_album = item
            .get("collectionName")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let score = score_album_match(artist, album, item_artist, item_album);
        if score >= 220 {
            update_best(&mut best, Some((score, url)));
        }
    }
    best
}

fn fetch_deezer_cover(
    agent: &ureq::Agent,
    endpoint: &str,
    query: &str,
    artist: &str,
    title: &str,
    album: &str,
) -> Option<(u32, String)> {
    let mut url = Url::parse(endpoint).ok()?;
    url.query_pairs_mut()
        .append_pair("limit", "10")
        .append_pair("q", query);
    let mut resp = agent.get(url.as_str()).call().ok()?;
    let json: Value = resp.body_mut().read_json().ok()?;
    parse_deezer_cover_url(&json, artist, title, album)
}

fn fetch_deezer_album_cover(
    agent: &ureq::Agent,
    query: &str,
    artist: &str,
    album: &str,
) -> Option<(u32, String)> {
    let mut url = Url::parse("https://api.deezer.com/search/album").ok()?;
    url.query_pairs_mut()
        .append_pair("limit", "10")
        .append_pair("q", query);
    let mut resp = agent.get(url.as_str()).call().ok()?;
    let json: Value = resp.body_mut().read_json().ok()?;
    parse_deezer_album_cover_url(&json, artist, album)
}

fn parse_deezer_cover_url(
    json: &Value,
    artist: &str,
    title: &str,
    album: &str,
) -> Option<(u32, String)> {
    let results = json.get("data")?.as_array()?;
    let mut best: Option<(u32, String)> = None;

    for item in results {
        let art = item
            .get("album")
            .and_then(|alb| {
                alb.get("cover_big")
                    .or_else(|| alb.get("cover_medium"))
                    .and_then(Value::as_str)
            })
            .or_else(|| {
                item.get("cover_big")
                    .or_else(|| item.get("cover_medium"))
                    .and_then(Value::as_str)
            });
        let Some(url) = art.and_then(normalize_cover_url) else {
            continue;
        };
        let item_artist = item
            .get("artist")
            .and_then(|a| a.get("name"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let item_title = item.get("title").and_then(Value::as_str).unwrap_or_default();
        let item_album = item
            .get("album")
            .and_then(|alb| alb.get("title"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let score = score_song_match(artist, title, album, item_artist, item_title, item_album);
        if score >= 180 {
            update_best(&mut best, Some((score, url)));
        }
    }
    best
}

fn parse_deezer_album_cover_url(json: &Value, artist: &str, album: &str) -> Option<(u32, String)> {
    let results = json.get("data")?.as_array()?;
    let mut best: Option<(u32, String)> = None;

    for item in results {
        let art = item
            .get("cover_big")
            .or_else(|| item.get("cover_medium"))
            .and_then(Value::as_str);
        let Some(url) = art.and_then(normalize_cover_url) else {
            continue;
        };
        let item_artist = item
            .get("artist")
            .and_then(|a| a.get("name"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let item_album = item.get("title").and_then(Value::as_str).unwrap_or_default();
        let score = score_album_match(artist, album, item_artist, item_album);
        if score >= 220 {
            update_best(&mut best, Some((score, url)));
        }
    }
    best
}

fn fetch_ytm_cover(
    ytm_agent: &ureq::Agent,
    query: &str,
    artist: &str,
    title: &str,
    album: &str,
) -> Option<(u32, String)> {
    let cancelled = AtomicBool::new(false);
    let api = MusicApi::new(ytm_agent, None, &cancelled);
    let page = api.page(&BrowseTarget::Search(query.to_owned()), None).ok()?;
    best_ytm_cover(&page, artist, title, album)
}

fn best_ytm_cover(
    page: &YtmPage,
    artist: &str,
    title: &str,
    album: &str,
) -> Option<(u32, String)> {
    let mut best: Option<(u32, String)> = None;
    for shelf in &page.shelves {
        for item in &shelf.items {
            let Some(url) = item.thumbnail_url().and_then(normalize_cover_url) else {
                continue;
            };
            let mut score =
                score_song_match(artist, title, album, item.subtitle(), item.title(), "");
            if score >= 180 {
                if matches!(item, YtmItem::Track { .. }) {
                    score += 5;
                }
                update_best(&mut best, Some((score, url)));
            }
        }
    }
    best
}

fn clean_title(raw: &str) -> String {
    static TRACK_NUM: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r#"^\s*(?:\d{1,3}\s*[-._)]\s*|0\d\s+)"#).unwrap());
    static BRACKETS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r#"\s*[\(\[][^\)\]]*[\)\]]"#).unwrap());
    static SPACES: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"\s{2,}"#).unwrap());

    let trimmed = raw.trim();
    let without_num = TRACK_NUM.replace(trimmed, "");
    let base = if without_num.trim().is_empty() {
        trimmed
    } else {
        without_num.trim()
    };
    let without_brackets = BRACKETS.replace_all(base, "");
    let chosen = if without_brackets.trim().is_empty() {
        base
    } else {
        without_brackets.trim()
    };
    SPACES.replace_all(chosen, " ").trim().to_owned()
}

fn significant_tokens(text: &str) -> Vec<String> {
    const NOISE: &[&str] = &[
        "the", "and", "feat", "ft", "featuring", "original", "mix", "version", "edit",
        "remaster", "remastered", "official", "video", "audio", "hd", "hq", "lyrics", "lyric",
        "radio", "extended", "club", "mp3", "flac",
    ];
    let tokens: Vec<String> = text
        .split(|ch: char| !ch.is_alphanumeric())
        .map(str::to_lowercase)
        .filter(|token| token.chars().count() >= 2)
        .collect();
    let filtered: Vec<String> = tokens
        .iter()
        .filter(|token| !NOISE.contains(&token.as_str()))
        .cloned()
        .collect();
    if filtered.is_empty() {
        tokens
    } else {
        filtered
    }
}

fn token_coverage(expected: &[String], candidate: &[String]) -> u32 {
    if expected.is_empty() {
        return 0;
    }
    let matched = expected
        .iter()
        .filter(|token| candidate.iter().any(|c| c == *token))
        .count();
    ((matched * 100) / expected.len()) as u32
}

fn score_song_match(
    expected_artist: &str,
    expected_title: &str,
    expected_album: &str,
    cand_artist: &str,
    cand_title: &str,
    cand_album: &str,
) -> u32 {
    let exp_a = significant_tokens(expected_artist);
    let exp_t = significant_tokens(&clean_title(expected_title));
    if exp_t.is_empty() {
        return 0;
    }
    let exp_alb = significant_tokens(expected_album);

    let cand_a = significant_tokens(cand_artist);
    let cand_t = significant_tokens(&clean_title(cand_title));
    let cand_alb = significant_tokens(cand_album);

    let artist_cov = token_coverage(&exp_a, &cand_a);
    let title_cov = token_coverage(&exp_t, &cand_t);
    let album_bonus = if !exp_alb.is_empty() && token_coverage(&exp_alb, &cand_alb) >= 50 {
        30
    } else {
        0
    };

    if !exp_a.is_empty()
        && ((artist_cov >= 50 && title_cov >= 50) || (artist_cov >= 34 && title_cov >= 67))
    {
        return artist_cov * 2 + title_cov * 3 + album_bonus;
    }

    // Fallback for dirty/YouTube-ripped titles containing both artist and song name
    if !cand_a.is_empty() && !cand_t.is_empty() {
        let mut cand_all = cand_a.clone();
        cand_all.extend(cand_t.iter().cloned());
        let combined_cov = token_coverage(&exp_t, &cand_all);
        if token_coverage(&cand_a, &exp_t) >= 50
            && token_coverage(&cand_t, &exp_t) >= 50
            && combined_cov >= 60
        {
            return combined_cov * 3 + album_bonus;
        }
    }

    0
}

fn score_album_match(
    expected_artist: &str,
    expected_album: &str,
    cand_artist: &str,
    cand_album: &str,
) -> u32 {
    let exp_a = significant_tokens(expected_artist);
    let exp_alb = significant_tokens(expected_album);
    if exp_a.is_empty() || exp_alb.is_empty() {
        return 0;
    }
    let cand_a = significant_tokens(cand_artist);
    let cand_alb = significant_tokens(cand_album);
    let artist_cov = token_coverage(&exp_a, &cand_a);
    let album_cov = token_coverage(&exp_alb, &cand_alb);
    if artist_cov >= 50 && album_cov >= 60 {
        artist_cov * 2 + album_cov * 2
    } else {
        0
    }
}

struct Session {
    pipe: Pipe,
    connected_at: Instant,
    ready: bool,
    input: Vec<u8>,
    published: Option<Activity>,
    nonce: u64,
}

impl Session {
    fn connect(id: &str) -> io::Result<Self> {
        Self::open(connect_pipe()?, id)
    }

    fn open(mut pipe: Pipe, id: &str) -> io::Result<Self> {
        send_json(&mut pipe, HANDSHAKE, &json!({ "v": 1, "client_id": id }))?;
        Ok(Self {
            pipe,
            connected_at: Instant::now(),
            ready: false,
            input: Vec::new(),
            published: None,
            nonce: 0,
        })
    }

    fn update(&mut self, activity: Option<&Activity>) -> io::Result<()> {
        let mut incoming = [0; 4096];
        match read_pipe(&mut self.pipe, &mut incoming) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(size) => self.input.extend_from_slice(&incoming[..size]),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) => {}
            Err(error) => return Err(error),
        }
        while let Some((opcode, payload)) = decode_frame(&mut self.input)? {
            match opcode {
                FRAME if !self.ready => {
                    let data: Value = serde_json::from_slice(&payload)?;
                    self.ready = data["cmd"] == "DISPATCH" && data["evt"] == "READY";
                }
                PING => self.pipe.write_all(&encode_frame(PONG, &payload)?)?,
                CLOSE => return Err(io::ErrorKind::ConnectionAborted.into()),
                _ => {}
            }
        }
        if !self.ready && self.connected_at.elapsed() >= Duration::from_secs(2) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        if self.ready && self.published.as_ref() != activity {
            self.publish(activity)?;
            self.published = activity.cloned();
        }
        Ok(())
    }

    fn publish(&mut self, activity: Option<&Activity>) -> io::Result<()> {
        self.nonce += 1;
        send_json(
            &mut self.pipe,
            FRAME,
            &activity_message(self.nonce, activity),
        )
    }
}

fn activity_message(nonce: u64, activity: Option<&Activity>) -> Value {
    json!({
        "cmd": "SET_ACTIVITY",
        "nonce": nonce.to_string(),
        "args": { "pid": std::process::id(), "activity": activity.map(Activity::payload) },
    })
}

fn send_json(pipe: &mut impl Write, opcode: u32, payload: &Value) -> io::Result<()> {
    pipe.write_all(&encode_frame(opcode, &serde_json::to_vec(payload)?)?)
}

fn encode_frame(opcode: u32, payload: &[u8]) -> io::Result<Vec<u8>> {
    if payload.len() > MAX_PAYLOAD {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut frame = Vec::with_capacity(8 + payload.len());
    frame.extend_from_slice(&opcode.to_le_bytes());
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}

fn decode_frame(input: &mut Vec<u8>) -> io::Result<Option<(u32, Vec<u8>)>> {
    if input.len() < 8 {
        return Ok(None);
    }
    let opcode = u32::from_le_bytes(input[..4].try_into().unwrap());
    let size = u32::from_le_bytes(input[4..8].try_into().unwrap()) as usize;
    if size > MAX_PAYLOAD {
        return Err(io::ErrorKind::InvalidData.into());
    }
    if input.len() < 8 + size {
        return Ok(None);
    }
    let payload = input[8..8 + size].to_vec();
    input.drain(..8 + size);
    Ok(Some((opcode, payload)))
}

#[cfg(windows)]
type Pipe = std::fs::File;

#[cfg(windows)]
fn read_pipe(pipe: &mut Pipe, buffer: &mut [u8]) -> io::Result<usize> {
    use std::ffi::c_void;
    use std::os::windows::io::AsRawHandle;
    use std::ptr::null_mut;
    use windows_sys::Win32::Foundation::HANDLE;
    use windows_sys::core::BOOL;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn PeekNamedPipe(
            handle: HANDLE,
            buffer: *mut c_void,
            size: u32,
            read: *mut u32,
            available: *mut u32,
            left: *mut u32,
        ) -> BOOL;
    }

    // Rust's File can return zero when a nonblocking pipe is temporarily empty.
    // Probe first so an idle session and a disconnected peer are distinguishable.
    let mut available = 0;
    let result = unsafe {
        PeekNamedPipe(
            pipe.as_raw_handle(),
            null_mut(),
            0,
            null_mut(),
            &mut available,
            null_mut(),
        )
    };
    if result == 0 {
        return Err(io::Error::last_os_error());
    }
    if available == 0 {
        return Err(io::ErrorKind::WouldBlock.into());
    }
    let size = buffer.len().min(available as usize);
    pipe.read(&mut buffer[..size])
}

#[cfg(windows)]
fn connect_pipe() -> io::Result<Pipe> {
    (0..10)
        .find_map(|index| open_named_pipe(&format!(r"\\.\pipe\discord-ipc-{index}")).ok())
        .ok_or_else(|| io::ErrorKind::NotFound.into())
}

#[cfg(windows)]
fn open_named_pipe(name: &str) -> io::Result<Pipe> {
    use std::fs::OpenOptions;
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::HANDLE;
    use windows_sys::core::BOOL;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn SetNamedPipeHandleState(
            handle: HANDLE,
            mode: *const u32,
            count: *const u32,
            timeout: *const u32,
        ) -> BOOL;
    }
    // PIPE_NOWAIT with byte reads keeps both reads and writes bounded.
    const PIPE_NOWAIT: u32 = 1;
    let pipe = OpenOptions::new().read(true).write(true).open(name)?;
    let configured = unsafe {
        SetNamedPipeHandleState(
            pipe.as_raw_handle(),
            &PIPE_NOWAIT,
            std::ptr::null(),
            std::ptr::null(),
        )
    };
    if configured == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(pipe)
}

#[cfg(unix)]
type Pipe = std::os::unix::net::UnixStream;

#[cfg(unix)]
fn read_pipe(pipe: &mut Pipe, buffer: &mut [u8]) -> io::Result<usize> {
    pipe.read(buffer)
}

#[cfg(unix)]
fn connect_pipe() -> io::Result<Pipe> {
    for path in unix_socket_paths(|key| std::env::var_os(key)) {
        if let Ok(pipe) = Pipe::connect(path) {
            pipe.set_nonblocking(true)?;
            return Ok(pipe);
        }
    }
    Err(io::ErrorKind::NotFound.into())
}

#[cfg(any(unix, test))]
fn unix_socket_paths(
    env: impl FnMut(&str) -> Option<std::ffi::OsString>,
) -> impl Iterator<Item = std::path::PathBuf> {
    use std::path::PathBuf;

    ["XDG_RUNTIME_DIR", "TMPDIR", "TMP", "TEMP"]
        .into_iter()
        .filter_map(env)
        .map(PathBuf::from)
        .filter(|dir| dir.is_absolute())
        .chain([PathBuf::from("/tmp")])
        .flat_map(|dir| (0..10).map(move |index| dir.join(format!("discord-ipc-{index}"))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unix_discord_sockets_use_absolute_runtime_and_tmp_dirs() {
        use std::path::Path;

        let base = std::env::current_dir().unwrap();
        let runtime = base.join("runtime");
        let tmp = base.join("var/folders/discord/T");
        let paths: Vec<_> = unix_socket_paths(|key| match key {
            "XDG_RUNTIME_DIR" => Some(runtime.clone().into_os_string()),
            "TMPDIR" => Some(tmp.clone().into_os_string()),
            "TMP" => Some("relative".into()),
            "TEMP" => Some("".into()),
            _ => None,
        })
        .collect();
        assert_eq!(paths.len(), 30);
        assert_eq!(paths[0], runtime.join("discord-ipc-0"));
        assert_eq!(paths[10], tmp.join("discord-ipc-0"));
        assert_eq!(paths[19], tmp.join("discord-ipc-9"));
        assert_eq!(paths[29], Path::new("/tmp").join("discord-ipc-9"));
    }

    #[test]
    fn frames_survive_partial_and_combined_reads_and_reject_oversized_lengths() {
        let frame = encode_frame(HANDSHAKE, b"hello").unwrap();
        assert_eq!(&frame[..8], &[0, 0, 0, 0, 5, 0, 0, 0]);
        let mut input = frame[..10].to_vec();
        assert_eq!(decode_frame(&mut input).unwrap(), None);
        input.extend_from_slice(&frame[10..]);
        input.extend(encode_frame(PING, b"").unwrap());
        assert_eq!(
            decode_frame(&mut input).unwrap(),
            Some((HANDSHAKE, b"hello".to_vec()))
        );
        assert_eq!(decode_frame(&mut input).unwrap(), Some((PING, vec![])));
        assert!(input.is_empty());
        input.extend([0, 0, 0, 0, 1, 0, 1, 0]);
        assert!(decode_frame(&mut input).is_err());
    }

    #[test]
    fn activity_only_contains_safe_metadata_and_playback_timestamps() {
        let activity = Activity {
            title: "Song https://example.test/opaque-stream-path".into(),
            artist: "Artist".into(),
            album: "Album token=private-value".into(),
            cover_url: Some("https://cdn.example.test/cover.jpg".into()),
            start_ms: 1_700_000_000_250,
            duration_ms: Some(84_000),
        };
        let message = activity_message(7, Some(&activity));
        assert_eq!(message["cmd"], "SET_ACTIVITY");
        assert_eq!(message["nonce"], "7");
        let payload = &message["args"]["activity"];
        assert_eq!(payload["details"], "Song [redacted]");
        assert_eq!(payload["state"], "Artist · Album token=[redacted]");
        assert_eq!(payload["timestamps"]["start"], 1_700_000_000_u64);
        assert_eq!(payload["timestamps"]["end"], 1_700_000_084_u64);
        assert_eq!(
            payload["assets"]["large_image"],
            "https://cdn.example.test/cover.jpg"
        );
        assert_eq!(payload["assets"]["large_text"], "Album token=[redacted]");
        assert!(!message.to_string().contains("opaque-stream-path"));
        assert!(activity_message(8, None)["args"]["activity"].is_null());
    }

    #[test]
    fn activity_uses_fallback_asset_and_skips_radio_or_short_large_text() {
        let activity = Activity {
            title: "X".into(),
            artist: "RADIO · US".into(),
            album: "Radio".into(),
            cover_url: None,
            start_ms: 100_000,
            duration_ms: None,
        };
        let payload = activity.payload();
        assert_eq!(payload["assets"]["large_image"], FALLBACK_IMAGE);
        assert!(payload["assets"].get("large_text").is_none());
    }

    #[test]
    fn image_url_validation_and_cover_request_filtering() {
        assert!(is_valid_image_url("https://example.com/art.jpg"));
        assert!(!is_valid_image_url("http://example.com/art.jpg"));
        assert!(!is_valid_image_url("file:///C:/cover.png"));
        assert!(!is_valid_image_url("https://user:pass@example.com/art.jpg"));
        assert!(!is_valid_image_url(&format!(
            "https://example.com/{}",
            "a".repeat(250)
        )));

        let radio = Activity {
            title: "Nightride FM".into(),
            artist: "RADIO · US".into(),
            album: "Radio".into(),
            cover_url: None,
            start_ms: 0,
            duration_ms: None,
        };
        assert!(cover_request_for(&radio).is_none());

        let radio_song = Activity {
            title: "10 To 10".into(),
            artist: "Ro70, Roman Flügel".into(),
            album: "Radio".into(),
            cover_url: None,
            start_ms: 0,
            duration_ms: None,
        };
        let req = cover_request_for(&radio_song).unwrap();
        assert!(req.album.is_empty());
        assert_eq!(req.artist, "Ro70, Roman Flügel");
    }

    #[test]
    fn itunes_and_deezer_parsers_extract_valid_artwork() {
        let itunes = json!({
            "results": [
                {
                    "artistName": "Other Artist",
                    "trackName": "Other Track",
                    "artworkUrl100": "https://is1-ssl.mzstatic.com/image/thumb/wrong/100x100bb.jpg"
                },
                {
                    "artistName": "Roman Flügel",
                    "trackName": "10 To 10",
                    "artworkUrl100": "https://is1-ssl.mzstatic.com/image/thumb/right/100x100bb.jpg"
                }
            ]
        });
        assert_eq!(
            parse_itunes_cover_url(&itunes, "Ro70, Roman Flügel", "10 To 10", "")
                .map(|(_, u)| u)
                .as_deref(),
            Some("https://is1-ssl.mzstatic.com/image/thumb/right/600x600bb.jpg")
        );

        let deezer_song = json!({
            "data": [{
                "title": "10 To 10",
                "artist": { "name": "Roman Flügel" },
                "album": { "cover_big": "https://cdn-images.dzcdn.net/images/cover/abc/500x500.jpg" }
            }]
        });
        assert_eq!(
            parse_deezer_cover_url(&deezer_song, "Ro70, Roman Flügel", "10 To 10", "")
                .map(|(_, u)| u)
                .as_deref(),
            Some("https://cdn-images.dzcdn.net/images/cover/abc/500x500.jpg")
        );

        let deezer_album = json!({
            "data": [{
                "title": "Some Album",
                "artist": { "name": "Artist" },
                "cover_big": "https://cdn-images.dzcdn.net/images/cover/alb/500x500.jpg"
            }]
        });
        assert_eq!(
            parse_deezer_album_cover_url(&deezer_album, "Artist", "Some Album")
                .map(|(_, u)| u)
                .as_deref(),
            Some("https://cdn-images.dzcdn.net/images/cover/alb/500x500.jpg")
        );
    }

    #[test]
    fn clean_title_and_scoring_reject_false_positives_and_handle_dirty_tags() {
        assert_eq!(
            clean_title("09 Wait It Out-Allie Moss (Wish I Were Here)"),
            "Wait It Out-Allie Moss"
        );
        assert_eq!(clean_title("15 Miles - Original Mix"), "15 Miles - Original Mix");

        assert_eq!(
            score_song_match("Sandspider", "15 Miles", "Killingtime", "Sandspider", "Other Song", ""),
            0
        );
        assert_eq!(
            score_song_match("Artist A", "The Night", "", "Artist B", "The Day", ""),
            0
        );
        let exact_album = score_song_match(
            "Sandspider",
            "15 Miles",
            "Killingtime",
            "Sandspider",
            "15 Miles (Original Mix)",
            "Killingtime",
        );
        let wrong_album = score_song_match(
            "Sandspider",
            "15 Miles",
            "Killingtime",
            "Sandspider",
            "15 Miles",
            "Different Compilation",
        );
        assert!(exact_album > wrong_album);

        assert!(
            score_song_match(
                "MrCafferata5",
                "09 Wait It Out-Allie Moss (Wish I Were Here)",
                "",
                "Allie Moss",
                "Wait It Out",
                ""
            ) >= 180
        );
        assert!(
            score_song_match(
                "Ro70, Roman Flügel",
                "10 To 10",
                "",
                "Roman Flügel",
                "10 To 10",
                ""
            ) >= 260
        );
    }

    #[test]
    fn normalize_cover_url_upgrades_ytm_and_strips_ytimg_query() {
        assert_eq!(
            normalize_cover_url("https://lh3.googleusercontent.com/abc=w60-h60-l90-rj").as_deref(),
            Some("https://lh3.googleusercontent.com/abc=w544-h544-l90-rj")
        );
        assert_eq!(
            normalize_cover_url("https://i.ytimg.com/vi/xyz/hqdefault.jpg?sqp=-oaymwEx").as_deref(),
            Some("https://i.ytimg.com/vi/xyz/hqdefault.jpg")
        );
    }

    #[test]
    fn best_ytm_cover_selects_highest_scoring_track() {
        use crate::core::ytm::model::{YtmShelf, track};
        let page = YtmPage {
            shelves: vec![YtmShelf {
                title: "Songs".into(),
                items: vec![
                    track(
                        "11111111111",
                        "Unrelated Song".into(),
                        "Allie Moss".into(),
                        None,
                        Some("https://lh3.googleusercontent.com/wrong=w60-h60-l90-rj".into()),
                        None,
                    ),
                    track(
                        "22222222222",
                        "Wait It Out".into(),
                        "Allie Moss".into(),
                        None,
                        Some("https://lh3.googleusercontent.com/right=w60-h60-l90-rj".into()),
                        None,
                    ),
                ],
                continuation: None,
            }],
            ..YtmPage::default()
        };
        let cleaned = clean_title("09 Wait It Out-Allie Moss (Wish I Were Here)");
        let (_, url) = best_ytm_cover(&page, "MrCafferata5", &cleaned, "").unwrap();
        assert_eq!(url, "https://lh3.googleusercontent.com/right=w544-h544-l90-rj");
    }

    #[cfg(windows)]
    #[test]
    fn windows_pipe_handshakes_publishes_and_clears_on_disconnect() {
        use std::ffi::c_void;
        use std::os::windows::io::{AsRawHandle, FromRawHandle};
        use std::ptr::null_mut;
        use windows_sys::Win32::Foundation::{ERROR_PIPE_CONNECTED, HANDLE, INVALID_HANDLE_VALUE};
        use windows_sys::core::BOOL;

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CreateNamedPipeW(
                name: *const u16,
                open_mode: u32,
                pipe_mode: u32,
                max_instances: u32,
                out_size: u32,
                in_size: u32,
                timeout: u32,
                security: *mut c_void,
            ) -> HANDLE;
            fn ConnectNamedPipe(pipe: HANDLE, overlapped: *mut c_void) -> BOOL;
        }

        fn receive(pipe: &mut Pipe, expected_opcode: u32) -> Value {
            let mut header = [0; 8];
            pipe.read_exact(&mut header).unwrap();
            let size = u32::from_le_bytes(header[4..].try_into().unwrap()) as usize;
            assert!(size <= MAX_PAYLOAD);
            assert_eq!(
                u32::from_le_bytes(header[..4].try_into().unwrap()),
                expected_opcode
            );
            let mut payload = vec![0; size];
            pipe.read_exact(&mut payload).unwrap();
            serde_json::from_slice(&payload).unwrap()
        }

        let name = format!(
            r"\\.\pipe\music-cli-test-{}-{:x}",
            std::process::id(),
            rand::random::<u64>()
        );
        let wide: Vec<_> = name.encode_utf16().chain([0]).collect();
        let handle = unsafe { CreateNamedPipeW(wide.as_ptr(), 3, 0, 1, 4096, 4096, 0, null_mut()) };
        assert_ne!(
            handle,
            INVALID_HANDLE_VALUE,
            "{}",
            io::Error::last_os_error()
        );
        let mut server = unsafe { Pipe::from_raw_handle(handle) };
        let peer = std::thread::spawn(move || {
            if unsafe { ConnectNamedPipe(server.as_raw_handle(), null_mut()) } == 0 {
                assert_eq!(
                    io::Error::last_os_error().raw_os_error(),
                    Some(ERROR_PIPE_CONNECTED as i32)
                );
            }
            assert_eq!(
                receive(&mut server, HANDSHAKE),
                json!({"v": 1, "client_id": "123"})
            );
            send_json(
                &mut server,
                FRAME,
                &json!({"cmd": "DISPATCH", "evt": "READY"}),
            )
            .unwrap();
            assert_eq!(
                receive(&mut server, FRAME)["args"]["activity"]["details"],
                "Test song"
            );
            assert!(receive(&mut server, FRAME)["args"]["activity"].is_null());
        });

        let mut session = Session::open(open_named_pipe(&name).unwrap(), "123").unwrap();
        let activity = Activity {
            title: "Test song".into(),
            artist: "Test artist".into(),
            album: String::new(),
            cover_url: None,
            start_ms: 100_000,
            duration_ms: None,
        };
        while !session.ready {
            session.update(Some(&activity)).unwrap();
            std::thread::sleep(Duration::from_millis(5));
        }
        clear_connection(Some(session));
        peer.join().unwrap();
    }
}
