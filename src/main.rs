mod backend;
mod config;
mod db;
mod detect;
mod handlers;
#[cfg(test)]
mod inbound_tests;
mod pipeline;
mod protect;
mod render;
mod reports;
mod stats;
#[cfg(test)]
mod stored_db_tests;
#[cfg(test)]
mod tests;

use backend::*;
use config::*;
use detect::*;
use handlers::*;
use pipeline::*;
use protect::*;
use render::*;
use reports::*;
use stats::*;

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, LazyLock, RwLock,
    },
    time::{Duration, Instant, SystemTime},
};

use mxbot_common::{
    command::{Commands, Spec},
    config::{MatrixConfig, SecurityConfig},
    dispatch::{
        self, Call, Command, Edit, Event, InboundBuilder, Kind, Origin, Original, Redaction, Said,
        Undecryptable,
    },
    format::Message,
    ledger::{sqlite::SqliteStore, Ledger},
    live::{self, Given, Live},
    matrix_sdk,
    outbox::memory::MemoryStore,
    send::{self, SendKey},
    Bot,
};

use db::{Db, DbEventOutcome};

use anyhow::{Context, Result};
use futures_util::future::{join_all, BoxFuture, FutureExt};
use matrix_sdk::{
    ruma::{
        events::room::message::{
            FormattedBody, MessageFormat, MessageType, OriginalSyncRoomMessageEvent, Relation,
            RoomMessageEventContentWithoutRelation,
        },
        OwnedEventId, RoomId, UserId,
    },
    Room,
};
use serde::{Deserialize, Serialize};
use tokio::{
    fs,
    sync::{Mutex, Semaphore},
    time::{sleep, timeout},
};
use tracing::{debug, error, info, warn};

/// The translations of the bot's messages, in its database ([`db::TRANSLATIONS`]).
type Translations = Ledger<SqliteStore>;

/// The edits of translations ([`Ledger::edit`]).
type Edits = Live<Given, MemoryStore>;

/// The bot's ledger of translations over `db`.
fn translations(db: &Db) -> Translations {
    Ledger::new("translate", SqliteStore::on(db.common(), db::TRANSLATIONS))
}

#[derive(Clone)]
struct BotState {
    lt_url: String,
    lt_api_key: Option<String>,
    translation: TranslationConfig,
    room_translations: HashMap<String, RoomTranslationConfig>,
    http: reqwest::Client,
    bot: Bot,
    // Caps concurrent in-flight message handlers to bound task/connection growth.
    inflight: Arc<Semaphore>,
    // Caps translation requests to ltengine (the /detect fallback is not limited).
    lt_requests: Arc<Semaphore>,
    stats: Arc<Stats>,
    // Which message became which translation (`translations` in the database): edits,
    // redactions and duplicate-prevention go by it.
    ledger: Translations,
    // Edits of translations when their original is edited.
    edits: Edits,
    // Originals whose translation an edit took away: an edit back to text translates anew.
    taken_away: db::TakenAway,
    // Each sender's last reliably detected language per room, for short messages.
    sender_languages: SenderLanguages,
}

#[tokio::main]
async fn main() -> Result<()> {
    mxbot_common::health::check_if_asked();
    mxbot_common::logging::init("translate_bot");

    let config: Config =
        mxbot_common::config::load_toml(&mxbot_common::config::config_path_from_args())?;
    check_ignore_users(&config.translation, &config.room_translations)?;

    let store_path = mxbot_common::config::store_path_from_env();
    fs::create_dir_all(&store_path).await?;
    // Sibling file next to matrix-sdk's own store (matrix-sdk-*.sqlite3):
    // same directory, same volume, distinct name, no shared schema. Holds
    // durable dedup (translations) and best-effort event-outcome history,
    // both of which need to survive process/container restarts.
    let db = Db::open(&store_path.join("translate-bot.sqlite3"))
        .context("Failed to open translate-bot database")?;

    // Installs verification, invite and admin-console handling before the
    // first sync, so pending verification requests are not discarded.
    let bot = Bot::builder("translate-bot", env!("CARGO_PKG_VERSION"))
        .store_path(&store_path)
        .admin_help(
            "🌍 !translate status · stats · version\n🔍 !translate debug <event-id>\n🔁 !translate retry <event-id>",
        )
        .start(&config.matrix, &config.security)
        .await?;

    let backend_concurrency = config.translation.backend_concurrency.max(1);
    // Hard cap for any backend HTTP call; must never cut off a translation
    // that is still within the configured request_timeout_secs.
    let http_timeout = Duration::from_secs(config.translation.request_timeout_secs.max(300) + 30);

    let state = BotState {
        lt_url: config.libretranslate.url.trim_end_matches('/').to_owned(),
        lt_api_key: config.libretranslate.api_key,
        translation: config.translation,
        room_translations: config.room_translations,
        http: reqwest::Client::builder()
            .timeout(http_timeout)
            .build()
            .expect("failed to build HTTP client"),
        bot: bot.clone(),
        inflight: Arc::new(Semaphore::new(8)),
        lt_requests: Arc::new(Semaphore::new(backend_concurrency)),
        // the event-outcome history (`!translate debug`) is in `db` too
        stats: Arc::new(Stats::new(db.clone())),
        ledger: translations(&db),
        edits: Live::given("translation edits", bot.client.clone()),
        taken_away: db.taken_away(),
        sender_languages: Arc::new(std::sync::Mutex::new(HashMap::new())),
    };
    warn_about_backend_detection(&state.translation, &state.room_translations);

    // Probe ltengine reachability at startup so failures are visible in logs.
    info!("ltengine URL: {}", state.lt_url);
    // ltengine serves /health/ready (200 once the model is loaded, 503 while
    // it is still downloading/loading). Other LibreTranslate backends don't
    // have it, so fall back to /languages on 404.
    let ready_probe = state
        .http
        .get(format!("{}/health/ready", state.lt_url))
        .timeout(Duration::from_secs(10))
        .send()
        .await;
    let probe = match ready_probe {
        Ok(resp) if resp.status() == reqwest::StatusCode::NOT_FOUND => {
            state
                .http
                .get(format!("{}/languages", state.lt_url))
                .timeout(Duration::from_secs(10))
                .send()
                .await
        }
        other => other,
    };
    match probe {
        Ok(resp) if resp.status().is_success() => info!("ltengine ready at startup"),
        Ok(resp) if resp.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE => warn!(
            "ltengine reachable but its model is still loading: translations will be retried until it is ready"
        ),
        Ok(resp) => warn!(
            "ltengine returned {} at startup: translations may fail",
            resp.status()
        ),
        Err(e) => {
            warn!("ltengine not reachable at startup: {e}, translations will fail until it is up")
        }
    }

    // The pipeline starts before the first sync, which brings what came while the bot was down
    // (translated as far back as `catch_up_minutes`) and joins invites received meanwhile.
    // Catching up off: it starts after it, and nothing from then is translated.
    info!("Starting sync...");
    if state.translation.catch_up().is_some() {
        inbound(&state).start().await?;
        bot.initial_sync().await;
    } else {
        bot.initial_sync().await;
        inbound(&state).start().await?;
    }

    let stats = Arc::clone(&state.stats);
    bot.run_with(move || {
        stats.sync_reconnects.fetch_add(1, Ordering::Relaxed);
    })
    .await
}

/// What the bot receives (the admin console runs in the pipeline): its admin commands
/// ([`COMMANDS`]), messages and their edits (translation), redactions, and word of an event that cannot be read yet
/// (it comes to its handler once its key is there). What was sent while the bot was away, at
/// its start or in a gap of the sync, as far back as `catch_up_minutes`.
fn inbound(state: &BotState) -> InboundBuilder {
    let (commands, messages, edits, redactions, unreadable) = (
        state.clone(),
        state.clone(),
        state.clone(),
        state.clone(),
        state.clone(),
    );
    let mut builder = state.bot.inbound();
    if let Some(window) = state.translation.catch_up() {
        builder = builder.catch_up(window);
    }
    builder
        .commands(COMMANDS)
        .on_command(move |event: Event, command: Command| {
            handle_command(commands.clone(), event, command.call)
        })
        .on_message(move |event: Event, _: Said| handle_message(messages.clone(), event))
        .on_edit(move |event: Event, _: Edit| handle_message(edits.clone(), event))
        .on_redaction(move |event: Event, redaction: Redaction| {
            // Redactions take an inflight slot like messages.
            let state = redactions.clone();
            async move {
                let Some(redacted_id) = redaction.target else {
                    warn!("Redaction event has no `redacts` field, ignoring");
                    return dispatch::Outcome::Done;
                };
                let _permit = Arc::clone(&state.inflight).acquire_owned().await;
                handle_redaction(state, &event, redacted_id).await
            }
        })
        .on_undecryptable(move |event: Event, _: Undecryptable| {
            let state = unreadable.clone();
            async move {
                warn!(
                    "Unable to decrypt {} from {} in {}: translation waits for its key",
                    event.event_id,
                    event.sender,
                    event.room.room_id()
                );
                state.stats.decrypt_failures.fetch_add(1, Ordering::Relaxed);
                record_skip(
                    &state.stats,
                    &event.event_id,
                    event.room.room_id().as_str(),
                    Some(event.sender.as_str()),
                    "m.room.encrypted",
                    "n/a",
                    SkipReason::DecryptFailed,
                );
            }
        })
}

/// Rooms with a language the local detector does not know ask the backend's `/detect`.
fn warn_about_backend_detection(
    default: &TranslationConfig,
    room_translations: &HashMap<String, RoomTranslationConfig>,
) {
    let rooms = room_translations
        .iter()
        .filter_map(|(room, cfg)| Some((room.as_str(), cfg.langs.as_ref()?)));
    for (scope, langs) in std::iter::once(("[translation]", &default.langs)).chain(rooms) {
        let unknown = unsupported_langs(langs);
        if !unknown.is_empty() {
            warn!(
                "{scope}: languages {unknown:?} are unknown to the local language detection: \
                 detection there asks the backend"
            );
        }
    }
}
