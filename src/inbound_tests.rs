//! What reaches the translation and what the bot sends, against the mock homeserver and a
//! mock translation backend.

use super::*;
use mxbot_common::{
    matrix_sdk::ruma::{
        event_id, events::room::message::RoomMessageEventContentWithoutRelation,
        events::AnySyncTimelineEvent, serde::Raw, MilliSecondsSinceUnixEpoch, RoomId,
        TransactionId, UserId,
    },
    testing::{events, security, sync_timeline, wiremock, Homeserver, Sent},
};
use serde_json::{json, Value};

const ROOM: &str = "!house:example.org";
const ADMIN: &str = "@admin:example.org";
const ALICE: &str = "@alice:example.org";

const GERMAN: &str = "Hallo zusammen, wie geht es euch heute? Ich koche heute Abend eine Suppe.";
const GERMAN_EDITED: &str =
    "Hallo zusammen, wie geht es euch heute? Ich koche heute Abend einen Eintopf.";

/// A LibreTranslate backend that answers `[<target>] <text>`.
struct Echo;

impl wiremock::Respond for Echo {
    fn respond(&self, request: &wiremock::Request) -> wiremock::ResponseTemplate {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "translatedText": format!("[{}] {}", body["target"].as_str().unwrap(), body["q"].as_str().unwrap()),
        }))
    }
}

struct Bench {
    server: Homeserver,
    _backend: wiremock::MockServer,
    state: BotState,
    store: std::path::PathBuf,
}

impl Drop for Bench {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.store);
    }
}

fn room(id: &str) -> &RoomId {
    <&RoomId>::try_from(id).unwrap()
}

/// The bot in a room of German and English speakers, receiving as `main` does.
async fn translate_bot() -> Bench {
    let server = Homeserver::new().await;
    let store = std::env::temp_dir().join(format!("translate-inbound-{}", TransactionId::new()));
    let bot = server
        .start_bot(
            &store,
            &security(
                "admin_users = [\"@admin:example.org\"]\nallowed_rooms = \"all\"\n[admin_dm]\nrequire_encryption = false",
            ),
        )
        .await
        .unwrap();
    server.join(&bot, room(ROOM)).await;
    server.accept_sends().await;
    let backend = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/translate"))
        .respond_with(Echo)
        .mount(&backend)
        .await;
    let translation: TranslationConfig =
        toml::from_str("langs = [\"de\", \"en\"]\nmin_confidence = 0.0").unwrap();
    let db = Db::open_in_memory().unwrap();
    let state = BotState {
        lt_url: backend.uri(),
        lt_api_key: None,
        lt_requests: Arc::new(Semaphore::new(translation.backend_concurrency.max(1))),
        translation,
        room_translations: HashMap::new(),
        http: reqwest::Client::new(),
        bot,
        // a second back: the events' timestamps have milliseconds only
        startup_time: SystemTime::now() - Duration::from_secs(1),
        inflight: Arc::new(Semaphore::new(8)),
        stats: Arc::new(Stats::new(db.clone())),
        db,
        pending_translations: Arc::new(std::sync::Mutex::new(HashMap::new())),
        sender_languages: Arc::new(std::sync::Mutex::new(HashMap::new())),
    };
    install_handlers(&state);
    Bench {
        server,
        _backend: backend,
        state,
        store,
    }
}

impl Bench {
    /// `events` in the room, one sync, handled.
    async fn deliver(&self, events: Vec<Raw<AnySyncTimelineEvent>>) {
        sync_timeline(
            self.server.server(),
            &self.state.bot.client,
            room(ROOM),
            events,
        )
        .await;
        self.server.settle().await;
    }

    async fn sent(&self) -> Vec<Sent> {
        self.server.sent().await
    }
}

fn from(sender: &str) -> mxbot_common::testing::sdk_test::event_factory::EventFactory {
    events(room(ROOM), &UserId::parse(sender).unwrap())
}

/// The bot's messages as (first line, relation type, related event), and its redactions as
/// ("redact", -, redacted event).
fn described(sent: &[Sent]) -> Vec<(String, String, String)> {
    sent.iter()
        .map(|sent| match sent.event_type.as_str() {
            "m.room.redaction" => (
                "redact".to_owned(),
                "-".to_owned(),
                sent.redacts().unwrap_or("-").to_owned(),
            ),
            _ => (
                sent.first_line().to_owned(),
                sent.rel_type().unwrap_or("-").to_owned(),
                sent.relates_to().unwrap_or("-").to_owned(),
            ),
        })
        .collect()
}

fn line(first: &str, rel: &str, to: &str) -> (String, String, String) {
    (first.to_owned(), rel.to_owned(), to.to_owned())
}

#[tokio::test]
async fn what_is_translated_edited_and_taken_back_and_what_not() {
    let bench = translate_bot().await;
    let own = bench.state.bot.user_id.to_string();
    let alice = from(ALICE);
    let two_days_ago = from(ALICE)
        .server_ts(u64::from(MilliSecondsSinceUnixEpoch::now().0) - 2 * 24 * 3600 * 1000);
    let original = alice
        .text_msg(GERMAN)
        .event_id(event_id!("$de"))
        .into_raw_sync();
    bench
        .deliver(vec![
            original.clone(),
            from(&own)
                .text_msg(GERMAN)
                .event_id(event_id!("$own"))
                .into_raw_sync(),
            alice
                .notice(GERMAN)
                .event_id(event_id!("$notice"))
                .into_raw_sync(),
            alice
                .reaction(event_id!("$de"), "👍")
                .event_id(event_id!("$tap"))
                .into_raw_sync(),
            two_days_ago
                .text_msg(GERMAN)
                .event_id(event_id!("$old"))
                .into_raw_sync(),
            alice
                .text_msg("!translate version")
                .event_id(event_id!("$not-admin"))
                .into_raw_sync(),
            from(ADMIN)
                .text_msg("!translate version")
                .event_id(event_id!("$version"))
                .into_raw_sync(),
        ])
        .await;
    let sent = described(&bench.sent().await);
    let translation = format!("🇬🇧 [en] {GERMAN}");
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert!(
        sent.contains(&line(&translation, "m.thread", "$de")),
        "{sent:?}"
    );
    assert!(
        sent.iter()
            .any(|(first, _, _)| first.starts_with("🌍 translate-bot v")),
        "{sent:?}"
    );
    let translation_id = bench
        .state
        .db
        .lookup_translation("$de")
        .await
        .unwrap()
        .unwrap();

    // the same event once more is no second translation
    bench.deliver(vec![original]).await;
    assert_eq!(bench.sent().await.len(), 2);

    // an edit edits the translation, a redaction takes it back
    bench
        .deliver(vec![alice
            .text_msg(format!("* {GERMAN_EDITED}"))
            .edit(
                event_id!("$de"),
                RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
            )
            .event_id(event_id!("$edit"))
            .into_raw_sync()])
        .await;
    bench
        .deliver(vec![alice
            .redaction(event_id!("$de"))
            .event_id(event_id!("$gone"))
            .into_raw_sync()])
        .await;
    let sent = described(&bench.sent().await);
    assert_eq!(
        sent[2..],
        [
            line(
                &format!("* 🇬🇧 [en] {GERMAN_EDITED}"),
                "m.replace",
                &translation_id
            ),
            line("redact", "-", &translation_id),
        ]
    );
}

/// A message encrypted with a room key the bot never got.
fn undecryptable(event_id: &str) -> Raw<AnySyncTimelineEvent> {
    Raw::new(&json!({
        "type": "m.room.encrypted",
        "event_id": event_id,
        "sender": ALICE,
        "origin_server_ts": u64::from(MilliSecondsSinceUnixEpoch::now().0),
        "content": {
            "algorithm": "m.megolm.v1.aes-sha2",
            "ciphertext": "AwgAEnACgAkLmt6qF84IK++J7UDH2Za1YVchHyprqTqsg2yyOwAtHaZTwyNg37afzg8f3r9IsN9r4RNFg7MaZencUJe4qvELiDiopUjy5wYVDAtqdBzer5bWRD9ldxp1FLgbQvBcjkkywYjCsmsq6+hArLd9oAQZnGKn/qLsK+5uNX3PaWzDRC9wZPQvWYYPCTov3jCwXKTPsLKIiTrcCXDqMvnn8m+T3zF/I2zqxg158tnUwWWIw51UO",
            "device_id": "ALICEDEVICE",
            "sender_key": "nn4xsdoH3UoD5DNCs3Y3pFzbQfW3A5DzqB0ESmBoIEs",
            "session_id": "SessionTheBotNeverGot"
        }
    }))
    .unwrap()
    .cast_unchecked()
}

#[tokio::test]
async fn an_undecryptable_message_is_counted() {
    let bench = translate_bot().await;
    bench.deliver(vec![undecryptable("$secret")]).await;
    assert_eq!(
        bench.state.stats.decrypt_failures.load(Ordering::Relaxed),
        1
    );
    assert!(bench.sent().await.is_empty());
}
