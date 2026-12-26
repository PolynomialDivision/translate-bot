//! What reaches the translation and what the bot sends, against the mock homeserver and a
//! mock translation backend.

use super::*;
use mxbot_common::{
    matrix_sdk::ruma::{
        event_id, events::room::message::RoomMessageEventContentWithoutRelation,
        events::AnySyncTimelineEvent, serde::Raw, MilliSecondsSinceUnixEpoch, RoomId,
        TransactionId, UserId,
    },
    testing::{deliver, events, security, wiremock, Homeserver, Sent},
};
use serde_json::{json, Value};

const ROOM: &str = "!house:example.org";
const ADMIN: &str = "@admin:example.org";
const ALICE: &str = "@alice:example.org";

const GERMAN: &str = "Hallo zusammen, wie geht es euch heute? Ich koche heute Abend eine Suppe.";
const GERMAN_EDITED: &str =
    "Hallo zusammen, wie geht es euch heute? Ich koche heute Abend einen Eintopf.";

/// A LibreTranslate backend that answers `[<target>] <text>`, or 503 while it is down.
#[derive(Clone, Default)]
struct Echo(Arc<std::sync::atomic::AtomicBool>);

impl wiremock::Respond for Echo {
    fn respond(&self, request: &wiremock::Request) -> wiremock::ResponseTemplate {
        if self.0.load(Ordering::SeqCst) {
            return wiremock::ResponseTemplate::new(503);
        }
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "translatedText": format!("[{}] {}", body["target"].as_str().unwrap(), body["q"].as_str().unwrap()),
        }))
    }
}

struct Bench {
    server: Homeserver,
    _backend: wiremock::MockServer,
    backend_down: Arc<std::sync::atomic::AtomicBool>,
    state: BotState,
    inbound: mxbot_common::dispatch::Inbound,
    store: std::path::PathBuf,
    db: Db,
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
    translate_bot_started(SystemTime::now).await
}

/// [`translate_bot`], its pipeline going by `clock`.
async fn translate_bot_started(clock: impl Fn() -> SystemTime + Send + Sync + 'static) -> Bench {
    translate_bot_on(Db::open_in_memory().unwrap(), clock).await
}

/// [`translate_bot_started`] on the database `db`.
async fn translate_bot_on(db: Db, clock: impl Fn() -> SystemTime + Send + Sync + 'static) -> Bench {
    translate_bot_configured(db, clock, TRANSLATION).await
}

/// The bench's `[translation]`: German and English, every detection taken.
const TRANSLATION: &str = "langs = [\"de\", \"en\"]\nmin_confidence = 0.0\nmax_attempts = 1";

/// [`translate_bot_on`] with `translation` as its `[translation]`.
async fn translate_bot_configured(
    db: Db,
    clock: impl Fn() -> SystemTime + Send + Sync + 'static,
    translation: &str,
) -> Bench {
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
    let echo = Echo::default();
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/translate"))
        .respond_with(echo.clone())
        .mount(&backend)
        .await;
    let translation: TranslationConfig = toml::from_str(translation).unwrap();
    let state = BotState {
        lt_url: backend.uri(),
        lt_api_key: None,
        lt_requests: Arc::new(Semaphore::new(translation.backend_concurrency.max(1))),
        translation,
        room_translations: HashMap::new(),
        http: reqwest::Client::new(),
        edits: Live::given("translation edits", bot.client.clone()),
        taken_away: db.taken_away(),
        bot,
        inflight: Arc::new(Semaphore::new(8)),
        stats: Arc::new(Stats::new(db.clone())),
        ledger: translations(&db),
        sender_languages: Arc::new(std::sync::Mutex::new(HashMap::new())),
    };
    let inbound = inbound(&state).clock(clock).start().await.unwrap();
    Bench {
        server,
        _backend: backend,
        backend_down: echo.0,
        state,
        inbound,
        store,
        db,
    }
}

impl Bench {
    /// The bot started again on `db` with `translation` as its `[translation]`, on the same
    /// homeserver and account.
    async fn restarted(mut self, db: Db, translation: &str) -> Bench {
        self.inbound.abort();
        let client = self.state.bot.client.clone();
        self.state = BotState {
            translation: toml::from_str(translation).unwrap(),
            stats: Arc::new(Stats::new(db.clone())),
            ledger: translations(&db),
            edits: Live::given("translation edits", client),
            taken_away: db.taken_away(),
            ..self.state.clone()
        };
        self.inbound = inbound(&self.state).start().await.unwrap();
        self.db = db;
        self
    }

    /// `events` in the room, one sync, handled.
    /// The server serves them at `/event` afterwards, as a homeserver does.
    async fn deliver(&self, events: Vec<Raw<AnySyncTimelineEvent>>) {
        self.server
            .deliver(&self.state.bot.client, &self.inbound, room(ROOM), events)
            .await;
    }

    async fn sent(&self) -> Vec<Sent> {
        self.server.sent().await
    }

    /// The bot's translation of `original`, as its ledger has it.
    async fn translation_of(&self, original: &str) -> String {
        translation_of(&self.state.ledger, &original.try_into().unwrap())
            .await
            .unwrap()
            .unwrap()
            .to_string()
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
    // since catching up has a window (30 minutes): a message that reaches the bot two days
    // after it was sent is not translated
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
    let translation_id = bench.translation_of("$de").await;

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

#[tokio::test]
async fn an_edit_and_a_redaction_that_come_with_their_original_find_its_translation() {
    let bench = translate_bot().await;
    let alice = from(ALICE);
    let second = "Morgen früh fahre ich mit dem Fahrrad zum Markt und kaufe frisches Gemüse ein.";
    bench
        .deliver(vec![
            alice
                .text_msg(GERMAN)
                .event_id(event_id!("$de"))
                .into_raw_sync(),
            alice
                .text_msg(format!("* {GERMAN_EDITED}"))
                .edit(
                    event_id!("$de"),
                    RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
                )
                .event_id(event_id!("$edit"))
                .into_raw_sync(),
            alice
                .text_msg(second)
                .event_id(event_id!("$second"))
                .into_raw_sync(),
            alice
                .redaction(event_id!("$second"))
                .event_id(event_id!("$gone"))
                .into_raw_sync(),
        ])
        .await;
    let first = bench.translation_of("$de").await;
    // the third send (the server numbers them): the second message's translation
    let other = "$sent-3";
    let sent = described(&bench.sent().await);
    assert_eq!(
        sent,
        [
            line(&format!("🇬🇧 [en] {GERMAN}"), "m.thread", "$de"),
            line(&format!("* 🇬🇧 [en] {GERMAN_EDITED}"), "m.replace", &first),
            line(&format!("🇬🇧 [en] {second}"), "m.thread", "$second"),
            line("redact", "-", other),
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

#[tokio::test]
async fn a_redaction_that_names_its_target_only_in_the_content_takes_the_translation_back() {
    let bench = translate_bot().await;
    bench
        .deliver(vec![from(ALICE)
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    let translation_id = bench.translation_of("$de").await;
    // room version 11 and later: `redacts` in the content, none at the top
    let redaction = Raw::new(&json!({
        "type": "m.room.redaction",
        "event_id": "$gone",
        "sender": ALICE,
        "origin_server_ts": u64::from(MilliSecondsSinceUnixEpoch::now().0),
        "content": {"redacts": "$de"},
    }))
    .unwrap()
    .cast_unchecked();
    bench.deliver(vec![redaction]).await;
    assert_eq!(
        described(&bench.sent().await)[1..],
        [line("redact", "-", &translation_id)]
    );
}

#[tokio::test]
async fn a_message_the_backend_failed_is_translated_five_minutes_later_also_after_a_restart() {
    let bench = translate_bot().await;
    bench.backend_down.store(true, Ordering::SeqCst);
    bench
        .deliver(vec![from(ALICE)
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    assert!(bench.sent().await.is_empty());

    // the bot ends and starts again 6 minutes later; the backend is back
    bench.inbound.abort();
    bench.backend_down.store(false, Ordering::SeqCst);
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path_regex(r"/rooms/[^/]+/event/"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "type": "m.room.message",
            "event_id": "$de",
            "room_id": ROOM,
            "sender": ALICE,
            "origin_server_ts": u64::from(MilliSecondsSinceUnixEpoch::now().0),
            "content": {"msgtype": "m.text", "body": GERMAN},
        })))
        .mount(bench.server.server().server())
        .await;
    let later = inbound(&bench.state)
        .clock(|| SystemTime::now() + Duration::from_secs(6 * 60))
        .start()
        .await
        .unwrap();
    later.settled().await;
    assert_eq!(
        described(&bench.sent().await),
        [line(&format!("🇬🇧 [en] {GERMAN}"), "m.thread", "$de")]
    );
    assert_eq!(bench.state.stats.late_retries.load(Ordering::Relaxed), 1);
    assert_eq!(
        bench
            .state
            .stats
            .late_retries_succeeded
            .load(Ordering::Relaxed),
        1
    );
}

/// The author corrects the message while the backend is down: the edit finds no translation
/// to edit, and the try five minutes later translates the message as it reads then, not as it
/// was first sent.
#[tokio::test]
async fn a_message_edited_while_it_waited_for_the_backend_is_translated_as_it_reads_now() {
    mxbot_common::testing::quick_retries();
    let bench = translate_bot().await;
    bench.backend_down.store(true, Ordering::SeqCst);
    bench
        .deliver(vec![from(ALICE)
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    bench
        .deliver(vec![edit_of_de(
            "$edit",
            RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
        )])
        .await;
    assert!(bench.sent().await.is_empty());

    bench.backend_down.store(false, Ordering::SeqCst);
    serves_event(&bench, "$de", german("$de")).await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path_regex(
            r"/relations/[^/]+/m\.replace",
        ))
        .respond_with(
            wiremock::ResponseTemplate::new(200).set_body_json(json!({"chunk": [{
                "type": "m.room.message",
                "event_id": "$edit",
                "room_id": ROOM,
                "sender": ALICE,
                "origin_server_ts": u64::from(MilliSecondsSinceUnixEpoch::now().0),
                "content": {
                    "msgtype": "m.text",
                    "body": format!("* {GERMAN_EDITED}"),
                    "m.new_content": {"msgtype": "m.text", "body": GERMAN_EDITED},
                    "m.relates_to": {"rel_type": "m.replace", "event_id": "$de"},
                },
            }]})),
        )
        .mount(bench.server.server().server())
        .await;
    later(&bench, 6).await;
    assert_eq!(
        described(&bench.sent().await),
        [line(&format!("🇬🇧 [en] {GERMAN_EDITED}"), "m.thread", "$de")]
    );
    assert!(!bench.translation_of("$de").await.is_empty());
}

/// The server answers `/event` for `id` with `event` (sent now unless it says).
async fn serves_event(bench: &Bench, id: &str, event: Value) {
    let escaped = regex_lite_escape(id.trim_start_matches('$'));
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path_regex(format!(
            r"/rooms/[^/]+/event/(%24|\$){escaped}$"
        )))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(event))
        .mount(bench.server.server().server())
        .await;
}

fn regex_lite_escape(text: &str) -> String {
    text.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_string()
            } else {
                format!("\\{c}")
            }
        })
        .collect()
}

fn german(id: &str) -> Value {
    json!({
        "type": "m.room.message",
        "event_id": id,
        "room_id": ROOM,
        "sender": ALICE,
        "origin_server_ts": u64::from(MilliSecondsSinceUnixEpoch::now().0),
        "content": {"msgtype": "m.text", "body": GERMAN},
    })
}

#[tokio::test]
async fn translate_retry_answers_and_translates_what_was_not_translated() {
    let bench = translate_bot().await;
    bench
        .deliver(vec![from(ALICE)
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    let translation_id = bench.translation_of("$de").await;
    serves_event(&bench, "$missed", german("$missed")).await;
    serves_event(
        &bench,
        "$tap",
        json!({
            "type": "m.reaction",
            "event_id": "$tap",
            "room_id": ROOM,
            "sender": ALICE,
            "origin_server_ts": u64::from(MilliSecondsSinceUnixEpoch::now().0),
            "content": {"m.relates_to": {"rel_type": "m.annotation", "event_id": "$de", "key": "👍"}},
        }),
    )
    .await;
    let mut secret: Value = undecryptable("$secret").deserialize_as().unwrap();
    secret["room_id"] = json!(ROOM);
    serves_event(&bench, "$secret", secret).await;
    let admin = from(ADMIN);
    let retry = |n: &str, arg: &str| {
        admin
            .text_msg(format!("!translate retry {arg}").trim_end())
            .event_id(
                <&mxbot_common::matrix_sdk::ruma::EventId>::try_from(
                    format!("$retry-{n}").as_str(),
                )
                .unwrap(),
            )
            .into_raw_sync()
    };
    for (n, arg) in [
        ("usage", ""),
        ("invalid", "nope"),
        ("done", "$de"),
        ("missed", "$missed"),
        ("unknown", "$nowhere"),
        ("tap", "$tap"),
        ("secret", "$secret"),
    ] {
        bench.deliver(vec![retry(n, arg)]).await;
    }
    let mut answers: Vec<String> = bench
        .sent()
        .await
        .iter()
        .skip(1)
        .map(|sent| sent.body().to_owned())
        .collect();
    answers.sort();
    let expected_prefixes = [
        format!("✅ $de was already translated as {translation_id}.\n✏️ Edit the original message to force a new translation."),
        "❌ $tap is not a room message: ".to_owned(),
        "❌ 'nope' is not a valid event ID: ".to_owned(),
        "❌ Could not fetch $nowhere: ".to_owned(),
        "💡 Usage: !translate retry <event-id>".to_owned(),
        "🔁 Retried $missed.\n🔍 Run !translate debug $missed for the outcome.".to_owned(),
        "🔒 $secret is still not decryptable. I have no key for it.".to_owned(),
        format!("🇬🇧 [en] {GERMAN}"),
    ];
    assert_eq!(answers.len(), expected_prefixes.len(), "{answers:?}");
    for want in &expected_prefixes {
        assert!(
            answers.iter().any(|got| got.starts_with(want.as_str())),
            "{want:?} not in {answers:?}"
        );
    }
    // the translation of the missed message answers it
    assert!(described(&bench.sent().await).contains(&line(
        &format!("🇬🇧 [en] {GERMAN}"),
        "m.thread",
        "$missed"
    )));
}

#[tokio::test]
async fn what_came_while_the_bot_was_away_is_translated_once_within_the_window() {
    // the bot ran an hour ago, stopped, and starts again now
    let an_hour_ago = SystemTime::now() - Duration::from_secs(3600);
    let bench = translate_bot_started(move || an_hour_ago).await;
    let now = u64::from(MilliSecondsSinceUnixEpoch::now().0);
    let at = |minutes_ago: u64| from(ALICE).server_ts(now - minutes_ago * 60_000);
    let translated = || {
        at(60)
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()
    };
    bench.deliver(vec![translated()]).await;

    bench.inbound.abort();
    let restarted = inbound(&bench.state).start().await.unwrap();
    // its first sync: what came meanwhile, the translated one again among it
    deliver(
        bench.server.server(),
        &bench.state.bot.client,
        &restarted,
        room(ROOM),
        vec![
            translated(),
            at(50)
                .text_msg(GERMAN)
                .event_id(event_id!("$stale"))
                .into_raw_sync(),
            at(10)
                .text_msg(GERMAN)
                .event_id(event_id!("$recent"))
                .into_raw_sync(),
        ],
    )
    .await;

    // a gap in the sync: read back as far as the window, twice
    let gap: Vec<Value> = [
        at(5)
            .text_msg(GERMAN_EDITED)
            .event_id(event_id!("$gap"))
            .into_raw_timeline(),
        at(40)
            .text_msg(GERMAN)
            .event_id(event_id!("$gap-too-old"))
            .into_raw_timeline(),
    ]
    .iter()
    .map(|event| serde_json::to_value(event).unwrap())
    .collect();
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path_regex(r"/rooms/[^/]+/messages$"))
        .and(wiremock::matchers::query_param("from", "before-the-gap"))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .set_body_json(json!({"start": "before-the-gap", "chunk": gap})),
        )
        .mount(bench.server.server().server())
        .await;
    for _ in 0..2 {
        mxbot_common::testing::deliver_after_gap(
            bench.server.server(),
            &bench.state.bot.client,
            &restarted,
            room(ROOM),
            "before-the-gap",
            vec![],
        )
        .await;
    }
    assert_eq!(
        described(&bench.sent().await),
        [
            line(&format!("🇬🇧 [en] {GERMAN}"), "m.thread", "$de"),
            line(&format!("🇬🇧 [en] {GERMAN}"), "m.thread", "$recent"),
            line(&format!("🇬🇧 [en] {GERMAN_EDITED}"), "m.thread", "$gap"),
        ]
    );
}

/// What each spelling of a `!translate` command gets (the first line of each message the bot
/// sends), from a resident and from an admin, through the pipeline.
#[tokio::test]
async fn every_command_and_its_misspellings_get_the_same_answer() {
    let bench = translate_bot().await;
    let corpus: &[&str] = &[
        "!translate",
        "!translate ",
        " !translate version ",
        "!translate status",
        "!translate  status",
        "!translate status extra",
        "!translate\tstatus",
        "!translate\nversion",
        "!Translate version",
        "!TRANSLATE version",
        "!translate Version",
        "!translate stats",
        "!translate version",
        "!translate version now",
        "!translate debug",
        "!translate debug $nothing",
        "!translate retry",
        "!translate bogus",
        "!translate help",
        "!translatefoo",
        "!translate-version",
        "> <@a:x> hi\n\n!translate version",
        "!help",
    ];
    let mut got = Vec::new();
    for (n, body) in corpus.iter().enumerate() {
        for (who, sender) in [("resident", ALICE), ("admin", ADMIN)] {
            let before = bench.sent().await.len();
            bench
                .deliver(vec![from(sender)
                    .text_msg(*body)
                    .event_id(OwnedEventId::try_from(format!("$c{n}{who}")).unwrap())
                    .into_raw_sync()])
                .await;
            let sent = bench.sent().await;
            let answer = sent[before..]
                .iter()
                .map(|s| match s.first_line() {
                    // the build's version and commit
                    line if line.starts_with("🌍 translate-bot v") => {
                        "🌍 translate-bot v…".to_owned()
                    }
                    line => line.to_owned(),
                })
                .collect::<Vec<_>>()
                .join(" | ");
            got.push(format!("{who} {body:?} => {answer}"));
        }
    }
    let want: &[&str] = &[
        r##"resident "!translate" => "##,
        r##"admin "!translate" => 🌍 !translate commands"##,
        r##"resident "!translate " => "##,
        r##"admin "!translate " => 🌍 !translate commands"##,
        r##"resident " !translate version " => "##,
        r##"admin " !translate version " => 🌍 translate-bot v…"##,
        r##"resident "!translate status" => "##,
        r##"admin "!translate status" => 🌍 translate-bot v…"##,
        r##"resident "!translate  status" => "##,
        r##"admin "!translate  status" => 🌍 translate-bot v…"##,
        r##"resident "!translate status extra" => "##,
        r##"admin "!translate status extra" => 🌍 translate-bot v…"##,
        // any whitespace after `!translate` makes it the command (it was translated)
        r##"resident "!translate\tstatus" => "##,
        r##"admin "!translate\tstatus" => 🌍 translate-bot v…"##,
        r##"resident "!translate\nversion" => "##,
        r##"admin "!translate\nversion" => 🌍 translate-bot v…"##,
        r##"resident "!Translate version" => 🇬🇧 [en] !Translate version"##,
        r##"admin "!Translate version" => 🇬🇧 [en] !Translate version"##,
        r##"resident "!TRANSLATE version" => 🇬🇧 [en] !TRANSLATE version"##,
        r##"admin "!TRANSLATE version" => 🇬🇧 [en] !TRANSLATE version"##,
        r##"resident "!translate Version" => "##,
        r##"admin "!translate Version" => 🌍 !translate commands"##,
        r##"resident "!translate stats" => "##,
        r##"admin "!translate stats" => 📊 Translation stats"##,
        r##"resident "!translate version" => "##,
        r##"admin "!translate version" => 🌍 translate-bot v…"##,
        r##"resident "!translate version now" => "##,
        r##"admin "!translate version now" => 🌍 translate-bot v…"##,
        r##"resident "!translate debug" => "##,
        r##"admin "!translate debug" => 💡 Usage: !translate debug <event-id>"##,
        r##"resident "!translate debug $nothing" => "##,
        r##"admin "!translate debug $nothing" => 🤷 No record for $nothing."##,
        r##"resident "!translate retry" => "##,
        r##"admin "!translate retry" => 💡 Usage: !translate retry <event-id>"##,
        r##"resident "!translate bogus" => "##,
        r##"admin "!translate bogus" => 🌍 !translate commands"##,
        r##"resident "!translate help" => "##,
        r##"admin "!translate help" => 🌍 !translate commands"##,
        r##"resident "!translatefoo" => 🇩🇪 [de] !translatefoo"##,
        r##"admin "!translatefoo" => 🇩🇪 [de] !translatefoo"##,
        r##"resident "!translate-version" => 🇬🇧 [en] !translate-version"##,
        r##"admin "!translate-version" => 🇬🇧 [en] !translate-version"##,
        r##"resident "> <@a:x> hi\n\n!translate version" => 🇬🇧 [en] !translate version"##,
        r##"admin "> <@a:x> hi\n\n!translate version" => 🇬🇧 [en] !translate version"##,
        r##"resident "!help" => 🇩🇪 [de] !help"##,
        r##"admin "!help" => 🇩🇪 [de] !help"##,
    ];
    assert_eq!(got, want);
}

/// A database as the image before the ledger left it: `$de` translated as `$translation-before`.
fn database_before_the_ledger(path: &std::path::Path) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(
        "CREATE TABLE translations (
            original_event_id TEXT PRIMARY KEY,
            bot_event_id       TEXT NOT NULL,
            room_id            TEXT NOT NULL,
            created_at         INTEGER NOT NULL
        );
        CREATE INDEX idx_translations_created_at ON translations(created_at);",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO translations VALUES ('$de', '$translation-before', ?1, ?2)",
        rusqlite::params![ROOM, db::now_secs() - 3600],
    )
    .unwrap();
}

#[tokio::test]
async fn a_translation_from_before_the_update_is_edited_and_taken_back() {
    let store = std::env::temp_dir().join(format!("translate-before-{}", TransactionId::new()));
    std::fs::create_dir_all(&store).unwrap();
    let path = store.join("translate-bot.sqlite3");
    database_before_the_ledger(&path);
    let bench = translate_bot_on(Db::open(&path).unwrap(), SystemTime::now).await;
    let alice = from(ALICE);

    // the original once more (delivered again) is no second translation
    bench
        .deliver(vec![alice
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    // a retry by hand says it was translated
    bench
        .deliver(vec![from(ADMIN)
            .text_msg("!translate retry $de")
            .event_id(event_id!("$retry"))
            .into_raw_sync()])
        .await;
    // an edit edits that translation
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
    // a redaction takes it back, a second one does nothing
    for gone in [event_id!("$gone"), event_id!("$gone-again")] {
        bench
            .deliver(vec![alice
                .redaction(event_id!("$de"))
                .event_id(gone)
                .into_raw_sync()])
            .await;
    }
    let sent = bench.sent().await;
    assert_eq!(
        described(&sent),
        [
            line(
                "✅ $de was already translated as $translation-before.",
                "-",
                "-"
            ),
            line(
                &format!("* 🇬🇧 [en] {GERMAN_EDITED}"),
                "m.replace",
                "$translation-before"
            ),
            line("redact", "-", "$translation-before"),
        ]
    );
    // the edit notifies nobody and keeps the translation's form
    assert_eq!(sent[1].content["m.mentions"], json!({}));
    assert_eq!(sent[1].content["m.new_content"]["m.mentions"], json!({}));
    assert_eq!(sent[1].content["msgtype"], "m.text");
    let _ = std::fs::remove_dir_all(&store);
}

#[tokio::test]
async fn an_edit_that_leaves_the_translation_as_it_is_edits_nothing() {
    let bench = translate_bot().await;
    let alice = from(ALICE);
    bench
        .deliver(vec![alice
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    let translation = bench.translation_of("$de").await;
    let edit = |id: &str| {
        alice
            .text_msg(format!("* {GERMAN_EDITED}"))
            .edit(
                event_id!("$de"),
                RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
            )
            .event_id(<&mxbot_common::matrix_sdk::ruma::EventId>::try_from(id).unwrap())
            .into_raw_sync()
    };
    // the same new text twice: the translation is edited once
    bench.deliver(vec![edit("$edit")]).await;
    bench.deliver(vec![edit("$edit-again")]).await;
    assert_eq!(
        described(&bench.sent().await)[1..],
        [line(
            &format!("* 🇬🇧 [en] {GERMAN_EDITED}"),
            "m.replace",
            &translation
        )]
    );
}

#[tokio::test]
async fn an_edit_or_a_redaction_in_another_room_leaves_the_translation_alone() {
    const OTHER: &str = "!other:example.org";
    let bench = translate_bot().await;
    bench.server.join(&bench.state.bot, room(OTHER)).await;
    bench
        .deliver(vec![from(ALICE)
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    let elsewhere = events(room(OTHER), &UserId::parse(ALICE).unwrap());
    deliver(
        bench.server.server(),
        &bench.state.bot.client,
        &bench.inbound,
        room(OTHER),
        vec![
            elsewhere
                .text_msg(format!("* {GERMAN_EDITED}"))
                .edit(
                    event_id!("$de"),
                    RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
                )
                .event_id(event_id!("$edit-elsewhere"))
                .into_raw_sync(),
            elsewhere
                .redaction(event_id!("$de"))
                .event_id(event_id!("$gone-elsewhere"))
                .into_raw_sync(),
        ],
    )
    .await;
    let sent = bench.sent().await;
    // the translation only, nothing in either room after it
    assert_eq!(sent.len(), 1, "{:?}", described(&sent));
    assert_eq!(bench.translation_of("$de").await, "$sent-1");
}

/// Alice's message `$de`, its edit `id` to `content`.
fn edit_of_de(
    id: &str,
    content: RoomMessageEventContentWithoutRelation,
) -> Raw<AnySyncTimelineEvent> {
    from(ALICE)
        .text_msg(format!("* {}", content.msgtype.body()))
        .edit(event_id!("$de"), content)
        .event_id(<&mxbot_common::matrix_sdk::ruma::EventId>::try_from(id).unwrap())
        .into_raw_sync()
}

/// `!translate retry $de` from the admin, as event `id`.
fn retry_de(id: &str) -> Raw<AnySyncTimelineEvent> {
    from(ADMIN)
        .text_msg("!translate retry $de")
        .event_id(<&mxbot_common::matrix_sdk::ruma::EventId>::try_from(id).unwrap())
        .into_raw_sync()
}

/// The bot with `$de` translated and the translation taken away again by an edit that left
/// nothing to translate; the server answers `/event` for `$de` and for what the bot sent.
async fn translation_taken_away() -> (Bench, String) {
    let bench = translate_bot().await;
    bench.server.serves_what_it_made().await;
    serves_event(&bench, "$de", german("$de")).await;
    bench
        .deliver(vec![from(ALICE)
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    let first = bench.translation_of("$de").await;
    bench
        .deliver(vec![edit_of_de(
            "$emptied",
            RoomMessageEventContentWithoutRelation::text_plain(" "),
        )])
        .await;
    assert_eq!(
        described(&bench.sent().await)[1..],
        [line("redact", "-", &first)]
    );
    (bench, first)
}

#[tokio::test]
async fn a_translation_taken_away_by_an_edit_is_made_anew_by_translate_retry() {
    let (bench, first) = translation_taken_away().await;
    bench.deliver(vec![retry_de("$retry")]).await;
    bench.server.settle().await;
    let again = bench.translation_of("$de").await;
    assert_ne!(again, first, "the translation taken away is no translation");
    let sent = described(&bench.sent().await);
    assert!(
        sent.contains(&line(&format!("🇬🇧 [en] {GERMAN}"), "m.thread", "$de")),
        "{sent:?}"
    );
    assert!(
        sent.iter().any(|(first, _, _)| first == "🔁 Retried $de."),
        "{sent:?}"
    );
    // the new translation is there, not redacted
    let shown = bench
        .state
        .bot
        .client
        .get_room(room(ROOM))
        .unwrap()
        .event(
            <&mxbot_common::matrix_sdk::ruma::EventId>::try_from(again.as_str()).unwrap(),
            None,
        )
        .await
        .unwrap();
    let shown: Value = shown.raw().deserialize_as_unchecked().unwrap();
    assert!(shown["unsigned"]["redacted_because"].is_null(), "{shown}");
    assert_eq!(shown["content"]["body"], format!("🇬🇧 [en] {GERMAN}"));
}

#[tokio::test]
async fn a_restart_between_sending_a_translation_anew_and_keeping_it_makes_no_second_one() {
    let (bench, _) = translation_taken_away().await;
    bench.deliver(vec![retry_de("$retry")]).await;
    bench.server.settle().await;
    let again = bench.translation_of("$de").await;
    // as if the bot stopped after the send and before it kept the translation
    bench.state.ledger.forget("$de").await.unwrap();
    bench.deliver(vec![retry_de("$retry-after-restart")]).await;
    bench.server.settle().await;
    assert_eq!(bench.translation_of("$de").await, again);
}

/// What the server made of the bot's sends after the first `n`, described: a transaction sent
/// again (the server answers with the event it made the first time) counts once.
async fn made_after(bench: &Bench, n: usize) -> Vec<(String, String, String)> {
    let requests = bench
        .server
        .server()
        .server()
        .received_requests()
        .await
        .unwrap_or_default();
    let mut seen = std::collections::HashSet::new();
    // in the order of `sent`: its sends and redactions
    let made: Vec<Sent> = requests
        .iter()
        .filter(|r| {
            r.method.as_str() == "PUT"
                && (r.url.path().contains("/send/") || r.url.path().contains("/redact/"))
        })
        .zip(bench.sent().await)
        .filter(|(request, _)| seen.insert(request.url.path().to_owned()))
        .map(|(_, sent)| sent)
        .collect();
    described(&made)[n..].to_vec()
}

#[tokio::test]
async fn a_translation_taken_away_by_an_edit_is_made_anew_once_by_an_edit_back_to_text() {
    let (bench, first) = translation_taken_away().await;
    bench
        .deliver(vec![edit_of_de(
            "$text-again",
            RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
        )])
        .await;
    // a new translation of the edited text, in the original's thread, as a new message
    assert_eq!(
        made_after(&bench, 2).await,
        [line(&format!("🇬🇧 [en] {GERMAN_EDITED}"), "m.thread", "$de")]
    );
    let again = bench.translation_of("$de").await;
    assert_ne!(again, first, "the translation taken away is no translation");
    let shown = bench
        .state
        .bot
        .client
        .get_room(room(ROOM))
        .unwrap()
        .event(
            <&mxbot_common::matrix_sdk::ruma::EventId>::try_from(again.as_str()).unwrap(),
            None,
        )
        .await
        .unwrap();
    let shown: Value = shown.raw().deserialize_as_unchecked().unwrap();
    assert!(shown["unsigned"]["redacted_because"].is_null(), "{shown}");

    // the same edit once more is no second translation, a later edit edits this one
    bench
        .deliver(vec![edit_of_de(
            "$text-again",
            RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
        )])
        .await;
    bench
        .deliver(vec![edit_of_de(
            "$text-later",
            RoomMessageEventContentWithoutRelation::text_plain(GERMAN),
        )])
        .await;
    assert_eq!(
        made_after(&bench, 3).await,
        [line(&format!("* 🇬🇧 [en] {GERMAN}"), "m.replace", &again)]
    );
}

/// `$de` translated and the translation taken away by an edit, then the bot restarted on the same
/// database with `translation` as its `[translation]`; the server answers `/event` for `$de` and
/// for what the bot sent.
async fn taken_away_then_restarted(translation: &str) -> (Bench, crate::stored_db_tests::TempDir) {
    let dir = crate::stored_db_tests::TempDir::new();
    let path = dir.0.join("translate-bot.sqlite3");
    let bench = translate_bot_on(Db::open(&path).unwrap(), SystemTime::now).await;
    bench.server.serves_what_it_made().await;
    serves_event(&bench, "$de", german("$de")).await;
    bench
        .deliver(vec![from(ALICE)
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    bench
        .deliver(vec![edit_of_de(
            "$emptied",
            RoomMessageEventContentWithoutRelation::text_plain(" "),
        )])
        .await;
    assert_eq!(made_after(&bench, 1).await[0].0, "redact");
    let bench = bench.restarted(Db::open(&path).unwrap(), translation).await;
    (bench, dir)
}

#[tokio::test]
async fn a_restart_between_translating_an_edit_back_anew_and_keeping_it_makes_no_second_one() {
    let (bench, _) = translation_taken_away().await;
    bench
        .deliver(vec![edit_of_de(
            "$text-again",
            RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
        )])
        .await;
    let again = bench.translation_of("$de").await;
    // as if the bot stopped after the send, before it kept the translation and let the mark go
    bench.state.ledger.forget("$de").await.unwrap();
    bench
        .db
        .common()
        .with(|conn| {
            Ok(conn.execute(
                "INSERT INTO taken_away VALUES ('$de', ?1, ?2)",
                rusqlite::params![ROOM, crate::db::now_secs()],
            )?)
        })
        .unwrap();
    bench
        .deliver(vec![edit_of_de(
            "$text-again-after-the-restart",
            RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
        )])
        .await;
    assert_eq!(made_after(&bench, 3).await, []);
    assert_eq!(bench.translation_of("$de").await, again);
}

#[tokio::test]
async fn an_edit_of_a_message_never_translated_is_not_translated() {
    let bench = translate_bot().await;
    bench.server.serves_what_it_made().await;
    let mut blank = german("$blank");
    blank["content"]["body"] = json!(" ");
    serves_event(&bench, "$blank", blank).await;
    let alice = from(ALICE);
    bench
        .deliver(vec![alice
            .text_msg(" ")
            .event_id(event_id!("$blank"))
            .into_raw_sync()])
        .await;
    bench
        .deliver(vec![alice
            .text_msg(format!("* {GERMAN}"))
            .edit(
                event_id!("$blank"),
                RoomMessageEventContentWithoutRelation::text_plain(GERMAN),
            )
            .event_id(event_id!("$text-now"))
            .into_raw_sync()])
        .await;
    assert_eq!(made_after(&bench, 0).await, []);
}

#[tokio::test]
async fn an_edit_back_elsewhere_by_another_or_too_late_is_not_translated() {
    const OTHER: &str = "!other:example.org";
    let (bench, _) = translation_taken_away().await;
    bench.server.join(&bench.state.bot, room(OTHER)).await;
    // in another room, naming the original
    deliver(
        bench.server.server(),
        &bench.state.bot.client,
        &bench.inbound,
        room(OTHER),
        vec![events(room(OTHER), &UserId::parse(ALICE).unwrap())
            .text_msg(format!("* {GERMAN_EDITED}"))
            .edit(
                event_id!("$de"),
                RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
            )
            .event_id(event_id!("$edit-elsewhere"))
            .into_raw_sync()],
    )
    .await;
    // by someone else than its sender
    bench
        .deliver(vec![from("@bob:example.org")
            .text_msg(format!("* {GERMAN_EDITED}"))
            .edit(
                event_id!("$de"),
                RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
            )
            .event_id(event_id!("$edit-by-bob"))
            .into_raw_sync()])
        .await;
    // reaching the bot two days after it was sent
    bench
        .deliver(vec![from(ALICE)
            .server_ts(u64::from(MilliSecondsSinceUnixEpoch::now().0) - 2 * 24 * 3600 * 1000)
            .text_msg(format!("* {GERMAN_EDITED}"))
            .edit(
                event_id!("$de"),
                RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
            )
            .event_id(event_id!("$edit-of-old"))
            .into_raw_sync()])
        .await;
    assert_eq!(made_after(&bench, 2).await, []);

    // an edit back by its sender, here and now, is translated
    bench
        .deliver(vec![edit_of_de(
            "$text-again",
            RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
        )])
        .await;
    assert_eq!(
        made_after(&bench, 2).await,
        [line(&format!("🇬🇧 [en] {GERMAN_EDITED}"), "m.thread", "$de")]
    );
}

#[tokio::test]
async fn a_redacted_original_is_not_translated_anew_by_an_edit() {
    let (bench, _) = translation_taken_away().await;
    bench
        .deliver(vec![from(ALICE)
            .redaction(event_id!("$de"))
            .event_id(event_id!("$gone"))
            .into_raw_sync()])
        .await;
    bench
        .deliver(vec![edit_of_de(
            "$text-again",
            RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
        )])
        .await;
    assert_eq!(made_after(&bench, 2).await, []);
}

#[tokio::test]
async fn a_translation_taken_away_before_restarts_is_made_anew_after_them_by_the_config_then() {
    let (bench, dir) = taken_away_then_restarted(&format!(
        "{TRANSLATION}\nignore_users = [\"@alice:example.org\"]"
    ))
    .await;
    let path = dir.0.join("translate-bot.sqlite3");
    let edit_back = |id: &str| {
        edit_of_de(
            id,
            RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
        )
    };
    // Alice ignored since the restart: her edit back is not translated
    bench.deliver(vec![edit_back("$text-ignored")]).await;
    assert_eq!(made_after(&bench, 2).await, []);
    // German the only language since the next: nothing to translate it into
    let bench = bench
        .restarted(
            Db::open(&path).unwrap(),
            "langs = [\"de\"]\nmin_confidence = 0.0\nmax_attempts = 1",
        )
        .await;
    bench.deliver(vec![edit_back("$text-german-only")]).await;
    assert_eq!(made_after(&bench, 2).await, []);
    // and as before again: translated anew, once
    let bench = bench.restarted(Db::open(&path).unwrap(), TRANSLATION).await;
    bench.deliver(vec![edit_back("$text-again")]).await;
    assert_eq!(
        made_after(&bench, 2).await,
        [line(&format!("🇬🇧 [en] {GERMAN_EDITED}"), "m.thread", "$de")]
    );
}

/// Bob's edit of `$de` to `content`, as event `id`.
fn bobs_edit_of_de(
    id: &str,
    content: RoomMessageEventContentWithoutRelation,
) -> Raw<AnySyncTimelineEvent> {
    from("@bob:example.org")
        .text_msg(format!("* {}", content.msgtype.body()))
        .edit(event_id!("$de"), content)
        .event_id(<&mxbot_common::matrix_sdk::ruma::EventId>::try_from(id).unwrap())
        .into_raw_sync()
}

#[tokio::test]
async fn an_edit_not_by_the_sender_of_the_original_changes_no_translation() {
    let bench = translate_bot().await;
    bench
        .deliver(vec![from(ALICE)
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    let translation = bench.translation_of("$de").await;
    // Bob rewrites Alice's message, then empties it: clients show neither, the spec ignores
    // both (the server refuses neither)
    bench
        .deliver(vec![bobs_edit_of_de(
            "$rewritten-by-bob",
            RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
        )])
        .await;
    bench
        .deliver(vec![bobs_edit_of_de(
            "$emptied-by-bob",
            RoomMessageEventContentWithoutRelation::text_plain(" "),
        )])
        .await;
    assert_eq!(described(&bench.sent().await)[1..], []);
    assert_eq!(bench.translation_of("$de").await, translation);

    // Alice's edit edits it as before
    bench
        .deliver(vec![edit_of_de(
            "$by-alice",
            RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
        )])
        .await;
    assert_eq!(
        described(&bench.sent().await)[1..],
        [line(
            &format!("* 🇬🇧 [en] {GERMAN_EDITED}"),
            "m.replace",
            &translation
        )]
    );
}

/// While on, `/event` answers 503 (a homeserver restarting); mounted above every other answer.
#[derive(Clone, Default)]
struct EventsDown(Arc<std::sync::atomic::AtomicBool>);

impl wiremock::Match for EventsDown {
    fn matches(&self, request: &wiremock::Request) -> bool {
        self.0.load(Ordering::SeqCst)
            && request.method.as_str() == "GET"
            && request.url.path().contains("/event/")
    }
}

#[tokio::test]
async fn an_edit_whose_original_the_server_cannot_show_yet_is_handled_once_it_can() {
    let bench = translate_bot().await;
    bench
        .deliver(vec![from(ALICE)
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    let translation = bench.translation_of("$de").await;
    let down = EventsDown::default();
    down.0.store(true, Ordering::SeqCst);
    wiremock::Mock::given(down.clone())
        .respond_with(mxbot_common::testing::matrix_error(503, "M_UNKNOWN"))
        .with_priority(1)
        .mount(bench.server.server().server())
        .await;
    bench
        .deliver(vec![edit_of_de(
            "$edit",
            RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
        )])
        .await;
    assert_eq!(described(&bench.sent().await)[1..], []);

    // the bot starts again a minute later; the server is back
    down.0.store(false, Ordering::SeqCst);
    bench.inbound.abort();
    let later = inbound(&bench.state)
        .clock(|| SystemTime::now() + Duration::from_secs(60))
        .start()
        .await
        .unwrap();
    later.settled().await;
    assert_eq!(
        described(&bench.sent().await)[1..],
        [line(
            &format!("* 🇬🇧 [en] {GERMAN_EDITED}"),
            "m.replace",
            &translation
        )]
    );
}

#[tokio::test]
async fn an_edit_back_whose_original_the_server_cannot_show_yet_is_translated_once_it_can() {
    let (bench, _) = translation_taken_away().await;
    let down = EventsDown::default();
    down.0.store(true, Ordering::SeqCst);
    wiremock::Mock::given(down.clone())
        .respond_with(mxbot_common::testing::matrix_error(503, "M_UNKNOWN"))
        .with_priority(1)
        .mount(bench.server.server().server())
        .await;
    bench
        .deliver(vec![edit_of_de(
            "$text-again",
            RoomMessageEventContentWithoutRelation::text_plain(GERMAN_EDITED),
        )])
        .await;
    assert_eq!(made_after(&bench, 2).await, []);

    // the bot starts again a minute later; the server is back
    down.0.store(false, Ordering::SeqCst);
    bench.inbound.abort();
    let later = inbound(&bench.state)
        .clock(|| SystemTime::now() + Duration::from_secs(60))
        .start()
        .await
        .unwrap();
    later.settled().await;
    bench.server.settle().await;
    assert_eq!(
        made_after(&bench, 2).await,
        [line(&format!("🇬🇧 [en] {GERMAN_EDITED}"), "m.thread", "$de")]
    );
}

/// While `away` is set, the homeserver refuses `PUT` requests whose path matches `path`.
async fn refuses_while(bench: &Bench, path: &str) -> Arc<std::sync::atomic::AtomicBool> {
    struct While(Arc<std::sync::atomic::AtomicBool>);
    impl wiremock::Match for While {
        fn matches(&self, _: &wiremock::Request) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }
    let away = Arc::new(std::sync::atomic::AtomicBool::new(true));
    wiremock::Mock::given(wiremock::matchers::method("PUT"))
        .and(wiremock::matchers::path_regex(path))
        .and(While(Arc::clone(&away)))
        .respond_with(wiremock::ResponseTemplate::new(502))
        .with_priority(1)
        .mount(bench.server.server().server())
        .await;
    away
}

/// The bot started again `minutes` later on the same homeserver and database, its retries due.
async fn later(bench: &Bench, minutes: u64) -> mxbot_common::dispatch::Inbound {
    bench.inbound.abort();
    let later = inbound(&bench.state)
        .clock(move || SystemTime::now() + Duration::from_secs(minutes * 60))
        .start()
        .await
        .unwrap();
    later.settled().await;
    later
}

/// The homeserver away (restarting) when the translation goes: tried again 5 minutes later
/// with the same transaction ID, also after a restart, and kept, so an edit or a redaction of
/// the original finds it (no orphan); one translation in the room.
#[tokio::test]
async fn a_translation_the_homeserver_refused_goes_once_five_minutes_later_also_after_a_restart() {
    mxbot_common::testing::quick_retries();
    let bench = translate_bot().await;
    let away = refuses_while(&bench, r"/send/m\.room\.message/").await;
    bench
        .deliver(vec![from(ALICE)
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    let tried = bench.sent().await.len();
    assert!(tried > 0, "it was tried");
    away.store(false, Ordering::SeqCst);
    later(&bench, 6).await;
    let sent = bench.sent().await;
    assert_eq!(
        described(&sent[tried..]),
        [line(&format!("🇬🇧 [en] {GERMAN}"), "m.thread", "$de")]
    );
    let txns = bench
        .server
        .requests_to("/send/m.room.message/")
        .await
        .iter()
        .map(|r| r.url.path().rsplit('/').next().unwrap().to_owned())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(txns.len(), 1, "one transaction ID: {txns:?}");
    assert!(!bench.translation_of("$de").await.is_empty());
}

/// The original redacted before the translation could go (the homeserver away): the try
/// after it sends nothing, no translation of a message that is gone.
#[tokio::test]
async fn a_translation_whose_original_is_gone_before_its_retry_is_not_sent() {
    mxbot_common::testing::quick_retries();
    let bench = translate_bot().await;
    let away = refuses_while(&bench, r"/send/m\.room\.message/").await;
    bench
        .deliver(vec![from(ALICE)
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    away.store(false, Ordering::SeqCst);
    bench
        .deliver(vec![from(ALICE)
            .redaction(event_id!("$de"))
            .event_id(event_id!("$gone"))
            .into_raw_sync()])
        .await;
    // the server serves the original redacted now
    serves_event(
        &bench,
        "$de",
        json!({"type": "m.room.message", "event_id": "$de", "room_id": ROOM, "sender": ALICE,
               "origin_server_ts": u64::from(MilliSecondsSinceUnixEpoch::now().0),
               "content": {}, "unsigned": {"redacted_because": {"type": "m.room.redaction",
               "event_id": "$gone", "sender": ALICE, "content": {"redacts": "$de"},
               "origin_server_ts": 0}}}),
    )
    .await;
    let tried = bench.sent().await.len();
    later(&bench, 6).await;
    assert_eq!(described(&bench.sent().await[tried..]), []);
}

/// The homeserver away when a translation is to be taken back with its original: tried again
/// 5 minutes later, also after a restart, until it is gone (the same redaction once more).
#[tokio::test]
async fn taking_a_translation_back_the_homeserver_refused_is_tried_again_also_after_a_restart() {
    mxbot_common::testing::quick_retries();
    let bench = translate_bot().await;
    bench
        .deliver(vec![from(ALICE)
            .text_msg(GERMAN)
            .event_id(event_id!("$de"))
            .into_raw_sync()])
        .await;
    let translation = bench.translation_of("$de").await;
    let away = refuses_while(&bench, r"/redact/").await;
    bench
        .deliver(vec![from(ALICE)
            .redaction(event_id!("$de"))
            .event_id(event_id!("$gone"))
            .into_raw_sync()])
        .await;
    let tried = bench.sent().await.len();
    away.store(false, Ordering::SeqCst);
    later(&bench, 6).await;
    let sent = bench.sent().await;
    assert_eq!(
        described(&sent[tried..]),
        [line("redact", "-", &translation)]
    );
    // gone, and forgotten: a replay of the redaction does nothing more
    assert!(
        translation_of(&bench.state.ledger, &"$de".try_into().unwrap())
            .await
            .unwrap()
            .is_none()
    );
}
