//! A database as the image before the update left it, opened and read by the bot. The tables
//! are written as SQLite keeps them (`sqlite_master`) after that image created them; it never
//! changed them since it first made them.

use std::path::Path;

use mxbot_common::matrix_sdk::ruma::{OwnedEventId, RoomId};
use rusqlite::Connection;

use crate::db::{self, Db, DbEventOutcome};

pub(crate) const TABLES_OF_THE_IMAGE_BEFORE: &str = "
CREATE TABLE translations (
    original_event_id TEXT PRIMARY KEY,
    bot_event_id       TEXT NOT NULL,
    room_id            TEXT NOT NULL,
    created_at         INTEGER NOT NULL
);
CREATE INDEX idx_translations_created_at ON translations(created_at);
CREATE TABLE event_outcomes (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id    TEXT NOT NULL,
    room_id     TEXT NOT NULL,
    sender      TEXT,
    msgtype     TEXT NOT NULL,
    text_source TEXT NOT NULL,
    decision    TEXT NOT NULL,
    reason      TEXT,
    source_lang TEXT,
    targets     TEXT,
    matrix_send TEXT,
    duration_ms INTEGER,
    at          INTEGER NOT NULL
);
CREATE INDEX idx_event_outcomes_event_id ON event_outcomes(event_id);
";

const ROOM: &str = "!house:example.org";

/// A directory of a test's own, removed when it is dropped.
pub(crate) struct TempDir(pub(crate) std::path::PathBuf);

impl TempDir {
    pub(crate) fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "translate-stored-db-{}",
            mxbot_common::matrix_sdk::ruma::TransactionId::new()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The database file `path` as the image before left it: a translation of an hour ago, one
/// older than the bot keeps translations, what became of three events.
pub(crate) fn left_by_the_image_before(path: &Path, now: i64) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
    conn.execute_batch(TABLES_OF_THE_IMAGE_BEFORE).unwrap();
    conn.execute_batch(&format!(
        "INSERT INTO translations VALUES ('$de', '$translation-de', '{ROOM}', {now} - 3600),
                                         ('$old', '$translation-old', '{ROOM}',
                                          {now} - 181 * 24 * 3600);
         INSERT INTO event_outcomes (event_id, room_id, sender, msgtype, text_source, decision,
                                     reason, source_lang, targets, matrix_send, duration_ms, at)
             VALUES ('$de', '{ROOM}', '@alice:example.org', 'm.text', 'body', 'translate', NULL,
                     'de', 'en', 'ok', 840, {now} - 3600),
                    ('$en', '{ROOM}', '@bob:example.org', 'm.text', 'body', 'skip',
                     'no_remaining_targets', 'en', NULL, NULL, NULL, {now} - 1800),
                    ('$de', '{ROOM}', NULL, 'm.text', 'edit', 'translate', NULL, 'de', 'en', 'ok',
                     900, {now} - 600);"
    ))
    .unwrap();
}

fn eid(id: &str) -> OwnedEventId {
    id.try_into().unwrap()
}

/// What the bot reads from its database, in a line each.
async fn what_the_bot_reads(db: &Db) -> Vec<String> {
    let ledger = crate::translations(db);
    let mut read = Vec::new();
    for original in ["$de", "$old", "$en"] {
        read.push(format!(
            "translation of {original}: {:?}",
            crate::translation_of(&ledger, &eid(original))
                .await
                .unwrap()
                .map(|e| e.to_string())
        ));
    }
    for event in ["$de", "$en", "$none"] {
        read.push(format!(
            "outcome of {event}: {:?}",
            db.find_outcome(event).await.unwrap().map(|o| (
                o.text_source,
                o.decision,
                o.reason,
                o.matrix_send,
                o.duration_ms
            ))
        ));
    }
    read
}

const READ: &[&str] = &[
    "translation of $de: Some(\"$translation-de\")",
    "translation of $old: Some(\"$translation-old\")",
    "translation of $en: None",
    "outcome of $de: Some((\"edit\", \"translate\", None, Some(\"ok\"), Some(900)))",
    "outcome of $en: Some((\"body\", \"skip\", Some(\"no_remaining_targets\"), None, None))",
    "outcome of $none: None",
];

#[tokio::test]
async fn a_database_the_image_before_left_is_read_and_carried_on() {
    let dir = TempDir::new();
    let path = dir.0.join("translate-bot.sqlite3");
    let now = db::now_secs();
    left_by_the_image_before(&path, now);

    let db = Db::open(&path).unwrap();
    assert_eq!(what_the_bot_reads(&db).await, READ);
    // a new translation: kept, and the one past the bot's six months goes
    let ledger = crate::translations(&db);
    let room = <&RoomId>::try_from(ROOM).unwrap();
    ledger
        .record("$fr", room, "", eid("$translation-fr"))
        .await
        .unwrap();
    db.push_outcome(DbEventOutcome {
        event_id: "$fr".to_owned(),
        room_id: ROOM.to_owned(),
        sender: Some("@carol:example.org".to_owned()),
        msgtype: "m.text".to_owned(),
        text_source: "body".to_owned(),
        decision: "translate".to_owned(),
        reason: None,
        source_lang: Some("fr".to_owned()),
        targets: Some("de,en".to_owned()),
        matrix_send: Some("ok".to_owned()),
        duration_ms: Some(1000),
        at: now,
    })
    .await
    .unwrap();
    drop((ledger, db));

    // after a restart
    let db = Db::open(&path).unwrap();
    let ledger = crate::translations(&db);
    let translation = |original: &'static str| {
        let ledger = &ledger;
        async move {
            crate::translation_of(ledger, &eid(original))
                .await
                .unwrap()
                .map(|e| e.to_string())
        }
    };
    assert_eq!(translation("$fr").await.as_deref(), Some("$translation-fr"));
    assert_eq!(translation("$de").await.as_deref(), Some("$translation-de"));
    assert_eq!(translation("$old").await, None);
    assert_eq!(
        db.find_outcome("$fr").await.unwrap().unwrap().source_lang,
        Some("fr".to_owned())
    );
}
