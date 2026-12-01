//! Durable state for translate-bot, kept in a sibling SQLite file next to
//! matrix-sdk's own store (`matrix-sdk-{crypto,event-cache,media,state}.sqlite3`
//! live directly in the same directory. This file is named distinctly and
//! never touches their schema), on `mxbot_common::sqlite`: one connection used
//! off the runtime, numbered migrations.
//!
//! Three tables:
//! - `translations`: original event ID -> bot's translation event ID, the store of the bot's
//!   ledger ([`TRANSLATIONS`], `mxbot_common::ledger`). This is correctness-critical (edits,
//!   redactions, and duplicate-prevention all depend on it), so writes are awaited by the
//!   caller.
//! - `event_outcomes`: a history of what happened to recent events, for
//!   `!translate debug`. This is diagnostics-only, so the caller treats
//!   failures as non-fatal and writes it best-effort/fire-and-forget.
//! - `taken_away`: originals whose translation an edit took away ([`TakenAway`]), so that an
//!   edit back to text translates them anew.
//!
//! All three are pruned to a bounded number of rows on every insert so the
//! database cannot grow without limit.

use std::{
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use mxbot_common::{ledger::sqlite::Table, sqlite};
use rusqlite::{params, OptionalExtension};

/// The bot's migrations. Never edit one that has shipped: add the next.
pub(crate) const MIGRATIONS: &sqlite::Migrations = &[(1, SCHEMA), (2, TAKEN_AWAY)];

// Migration 1: the tables as the image before numbered migrations made them (it never changed
// them): on its databases it changes nothing, on an empty one it makes the same tables.
//
// `original_event_id TEXT PRIMARY KEY` gives `translations` a unique index
// for free, covering every lookup this module does (all keyed by
// original_event_id). `event_outcomes.id` is likewise its own primary-key
// index, which `ORDER BY id DESC LIMIT` (retention) and AUTOINCREMENT
// ordering already use directly.
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS translations (
    original_event_id TEXT PRIMARY KEY,
    bot_event_id       TEXT NOT NULL,
    room_id            TEXT NOT NULL,
    created_at         INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_translations_created_at ON translations(created_at);
CREATE TABLE IF NOT EXISTS event_outcomes (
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
CREATE INDEX IF NOT EXISTS idx_event_outcomes_event_id ON event_outcomes(event_id);
";

// Migration 2: the originals whose translation the bot took away because an edit left nothing
// to translate ([`TakenAway`]): an edit back to text translates the original anew. A row is the
// translation's row as it was (room, `created_at`), kept no longer than that translation would
// have been.
const TAKEN_AWAY: &str = "
CREATE TABLE taken_away (
    original_event_id TEXT PRIMARY KEY,
    room_id           TEXT NOT NULL,
    created_at        INTEGER NOT NULL
);
CREATE INDEX idx_taken_away_created_at ON taken_away(created_at);
";

/// `translations` rows are functional state (edits/redactions/dedup depend
/// on them being found), not just debug history, so retention here is
/// primarily age-based rather than a small row cap that could evict a
/// mapping someone might still legitimately edit. Six months comfortably
/// covers realistic edit/redaction activity.
const TRANSLATIONS_MAX_AGE_SECS: i64 = 180 * 24 * 60 * 60;
/// Backstop against unbounded growth (e.g. a much busier future deployment):
/// rows are a handful of short strings each, so even this is a few MB.
/// Age-based pruning above is expected to keep the table far below this in
/// practice; this only bites if it doesn't.
const TRANSLATIONS_ROW_CAP: usize = 100_000;

/// `translations` as the ledger's table: one translation per original, pruned when one is
/// recorded.
pub(crate) const TRANSLATIONS: Table = Table::new(
    "translations",
    "original_event_id",
    "room_id",
    "bot_event_id",
    "created_at",
)
.keep(std::time::Duration::from_secs(
    TRANSLATIONS_MAX_AGE_SECS as u64,
))
.max_rows(TRANSLATIONS_ROW_CAP);

/// Diagnostics only (see module docs), so a flat row cap is fine. Nothing
/// here is expected to be looked up long after the fact.
pub(crate) const EVENT_OUTCOMES_RETENTION: i64 = 5_000;

pub(crate) fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// A persisted row from `event_outcomes`, timestamps as unix seconds.
#[derive(Debug, Clone)]
pub struct DbEventOutcome {
    pub event_id: String,
    pub room_id: String,
    pub sender: Option<String>,
    pub msgtype: String,
    pub text_source: String,
    pub decision: String,
    pub reason: Option<String>,
    pub source_lang: Option<String>,
    pub targets: Option<String>,
    pub matrix_send: Option<String>,
    pub duration_ms: Option<i64>,
    pub at: i64,
}

#[derive(Clone)]
pub struct Db(sqlite::Db);

impl Db {
    /// Open (or create) the database at `path` and apply the migrations not applied yet. A
    /// database from a newer image is refused.
    pub fn open(path: &Path) -> Result<Self> {
        let conn = sqlite::open_connection(path, MIGRATIONS, sqlite::Options::default())
            .context("Failed to open translate-bot DB")?;
        Ok(Db(sqlite::Db::from_connection(conn)))
    }

    #[cfg(test)]
    pub fn open_in_memory() -> Result<Self> {
        Ok(Db(sqlite::Db::from_connection(sqlite::memory_connection(
            MIGRATIONS,
        )?)))
    }

    /// The database as `mxbot_common` takes it (the ledger's store, [`TRANSLATIONS`]).
    pub fn common(&self) -> &sqlite::Db {
        &self.0
    }

    /// The originals whose translation the bot took away.
    pub fn taken_away(&self) -> TakenAway {
        TakenAway(self.0.clone())
    }

    /// Best-effort append to the event-outcome history. Prunes rows beyond
    /// `EVENT_OUTCOMES_RETENTION`, keeping the most recent.
    pub async fn push_outcome(&self, outcome: DbEventOutcome) -> Result<()> {
        self.0
            .run(move |conn| {
                conn.execute(
                    "INSERT INTO event_outcomes
                 (event_id, room_id, sender, msgtype, text_source, decision, reason,
                  source_lang, targets, matrix_send, duration_ms, at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                    params![
                        outcome.event_id,
                        outcome.room_id,
                        outcome.sender,
                        outcome.msgtype,
                        outcome.text_source,
                        outcome.decision,
                        outcome.reason,
                        outcome.source_lang,
                        outcome.targets,
                        outcome.matrix_send,
                        outcome.duration_ms,
                        outcome.at,
                    ],
                )?;
                conn.execute(
                    "DELETE FROM event_outcomes WHERE id NOT IN (
                    SELECT id FROM event_outcomes ORDER BY id DESC LIMIT ?1
                 )",
                    params![EVENT_OUTCOMES_RETENTION],
                )?;
                Ok::<(), anyhow::Error>(())
            })
            .await
    }

    /// Returns the most recent outcome recorded for `event_id`, if any.
    pub async fn find_outcome(&self, event_id: &str) -> Result<Option<DbEventOutcome>> {
        let event_id = event_id.to_owned();
        self.0
            .run(move |conn| {
                conn.query_row(
                    "SELECT event_id, room_id, sender, msgtype, text_source, decision, reason,
                        source_lang, targets, matrix_send, duration_ms, at
                 FROM event_outcomes WHERE event_id = ?1 ORDER BY id DESC LIMIT 1",
                    params![event_id],
                    |row| {
                        Ok(DbEventOutcome {
                            event_id: row.get(0)?,
                            room_id: row.get(1)?,
                            sender: row.get(2)?,
                            msgtype: row.get(3)?,
                            text_source: row.get(4)?,
                            decision: row.get(5)?,
                            reason: row.get(6)?,
                            source_lang: row.get(7)?,
                            targets: row.get(8)?,
                            matrix_send: row.get(9)?,
                            duration_ms: row.get(10)?,
                            at: row.get(11)?,
                        })
                    },
                )
                .optional()
                .map_err(anyhow::Error::from)
            })
            .await
    }
}

/// The originals whose translation the bot took away because an edit left nothing to translate
/// (`taken_away`): as long as the translation would have been kept ([`TRANSLATIONS`]), an edit
/// back to text translates the original anew. An original the bot never translated has no mark.
#[derive(Clone)]
pub struct TakenAway(sqlite::Db);

impl TakenAway {
    /// Before the translation of `original` is taken away: its mark, in its room and with its
    /// translation's time. Nothing for an original without a translation.
    pub async fn mark(&self, original: &str) -> Result<()> {
        let original = original.to_owned();
        self.0
            .run(move |conn| {
                let tx = conn.transaction()?;
                tx.execute(
                    "INSERT OR REPLACE INTO taken_away (original_event_id, room_id, created_at)
                     SELECT original_event_id, room_id, created_at FROM translations
                     WHERE original_event_id = ?1",
                    [&original],
                )?;
                tx.execute(
                    "DELETE FROM taken_away WHERE created_at < ?1",
                    [now_secs() - TRANSLATIONS_MAX_AGE_SECS],
                )?;
                tx.execute(
                    "DELETE FROM taken_away WHERE rowid NOT IN (
                         SELECT rowid FROM taken_away ORDER BY created_at DESC, rowid DESC
                         LIMIT ?1)",
                    [TRANSLATIONS_ROW_CAP as i64],
                )?;
                tx.commit()?;
                Ok(())
            })
            .await
    }

    /// Whether the translation of `original` in `room` was taken away, and not longer ago than
    /// a translation is kept.
    pub async fn is_in(&self, original: &str, room: &str) -> Result<bool> {
        let (original, room) = (original.to_owned(), room.to_owned());
        self.0
            .run(move |conn| {
                Ok(conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM taken_away
                     WHERE original_event_id = ?1 AND room_id = ?2 AND created_at >= ?3)",
                    params![original, room, now_secs() - TRANSLATIONS_MAX_AGE_SECS],
                    |r| r.get(0),
                )?)
            })
            .await
    }

    /// `original` has a translation again, or is gone.
    pub async fn forget(&self, original: &str) -> Result<()> {
        let original = original.to_owned();
        self.0
            .run(move |conn| {
                conn.execute(
                    "DELETE FROM taken_away WHERE original_event_id = ?1",
                    [original],
                )?;
                Ok(())
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ledger(db: &Db) -> mxbot_common::ledger::Ledger<mxbot_common::ledger::sqlite::SqliteStore> {
        mxbot_common::ledger::Ledger::new(
            "translate",
            mxbot_common::ledger::sqlite::SqliteStore::on(db.common(), TRANSLATIONS),
        )
    }

    fn eid(id: &str) -> mxbot_common::matrix_sdk::ruma::OwnedEventId {
        id.try_into().unwrap()
    }

    #[tokio::test]
    async fn translations_are_the_ledgers_table_and_old_ones_are_pruned() {
        let db = Db::open_in_memory().unwrap();
        let ledger = ledger(&db);
        let room =
            <&mxbot_common::matrix_sdk::ruma::RoomId>::try_from("!room:example.org").unwrap();
        assert!(ledger.entries("$a:example.org").await.unwrap().is_empty());
        ledger
            .record("$a:example.org", room, "", eid("$bot1:example.org"))
            .await
            .unwrap();
        // re-recording (e.g. a retry) updates in place rather than erroring
        ledger
            .record("$a:example.org", room, "", eid("$bot2:example.org"))
            .await
            .unwrap();
        assert_eq!(
            ledger.event("$a:example.org", "", room).await.unwrap(),
            Some(eid("$bot2:example.org"))
        );
        // in the table as the image before the ledger wrote it
        let row: (String, String) = db
            .0
            .with(|conn| {
                Ok(conn.query_row(
                "SELECT bot_event_id, room_id FROM translations WHERE original_event_id = '$a:example.org'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
            })
            .unwrap();
        assert_eq!(
            row,
            (
                "$bot2:example.org".to_owned(),
                "!room:example.org".to_owned()
            )
        );

        // backdated past the age limit: gone with the next record, a recent one stays
        db.0.with(|conn| {
            Ok(conn.execute(
                "UPDATE translations SET created_at = ?1",
                params![now_secs() - TRANSLATIONS_MAX_AGE_SECS - 1],
            )?)
        })
        .unwrap();
        ledger
            .record("$new:example.org", room, "", eid("$bot3:example.org"))
            .await
            .unwrap();
        assert!(ledger.entries("$a:example.org").await.unwrap().is_empty());
        assert_eq!(ledger.entries("$new:example.org").await.unwrap().len(), 1);

        ledger.forget("$new:example.org").await.unwrap();
        assert!(ledger.entries("$new:example.org").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn event_outcome_round_trip_and_most_recent_wins() {
        let db = Db::open_in_memory().unwrap();
        assert!(db.find_outcome("$ev:example.org").await.unwrap().is_none());

        let base = DbEventOutcome {
            event_id: "$ev:example.org".to_owned(),
            room_id: "!room:example.org".to_owned(),
            sender: Some("@alice:example.org".to_owned()),
            msgtype: "m.text".to_owned(),
            text_source: "body".to_owned(),
            decision: "skip".to_owned(),
            reason: Some("below_confidence".to_owned()),
            source_lang: None,
            targets: None,
            matrix_send: None,
            duration_ms: None,
            at: now_secs(),
        };
        db.push_outcome(base.clone()).await.unwrap();

        let mut second = base.clone();
        second.decision = "translate".to_owned();
        second.reason = None;
        db.push_outcome(second).await.unwrap();

        let found = db.find_outcome("$ev:example.org").await.unwrap().unwrap();
        assert_eq!(found.decision, "translate");
        assert_eq!(found.reason, None);
    }

    #[tokio::test]
    async fn a_mark_is_the_translations_room_and_time_and_lasts_as_long_as_it_would() {
        let db = Db::open_in_memory().unwrap();
        let ledger = ledger(&db);
        let taken = db.taken_away();
        let room =
            <&mxbot_common::matrix_sdk::ruma::RoomId>::try_from("!room:example.org").unwrap();
        // no translation, no mark
        taken.mark("$never:example.org").await.unwrap();
        assert!(!taken
            .is_in("$never:example.org", room.as_str())
            .await
            .unwrap());

        ledger
            .record("$a:example.org", room, "", eid("$bot:example.org"))
            .await
            .unwrap();
        taken.mark("$a:example.org").await.unwrap();
        assert!(taken.is_in("$a:example.org", room.as_str()).await.unwrap());
        assert!(!taken
            .is_in("$a:example.org", "!elsewhere:example.org")
            .await
            .unwrap());
        let row: (String, i64, i64) =
            db.0.with(|conn| {
                Ok(conn.query_row(
                    "SELECT t.room_id, t.created_at, a.created_at
                     FROM taken_away t JOIN translations a USING (original_event_id)",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )?)
            })
            .unwrap();
        assert_eq!(row.0, room.as_str());
        assert_eq!(row.1, row.2, "the translation's time");
        taken.forget("$a:example.org").await.unwrap();
        assert!(!taken.is_in("$a:example.org", room.as_str()).await.unwrap());

        // past the age a translation is kept: not taken into account, and gone with the next
        taken.mark("$a:example.org").await.unwrap();
        db.0.with(|conn| {
            Ok(conn.execute(
                "UPDATE taken_away SET created_at = ?1",
                params![now_secs() - TRANSLATIONS_MAX_AGE_SECS - 1],
            )?)
        })
        .unwrap();
        assert!(!taken.is_in("$a:example.org", room.as_str()).await.unwrap());
        ledger
            .record("$b:example.org", room, "", eid("$bot-b:example.org"))
            .await
            .unwrap();
        taken.mark("$b:example.org").await.unwrap();
        let marks: i64 = db
            .0
            .with(|conn| Ok(conn.query_row("SELECT COUNT(*) FROM taken_away", [], |r| r.get(0))?))
            .unwrap();
        assert_eq!(marks, 1);
    }
}
