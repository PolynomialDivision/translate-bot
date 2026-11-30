//! Admin `!translate` reports and the retry command.

use super::*;

pub(crate) fn translate_version_report() -> String {
    format!(
        "🌍 translate-bot v{} ({})",
        env!("CARGO_PKG_VERSION"),
        env!("GIT_HASH")
    )
}

pub(crate) async fn translate_status_report(state: &BotState) -> String {
    let ltengine = match state
        .http
        .get(format!("{}/languages", state.lt_url))
        .timeout(Duration::from_secs(5))
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => "reachable".to_owned(),
        Ok(resp) => format!("HTTP {}", resp.status()),
        Err(e) => format!("unreachable: {e}"),
    };
    let uptime = state
        .stats
        .started_at
        .elapsed()
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let t = &state.translation;
    format!(
        "{}\n\
         ⏱️ Uptime: {}h {:02}m\n\
         🔌 LTEngine: {ltengine}\n\
         🔁 Sync reconnects: {}\n\
         \n\
         ⚙️ Settings\n\
         🗣️ Languages: {}\n\
         🎯 Min confidence: {:.2}\n\
         🚦 Concurrency: {}\n\
         ⏳ Timeouts: {}s per request, {}s overall\n\
         🔂 Max attempts: {}\n\
         \n\
         📊 Counters\n\
         👀 Seen: {}\n\
         ✅ Translated: {}\n\
         🔒 Decrypt failures: {}\n\
         📤 Send failures: {}",
        translate_version_report(),
        uptime / 3600,
        (uptime % 3600) / 60,
        state.stats.sync_reconnects.load(Ordering::Relaxed),
        t.langs.join(", "),
        t.min_confidence,
        t.backend_concurrency,
        t.request_timeout_secs,
        t.overall_timeout_secs,
        t.max_attempts,
        state.stats.events_seen.load(Ordering::Relaxed),
        state.stats.translated.load(Ordering::Relaxed),
        state.stats.decrypt_failures.load(Ordering::Relaxed),
        state.stats.matrix_send_failures.load(Ordering::Relaxed),
    )
}

pub(crate) fn translate_stats_report(state: &BotState) -> String {
    let s = &state.stats;
    let skipped = s.skipped_snapshot();
    let skipped_str = if skipped.is_empty() {
        "none".to_owned()
    } else {
        skipped
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    format!(
        "📊 Translation stats\n\
         👀 Seen: {}\n\
         ✅ Translated: {}\n\
         🔒 Decrypt failures: {}\n\
         🌐 API failures: {}\n\
         📤 Send failures: {}\n\
         🔁 Retries: {} ({} succeeded)\n\
         🕐 Late retries: {} ({} succeeded)\n\
         ⏭️ Skipped: {skipped_str}",
        s.events_seen.load(Ordering::Relaxed),
        s.translated.load(Ordering::Relaxed),
        s.decrypt_failures.load(Ordering::Relaxed),
        s.translation_api_failures.load(Ordering::Relaxed),
        s.matrix_send_failures.load(Ordering::Relaxed),
        s.retries.load(Ordering::Relaxed),
        s.retries_succeeded.load(Ordering::Relaxed),
        s.late_retries.load(Ordering::Relaxed),
        s.late_retries_succeeded.load(Ordering::Relaxed),
    )
}

pub(crate) async fn translate_debug_report(state: &BotState, arg: &str) -> String {
    if arg.is_empty() {
        return "💡 Usage: !translate debug <event-id>".to_owned();
    }
    match state.stats.find_outcome(arg).await {
        Some(o) => {
            let ago = (db::now_secs() - o.at).max(0);
            format!(
                "🔍 Event {}\n\
                 🏠 Room: {}\n\
                 👤 Sender: {}\n\
                 📨 Type: {} ({})\n\
                 ⚖️ Decision: {}\n\
                 💬 Reason: {}\n\
                 🗣️ Source: {}\n\
                 🎯 Targets: {}\n\
                 📤 Send: {}\n\
                 ⏱️ Took: {} ms, {ago}s ago",
                o.event_id,
                o.room_id,
                o.sender.as_deref().unwrap_or("-"),
                o.msgtype,
                o.text_source,
                o.decision,
                o.reason.as_deref().unwrap_or("-"),
                o.source_lang.as_deref().unwrap_or("-"),
                o.targets.as_deref().unwrap_or("-"),
                o.matrix_send.as_deref().unwrap_or("-"),
                o.duration_ms
                    .map(|d| d.to_string())
                    .unwrap_or_else(|| "-".to_owned()),
            )
        }
        None => format!(
            "🤷 No record for {arg}.\n\
             Either I never processed it, or it is older than what I keep \
             (last {EVENT_OUTCOME_HISTORY} events in memory, last {} in the database).",
            db::EVENT_OUTCOMES_RETENTION
        ),
    }
}

/// How a retry by hand ended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Reprocessed {
    /// The bot's translation of it.
    AlreadyTranslated(String),
    CheckFailed(String),
    FetchFailed(String),
    Undecryptable,
    NotAMessage(String),
    /// Handed to the translation again, in its room's turn.
    HandedOver,
}

/// Runs `run` unless `event_id` already has a translation: the dedup lookup keeps a retry by
/// hand from ever producing a second translation.
pub(crate) async fn reprocess_unless_translated(
    ledger: &Translations,
    stats: &Stats,
    room_id: &str,
    event_id: &OwnedEventId,
    run: impl Future<Output = Reprocessed>,
) -> Reprocessed {
    match translation_of(ledger, event_id).await {
        Ok(Some(bot_event_id)) => {
            record_skip(
                stats,
                event_id,
                room_id,
                None,
                "n/a",
                "n/a",
                SkipReason::AlreadyTranslated,
            );
            Reprocessed::AlreadyTranslated(bot_event_id.to_string())
        }
        Ok(None) => run.await,
        Err(e) => Reprocessed::CheckFailed(e.to_string()),
    }
}

/// Hands `event_id` to the translation once more through the inbound pipeline, which fetches it
/// again (decrypting it with the keys there are now). Refuses if `translations` already has an
/// entry for it: retrying must never create a duplicate translation (editing the original
/// message is the way to update one).
pub(crate) async fn translate_retry_command(state: &BotState, room: &Room, arg: &str) -> String {
    if arg.is_empty() {
        return "💡 Usage: !translate retry <event-id>".to_owned();
    }
    let event_id = match matrix_sdk::ruma::EventId::parse(arg) {
        Ok(id) => id,
        Err(e) => return format!("❌ '{arg}' is not a valid event ID: {e}"),
    };
    let reprocessed = reprocess_unless_translated(
        &state.ledger,
        &state.stats,
        room.room_id().as_str(),
        &event_id,
        async {
            let Some(inbound) = state.bot.started_inbound() else {
                return Reprocessed::FetchFailed("the bot is not receiving yet".to_owned());
            };
            match inbound.hand_over_again(room, &event_id).await {
                Ok(dispatch::HandedOver::Queued(Kind::Message | Kind::Edit)) => {
                    Reprocessed::HandedOver
                }
                Ok(dispatch::HandedOver::Queued(kind)) => {
                    Reprocessed::NotAMessage(format!("{kind:?}").to_lowercase())
                }
                Ok(dispatch::HandedOver::NotHandled) => {
                    Reprocessed::NotAMessage("nothing I translate".to_owned())
                }
                Ok(dispatch::HandedOver::Undecryptable) => Reprocessed::Undecryptable,
                Err(e) => Reprocessed::FetchFailed(e.to_string()),
            }
        },
    )
    .await;
    match reprocessed {
        Reprocessed::AlreadyTranslated(bot_event_id) => format!(
            "✅ {event_id} was already translated as {bot_event_id}.\n\
             ✏️ Edit the original message to force a new translation."
        ),
        Reprocessed::CheckFailed(e) => {
            format!("❌ Could not check existing translations for {event_id}: {e}")
        }
        Reprocessed::FetchFailed(e) => format!("❌ Could not fetch {event_id}: {e}"),
        Reprocessed::Undecryptable => {
            format!("🔒 {event_id} is still not decryptable. I have no key for it.")
        }
        Reprocessed::NotAMessage(e) => format!("❌ {event_id} is not a room message: {e}"),
        Reprocessed::HandedOver => {
            format!("🔁 Retried {event_id}.\n🔍 Run !translate debug {event_id} for the outcome.")
        }
    }
}
