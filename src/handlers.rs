//! Matrix event handling: new messages, captions, edits and redactions.

use super::*;

/// How handling one event ended, for the retries after a failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CoreOutcome {
    Translated,
    Skipped,
    /// `retry_later`: every target failed transiently or by the overall deadline.
    Failed {
        retry_later: bool,
    },
    /// The server could not say what the bot must know first: handed over again shortly.
    AskAgain,
}

/// Returns `Some((kind, caption))` for a msgtype that has a caption slot
/// (`m.image`, `m.video`, `m.audio`, `m.file`): `caption` is `None` when the
/// slot is present but unused (no `filename` set, or `body == filename`, per
/// the Matrix media-caption spec: https://spec.matrix.org/v1.18/client-server-api/#media-captions).
/// Returns `None` for msgtypes that have no caption slot at all (`m.text`,
/// `m.location`, `m.emote`, etc.). Those are handled elsewhere or ignored.
pub(crate) fn media_caption_kind(msgtype: &MessageType) -> Option<(&'static str, Option<&str>)> {
    match msgtype {
        MessageType::Image(m) => Some(("image", m.caption())),
        MessageType::Video(m) => Some(("video", m.caption())),
        MessageType::Audio(m) => Some(("audio", m.caption())),
        MessageType::File(m) => Some(("file", m.caption())),
        _ => None,
    }
}

fn formatted_caption(msgtype: &MessageType) -> Option<&FormattedBody> {
    match msgtype {
        MessageType::Image(m) => m.formatted_caption(),
        MessageType::Video(m) => m.formatted_caption(),
        MessageType::Audio(m) => m.formatted_caption(),
        MessageType::File(m) => m.formatted_caption(),
        _ => None,
    }
}

/// A message's HTML, if it has one that can be read. One nested deeper than a client writes
/// (`format::html_nests_too_deep`) is passed over, and the message is translated from its text: the
/// functions that read the HTML here go as deep as it nests, and a body nested ten thousand
/// deep, which fits into an event, overflowed the stack and ended the process.
fn html_body(formatted: Option<&FormattedBody>) -> Option<String> {
    formatted
        .filter(|f| f.format == MessageFormat::Html)
        .filter(|f| !mxbot_common::format::html_nests_too_deep(&f.body))
        .map(|f| f.body.clone())
}

/// The translatable text of a message, a caption or an edit's new content: the body of `m.text`
/// and `m.emote` without the reply fallback, or a media caption, each with its HTML. m.notice
/// and other msgtypes are not translated: notices are what bots (this one included) post, and
/// translating them risks loops between bots in shared rooms.
pub(crate) fn source_content(msgtype: &MessageType) -> Result<SourceContent, SkipReason> {
    let (body, formatted) = match msgtype {
        MessageType::Text(t) => (t.body.as_str(), t.formatted.as_ref()),
        MessageType::Emote(e) => (e.body.as_str(), e.formatted.as_ref()),
        other => {
            let (_, caption) = media_caption_kind(other).ok_or(SkipReason::UnsupportedMsgtype)?;
            // `caption()` is only set when `body` differs from `filename`: a bare file name
            // ("1000006546.jpg") is never taken for a caption.
            let caption = caption
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or(SkipReason::NoCaption)?;
            return Ok(SourceContent {
                plain: caption.to_owned(),
                html: html_body(formatted_caption(other)),
            });
        }
    };
    let plain = strip_reply_fallback(body.trim()).trim();
    if plain.is_empty() {
        return Err(SkipReason::EmptyText);
    }
    Ok(SourceContent {
        plain: plain.to_owned(),
        html: html_body(formatted),
    })
}

/// The admin commands, in genuine m.text only (not m.emote), spelled exactly so; a reply's
/// quoted fallback makes a message no command (it is translated). Words after `version`, `status`
/// and `stats` are ignored. The help is written by hand ([`handle_message_core`]).
pub(crate) const COMMANDS: Commands = Commands::family(
    "translate",
    &[
        Spec::new("status", "🩺", "status").admin(),
        Spec::new("stats", "📊", "stats").admin(),
        Spec::new("version", "🏷️", "version").admin(),
        Spec::new("debug", "🔍", "debug")
            .usage("<event-id>")
            .admin(),
        Spec::new("retry", "🔁", "retry")
            .usage("<event-id>")
            .admin(),
    ],
)
.case_sensitive()
.raw_body();

/// A command of [`COMMANDS`]: the way of a message ([`handle_message`]), where it is answered
/// instead of translated.
pub(crate) async fn handle_command(state: BotState, event: Event, call: Call) -> dispatch::Outcome {
    handle_event(state, event, Some(call)).await
}

/// A message or an edit from the pipeline (live, decrypted late, or due again after a failure):
/// an inflight slot, then [`handle_message_core`]; a failure for a passing reason is handed over
/// again later ([`RETRY_AFTER_FAILURE`]).
pub(crate) async fn handle_message(state: BotState, event: Event) -> dispatch::Outcome {
    handle_event(state, event, None).await
}

async fn handle_event(state: BotState, event: Event, call: Option<Call>) -> dispatch::Outcome {
    let Some(mut message) = event.message_event() else {
        return dispatch::Outcome::Done;
    };
    debug!(
        "Received room message {} from {} in {}",
        event.event_id,
        event.sender,
        event.room.room_id()
    );
    state.stats.events_seen.fetch_add(1, Ordering::Relaxed);
    let late = matches!(event.origin, Origin::Retry | Origin::LateDecrypted);
    if late {
        info!("Late retry of {} ({:?})", event.event_id, event.origin);
        state.stats.late_retries.fetch_add(1, Ordering::Relaxed);
    }
    let _permit = Arc::clone(&state.inflight).acquire_owned().await;
    if late {
        as_it_reads_now(&event, &mut message).await;
    }
    // asked for once more (`!translate retry`): its translation may have been taken away
    let anew = event.origin == Origin::Requested;
    let outcome = handle_message_core(state.clone(), event.room.clone(), message, call, anew).await;
    if late && outcome == CoreOutcome::Translated {
        state
            .stats
            .late_retries_succeeded
            .fetch_add(1, Ordering::Relaxed);
    }
    match outcome {
        CoreOutcome::Failed { retry_later: true } => {
            dispatch::Outcome::RetryIn(retry_after_failure(event.origin))
        }
        CoreOutcome::AskAgain => dispatch::Outcome::RetryIn(mxbot_common::private::ASK_AGAIN),
        _ => dispatch::Outcome::Done,
    }
}

/// `message` as it reads now, for one that waited for its turn (a try that failed, a key that
/// came late). An edit that came meanwhile found no translation to edit and was passed over
/// ([`SkipReason::EditUnknownEvent`]); without this the text its sender corrected since was
/// translated as it was first sent. The newest edit by its sender is taken; edits that cannot
/// be read leave it as it was sent.
async fn as_it_reads_now(event: &Event, message: &mut OriginalSyncRoomMessageEvent) {
    if matches!(message.content.relates_to, Some(Relation::Replacement(_))) {
        return;
    }
    match dispatch::edits(&event.room, &event.event_id, &event.sender).await {
        Ok(edits) => {
            if let Some(newest) = edits.into_iter().next() {
                info!(
                    "{} was edited while it waited ({}): translating it as it reads now",
                    event.event_id, newest.event
                );
                message.content.msgtype = newest.edit.new_content.msgtype;
            }
        }
        Err(e) => warn!(
            "The edits of {} could not be read, translating it as it was sent: {e}",
            event.event_id
        ),
    }
}

/// `call`: what [`COMMANDS`] made of it, if it is a command. `anew`: a translation of it may
/// have been taken away before (an edit left nothing to translate), so one sent now is a new one.
pub(crate) async fn handle_message_core(
    state: BotState,
    room: Room,
    event: OriginalSyncRoomMessageEvent,
    call: Option<Call>,
    anew: bool,
) -> CoreOutcome {
    let started = Instant::now();
    let room_id = room.room_id().as_str().to_owned();
    let sender = event.sender.as_str().to_owned();

    // Senders never translated ([translation] / per-room ignore_users): before
    // edits, captions and `!translate retry`, which all come through here.
    if is_ignored_sender(
        &state.translation,
        &state.room_translations,
        &room_id,
        &sender,
    ) {
        debug!(
            "Not translating {} from ignored sender {sender}",
            event.event_id
        );
        record_skip(
            &state.stats,
            &event.event_id,
            &room_id,
            Some(&sender),
            event.content.msgtype.msgtype(),
            "n/a",
            SkipReason::IgnoredSender,
        );
        return CoreOutcome::Skipped;
    }

    // One handling of a message and its edits at a time (the room's lane orders them already;
    // this also holds a retry by hand to its turn).
    let source = match &event.content.relates_to {
        Some(Relation::Replacement(replacement)) => replacement.event_id.clone(),
        _ => event.event_id.clone(),
    };
    let _hold = state.ledger.hold(source.as_str()).await;

    // Edits arrive as m.replace: route them to handle_edit and stop.
    // Must be checked BEFORE the msgtype guard: the top-level body of an edit
    // is only a fallback ("* new text") for old clients and must NOT be translated.
    if let Some(Relation::Replacement(ref replacement)) = event.content.relates_to {
        let original_event_id = replacement.event_id.clone();
        let new_content = replacement.new_content.clone();
        return handle_edit(state, room, &event.sender, original_event_id, new_content).await;
    }

    // Idempotency guard: if this event_id was already translated, don't do
    // it again. Normally unreachable (each event is only ever dispatched
    // once by matrix-sdk), but it's a cheap, indexed lookup that closes off
    // a real failure mode (a process restart between sending the
    // translation and the SDK's since-token being persisted, or `!translate
    // retry` racing a live delivery of the same event) from ever producing
    // a second translation of the same message.
    match translation_of(&state.ledger, &event.event_id).await {
        Ok(Some(existing)) => {
            info!(
                "{} was already translated as {existing}: skipping duplicate delivery",
                event.event_id
            );
            record_skip(
                &state.stats,
                &event.event_id,
                &room_id,
                Some(&sender),
                event.content.msgtype.msgtype(),
                "n/a",
                SkipReason::AlreadyTranslated,
            );
            return CoreOutcome::Skipped;
        }
        Ok(None) => {}
        Err(e) => warn!(
            "Failed to check existing translation for {}: {e}",
            event.event_id
        ),
    }

    // Admin command family ([`COMMANDS`]): !translate status | stats | debug <event-id> |
    // retry <event-id> | version
    if let Some(call) = call {
        let (subcommand, arg) = match &call {
            Call::Run { spec, rest, .. } => (spec.name, rest.as_str()),
            Call::Unknown(_) if state.bot.is_admin(&event.sender) => ("", ""),
            Call::Refused(_) | Call::Unknown(_) => {
                warn!("!translate from non-admin {}, ignored", event.sender);
                return CoreOutcome::Skipped;
            }
        };
        let reply = match subcommand {
            "status" => translate_status_report(&state).await,
            "stats" => translate_stats_report(&state),
            "debug" => translate_debug_report(&state, arg).await,
            "version" => translate_version_report(),
            "retry" => translate_retry_command(&state, &room, arg).await,
            _ => "🌍 !translate commands\n\
                  🩺 status · 📊 stats · 🏷️ version\n\
                  🔍 debug <event-id>\n\
                  🔁 retry <event-id>"
                .to_owned(),
        };
        if let Err(e) = send::post(&room, &Message::plain(reply).notice(), &SendKey::fresh()).await
        {
            warn!("Failed to send !translate reply: {e}");
        }
        return CoreOutcome::Skipped;
    }

    translate_message(&state, &room, &event, anew, started).await
}

/// Translate `event` as a new message and send the translation; `anew`: one of it may have been
/// taken away before ([`Ledger::send_anew`]), and its mark goes once it has one again.
async fn translate_message(
    state: &BotState,
    room: &Room,
    event: &OriginalSyncRoomMessageEvent,
    anew: bool,
    started: Instant,
) -> CoreOutcome {
    let room_id = room.room_id().as_str().to_owned();
    let sender = event.sender.as_str().to_owned();
    let (context, msgtype_label, text_source) = match media_caption_kind(&event.content.msgtype) {
        Some((kind, _)) => (kind, kind, "caption"),
        None => ("message", event.content.msgtype.msgtype(), "body"),
    };
    let skip = |reason| {
        record_skip(
            &state.stats,
            &event.event_id,
            &room_id,
            Some(&sender),
            msgtype_label,
            text_source,
            reason,
        );
        CoreOutcome::Skipped
    };
    let source = match source_content(&event.content.msgtype) {
        Ok(source) => source,
        Err(reason) => return skip(reason),
    };
    if text_source == "caption" {
        info!(
            "Translating caption from m.{context} event {}",
            event.event_id
        );
    }

    let translation = state.translation_for_room(&room_id);
    let pipeline = state.pipeline(&translation, context, &room_id, &sender, &event.event_id);
    let result = match translate_source(state, &pipeline, &source).await {
        Ok(result) => result,
        Err(NotTranslated::Skipped(reason)) => return skip(reason),
        Err(NotTranslated::Failed(failure)) => {
            return CoreOutcome::Failed {
                retry_later: should_retry_later(&failure),
            }
        }
    };

    let (plain_body, html_body) = build_translation_bodies(&result.lines);
    let message = make_translation_content(plain_body, html_body, translation.silent_messages);
    let in_thread = matches!(&event.content.relates_to, Some(Relation::Thread(_)));
    let thread_root = resolve_thread_root(event);
    if translation.reply_to_original && (translation.thread_replies || in_thread) {
        info!("thread_root={} for event={}", thread_root, event.event_id);
    }
    let answer = make_relation(
        &event.event_id,
        &thread_root,
        translation.reply_to_original,
        translation.thread_replies,
        in_thread,
    );
    let message = with_answer(message, answer);

    // the same transaction for the same message: sent again (a restart before it was recorded),
    // the homeserver answers with the translation it has; one it has that was taken away is
    // stepped over
    let source = event.event_id.as_str();
    let send_result = if anew {
        state.ledger.send_anew(room, source, "", &message).await
    } else {
        let key = state.ledger.send_key(source, "");
        send::post(room, &message, &key).await.map_err(Into::into)
    };
    record_translated(
        &state.stats,
        &event.event_id,
        &room_id,
        &sender,
        msgtype_label,
        text_source,
        &result.lang,
        &line_targets(&result.lines),
        send_result.is_ok(),
        started.elapsed(),
    );
    match send_result {
        Ok(bot_event_id) => {
            record_translation(state, &event.event_id, &bot_event_id, &room_id).await;
            if anew {
                if let Err(e) = state.taken_away.forget(source).await {
                    warn!(
                        "Failed to let go that the translation of {source} was taken away: {e:#}"
                    );
                }
            }
            CoreOutcome::Translated
        }
        Err(e) => {
            // the homeserver away (restarting, say): tried again later under the same
            // transaction ID, so it is one translation, and kept when it goes (no orphan); an
            // original redacted meanwhile comes back without text and is not translated
            error!("Failed to send {context} translation: {e}");
            CoreOutcome::Failed { retry_later: true }
        }
    }
}

pub(crate) fn line_targets(lines: &[TranslatedLine]) -> Vec<String> {
    lines.iter().map(|line| line.target.clone()).collect()
}

/// The bot's translation of `original`, as the ledger has it.
pub(crate) async fn translation_of(
    ledger: &Translations,
    original: &OwnedEventId,
) -> Result<Option<OwnedEventId>> {
    Ok(ledger
        .entries(original.as_str())
        .await?
        .into_iter()
        .next()
        .map(|entry| entry.event))
}

/// Called when a redaction event is received. If `redacted_id` is an original
/// message the bot translated, redacts the bot's translation too; one that could not be
/// taken back (the homeserver away) is tried again later ([`retry_after_failure`]).
pub(crate) async fn handle_redaction(
    state: BotState,
    event: &Event,
    redacted_id: OwnedEventId,
) -> dispatch::Outcome {
    let room = event.room.room_id();
    let _hold = state.ledger.hold(redacted_id.as_str()).await;
    // an original that is gone is not translated anew by an edit
    if let Err(e) = state.taken_away.forget(redacted_id.as_str()).await {
        warn!("Failed to let go that the translation of {redacted_id} was taken away: {e:#}");
    }
    // an original of this room is handled before its redaction (the room's lane)
    let bot_event_id = match translation_of(&state.ledger, &redacted_id).await {
        Ok(id) => id,
        Err(e) => {
            warn!("Failed to look up translation for redacted {redacted_id}: {e}");
            return dispatch::Outcome::Done;
        }
    };

    let Some(bot_event_id) = bot_event_id else {
        return dispatch::Outcome::Done;
    };

    info!(
        "Original message {redacted_id} was redacted: \
         redacting bot translation {bot_event_id}"
    );
    match redact_translation(&state, room, &redacted_id).await {
        true => dispatch::Outcome::Done,
        false => dispatch::Outcome::RetryIn(retry_after_failure(event.origin)),
    }
}

/// Redacts the bot's translation of `original_event_id` in `room` (the original's: a redaction
/// or an edit elsewhere names no translation of it) and forgets it (so a later redaction of the
/// same event, e.g. a federation replay, is a no-op rather than a repeat redact attempt); one
/// that could not be redacted is kept. Whether it is gone.
pub(crate) async fn redact_translation(
    state: &BotState,
    room: &RoomId,
    original_event_id: &OwnedEventId,
) -> bool {
    match state
        .ledger
        .redact(
            &state.bot.client,
            original_event_id.as_str(),
            None,
            |entry| entry.room == room,
        )
        .await
    {
        Ok(true) => true,
        Ok(false) => {
            warn!("Failed to redact the translation of {original_event_id}");
            false
        }
        Err(e) => {
            warn!("Failed to forget the translation of {original_event_id}: {e}");
            false
        }
    }
}

/// Determine the Matrix thread root for a given incoming event:
///
/// 1. Event is already in a thread (`m.thread`) → use that thread's root.
/// 2. Event is a plain reply or standalone → start a new thread on this event itself.
pub(crate) fn resolve_thread_root(event: &OriginalSyncRoomMessageEvent) -> OwnedEventId {
    match &event.content.relates_to {
        Some(Relation::Thread(thread)) => thread.event_id.clone(),
        _ => event.event_id.clone(),
    }
}

/// Whether an edit that ends with `reason` leaves nothing to translate, so that the old
/// translation would contradict the edited message.
pub(crate) fn edit_leaves_nothing_to_translate(reason: SkipReason) -> bool {
    matches!(
        reason,
        SkipReason::EditNoTranslatableText
            | SkipReason::NoTranslatableText
            | SkipReason::NoRemainingTargets
            | SkipReason::TranslationUnchanged
    )
}

/// Called when a user edits a message the bot previously translated.
/// Re-translates the new content and edits the bot's existing translation
/// in-place using m.replace. No new message is sent, thread context is preserved.
/// An edit that leaves nothing to translate redacts the translation instead.
pub(crate) async fn handle_edit(
    state: BotState,
    room: Room,
    sender: &UserId,
    original_event_id: OwnedEventId,
    new_content: RoomMessageEventContentWithoutRelation,
) -> CoreOutcome {
    let started = Instant::now();
    let room_id = room.room_id().as_str().to_owned();
    let msgtype_label = new_content.msgtype.msgtype();

    // Look up whether we have a translation for this event: its original, in the same room,
    // was handled before (the room's lane).
    let bot_event_id = match translation_of(&state.ledger, &original_event_id).await {
        Ok(id) => id,
        Err(e) => {
            warn!("Failed to look up translation for edit of {original_event_id}: {e}");
            return CoreOutcome::Skipped;
        }
    };

    let skip = |reason| {
        record_skip(
            &state.stats,
            &original_event_id,
            &room_id,
            None,
            msgtype_label,
            "edit",
            reason,
        );
        CoreOutcome::Skipped
    };
    let Some(bot_event_id) = bot_event_id else {
        // its translation taken away by an earlier edit: this one is translated anew
        match state
            .taken_away
            .is_in(original_event_id.as_str(), &room_id)
            .await
        {
            Ok(true) => {
                return translate_anew(state.clone(), room, sender, original_event_id, new_content)
                    .await
            }
            Ok(false) => {}
            Err(e) => warn!("Failed to look up whether {original_event_id} was taken away: {e:#}"),
        }
        info!("Edit for unknown event {original_event_id}, no cached translation, ignoring");
        return skip(SkipReason::EditUnknownEvent);
    };

    // only its sender's edit counts (the server refuses no other's); the bot keeps no sender
    match Original::ask(&room, &original_event_id, sender).await {
        Original::BySender(_) => {}
        Original::NotBySender => return skip(SkipReason::EditUnknownEvent),
        Original::Unsure => return CoreOutcome::AskAgain,
    }

    // Use ONLY m.new_content as the source of truth (full replacement, not a diff).
    let translation = state.translation_for_room(&room_id);
    let pipeline = state.pipeline(
        &translation,
        "edit",
        &room_id,
        sender.as_str(),
        &original_event_id,
    );
    let result = match source_content(&new_content.msgtype) {
        Ok(source) => translate_source(&state, &pipeline, &source).await,
        Err(_) => Err(NotTranslated::Skipped(SkipReason::EditNoTranslatableText)),
    };
    let result = match result {
        Ok(result) => result,
        Err(NotTranslated::Skipped(reason)) => {
            let outcome = skip(reason);
            if edit_leaves_nothing_to_translate(reason) {
                info!(
                    "Edit of {original_event_id} leaves nothing to translate ({}): \
                     redacting translation {bot_event_id}",
                    reason.as_str()
                );
                // marked before it goes (the mark is the translation's row), let go if it stays
                let taken = &state.taken_away;
                if let Err(e) = taken.mark(original_event_id.as_str()).await {
                    warn!("Failed to keep that the translation of {original_event_id} goes: {e:#}");
                }
                if !redact_translation(&state, room.room_id(), &original_event_id).await {
                    if let Err(e) = taken.forget(original_event_id.as_str()).await {
                        warn!("Failed to let go that the translation of {original_event_id} was taken away: {e:#}");
                    }
                }
            }
            return outcome;
        }
        // Transient or not, the old translation stays; an edit is not retried later, a newer
        // edit could have replaced it by then.
        Err(NotTranslated::Failed(_)) => return CoreOutcome::Failed { retry_later: false },
    };

    let view = translation_view(&result.lines, translation.silent_messages);
    info!("Editing bot translation {bot_event_id} for edit of {original_event_id}");
    // through live: in order, and not to the text the translation shows already
    let edited = state
        .ledger
        .edit(&state.edits, original_event_id.as_str(), |entry| {
            (entry.room == room.room_id()).then(|| view.clone())
        })
        .await;
    let out = matches!(&edited, Ok(edited)
        if !edited.is_empty() && edited.iter().all(|(_, e)| *e == live::Edited::Out));
    record_translated(
        &state.stats,
        &original_event_id,
        &room_id,
        "-",
        msgtype_label,
        "edit",
        &result.lang,
        &line_targets(&result.lines),
        out,
        started.elapsed(),
    );
    match edited {
        Ok(_) if out => CoreOutcome::Translated,
        Ok(edited) => {
            error!("Failed to send translation edit: {edited:?}");
            CoreOutcome::Failed { retry_later: false }
        }
        Err(e) => {
            error!("Failed to send translation edit: {e:#}");
            CoreOutcome::Failed { retry_later: false }
        }
    }
}

/// An edit by its sender of `original`, whose translation an earlier edit took away: the
/// original as it is now (its thread, `new_content`) is translated as a new message would be,
/// over [`Ledger::send_anew`]. Like an edit, it is not tried again later once it is read.
async fn translate_anew(
    state: BotState,
    room: Room,
    sender: &UserId,
    original: OwnedEventId,
    new_content: RoomMessageEventContentWithoutRelation,
) -> CoreOutcome {
    let started = Instant::now();
    let fetched = match Original::ask(&room, &original, sender).await {
        Original::BySender(fetched) => fetched,
        Original::NotBySender => {
            info!("Edit of {original} by {sender}, not by its sender: not translated anew");
            record_skip(
                &state.stats,
                &original,
                room.room_id().as_str(),
                Some(sender.as_str()),
                new_content.msgtype.msgtype(),
                "edit",
                SkipReason::EditUnknownEvent,
            );
            return CoreOutcome::Skipped;
        }
        Original::Unsure => return CoreOutcome::AskAgain,
    };
    let mut event: OriginalSyncRoomMessageEvent = match fetched.raw().deserialize_as_unchecked() {
        Ok(event) => event,
        Err(e) => {
            warn!("{original} is no message I can read to translate it anew: {e}");
            return CoreOutcome::Skipped;
        }
    };
    info!("Translating {original} anew: an edit took its translation away, this one has text");
    event.content.msgtype = new_content.msgtype;
    translate_message(&state, &room, &event, true, started).await
}

/// When a message whose every target failed transiently or by the overall deadline (the
/// backend restarting, say) is tried again: 5 minutes after the first failure, 15 after the
/// second (20 in all); a third is given up (the pipeline's `retries`, 3 in all).
pub(crate) const RETRY_AFTER_FAILURE: [Duration; 2] =
    [Duration::from_secs(5 * 60), Duration::from_secs(15 * 60)];

/// The wait before the next try of a message that failed when handed over as `origin`.
pub(crate) fn retry_after_failure(origin: Origin) -> Duration {
    match origin {
        Origin::Retry => RETRY_AFTER_FAILURE[1],
        _ => RETRY_AFTER_FAILURE[0],
    }
}
