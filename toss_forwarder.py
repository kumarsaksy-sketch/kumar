"""Railway-safe Telegram toss forwarder (Telethon 1.x)."""
import asyncio
import html
import logging
import os
import re
import sys
import time
from collections import OrderedDict
from datetime import datetime, timezone

MAX_MSG_LEN = 100
DEDUP_EXPIRY_SECS = 300
DEFAULT_POLL_SECS = 5.0
POLL_MAX_AGE_SECS = 60
POLL_BATCH = 50
log = logging.getLogger('toss_forwarder')

_TOSS_PHRASE = re.compile(
    r'WON\s+THE\s+TOSS\s+(?:AND\s+)?(?:DECIDED|CHOSE|OPTED?|ELECTED|CALLED|SELECTED)\s+(?:TO\s+)?',
    re.IGNORECASE,
)
_DECISION = re.compile(r'\b(BAT|BOWL|COURT)\b', re.IGNORECASE)
_TAGS = re.compile(r'[\U000E0000-\U000E007F]')
_NON_TEAM = re.compile(r'[^a-z0-9]')
_TICK_END = re.compile(r'[✔✅✓☑][✔✅✓☑\ufe0f\s]*$')
_RESULT_SUFFIX = re.compile(r'(?:\s+FIRST\b)?(?:\s*[✔✅✓☑]\ufe0f?)*', re.IGNORECASE)
_LINK = re.compile(r'(?:https?://|tg://|www\.|(?:t|telegram)\.me/)', re.IGNORECASE)


def parse_toss(text: str, strict: bool = False):
    """Return (dedup key, original-format HTML) or None. No network or disk I/O."""
    if not text:
        return None
    raw = text.replace('*', '')
    raw_phrase = _TOSS_PHRASE.search(raw)
    if not raw_phrase or _TOSS_PHRASE.search(raw, raw_phrase.end()):
        return None
    # Ignore unrelated lines above the result. If the team was on its own
    # line, retain that immediately preceding line.
    start = raw.rfind('\n', 0, raw_phrase.start()) + 1
    if not raw[start:raw_phrase.start()].strip() and start:
        prev = raw[:start].rstrip()
        start = prev.rfind('\n') + 1
    normal = ' '.join(raw[start:].split())
    phrase = _TOSS_PHRASE.search(normal)
    if not phrase:
        return None
    # Only the decision after the toss phrase matters, not a word in a team name.
    decision = _DECISION.match(normal, phrase.end())
    if not decision:
        return None
    # Keep only the toss result, optional FIRST, and adjacent checkmarks.
    # Everything after that is discarded, including multiline promotional URLs.
    suffix = _RESULT_SUFFIX.match(normal, decision.end())
    clean = normal[:suffix.end()].rstrip()
    # Apply the existing length limit to the result, not the discarded promotion.
    if (len(_TAGS.sub('', clean)) > MAX_MSG_LEN or _LINK.search(clean)
            or re.search(r'(?<!\w)@[a-zA-Z0-9_]{3,}', clean)):
        return None
    team = _NON_TEAM.sub('', normal[:phrase.start()].encode('ascii', 'ignore').decode().lower())
    if not team or (strict and not _TICK_END.search(clean)):
        return None
    return f'{team}|{decision.group(1).lower()}', f'<b>{html.escape(clean, quote=False)}</b>'


def is_toss_message(text: str) -> bool:
    return parse_toss(text) is not None


class Dedup:
    """Reserve during send; retain successful keys for five minutes only."""
    def __init__(self, ttl=DEDUP_EXPIRY_SECS, clock=time.monotonic):
        self.ttl = ttl
        self.clock = clock
        self.recent = OrderedDict()
        self.pending = set()

    def reserve(self, key):
        now = self.clock()
        while self.recent:
            oldest = next(iter(self.recent))
            if now - self.recent[oldest] <= self.ttl:
                break
            self.recent.popitem(last=False)
        if key in self.pending or key in self.recent:
            return False
        self.pending.add(key)
        return True

    def finish(self, key, success):
        self.pending.discard(key)
        if success:
            self.recent[key] = self.clock()


class Forwarder:
    def __init__(self, client, target, dedup, strict=False, auth_errors=()):
        self.client = client
        self.target = target
        self.dedup = dedup
        self.strict = strict
        self.auth_errors = auth_errors
        self.auth_failure = False

    async def handle(self, event):
        await self.handle_message(event.message, 'live')

    async def handle_message(self, message, origin):
        entered = time.perf_counter()
        received = datetime.now(timezone.utc)
        result = parse_toss(message.raw_text or '', self.strict)
        if result is None:
            return
        key, formatted = result
        if not self.dedup.reserve(key):
            return
        success = False
        try:
            age_ms = None
            if message.date:
                published = message.date
                if published.tzinfo is None:
                    published = published.replace(tzinfo=timezone.utc)
                age_ms = (received - published).total_seconds() * 1000
            send_start = time.perf_counter()
            filter_ms = (send_start - entered) * 1000
            await self.client.send_message(self.target, formatted, parse_mode='html', link_preview=False)
            send_ms = (time.perf_counter() - send_start) * 1000
            success = True
            log.info('SENT | via=%s | source_age_ms=%s | filter_ms=%.3f | send_ms=%.1f | handler_ms=%.1f | %s',
                     origin, 'n/a' if age_ms is None else f'{age_ms:.0f}', filter_ms, send_ms,
                     (time.perf_counter() - entered) * 1000, formatted)
        except self.auth_errors as exc:
            self.auth_failure = True
            log.error('Telegram authorization lost (%s). Generate a new session locally.', type(exc).__name__)
            # Disconnect outside this handler: Telethon cancels handlers on disconnect.
            asyncio.create_task(self.client.disconnect())
        except Exception as exc:
            # Telethon handles its own RPC retries and short flood waits. Do not
            # blindly resend an ambiguous network failure (could duplicate a post).
            log.error('Send failed for %s: %s', key, exc)
        finally:
            self.dedup.finish(key, success)



def message_age_seconds(message):
    date = getattr(message, 'date', None)
    if date is None:
        return float('inf')
    if date.tzinfo is None:
        date = date.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - date).total_seconds()


class HistoryBackup:
    """Independent history check; never replaces or blocks live event delivery."""
    def __init__(self, client, source, forwarder, interval):
        self.client = client
        self.source = source
        self.forwarder = forwarder
        self.interval = interval
        self.cursor = None

    async def check(self):
        if self.cursor is None:
            latest = await self.client.get_messages(self.source, limit=1)
            self.cursor = latest[0].id if latest else 0
            return 0
        # Oldest first, so a burst larger than a batch cannot skip messages.
        messages = await self.client.get_messages(
            self.source, min_id=self.cursor, reverse=True, limit=POLL_BATCH,
            wait_time=0,
        )
        fresh = []
        for message in messages:
            if message.id <= self.cursor:
                continue
            self.cursor = message.id
            if message_age_seconds(message) <= POLL_MAX_AGE_SECS:
                fresh.append(message)
        # Same handler + same reservation table as the live stream.
        if fresh:
            await asyncio.gather(*(self.forwarder.handle_message(m, 'backup') for m in fresh))
        return len(messages)

    async def run(self, auth_errors, flood_error):
        delay = self.interval
        while True:
            try:
                await self.check()
                delay = self.interval
            except asyncio.CancelledError:
                raise
            except auth_errors as exc:
                self.forwarder.auth_failure = True
                log.error('Backup authorization lost: %s', type(exc).__name__)
                asyncio.create_task(self.client.disconnect())
                return
            except flood_error as exc:
                delay = max(self.interval, exc.seconds + 1)
                log.warning('Backup rate limited; waiting %.0fs; live listener remains enabled.', delay)
            except Exception as exc:
                delay = min(max(self.interval, delay * 2), 60)
                log.warning('Backup history check failed (%s); retry in %.0fs; live listener remains enabled.',
                            type(exc).__name__, delay)
            await asyncio.sleep(delay)

def channel_ref(value):
    value = value.strip()
    return int(value) if re.fullmatch(r'-?\d+', value) else value


async def resolve_channels(client, source_ref, target_ref):
    """Resolve input peers once; a fresh StringSession may need a dialog scan."""
    from telethon import utils
    refs = [source_ref, target_ref]
    resolved = [None, None]
    for idx, ref in enumerate(refs):
        try:
            resolved[idx] = await client.get_input_entity(ref)
        except ValueError:
            pass
    if any(peer is None for peer in resolved):
        async for dialog in client.iter_dialogs():
            for idx, ref in enumerate(refs):
                if resolved[idx] is not None:
                    continue
                username = getattr(dialog.entity, 'username', None)
                if (isinstance(ref, int) and dialog.id == ref) or (
                    isinstance(ref, str) and username and ref.lstrip('@').lower() == username.lower()
                ):
                    resolved[idx] = dialog.input_entity
            if all(peer is not None for peer in resolved):
                break
    if any(peer is None for peer in resolved):
        missing = ', '.join(str(ref) for ref, peer in zip(refs, resolved) if peer is None)
        raise ValueError(f'Cannot resolve {missing}. Check membership and channel ID/username.')
    if utils.get_peer_id(resolved[0]) == utils.get_peer_id(resolved[1]):
        raise ValueError('Source and target must be different channels.')
    return resolved


def config():
    from dotenv import load_dotenv
    load_dotenv()
    api_id = int(os.getenv('API_ID', '0'))
    api_hash = os.getenv('API_HASH', '').strip()
    session = os.getenv('TELEGRAM_SESSION', '').strip()
    source = os.getenv('SOURCE_CHANNEL', '').strip()
    target = os.getenv('TARGET_CHANNEL', '').strip()
    strict = os.getenv('STRICT_TOSS_FILTER', 'false').lower() in ('1', 'true', 'yes')
    if not all((api_id, api_hash, session, source, target)):
        raise ValueError('Set API_ID, API_HASH, TELEGRAM_SESSION, SOURCE_CHANNEL and TARGET_CHANNEL.')
    poll = float(os.getenv('BACKUP_POLL_SECONDS', str(DEFAULT_POLL_SECS)))
    if poll != 0 and not 5 <= poll <= 300:
        raise ValueError('BACKUP_POLL_SECONDS must be 0 or between 5 and 300.')
    return api_id, api_hash, session, channel_ref(source), channel_ref(target), strict, poll


async def main():
    from telethon import TelegramClient, events, errors
    from telethon.sessions import StringSession
    auth_errors = (errors.UnauthorizedError, errors.AuthKeyDuplicatedError)
    try:
        api_id, api_hash, session, source_ref, target_ref, strict, poll = config()
        # Validate serialization without printing the session or opening a connection.
        if StringSession(session).auth_key is None:
            raise ValueError('Missing session authorization key')
    except Exception as exc:
        log.critical('Configuration invalid: %s', type(exc).__name__)
        log.critical('Check Railway variables and generate a valid TELEGRAM_SESSION locally.')
        return

    dedup = Dedup()
    delay = 2
    backup_cursor = None
    while True:
        client = TelegramClient(
            StringSession(session), api_id, api_hash,
            auto_reconnect=True, connection_retries=5, retry_delay=1,
            sequential_updates=False, flood_sleep_threshold=60, catch_up=False,
        )
        backup_task = None
        backup = None
        try:
            log.info('Starting | source=%s | target=%s', source_ref, target_ref)
            # Never call start() or request an OTP on Railway.
            await client.connect()
            if await client.get_me() is None:
                log.critical('Session not authorized. Stop deployment and regenerate TELEGRAM_SESSION locally.')
                return
            source, target = await resolve_channels(client, source_ref, target_ref)
            forwarder = Forwarder(client, target, dedup, strict, auth_errors)
            client.add_event_handler(forwarder.handle, events.NewMessage(chats=[source]))
            if poll:
                backup = HistoryBackup(client, source, forwarder, poll)
                backup.cursor = backup_cursor
                backup_task = asyncio.create_task(backup.run(auth_errors, errors.FloodWaitError))
            log.info('READY | live updates | backup_poll=%ss | 5-minute dedup | strict_filter=%s', poll, strict)
            delay = 2
            await client.run_until_disconnected()
            if forwarder.auth_failure:
                return
            log.warning('Disconnected; reconnecting.')
        except auth_errors as exc:
            log.critical('Session invalid (%s). Generate a new TELEGRAM_SESSION locally.', type(exc).__name__)
            return
        except (ValueError, errors.ChannelPrivateError, errors.UsernameInvalidError, errors.UsernameNotOccupiedError) as exc:
            log.critical('Channel/configuration error: %s', exc)
            return
        except errors.FloodWaitError as exc:
            delay = max(delay, exc.seconds)
            log.warning('Telegram rate limit; respecting wait of %s seconds.', exc.seconds)
        except Exception as exc:
            log.exception('Connection/update failure: %s', exc)
        finally:
            if backup_task is not None:
                backup_task.cancel()
                await asyncio.gather(backup_task, return_exceptions=True)
                backup_cursor = backup.cursor
            try:
                await client.disconnect()
            except Exception as exc:
                log.warning('Disconnect cleanup failed: %s', type(exc).__name__)
        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format='%(asctime)s [%(levelname)s] %(message)s')
    # Suppress routine update-difference messages, keep warnings and errors.
    logging.getLogger('telethon').setLevel(logging.WARNING)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
