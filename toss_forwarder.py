"""Railway-safe Telegram toss forwarder (Telethon 1.x)."""
import asyncio
import hashlib
import html
import logging
import os
import re
import sys
import time
from collections import OrderedDict
from datetime import datetime, timezone

VERSION = "result-only-v4"
MAX_MSG_LEN = 250
DEDUP_EXPIRY_SECS = 3600
DEFAULT_POLL_SECS = 5.0
POLL_MAX_AGE_SECS = 120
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
_LINK = re.compile(r'(?:https?://|tg://|www\.|(?:t|telegram)\.me/|(?<!\w)[a-z0-9-]+(?:\.[a-z0-9-]+)*\.(?:com|net|org|io|me|in|co|app|xyz|link)(?=\b|/)|(?<!\w)@[a-zA-Z0-9_]{3,})', re.IGNORECASE)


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
    if len(_TAGS.sub('', clean)) > MAX_MSG_LEN or _LINK.search(clean):
        return None
    team = _NON_TEAM.sub('', normal[:phrase.start()].encode('ascii', 'ignore').decode().lower())
    if not team or (strict and not _TICK_END.search(clean)):
        return None
    return f'{team}|{decision.group(1).lower()}', f'<b>{html.escape(clean, quote=False)}</b>'


def is_toss_message(text: str) -> bool:
    return parse_toss(text) is not None


class Dedup:
    """Reserve during send; retain successful message IDs for one hour."""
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


def message_time(message):
    date = getattr(message, 'edit_date', None) or getattr(message, 'date', None)
    if date is not None and date.tzinfo is None:
        date = date.replace(tzinfo=timezone.utc)
    return date


def random_id_for(source_id, target_id, message_id):
    # Stable per source message/destination; reuse on retries after uncertain RPCs.
    data = f'{source_id}:{target_id}:{message_id}'.encode()
    return int.from_bytes(hashlib.blake2b(data, digest_size=8).digest(), 'little', signed=True) or 1


async def send_clean(client, target, text, random_id):
    from telethon.tl.functions.messages import SendMessageRequest
    from telethon.tl.types import MessageEntityBold
    # Only a fresh text message. No copied entities, hidden URLs, reply, quote or media.
    if _LINK.search(text) or not parse_toss(text):
        raise ValueError('Outgoing text failed safety validation')
    result = await client(SendMessageRequest(
        peer=target, message=text, random_id=random_id, no_webpage=True,
        entities=[MessageEntityBold(offset=0, length=len(text.encode('utf-16-le')) // 2)],
    ))
    for update in getattr(result, 'updates', ()):
        if getattr(update, 'random_id', None) == random_id:
            return getattr(update, 'id', None)
    return getattr(result, 'id', None)


class Forwarder:
    def __init__(self, client, target, dedup, strict=False, auth_errors=(),
                 flood_error=(), duplicate_error=(), source_id=0, target_id=0,
                 started=None, sender=send_clean):
        self.client = client
        self.target = target
        self.dedup = dedup
        self.strict = strict
        self.auth_errors = auth_errors
        self.flood_error = flood_error
        self.duplicate_error = duplicate_error
        self.source_id = source_id
        self.target_id = target_id
        self.started = started or datetime.now(timezone.utc)
        self.sender = sender
        self.auth_failure = False
        self.retry_after = {}
        self.flood_until = 0.0

    async def handle(self, event):
        await self.handle_message(event.message, 'live')

    async def handle_edit(self, event):
        await self.handle_message(event.message, 'edit')

    async def handle_message(self, message, origin):
        entered = time.perf_counter()
        received = datetime.now(timezone.utc)
        published = message_time(message)
        if published is None or published < self.started or (received - published).total_seconds() > POLL_MAX_AGE_SECS:
            return
        key = message.id  # source channel is fixed; different posts must not collide
        now = time.monotonic()
        # Bound failed-send retry state; preserve any active backoff.
        for old_key, until in list(self.retry_after.items()):
            if until < now - POLL_MAX_AGE_SECS:
                self.retry_after.pop(old_key, None)
        if now < max(self.flood_until, self.retry_after.get(key, 0)):
            return
        if key in self.dedup.pending:
            return
        result = parse_toss(message.raw_text or '', self.strict)
        if result is None:
            if origin != 'backup' and 'WON THE TOSS' in ' '.join((message.raw_text or '').upper().split()):
                log.info('SKIP | via=%s | source_id=%s | result filter rejected', origin, key)
            return
        _, formatted = result
        clean = html.unescape(formatted[3:-4])
        # Last line of defense: validate the exact outgoing text independently of source entities.
        if _LINK.search(clean) or not self.dedup.reserve(key):
            return
        success = False
        try:
            send_start = time.perf_counter()
            filter_ms = (send_start - entered) * 1000
            dest_id = await self.sender(self.client, self.target, clean,
                                        random_id_for(self.source_id, self.target_id, key))
            success = True
            log.info('SENT | version=%s | via=%s | source_id=%s | dest_id=%s | source_age_ms=%.0f | filter_ms=%.3f | send_ms=%.1f | %s',
                     VERSION, origin, key, dest_id, (received - published).total_seconds()*1000,
                     filter_ms, (time.perf_counter()-send_start)*1000, clean)
        except self.duplicate_error:
            success = True
            log.info('CONFIRMED previously used random_id | source_id=%s', key)
        except self.auth_errors as exc:
            self.auth_failure = True
            log.error('Telegram authorization lost (%s). Generate a new session locally.', type(exc).__name__)
            asyncio.create_task(self.client.disconnect())
        except self.flood_error as exc:
            self.flood_until = time.monotonic() + exc.seconds + 1
            log.warning('SEND rate limited | source_id=%s | wait=%ss', key, exc.seconds)
        except Exception as exc:
            self.retry_after[key] = time.monotonic() + 5
            log.warning('SEND failed | source_id=%s | %s | backup may retry with same random_id', key, type(exc).__name__)
        finally:
            self.dedup.finish(key, success)
            if success:
                self.retry_after.pop(key, None)


class HistoryBackup:
    """Recheck overlapping recent history, including edits and failed sends."""
    def __init__(self, client, source, forwarder, interval):
        self.client = client
        self.source = source
        self.forwarder = forwarder
        self.interval = interval

    async def check(self):
        messages = await self.client.get_messages(self.source, limit=POLL_BATCH)
        # Reverse Telegram's newest-first history; the live listener is independent.
        await asyncio.gather(*(self.forwarder.handle_message(m, 'backup') for m in reversed(messages)))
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
                log.warning('Backup history check failed (%s); retry in %.0fs', type(exc).__name__, delay)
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
    from telethon import TelegramClient, events, errors, utils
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
    started = datetime.now(timezone.utc).replace(microsecond=0)
    while True:
        client = TelegramClient(
            StringSession(session), api_id, api_hash,
            auto_reconnect=True, connection_retries=5, retry_delay=1,
            sequential_updates=False, flood_sleep_threshold=0, catch_up=False,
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
            forwarder = Forwarder(client, target, dedup, strict, auth_errors,
                                  errors.FloodWaitError, errors.RandomIdDuplicateError,
                                  utils.get_peer_id(source), utils.get_peer_id(target), started)
            client.add_event_handler(forwarder.handle, events.NewMessage(chats=[source]))
            client.add_event_handler(forwarder.handle_edit, events.MessageEdited(chats=[source]))
            if poll:
                backup = HistoryBackup(client, source, forwarder, poll)
                backup_task = asyncio.create_task(backup.run(auth_errors, errors.FloodWaitError))
            log.info('READY | version=%s | live+edits | backup_poll=%ss | per-message dedup | strict_filter=%s', VERSION, poll, strict)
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
