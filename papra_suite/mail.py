"""Mail ingestion: parsing helpers, the sync IMAP session, and the poller.

This module owns the only imaplib usage in the service; every IMAP call is
executed via asyncio.to_thread by the poller (decisions doc §3).
"""

import asyncio
import hashlib
import imaplib
import logging
import re
import sqlite3
import ssl
from dataclasses import dataclass, field, replace
from email import message_from_bytes
from email.header import decode_header, make_header
from email.message import Message
from uuid import uuid4

from papra_suite.allowlist import (
    AMBIGUOUS_FROM,
    DENY_MALFORMED,
    PERMISSION,
    AllowList,
    extract_from_field,
)
from papra_suite.logging_setup import SECRET_REGISTRY
from papra_suite.papra_client import PapraClient, PapraError
from papra_suite.pipeline import (
    enqueue_index_job,
    enqueue_ocr_job,
    legacy_writers_enabled,
)
from papra_suite.routing import resolve_target_org
from papra_suite.store import Mailbox, Org, Store, sanitize_event_text, validate_uid_boundary

logger = logging.getLogger(__name__)

# imaplib's implicit TLS context verifies NOTHING (CERT_NONE, no hostname
# check): an on-path attacker with any self-signed certificate would capture
# the mailbox LOGIN credentials. One shared module-level context carries the
# platform trust store and hostname checking into every TLS connection
# (contexts are safe to share: the handshake is per-connection state).
_SSL_CONTEXT = ssl.create_default_context()

MAX_FILENAME_LENGTH = 120
PDF_MAGIC = b"%PDF-"

# Memory hardening for fetch_since: a single fetched message larger than
# MAX_MESSAGE_BYTES is skipped (counted as processed so the poll advances);
# a poll stops fetching once accumulated bytes exceed MAX_POLL_BYTES — the
# remaining messages stay for the next poll (correct re-fetch semantics).
MAX_MESSAGE_BYTES = 25 * 1024 * 1024
MAX_POLL_BYTES = 100 * 1024 * 1024


def has_credential_delimiter(value: str) -> bool:
    """IMAP quoting does not escape CR/LF; NUL is not a valid command byte.

    Do not strip or normalize credentials: Unicode and whitespace are preserved.
    """
    return any(c in value for c in "\r\n\x00")


@dataclass
class Attachment:
    filename: str
    content: bytes


@dataclass
class FetchBatch:
    """Result of one fetch_since pass.

    messages: (uid, raw) pairs below the per-message cap, in uid order.
    oversized_uids: messages above MAX_MESSAGE_BYTES — the poller skips
    them without parsing but still advances last_seen past them.
    """
    messages: list[tuple[int, bytes]] = field(default_factory=list)
    oversized_uids: list[int] = field(default_factory=list)
    # (uid, verdict, from_field) for messages refused on their headers alone: the
    # body was never requested, so a refused sender costs a header read, not a
    # download plus a MIME parse. The From: text travels with the verdict because
    # the refusal happens in the header stage and `parse_message`, which normally
    # extracts it, never runs for a refused message. This is the only moment the
    # refused address is in hand, and a record of "whom did we refuse" written
    # later could only be written by re-fetching the header — so the row would go
    # out without the one fact the operator asks for. It is the raw field text
    # rather than a parsed address because for the malformed verdict there IS no
    # address, and the unparseable text is the evidence.
    denied: list[tuple[int, str, str]] = field(default_factory=list)


@dataclass
class ParsedMessage:
    message_id: str | None
    subject: str | None
    pdf_attachments: list[Attachment] = field(default_factory=list)
    skipped_attachments: list[str] = field(default_factory=list)
    # The raw From: header text, NOT a parsed address: the allow-list parses it
    # and decides what counts as malformed. Duplicated From: fields are joined
    # so the parser sees two addresses and calls it malformed rather than
    # picking whichever identity the attacker happened to offer.
    from_header: str | None = None
    recipient_headers: list[str] = field(default_factory=list)


def sniff_is_pdf(data: bytes) -> bool:
    """PDF detection by magic bytes only — mail clients mislabel mime types."""
    return data.startswith(PDF_MAGIC)


def sanitize_filename(name: str | None) -> str:
    """Strip path components and control chars; cap length; never empty."""
    if not name:
        return "document.pdf"
    # take the basename regardless of separator style
    name = re.split(r"[/\\]", name)[-1]
    name = "".join(ch for ch in name if ch.isprintable() and not ch.isspace() or ch == " ")
    name = name.strip()
    stem, dot, _suffix = name.rpartition(".")
    if not name or (dot and not stem.strip()):
        return "document.pdf"
    name = name.strip(".")
    if not name:
        return "document.pdf"
    if len(name) > MAX_FILENAME_LENGTH:
        stem, dot, suffix = name.rpartition(".")
        if dot and len(suffix) <= 10:
            name = name[: MAX_FILENAME_LENGTH - len(suffix) - 1] + "." + suffix
        else:
            name = name[:MAX_FILENAME_LENGTH]
    return name


def _attachment_name(part: Message) -> str:
    raw = part.get_filename() or "attachment"
    return sanitize_filename(raw)


def parse_message(raw: bytes) -> ParsedMessage:
    """Parse a raw MIME message; classify attachments by magic bytes, not labels."""
    message = message_from_bytes(raw)
    # Exactly one From field or there is nothing to adjudicate: duplicate
    # fields are ambiguous by construction and are never joined into one string
    # for the parser to resolve at its leisure.
    from_fields = [v for k, v in message.items() if k.lower() == "from"]
    recipient_headers: list[str] = []
    for header_name, header_value in message.items():
        if header_name.lower() in ("to", "delivered-to", "x-original-to"):
            if header_value is not None:
                recipient_headers.append(re.sub(r"\r?\n[ \t]+", " ", str(header_value)))
    subject_headers = [v for k, v in message.items() if k.lower() == "subject"]
    decoded_subjects = [_decode_header_value(value) for value in subject_headers]
    parsed = ParsedMessage(
        message_id=message.get("Message-ID"),
        subject="\n".join(value or "" for value in decoded_subjects)
        if decoded_subjects else None,
        from_header=from_fields[0] if len(from_fields) == 1 else AMBIGUOUS_FROM,
        recipient_headers=recipient_headers,
    )
    for part in message.walk():
        if part.get_content_maintype() == "multipart":
            continue
        payload = part.get_payload(decode=True)
        filename = part.get_filename()
        if payload is None:
            # message/rfc822 forwards carry a nested message, not bytes (the
            # walk below already descends into them and extracts their PDFs).
            # A NAMED part landing here is an attachment the spec says must
            # be logged and skipped — never silently dropped into neither list.
            if filename is not None:
                name = sanitize_filename(_decode_header_value(filename))
                parsed.skipped_attachments.append(name)
                logger.info("skipped non-pdf attachment %s (no decodable payload)", name)
            continue
        if filename is None:
            # body text or an inline part without a name: not an attachment —
            # unless the payload smells like a PDF (body text never starts
            # with %PDF-): a filename-less application/pdf part must be
            # ingested under the fallback name, not silently dropped.
            if sniff_is_pdf(payload):
                parsed.pdf_attachments.append(Attachment(sanitize_filename(None), payload))
            continue
        # RFC 2047 encoded words survive get_filename() undecoded; decode
        # before sanitizing or the encoded word becomes the document name
        # (and M3's title worker falls back to it). Same ruling as the subject.
        filename = _decode_header_value(filename)
        if sniff_is_pdf(payload):
            parsed.pdf_attachments.append(Attachment(sanitize_filename(filename), payload))
        else:
            parsed.skipped_attachments.append(sanitize_filename(filename))
    return parsed


def _decode_header_value(raw: str | None) -> str | None:
    """Decode RFC 2047 encoded words (e.g. =?utf-8?Q?...?=) so the subject
    filter matches German mail; fall back to the raw string on any error."""
    if raw is None:
        return None
    try:
        return str(make_header(decode_header(raw)))
    except Exception:  # noqa: BLE001 - decoding must never break parsing
        return raw


def dedup_hash(mailbox_id: str, message_id: str | None, filename: str, size: int) -> str:
    basis = f"{mailbox_id}\x00{message_id or ''}\x00{filename}\x00{size}"
    return hashlib.sha256(basis.encode()).hexdigest()


def content_dedup_hash(mailbox_id: str, message_id: str | None, filename: str,
                       size: int, file_hash: str, *,
                       routed_org_id: str | None = None) -> str:
    """Versioned key: legacy metadata alone must never authorize a skip.

    When routed to a non-default organisation (`routed_org_id` is set), scope
    the dedup key to that target Papra org ID so multi-alias delivery and
    replay after adding/changing routing rules do not falsely collide across
    organisations. Default-org deliveries pass `routed_org_id=None` to keep
    exact backwards compatibility with existing dedup rows.
    """
    legacy_hash = dedup_hash(mailbox_id, message_id, filename, size)
    basis = f"{legacy_hash}\x00{file_hash}"
    if routed_org_id is not None:
        basis = f"{basis}\x00org:{routed_org_id}"
    return "v2:" + hashlib.sha256(basis.encode()).hexdigest()


def compute_file_hash(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


VANISHED = object()  # validated absence, not "could not read"


def _unquoted(prefix: bytes) -> str:
    """A FETCH response prefix as text, with quoted strings collapsed.

    Quoted values are data, not attributes: an INTERNALDATE or a ENVELOPE that
    happens to contain the text "UID 9" must not be read as the message's uid.
    """
    return re.sub(rb'"[^"]*"', b'""', prefix).decode("ascii", errors="replace")


class MailboxSession:
    """Sync imaplib wrapper — every method runs inside asyncio.to_thread."""

    def __init__(self, *, host: str, port: int, username: str, password: str,
                 ssl_mode: str) -> None:
        self._host = host
        self._port = port
        self._username = username
        self._password = password
        self._ssl_mode = ssl_mode
        self._imap: imaplib.IMAP4 | None = None

    def connect(self) -> None:
        # Protect legacy/direct rows too, before any socket or TLS negotiation.
        if (has_credential_delimiter(self._username)
                or has_credential_delimiter(self._password)):
            raise ValueError("invalid_imap_credentials")
        # Fail-closed on an unrecognized ssl_mode (legacy/hand-edited rows):
        # an unknown value must never silently fall through to plaintext
        # IMAP, which would send the credentials in cleartext.
        # timeout: a stalled server must fail the poll (and count toward the
        # failure accounting), not wedge the poll task forever on a socket read
        if self._ssl_mode == "ssl":
            self._imap = imaplib.IMAP4_SSL(
                self._host, self._port, ssl_context=_SSL_CONTEXT, timeout=30
            )
        elif self._ssl_mode == "starttls":
            self._imap = imaplib.IMAP4(self._host, self._port, timeout=30)
            self._imap.starttls(ssl_context=_SSL_CONTEXT)
        elif self._ssl_mode == "plain":
            self._imap = imaplib.IMAP4(self._host, self._port, timeout=30)
        else:
            raise ValueError(
                f"unknown ssl_mode {self._ssl_mode!r}; refusing to connect "
                "(valid: ssl, starttls, plain)"
            )
        self._imap.login(self._username, self._password)

    def probe_inbox_readonly(self) -> None:
        """EXAMINE only: no UID reads, cursor changes or message mutations."""
        status, _ = self._imap.select("INBOX", readonly=True)
        if status != "OK":
            raise imaplib.IMAP4.error("EXAMINE failed")

    def read_activation_boundary(self) -> tuple[str, int]:
        """EXAMINE metadata only, with no fallback epoch or message operations."""
        self.probe_inbox_readonly()

        epoch = self._read_uid_metadata("UIDVALIDITY")
        next_value = self._read_uid_metadata("UIDNEXT")
        uid_next = int(next_value)
        validate_uid_boundary(epoch, uid_next)
        return epoch, uid_next

    def _read_uid_metadata(self, name: str) -> str:
        response = self._imap.response(name)
        if not isinstance(response, tuple) or len(response) != 2:
            raise ValueError("invalid_uid_metadata")
        kind, data = response
        if (kind not in (name, "OK") or not isinstance(data, list) or len(data) != 1
                or not isinstance(data[0], bytes)):
            raise ValueError("invalid_uid_metadata")
        match = re.fullmatch(rb"(?:" + name.encode("ascii") + rb" )?([1-9][0-9]{0,9})",
                             data[0])
        if match is None:
            raise ValueError("invalid_uid_metadata")
        value = match[1].decode("ascii")
        validate_uid_boundary(value, 1)
        return value

    def select_inbox(self) -> str:
        status, _ = self._imap.select("INBOX")
        if status != "OK":
            raise imaplib.IMAP4.error("select INBOX failed")
        return self._read_uid_metadata("UIDVALIDITY")

    def fetch_since(self, last_seen_uid: int | None, admit=None) -> FetchBatch:
        if last_seen_uid is None:
            status, data = self._imap.uid("SEARCH", None, "ALL")
        else:
            status, data = self._imap.uid("SEARCH", None, f"UID {last_seen_uid + 1}:*")
        if status != "OK":
            raise imaplib.IMAP4.error("UID SEARCH failed")
        uids = [int(u) for u in data[0].split()]
        # RFC 3501 edge: "UID n:*" must include the mailbox's last message even
        # when its uid is below n — without this filter such servers would cause
        # a perpetual re-fetch of the last message (benign but wasteful).
        uids = [u for u in uids if last_seen_uid is None or u > last_seen_uid]
        uids.sort()
        batch = FetchBatch()
        total_bytes = 0
        for uid in uids:
            if total_bytes > MAX_POLL_BYTES:
                remaining = len(uids) - len(batch.messages) - len(batch.oversized_uids)
                logger.info(
                    "poll byte cap reached (%d > %d); %d message(s) left for the next poll",
                    total_bytes, MAX_POLL_BYTES, remaining,
                )
                break
            # Pre-check the message size via a cheap metadata-only fetch
            # (RFC822.SIZE) before requesting the body: a hostile oversized
            # message must not be fully read into RAM just to be skipped.
            size = self._rfc822_size(uid)
            if size is VANISHED:
                logger.warning("message uid=%s vanished before fetch; skipping", uid)
                continue
            total_bytes += size
            if size > MAX_MESSAGE_BYTES:
                # Oversized messages still count toward the aggregate cap,
                # exactly as when the bytes crossed the wire into this process.
                logger.warning(
                    "message uid=%s exceeds the per-message cap (%d bytes); "
                    "skipping without fetching the body",
                    uid, MAX_MESSAGE_BYTES,
                )
                batch.oversized_uids.append(uid)
                continue
            if admit is not None:
                # Decide on the headers BEFORE asking for the body. The
                # alternative — download 20 MB, parse it, then notice the
                # sender is not allowed — is the cost this ordering exists to
                # remove, and it is the difference between a junk folder being
                # cheap to refuse and being a bandwidth bill.
                header = self._fetch_literal(uid, "[HEADER]")
                if header is None:
                    logger.warning("message uid=%s vanished before header fetch;"
                                   " skipping", uid)
                    continue
                verdict = admit(header)
                if verdict != PERMISSION:
                    logger.info("message uid=%s refused on its headers; body not"
                                " requested", uid)
                    batch.denied.append((uid, verdict, extract_from_field(header)))
                    continue
            raw = self._fetch_literal(uid, "[]")
            if raw is None:
                logger.warning("message uid=%s vanished before fetch; skipping", uid)
                continue
            batch.messages.append((uid, raw))
        return batch

    def _fetch_literal(self, uid: int, section: str) -> bytes | None:
        """The literal for one uid, or None only if the message is GONE.

        "I could not read your answer" and "that message no longer exists" are
        different facts. The earlier code collapsed them into a skip, and a skip
        is safe only when the message is really gone: if any later message in the
        same poll succeeds, the cursor advances past the skipped uid and the
        skipped one is never searched again — mail lost with no error anywhere.
        So an unreadable shape is a failure that aborts the batch and keeps the
        cursor where it is, and it is retried next poll. A permanently unreadable
        message will eventually disable the mailbox through the failure path,
        which is the right outcome: a visible outage beats a quiet hole.
        """
        status, fetch_data = self._imap.uid("FETCH", str(uid), f"(BODY.PEEK{section})")
        if status != "OK":
            raise imaplib.IMAP4.error(f"UID FETCH failed for {uid}")
        # Servers put the literal in different places: some send unsolicited
        # items alongside it, and imaplib hands the whole tagged response back.
        # Scanning every item is what keeps a well-behaved server from being
        # read as a broken one — while a literal for ANOTHER uid is still a
        # refusal, never a message ingested and retired under the wrong uid.
        literal = None
        for entry in fetch_data or []:
            if not (isinstance(entry, tuple) and len(entry) >= 2
                    and isinstance(entry[1], bytes)):
                continue
            described = _unquoted(entry[0] if isinstance(entry[0], bytes) else b"")
            if not re.search(rf"\bUID {uid}\b", described):
                raise imaplib.IMAP4.error(
                    f"UID FETCH for {uid} returned a literal describing another "
                    f"message ({described[:60]!r}); refusing to ingest it as {uid}"
                )
            # A PARTIAL literal is an incomplete body. Ingesting half a PDF and
            # retiring the mail that contained it is worse than failing: the
            # truncated document would be OCR'd, titled and never looked at
            # again. Fail the poll; the next attempt asks for the whole thing.
            if re.search(r"\bPARTIAL\b", described):
                raise imaplib.IMAP4.error(
                    f"UID FETCH for {uid} returned a PARTIAL (truncated) literal; "
                    "refusing to ingest an incomplete document"
                )
            literal = entry[1]
        if literal is not None:
            return literal
        # No literal: benign if the message was expunged under us, and the
        # metadata probe is the cheapest way to ask. Anything else — PARTIAL,
        # untagged-only, a shape this client does not understand — means the
        # message is still there and we did not read it.
        if self._rfc822_size(uid) is VANISHED:
            return None
        raise imaplib.IMAP4.error(
            f"UID FETCH for {uid} returned no message data while the message is "
            "still present; not skipping it, because that message would never be "
            "read"
        )

    def _rfc822_size(self, uid: int) -> int | object:
        """The message's RFC822.SIZE, or VANISHED — never both meanings at once.

        Returning None for "gone" and also for "I could not read that" was the
        same bug one layer down: every caller read None as "skip it", so a
        malformed metadata response let the cursor walk past a message that was
        never decided. Absence has to be VALIDATED, not inferred from confusion.
        """
        status, fetch_data = self._imap.uid("FETCH", str(uid), "(RFC822.SIZE)")
        if status != "OK":
            raise imaplib.IMAP4.error(f"UID FETCH failed for {uid}")
        entry = fetch_data[0] if fetch_data else None
        if entry is None or entry == [None] or entry == b"":
            return VANISHED
        if not isinstance(entry, bytes):
            raise imaplib.IMAP4.error(
                f"UID FETCH for {uid} returned unreadable metadata "
                f"({entry!r:.60}); not treating that as a deleted message")
        if not re.search(rf"\bUID {uid}\b", _unquoted(entry)):
            raise imaplib.IMAP4.error(
                f"UID FETCH for {uid} returned metadata describing another message "
                f"({entry!r:.60})")
        match = re.search(rb"RFC822\.SIZE\s+(\d+)", entry)
        if match is None:
            raise imaplib.IMAP4.error(
                f"UID FETCH for {uid} carried no RFC822.SIZE; refusing to guess "
                "whether the message exists")
        return int(match.group(1))

    def mark_seen(self, uids: list[int]) -> None:
        for uid in uids:
            status, _data = self._imap.uid("STORE", str(uid), "+FLAGS", "(\\Seen)")
            if status != "OK":
                # a NO here means the flags were NOT set: the message would be
                # re-fetched forever without surfacing — raise into the
                # poller's never-raises guard (failure accounting engages)
                raise imaplib.IMAP4.error(f"UID STORE \\Seen failed for {uid}")

    def delete_and_expunge(self, uids: list[int]) -> None:
        if not uids:
            return
        for uid in uids:
            status, _data = self._imap.uid("STORE", str(uid), "+FLAGS", "(\\Deleted)")
            if status != "OK":
                raise imaplib.IMAP4.error(f"UID STORE \\Deleted failed for {uid}")
        # imaplib parses the CAPABILITY response at connect time and exposes
        # it as `capabilities` (an uppercase tuple of extension names).
        capabilities = getattr(self._imap, "capabilities", ()) or ()
        if "UIDPLUS" in capabilities:
            # RFC 4315 UID EXPUNGE: only our uids are removed — an operator's
            # flagged-but-unexpunged message is untouched.
            status, _data = self._imap.uid(
                "EXPUNGE", ",".join(str(uid) for uid in uids)
            )
            if status != "OK":
                raise imaplib.IMAP4.error("UID EXPUNGE failed")
            return
        # Fallback (no UIDPLUS): a plain EXPUNGE destroys EVERY \Deleted
        # message in the mailbox — including mail an operator flagged in
        # their own client. Only expunge when the deleted set is exactly ours;
        # otherwise skip: our \Deleted flags stay (harmless — the operator's
        # client expunges their own mail), and the messages are re-fetched
        # next poll but deduped.
        status, data = self._imap.uid("SEARCH", None, "DELETED")
        if status != "OK":
            raise imaplib.IMAP4.error("UID SEARCH DELETED failed")
        deleted = {int(u) for u in data[0].split()} if data and data[0] else set()
        if deleted == set(uids):
            status, _data = self._imap.expunge()
            if status != "OK":
                raise imaplib.IMAP4.error("EXPUNGE failed")
        else:
            logger.warning(
                "skipping expunge: %d foreign \\Deleted message(s) in the "
                "mailbox; the operator's client will expunge their own mail",
                len(deleted - set(uids)),
            )

    def close(self) -> None:
        if self._imap is not None:
            try:
                self._imap.logout()
            except Exception:  # noqa: BLE001 - closing must never raise
                pass
            self._imap = None


@dataclass
class PollResult:
    messages_scanned: int = 0
    documents_uploaded: int = 0
    attachments_skipped: int = 0
    messages_failed: int = 0
    error: str | None = None
    # appended last: the pre-existing fields keep their positional order
    oversized_skipped: int = 0
    # appended last, same reason: sender admission is a normal outcome, and it
    # is counted so "why is my invoice missing?" is a query rather than an
    # archaeology dig through logs
    senders_denied: int = 0
    malformed_senders: int = 0
    # True when the allow-list holds no usable entry: nothing was fetched,
    # nothing was ingested and nothing was retired, because pausing on a
    # half-configured gate must not consume the inbox.
    ingestion_paused: bool = False


async def poll_mailbox_once(store: Store, client: PapraClient,
                            mailbox: Mailbox, org: Org, *,
                            allowlist: AllowList) -> PollResult:
    """Poll one mailbox once. Never raises: failures land in the result and
    the mailbox's persisted error state (3 consecutive -> disabled).

    There is no per-mailbox subject filter: the dedicated-inbox design moves
    that decision in front of the software, where a human forwards what
    belongs in Papra. So every message's supported attachments are ingested,
    and what this function owes is reliability rather than judgement — upload
    before retire, the cursor-prefix rule, cancellation that marks nothing, and
    a failure path that is visible instead of quiet.
    """
    return await _poll_mailbox_once(store, client, mailbox, org,
                         allowlist=allowlist)


async def _poll_mailbox_once(store: Store, client: PapraClient, mailbox: Mailbox,
                             org: Org, *, allowlist: AllowList) -> PollResult:
    result = PollResult()
    try:
        current = store.get_mailbox(mailbox.id)
    except Exception:
        result.error = "mailbox_preflight_read_failed"
        return result
    if current is None or current.org_id != org.id:
        result.error = "mailbox_preflight_unavailable"
        return result
    mailbox = current
    SECRET_REGISTRY.add(mailbox.password)
    if mailbox.epoch_block_reason or mailbox.epoch_verification_token:
        result.ingestion_paused = True
        result.error = mailbox.epoch_block_reason or "epoch_verification_interrupted"
        return result
    if mailbox.operator_paused or allowlist.paused or not mailbox.enabled:
        result.ingestion_paused = True
        logger.warning("ingest paused for mailbox %s: %s", mailbox.id, allowlist.describe())
        return result
    try:
        routing_rules = store.list_routing_rules()
        orgs_by_id = {o.id: o for o in store.list_orgs()}
    except Exception:
        result.error = "mailbox_preflight_read_failed"
        return result
    token = uuid4().hex
    try:
        if not store.arm_mailbox_verification(mailbox, token):
            result.error = "mailbox_preflight_changed"
            return result
    except Exception:
        result.error = "mailbox_preflight_write_failed"
        return result
    mailbox = replace(mailbox, epoch_verification_token=token)
    session = MailboxSession(
        host=mailbox.host, port=mailbox.port, username=mailbox.username,
        password=mailbox.password, ssl_mode=mailbox.ssl_mode,
    )
    verification_owned = True
    epoch_hazard = False
    try:
        await asyncio.to_thread(session.connect)
        observed = None
        reason = None
        try:
            observed = await asyncio.to_thread(session.select_inbox)
            validate_uid_boundary(observed, 1)
        except ValueError:
            observed = None
            reason = "uidvalidity_invalid"
        if reason is None and mailbox.uidvalidity is not None and mailbox.uidvalidity != observed:
            reason = "uidvalidity_changed"
        if reason is not None:
            result.error = reason
            result.ingestion_paused = True
            epoch_hazard = True
            persisted = False
            try:
                persisted = store.block_mailbox_epoch(mailbox, observed=observed, reason=reason)
            except Exception:
                pass
            logger.error("epoch_hazard mailbox=%s reason=%s actual_block_persisted=%s; "
                         "durable verification interlock retained", mailbox.id, reason, persisted)
            await asyncio.to_thread(session.close)
            return result
        # A changed configuration/cursor must never be attached to this observation.
        epoch_hazard = True  # a failed validation commit must leave the interlock in place
        if not store.finish_mailbox_verification(mailbox, observed=observed):
            result.error = "epoch_verification_commit_failed"
            result.ingestion_paused = True
            await asyncio.to_thread(session.close)
            return result
        verification_owned = False
        uidvalidity = observed
        last_seen = mailbox.last_seen_uid
        # Admission is handed to the fetch so a refused sender is decided on its
        # headers: the policy stays here, the transport stays in the session, and
        # what the session is told is a question about bytes, not a rule.
        batch = await asyncio.to_thread(session.fetch_since, last_seen,
                                        allowlist.admit_headers)
    except asyncio.CancelledError:
        if verification_owned and not epoch_hazard:
            try:
                store.finish_mailbox_verification(mailbox)
            except Exception:  # noqa: BLE001 - best-effort interlock release on cancel
                pass
        try:
            await asyncio.to_thread(session.close)
        except Exception:  # noqa: BLE001 - best-effort socket close on cancel
            pass
        raise
    except Exception as error:  # noqa: BLE001 - the poller never crashes the loop
        result.error = str(error)
        await asyncio.to_thread(session.close)
        if verification_owned:
            # No epoch hazard: transport failure is retryable only if our CAS cleanup wins.
            try:
                if not epoch_hazard and store.finish_mailbox_verification(mailbox):
                    verification_owned = False
            except Exception:
                pass
        if verification_owned and epoch_hazard:
            result.ingestion_paused = True
            result.error = "epoch_verification_commit_failed"
        if not verification_owned:
            _record_failure_quietly(store, mailbox.id, result.error)
        return result

    seen_uids: list[int] = []
    delete_uids: list[int] = []
    candidate_last_seen = mailbox.last_seen_uid
    prefix_failed = False

    try:
        # merge messages, oversized uids and header-stage refusals back into uid
        # order so the freeze-on-failure semantics stay position-correct. The sort
        # key ignores the payload: sorting the raw tuples would compare a bytes
        # payload against None for two entries with the same uid and kind, which
        # is a TypeError in the middle of a poll.
        entries = sorted(
            [(uid, 0, raw) for uid, raw in batch.messages]
            + [(uid, 1, None) for uid in batch.oversized_uids]
            + [(uid, 2, (verdict, from_field))
               for uid, verdict, from_field in batch.denied],
            key=lambda entry: (entry[0], entry[1]),
        )

        def retire_refused(refused_uid: int, refusal: tuple[str, str]) -> None:
            # A rejected sender is a NORMAL outcome, not a fault. The message is
            # retired and the cursor advances, so a busy junk folder cannot
            # re-fetch and re-reject the same uids on every poll — and the poll
            # itself must not fail, because three consecutive failures disable a
            # mailbox and unsolicited mail must never be able to do that.
            verdict, from_field = refusal
            nonlocal candidate_last_seen
            if verdict == DENY_MALFORMED:
                result.malformed_senders += 1
                event_kind = "sender_malformed"
                logger.warning("message uid=%s ignored: its From: header does not "
                               "resolve to exactly one sender", refused_uid)
            else:
                result.senders_denied += 1
                event_kind = "sender_denied"
                logger.info("message uid=%s ignored: sender is not on the allow-list",
                            refused_uid)
            # Recorded BEFORE the \Seen mark is attempted: a refused message we
            # then fail to retire is still a message we decided about, and this row
            # is the record of that decision. Counters say "a sender was refused";
            # the operator's question is "whose mail", and the address is in hand
            # here and nowhere later.
            _record_event_quietly(
                store, mailbox_id=mailbox.id, uid=refused_uid, kind=event_kind,
                uidvalidity=uidvalidity, papra_org_id=org.papra_org_id,
                sender=from_field,
            )
            seen_uids.append(refused_uid)
            if not prefix_failed:
                candidate_last_seen = refused_uid

        for uid, kind, payload in entries:
            result.messages_scanned += 1
            if kind == 2:
                # refused on its headers; its body was never requested
                retire_refused(uid, payload)
                continue
            raw = payload
            if raw is None:
                logger.warning(
                    "message uid=%s skipped: exceeds the per-message size cap", uid
                )
                # counted per processed message, exactly like messages_scanned:
                # a mid-batch exception leaves the later uids uncounted
                result.oversized_skipped += 1
                seen_uids.append(uid)
                if not prefix_failed:
                    candidate_last_seen = uid
                # No filename and no sender on this row: the size gate fires
                # before the body is read, so the message was never parsed. The
                # row says what it can honestly say — that a message this mailbox
                # cannot take was skipped at uid N.
                _record_event_quietly(
                    store, mailbox_id=mailbox.id, uid=uid, kind="message_oversized",
                    uidvalidity=uidvalidity, papra_org_id=org.papra_org_id,
                )
                continue
            # parse_message on a crafted 22MB multipart measured a 238ms
            # event-loop block: MIME parsing must run off the loop like every
            # other blocking call in this poller (decisions doc §3)
            parsed = await asyncio.to_thread(parse_message, raw)
            verdict = allowlist.verdict_for_header(parsed.from_header)
            if verdict != PERMISSION:
                # Defence in depth: the fetch already refused on the headers, so
                # reaching here means a caller handed this loop a body that was
                # never admitted, or a header that reads differently once parsed.
                # Either way the answer is the same refusal, not a new path.
                retire_refused(uid, (verdict, parsed.from_header or ""))
                continue
            target_org, matched_tag, ambiguous = resolve_target_org(
                org,
                subject=parsed.subject,
                recipient_headers=parsed.recipient_headers,
                rules=routing_rules,
                orgs_by_id=orgs_by_id,
            )
            if ambiguous:
                logger.warning(
                    "message uid=%s matched multiple routing orgs; falling back to default org=%s",
                    uid, org.papra_org_id,
                )
            elif matched_tag and target_org.id != org.id:
                logger.info(
                    "routed message uid=%s via tag=%s to org=%s",
                    uid, matched_tag, target_org.papra_org_id,
                )
            routed_org_id = target_org.papra_org_id if target_org.id != org.id else None
            uploads_ok = True
            had_pdfs = False
            for attachment in parsed.pdf_attachments:
                had_pdfs = True
                file_hash = compute_file_hash(attachment.content)
                attachment_hash = content_dedup_hash(
                    mailbox.id, parsed.message_id, attachment.filename,
                    len(attachment.content), file_hash,
                    routed_org_id=routed_org_id,
                )
                # Inert compatibility writes only (default org only): never read
                # metadata-only keys to decide whether these bytes have already
                # been ingested.
                legacy_hash = (
                    dedup_hash(
                        mailbox.id, parsed.message_id, attachment.filename, len(attachment.content)
                    )
                    if routed_org_id is None
                    else None
                )
                if store.dedup_exists(attachment_hash):
                    logger.info("attachment %s already ingested (dedup)", attachment.filename)
                    continue
                try:
                    document = await client.create_document(
                        target_org.papra_org_id, attachment.filename, attachment.content
                    )
                except PapraError as error:
                    if error.status == 409:
                        # Papra dedups by content hash per org: a re-sent
                        # document 409s with document.already_exists. That is
                        # an already-ingested SUCCESS, not a failure — record
                        # the dedup hash (no re-upload on later polls) and no
                        # ingest job: the sweep finds documents that already
                        # exist in Papra and were never ingested here.
                        store.add_dedup(attachment_hash)
                        if legacy_hash is not None:
                            store.add_dedup(legacy_hash)
                        logger.info(
                            "attachment %s already ingested in papra (409)",
                            attachment.filename,
                        )
                        continue
                    uploads_ok = False
                    result.messages_failed += 1
                    logger.error("upload failed for %s: %s", attachment.filename, error)
                    _record_event_quietly(
                        store, mailbox_id=mailbox.id, uid=uid, kind="upload_failed",
                        uidvalidity=uidvalidity, papra_org_id=target_org.papra_org_id,
                        filename=attachment.filename,
                        detail=_upload_failure_detail(error),
                    )
                    continue
                # Which queue an intake document enters is the writer handover, and
                # `legacy_workers` selects it so that both remain reachable: the handover
                # is `PAPRA_LEGACY_WORKERS=false` first, quiescence proven twice a minute
                # apart with the command that reads the queue —
                # `papra-suite jobs --kind ocr --drain`, which exits `1` while any `ocr` row is
                # `pending` or `running` — and only then the delivery flags.
                #
                # With the legacy writers on, nothing changes: the OCR job is enqueued and
                # Papra keeps writing its own text. Note what that still costs, because it
                # is the defect this branch preserves rather than fixes —
                # `enqueue_ocr_job` records the document as seen in the same call, and the
                # sweep skips documents it has seen, so a mailed PDF has no ledger row while
                # the legacy writer is in charge.
                #
                # With them off, intake goes through `enqueue_index_job`, which writes the
                # ledger reference BEFORE the job becomes visible (a queued job with no row
                # behind it is work no sweep, backfill or rebuild can see), enqueues the
                # index job, and enqueues nothing legacy — which is what lets the drain
                # finish at all.
                if legacy_writers_enabled(store):
                    enqueue_ocr_job(
                        store, papra_org_id=target_org.papra_org_id, document_id=document["id"],
                        file_hash=file_hash, name=document["name"],
                        mime="application/pdf", ingested_via="mail",
                    )
                else:
                    enqueue_index_job(
                        store, papra_org_id=target_org.papra_org_id, document_id=document["id"],
                        file_hash=file_hash, name=document["name"],
                        mime="application/pdf", ingested_via="mail",
                    )
                store.add_dedup(attachment_hash)
                if legacy_hash is not None:
                    store.add_dedup(legacy_hash)
                result.documents_uploaded += 1
            for name in parsed.skipped_attachments:
                result.attachments_skipped += 1
                logger.info("skipped non-pdf attachment %s", name)
                # This is the only durable place a skipped attachment will appear:
                # the message it rode in on is marked \Seen and, with
                # delete_after_download, deleted, so the operator cannot go and
                # look for it afterwards. The sender is recorded alongside it
                # because "who sent me a .zip" is the next question.
                _record_event_quietly(
                    store, mailbox_id=mailbox.id, uid=uid,
                    kind="attachment_unsupported", uidvalidity=uidvalidity,
                    papra_org_id=target_org.papra_org_id, filename=name,
                    sender=parsed.from_header,
                )
            if uploads_ok:
                seen_uids.append(uid)
                if mailbox.delete_after_download and had_pdfs:
                    delete_uids.append(uid)
                if not prefix_failed:
                    candidate_last_seen = uid
            else:
                # freeze last_seen: a failed message must stay re-fetchable;
                # later messages are still processed best-effort (dedup-safe)
                prefix_failed = True
    except Exception as error:  # noqa: BLE001 - the poller never raises
        result.error = str(error)
        await asyncio.to_thread(session.close)
        _record_failure_quietly(store, mailbox.id, result.error)
        return result

    try:
        await asyncio.to_thread(session.mark_seen, seen_uids)
        if delete_uids:
            await asyncio.to_thread(session.delete_and_expunge, delete_uids)
    except Exception as error:  # noqa: BLE001
        result.error = str(error)
        await asyncio.to_thread(session.close)
        _record_failure_quietly(store, mailbox.id, result.error)
        return result
    finally:
        await asyncio.to_thread(session.close)

    # record success even for an empty poll: last_poll_at must refresh and
    # a previous error must clear; uid 0 means "nothing seen yet"
    # the fallback is always 0: this arm runs only when candidate_last_seen is
    # None on the first poll — nothing to carry forward
    last_seen = candidate_last_seen if candidate_last_seen is not None else 0
    _record_success_quietly(store, mailbox.id, last_seen_uid=last_seen, uidvalidity=uidvalidity)
    if result.senders_denied or result.malformed_senders:
        # One line per poll, so "where is my invoice?" is answered by a count
        # and a cursor rather than by reading a page of per-message logs — and
        # the counts are the recovery breadcrumb, since the message itself is
        # still on the server and can be replayed after the list is corrected.
        logger.info("poll summary: %d scanned, %d uploaded, %d denied by sender "
                    "allow-list, %d with an unresolvable sender",
                    result.messages_scanned, result.documents_uploaded,
                    result.senders_denied, result.malformed_senders)
    return result


def _upload_failure_detail(error: BaseException) -> str:
    """A storable reason for a failed upload that cannot leak the upstream body.

    `PapraError.__str__` deliberately embeds the first 200 characters of the
    response body — right for a log line, wrong for a durable table an operator
    dumps to a terminal. So the row records the type and the status
    ("PapraError(status=500)"), which is what identifies the failure, and never
    the response text.
    """
    status = getattr(error, "status", None)
    if status is None:
        return type(error).__name__
    return f"{type(error).__name__}(status={status})"


def _record_event_quietly(
    store: Store, *, mailbox_id: str, uid: int, kind: str,
    uidvalidity: str | None = None, papra_org_id: str | None = None,
    filename: str | None = None, sender: str | None = None, detail: str | None = None,
) -> None:
    """Record one decision NOT to ingest something, and never let that write cost
    the poll.

    The catch is `(ValueError, sqlite3.Error)` — the same pair
    `_record_success_quietly` uses — because this boundary ranks ingestion above
    its own audit trail. An unknown `kind` raises `ValueError` from the store, and
    swallowing it here is deliberate: the alternative is a frozen cursor, a
    `last_error` nobody can act on and, after three polls, a disabled mailbox —
    consequences that a message someone else sent would then be able to cause
    through a bug in this program. The closed set is still enforced, just not
    here: `store.record_ingest_event` refuses an unknown kind (test_store), and
    every kind has a test asserting its ROW appears, so a call-site typo that
    reaches this catch fails a test instead of reaching an operator.

    So the split is: the store raises, the tests fail, the poller survives. A
    logged ERROR with a traceback is what an operator gets, and that is the right
    trade — losing an evidence row is not worth a stalled mailbox, and a programming
    error is not worth a mailbox that an outsider can switch off.
    """
    try:
        store.record_ingest_event(
            mailbox_id=mailbox_id, uid=uid, kind=kind, uidvalidity=uidvalidity,
            papra_org_id=papra_org_id, filename=filename, sender=sender, detail=detail,
        )
    except (ValueError, sqlite3.Error):
        logger.error(
            "could not record ingest event %s for uid=%s (mailbox %s)",
            kind, uid, mailbox_id, exc_info=True,
        )


def _record_success_quietly(store: Store, mailbox_id: str, *, last_seen_uid: int,
                            uidvalidity: str | None) -> None:
    try:
        store.record_poll_success(mailbox_id, last_seen_uid=last_seen_uid, uidvalidity=uidvalidity)
    except (ValueError, sqlite3.Error) as error:
        # mailbox not persisted (unit fixtures) or the store is unavailable
        # (locked db, disk full): the poller's never-raises guarantee holds
        logger.error("failed to record poll success for mailbox %s: %s", mailbox_id, error)


def _record_failure_quietly(store: Store, mailbox_id: str, error: str) -> None:
    # Log every actual failure, not just failures of the error-state write.
    # Redact before bounding so a truncated credential cannot escape the filter.
    detail = sanitize_event_text(SECRET_REGISTRY.redact(error), limit=300)
    safe_id = sanitize_event_text(SECRET_REGISTRY.redact(mailbox_id), limit=64)
    logger.warning("mailbox %s poll failed: %s", safe_id, detail)
    try:
        store.record_poll_failure(mailbox_id, error)
    except (ValueError, sqlite3.Error) as record_error:
        # mailbox not persisted (unit fixtures) or the store is unavailable
        # (locked db, disk full): the poller's never-raises guarantee holds
        logger.error("failed to record poll failure for mailbox %s: %s",
                     safe_id, type(record_error).__name__)
