"""Microsoft Graph mailbox boundary; credentials come from the runtime only.

This adapter is inactive until mailbox reconciliation and live authentication
are explicitly configured. It never creates an OAuth application or refreshes
an unsupported session. All reads use the server, including Sent and Drafts.
"""
from . import recording

import base64
import binascii
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from functools import lru_cache
import hashlib
from http.client import HTTPException
import json
import os
from pathlib import Path
import re
import tempfile
import time
import unicodedata
from urllib.parse import parse_qs, quote, urlencode, urlsplit
from urllib.error import HTTPError
from urllib.request import Request, build_opener

from .location import source_head
from .cma import NoRedirect
from .queue import GateError, canonical, digest, require
from .transports import NotSent, Readback, Submission
from .mail_html import (DEFAULT_HTML_STYLE, DEFAULT_DISPLAY_TIMEZONE, render_body, draft_bodies,
                        reviewed_html, validate_style, validate_display_timezone,
                        DEFAULT_MAX_QUOTED_HTML_BYTES, HTML_FORMAT_HEADER, HTML_LETTER, HTML_QUOTED,
                        is_html_letter, letter_matches, can_quote, validate_quote_limit, mail_settings, quote_suffixes)


FILE_ATTACHMENT = '#microsoft.graph.fileAttachment'
MAX_ATTACHMENT_BYTES = 30 * 1024 * 1024
UPLOAD_THRESHOLD = 3 * 1024 * 1024
DEFAULT_TOTAL_ATTACHMENT_BYTES = 25 * 1024 * 1024
UPLOAD_CHUNK_BYTES = 12 * 320 * 1024
UPLOAD_ATTEMPTS = 3
ATTACHMENT_SIZE_OVERHEAD = 64 * 1024
UPLOAD_HOSTS = (
    'outlook.office.com', 'outlook.office365.com', 'graph.microsoft.com',
    'outlook.office365.us', 'outlook-dod.office365.us', 'graph.microsoft.us',
    'dod-graph.microsoft.us', 'partner.outlook.cn', 'microsoftgraph.chinacloudapi.cn',
)


class _UploadRequestError(GateError):
    def __init__(self, method, status=None):
        self.status = status
        detail = 'connection failure' if status is None else f'HTTP {status}'
        super().__init__(f'Graph attachment upload {method} failed ({detail})')

    @property
    def retryable(self):
        return self.status in {None, 408, 416, 429, 500, 502, 503, 504}


def _upload_offset(response):
    ranges = response.get('nextExpectedRanges') if isinstance(response, dict) else None
    require(isinstance(ranges, list) and len(ranges) == 1 and isinstance(ranges[0], str),
            'Graph attachment upload did not return one expected range')
    match = re.fullmatch(r'([0-9]{1,12})(?:-[0-9]*)?', ranges[0])
    require(match, 'Graph attachment upload returned an invalid expected range')
    return int(match[1])


class UnsupportedThreadAttachments(GateError):
    """A whole thread needs operator selection; retain metadata, never bytes."""

    def __init__(self, attachments):
        self.attachments = attachments
        super().__init__('Thread attachments need explicit supported input selection: ' +
                         json.dumps(attachments, ensure_ascii=False))


def _attachment_issue(message, attachment, size):
    return {'message_id': message['id'], 'name': attachment.get('name'),
            'type': attachment.get('@odata.type'), 'size': size}


class DraftsScanDeferred(Exception):
    """The current tick has no time for another Drafts page."""


class SentSubjectsDeferred(Exception):
    """Subject matching needs another intake tick."""

    def __init__(self, intake_reason, category_reason):
        self.intake_reason = intake_reason
        super().__init__(category_reason)


SENT_SUBJECTS_KEY = 'mailbox-sent-subjects'
SENT_SUBJECT_FIELDS = ('id', 'sentDateTime', 'toRecipients', 'ccRecipients', 'subject',
                       'internetMessageId', 'conversationId')


PAGINATION_LIMIT = 'Mailbox scan incomplete; preserve the cursor and inspect pagination'


class Graph:
    BASE = 'https://graph.microsoft.com/v1.0'

    def __init__(self, token):
        require(bool(token), 'A live Graph access token is not configured')
        self.token = token

    def request(self, path, method='GET', body=None, *, raw_response=False, html_body=False, timeout=None):
        require(path.startswith('/') and not path.startswith('//') and '..' not in path,
                'Use a Graph path on the configured origin')
        headers = {'Authorization':'Bearer '+self.token, 'User-Agent':'trureturing-outreach/managed',
                   'Prefer':('outlook.body-content-type="html"' if html_body else
                             'outlook.body-content-type="text"') + ', IdType="ImmutableId"'}
        if '$search' in parse_qs(urlsplit(path).query):
            headers['ConsistencyLevel'] = 'eventual'
        raw = None
        if body is not None:
            headers['Content-Type'] = 'application/json'
            raw = json.dumps(body,ensure_ascii=False).encode()
        # Graph $search over Sent Items/Drafts intermittently stalls past 30 s
        # (2026-11-13). Reads are idempotent: retry them; never repeat a write.
        attempts = 3 if method == 'GET' and timeout is None else 1
        for attempt in range(attempts):
            try:
                with recording.open('mailbox', build_opener(NoRedirect()), Request(self.BASE+path,data=raw,headers=headers,method=method),
                                                     timeout=60 if timeout is None else timeout) as response:
                    data = response.read()
                    if raw_response:
                        return data
                    return json.loads(data) if data.strip() else {}
            except (TimeoutError, HTTPError) as exc:
                transient = isinstance(exc, TimeoutError) or getattr(exc, 'code', None) in {502, 503, 504}
                if not transient or attempt == attempts - 1:
                    raise
                time.sleep(2 * (attempt + 1))

    def upload_request(self, url, method, chunk=None, *, offset=0, size=0):
        # The session URL contains its own credential. Keep it out of errors,
        # and keep Graph's bearer token on the authenticated request path.
        require(isinstance(url, str) and not re.search(r'[\x00-\x20\x7f\\]', url),
                'Invalid Graph attachment upload URL')
        try:
            parsed = urlsplit(url)
            host = parsed.hostname or ''
            allowed = (parsed.scheme == 'https' and parsed.port in (None, 443)
                       and parsed.username is None and not parsed.fragment
                       and any(host == domain or host.endswith('.' + domain) for domain in UPLOAD_HOSTS))
        except ValueError:
            raise GateError('Invalid Graph attachment upload URL') from None
        require(allowed, 'Graph attachment upload URL must use HTTPS on an allowed Microsoft host')
        headers = {}
        if chunk is not None:
            headers = {'Content-Type': 'application/octet-stream', 'Content-Length': str(len(chunk)),
                       'Content-Range': f'bytes {offset}-{offset + len(chunk) - 1}/{size}'}
        try:
            request = Request(url, data=chunk, headers=headers, method=method)
            with recording.open('mailbox', build_opener(NoRedirect()), request, timeout=60) as response:
                status = response.status
                return status, {} if status == 201 else json.loads(response.read())
        except HTTPError as exc:
            exc.close()
            raise _UploadRequestError(method, exc.code) from None
        except (OSError, HTTPException):
            raise _UploadRequestError(method) from None
        except RuntimeError:
            raise GateError('Graph attachment upload redirect refused') from None
        except ValueError:
            raise GateError('Invalid Graph attachment upload response') from None

    def pages(self, path, *, before_next=None):
        rows = []
        for _ in range(200):
            page = self.request(path)
            rows.extend(page['value'])
            link = page.get('@odata.nextLink')
            if not link:
                return rows
            require(link.startswith(self.BASE+'/'), 'Graph pagination changed origin')
            if before_next is not None and not before_next():
                raise DraftsScanDeferred
            path = link[len(self.BASE):]
        raise ValueError(PAGINATION_LIMIT)

    def mime(self, path, content):
        require(path=='/me/messages', 'MIME creation is limited to mailbox drafts')
        headers={'Authorization':'Bearer '+self.token,'Content-Type':'text/plain',
                 'User-Agent':'trureturing-outreach/managed','Prefer':'IdType="ImmutableId"'}
        with recording.open('mailbox', build_opener(NoRedirect()), Request(self.BASE+path,data=content,headers=headers,method='POST'),timeout=30) as response:
            return json.loads(response.read())


def address(value):
    return (((value or {}).get('emailAddress') or {}).get('address') or '').strip().lower()


def _alias_name_tokens(value):
    value = unicodedata.normalize('NFKD', value.casefold())
    value = ''.join(c for c in value if not unicodedata.combining(c))
    tokens = re.findall(r'[^\W\d_]+', value)
    while tokens and tokens[0] in {'professor', 'prof', 'dr'}:
        tokens.pop(0)
    return tokens


def _alias_names_match(sender_name, registered_name):
    left, right = map(_alias_name_tokens, (sender_name, registered_name))
    if not left or not right:
        return False
    if left == right:
        return True
    if min(len(left), len(right)) < 2 or left[0] != right[0] or left[-1] != right[-1]:
        return False

    def middles_match(a, b):
        if not a or not b:
            return all(len(token) == 1 for token in a + b)
        compatible = (a[0] == b[0] or
                      (min(len(a[0]), len(b[0])) == 1 and a[0][0] == b[0][0]))
        return ((compatible and middles_match(a[1:], b[1:])) or
                (len(a) > len(b) and len(a[0]) == 1 and middles_match(a[1:], b)) or
                (len(b) > len(a) and len(b[0]) == 1 and middles_match(a, b[1:])))

    return middles_match(left[1:-1], right[1:-1])


@lru_cache(maxsize=1)
def _public_suffix_rules():
    # Pin the official PSL locally: intake must not depend on a live lookup or
    # mistake a shared suffix (co.uk, github.io, etc.) for an institution.
    rules = set()
    for line in Path(__file__).with_name('public_suffix_list.dat').read_text().splitlines():
        line = line.strip()
        if line and not line.startswith('//'):
            rules.add(line.encode('idna').decode('ascii').lower())
    return rules


def _registrable_domain(email):
    domain = email.rpartition('@')[2].rstrip('.')
    if not domain:
        return None
    try:
        labels = domain.encode('idna').decode('ascii').lower().split('.')
    except UnicodeError:
        return None
    if len(labels) < 2 or any(not re.fullmatch(r'[a-z0-9](?:[a-z0-9-]*[a-z0-9])?', p) for p in labels):
        return None
    rules = _public_suffix_rules()
    suffix_length = 1  # PSL's implicit default rule is *.
    for index in range(len(labels)):
        suffix = '.'.join(labels[index:])
        if '!' + suffix in rules:
            suffix_length = len(labels) - index - 1
            break
        if suffix in rules:
            suffix_length = max(suffix_length, len(labels) - index)
        if index > 0 and '*.' + suffix in rules:
            suffix_length = max(suffix_length, len(labels) - index + 1)
    return '.'.join(labels[-suffix_length-1:]) if len(labels) > suffix_length else None


def _alias_recipient(message, sent, persons, account):
    """Identify the alias among this Sent item's recipients, independently of owner."""
    recipients = {address(a) for a in sent.get('toRecipients', []) + sent.get('ccRecipients', [])}
    recipients.discard('')
    recipients.discard(account)
    candidates = [p for p in persons if recipients.intersection(p['emails'])]
    sender_name = ((message.get('from') or {}).get('emailAddress') or {}).get('name') or ''
    named = [p for p in candidates if _alias_names_match(sender_name, p['name'])]
    if len(named) == 1:
        return named[0]
    if named:  # A domain cannot disambiguate conflicting display-name matches.
        return None
    domain = _registrable_domain(address(message.get('from', {})))
    if domain is None:
        return None
    matching = {a for a in recipients if _registrable_domain(a) == domain}
    domain_people = [p for p in candidates if matching.intersection(p['emails'])]
    if len(domain_people) == 1 and matching <= set(domain_people[0]['emails']):
        return domain_people[0]
    return None


def _message_headers(message):
    return {str(h.get('name', '')).casefold(): str(h.get('value', '')).strip()
            for h in message.get('internetMessageHeaders', [])
            if h.get('name')}


def _header_message_ids(message):
    """Return Internet Message-IDs named by In-Reply-To or References."""
    headers = _message_headers(message)
    values = [headers.get(name, '') for name in ('in-reply-to', 'references')]
    result = []
    for value in values:
        # References is whitespace separated, while a few Graph imports use
        # comma separation.  Keep only real Internet IDs and normalize bare
        # values to the same angle-bracket form used by the registry.
        for raw in re.findall(r'<[^<>\s]+>|[^\s,<>]+@[^\s,<>]+', value):
            identity=raw if raw.startswith('<') else '<' + raw.rstrip('.,;') + '>'
            if identity not in result:
                result.append(identity)
    return result


def body_text(value):
    body = value.get('body', {})
    require(body.get('contentType', '').lower() == 'text', 'Graph did not return plain-text body')
    return body.get('content', '').replace('\r\n','\n').rstrip('\n')


MATHESIS_MARKER = 'mathesis-omega-research'
DEFAULT_MATHESIS_BASE_URL = 'https://mathesis-omega-research.apps.chrono-ai.fun/'
_MATHESIS_INVITATION_PREFIX = 'you may submit a short note or a conjecture'
_INVITATION_URLS = re.compile(r'''https?://[^\s\x1c-\x1f<>"']+''')
_QUOTED_HISTORY = re.compile(
    r'^(?:From: |-----Original Message|_{20,}|On .{1,240} wrote:|Le .{1,240} a écrit|'
    r'În .{1,240} a scris:|Am .{1,240} schrieb|El .{1,240} escribió)', re.M)


def own_text(text):
    """Text we wrote ourselves, without the quoted history below it."""
    text = text or ''
    match = _QUOTED_HISTORY.search(text)
    return text[:match.start()] if match else text


def contains_mathesis_invitation(text, base_url=None):
    """Standing invitation or site root, excluding published note citations.

    Mirrors outreach_core::delivery::mathesis::contains_invitation. This
    boundary has no compose policy, so use the standing sentence prefix.
    """
    text = own_text(text).casefold()
    if _MATHESIS_INVITATION_PREFIX in text:
        return True
    root = (base_url or DEFAULT_MATHESIS_BASE_URL).casefold().rstrip('/')
    for match in _INVITATION_URLS.finditer(text):
        url = match.group().rstrip('.,;:!?)]}')
        path = re.split(r'[?#]', url, maxsplit=1)[0]
        if path == root or path.removesuffix('/') == root:
            return True
    return False


def mathesis_introduced(messages, account, base_url=None):
    """Earliest Sent message whose own text carries the Mathesis invitation.

    Owner decision 2026-11-22: each correspondent is introduced to Mathesis
    once; later letters must not append the standing paragraph again. Published
    note citations do not count (owner decision 2026-12-12).
    """
    found = []
    for message in messages:
        if message.get('isDraft') or address(message.get('from', {})) != account:
            continue
        body = message.get('body') or {}
        content = body.get('content') or ''
        if body.get('contentType', '').lower() == 'html':
            content = re.sub(r'<[^>]+>', ' ', reviewed_html(content))
        if contains_mathesis_invitation(content, base_url):
            found.append({'sent_at': message.get('sentDateTime') or '',
                          'message_id': message.get('internetMessageId') or ''})
    return min(found, key=lambda item: item['sent_at']) if found else None


def reply_source(incoming, sent, converted):
    if converted and sent is not None and (incoming is None or
            instant(sent['sentDateTime']) > instant(incoming['receivedDateTime'])):
        return sent, 'sentDateTime'
    require(incoming is not None, 'Actual reply thread has no incoming message')
    return incoming, 'receivedDateTime'


def reply_recipient_exception(packet, latest, account, thread=(), team=(), converted=None, predecessors=None):
    """Check the author plan for conversions and reply-all for ordinary replies."""
    from .registry import body_addresses
    sender = address(latest['from'])
    expected = {sender} | {address(a) for a in latest.get('toRecipients', []) + latest.get('ccRecipients', [])}
    expected.discard(account)
    if converted is not None:
        from .paper_held import recipient_exception
        participants = expected | {address(a) for m in thread if not m.get('isDraft')
                                   for a in [m.get('from', {}), *m.get('toRecipients', []),
                                             *m.get('ccRecipients', [])]}
        participants.discard(account)
        exception = recipient_exception(converted, packet, expected, participants, predecessors)
        if exception:
            exception.update(message_id=latest.get('id'), internet_message_id=latest['internetMessageId'])
        return exception
    actual = set(packet['to'] + packet['cc'])
    added, removed = actual - expected, expected - actual
    if not added and not removed:
        return None
    mentioned = body_addresses(latest)
    ours = {address(a) for m in thread if not m.get('isDraft') and address(m.get('from', {})) == account
            for a in m.get('toRecipients', []) + m.get('ccRecipients', [])}
    ours.discard(account)
    ours |= {a.lower() for a in team}  # our own co-author may always be copied
    text = (latest.get('body') or {}).get('content', '')
    # A mere mention permits an addition. Dropping the sender additionally
    # requires an explicit request to use one of the added addresses.
    redirected = any(re.search(
        r'(?:^|[.!?\n]\s*|\bplease\s+|\b(?:could|can) you\s+|\byou can\s+)'
        r'(?![^\n.!?]*\b(?:not|never|don\x27t)\b)'
        r'(?:(?:send|forward)\b[^\n.!?]{0,160}\bto\s+(?:me\s+(?:at|on)\s*)?|'
        r'(?:contact|reach|e-?mail)\s+me\s+(?:at|on)|'
        r'(?:reply|respond|write|use)\s+(?:(?:to|at)\s+)?(?:me\s+(?:at|on)\s*)?)\s*<?' + re.escape(a) +
        r'(?![\w@+-]|\.[\w-])',
        text, re.IGNORECASE) for a in added)
    require(added <= mentioned | ours and (not removed or (removed == {sender} and added and redirected)),
            'Reply-all recipients differ from the latest incoming message')
    return {'basis': 'latest-incoming-body' if added <= mentioned else 'earlier-sent-in-thread',
            'message_id': latest.get('id'),
            'internet_message_id': latest['internetMessageId'],
            'added': sorted(added), 'replaced': sorted(removed)}


def replies_in_thread(message, packet):
    """Our mailbox may file a reply to an external message without a
    Thread-Index (e.g. Coremail) under a new Exchange conversation. The
    recipient threads by In-Reply-To, so an exact In-Reply-To to the reviewed
    latest incoming message is equally sufficient."""
    if message.get('conversationId') == packet['thread_id']:
        return True
    values = [h['value'].strip() for h in message.get('internetMessageHeaders') or []
              if h['name'].lower() == 'in-reply-to']
    return values == [packet['latest_inbound_message_id']]


def instant(value):
    stamp=datetime.fromisoformat(value.replace('Z','+00:00'))
    require(stamp.tzinfo is not None,'Mailbox timestamps require a timezone')
    return stamp


def utc_stamp(value):
    return value.astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')


def _compact_sent_subject_row(sent):
    row = {key: sent[key] for key in SENT_SUBJECT_FIELDS
           if key in sent and (sent[key] is None or isinstance(sent[key], str))}
    for key in ('toRecipients', 'ccRecipients'):
        row[key] = [{'emailAddress': {'address': address(value)}} for value in sent.get(key, [])]
    return row


def child_thread_index(value, now):
    """Append an MS-OXOMSG ConversationIndex response level to the parent."""
    try:
        parent=base64.b64decode(''.join(value.split()),validate=True)
    except (ValueError, TypeError) as exc:
        raise ValueError('Invalid inbound Thread-Index encoding') from exc
    require(len(parent)>=22 and (len(parent)-22)%5==0 and parent[0]==1,
            'Invalid inbound Thread-Index structure')
    # The root stores the high 40 bits of a Windows FILETIME. A response
    # stores a 31-bit delta from that root, shifted by 18 or 23 bits, with
    # the shift selected by the high delta-code bit (MS-OXOMSG 2.2.1.3).
    root_time=int.from_bytes(parent[1:6],'big') << 24
    delta=max(0,int(now*10_000_000)+116444736000000000-root_time)
    shift=18 if delta < (1 << 49) else 23
    require(delta >> shift < (1 << 31), 'Inbound Thread-Index timestamp is too old')
    encoded=((int(shift==23) << 31) | (delta >> shift)).to_bytes(4,'big')
    level=(len(parent)-22)//5
    child=encoded+bytes([(os.urandom(1)[0] & 0xf0) | (level & 0x0f)])
    return base64.b64encode(parent+child).decode('ascii')


class GraphMailbox:
    HISTORY_FIELDS = ('id,internetMessageId,conversationId,from,toRecipients,ccRecipients,subject,'
                      'receivedDateTime,sentDateTime,createdDateTime,isDraft,bodyPreview,internetMessageHeaders')
    DRAFT_HISTORY_FIELDS = HISTORY_FIELDS + ',lastModifiedDateTime,bccRecipients,body,hasAttachments'

    def __init__(self, graph, settings, clock=time.time):
        self.graph=graph; self.settings=settings; self.clock=clock
        self.html_style = validate_style(settings.get('html_style', DEFAULT_HTML_STYLE))
        self.display_timezone = validate_display_timezone(settings.get('display_timezone', DEFAULT_DISPLAY_TIMEZONE))
        self.max_quoted_html_bytes = validate_quote_limit(settings.get('max_quoted_html_bytes', DEFAULT_MAX_QUOTED_HTML_BYTES))
        self._quote_sources = {}
        self._converted_reply_packet = None
        self.sent=None; self.inbox=None; self.identity=None
        self._sent_subject_index = None
        self.attempt_started=clock()
        self.begin_history_tick()

    def begin_history_tick(self):
        """Discard recipient-history folder scans and failures from an earlier tick."""
        self._history_folders = {}
        self._history_observed = {}
        self._history_started = None
        self._reply_draft_rows = None
        self._send_readback = None
        self._send_readback_attempts = {}

    def _history_window(self):
        now = self.clock()
        if self._history_started is None or now - self._history_started >= 60:
            self._history_folders = {}
            self._history_observed = {}
            self._history_started = now
        return now

    def _complete_history_folder(self, folder):
        now = self._history_window()
        if folder not in self._history_folders:
            self._history_observed[folder] = now
            self._history_folders[folder] = self._read_history_folder(folder, self.HISTORY_FIELDS)
        rows = self._history_folders[folder]
        if isinstance(rows, Exception):raise rows
        return rows

    def _history_rows(self, folder, recipient):
        # Only complete folder scans are shared across recipients. Every
        # uncapped participant search stays fresh, as on the existing path.
        now = self._history_window()
        rows = self._history_folders.get(folder)
        observed = self._history_observed[folder] if rows is not None else now
        if rows is None:
            rows = self.messages(folder, {'$search': json.dumps('participants:' + recipient),
                                         '$select': self.HISTORY_FIELDS})
            if len(rows) >= 1000:
                rows = self._read_history_folder(folder, self.HISTORY_FIELDS)
                self._history_folders[folder] = rows
                self._history_observed[folder] = now
        if isinstance(rows, Exception):raise rows
        if folder != 'drafts':
            self._preflight_history_started = min(getattr(self, '_preflight_history_started', now), observed)
        return rows

    def _remember_history_write(self, folder, message, *, remove=False):
        """Keep shared snapshots conservative after our own confirmed writes."""
        rows = self._history_folders.get(folder)
        if isinstance(rows, list):
            rows[:] = [row for row in rows if row.get('id') != message['id']]
            if not remove:rows.append(message)

    def verify_owner(self):
        if self.identity is None:
            self.identity=self.graph.request('/me?$select=id,mail,userPrincipalName')
        account=self.settings['account'].lower()
        require(account in {str(self.identity.get(k) or '').lower() for k in ('mail','userPrincipalName')},
                'Connected Graph mailbox is not the configured owner')
        return account

    def messages(self, folder, extra=None, *, before_next=None, include_unique_body=False):
        fields='id,internetMessageId,conversationId,from,toRecipients,ccRecipients,subject,receivedDateTime,sentDateTime,isDraft,internetMessageHeaders'
        if include_unique_body:
            fields += ',uniqueBody'
        query={'$select':fields,'$top':'100'}
        if extra:query.update(extra)
        path = '/me/mailFolders/'+folder+'/messages?'+urlencode(query)
        if before_next is not None:
            return self.graph.pages(path, before_next=before_next)
        return self.graph.pages(path)

    def submission_page(self, since, until, page, *, batch_messages, timeout):
        """Execute one Inbox read; page links are ephemeral within this run."""
        if page is not None:
            path = page[len(Graph.BASE):]  # The native planner validates the ephemeral handle.
        else:
            query = {'$select': self.HISTORY_FIELDS + ',uniqueBody',
                     '$filter': 'receivedDateTime ge ' + since + ' and receivedDateTime le ' + until,
                     '$orderby': 'receivedDateTime asc', '$top': str(batch_messages)}
            path = '/me/mailFolders/inbox/messages?' + urlencode(query)
        result = self.graph.request(path, timeout=timeout)
        return result['value'], result.get('@odata.nextLink')

    def sent_items(self, since=None):
        """Sent Items with headers and the sender's own body in the same request.

        The unbounded listing pages the whole folder with message headers and
        took ~170 s per tick in production (2026-11-16). Owner-send
        reconciliation only needs messages after a draft was saved, so it asks
        for a window starting one day before ``since``. ``self.sent`` holds
        either the full listing or {'start': ..., 'messages': [...]}; resetting
        it to None after a send invalidates both.
        """
        if since is None:
            if not isinstance(self.sent, list):
                self.sent=list(self.messages('sentitems', include_unique_body=True))
            return self.sent
        if isinstance(self.sent, list):
            return self.sent
        start=(since-timedelta(days=1)).astimezone(timezone.utc).strftime('%Y-%m-%dT00:00:00Z')
        if not (isinstance(self.sent, dict) and self.sent['start'] <= start):
            self.sent={'start':start, 'messages':list(self.messages(
                'sentitems', {'$filter':'sentDateTime ge '+start}, include_unique_body=True))}
        return self.sent['messages']

    def sent_snapshot(self):
        """Reuse any Sent Items metadata already loaded by this adapter."""
        return self.sent.get('messages', []) if isinstance(self.sent, dict) else self.sent or []

    # Graph returns Sent pagination links in OData key form, mailFolders('sentitems').
    SENT_PAGES = tuple(Graph.BASE + p for p in ('/me/mailFolders/sentitems/messages?',
                                                "/me/mailFolders('sentitems')/messages?"))

    def sent_events_page(self, since, until, next_link=None):
        """One newest-first Sent metadata page, without bodies or attachments."""
        if next_link:
            require(next_link.startswith(self.SENT_PAGES),
                    'Sent pagination changed origin or folder')
            path = next_link[len(Graph.BASE):]
        else:
            query = {'$select': 'id,internetMessageId,conversationId,from,toRecipients,ccRecipients,bccRecipients,subject,sentDateTime,createdDateTime,isDraft',
                     '$filter': 'sentDateTime ge ' + since + ' and sentDateTime le ' + until,
                     '$orderby': 'sentDateTime desc', '$top': '100'}
            path = '/me/mailFolders/sentitems/messages?' + urlencode(query)
        page = self.graph.request(path)
        require(isinstance(page.get('value'), list) and len(page['value']) <= 100,
                'Sent metadata page exceeds its bound')
        link = page.get('@odata.nextLink')
        if link:
            require(link.startswith(self.SENT_PAGES),
                    'Sent pagination changed origin or folder')
        return page['value'], link

    def recipient_history(self, recipient, *, draft_rows=None):
        """Fresh, fully paginated Inbox/Sent/Drafts metadata for one address.

        Search results below Graph's 1000-row cap are complete. At the cap,
        read full folder metadata once, shared by all addresses in this tick.
        Delivery's sent_items/inbox caches are separate freshness boundaries.
        Reply admission can supply its own Drafts listing for this read.
        """
        recipient = recipient.strip().casefold()
        result = []
        for folder in ('inbox', 'sentitems', 'drafts'):
            rows = draft_rows if folder == 'drafts' and draft_rows is not None else self._history_rows(folder, recipient)
            for row in rows:
                participants = {address(v) for v in
                                [row.get('from') or {}, *row.get('toRecipients', []),
                                 *row.get('ccRecipients', [])]}
                if recipient in participants:
                    result.append({**row, 'folder': folder})
        return result

    def _read_history_folder(self, folder, fields):
        try:
            # The cache owns its list because confirmed local writes update it.
            return list(self.messages(folder, {'$select': fields}))
        except Exception as exc:
            # Share failed full scans within the tick as well as successful ones.
            return exc

    def reply_drafts(self, *, before_next=None):
        """List Drafts without search-index lag, sharing the scan for the tick."""
        if self._reply_draft_rows is None:
            try:
                options = {'before_next': before_next} if before_next is not None else {}
                self._reply_draft_rows = self.messages('drafts', {
                    '$select': self.DRAFT_HISTORY_FIELDS, '$expand': 'attachments($select=id,isInline)'}, **options)
            except Exception as exc:
                self._reply_draft_rows = exc
        if isinstance(self._reply_draft_rows, Exception):
            raise self._reply_draft_rows
        return self._reply_draft_rows

    def drafts_for(self, recipient):
        """Return unsent Drafts items whose participants include ``recipient``."""
        recipient = recipient.strip().casefold()
        rows = self.messages('drafts')
        result = []
        for message in rows:
            participants = {_address for _address in
                            [address(message.get('from', {})),
                             *[address(v) for v in message.get('toRecipients', [])],
                             *[address(v) for v in message.get('ccRecipients', [])]] if _address}
            if recipient in participants:
                result.append({**message, 'folder': 'drafts'})
        return result

    def sent_messages_to(self, recipient):
        """Read one bounded, newest Sent conversation for a recipient.

        The query is capped before selecting the newest matching row. The
        return value is one complete conversation, never a merge of several
        conversations with the same correspondent.
        """
        recipient = recipient.strip().lower()
        # Graph rejects lambda filters on toRecipients/ccRecipients
        # (ErrorInvalidUrlQueryFilter, measured 2026-11-08), so search the
        # participants and select the newest conversation here.
        rows = self.messages('sentitems', {'$search': json.dumps('participants:' + recipient),
                                           '$top': '25'})
        rows = [m for m in rows if not m.get('isDraft') and recipient in
                {address(a) for a in m.get('toRecipients', []) + m.get('ccRecipients', [])}]
        if not rows:
            return []
        latest = max(rows, key=lambda m: instant(m.get('sentDateTime', '')))
        conversation = latest.get('conversationId')
        require(conversation, 'Sent context has no conversation identity')
        return self.thread(conversation)

    def sent_message_by_internet_id(self, identity):
        """Look up exactly one Internet ID in Sent Items."""
        require(isinstance(identity, str) and identity.strip(), 'Missing Sent Internet Message-ID')
        escaped = identity.replace("'", "''")
        rows = self.messages('sentitems', {
            '$filter': "internetMessageId eq '" + escaped + "'", '$top': '10'})
        rows = [m for m in rows if not m.get('isDraft') and m.get('internetMessageId') == identity]
        return rows[0] if len(rows) == 1 else None

    @staticmethod
    def _registered_recipient(message, persons, account):
        recipients = [address(a) for a in message.get('toRecipients', []) + message.get('ccRecipients', [])]
        for candidate in recipients:
            if not candidate or candidate == account:
                continue
            person = next((p for p in persons if candidate in p['emails']), None)
            if person is not None:
                return person
        return None

    def _read_sent_subjects(self, start, end, *, incremental=False):
        from .mailbox_triage import normalized_subject

        comparison = ' gt ' if incremental else ' ge '
        rows = self.messages('sentitems', {
            '$select': ','.join(SENT_SUBJECT_FIELDS),
            '$filter': 'sentDateTime' + comparison + utc_stamp(start) +
                       ' and sentDateTime le ' + utc_stamp(end) + ' and isDraft eq false',
            '$orderby': 'sentDateTime desc'})
        subjects = defaultdict(list)
        for sent in rows:
            subject = normalized_subject(sent.get('subject'))
            if not subject or sent.get('isDraft') or not sent.get('sentDateTime'):
                continue
            sent_at = instant(sent['sentDateTime'])
            if not start <= sent_at <= end or (incremental and sent_at == start):
                continue
            subjects[subject].append(_compact_sent_subject_row(sent))
        return subjects

    def _refresh_sent_subjects(self, db, start, needed_through, now):
        """Cover the intake window with one listing, or reuse saved coverage."""
        from .mailbox_triage import normalized_subject

        saved = db.execute('SELECT payload FROM pipeline_state WHERE key=?',
                           (SENT_SUBJECTS_KEY,)).fetchone()
        account = self.settings['account'].lower()
        subjects = defaultdict(list)
        through = built_at = now
        incremental = False
        if saved:
            try:
                state = json.loads(saved[0])
                lower, upper, built = (instant(state[k]) for k in ('from', 'through', 'built_at'))
                if (state['account'] == account and lower <= start
                        and lower <= upper <= max(now, needed_through) and built <= upper
                        and built <= now < built + timedelta(days=1)):
                    for subject, rows in state['subjects'].items():
                        require(isinstance(rows, list), 'Invalid Sent subject rows')
                        for row in rows:
                            sent_at = instant(row['sentDateTime'])
                            require(subject and normalized_subject(row['subject']) == subject
                                    and lower <= sent_at <= upper and row == _compact_sent_subject_row(row),
                                    'Invalid Sent subject row')
                            if sent_at >= start:
                                subjects[subject].append(row)
                    through, built_at = upper, built
                    incremental = True
            except (AttributeError, KeyError, TypeError, ValueError):
                subjects.clear()

        if not incremental:
            through = max(now, needed_through)
            subjects = self._read_sent_subjects(start, through)
        elif through < needed_through:
            refreshed_through = max(now, needed_through)
            fresh = self._read_sent_subjects(through, refreshed_through, incremental=True)
            for subject, rows in fresh.items():
                subjects[subject] = rows + subjects[subject]
            through = refreshed_through
        payload = canonical({'account': account, 'from': utc_stamp(start), 'through': utc_stamp(through),
                             'built_at': utc_stamp(built_at), 'subjects': subjects})
        if not saved or payload != saved[0]:
            db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)', (SENT_SUBJECTS_KEY, payload))
        return through, subjects

    def match_inbound_sent(self, message, persons, now=None, *, subjects=None, sent_index=None):
        """Find a registered owner for a linked, otherwise-unregistered reply.

        Header links use exact Sent-folder Internet-ID lookups. For messages
        with a reply or forward prefix, the normalized subject fallback is
        bounded to one matching message in the 90 days before receipt.
        """
        account = self.settings['account'].lower()
        for identity in _header_message_ids(message):
            sent = self.sent_message_by_internet_id(identity)
            if sent is None:
                continue
            person = self._registered_recipient(sent, persons, account)
            if person is not None:
                return {'match': 'internet-message-id', 'sent': sent, 'person': person}

        from .mailbox_triage import (SENT_SUBJECT_WINDOW, normalized_subject,
                                     sent_subject_match, subject_requirement)
        if subject_requirement(message):
            return None
        received = instant(message['receivedDateTime'])
        start = received - SENT_SUBJECT_WINDOW
        index = sent_index(received) if sent_index else self._read_sent_subjects(start, received)
        subject = normalized_subject(message.get('subject'))
        candidates = subjects[subject] if subjects is not None else []
        for sent in index.get(subject, ()):
            if start <= instant(sent['sentDateTime']) <= received:
                candidates.append({'sent': sent})
        _, link = sent_subject_match(message, persons, account, candidates)
        return link

    def conversation_messages(self, conversation):
        """Complete, fully paginated conversation inventory across all folders.

        Unlike thread(), this preserves drafts outside Drafts so an absent ID
        can be corroborated without mistaking a filtered row for a deletion.
        """
        query={'$filter':"conversationId eq '"+conversation.replace("'","''")+"'",'$top':'100',
               '$select':'id,internetMessageId,conversationId,from,toRecipients,ccRecipients,subject,body,receivedDateTime,sentDateTime,isDraft,hasAttachments,internetMessageHeaders,parentFolderId'}
        return self.graph.pages('/me/messages?'+urlencode(query))

    def thread(self, conversation):
        rows=self.conversation_messages(conversation)
        # Moving to Deleted Items retains isDraft=true and /me/messages still
        # lists it. Only a draft still in Drafts may block a new reply.
        if any(m.get('isDraft') and m.get('parentFolderId') for m in rows):
            folder=self.drafts_folder_id()
            rows=[m for m in rows if not m.get('isDraft') or not m.get('parentFolderId')
                  or m['parentFolderId'] == folder]
        return rows

    def research_thread(self, conversation, *, bounce_context=None):
        rows=self.thread(conversation)
        unsupported=[]
        # Graph supplies @odata.type as an annotation alongside the projection.
        query=urlencode({'$top':'100','$select':'id,name,size,contentType'})
        # Keep all envelopes for completeness checks. Skip attached originals
        # only when the native registry check confirms an off-plan bounce.
        attached = [row for row in rows if row.get('hasAttachments')]
        if bounce_context is not None:
            from .paper_held import without_delivery_failures
            attached = without_delivery_failures(attached, self.settings['account'].lower(), bounce_context,
                                                 hydration=True)
        for row in attached:
            path='/me/messages/'+quote(row['id'],safe='')+'/attachments'
            row['attachments']=self.graph.pages(path+'?'+query)
            for attachment in row['attachments']:
                kind=attachment.get('@odata.type')
                size=attachment.get('size')
                if kind==FILE_ATTACHMENT and isinstance(size,int) and 0<=size<=MAX_ATTACHMENT_BYTES:
                    continue
                unsupported.append(_attachment_issue(row, attachment, size))
        if unsupported:
            raise UnsupportedThreadAttachments(unsupported)
        return rows

    def attachment_content(self, message, attachment):
        path='/me/messages/'+quote(message['id'],safe='')+'/attachments/'+quote(attachment['id'],safe='')
        return self.graph.request(path)['contentBytes']

    def conversation_for_message(self, identity):
        require(isinstance(identity, str) and identity.strip(), 'Missing internetMessageId')
        query = {'$filter': "internetMessageId eq '" + identity.replace("'", "''") + "'",
                 '$select': 'id,internetMessageId,conversationId', '$top': '100'}
        rows = self.graph.pages('/me/messages?' + urlencode(query))
        conversations = {m.get('conversationId') for m in rows if m.get('internetMessageId') == identity}
        if not conversations:
            return None
        require(len(conversations) == 1 and all(conversations),
                'internetMessageId resolves to ambiguous conversations')
        return conversations.pop()

    def _owner_receipt_messages(self, context, account, recipient, conversation=None, exclude=None):
        from .owner_drafts import native, RECEIPT_READ_LIMIT
        live=[]
        cache=getattr(self,'_owner_receipt_cache',{})
        for receipt in native('receipts',context=context,account=account,recipient=recipient,
                              conversation=conversation) if context is not None else []:
            identity=receipt['remote_id']
            if identity==exclude:continue
            if identity not in cache:
                require(len(cache)<RECEIPT_READ_LIMIT,'Owner-draft receipt read bound exceeded')
                cache[identity]=None
                try:message=self.message(identity)
                except HTTPError as exc:
                    if exc.code!=404:raise
                    continue
                if (message.get('id')==identity and message.get('isDraft') is True
                        and message.get('parentFolderId')==self.drafts_folder_id()):
                    cache[identity]={**message,'folder':'drafts'}
            message=cache[identity]
            if (message and message.get('conversationId')==receipt['conversationId']
                    and address(message.get('from',{}))==account
                    and recipient in {address(a) for a in message.get('toRecipients',[])+message.get('ccRecipients',[])}):
                live.append(message)
        return live

    def _owner_coverage_rows(self, context, rows, incoming, account, recipient):
        from .owner_drafts import native
        candidates=native('coverage-receipts',context=context,rows=rows,incoming=incoming,
                          account=account,recipient=recipient)
        # Header-only search hits share receipt readbacks and their bound.
        # `covered` still checks ownership against the original context and
        # live headers, so a removed header cannot become a trusted receipt.
        return self._owner_receipt_messages({'saved_replies':candidates},account,recipient,
                                            incoming.get('conversationId'))

    def _require_no_newer_elsewhere(self, packet, latest, account, owner_draft=None,
                                    source_date='receivedDateTime', handled_inbound=None,
                                    unresolved_reply_recipients=(), blocked_inbound=None):
        """Block a reply when a recipient wrote again in another conversation.

        Exchange may file a Gmail reply as a new conversation. A draft written
        against the older thread would then ignore the newest message. A later
        Sent handles that message. Automatic replies also recognize a routed
        no-reply and earlier messages in its reviewed snapshot unless this
        recipient has an unresolved historical selection. A saved owner
        reply in the separate conversation covers it only while saving an owner draft.
        """
        if self.settings.get('cross_conversation_guard') is not True:
            return
        from .owner_drafts import CLAIM_PREFIX, PREFIX, SUFFIX, native
        from .thread_staging import normalize_message_id
        team = {a.casefold() for a in self.settings.get('team_addresses', ())}
        since = instant(latest[source_date])
        primary = {a.casefold() for a in packet['to']}
        for recipient in sorted({a.casefold() for a in packet['to'] + packet['cc']} - team - {account}):
            historical = recipient in unresolved_reply_recipients
            rows = self.recipient_history(recipient)
            replied = [instant(r['sentDateTime']) for r in rows
                       if r.get('folder') == 'sentitems' and not r.get('isDraft') and r.get('sentDateTime')]
            # the owner may already have answered the latest message from another
            # conversation: the stale draft must not
            # be saved. Same-thread Sent is checked by latest_sent_message_id.
            # A Sent that answers their newer message in that other conversation
            # is a separate exchange and does not count.
            if recipient in primary:
                newer_in = [(r.get('conversationId'), instant(r['receivedDateTime'])) for r in rows
                            if r.get('folder') == 'inbox' and not r.get('isDraft')
                            and address(r.get('from', {})) == recipient and r.get('receivedDateTime')
                            and instant(r['receivedDateTime']) > since]
                for r in rows:
                    if (r.get('folder') != 'sentitems' or r.get('isDraft') or not r.get('sentDateTime')
                            or r.get('conversationId') == packet['thread_id']):
                        continue
                    at = instant(r['sentDateTime'])
                    require(at <= since or any(c == r.get('conversationId') and t < at for c, t in newer_in),
                            'Actual Sent to ' + recipient + ' after the latest incoming message in another '
                            'conversation; re-check whether this reply is still needed')
            for row in rows:
                if (row.get('folder') != 'inbox' or row.get('isDraft')
                        or row.get('conversationId') == packet['thread_id']
                        or address(row.get('from', {})) != recipient
                        or not row.get('receivedDateTime')):
                    continue
                at = instant(row['receivedDateTime'])
                if at <= since or any(sent > at for sent in replied):
                    continue
                conversation = row.get('conversationId')
                identity = normalize_message_id(row.get('internetMessageId'))
                evidence = (handled_inbound or {}).get(conversation, {}).get(identity)
                reviewed = (evidence is True or (isinstance(evidence, dict)
                            and instant(evidence['receivedDateTime']) == at and evidence['sender'] in ('', recipient)))
                if reviewed and not historical:
                    continue
                task = (unresolved_reply_recipients.get(recipient)
                        if reviewed and isinstance(unresolved_reply_recipients, dict)
                        else (blocked_inbound or {}).get(conversation, {}).get(identity))
                require(owner_draft is not None and native('covered', context=owner_draft,
                        rows=self._owner_coverage_rows(owner_draft,rows,row,account,recipient),
                        incoming=row, account=account, recipient=recipient),
                        (CLAIM_PREFIX + task if task else PREFIX + recipient) + SUFFIX)

    def _require_mathesis_not_introduced(self, packet, rows, account, context=None, exclude=None, *, converted=False):
        """Refuse a reply that would introduce Mathesis to someone a second time."""
        base_url = self.settings.get('mathesis_base_url')
        if not contains_mathesis_invitation(packet.get('body'), base_url):
            return
        team = {a.casefold() for a in self.settings.get('team_addresses', ())}
        addresses = packet['to'] + (packet['cc'] if converted else [])
        recipients = sorted({a.casefold() for a in addresses} - team - {account})
        prior = mathesis_introduced(rows, account, base_url)
        for recipient in recipients:
            if prior:break
            for row in self.recipient_history(recipient):
                if (row.get('folder') != 'sentitems' or row.get('isDraft')
                        or row.get('conversationId') == packet['thread_id'] or not row.get('id')):
                    continue
                prior = mathesis_introduced([self.message(row['id'])], account, base_url)
                if prior:
                    break
        require(not prior, 'Mathesis was already introduced to this correspondent in '
                + (prior or {}).get('message_id', '') + ' at ' + (prior or {}).get('sent_at', '')
                + '; revise the letter without the Mathesis paragraph')
        saved=[]
        if context is not None:
            context={'saved_replies':[*context.get('saved_replies',[]),
                                     *context.get('introduction_drafts',[])]}
        for recipient in recipients if context is not None else []:
            for draft in self._owner_receipt_messages(context,account,recipient,exclude=exclude):
                saved.append({**draft,'isDraft':False, 'sentDateTime':draft.get('createdDateTime'),
                              'internetMessageId':draft['id']})
        pending = mathesis_introduced(saved, account, base_url)
        require(not pending, 'Another saved owner draft contains the Mathesis paragraph in '
                + (pending or {}).get('message_id','')
                + '; retry after that paragraph is removed or the draft is resolved')

    def _check_attachment_limit(self, total):
        limit = self.settings.get('max_total_attachment_bytes', DEFAULT_TOTAL_ATTACHMENT_BYTES)
        require(type(limit) is int and limit >= 0, 'Invalid mailbox.max_total_attachment_bytes')
        require(total <= limit, f'Total message attachment size {total} bytes exceeds the mailbox limit of {limit} bytes')

    def preflight(self, packet, request, allow_draft_id=None):
        started = self.clock()
        self._owner_receipt_cache = {}
        self._converted_reply_packet = None
        converted = None
        outgoing = False
        if any(started - at > 30 for folder, at in self._history_observed.items() if folder != 'drafts'):
            self._history_folders = {}
            self._history_observed = {}
            self._history_started = None
        self._preflight_history_started = started
        account=self.verify_owner()
        require(account == packet['sender'], 'Approved sender differs from actual mailbox owner')
        require(self.settings.get('reconciled') is True, 'Complete Inbox/Sent reconciliation before any mailbox write')
        self._check_attachment_limit(sum(len(base64.b64decode(a['content_b64'], validate=True))
                                         for a in packet['attachments']))
        evidence = {}
        if packet['kind']=='firstcontact':
            # Per-recipient participant search (complete below Graph's cap, with
            # the shared full-scan fallback) instead of reading all Sent and Inbox
            # metadata: the full scans took ~12 min per tick on 2026-11-02.
            for recipient in sorted(set(packet['to']+packet['cc'])):
                rows=self.recipient_history(recipient)
                require(not any(r['folder']=='sentitems' for r in rows),
                        'Actual Sent already contains contact with this recipient')
                require(not any(r['folder']=='inbox' and address(r.get('from',{}))==recipient for r in rows),
                        'Actual Inbox already contains correspondence; use the existing thread')
        else:
            rows=self.thread(packet['thread_id'])
            require(not any(m.get('isDraft') and m.get('id') != allow_draft_id for m in rows),
                    'A server draft already exists; preserve the user draft')
            converted = request['inputs'].get('converted_firstcontact')
            if converted is not None:
                from .paper_held import without_delivery_failures
                rows = without_delivery_failures(rows, account, request.get('bounce_context'))
            incoming=[m for m in rows if not m.get('isDraft') and address(m.get('from',{})) != account]
            latest_in = max(incoming, key=lambda m: instant(m['receivedDateTime']), default=None)
            sent = [m for m in rows if not m.get('isDraft') and address(m.get('from', {})) == account]
            latest_sent = max(sent, key=lambda m: instant(m['sentDateTime']), default=None)
            latest, source_date = reply_source(latest_in, latest_sent, converted is not None)
            outgoing = source_date == 'sentDateTime'
            require(latest['internetMessageId'] == packet['latest_inbound_message_id'],
                    'A newer incoming message requires a new reply/review')
            self._require_no_newer_elsewhere(packet, latest, account, request.get('owner_draft'),
                                              source_date, request.get('handled_inbound'),
                                              request.get('unresolved_reply_recipients', ()),
                                              request.get('blocked_inbound'))
            exception = reply_recipient_exception(packet, latest, account, rows,
                                                  self.settings.get('team_addresses', ()), converted,
                                                  request.get('to_predecessors'))
            from .registry import mail_thread_contacts
            evidence['mail_thread_contacts'] = mail_thread_contacts(rows, latest, packet['to'] + packet['cc'])
            if exception:
                from .paper_held import RECIPIENT_BLOCK
                for recipient in exception['added'] if converted is not None else ():
                    history = self.recipient_history(recipient)
                    prefix = RECIPIENT_BLOCK + recipient + ': '
                    require(not any(r['folder'] == 'sentitems' for r in history), prefix + 'already-contacted-in-sent')
                    require(not any(r['folder'] == 'inbox' and address(r.get('from', {})) == recipient
                                    for r in history), prefix + 'already-contacted-in-inbox')
                evidence['recipient_exception'] = exception
            expected_sent=request['inputs'].get('latest_sent_message_id')
            require((latest_sent or {}).get('internetMessageId') == expected_sent,
                    'Actual Sent changed or its source identity was not captured')
            if contains_mathesis_invitation(packet['body'], self.settings.get('mathesis_base_url')):
                self._require_mathesis_not_introduced(packet, rows, account, request.get('owner_draft'),
                                                      allow_draft_id, converted=converted is not None)
        now=self.clock()
        # Shared reads may precede this preflight. Expire at the oldest read,
        # never extend a snapshot's authority by starting another send.
        checked = self._preflight_history_started
        require(now < checked + 60, 'Mailbox preflight expired; repeat fresh checks')
        if converted is not None:
            self._converted_reply_packet = (digest(packet), checked + 60, outgoing, request.get('bounce_context'))
        return {'checked_at':checked,'expires_at':checked+60,'complete':True,'paused':False,
                'contacts':{a:'clear' for a in packet['to']+packet['cc']}, **evidence}

    def message(self, identity, *, html_body=False):
        fields = ('id,internetMessageId,conversationId,from,toRecipients,ccRecipients,bccRecipients,'
                  'subject,body,isDraft,internetMessageHeaders,sentDateTime,parentFolderId,'
                  'createdDateTime,lastModifiedDateTime')
        if html_body:
            fields += ',receivedDateTime'
        path = '/me/messages/'+quote(identity,safe='')+'?'+urlencode({'$select': fields})
        return self.graph.request(path, html_body=True) if html_body else self.graph.request(path)

    def drafts_folder_id(self):
        if getattr(self, '_drafts_folder', None) is None:
            self._drafts_folder = self.graph.request('/me/mailFolders/drafts?$select=id')['id']
        return self._drafts_folder

    def deleted_items_folder_id(self):
        if getattr(self, '_deleted_items_folder', None) is None:
            self._deleted_items_folder = self.graph.request('/me/mailFolders/deleteditems?$select=id')['id']
        return self._deleted_items_folder

    def _quote_suffixes(self, message, packet):
        if not any(h.get('name', '').lower() == HTML_FORMAT_HEADER and h.get('value') == HTML_QUOTED
                   for h in message.get('internetMessageHeaders', [])):
            return ()
        identity = (packet.get('thread_id'), packet.get('latest_inbound_message_id'))
        if identity not in self._quote_sources:
            rows = self.thread(packet['thread_id'])
            sources = [m for m in rows if m.get('internetMessageId') == identity[1]
                       and not m.get('isDraft') and address(m.get('from', {})) != packet['sender']]
            require(len(sources) == 1, 'Quoted reply source is missing or ambiguous')
            source = self.message(sources[0]['id'], html_body=True)
            require(source.get('internetMessageId') == identity[1]
                    and source.get('conversationId') == identity[0] and not source.get('isDraft')
                    and address(source.get('from', {})) != packet['sender'], 'Quoted reply source identity changed')
            self._quote_sources[identity] = source, body_text(sources[0])
        source, source_text = self._quote_sources[identity]
        if not can_quote(source, packet['to'] + packet['cc']):
            return ()
        return quote_suffixes(source, source_text, self.html_style, self.display_timezone, self.max_quoted_html_bytes)

    def matches(self, message, packet, *, exact_large=False):
        if not (address(message.get('from',{}))==packet['sender']
                and sorted(address(a) for a in message.get('toRecipients',[]))==sorted(packet['to'])
                and sorted(address(a) for a in message.get('ccRecipients',[]))==sorted(packet['cc'])
                and message.get('subject')==packet['subject']
                and letter_matches(body_text(message), packet['body'], html_letter=is_html_letter(message),
                                   quote_suffixes=self._quote_suffixes(message, packet))):
            return False
        expected = {a['name']: (a['media_type'], base64.b64decode(a['content_b64'], validate=True))
                    for a in packet['attachments']}
        path = '/me/messages/' + quote(message['id'], safe='') + '/attachments'
        query = '?$top=100'
        if any(len(raw) >= UPLOAD_THRESHOLD for _, raw in expected.values()):
            query += '&$select=id,name,size,contentType,isInline'
        for value in self.graph.pages(path + query):
            entry = expected.pop(value.get('name'), None)
            if entry is None or value.get('@odata.type') != FILE_ATTACHMENT or value.get('isInline'):
                return False
            media_type, raw = entry
            if len(raw) >= UPLOAD_THRESHOLD:
                # Graph reports the stored attachment size, which includes a
                # small encoding overhead (live 2026-11-20: 5,255,386 reported
                # for 5,255,225 raw bytes); exact bytes are compared below.
                size = value.get('size')
                if type(size) is not int or not len(raw) <= size <= len(raw) + ATTACHMENT_SIZE_OVERHEAD:
                    return False
                if exact_large:
                    content_path = path + '/' + quote(value['id'], safe='') + '/$value'
                    if self.graph.request(content_path, raw_response=True) != raw:
                        return False
            else:
                encoded = value.get('contentBytes')
                if encoded is None:
                    encoded = self.attachment_content(message, value)
                if (value.get('contentType') != media_type
                        or base64.b64decode(encoded, validate=True) != raw):
                    return False
        return not expected

    def find(self, folder, key):
        # A custom header is correlation only. Callers verify the message and
        # attachments against the reviewed packet before recording a receipt.
        since=datetime.fromtimestamp(self.attempt_started-300,timezone.utc).isoformat().replace('+00:00','Z')
        field='sentDateTime' if folder=='sentitems' else 'createdDateTime'
        rows=self.messages(folder,{'$filter':field+' ge '+since})
        found=[]
        for row in rows:
            message=self.message(row['id'])
            headers={h['name'].lower():h['value'] for h in message.get('internetMessageHeaders',[])}
            if headers.get('x-outreach-attempt')==key:found.append(message)
        require(len(found)<=1, 'Multiple mailbox copies share an attempt; reconcile manually')
        return found[0] if found else None

    def _upload_attachment(self, draft_id, attachment, raw):
        path = '/me/messages/' + quote(draft_id, safe='') + '/attachments/createUploadSession'
        size = len(raw)
        session = self.graph.request(path, 'POST', {'AttachmentItem': {
            'attachmentType': 'file', 'name': attachment['name'], 'size': size,
            'contentType': attachment['media_type'],
        }})
        url = session.get('uploadUrl')
        offset = 0
        while offset < size:
            end = min(offset + UPLOAD_CHUNK_BYTES, size)
            for attempt in range(UPLOAD_ATTEMPTS):
                try:
                    if attempt:
                        try:
                            _, state = self.graph.upload_request(url, 'GET')
                        except _UploadRequestError as exc:
                            if end == size and exc.status in (404, 410):
                                # Completion can close the session before a lost final response.
                                # The draft attachment readback still has to pass.
                                return
                            raise
                        resume = _upload_offset(state)
                        require(offset <= resume <= end, 'Graph attachment upload returned an unexpected offset')
                        if resume == end:
                            break
                        offset = resume
                        end = min(offset + UPLOAD_CHUNK_BYTES, size)
                    status, state = self.graph.upload_request(url, 'PUT', raw[offset:end], offset=offset, size=size)
                    if end == size:
                        require(status == 201, 'Graph attachment upload did not confirm completion')
                    else:
                        require(status in (200, 202) and _upload_offset(state) == end,
                                'Graph attachment upload did not confirm the chunk range')
                    break
                except _UploadRequestError as exc:
                    if not exc.retryable or attempt == UPLOAD_ATTEMPTS - 1:
                        raise
                    time.sleep(attempt + 1)
            offset = end

    def _discard_incomplete_draft(self, draft_id):
        try:
            observed = self.message(draft_id)
            require(observed.get('id') == draft_id and observed.get('isDraft') is True,
                    'Created message is no longer a draft')
            self.delete_draft(draft_id)
        except HTTPError as exc:
            if exc.code != 404:
                raise

    def create_draft(self, packet, key, replacing=None, *, quote_source: bool):
        decoded = [(a, base64.b64decode(a['content_b64'], validate=True)) for a in packet['attachments']]
        self._check_attachment_limit(sum(len(raw) for _, raw in decoded))
        small = [(a, raw) for a, raw in decoded if len(raw) < UPLOAD_THRESHOLD]
        large = [(a, raw) for a, raw in decoded if len(raw) >= UPLOAD_THRESHOLD]
        if packet['kind']=='reply':
            rows=self.thread(packet['thread_id'])
            require(not any(m.get('isDraft') and m.get('id') != replacing for m in rows),
                    'A server draft already exists; preserve the user draft')
            proof = self._converted_reply_packet
            converted = bool(proof and proof[0] == digest(packet))
            outgoing = False
            if converted:
                from .paper_held import without_delivery_failures
                _, expires, outgoing, bounce_context = proof
                require(self.clock() < expires, 'Mailbox preflight expired; repeat fresh checks')
                rows = without_delivery_failures(rows, packet['sender'], bounce_context)
                incoming = [m for m in rows if not m.get('isDraft') and address(m.get('from', {})) != packet['sender']]
                sent = [m for m in rows if not m.get('isDraft') and address(m.get('from', {})) == packet['sender']]
                latest, source_date = reply_source(
                    max(incoming, key=lambda m: instant(m['receivedDateTime']), default=None),
                    max(sent, key=lambda m: instant(m['sentDateTime']), default=None), True)
                require((source_date == 'sentDateTime') == outgoing
                        and latest['internetMessageId'] == packet['latest_inbound_message_id'],
                        'A newer incoming message requires a new reply/review')
            sources=[m for m in rows if m.get('internetMessageId')==packet['latest_inbound_message_id']
                     and not m.get('isDraft') and (address(m.get('from',{}))==packet['sender']) == outgoing]
            require(len(sources)==1, 'Latest inbound message is missing or ambiguous in the reply conversation')
            # The prior letter may disclose material to a newly copied coauthor.
            quote_source = quote_source and not outgoing
            source_text=body_text(sources[0])
            source=self.message(sources[0]['id'], html_body=quote_source)
            require(source.get('internetMessageId')==packet['latest_inbound_message_id']
                    and source.get('conversationId')==packet['thread_id'] and not source.get('isDraft')
                    and (not converted or (address(source.get('from')) == address(sources[0].get('from'))
                                           and without_delivery_failures([source], packet['sender'], bounce_context)))
                    and (address(source.get('from',{}))==packet['sender']) == outgoing,
                    'Reply source identity changed while reading threading headers')
            quote_source = quote_source and can_quote(source, packet['to'] + packet['cc'])
            if quote_source:
                self._quote_sources[(packet['thread_id'], packet['latest_inbound_message_id'])] = source, source_text
            headers={h['name'].lower():h['value'] for h in source.get('internetMessageHeaders',[])}
        else:
            for row in self.messages('drafts'):
                if row.get('id') == replacing:
                    continue
                require(not set(packet['to']+packet['cc']) &
                        {address(a) for a in row.get('toRecipients',[])+row.get('ccRecipients',[])},
                        'A server draft for this recipient already exists; preserve it')
        body={'subject':packet['subject'],'body':{'contentType':'HTML','content':render_body(packet['body'], self.html_style)},
              'from':{'emailAddress':{'address':packet['sender']}},
              'toRecipients':[{'emailAddress':{'address':a}} for a in packet['to']],
              'ccRecipients':[{'emailAddress':{'address':a}} for a in packet['cc']],
              'internetMessageHeaders':[{'name':'x-outreach-attempt','value':key},
                                        {'name':HTML_FORMAT_HEADER,'value':HTML_LETTER}],
              'attachments':[{'@odata.type':FILE_ATTACHMENT,'name':a['name'],
                              'contentType':a['media_type'],'contentBytes':a['content_b64']} for a, _ in small]}
        # Use MIME for replies so the exact source Message-ID remains in both
        # In-Reply-To and References; only engine sends include the source quote.
        self._reply_draft_rows = None
        if packet['kind']=='reply':
            import email.policy
            from email.message import EmailMessage
            mime=EmailMessage(policy=email.policy.SMTP)
            for name,value in [('From',packet['sender']),('To',', '.join(packet['to'])),
                               ('Cc',', '.join(packet['cc'])),('Subject',packet['subject']),
                               ('In-Reply-To',packet['latest_inbound_message_id']),
                               ('References',packet['latest_inbound_message_id']),('X-Outreach-Attempt',key)]:
                if value:mime[name]=value
            mime[HTML_FORMAT_HEADER] = HTML_QUOTED if quote_source else HTML_LETTER
            if headers.get('thread-index'):
                # Zimbra and other non-Exchange senders put their own 22-byte value
                # in Thread-Index (live 2026-11-20: first byte 0xCD, not the 0x01
                # of an MS-OXOMSG ConversationIndex). It cannot be extended, so
                # omit the pair; In-Reply-To and References thread the reply and
                # replies_in_thread() accepts exactly that.
                try:
                    child=child_thread_index(headers['thread-index'],self.clock())
                except ValueError:
                    child=None
                if child is not None:
                    mime['Thread-Index']=child
                    mime['Thread-Topic']=headers.get('thread-topic') or source.get('subject') or packet['subject']
            plain, html = draft_bodies(packet['body'], source, source_text, quote_source=quote_source,
                                       style=self.html_style, display_timezone=self.display_timezone,
                                       max_quoted_html_bytes=self.max_quoted_html_bytes)
            mime.set_content(plain)
            mime.add_alternative(html, subtype='html')
            for a, raw in small:
                main,sub=a['media_type'].split('/',1)
                mime.add_attachment(raw,maintype=main,subtype=sub,filename=a['name'])
            # Keep longer conversation indices as raw base64 header values;
            # the default 78-column folding can turn them into RFC 2047 words.
            encoded = base64.b64encode(mime.as_bytes(policy=email.policy.SMTP.clone(max_line_length=998)))
            require(len(encoded) <= 4 * 1024 * 1024, 'MIME draft exceeds Graph upload limit')
            draft=self.graph.mime('/me/messages', encoded)
        else:
            draft=self.graph.request('/me/messages','POST',body)
        draft_id = draft['id']
        try:
            for attachment, raw in large:
                self._upload_attachment(draft_id, attachment, raw)
            observed = self.message(draft_id)
            require(self.matches(observed, packet) and (not large or observed.get('isDraft') is True),
                    'Created draft differs from the reviewed packet; do not send')
            if packet['kind']=='reply':
                require(replies_in_thread(observed, packet), 'Created reply is not in the original conversation')
        except Exception as exc:
            try:
                self._discard_incomplete_draft(draft_id)
            except Exception:
                raise GateError(f'{exc}; incomplete draft {draft_id} could not be removed') from None
            raise
        self._remember_history_write('drafts', observed)
        return observed

    def submit(self, packet, key):
        return self.submit_tracked(packet,key,lambda draft:None)

    def submit_tracked(self, packet, key, before_send):
        from .tick import stage_timing
        try:
            with stage_timing('delivery-draft-create'):
                draft=self.create_draft(packet,key,quote_source=True)
        except Exception as exc:
            raise NotSent((str(exc) or type(exc).__name__)[:300]) from exc
        # The queue checkpoints this marker before /send. A crash after the
        # marker is always uncertain, even if the HTTP call never returned.
        before_send(draft['id'])
        self._reply_draft_rows = None
        with stage_timing('delivery-send-call'):
            self.graph.request('/me/messages/'+quote(draft['id'],safe='')+'/send','POST',{})
        self._remember_history_write('drafts', draft, remove=True)
        self._remember_history_write('sentitems', {**draft, 'isDraft': False,
            'sentDateTime': datetime.fromtimestamp(self.clock(), timezone.utc).isoformat()})
        self.sent=None
        return Submission(draft['id'])

    def own_draft(self, draft, packet, key):
        require(self.verify_owner()==packet['sender'], 'Draft cleanup mailbox owner changed')
        values=[h['value'] for h in draft.get('internetMessageHeaders',[])
                if h['name'].lower()=='x-outreach-attempt']
        require(values==[key] and draft.get('isDraft') is True and self.matches(draft,packet,exact_large=True),
                'Attempt draft is not our unchanged unsent draft; preserve the user version')

    def legacy_not_sent(self, packet, key):
        if packet['kind']!='reply':return None
        draft=self.find('drafts',key)
        if draft is None:return None
        self.own_draft(draft,packet,key)
        if not draft.get('conversationId') or replies_in_thread(draft, packet):return None
        return 'Created reply is not in the original conversation; verified own unsent draft '+draft['id']

    def discard_draft(self, packet, key):
        draft=self.find('drafts',key)
        if draft is not None:
            # Re-read immediately before deletion; correlation alone never
            # authorizes deleting an edited, sent or owner-created message.
            draft=self.message(draft['id'])
            self.own_draft(draft,packet,key)
            self._reply_draft_rows = None
            self.graph.request('/me/messages/'+quote(draft['id'],safe=''),'DELETE')
        require(self.find('drafts',key) is None, 'Attempt draft cleanup is not yet confirmed')
        return 'Own unsent attempt draft removed or confirmed absent'

    def delete_draft(self, remote_id):
        require(isinstance(remote_id, str) and remote_id.strip(), 'Missing draft remote ID')
        self._reply_draft_rows = None
        self.graph.request('/me/messages/'+quote(remote_id, safe=''), 'DELETE')
        self._remember_history_write('drafts', {'id': remote_id}, remove=True)

    def move_draft_to_deleted(self, remote_id):
        require(isinstance(remote_id, str) and remote_id.strip(), 'Missing draft remote ID')
        self._reply_draft_rows = None
        moved = self.graph.request('/me/messages/'+quote(remote_id, safe='')+'/move',
                                   'POST', {'destinationId':'deleteditems'})
        self._remember_history_write('drafts', {'id': remote_id}, remove=True)
        return moved

    def prepare_sent_readback(self, attempts):
        from .send_journal import native
        from .tick import stage_timing
        # Publish the batch only after a complete successful scan. A failed
        # scan invalidates an older batch and every row uses its own lookup.
        self._send_readback = None
        self._send_readback_attempts = {}
        if not attempts:return
        since=datetime.fromtimestamp(min(a['started'] for a in attempts)-300,timezone.utc).isoformat().replace('+00:00','Z')
        with stage_timing('delivery-sent-readback'):
            rows=self.messages('sentitems',{'$filter':'sentDateTime ge '+since})
            matches=native('sent-matches',attempts=attempts,messages=rows)
        self._send_readback_attempts = {a['key']:a for a in attempts}
        self._send_readback = matches

    def lookup(self, packet, key):
        from .tick import stage_timing
        with stage_timing('delivery-sent-readback'):
            if self._send_readback is not None and key in self._send_readback_attempts:
                ids=self._send_readback[key]
                require(len(ids)<=1, 'Multiple mailbox copies share an attempt; reconcile manually')
                message=self.message(ids[0]) if ids else None
                if message is not None:
                    from .send_journal import native
                    observed=native('sent-matches',attempts=[self._send_readback_attempts[key]],messages=[message])
                    require(message.get('id') == ids[0] and observed[key] == ids,
                            'Sent identity changed after batch scan')
            else:message=self.find('sentitems',key)
            if message is None:return None
            require(not message.get('isDraft') and self.matches(message,packet,exact_large=True),
                    'Actual Sent differs from the reviewed packet')
            require(message.get('internetMessageId') and message.get('sentDateTime'), 'Sent receipt is incomplete')
            return Readback(key,digest(packet),message['id'],'graph:sent:'+message['internetMessageId'],message['sentDateTime'])

    def save_draft(self, packet, key, recovery=False):
        draft=self.find('drafts',key)
        existing = draft is not None
        if draft is None:
            require(not recovery, 'Draft outcome unknown; retain intent and check the original attempt')
            draft=self.create_draft(packet,key,quote_source=False)
        require(draft.get('isDraft') and self.matches(draft,packet,exact_large=existing),
                'Server draft was edited; preserve the user version')
        return {'remote_id':draft['id'],'attempt_key':key,
                'evidence_ref':'graph:draft:'+draft['id'],'content_hash':digest(packet),
                'saved_at':draft.get('createdDateTime'), 'conversationId':draft.get('conversationId')}


def configured(config, root, *, access_token=None):
    if config.get('mailbox_adapter') != 'microsoft-graph':return None
    from pathlib import Path
    ops=json.loads((Path(root)/'tables/operations.json').read_text())
    require(ops['processing_boundary'].get('mailbox_reconciled') is True,
            'Imported Inbox/Sent boundary has not been reconciled')
    settings={**config.get('mailbox',{}),'reconciled':True, **mail_settings(config),
              'mathesis_base_url':config.get('mathesis',{}).get('base_url')}
    require(settings.get('account'), 'Configure and verify the mailbox owner')
    if access_token is None:
        access_token = os.environ.get('OUTREACH_GRAPH_ACCESS_TOKEN')
    return GraphMailbox(Graph(access_token), settings)


def _previous_attachment_refs(db, conversation):
    """Recover attachment IDs and inputs from replies staged before the index."""
    index = {}
    rows = db.execute("""SELECT json_extract(request, '$.inputs.thread') FROM tasks
                         WHERE kind='reply' AND json_extract(request, '$.inputs.thread_id')=?
                         ORDER BY rowid""", (conversation,))
    for (thread,) in rows:
        for message in json.loads(thread or '[]'):
            for attachment in message.get('attachments', []):
                ref = attachment.get('selected_input') or {}
                sha = ref.get('sha256')
                tag = ref.get('release_tag')
                if (attachment.get('id') and isinstance(sha, str) and re.fullmatch(r'[a-f0-9]{64}', sha)
                        and ref.get('name') == 'attachment-' + sha
                        and isinstance(tag, str) and re.fullmatch(r'outreach-input-[a-f0-9]{32}', tag)
                        and isinstance(ref.get('bytes'), int) and 0 < ref['bytes'] <= MAX_ATTACHMENT_BYTES):
                    index[attachment['id']] = ref
    return index


def preserve_attachments(thread, ledger, identity, *, fetch=None, listings=None, upload=True):
    """Bind verified assets, or return False if an upload pass is needed."""
    from .queue import canonical
    attachments=[(m,a) for m in thread for a in m.get('attachments',[])]
    if not attachments:
        return True
    db=ledger.tasks.db
    conversation=identity['thread_id']
    key='mailbox-attachments:'+digest(conversation)
    saved=db.execute('SELECT payload FROM pipeline_state WHERE key=?',(key,)).fetchone()
    index=json.loads(saved[0]) if saved else _previous_attachment_refs(db,conversation)
    references=[index.get(a.get('id')) for _,a in attachments]
    if not upload and not all(references):
        return False

    releases=ledger.releases
    listings={} if listings is None else listings
    tag='outreach-input-'+digest(identity)[:32]

    def verified(ref):
        release_tag,name=ref['release_tag'],ref['name']
        if release_tag not in listings:
            listings[release_tag]=releases.task_assets(release_tag)
        asset=(listings[release_tag] or {}).get(name)
        if asset is None or asset.get('size')!=ref['bytes']:
            return False
        expected='sha256:'+ref['sha256']
        if asset.get('digest'):
            return asset['digest']==expected
        with tempfile.TemporaryDirectory(dir=ledger.folder) as temp:
            releases.run('release','download',release_tag,'--repo',releases.repo,
                         '--pattern',name,'--dir',temp)
            raw=(Path(temp)/name).read_bytes()
        if len(raw)!=ref['bytes'] or hashlib.sha256(raw).hexdigest()!=ref['sha256']:
            return False
        asset['digest']=expected  # Cache the verified readback for this tick.
        return True

    references=[ref if ref and verified(ref) else None for ref in references]
    if not all(references):
        if not upload:
            return False
        by_sha={}
        for ref in index.values():
            candidates=by_sha.setdefault(ref['sha256'],{})
            candidates[ref['release_tag']]=ref
        reused={ref['sha256']:ref for ref in references if ref}
        unsupported=[]
        with tempfile.TemporaryDirectory(dir=ledger.folder) as temp:
            files={}
            for i, (message, attachment) in enumerate(attachments):
                if references[i]:
                    continue
                encoded=attachment.get('contentBytes')
                if encoded is None:
                    require(fetch is not None,'Thread attachment content is unavailable')
                    encoded=fetch(message,attachment)
                raw=base64.b64decode(encoded,validate=True)
                if len(raw)>MAX_ATTACHMENT_BYTES:
                    unsupported.append(_attachment_issue(message, attachment, len(raw)))
                    continue
                require(raw,'Select a supported thread attachment size')
                sha=hashlib.sha256(raw).hexdigest()
                if sha not in reused:
                    old=next((ref for ref in by_sha.get(sha,{}).values() if verified(ref)),None)
                    if old:
                        reused[sha]=old
                    else:
                        name='attachment-'+sha
                        path=Path(temp)/name
                        path.write_bytes(raw)
                        files[path]={'release_tag':tag,'name':name,'bytes':len(raw),'sha256':sha}
                        reused[sha]=files[path]
                references[i]=reused[sha]
            if unsupported:
                raise UnsupportedThreadAttachments(unsupported)
            if files:
                releases.upload_task_batch(files,tag,listings)
                require(all(verified(ref) for ref in files.values()),'Thread attachment input readback differs')
    updated={**index,**{a['id']:ref for (_,a),ref in zip(attachments,references) if a.get('id')}}
    if updated and (not saved or updated!=index):
        db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',(key,canonical(updated)))
    for (_,attachment),ref in zip(attachments,references):
        attachment.pop('contentBytes',None)
        attachment['selected_input']=ref
    return True


REPLY_OWNER_RULE=('Route routing.mail=owner (a draft for the owner to send herself) whenever the latest incoming message or the needed reply touches anything personal, asks about us or the project (who we are, affiliation, how the results are produced, tools/AI, funding, plans, motives), or concerns meetings/calls, invitations, collaboration terms, byline order or submission timing. Purely academic mathematics, including a letter produced from an answered decision, may use routing.mail=auto after exact independent review and fresh mailbox checks. When unsure, choose owner. (User 2026-11-18.) Academic includes: technical progress, checks and corrections on a joint manuscript; corrections to a paper, note or OEIS entry; adding requested references; welcoming further mathematical questions or ideas without new commitments. Reserve owner for the listed personal/about-us/meeting/byline/submission-timing topics; never route an academic letter owner merely because it concerns joint work or the correspondent offered more problems. (User 2026-11-19.) Introduce Mathesis at most once per correspondent: when inputs.mathesis_introduced is set, or the thread or mailbox history shows an earlier letter of ours carrying the Mathesis link, omit the Mathesis paragraph entirely; never append it mechanically to follow-ups. (User 2026-11-22.)')


NDR_SENDERS={'postmaster', 'mailer-daemon', 'mail delivery subsystem'}
MACHINE_SENDERS={'no-reply', 'noreply'} | NDR_SENDERS
NDR_SUBJECT=re.compile(r'^\s*(?:Undeliverable|Delivery Status Notification|Mail delivery failed|Returned mail|Delivery has failed)\b', re.I)
FAILED_HEADER=re.compile(r'^\s*(?:Final-Recipient|X-Failed-Recipients)\s*:', re.I | re.M)
BOUNCE_EMAIL=r'[A-Z0-9._%+\-]+@[A-Z0-9.\-]+\.[A-Z]{2,}'


def _adapter_method(mailbox, name):
    """Get an adapter method without treating unittest.mock.Mock attrs as APIs."""
    if type(mailbox).__module__.startswith('unittest.mock'):
        return None
    method=getattr(mailbox, name, None)
    return method if callable(method) else None


def _machine_sender(value):
    local=value.strip().rsplit('@', 1)[0].casefold()
    return local in MACHINE_SENDERS


def _delivery_failure(message):
    """Machine origin alone is insufficient evidence of a failed delivery."""
    sender=(message.get('from') or {}).get('emailAddress') or {}
    local=address(message.get('from')).rsplit('@', 1)[0]
    headers=_message_headers(message)
    return (local in NDR_SENDERS or (sender.get('name') or '').strip().casefold() in NDR_SENDERS
            or bool(NDR_SUBJECT.match(message.get('subject') or ''))
            or any(name in headers for name in ('final-recipient', 'x-failed-recipients'))
            or any(name in message.get('dsn_fields', {}) for name in ('final-recipient', 'x-failed-recipients'))
            or bool(FAILED_HEADER.search(str((message.get('body') or {}).get('content', '')))))


def _bounce_recipient(message, account):
    headers={**message.get('dsn_fields', {}), **_message_headers(message)}
    text=str(message.get('body', {}).get('content', ''))
    # Prefer delivery diagnostics over quoted original-message headers, which
    # can name other, reachable people. Delivered-To identifies this mailbox.
    values=[headers[name] for name in ('final-recipient', 'x-failed-recipients', 'original-recipient')
            if headers.get(name)]
    patterns=[r'^\s*(?:Final-Recipient|X-Failed-Recipients|Original-Recipient)\s*:\s*(?:rfc822\s*;\s*)?<?(' + BOUNCE_EMAIL + ')',
              r'Your message to\s+<?(' + BOUNCE_EMAIL + r")>?\s+couldn['’]t be delivered",
              r'<?(' + BOUNCE_EMAIL + r")>?\s+wasn['’]t found at",
              r'<?(' + BOUNCE_EMAIL + r')>?[^\n]{0,160}\bUser unknown\b']
    for pattern in patterns:
        values.extend(re.findall(pattern, text, re.I | re.M))
    sender=address(message.get('from',{}))
    for value in values:
        for candidate in re.findall(BOUNCE_EMAIL, value, re.I):
            candidate=candidate.strip('.').lower()
            if candidate not in {account.lower(), sender} and not _machine_sender(candidate):
                return candidate
    return None


UNREGISTERED='unregistered sender, no link to our Sent'
AUTOMATED='automated or bulk mail'
UNSUPPORTED_ATTACHMENTS='unsupported thread attachments; operator selection needed'
REFUSAL_BLOCKED='active refusal; retained'
AGED='older than 14 days'
READ_FAILED='thread read failed; retained'
REGISTERED_MACHINE='registered machine sender; operator review'
SUPERSEDED='superseded; awaiting selected message'
MISSING_READBACK='Inbox message missing from conversation readback; retained'
ATTACHMENT_FAILED='thread attachment preservation failed; retained'
ANSWERED='answered by a later Sent Items message in this conversation'
BUDGET_REASONS={'tick budget; retained', 'bounded; retained'}
THREAD_EVIDENCE=('thread_has_sent', 'superseded_registered')
INTAKE_HOLDS={UNSUPPORTED_ATTACHMENTS, REFUSAL_BLOCKED, 'owner-controlled', AGED}
UNMAPPED_RECHECK_SECONDS=6*3600
READ_FAILURE_RECHECK_SECONDS=15*60
AUTH_BACKOFF_LIMIT=4*3600  # Distinct from the six-hour isolation marker.
READ_FAILURE_REPORT_SECONDS=24*3600
AGED_RETENTION_SECONDS=90*86400
MAX_INBOUND_AGE=timedelta(days=14)
UNRESOLVABLE_INBOUND = {'missing conversation identity', 'missing Internet Message-ID', MISSING_READBACK}
LOCAL_EXPIRY = {UNREGISTERED, READ_FAILED, ATTACHMENT_FAILED, AUTOMATED, REGISTERED_MACHINE,
                SUPERSEDED, 'editorial-action'} | UNRESOLVABLE_INBOUND | BUDGET_REASONS
ATTENTION_CATEGORIES = {'editorial-action', 'service-notice', 'linked-reply', 'known-contact', 'likely-contact'}


def _mailbox_failure(exc):
    return isinstance(exc, HTTPError) and exc.code in (401, 403, 429)


def _auth_failed(row):
    return row.get('read_failure_status') in (401, 403)


def _failure_cooldown(exc, *, attachment=False):
    if (isinstance(exc, HTTPError) and exc.code in (400, 404, 410)
            or isinstance(exc, GateError)
            or type(exc) is ValueError and str(exc) == PAGINATION_LIMIT
            or attachment and isinstance(exc, binascii.Error)):
        return UNMAPPED_RECHECK_SECONDS
    return READ_FAILURE_RECHECK_SECONDS


REPORT_FIELDS = ('read_error_reported_at', 'read_mailbox_alarm_status', 'read_transition_reported_at')


def _last_attempt(row):
    at = row.get('checked_at' if row.get('intake_reason') == READ_FAILED else 'read_failed_at')
    return at if type(at) in (int, float) else None


def _retry_delay(row):
    delay = row.get('read_failure_cooldown')
    if delay == UNMAPPED_RECHECK_SECONDS or (_auth_failed(row) and type(delay) in (int, float)
                                            and READ_FAILURE_RECHECK_SECONDS <= delay <= AUTH_BACKOFF_LIMIT):
        return delay
    return READ_FAILURE_RECHECK_SECONDS


def _read_paused(row, now):
    at = _last_attempt(row)
    return at is not None and now-at < _retry_delay(row)


def _auth_backoff(row):
    return READ_FAILURE_RECHECK_SECONDS < _retry_delay(row) < UNMAPPED_RECHECK_SECONDS


def _repeated_refusal(row):
    return (_auth_failed(row) and _retry_delay(row) != UNMAPPED_RECHECK_SECONDS and
            (isinstance(row.get('read_denial_continued'), bool) or row.get('read_quiet_retry') is True))


def _bounce_priority(row):
    # Legacy bounces only have a report time. It affects ordering, never the cooldown.
    for field in ('read_failed_at', 'read_error_reported_at'):
        if type(row.get(field)) in (int, float):
            return row[field]
    return float('-inf')


def _can_expire(reason, category, registered, evidence):
    return (reason != SUPERSEDED and not registered and evidence.get('sender_registered') is not True
            and not any(evidence.get(flag) for flag in THREAD_EVIDENCE)
            and (category in {'bulk', 'editorial-info'} or
                 (reason == UNREGISTERED and category == 'person' and evidence.get('evidence_checked') is True)))


def recent_no_task(no_task, now):
    cutoff = now - MAX_INBOUND_AGE
    recent = []
    for key, record in no_task.items():
        try:
            received = instant(record['receivedDateTime'])
        except (KeyError, TypeError, ValueError, AttributeError):
            continue
        if cutoff <= received <= now:
            recent.append((received, key, record))
    recent.sort(key=lambda entry: entry[:2], reverse=True)
    return {key: record for _, key, record in recent}


def _has_registry_history(person):
    from .registry import activity
    detail=activity(person)
    return bool(detail['threads'] or any(e.get('kind') == 'sent' for e in detail['events']))


def inbound_excluded(message, triage, *, editorial=False):
    """The shared intake classification gates for reply-worthy inbound mail."""
    from .mailbox_triage import EDITORIAL_CONFIRMATION, bulk_reason, category
    if editorial and EDITORIAL_CONFIRMATION.search(message.get('subject') or ''):
        details = triage.classify(message, intake_reason='')
        if details['category'] == 'editorial-action':
            return details
    headers = _message_headers(message)
    if bulk_reason(address(message.get('from', {})), headers):
        details = triage.classify(message)
        if details['category'] in {'bulk', 'editorial-info', 'editorial-action', 'service-notice'}:
            return details
    if headers.get('auto-submitted', 'no').split(';', 1)[0].strip().casefold() != 'no':
        return category('bulk', 'Auto-Submitted header')


def observe_safely(ledger, observe, messages, **evidence):
    if observe is not None:
        from .reply_holding import isolate
        isolate(ledger, observe, messages, **evidence)


def _intake_order(messages, message_key, registered_addresses, retained, attachment_holds, deferred,
                  routine_rechecks):
    """Use the same Rust ordering as native intake without passing message content."""
    from .note_chain import call_native
    if not messages:
        return [], [], [], []
    candidates = []
    for m in messages:
        key = message_key(m)
        prior = retained.get(key, {})
        candidates.append({'key': digest(key),
                           'registered': address(m.get('from')) in registered_addresses,
                           'owner_recheck': key in routine_rechecks,
                           'auth_retry': _auth_failed(prior),
                           'last_attempt': _last_attempt(prior) if _auth_failed(prior) else None,
                           'backoff': _auth_backoff(prior),
                           'isolated': (_auth_failed(prior) and
                                        prior.get('read_failure_cooldown') == UNMAPPED_RECHECK_SECONDS),
                           'repeat_denial': (_auth_failed(prior) and
                                             isinstance(prior.get('read_denial_continued'), bool)),
                           'auth_deferred': prior.get('auth_deferred') is True,
                           'retained': key in retained or m.get('conversationId') in attachment_holds})
    groups = call_native({'schema': 'outreach.intake-order.v1', 'candidates': candidates,
                          'previous': deferred}, program='outreach-creation-recovery', label='Intake order')
    require(len(groups) == 4 and sorted(i for group in groups for i in group) == list(range(len(messages))),
            'Invalid native intake order')
    return tuple([messages[i] for i in group] for group in groups)


@recording.stage_frame('intake')
def intake(ledger, config, root, mailbox, revision=None, now=None, *, observe=None):
    """Actual Inbox -> one immutable reply task per current incoming message."""
    if mailbox is None or config['paused'] or not config['kinds'].get('reply'):return
    # Match the native tick. Retain previous for ordering and rebuild pending
    # from denied units, even when this scan fails before the first admission.
    tick=getattr(ledger,'tick',None)
    deferred=tick.previous.get('mailbox-intake',[]) if tick else []
    if tick:
        tick.pending.pop('mailbox-intake', None)
    from pathlib import Path
    from .mailbox_triage import (ANNOTATION_FIELDS, EDITORIAL_CONFIRMATION, SENT_SUBJECT_WINDOW,
                                 Triage, bulk_reason, category, recipients, subject_requirement)
    from .pipeline import request
    from .registry import people
    from .thread_staging import (FINISHED_INBOUND_STATES, INBOUND_STATES,
                                 active_inbound_tasks, inbound_tasks, normalize_message_id)
    tasks=ledger.tasks;db=tasks.db
    account=mailbox.verify_owner()
    require(mailbox.settings.get('reconciled') is True, 'Mailbox boundary is not reconciled')
    previous=db.execute("SELECT payload FROM pipeline_state WHERE key='mailbox'").fetchone()
    previous=json.loads(previous[0]) if previous else {}
    live_since=mailbox.settings.get('live_since')
    replay=bool(previous.get('through') and live_since and not previous.get('intake_audited'))
    since=live_since if replay else previous.get('through') or live_since
    require(since, 'Set the verified live Inbox start after reconciling the historical boundary')
    now=now or datetime.now(timezone.utc)
    cutoff=now.isoformat().replace('+00:00','Z')
    require(datetime.fromisoformat(since.replace('Z','+00:00')) <=
            datetime.fromisoformat(cutoff.replace('Z','+00:00')), 'Mailbox cursor is in the future')
    incoming=mailbox.messages('inbox',{'$filter':'receivedDateTime ge '+since+' and receivedDateTime le '+cutoff})
    def present(row):
        return {k:v for k,v in row.items() if v is not None}
    # Discard undated retries before they can shadow a dated Inbox copy or hold its thread.
    retained_rows=[present(m) for m in previous.get('unmapped') or []
                   if isinstance(m, dict) and isinstance(received := m.get('receivedDateTime'), str) and received]
    incoming=[*retained_rows,*incoming]
    observe_safely(ledger, observe, incoming)
    persons=people(root)
    snapshot=_adapter_method(mailbox,'sent_snapshot')
    sent_snapshot = snapshot() if snapshot else ()
    triage=Triage(root,config,(),account,sent_snapshot,persons=persons)
    latest_sent_by_thread = {}
    for item in sent_snapshot:
        conversation = item.get('conversationId')
        if (conversation and not item.get('isDraft') and address(item.get('from')) == account
                and item.get('sentDateTime')):
            at = instant(item['sentDateTime'])
            if conversation not in latest_sent_by_thread or at > latest_sent_by_thread[conversation][0]:
                latest_sent_by_thread[conversation] = (at, item.get('internetMessageId') or item.get('id'))
    triage.index_sent_tasks(db)
    decisions_path=Path(root)/'tables/decisions.json'
    controlled=json.loads(decisions_path.read_text()).get('owner_controlled_threads',[]) if decisions_path.exists() else []
    controlled={name.casefold() for name in controlled}
    controlled_ids={p['id'] for p in persons if p['name'].casefold() in controlled or
                    any(r.get('owner_controlled') is True or r.get('hub',{}).get('owner_controlled') is True
                        for r in p['records'])}
    registered_addresses={email for person in persons for email in person['emails']}
    revision=revision or source_head()
    pending={};bounces=[];bounce_keys=set();seen={}
    no_task=recent_no_task(previous.get('no_task') or {}, now)
    exit_events={}
    live_start=instant(live_since) if live_since else None
    attachment_holds={m['conversationId']:{'checked_at':m['checked_at'],
                                         'attachment_issues':m['attachment_issues']}
                      for m in retained_rows
                      if m.get('conversationId') and m.get('intake_reason')==UNSUPPORTED_ATTACHMENTS and
                      m.get('checked_at') is not None and 'attachment_issues' in m}
    notices=[];notice_keys=set();notice_count=previous.get('machine_notice_count') or 0
    budget=config.get('automation',{}).get('max_new_tasks_per_tick',4)
    def message_key(message):
        identity=message.get('internetMessageId')
        return normalize_message_id(identity) or identity or message.get('id') or (
            message.get('conversationId'),message.get('receivedDateTime'))
    previous_covered={message_key(m):present(m) for m in previous.get('covered') or []}
    covered={}
    coverage=None
    observations=None

    retained = {message_key(m): m for m in retained_rows}

    def in_window(message):
        received=message.get('receivedDateTime')
        if not received:
            return False
        received_at=instant(received)
        return received_at <= now and (live_start is None or live_start <= received_at
                                       or message_key(message) in retained)

    def record_no_task(message, reason, **evidence):
        key=message_key(message)
        pending.pop(key,None)
        if instant(message['receivedDateTime']) >= now - MAX_INBOUND_AGE:
            no_task[digest(key)]={'reason':reason, 'receivedDateTime':message['receivedDateTime'],
                                 'internetMessageId':message.get('internetMessageId'),
                                 'remote_id':message.get('id'), **evidence}
        else:
            record_exit(message, reason, **evidence)

    def record_exit(message, reason, **evidence):
        fields={name:message.get(name) for name in
                ('id','internetMessageId','conversationId','receivedDateTime')}
        exit_events[message_key(message)] = {**fields, 'reason':reason, **evidence}

    def remember(message,reason,*,details=None,handled=False,**extra):
        fields={'id','internetMessageId','conversationId','from','toRecipients','ccRecipients',
                'subject','receivedDateTime','sentDateTime','internetMessageHeaders'}
        key=message_key(message)
        if key in pending and not handled:return
        # A later projection of the same ID may lack the original thread.
        prior=retained.get(key, {})
        if (not handled and prior.get('conversationId') == message.get('conversationId')
                and 'read_error_reported_at' in prior):
            extra.update({k: prior[k] for k in REPORT_FIELDS if k in prior})
        for flag in THREAD_EVIDENCE:
            if prior.get(flag) or message.get(flag):
                extra[flag]=True
        if reason=='owner-controlled' and 'owner_ids' in message:
            extra.setdefault('owner_ids', message['owner_ids'])
        if reason in {UNREGISTERED, SUPERSEDED, AGED}:
            for name in ('evidence_checked', 'sender_registered', 'aged_from'):
                if name in message:
                    extra.setdefault(name, message[name])
        if reason in LOCAL_EXPIRY and instant(message['receivedDateTime']) < now-MAX_INBOUND_AGE:
            registered = address(message.get('from')) in registered_addresses
            current = triage.classify(message, intake_reason=reason)
            if registered or current['category'] in ATTENTION_CATEGORIES:
                details = current
            elif 'category' not in (details or {}):
                details = ({k:message[k] for k in ANNOTATION_FIELDS if k in message}
                           if 'category' in message else current)
            if _can_expire(reason, details['category'], registered, extra):
                return
            # A legacy checked_at alone proves nothing about the thread.
            extra.update(aged_from=reason, checked_at=tasks.clock())
            reason=AGED
            details={**details, 'category_reason':'Inbound message is older than 14 days'}
        if reason in UNRESOLVABLE_INBOUND:
            expires_at = (instant(message['receivedDateTime']) + MAX_INBOUND_AGE).timestamp()
            extra = {'checked_at': tasks.clock(), **extra, 'expires_at': expires_at}
        annotation={} if details and 'category' in details else triage.classify(message,intake_reason=reason)
        if reason==UNSUPPORTED_ATTACHMENTS:
            annotation['category_reason']='Unsupported thread attachments need operator selection'
        row={**{k:v for k,v in message.items() if k in fields and v is not None},
             'intake_reason':reason,**annotation,**(details or {}),**extra}
        no_task.pop(digest(key),None)
        if handled:
            pending.pop(key,None)
            exit_events.pop(key,None)
            covered[key]=row
        else:
            pending[key]=row
    def remember_covered(message):
        nonlocal coverage, observations
        identity=normalize_message_id(message.get('internetMessageId'))
        task_id = None
        if identity:
            if coverage is None:coverage=active_inbound_tasks(tasks, include_finished=True)
            if group := coverage.get(identity):
                task_id = group[0]['task_id']
        # A partial readback can select a retained message older than a reply
        # already in the ledger. Check this before staging as well as at save.
        prior = retained.get(message_key(message))
        retained_here = prior is not None and prior.get('conversationId') == message.get('conversationId')
        if not task_id and (retained_here or message.get('intake_reason') == AGED):
            if identity:
                task_id = (covered.get(identity) or previous_covered.get(identity, {})).get('task_id')
            if observations is None:observations = reply_observations()
            latest = observations.get(message.get('conversationId'))
            if not task_id and latest and latest[0] >= instant(message['receivedDateTime']):
                task_id = latest[1]
        if not task_id:return False
        remember(message,'covered',handled=True,
                 details=category('covered',f'Inbound message is covered by task {task_id}',task_id=task_id))
        return True

    def reply_observations():
        # Project only the dates and thread IDs, then update as tasks stage.
        states = INBOUND_STATES | FINISHED_INBOUND_STATES
        latest = {}
        for task_id, thread, at, hydrated, resolved_at in db.execute(f"""
            SELECT id, json_extract(request, '$.inputs.thread_id'),
                   json_extract(request, '$.inputs.mailbox_observation.at'),
                   json_extract(data, '$.thread_inputs.thread_id'),
                   json_extract(data, '$.thread_inputs.mailbox_observation.at')
            FROM tasks WHERE kind='reply' AND state IN ({','.join('?' for _ in states)}) ORDER BY rowid
        """, tuple(states)):
            for conversation, stamp in ((thread, at), (hydrated or thread, resolved_at)):
                if not conversation or not stamp:continue
                try:
                    observed = instant(stamp)
                except (AttributeError, TypeError, ValueError):
                    continue
                if observed <= now and (conversation not in latest or observed > latest[conversation][0]):
                    latest[conversation] = (observed, task_id)
        return latest

    def defer(message,reason,*,details=None,failed=None):
        hold=attachment_holds.get(message.get('conversationId'))
        # Failed rechecks must not replace an operator hold or reset its clock.
        failure = {k:message[k] for k in ('read_failed_at', 'read_failure_cooldown', 'read_failure_status',
                                         'read_denial_continued', 'read_quiet_retry', 'read_isolation_confirmed')
                   if k in message}
        if failed is not None:
            failure = dict(failed)
            if (hold is None and message.get('intake_reason') not in INTAKE_HOLDS
                    and message.get('intake_reason') != SUPERSEDED):
                remember(message, READ_FAILED, checked_at=tasks.clock(), **failure)
                return
            failure['read_failed_at'] = tasks.clock()
        if hold is not None and message.get('intake_reason') != SUPERSEDED:
            remember(message,UNSUPPORTED_ATTACHMENTS,**hold,**failure)
        elif message.get('intake_reason') and (message.get('checked_at') is not None or 'read_failed_at' in failure):
            if message.get('checked_at') is not None:
                failure['checked_at'] = message['checked_at']
            remember(message,message['intake_reason'],**failure,
                     details={k:message[k] for k in ANNOTATION_FIELDS if k in message})
        else:
            remember(message, READ_FAILED if message.get('intake_reason') == READ_FAILED else reason, details=details)

    # A newly selected alias may still match Sent or stage during the upload pass.
    fresh_predecessors = {}

    def retain_predecessor(message, prior):
        _, sent, actual_keys = seen[message['conversationId']]
        key = message_key(message)
        evidence = {'thread_has_sent':True} if sent else {}
        if sent and (key in actual_keys or key in retained) and sent[0] > instant(message['receivedDateTime']):
            record_no_task(message, ANSWERED, sent=sent[1])
        elif key not in actual_keys:
            remember(prior, MISSING_READBACK, **evidence)
        else:
            remember(prior, SUPERSEDED, checked_at=tasks.clock(),
                     sender_registered=(prior.get('sender_registered') is True or
                                        address(prior.get('from')) in registered_addresses), **evidence)

    def superseded(message, prior, reason):
        selected, _, actual_keys = seen[message['conversationId']]
        if remember_covered(message):
            return
        key = message_key(message)
        if key in retained or key not in actual_keys:
            retain_predecessor(message, prior)
        elif selected not in retained and address(message.get('from')) in registered_addresses:
            fresh_predecessors[key] = (message, reason)
        else:
            record_no_task(message, reason, selected=selected)
    bounce_failures = {}

    def incomplete_machine(message):
        return not (message.get('receivedDateTime') and message.get('internetMessageId'))

    def remember_bounce(message):
        key=message_key(message)
        if key in bounce_keys:return
        bounce_keys.add(key)
        remember_copy={k:v for k,v in message.items() if k in
                       {'id','internetMessageId','conversationId','from','toRecipients','ccRecipients',
                        'subject','receivedDateTime','sentDateTime','internetMessageHeaders','dsn_fields'}}
        dsn=dict(message.get('dsn_fields', {}))
        for name, value in re.findall(r'^\s*(Final-Recipient|Original-Recipient|X-Failed-Recipients)\s*:\s*([^\n]+)',
                                     str(message.get('body', {}).get('content', '')), re.I | re.M):
            dsn[name.casefold()]=value.strip()
        if dsn:remember_copy['dsn_fields']=dsn
        recipient=_bounce_recipient(message,account) or message.get('original_recipient') or message.get('recipient')
        if not recipient or incomplete_machine(message):
            remember_copy.update(bounce_failures.get(key, {}))
        remember_copy.update({'intake_reason':'bounce', 'reason':'bounce', 'recipient':recipient,
                              'original_recipient':recipient})
        bounces.append(present(remember_copy))
    def remember_notice(message, count=True):
        nonlocal notice_count
        key=message_key(message)
        if key in notice_keys:return
        notice_keys.add(key)
        notice_count+=int(count)
        row={k:v for k,v in message.items() if v is not None and k in
             {'id','internetMessageId','conversationId','from','subject','receivedDateTime'}}
        if incomplete_machine(message):
            row.update(bounce_failures.get(key, {}))
        notices.append({**row, 'intake_reason':'machine_notice'})

    retry_error = None
    paused_status = None
    continued_after_denial = False
    read_attempts = 0
    probe_for = None
    successes = []
    denied_at = {}

    def deferral_details():
        reason = f'Thread reads paused after HTTP {paused_status}' if paused_status else 'Tick time budget exhausted'
        return {'category_reason': reason, **({'auth_deferred': True} if paused_status in (401, 403) else {})}

    def read_thread(research, conversation):
        nonlocal read_attempts, probe_for, paused_status
        read_attempts += 1
        # Spend the one allowance before calling the adapter. Any failure
        # leaves the original pause in force.
        denied, probe_for = probe_for, None
        thread = research(conversation)
        successes.append(conversation)
        if denied is not None and denied != conversation:
            paused_status = None
        return thread

    def other_success(conversation):
        # A successful read of the item's own thread cannot corroborate its attachment.
        return any(successes[i] != conversation for i in range(denied_at.get(conversation, 0), len(successes)))

    def failure_fields(exc, message, *, kind, sole_pending=False):
        nonlocal paused_status, continued_after_denial, probe_for
        attachment = kind == 'attachment'
        bounce = kind == 'bounce'
        failure = {'read_failure_status': exc.code} if isinstance(exc, HTTPError) else {}
        cooldown = _failure_cooldown(exc, attachment=attachment)
        if _auth_failed(failure):
            conversation = message.get('conversationId')
            # Failed boundary replays are retried from the historical bounce.
            prior = message if bounce else retained.get(message_key(message), {})
            previous_status = (prior.get('read_failure_status')
                               if prior.get('conversationId') == conversation and _auth_failed(prior) else None)
            changed = previous_status is not None and previous_status != exc.code
            # An intervening healthy tick cannot reclassify a mailbox pause.
            isolated = (previous_status == exc.code and
                        (prior.get('read_denial_continued') is True or
                         prior.get('read_failure_cooldown') == UNMAPPED_RECHECK_SECONDS))
            corroborated = other_success(conversation)
            denied_at[conversation] = len(successes)
            can_continue = exc.code == 403 if bounce else kind == 'thread' or previous_status is not None
            if isolated and not bounce and corroborated:
                cooldown = UNMAPPED_RECHECK_SECONDS
            elif corroborated and not changed and not continued_after_denial and can_continue:
                # All bounce lookups share the one-denial allowance with threads.
                continued_after_denial = True
                if isolated:
                    cooldown = UNMAPPED_RECHECK_SECONDS
                else:
                    failure['read_denial_continued'] = True
            else:
                paused_status = exc.code
                # A bounce reached on the single extra read has seen no
                # success either. Keep its own retry clock moving.
                bounce_probe = bounce and continued_after_denial and not successes
                quiet_retry = (kind in ('thread', 'bounce') and (read_attempts == 1 or bounce_probe)
                               and previous_status == exc.code)
                # A prior continuation can be the start of an outage. Only
                # renew an established isolation without a successful read.
                already_isolated = prior.get('read_failure_cooldown') == UNMAPPED_RECHECK_SECONDS
                repeated = prior.get('read_quiet_retry') is True
                if quiet_retry and (kind == 'thread' and already_isolated or
                                    bounce and exc.code == 403 and (already_isolated or repeated or sole_pending and isolated)):
                    cooldown = UNMAPPED_RECHECK_SECONDS
                else:
                    # A changed status may request another lead read, but only
                    # a matching quiet retry counts toward backoff.
                    if quiet_retry:
                        failure['read_quiet_retry'] = True
                        if repeated:
                            # Keep a lone recovery signal on the short clock.
                            if multiple_denials:
                                limit = 3600 if exc.code == 401 else AUTH_BACKOFF_LIMIT
                                cooldown = min(_retry_delay(prior) * 2, limit)
                            if kind == 'thread':
                                probe_for = conversation
                                continued_after_denial = True
                    if not bounce and previous_status is not None:
                        failure['read_denial_continued'] = probe_for is not None
            if kind == 'thread' and cooldown == UNMAPPED_RECHECK_SECONDS and corroborated:
                failure['read_isolation_confirmed'] = True
        elif _mailbox_failure(exc):
            paused_status = exc.code
        if attachment or bounce or cooldown == UNMAPPED_RECHECK_SECONDS or _auth_failed(failure):
            failure['read_failure_cooldown'] = cooldown
        return failure

    def report_error(exc, row=None, *, bounce=None):
        nonlocal retry_error
        if retry_error is not None:
            return
        # A suppressed report still throttles reads. Retry and reporting use
        # separate clocks so a persistent failure cannot renew its own silence.
        if row is not None:
            reported = row.get('read_error_reported_at')
            clock = tasks.clock()
            prior = bounce if bounce is not None else retained.get(message_key(row), {})
            quiet = _auth_failed(row) and not successes
            changed = _auth_failed(row) and _auth_failed(prior) and prior['read_failure_status'] != exc.code
            # A busy release must not rearm the transition alarm.
            first_pause = row.get('read_quiet_retry') is True and prior.get('read_quiet_retry') is not True
            interrupted = bounce is not None and prior.get('read_denial_continued') is True
            last = row.get('read_transition_reported_at')
            transition = (quiet and (first_pause or interrupted)
                          and (type(last) not in (int, float) or clock-last >= READ_FAILURE_REPORT_SECONDS))
            same_alarm = _auth_failed(prior) and row.get('read_mailbox_alarm_status') == row.get('read_failure_status')
            mailbox_alarm = changed or transition or quiet and not same_alarm
            if not mailbox_alarm and isinstance(reported, (int, float)) and clock-reported < READ_FAILURE_REPORT_SECONDS:
                return
            row['read_error_reported_at'] = clock
            if transition:
                row['read_transition_reported_at'] = clock
            # Report the first confirmed pause separately from a status change.
            if quiet and not changed:
                row['read_mailbox_alarm_status'] = exc.code
            else:
                row.pop('read_mailbox_alarm_status', None)
        retry_error = exc

    def can_enrich(message):
        return (message.get('conversationId') and (message.get('internetMessageId') or message.get('id'))
                and _adapter_method(mailbox, 'research_thread') is not None)

    def enrich_bounce(message, *, incomplete=False, sole_pending=False):
        # The Inbox cursor projection omits body text. Fetch one complete
        # machine message when the adapter supports it so Final-Recipient and
        # ordinary bounce prose can identify the failed address.
        if ((paused_status and probe_for is None) or (not incomplete and message.get('body') is not None)
                or not can_enrich(message)):
            return message
        key = message_key(message)
        prior = bounce_failures.pop(key, {})
        retry = {k: prior[k] for k in REPORT_FIELDS if k in prior}
        if retry:
            bounce_failures[key] = retry
        try:
            rows=read_thread(mailbox.research_thread, message['conversationId'])
            for row in rows:
                if ((message.get('internetMessageId') and row.get('internetMessageId')==message['internetMessageId'])
                        or (message.get('id') and row.get('id')==message['id'])):
                    return {**message, **present(row)}
        except Exception as exc:
            retry.update(read_failed_at=tasks.clock(),
                         **failure_fields(exc, message, kind='bounce', sole_pending=sole_pending))
            bounce_failures[key] = retry
            if _mailbox_failure(exc):
                report_error(exc, retry, bounce=message)
        return message

    # Incomplete metadata uses the same budget, pause and retry clocks as
    # historical NDRs. Only the old catch-all bucket can add to the count.
    old_machine=[];new_bounces=[]
    for bucket in ('machine_notices', 'bounces'):
        for raw in previous.get(bucket) or []:
            item = present(raw)
            count = bucket == 'bounces'
            if not incomplete_machine(item) and (not count or not _delivery_failure(item)):
                remember_notice(item, count=count)
                continue
            old_machine.append((item, count))
            if 'read_failed_at' in item or 'read_error_reported_at' in item:
                bounce_failures[message_key(item)] = {
                    k: item[k] for k in (*REPORT_FIELDS,
                                         'read_failed_at', 'read_failure_status',
                                         'read_failure_cooldown', 'read_denial_continued', 'read_quiet_retry') if k in item}

    denied = (row['conversationId'] for rows in (retained.values(), (m for m, _ in old_machine)) for row in rows
              if _auth_failed(row) and row.get('read_isolation_confirmed') is not True
              and isinstance(row.get('conversationId'), str))
    first_denial = next(denied, None)
    multiple_denials = any(conversation != first_denial for conversation in denied)

    def excluded(message):
        return inbound_excluded(message, triage)
    from .tick import unit
    routine_rechecks = set()
    for key, row in retained.items():
        if row.get('intake_reason') == SUPERSEDED:
            routine_rechecks.add(key)
            continue
        if row.get('intake_reason') != 'owner-controlled':
            continue
        latest = latest_sent_by_thread.get(row.get('conversationId'))
        if latest and latest[0] > instant(row['receivedDateTime']):
            continue
        # A legacy hold can establish ownership from the sender alone.
        owners = row.get('owner_ids') or [p['id'] for p in persons if address(row.get('from')) in p['emails']]
        if controlled_ids.intersection(owners):
            routine_rechecks.add(key)
    fresh, retries, arrivals, backlog = _intake_order(
        [m for m in incoming if in_window(m) and not m.get('isDraft')],
        message_key, registered_addresses, retained, attachment_holds, deferred, routine_rechecks)
    fresh_registered = {message_key(m) for m in fresh
                        if address(m.get('from')) in registered_addresses} - retained.keys()
    unregistered = [m for m in fresh + arrivals + backlog if address(m.get('from')) not in registered_addresses]

    if isinstance(mailbox, GraphMailbox):
        mailbox._sent_subject_index = None

    def sent_index(received, message):
        if mailbox._sent_subject_index is None:
            key = digest(message_key(message))
            with unit(ledger, 'mailbox-intake', key, SENT_SUBJECTS_KEY) as ready:
                if not ready:
                    raise SentSubjectsDeferred('tick budget; retained', 'Tick time budget exhausted')
                try:
                    dates = [received, *(instant(row['receivedDateTime']) for row in unregistered
                             if row.get('receivedDateTime') and not subject_requirement(row))]
                    start = min(dates) - SENT_SUBJECT_WINDOW
                    through, subjects = mailbox._refresh_sent_subjects(db, start, max(dates), now)
                    mailbox._sent_subject_index = (start, through, subjects)
                except Exception as exc:
                    mailbox._sent_subject_index = exc
        if isinstance(mailbox._sent_subject_index, Exception):
            raise mailbox._sent_subject_index
        start, through, subjects = mailbox._sent_subject_index
        if received > through or received - SENT_SUBJECT_WINDOW < start:
            raise SentSubjectsDeferred('thread changed; retained', 'Thread changed outside the Sent subject scan window')
        return subjects

    fetch=_adapter_method(mailbox,'attachment_content')
    listings={}
    uploads=[]

    def stage(message, latest, value, *, upload):
        nonlocal budget
        inputs=value['inputs']
        link={k:inputs[k] for k in ('thread_id','latest_inbound_message_id')}
        prior = retained.get(message_key(message))
        if (prior and prior.get('intake_reason') == ATTACHMENT_FAILED
                and prior.get('conversationId') == link['thread_id'] and _read_paused(prior, tasks.clock())):
            defer(prior, ATTACHMENT_FAILED)
            return
        try:
            ready=preserve_attachments(inputs['thread'],ledger,link,fetch=fetch,listings=listings,upload=upload)
        except UnsupportedThreadAttachments as exc:
            hold={'checked_at':tasks.clock(),'attachment_issues':exc.attachments}
            attachment_holds[link['thread_id']]=hold
            remember(message,UNSUPPORTED_ATTACHMENTS,**hold)
            return
        except Exception as exc:
            remember(message, ATTACHMENT_FAILED, read_failed_at=tasks.clock(),
                     **failure_fields(exc, message, kind='attachment'),
                     details={'category_reason':f'Thread attachment preservation failed ({type(exc).__name__})'})
            report_error(exc, pending.get(message_key(message)))
            return
        if ready:
            row=tasks.add(value)
            if coverage is not None:coverage.update(inbound_tasks([row]))
            if observations is not None:
                thread = inputs['thread_id']
                at = instant(inputs['mailbox_observation']['at'])
                if thread not in observations or at > observations[thread][0]:
                    observations[thread] = (at, row['id'])
            budget-=1
        else:
            uploads.append((message,latest,value))

    def stage_uploads():
        for message,latest,value in uploads:
            with unit(ledger,'mailbox-intake',digest(message_key(message)),'mailbox-intake') as ready:
                if remember_covered(latest):
                    continue
                # The thread projection lacks the previous attachment failure.
                if paused_status or not ready or budget <= 0:
                    prior = retained.get(message_key(message))
                    if (prior and prior.get('conversationId') == message.get('conversationId')
                            and prior.get('intake_reason') == ATTACHMENT_FAILED and _auth_failed(prior)):
                        defer(prior, ATTACHMENT_FAILED)
                        continue
                if paused_status or not ready:
                    defer(message,'tick budget; retained',details=deferral_details())
                elif budget<=0:
                    defer(message,'bounded; retained',details={'category_reason':'New reply task limit reached for this tick'})
                else:
                    stage(message,latest,value,upload=True)
        uploads.clear()

    failed_threads = {}
    awaiting_readback = defaultdict(dict)
    registered_end = len(fresh) + len(retries)
    waiting_for_success = []

    def ordered_messages():
        for index, message in enumerate(fresh + retries + arrivals + backlog):
            if index in (len(fresh), registered_end, registered_end + len(arrivals)):
                # Finish each group's uploads before the next can consume its slots.
                stage_uploads()
            yield message, False
        stage_uploads()
        # Historical recipient lookups can each require a complete thread read.
        # An inclusive boundary replay may already have supplied the missing DSN.
        enriched = {message_key(m): m for m in new_bounces if _bounce_recipient(m, account)}
        def needs_evidence(item):
            return incomplete_machine(item) or not (item.get('original_recipient') or item.get('recipient'))
        sole_pending = sum(1 for item, _ in old_machine
                           if needs_evidence(item) and can_enrich(item) and message_key(item) not in enriched) == 1
        # This is the last source of due reads. Let a repeated bounce take
        # an unused probe only after every non-repeat has had its turn.
        def bounce_order(entry):
            item, _ = entry
            return probe_for is not None and _repeated_refusal(item), _bounce_priority(item)
        for item, count in sorted(old_machine, key=bounce_order):
            key = message_key(item)
            result = item
            if needs_evidence(item):
                if key in enriched:
                    result = {**item, **present(enriched[key])}
                elif can_enrich(item) and not _read_paused(bounce_failures.get(key, {}), tasks.clock()):
                    with unit(ledger,'mailbox-intake',digest(key),'mailbox-intake') as ready:
                        if ready:
                            result = enrich_bounce(item, incomplete=incomplete_machine(item), sole_pending=sole_pending)
            if _delivery_failure(item) or _delivery_failure(result):
                remember_bounce(result)
            else:
                remember_notice(result, count=count)
        for item in new_bounces:
            remember_bounce(enriched.get(message_key(item), item))
        # A historical lookup may be the first successful read of the tick.
        for message in waiting_for_success:
            yield message, True

    for message, after_bounces in ordered_messages():
        key=message_key(message)
        identity=digest(key)
        if identity in no_task:continue
        # Local dispositions must still make progress after the last timed read.
        # Delivery failures and machine notices retain their separate accounting.
        failure = _delivery_failure(message)
        prior = retained.get(key, message)
        if prior.get('conversationId') != message.get('conversationId'):
            prior = message
        reason = prior.get('intake_reason')
        if not failure and reason == AGED:
            checked = prior.get('checked_at')
            if type(checked) not in (int, float):
                checked = tasks.clock()
            if tasks.clock()-checked < AGED_RETENTION_SECONDS:
                remember(prior, AGED, checked_at=checked,
                         details={k:prior[k] for k in ANNOTATION_FIELDS if k in prior})
            else:
                record_exit(prior, '90-day AGED retention limit', aged_from=prior.get('aged_from'))
            continue
        conversation = message.get('conversationId')
        if not failure and reason == SUPERSEDED:
            if remember_covered(prior):
                continue
            answer = latest_sent_by_thread.get(conversation)
            if answer and answer[0] > instant(prior['receivedDateTime']):
                record_no_task(prior, ANSWERED, sent=answer[1])
                continue
        if not failure and reason not in INTAKE_HOLDS and EDITORIAL_CONFIRMATION.search(message.get('subject') or ''):
            editorial = triage.classify(message, intake_reason='')
            if editorial['category'] == 'editorial-action':
                remember(message, 'editorial-action', details=editorial)
                continue
        if not failure:
            sender = address(message.get('from'))
            if _machine_sender(sender):
                if sender in registered_addresses:
                    if reason in INTAKE_HOLDS:
                        defer(prior, reason)
                    else:
                        remember(prior, REGISTERED_MACHINE)
                    continue
                if (prior.get('category') not in ATTENTION_CATEGORIES and reason not in INTAKE_HOLDS
                        and not any(prior.get(flag) for flag in THREAD_EVIDENCE)):
                    # A boundary replay without a retained reason was counted before.
                    counted=(previous.get('through') and not reason and
                             instant(message['receivedDateTime'])<=instant(previous['through']))
                    remember_notice(message, count=not counted)
                    continue
            old = instant(message['receivedDateTime']) < now-MAX_INBOUND_AGE
            if old and reason in LOCAL_EXPIRY:
                remember(prior, reason)
                continue
            if details := excluded(message):
                if reason in INTAKE_HOLDS:
                    defer(prior, reason)
                    continue
                if not reason or reason in BUDGET_REASONS:
                    reason = AUTOMATED
                remember(message,reason,details=details)
                continue
            # A completed read needs no additional budget, even for a different
            # row from the same conversation at the end of the time slice.
            if conversation in seen:
                if seen[conversation][0] != key and key not in pending:
                    superseded(message, prior, 'another incoming message selected for this conversation')
                continue
            if (key in pending and pending[key]['intake_reason'] == MISSING_READBACK
                    and pending[key].get('conversationId') == conversation):
                continue
            if conversation in failed_threads:
                defer(prior, READ_FAILED, failed=failed_threads[conversation])
                continue
            if conversation and key in retained:
                awaiting_readback[conversation][key] = prior
            # Recovery cancels speculative backoff after the short retry
            # interval. Confirmed six-hour isolation keeps its own clock.
            clock = tasks.clock()
            attempt = _last_attempt(prior)
            waiting = (reason == READ_FAILED and _auth_failed(prior)
                       and prior.get('read_isolation_confirmed') is not True
                       and (_retry_delay(prior) == UNMAPPED_RECHECK_SECONDS and address(prior.get('from')) in registered_addresses
                            or _auth_backoff(prior) and attempt is not None
                            and clock-attempt >= READ_FAILURE_RECHECK_SECONDS))
            if _read_paused(prior, clock) and not (waiting and other_success(conversation)):
                if waiting and not after_bounces:
                    waiting_for_success.append(message)
                else:
                    defer(prior, 'tick budget; retained')
                continue
            if reason == SUPERSEDED and conversation in attachment_holds:
                defer(prior, 'tick budget; retained')
                continue
            if (key in routine_rechecks and
                    prior.get('checked_at') is not None and
                    tasks.clock()-prior['checked_at']<UNMAPPED_RECHECK_SECONDS):
                defer(prior, reason)
                continue
        # A replay may carry a recipient, but a failed lookup belongs to the
        # historical pass, behind the bounces that have not had a chance yet.
        if failure and key in bounce_failures:
            new_bounces.append(message)
            continue
        with unit(ledger,'mailbox-intake',identity,'mailbox-intake') as ready:
            if failure:
                new_bounces.append(enrich_bounce(message) if ready else message)
                continue
            # Keep the extra read for the first due non-repeat, including an
            # expired isolation. Skipped rows retain their own attempt clocks.
            if not ready or (paused_status and (probe_for is None or _repeated_refusal(prior))):
                defer(prior, 'tick budget; retained', details=deferral_details())
                continue
            if address(message.get('from',{})) == account:
                record_no_task(message,'mailbox owner is the sender')
                continue
            checked_at=prior.get('checked_at')
            if (reason in UNRESOLVABLE_INBOUND and checked_at is not None
                    and tasks.clock()-checked_at<UNMAPPED_RECHECK_SECONDS):
                defer(prior, reason)
                continue
            if not conversation:
                remember(message,'missing conversation identity')
                continue
            hold=attachment_holds.get(conversation)
            if hold is not None and tasks.clock()-hold['checked_at']<UNMAPPED_RECHECK_SECONDS:
                remember(message,UNSUPPORTED_ATTACHMENTS,**hold)
                continue
            if budget<=0:
                defer(prior,'bounded; retained',details={'category_reason':'New reply task limit reached for this tick'})
                continue
            # Legacy UNREGISTERED rows predate the flag. Wake them on registration.
            changed = (reason == UNREGISTERED and (prior.get('sender_registered') is True)
                       != (address(prior.get('from')) in registered_addresses))
            if (reason in {UNREGISTERED, REFUSAL_BLOCKED} and checked_at is not None
                    and tasks.clock()-checked_at < UNMAPPED_RECHECK_SECONDS and not changed):
                if reason == UNREGISTERED and remember_covered(message):
                    continue
                defer(prior, reason)
                continue
            try:
                thread=read_thread(mailbox.research_thread, conversation)
            except UnsupportedThreadAttachments as exc:
                hold={'checked_at':tasks.clock(),'attachment_issues':exc.attachments}
                attachment_holds[conversation]=hold
                remember(message,UNSUPPORTED_ATTACHMENTS,**hold)
                continue
            except (OSError, HTTPException, ValueError) as exc:
                # Persist the Inbox projection with the cursor, including first
                # observations. Report the first error after the checkpoint.
                failed_threads[conversation] = failure_fields(exc, prior, kind='thread')
                defer(prior, READ_FAILED, failed=failed_threads[conversation])
                report_error(exc, pending.get(key))
                continue
            attachment_holds.pop(conversation,None)
            observe_safely(ledger, observe, thread, complete_thread=True)
            actual=[m for m in thread if not m.get('isDraft') and in_window(m) and
                    address(m.get('from',{})) != account and not _delivery_failure(m)
                    and not _machine_sender(address(m.get('from',{}))) and not excluded(m)]
            sent=[m for m in thread if not m.get('isDraft') and address(m.get('from',{}))==account]
            evidence={'thread_has_sent':True} if sent else {}
            actual_keys = {message_key(m) for m in actual}
            latest=max(actual,key=lambda m:instant(m['receivedDateTime']),default=None)
            selected_prior = retained.get(message_key(latest)) if latest else None
            if selected_prior and selected_prior.get('conversationId') != conversation:
                selected_prior = None
            # A missing successor still gives us the predecessor's recheck.
            # Only reuse this partial read when the selection cannot stage.
            if key not in actual_keys and (not selected_prior or selected_prior.get('intake_reason') != SUPERSEDED):
                remember(message, MISSING_READBACK, **evidence)
                continue
            latest_key=message_key(latest)
            latest_sent=max((m for m in sent if m.get('sentDateTime')),
                            key=lambda m:instant(m['sentDateTime']), default=None)
            answer = ((instant(latest_sent['sentDateTime']), latest_sent.get('internetMessageId') or latest_sent.get('id'))
                      if latest_sent else None)
            snapshot_answer = latest_sent_by_thread.get(conversation)
            newest = snapshot_answer if snapshot_answer and (not answer or snapshot_answer[0] > answer[0]) else answer
            seen[conversation]=(latest_key, newest, actual_keys)
            # A later priority group can complete a read after we already
            # queued a cooldown for the selected row or its predecessors.
            for earlier_key, earlier in awaiting_readback.pop(conversation, {}).items():
                if earlier_key == key or earlier_key not in pending:
                    continue
                del pending[earlier_key]
                if earlier_key != latest_key:
                    superseded(earlier, earlier, 'another incoming message selected for this conversation')
            if key != latest_key:
                superseded(message, prior, 'newer incoming message selected for this conversation')
            # A partial recheck can omit the successor. It cannot make a
            # previously superseded message eligible for a reply again.
            if selected_prior:
                if selected_prior.get('intake_reason') == AGED:
                    continue
                if selected_prior.get('intake_reason') == SUPERSEDED:
                    superseded(latest, selected_prior, 'newer incoming message selected for this conversation')
                    continue
            sender=address(latest.get('from',{}))
            if any(message_key(m)!=latest_key and address(m.get('from')) in registered_addresses for m in actual):
                evidence['superseded_registered']=True
            if not latest.get('internetMessageId'):
                remember(latest,'missing Internet Message-ID',**evidence)
                continue
            if remember_covered(latest):continue
            person=next((p for p in persons if sender in p['emails']),None)
            linked=None
            evidence_checked=True
            if person is None:
                matcher=_adapter_method(mailbox,'match_inbound_sent')
                if matcher is not None:
                    try:
                        if isinstance(mailbox,GraphMailbox):
                            linked=matcher(latest,persons,now=now,subjects=triage.subjects,
                                           sent_index=lambda received: sent_index(received, message))
                        else:
                            linked=matcher(latest,persons,now=now)
                    except SentSubjectsDeferred as exc:
                        remember(latest,exc.intake_reason,details={'category_reason':str(exc)},**evidence)
                        continue
                    except Exception as exc:
                        if _mailbox_failure(exc):
                            remember(latest, READ_FAILED, checked_at=tasks.clock(), **evidence,
                                     **failure_fields(exc, latest, kind='sent'))
                            report_error(exc, pending.get(latest_key))
                            continue
                        evidence_checked=False
                if linked is not None:
                    person=linked['person']
            known_without_current_sent=bool(person is not None and not sent and _has_registry_history(person))
            if person is None or (not sent and not known_without_current_sent and linked is None):
                if instant(latest['receivedDateTime']) >= now-MAX_INBOUND_AGE and remember_covered(latest):continue
                details={'category_reason':'Registered sender has no current thread Sent mail or registry history'} if person else None
                remember(latest,UNREGISTERED,checked_at=tasks.clock(),details=details,
                         sender_registered=sender in registered_addresses, evidence_checked=evidence_checked, **evidence)
                continue
            if answer and answer[0] > instant(latest['receivedDateTime']):
                record_no_task(latest, ANSWERED, sent=answer[1])
                continue
            contacts={address(value) for m in thread for value in
                      [m.get('from',{}),*m.get('toRecipients',[]),*m.get('ccRecipients',[])]}
            subject_link=linked is not None and linked.get('match')=='subject-within-90-days'
            linked_contacts=recipients(linked['sent']) if linked is not None else set()
            if subject_link:
                contacts.update(linked_contacts)
            contacts.discard(account)  # the mailbox owner is not a correspondent
            owners=sorted({p['id'] for p in persons if contacts & set(p['emails'])})
            if person['id'] not in owners:owners.append(person['id']);owners.sort()
            if controlled_ids.intersection(owners):
                for inbound in actual:
                    inbound_key = message_key(inbound)
                    # A new linked alias takes the hold. Its registered Inbox
                    # predecessors keep their own superseded disposition.
                    if linked is not None and selected_prior is None and inbound_key in fresh_registered:
                        continue
                    if inbound_key != latest_key and inbound_key in retained:
                        if (inbound_key not in pending and inbound_key != key
                                and retained[inbound_key].get('intake_reason') != AGED):
                            superseded(inbound, retained[inbound_key], 'another incoming message selected for this conversation')
                        continue
                    if latest_sent is None or instant(inbound['receivedDateTime']) >= instant(latest_sent['sentDateTime']):
                        remember(inbound,'owner-controlled',checked_at=tasks.clock(),owner_ids=owners)
                continue
            details={}
            if linked:
                details=category('linked-reply','Linked to our Sent message',contact_id=person['id'])
                if linked.get('task_id'):
                    details['task_id']=linked['task_id']
            sender_name=((latest.get('from') or {}).get('emailAddress') or {}).get('name')
            blocked=triage.blocked((contacts | linked_contacts)-{account},owners,sender_name)
            if blocked:
                remember(latest,REFUSAL_BLOCKED,checked_at=tasks.clock(),details={**details,'category_reason':blocked})
                continue
            if instant(latest['receivedDateTime']) < now-MAX_INBOUND_AGE:
                remember(latest,AGED,checked_at=tasks.clock(),
                         details={**details,'category_reason':'Inbound message is older than 14 days'})
                continue
            if remember_covered(latest):continue
            link={'thread_id':conversation,'latest_inbound_message_id':latest['internetMessageId']}
            inputs={'automation_contract':1,**link,**({'latest_sent_message_id':latest_sent['internetMessageId']} if latest_sent else {}),
                    'thread':thread,'owner_ids':owners,'user_decision_ever':False,
                    'mathesis_introduced':mathesis_introduced(thread,account,config.get('mathesis',{}).get('base_url')) or False,
                    'mailbox_observation':{'email':sender,'at':latest['receivedDateTime'],
                                           'message_id':latest['internetMessageId'],'evidence_ref':'graph:inbox:'+latest['id']},
                    'instructions':'Read the complete current thread. Decide whether any reply is needed. '
                    'Complete useful research, ask genuine user decisions, preserve user drafts and classify '
                    'confirmed independent publication for automatic manuscript preparation. Return exact routing. '
                    +REPLY_OWNER_RULE}
            if known_without_current_sent:
                prior=_adapter_method(mailbox,'sent_messages_to')
                context=None
                if prior is not None:
                    try:context=prior(sender)
                    except Exception as exc:
                        if _mailbox_failure(exc):
                            paused_status = exc.code
                            report_error(exc)
                        context=None
                inputs['prior_context']=context if context else 'registry-only'
                inputs['instructions']=('This is a new conversation from a known correspondent. The current '
                                        'conversation has no Sent item; use the prior context when present and '
                                        'the registry when it is registry-only. ' + inputs['instructions'])
            if linked is not None:
                inputs['linked_sent_message_id']=linked['sent'].get('internetMessageId')
                alias_person=_alias_recipient(latest,linked['sent'],persons,account) if not subject_link else None
                if alias_person is not None:
                    hint={'email':sender,'name':alias_person['name'],'contact_id':alias_person['id'],
                          'evidence_ref':'graph:inbox:'+latest['id'],
                          'reason':'Incoming sender matches a recipient of our linked Sent message; register this alias after review.'}
                    inputs['registry_proposal_hint']=hint
                    inputs['instructions']=('The sender address is an unregistered alias linked to our Sent message. '
                                            'Preserve the reply task for the registered owner and return routing.registry_proposal '
                                            'with this exact alias and evidence so the operator can register it. ' + inputs['instructions'])
                else:
                    inputs['instructions']=('The unregistered sender is linked to our Sent message, but cannot be '
                                            'uniquely matched to a recipient. Preserve the reply task for the registered '
                                            'owner; do not infer an alias from the task owner. ' + inputs['instructions'])
            value=request('reply',link,person['id'],inputs,revision)
            if db.execute('SELECT 1 FROM tasks WHERE id=?',(value['id'],)).fetchone():
                remember(latest,'covered',handled=True,
                         details=category('covered','Inbound message already has an intake task',task_id=value['id']))
            else:
                stage(latest,latest,value,upload=False)
    stage_uploads()
    # Another priority group can stage a covering reply after the retained row.
    candidates = {key: row for key, row in pending.items() if row['intake_reason'] == AGED or key in retained}
    for key, row in retained.items():
        if key not in candidates and in_window(row) and not row.get('isDraft'):
            candidates[key] = row
    for row in candidates.values():
        remember_covered(row)
    for key, (message, reason) in fresh_predecessors.items():
        if key in pending or key in covered:
            continue
        selected, _, _ = seen[message['conversationId']]
        successor = pending.get(selected)
        if (successor and successor.get('conversationId') == message['conversationId']
                and address(successor.get('from')) not in registered_addresses):
            retain_predecessor(message, message)
        else:
            record_no_task(message, reason, selected=selected)
    # A local lead can consume no read. Only a successful different
    # conversation after this tick's repeated denial proves isolation.
    for key, row in pending.items():
        conversation = row.get('conversationId')
        prior = retained.get(key, {})
        if (conversation in failed_threads and other_success(conversation) and _auth_failed(row)
                and prior.get('conversationId') == conversation and prior.get('read_quiet_retry') is True
                and prior.get('read_failure_status') == row['read_failure_status']):
            row.update(read_failure_cooldown=UNMAPPED_RECHECK_SECONDS, read_isolation_confirmed=True)
            row.pop('read_denial_continued', None)
            row.pop('read_quiet_retry', None)
    # The fallback message key is a tuple, so compare its canonical JSON just
    # like the Rust writer. Keep undated evidence even when the sample is full.
    notices.sort(key=lambda m:(m.get('receivedDateTime') or '', canonical(message_key(m))))
    if len(notices)>20:
        undated=min(20, sum(not m.get('receivedDateTime') for m in notices))
        del notices[undated:undated+len(notices)-20]
    # Advance only after the entire paginated window was read and all observed
    # work was persisted. Unknown/owner-controlled mail remains in the inventory.
    # Keep all new audit records through this checkpoint, then roll back to 20.
    def history(prior, current):
        old = [row for row in prior if message_key(row) not in current]
        return (old + list(current.values()))[-max(20, len(current)):]
    exits = history(previous.get('exit_audit') or [], exit_events)
    db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
               ('mailbox',canonical({'through':cutoff,'account':account,'unmapped':list(pending.values()),'bounces':bounces,
                                     'intake_audited':True,'no_task':no_task,
                                     'covered':history(previous_covered.values(), covered),
                                     **({'exit_audit':exits} if exits else {}),
                                     'bounce_count':len(bounces),
                                     'machine_notice_count':notice_count,
                                     'machine_notices':notices})))
    ledger.save()
    if retry_error is not None:
        raise retry_error
