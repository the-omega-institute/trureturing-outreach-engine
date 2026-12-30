"""Pure presentation of reviewed plain text; packet bytes/hashes stay unchanged."""
import re
from datetime import datetime, timedelta, timezone
from html import escape, unescape

from .queue import require

DEFAULT_HTML_STYLE = ('font-family:Aptos,Aptos_EmbeddedFont,Aptos_MSFontService,Calibri,Helvetica,sans-serif; '
                      'font-size:12pt; color:rgb(0,0,0)')
QUOTE_SEPARATOR = '________________________________'
DEFAULT_DISPLAY_TIMEZONE = 'Asia/Singapore'
DEFAULT_MAX_QUOTED_HTML_BYTES = 256 * 1024
HTML_FORMAT_HEADER = 'x-outreach-body-format'
HTML_LETTER = 'html-letter-v1'
HTML_QUOTED = 'html-quoted-v1'
# Explicit modern fixed offsets, shared with Rust; no host tzdata or DST rules.
DISPLAY_OFFSETS = {'Asia/Singapore': 480, 'Etc/UTC': 0, 'Etc/GMT': 0,
                   **{f'Etc/GMT{sign}{hour}': direction * hour * 60
                      for sign, direction, maximum in (('+', -1, 12), ('-', 1, 14))
                      for hour in range(1, maximum + 1)}}
_WEEKDAYS = ('Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday')
_MONTHS = ('January', 'February', 'March', 'April', 'May', 'June', 'July', 'August',
           'September', 'October', 'November', 'December')
_TIMESTAMP = re.compile(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}'
                        r'(?:\.[0-9]+)?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])')
_STYLE = re.compile(
    r'font-family:[A-Za-z][A-Za-z0-9_ -]*(?:,[A-Za-z][A-Za-z0-9_ -]*)*; '
    r'font-size:([0-9]{1,2})pt; color:rgb\(([0-9]{1,3}),([0-9]{1,3}),([0-9]{1,3})\)')
_QUOTE = re.compile(
    r'^[ \t]*(?:_{20,}|-----Original Message-----)[ \t]*\n(?=[ \t\n]*From:)|'
    r'^[ \t]*From:[^\n]*\n[ \t]*(?:Sent|Date):[^\n]*\n[ \t]*To:', re.M)
_SCHEME_TARGET = re.compile(r'<[A-Za-z][A-Za-z0-9+.-]*:[^<>]*>')
# Capture the href after a label, or a detached path or filename.
_RELATIVE_TARGET = re.compile(r'[^\s<>]<([^<>]+)>|<([^<>/]+/[^<>]*|[^<>.]+\.[^<>]+)>')
_QUOTED_HREF = re.compile(r'(?ai:https?|mailto):[^\s<>]+')
_RELATIVE_HREF = re.compile(r'(?:[A-Za-z0-9]|\.\.?/)(?:[A-Za-z0-9._~/-]|%[0-9A-Fa-f]{2})*')
_WEB_URL = re.compile(r'(?ai:https?)://[^\s<>]+')


def validate_style(style):
    """Allow only the three presentation properties, with bounded CSS values."""
    match = _STYLE.fullmatch(style) if isinstance(style, str) and len(style) <= 512 else None
    require(match is not None and 6 <= int(match[1]) <= 36
            and all(int(match[i]) <= 255 for i in (2, 3, 4)), 'Invalid mail.html_style')
    return style


def render_body(text, style=DEFAULT_HTML_STYLE):
    """Eight-column tabs; preserve indentation, space/blank runs; drop line-end spaces."""
    style = validate_style(style)
    lines = [line.expandtabs(8).rstrip(' ') for line in text.replace('\r\n', '\n').split('\n')]
    while lines and not lines[-1]:
        lines.pop()
    div = '<div style="' + style + '">'
    result, paragraph = [], []
    def flush():
        if paragraph:
            result.append(div + '<br>'.join(paragraph) + '</div>')
            paragraph.clear()
    for line in lines:
        if line:
            line = escape(line)
            line = re.sub(r'^ +| {2,}', lambda m: '&nbsp;' * len(m[0]), line)
            paragraph.append(line)
        else:
            flush()
            result.append(div + '<br></div>')
    flush()
    return ''.join(result) or div + '<br></div>'


def normalize_html_text(text):
    """HTML comparison only: NBSP/tab/space runs, line ends and blank runs fold.

    Blank-line runs become one blank line; single newlines remain distinct.
    Exchange may add spaces at paragraph edges, so leading indentation is ignored
    along with trailing spaces. Packet bytes, hashes and legacy plain-text
    equality never pass through this function.
    """
    text = text.replace('\r\n', '\n').replace('\u00a0', ' ')
    text = '\n'.join(re.sub(r'[ \t]+', ' ', line).strip(' ') for line in text.split('\n'))
    return re.sub(r'\n{2,}', '\n\n', text).strip('\n')


def _quoted_lines(lines):
    return [line for line in lines if line.strip('_')]


def _requires_html(text, visible=''):
    # Keep the plain source for visible prose such as vector<int> and for
    # relative hrefs the HTML renderer cannot attach. Always check schemes.
    return (_SCHEME_TARGET.search(text) is not None
            or any(_RELATIVE_HREF.fullmatch(match[1] or match[2]) and match[0] not in visible
                   for match in _RELATIVE_TARGET.finditer(text)))


def _quote_matches(actual, suffixes):
    # Require agreement on the whole header. HTML flattens embedded newlines
    # in field values, so a stray "Subject:" in a name cannot end it early.
    observed = iter(actual.split('\n'))
    sources = [iter(suffix.split('\n')) for suffix in suffixes]
    if next(observed) != QUOTE_SEPARATOR or any(next(s) != QUOTE_SEPARATOR for s in sources):
        return False
    for line in observed:
        if any(next(s, None) != line for s in sources):
            return False
        if line.startswith('Subject:'):
            body = _quoted_lines(observed)
            # A plain source may itself contain rewritten targets. Only the
            # rendered HTML can vouch for their values and label positions.
            visible = suffixes[1] if len(suffixes) > 1 else ''
            if any(_requires_html(line, visible) for line in body):
                sources = sources[1:]
            return any(body == _quoted_lines(s) for s in sources)
    return False


def letter_matches(actual, expected, *, html_letter=False, quote_suffixes=()):
    normalize = normalize_html_text if html_letter else lambda t: t.replace('\r\n', '\n').rstrip('\n')
    actual, expected = normalize(actual), normalize(expected)
    if not quote_suffixes:
        return actual == expected
    if not actual.startswith(expected + '\n'):
        return False
    quote = actual[len(expected):].lstrip('\n')
    if not quote:
        return False
    suffixes = list(map(normalize, quote_suffixes))
    if not html_letter:
        return quote in suffixes
    # Recomputed quotes always have a separate HTML alternative and must
    # agree on the entire header, even on an exact plain-text match.
    return (suffixes == [quote] and not _requires_html(quote)) or _quote_matches(quote, suffixes)


def is_html_letter(message):
    return (str(message.get('body', {}).get('contentType', '')).lower() == 'html'
            or any(h.get('name', '').lower() == HTML_FORMAT_HEADER
                   and h.get('value') in (HTML_LETTER, HTML_QUOTED)
                   for h in message.get('internetMessageHeaders', [])))


def validate_quote_limit(value):
    require(type(value) is int and 0 <= value <= DEFAULT_MAX_QUOTED_HTML_BYTES,
            'Invalid mail.max_quoted_html_bytes')
    return value


def mail_settings(config):
    mail = config.get('mail', {})
    require(isinstance(mail, dict) and set(mail) <= {
        'html_style', 'display_timezone', 'max_quoted_html_bytes'}, 'Invalid mail configuration')
    return {'html_style': validate_style(mail.get('html_style', DEFAULT_HTML_STYLE)),
            'display_timezone': validate_display_timezone(mail.get('display_timezone', DEFAULT_DISPLAY_TIMEZONE)),
            'max_quoted_html_bytes': validate_quote_limit(mail.get('max_quoted_html_bytes', DEFAULT_MAX_QUOTED_HTML_BYTES))}


def can_quote(source, recipients):
    participants = {v.get('emailAddress', {}).get('address', '').casefold()
                    for v in [source.get('from', {}), *source.get('toRecipients', []),
                              *source.get('ccRecipients', [])]}
    return all(a.casefold() in participants for a in recipients)


def reviewed_text(text):
    """Graph's text before an Outlook quote; preserve legacy newline normalization."""
    text = text.replace('\r\n', '\n')
    match = _QUOTE.search(text)
    return (text[:match.start()] if match else text).rstrip('\n')


def normalized_reviewed_text(text):
    """The existing owner-Sent comparison's whitespace normalization."""
    return ' '.join(reviewed_text(text).split())


def reviewed_html(content):
    """Drop the Outlook quote header and everything after it for HTML guards."""
    match = re.search(r'''<div\b[^>]*\bid\s*=\s*["'](?:appendonsend|divRplyFwdMsg)["']''', content, re.I)
    return content[:match.start()] if match else content


# HTML token boundaries use ASCII whitespace, including form feed, not \s.
_HTML_SPACE = ' \t\r\n\f'
_RAW_TEXT = {'script', 'style', 'textarea', 'title', 'xmp', 'iframe', 'noembed',
             'noframes', 'noscript', 'plaintext'}


def _comment_end(content, start):
    """HTML5 comment start/end states, including abrupt and nested endings."""
    i = start + 4  # after <!--
    if content.startswith('>', i):
        return i + 1
    if content.startswith('->', i):
        return i + 2
    while i < len(content):
        if content.startswith('-->', i):
            return i + 3
        if content.startswith('--!>', i):
            return i + 4
        i += 1
    return i  # An unterminated comment consumes the rest of the input.


def _tag(content, start):
    """Return a complete tag and attribute spans, or None for an unsafe opener.

    Follow HTML's quoted/unquoted value boundaries and slash recovery (including
    <p/onload=x>). Reject malformed names/values rather than emitting parse-error
    tokens. A caller escapes only their '<' and continues scanning for markup.
    """
    i = start + 1
    closing = content.startswith('/', i)
    i += closing
    name_start = i
    if i == len(content) or not ('a' <= content[i].lower() <= 'z' and content[i].isascii()):
        return None
    while i < len(content) and content[i] not in _HTML_SPACE + '/>':
        if not (content[i].isascii() and (content[i].isalnum() or content[i] in '-:_.')):
            return None
        i += 1
    tag = content[name_start:i].lower()
    attrs = []
    while i < len(content):
        attr_start = i
        while i < len(content) and content[i] in _HTML_SPACE + '/':
            if content.startswith('/>', i):
                return i + 2, tag, closing, attrs
            i += 1
        if i == len(content):
            return None
        if content[i] == '>':
            return i + 1, tag, closing, attrs
        name_start = i
        while i < len(content) and content[i] not in _HTML_SPACE + '=/>':
            if content[i] in '\"\'<`\0':
                return None
            i += 1
        if i == name_start:
            return None
        name = content[name_start:i].lower()
        name_end = i
        while i < len(content) and content[i] in _HTML_SPACE:
            i += 1
        value = ''
        if i < len(content) and content[i] == '=':
            i += 1
            while i < len(content) and content[i] in _HTML_SPACE:
                i += 1
            if i == len(content):
                return None
            value_start = i
            if content[i] in '\"\'':
                end = content.find(content[i], i + 1)
                if end == -1 or '\0' in content[i:end]:
                    return None
                i = end + 1
                # A missing separator is malformed. Removing an event attribute
                # from <s onload="x"cript> must never manufacture <script>.
                if i < len(content) and content[i] not in _HTML_SPACE + '/>':
                    return None
            else:
                while i < len(content) and content[i] not in _HTML_SPACE + '>':
                    if content[i] in '\"\'<`=\0':
                        return None
                    i += 1
                if i == value_start:
                    return None
            value = content[value_start:i]
        else:
            i = name_end
        attrs.append((attr_start, i, name, value))
    return None


def _strip_url_controls(value):
    return ''.join(c for c in value if ord(c) > 32)


def _url(value):
    return _strip_url_controls(unescape(value.strip('\"\''))).lower()


def html_fragment(content):
    """Drop comments and active/global markup; retain safe raw fragment tokens."""
    result, i, head, hidden = [], 0, False, None
    while i < len(content):
        start = content.find('<', i)
        if start == -1:
            if not head and not hidden:
                result.append(content[i:])
            break
        if not head and not hidden:
            result.append(content[i:start])
        i = start
        if hidden:
            # Raw text ignores comments and nested tags. Only its own complete
            # end tag can resume output; plaintext never resumes, even at </plaintext>.
            token = _tag(content, i) if content.startswith('</', i) else None
            if token and token[2] and token[1] == hidden:
                i, hidden = token[0], None
            else:
                i += 1
            continue
        if content.startswith('<!--', i):
            i = _comment_end(content, i)
            continue
        if content.startswith(('<!', '<?'), i) or (content.startswith('</', i)
                and (i + 2 == len(content) or not content[i + 2].isascii()
                     or not content[i + 2].isalpha())):
            # Bogus comments terminate at the first '>', regardless of quotes.
            end = content.find('>', i + 2)
            i = len(content) if end == -1 else end + 1
            continue
        token = _tag(content, i)
        if token is None:
            if not head:
                result.append('&lt;')
            i += 1
            continue
        end, tag, closing, attrs = token
        i = end
        if head and (closing or tag in {
                'html', 'head', 'title', 'base', 'basefont', 'bgsound', 'link', 'meta',
                'noscript', 'noframes', 'style', 'script', 'template'}):
            if closing and tag == 'head':
                head = False
            elif not closing and tag in _RAW_TEXT:
                hidden = tag
            continue
        head = False  # A body or other content element terminates an unclosed head.
        if tag == 'head' and not closing:
            head = True
        elif tag in _RAW_TEXT:
            if not closing:
                if tag == 'plaintext':
                    break
                hidden = tag
        elif tag in {'html', 'head', 'body', 'link', 'meta', 'base'}:
            pass
        else:
            if tag == 'img' and not closing and any(
                    name == 'src' and _url(value).startswith('cid:') for _, _, name, value in attrs):
                continue
            previous = start
            for attr_start, attr_end, name, value in attrs:
                if name.startswith('on') or _url(value).startswith('javascript:'):
                    result.append(content[previous:attr_start])
                    previous = attr_end
            result.append(content[previous:end])
    return ''.join(result)


def validate_display_timezone(zone):
    require(isinstance(zone, str) and zone in DISPLAY_OFFSETS, 'Invalid mail.display_timezone')
    return zone


def format_sent(value, display_timezone=DEFAULT_DISPLAY_TIMEZONE):
    """Outlook English display time, independent of host locale and time zone."""
    offset = DISPLAY_OFFSETS[validate_display_timezone(display_timezone)]
    if value == '':
        return ''
    require(isinstance(value, str) and _TIMESTAMP.fullmatch(value) is not None,
            'Invalid reply source timestamp')
    try:
        stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
        stamp = stamp.astimezone(timezone(timedelta(minutes=offset)))
    except (ValueError, OverflowError):
        require(False, 'Invalid reply source timestamp')
    return (f'{_WEEKDAYS[stamp.weekday()]}, {_MONTHS[stamp.month - 1]} {stamp.day}, '
            f'{stamp.year:04d} {stamp.hour % 12 or 12}:{stamp.minute:02d} '
            + ('AM' if stamp.hour < 12 else 'PM'))


def quote_fields(source, display_timezone=DEFAULT_DISPLAY_TIMEZONE):
    def recipient(value):
        fields = value.get('emailAddress', {})
        address = fields.get('address') or ''
        name = fields.get('name') or ''
        return f'{name} <{address}>' if name and name != address else address
    fields = [('From', recipient(source.get('from', {}))),
              ('Sent', format_sent(source.get('sentDateTime') or source.get('receivedDateTime') or '',
                                   display_timezone)),
              ('To', '; '.join(recipient(value) for value in source.get('toRecipients', [])))]
    if source.get('ccRecipients'):
        fields.append(('Cc', '; '.join(recipient(value) for value in source['ccRecipients'])))
    return fields + [('Subject', source.get('subject') or '')]


def reply_bodies(body, source, source_text, style=DEFAULT_HTML_STYLE,
                 display_timezone=DEFAULT_DISPLAY_TIMEZONE,
                 max_quoted_html_bytes=DEFAULT_MAX_QUOTED_HTML_BYTES):
    validate_quote_limit(max_quoted_html_bytes)
    require(str(source.get('body', {}).get('contentType', '')).lower() == 'html',
            'Graph did not return HTML reply source')
    fields = quote_fields(source, display_timezone)
    plain = body + '\n\n' + QUOTE_SEPARATOR + '\n' + ''.join(
        name + ': ' + value + '\n' for name, value in fields) + '\n' + source_text
    content = source['body'].get('content', '')
    fragment = (html_fragment(content) if len(content.encode('utf-8')) <= max_quoted_html_bytes
                else render_body(source_text, style))
    if len(fragment.encode('utf-8')) > max_quoted_html_bytes:
        fragment = render_body(source_text, style)
    html = (render_body(body, style) + '<div id="appendonsend"></div>'
            + '<hr tabindex="-1" style="display:inline-block; width:98%">'
            + '<div id="divRplyFwdMsg" dir="ltr">'
            + '<font face="Calibri, sans-serif" color="#000000" style="font-size:11pt">'
            + '<br>'.join('<b>' + name + ':</b> ' + escape(value) for name, value in fields)
            + '</font> <div>&nbsp;</div></div><div>'
            + fragment + '</div>')
    return plain, html


def _anchor_href(token):
    """Decode the filtered href once, preserving case in paths and queries."""
    parsed = _tag(token, 0)
    if not parsed or parsed[:3] != (len(token), 'a', False):
        return None
    hrefs = [value for _, _, name, value in parsed[3] if name == 'href']
    if len(hrefs) != 1:
        return None
    raw = hrefs[0]
    href = unescape(raw[1:-1] if raw.startswith(('"', "'")) else raw)
    # Project paths verbatim. Only the existing schemes tolerate embedded spaces.
    if _RELATIVE_HREF.fullmatch(href):
        return href
    href = _strip_url_controls(href)
    return href if _QUOTED_HREF.fullmatch(href) else None


def _element_attributes(token):
    """Decode attributes using the fragment tokenizer's ASCII boundaries."""
    parsed = _tag(token, 0)
    if not parsed or parsed[0] != len(token) or parsed[2]:
        return None
    return [(name, unescape(raw[1:-1] if raw.startswith(('"', "'")) else raw))
            for _, _, name, raw in parsed[3]]


def _ordered_start(attrs):
    """Only the observed decimal, forward list shape can supply markers."""
    if attrs is None or any(name == 'reversed' or name == 'type' and value != '1'
                            for name, value in attrs):
        return None
    starts = [value for name, value in attrs if name == 'start']
    start = (starts[0] or '').strip(_HTML_SPACE) if starts else '1'
    if len(starts) > 1 or not re.fullmatch(r'\+?[0-9]+', start):
        return None
    start = start.lstrip('+').lstrip('0') or '0'
    # Cap normalized starts at nine digits to bound per-item marker expansion.
    return int(start) if len(start) <= 9 else None


def quote_suffixes(source, source_text, style=DEFAULT_HTML_STYLE,
                   display_timezone=DEFAULT_DISPLAY_TIMEZONE,
                   max_quoted_html_bytes=DEFAULT_MAX_QUOTED_HTML_BYTES):
    """Plain first, then complete visible, linked and list projections of the bounded HTML."""
    from .firstcontact_history import _HTMLBody, _body_text
    plain, html = reply_bodies('', source, source_text, style, display_timezone, max_quoted_html_bytes)
    attached, prefixed, markers = [], [], []
    # Mark <ul> and supported decimal <ol> items at their first visible text.
    # Keep each list's state so a later <li value/type> invalidates all its numbers.
    # HTMLParser treats <li/> as an empty pair, so no marker survives it.
    lists = []

    class QuoteBody(_HTMLBody):
        anchor = None
        empty_anchor = None
        has_prefix = False
        pending_marker = None

        def handle_data(self, data):
            # A character reference can decode to empty text without advancing the visible position.
            if not data:
                return
            # Wait for the first visible text: an item can start with a <p>
            # whose opening line breaks must precede the marker.
            if self.pending_marker and not self.hidden and data.strip():
                owner, marker = self.pending_marker
                markers.append((len(self.parts), 1, marker, owner))
                self.pending_marker = None
            # Preserve Outlook's standalone &nbsp; spacer only for byte-identical
            # projection output. Blank lines are ignored by HTML quote matching.
            if not self.hidden and data == '\xa0' and self.parts and self.parts[-1].endswith('\n'):
                prefixed.append((len(self.parts), 0, '\n'))
            super().handle_data(data)

        def handle_startendtag(self, tag, attrs):
            # HTMLParser otherwise turns a self-closing tag into an empty pair.
            if tag == 'a':
                self.anchor = self.empty_anchor = None
            else:
                super().handle_startendtag(tag, attrs)

        def handle_starttag(self, tag, attrs):
            super().handle_starttag(tag, attrs)
            if self.hidden:
                return
            if tag in ('ul', 'ol'):
                lists.append({'tag': tag, 'next': _ordered_start(
                    _element_attributes(self.get_starttag_text())) if tag == 'ol' else None})
                self.pending_marker = None
            elif tag == 'li':
                self.pending_marker = None
                if lists:
                    owner = lists[-1]
                    if owner['tag'] == 'ul':
                        self.pending_marker = owner, '* '
                    else:
                        attributes = _element_attributes(self.get_starttag_text())
                        if attributes is None or any(name in ('value', 'type') for name, _ in attributes):
                            owner['next'] = None
                        if owner['next'] is not None:
                            self.pending_marker = owner, f"{owner['next']}. "
                            owner['next'] += 1
            elif tag == 'a':
                href = _anchor_href(self.get_starttag_text())
                self.anchor = (len(self.parts), href, self.empty_anchor) if href else None
                self.empty_anchor = None

        def _can_prefix(self, start):
            # Otherwise Index:<target> URL could also mean a link on "Index:".
            while start and not self.parts[start - 1]:
                start -= 1
            return not start or self.parts[start - 1][-1].isspace()

        def handle_endtag(self, tag):
            if not self.hidden and tag in ('ul', 'ol', 'li'):
                self.pending_marker = None
                if lists and tag == lists[-1]['tag']:
                    lists.pop()
            if tag == 'a' and self.anchor and not self.hidden:
                start, href, previous = self.anchor
                self.anchor = None
                label = ''.join(self.parts[start:])
                # Exchange can split a link into an empty target anchor and
                # a self-linked URL at the very same visible position.
                if not label:
                    self.empty_anchor = (start, href)
                elif label == href:
                    if (previous and previous[0] == start and self._can_prefix(start)
                            and _WEB_URL.fullmatch(previous[1]) and _WEB_URL.fullmatch(label)):
                        self.has_prefix = True
                        prefixed.append((start, 2, f'<{previous[1]}> '))
                elif re.search(r'[^\s<>]\Z', label):
                    target = (len(self.parts), 2, f'<{href}>')
                    attached.append(target)
                    prefixed.append(target)
            super().handle_endtag(tag)

    parser = QuoteBody(strip_quotes=False, rule=QUOTE_SEPARATOR)
    parser.feed(html)
    parser.close()

    # At a shared position, put the spacer before the marker, then the split-link prefix.
    def project(insertions):
        parts = ['', *parser.parts]
        for offset, _, target in sorted(insertions, key=lambda item: item[:2]):
            parts[offset] += target
        return _body_text(''.join(parts), False)

    suffixes = [plain, _body_text(''.join(parser.parts), False)]
    if attached:
        suffixes.append(project(attached))
    if parser.has_prefix:
        suffixes.append(project(prefixed))
    # Without links or scheme-like visible targets, Exchange's list formatting
    # normally relies on the plain-text candidate. Keep each HTML projection
    # complete, including every attached target even when markers are present.
    bullets = [(offset, category, text) for offset, category, text, owner in markers if owner['tag'] == 'ul']
    supported = [(offset, category, text) for offset, category, text, owner in markers
                 if owner['tag'] == 'ul' or owner['next'] is not None]
    # Unordered-only candidates first, then the complete candidates with ordered markers.
    variants = [bullets] if bullets else []
    if supported and supported != bullets:
        variants.append(supported)
    for variant in variants:
        suffixes.append(project(attached + variant))
        if parser.has_prefix:
            suffixes.append(project(prefixed + variant))
    return tuple(suffixes)


def draft_bodies(body, source, source_text, *, quote_source: bool,
                 style=DEFAULT_HTML_STYLE, display_timezone=DEFAULT_DISPLAY_TIMEZONE,
                 max_quoted_html_bytes=DEFAULT_MAX_QUOTED_HTML_BYTES, recipients=None):
    """Owner composers contain only the letter; engine sends include the source."""
    validate_display_timezone(display_timezone)
    validate_quote_limit(max_quoted_html_bytes)
    quote_source = quote_source and (recipients is None or can_quote(source, recipients))
    return (reply_bodies(body, source, source_text, style, display_timezone, max_quoted_html_bytes) if quote_source
            else (body, render_body(body, style)))
