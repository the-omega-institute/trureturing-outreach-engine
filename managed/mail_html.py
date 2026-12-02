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

    Blank-line runs become one newline. Paragraph edges may acquire whitespace in Exchange's text projection. Packet
    bytes, hashes and legacy plain-text equality never pass through this function.
    """
    text = text.replace('\r\n', '\n').replace('\u00a0', ' ')
    text = '\n'.join(re.sub(r'[ \t]+', ' ', line).strip(' ') for line in text.split('\n'))
    return re.sub(r'\n{2,}', '\n', text).strip('\n')


def letter_matches(actual, expected, *, html_letter=False, quote_suffixes=()):
    normalize = normalize_html_text if html_letter else lambda t: t.replace('\r\n', '\n').rstrip('\n')
    actual, expected = normalize(actual), normalize(expected)
    if actual == expected:
        return True
    # Only exact, recomputed source suffixes are eligible. Never recognize a
    # generic From/Sent/To pattern in the reviewed letter or an owner draft.
    return any(suffix and actual.endswith('\n' + suffix)
               and normalize(actual[:-len(suffix)]) == expected
               for suffix in map(normalize, quote_suffixes))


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


# Remove active/source-global markup while retaining safe raw fragment bytes.
_TAGS = re.compile(r"<!--.*?-->|<![^>]*>|<\s*(/?)\s*([a-z][a-z0-9]*)\b(?:[^>\"']|\"[^\"]*\"|'[^']*')*>", re.I | re.S)
_ATTRS = re.compile(r"[\s/]+([^\s=/>]+)(?:\s*=\s*(\"[^\"]*\"|'[^']*'|[^\s>]+))?")


def _url(value):
    return ''.join(c for c in unescape(value.strip('\"\'')) if ord(c) > 32).lower()


def html_fragment(content):
    result, previous, head, hidden = [], 0, False, None
    for match in _TAGS.finditer(content):
        closing, tag = match[1], (match[2] or '').lower()
        if hidden:
            if closing and tag == hidden:
                hidden = None
            previous = match.end()
            continue
        if head and (not tag or closing or tag in {
                'html', 'head', 'title', 'base', 'basefont', 'bgsound', 'link', 'meta',
                'noscript', 'noframes', 'style', 'script', 'template'}):
            if closing and tag == 'head':
                head = False
            elif not closing and tag in {'script', 'style', 'title'}:
                hidden = tag
            previous = match.end()
            continue
        if head:  # A body or other content element terminates an unclosed head.
            head = False
            previous = match.start()
        result.append(content[previous:match.start()])
        previous = match.end()
        if tag == 'head' and not closing:
            head = True
        elif tag in {'script', 'style'}:
            if not closing:
                hidden = tag
        elif tag in {'html', 'head', 'body', 'link', 'meta', 'base'}:
            pass
        else:
            token = match[0]
            if tag and not closing:
                attrs = list(_ATTRS.finditer(token))
                if tag == 'img' and any(a[1].lower() == 'src' and a[2]
                                        and _url(a[2]).startswith('cid:') for a in attrs):
                    continue
                token = _ATTRS.sub(lambda a: '' if a[1].lower().startswith('on')
                                   or (a[2] and _url(a[2]).startswith('javascript:')) else a[0], token)
            result.append(token)
    if not head and not hidden:
        result.append(content[previous:])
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


def quote_suffixes(source, source_text, style=DEFAULT_HTML_STYLE,
                   display_timezone=DEFAULT_DISPLAY_TIMEZONE,
                   max_quoted_html_bytes=DEFAULT_MAX_QUOTED_HTML_BYTES):
    from .firstcontact_history import _body_text
    plain, html = reply_bodies('', source, source_text, style, display_timezone, max_quoted_html_bytes)
    return plain, _body_text(html, True)


def draft_bodies(body, source, source_text, *, quote_source: bool,
                 style=DEFAULT_HTML_STYLE, display_timezone=DEFAULT_DISPLAY_TIMEZONE,
                 max_quoted_html_bytes=DEFAULT_MAX_QUOTED_HTML_BYTES, recipients=None):
    """Owner composers contain only the letter; engine sends include the source."""
    validate_display_timezone(display_timezone)
    validate_quote_limit(max_quoted_html_bytes)
    quote_source = quote_source and (recipients is None or can_quote(source, recipients))
    return (reply_bodies(body, source, source_text, style, display_timezone, max_quoted_html_bytes) if quote_source
            else (body, render_body(body, style)))
