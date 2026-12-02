"""Pure presentation of reviewed plain text; packet bytes/hashes stay unchanged."""
import re
from datetime import datetime, timedelta, timezone
from html import escape
from html.parser import HTMLParser

from .queue import require

DEFAULT_HTML_STYLE = ('font-family:Aptos,Aptos_EmbeddedFont,Aptos_MSFontService,Calibri,Helvetica,sans-serif; '
                      'font-size:12pt; color:rgb(0,0,0)')
QUOTE_SEPARATOR = '________________________________'
DEFAULT_DISPLAY_TIMEZONE = 'Asia/Singapore'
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
    style = validate_style(style)
    text = re.sub(r'\n[ \t\n]*\Z', '', text.replace('\r\n', '\n'))
    paragraphs = re.split(r'\n[ \t]*\n(?:[ \t]*\n)*', text)
    div = '<div style="' + style + '">'
    return (div + '<br></div>').join(
        div + escape(paragraph).replace('\n', '<br>') + '</div>' for paragraph in paragraphs)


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


class _Fragment(HTMLParser):
    """Remove document wrappers by raw offsets, never reserialize the source."""
    def __init__(self, content):
        super().__init__(convert_charrefs=False)
        self.content = content
        self.offsets = [0]
        self.offsets.extend(match.end() for match in re.finditer('\n', content))
        self.removed = []
        self.head = None

    def _tag(self, tag, closing=False):
        start = self.offsets[self.getpos()[0] - 1] + self.getpos()[1]
        end = (self.content.find('>', start) + 1 if closing
               else start + len(self.get_starttag_text()))
        if tag == 'head':
            if closing:
                self.removed.append((self.head if self.head is not None else start, end))
                self.head = None
            elif self.head is None:
                self.head = start
        elif tag in {'html', 'body'} and self.head is None:
            self.removed.append((start, end))

    def handle_starttag(self, tag, attrs):
        self._tag(tag)

    def handle_endtag(self, tag):
        self._tag(tag, True)


def html_fragment(content):
    parser = _Fragment(content)
    parser.feed(content)
    parser.close()
    if parser.head is not None:
        parser.removed.append((parser.head, len(content)))
    result, previous = [], 0
    for start, end in parser.removed:
        result.append(content[previous:start])
        previous = end
    return ''.join(result) + content[previous:]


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
                 display_timezone=DEFAULT_DISPLAY_TIMEZONE):
    require(str(source.get('body', {}).get('contentType', '')).lower() == 'html',
            'Graph did not return HTML reply source')
    fields = quote_fields(source, display_timezone)
    plain = body + '\n\n' + QUOTE_SEPARATOR + '\n' + ''.join(
        name + ': ' + value + '\n' for name, value in fields) + '\n' + source_text
    html = (render_body(body, style) + '<div id="appendonsend"></div>'
            + '<hr tabindex="-1" style="display:inline-block; width:98%">'
            + '<div id="divRplyFwdMsg" dir="ltr">'
            + '<font face="Calibri, sans-serif" color="#000000" style="font-size:11pt">'
            + '<br>'.join('<b>' + name + ':</b> ' + escape(value) for name, value in fields)
            + '</font> <div>&nbsp;</div></div><div>'
            + html_fragment(source['body'].get('content', '')) + '</div>')
    return plain, html


def draft_bodies(body, source, source_text, *, quote_source: bool,
                 style=DEFAULT_HTML_STYLE, display_timezone=DEFAULT_DISPLAY_TIMEZONE):
    """Owner composers contain only the letter; engine sends include the source."""
    validate_display_timezone(display_timezone)
    return (reply_bodies(body, source, source_text, style, display_timezone) if quote_source
            else (body, render_body(body, style)))
