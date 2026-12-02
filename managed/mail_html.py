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
_C0 = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f]')


def clean_body(text):
    """Remove C0 controls except HT, LF and CR without changing reviewed bytes."""
    return _C0.sub('', text)


def validate_style(style):
    """Allow only the three presentation properties, with bounded CSS values."""
    match = _STYLE.fullmatch(style) if isinstance(style, str) and len(style) <= 512 else None
    require(match is not None and 6 <= int(match[1]) <= 36
            and all(int(match[i]) <= 255 for i in (2, 3, 4)), 'Invalid mail.html_style')
    return style


def _body_lines(text):
    """The renderer's text transformations, shared with HTML-letter comparison."""
    lines = [line.expandtabs(8).rstrip(' ') for line in clean_body(text).replace('\r\n', '\n').split('\n')]
    while lines and not lines[-1]:
        lines.pop()
    return lines


def render_body(text, style=DEFAULT_HTML_STYLE):
    """Eight-column tabs; preserve indentation, space/blank runs; drop line-end spaces."""
    style = validate_style(style)
    lines = _body_lines(text)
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
    """Exchange folds NBSP to space; retain indentation, space and blank runs."""
    text = clean_body(text).replace('\u00a0', ' ').replace('\r\n', '\n').replace('\r', '\n')
    return '\n'.join(line.rstrip() for line in text.split('\n')).rstrip()


_QUOTE_HEADER = re.compile(
    r'^(?:[ \t]*_{20,}\n+)?(?P<fields>From:[^\n]*\nSent:[^\n]*\nTo:[^\n]*\n'
    r'(?:Cc:[^\n]*\n)?Subject:[^\n]*)')


def letter_matches(actual, expected, *, html_letter=False, quote_suffixes=()):
    normalize = normalize_html_text if html_letter else lambda t: clean_body(t).replace('\r\n', '\n').rstrip('\n')
    if html_letter:
        expected = '\n'.join(_body_lines(expected))
    actual, expected = normalize(actual), normalize(expected)
    if not html_letter or not quote_suffixes:
        return actual == expected or any(
            suffix and actual.endswith('\n' + suffix) and normalize(actual[:-len(suffix)]) == expected
            for suffix in map(normalize, quote_suffixes))
    # Only supplied source/bound suffixes authorize a quote. Compare the whole
    # reviewed prefix exactly, even when it contains example email headers.
    if not actual.startswith(expected):
        return False
    quoted = actual[len(expected):]
    if expected and not quoted.startswith('\n'):
        return False
    observed = _QUOTE_HEADER.match(quoted.lstrip('\n'))
    if observed is None:
        return False
    for suffix in map(normalize, quote_suffixes):
        header = _QUOTE_HEADER.match(suffix.lstrip('\n'))
        # Exchange may omit the HR or project it as underscores with surrounding
        # blank lines. Every generated field must still match the send binding
        # (or source). Third-party history after Subject is outside this guard.
        if header is not None and observed['fields'] == header['fields']:
            return True
    return False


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
             'noframes', 'noscript', 'plaintext', 'object', 'applet', 'frameset'}
_VOID = {'area', 'base', 'br', 'col', 'embed', 'hr', 'img', 'input', 'link',
         'meta', 'param', 'source', 'track', 'wbr', 'frame', 'basefont', 'bgsound', 'keygen'}
_UNWRAP = {'form', 'button', 'select', 'input', 'option', 'optgroup', 'label'}
_CSS_IMPORTANT = re.compile(r'![ \t\r\n\f]*important[ \t\r\n\f]*$')
_CSS_ZERO = re.compile(r'[+-]?(?:0+(?:\.0*)?|\.0+)(?:px|pt|pc|em|rem|ex|ch|in|cm|mm|q|vh|vw|vmin|vmax|%)?')
_CSS_ZERO_OPACITY = re.compile(r'[+-]?(?:0+(?:\.0*)?|\.0+)%?')
_CSS_ESCAPE = re.compile(r'\\(?:([0-9a-fA-F]{1,6})(?:\r\n|[ \t\r\n\f])?|(\r\n|[\r\n\f])|(.))', re.S)
_CSS_FONT_ABSOLUTE = re.compile(r'\+?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:px|pt|pc|rem|in|cm|mm|q|vh|vw|vmin|vmax)')
_P_BLOCK = {'address', 'article', 'aside', 'blockquote', 'center', 'details', 'dialog',
            'dir', 'div', 'dl', 'dt', 'dd', 'fieldset', 'figcaption', 'figure', 'footer',
            'form', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'header', 'hgroup', 'hr', 'li',
            'main', 'menu', 'nav', 'ol', 'p', 'pre', 'search', 'section', 'summary', 'table', 'ul'}


def _css_unescape(value):
    def replace(match):
        if match[1]:
            code = int(match[1], 16)
            return chr(code) if 0 < code <= 0x10ffff and not 0xd800 <= code <= 0xdfff else '\ufffd'
        return '' if match[2] else match[3]
    return _CSS_ESCAPE.sub(replace, value)


def _css_declarations(value):
    """Split before decoding escapes: quoted/function/escaped semicolons are data."""
    declaration, quote, depth, i = [], None, 0, 0
    while i < len(value):
        c = value[i]
        if c == '\\' and i + 1 < len(value):
            declaration.extend(value[i:i + 2])
            i += 2
            continue
        if quote:
            if c == quote:
                quote = None
        elif c in '\"\'':
            quote = c
        elif value.startswith('/*', i):
            end = value.find('*/', i + 2)
            i = len(value) if end == -1 else end + 2
            declaration.append(' ')
            continue
        elif c == '(':
            depth += 1
        elif c == ')' and depth:
            depth -= 1
        elif c == ';' and not depth:
            yield ''.join(declaration)
            declaration.clear()
            i += 1
            continue
        declaration.append(c)
        i += 1
    yield ''.join(declaration)


def _style_visibility(value):
    """Return subtree hiding and inheritable visibility/font-size overrides."""
    if len(value) >= 2 and value[0] in '\"\'' and value[-1] == value[0]:
        value = value[1:-1]
    properties = {}
    for declaration in _css_declarations(unescape(value)):
        name, colon, value = declaration.partition(':')
        if not colon:
            continue
        name, value = (_css_unescape(part).lower().strip(_HTML_SPACE) for part in (name, value))
        important = _CSS_IMPORTANT.search(value)
        if important:
            value = value[:important.start()].rstrip(_HTML_SPACE)
        # Keep CSS's last declaration at the winning importance level.
        if name not in properties or important or not properties[name][1]:
            properties[name] = value, bool(important)
    css = {name: value for name, (value, _) in properties.items()}
    zero = lambda name: _CSS_ZERO.fullmatch(css.get(name, '')) is not None
    hard = (css.get('display') == 'none'
            or css.get('mso-hide') == 'all'
            or (zero('height') or zero('max-height')) and css.get('overflow') in {'hidden', 'hidden hidden'}
            or _CSS_ZERO_OPACITY.fullmatch(css.get('opacity', '')) is not None)
    visibility = {'hidden': True, 'collapse': True, 'visible': False, 'initial': False}.get(css.get('visibility'))
    font = None
    if zero('font-size'):
        font = True
    elif (_CSS_FONT_ABSOLUTE.fullmatch(css.get('font-size', '')) or css.get('font-size') in {
            'xx-small', 'x-small', 'small', 'medium', 'large', 'x-large', 'xx-large', 'xxx-large', 'initial'}):
        font = False
    return hard, visibility, font


def _element_visibility(attrs, parent):
    hard, visibility, font = parent
    # aria-hidden alone affects accessibility, not visual visibility.
    for _, _, name, value in attrs:
        if name == 'hidden':
            hard = True
        elif name == 'style':
            own_hard, own_visibility, own_font = _style_visibility(value)
            hard |= own_hard
            if own_visibility is not None:
                visibility = own_visibility
            if own_font is not None:
                font = own_font
    return hard, visibility, font


def _implied_ends(stack, tag, closing):
    """Pop optional-end-tag scopes, including their unclosed hidden descendants."""
    def pop(names, boundaries):
        for index in range(len(stack) - 1, -1, -1):
            name = stack[index][0]
            if name in names:
                del stack[index:]
                break
            if name in boundaries:
                break
    if not closing and tag in _P_BLOCK:
        pop({'p'}, {'html', 'table', 'td', 'th', 'button'})
    if not closing and tag == 'li' or closing and tag in {'ul', 'ol', 'menu'}:
        pop({'li'}, {'ul', 'ol', 'menu'})
    if (not closing and tag in {'td', 'th', 'tr', 'tbody', 'thead', 'tfoot'}
            or closing and tag in {'tr', 'table', 'tbody', 'thead', 'tfoot'}):
        pop({'td', 'th'}, {'tr', 'table'})
    if (not closing and tag in {'tr', 'tbody', 'thead', 'tfoot'}
            or closing and tag in {'table', 'tbody', 'thead', 'tfoot'}):
        pop({'tr'}, {'table'})
    if not closing and tag in {'tbody', 'thead', 'tfoot'}:
        pop({'tbody', 'thead', 'tfoot'}, {'table'})
    if (not closing and tag in {'option', 'optgroup'}
            or closing and tag in {'optgroup', 'select'}):
        pop({'option'}, {'optgroup', 'select'})
    if not closing and tag == 'optgroup':
        pop({'optgroup'}, {'select'})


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


def _url(value):
    return ''.join(c for c in unescape(value.strip('\"\'')) if ord(c) > 32).lower()


def html_fragment(content):
    """Drop comments and active/global markup; retain safe raw fragment tokens."""
    result, i, head, hidden = [], 0, False, None
    stack = []  # (tag, (subtree hidden, visibility hidden, zero font size))
    def current():
        return stack[-1][1] if stack else (False, False, False)
    select_start, option, option_text = None, False, []
    def append(text):
        result.append(text)
        if select_start is not None and option:
            option_text.append(text)
    while i < len(content):
        start = content.find('<', i)
        if start == -1:
            if not head and not hidden and not any(current()):
                append(content[i:])
            break
        if not head and not hidden and not any(current()):
            append(content[i:start])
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
            if not head and not any(current()):
                append('&lt;')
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
        if select_start is not None and tag in {'option', 'optgroup'}:
            option = False
        _implied_ends(stack, tag, closing)
        state = current()
        if closing:
            for index in range(len(stack) - 1, -1, -1):
                if stack[index][0] == tag:
                    state = stack[index][1]
                    del stack[index:]
                    break
        elif tag not in _RAW_TEXT and tag != 'head':
            state = _element_visibility(attrs, state)
            if tag not in _VOID:
                stack.append((tag, state))
        if tag == 'head' and not closing:
            head = not any(state)
        elif tag in _RAW_TEXT:
            if not closing:
                if tag == 'plaintext':
                    break
                hidden = tag
        elif any(state) and not (tag == 'img' and not closing and not any(state[:2])):
            # Font size hides text, not replaced content such as an image.
            # Closing a visible select must still finalize its option projection.
            if tag == 'select' and closing and select_start is not None:
                result[select_start:] = option_text
                select_start, option, option_text = None, False, []
        elif tag == 'select':
            if closing and select_start is not None:
                result[select_start:] = option_text
                select_start, option, option_text = None, False, []
            elif not closing and select_start is None:
                select_start, option, option_text = len(result), False, []
        elif tag == 'option':
            option = not closing
        elif tag in _UNWRAP or tag in {'html', 'head', 'body', 'link', 'meta', 'base', 'embed', 'frame'}:
            pass
        else:
            if tag == 'img' and not closing and any(
                    name == 'src' and _url(value).startswith('cid:') for _, _, name, value in attrs):
                continue
            previous = start
            for attr_start, attr_end, name, value in attrs:
                if name == 'style' or name.startswith('on') or _url(value).startswith('javascript:'):
                    result.append(content[previous:attr_start])
                    previous = attr_end
            result.append(content[previous:end])
    # An unclosed select retains its sanitized text, including text outside an
    # option, rather than suppressing the remaining source through EOF.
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
    plain = clean_body(body) + '\n\n' + QUOTE_SEPARATOR + '\n' + ''.join(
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


def _quote_header_projection_v1(fields):
    """Frozen readback format; presentation changes must not alter this version."""
    from .firstcontact_history import _body_text
    return _body_text('<br>'.join('<b>' + name + ':</b> ' + escape(value)
                                  for name, value in fields), True)


def quote_binding(source, source_text, style=DEFAULT_HTML_STYLE,
                  display_timezone=DEFAULT_DISPLAY_TIMEZONE,
                  max_quoted_html_bytes=DEFAULT_MAX_QUOTED_HTML_BYTES):
    """Capture private attempt evidence, never a message header or public output.

    Keep the filtered HTML's visible tail so future sanitizer changes cannot
    change what was sent. Header fields are replayed verbatim, including Sent.
    """
    fields = quote_fields(source, display_timezone)
    _, html = quote_suffixes(source, source_text, style, display_timezone, max_quoted_html_bytes)
    prefix = '\n\n' + _quote_header_projection_v1(fields)
    require(html.startswith(prefix), 'Quoted header projection changed')
    return {'version': 'quote-readback-v1', 'fields': [list(f) for f in fields],
            'html_style': style, 'display_timezone': display_timezone,
            'sanitizer_version': 'quote-sanitizer-v2', 'max_quoted_html_bytes': max_quoted_html_bytes,
            'plain_tail': source_text, 'html_tail': html[len(prefix):]}


def bound_quote_suffixes(binding):
    """Replay the recorded header and tails without current settings/sanitizer."""
    require(isinstance(binding, dict) and binding.get('version') == 'quote-readback-v1',
            'Invalid quote readback binding')
    fields = binding.get('fields')
    require(isinstance(fields, list) and all(isinstance(f, list) and len(f) == 2
            and all(isinstance(v, str) for v in f) for f in fields)
            and [f[0] for f in fields] in (['From', 'Sent', 'To', 'Subject'],
                                         ['From', 'Sent', 'To', 'Cc', 'Subject'])
            and all(isinstance(binding.get(k), str) for k in ('plain_tail', 'html_tail')),
            'Invalid quote readback binding')
    plain = '\n\n' + QUOTE_SEPARATOR + '\n' + ''.join(
        name + ': ' + value + '\n' for name, value in fields) + '\n' + binding['plain_tail']
    return plain, '\n\n' + _quote_header_projection_v1(fields) + binding['html_tail']


def draft_bodies(body, source, source_text, *, quote_source: bool,
                 style=DEFAULT_HTML_STYLE, display_timezone=DEFAULT_DISPLAY_TIMEZONE,
                 max_quoted_html_bytes=DEFAULT_MAX_QUOTED_HTML_BYTES, recipients=None):
    """Owner composers contain only the letter; engine sends include the source."""
    validate_display_timezone(display_timezone)
    validate_quote_limit(max_quoted_html_bytes)
    quote_source = quote_source and (recipients is None or can_quote(source, recipients))
    return (reply_bodies(body, source, source_text, style, display_timezone, max_quoted_html_bytes) if quote_source
            else (clean_body(body), render_body(body, style)))
