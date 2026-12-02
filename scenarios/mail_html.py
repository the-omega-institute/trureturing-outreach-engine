"""Python-first pure mail presentation scenarios; no mailbox or private inputs."""
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from managed import mail_html
from managed.queue import GateError

FIXTURE = Path(__file__).with_name('mail-html.json')


def execute(case):
    value = case['input']
    try:
        style = value.get('style', mail_html.DEFAULT_HTML_STYLE)
        if case['op'] == 'render':
            return mail_html.render_body(value['text'], style)
        if case['op'] == 'html-normalized':
            return mail_html.normalize_html_text(value['text'])
        if case['op'] == 'letter-match':
            return mail_html.letter_matches(value['text'], value['expected'], html_letter=value.get('html_letter', False),
                                            quote_suffixes=value.get('quote_suffixes', []))
        if case['op'] == 'mail-settings':
            return mail_html.mail_settings(value['config'])
        if case['op'] == 'can-quote':
            return mail_html.can_quote(value['source'], value['recipients'])
        if case['op'] == 'html-text':
            from managed.firstcontact_history import _body_text
            return _body_text(value['text'], True)
        if case['op'] == 'quote-suffixes':
            return list(mail_html.quote_suffixes(value['source'], value['source_text'], style,
                        value.get('display_timezone', mail_html.DEFAULT_DISPLAY_TIMEZONE),
                        value.get('max_quoted_html_bytes', mail_html.DEFAULT_MAX_QUOTED_HTML_BYTES)))
        if case['op'] == 'quote-binding':
            return mail_html.quote_binding(value['source'], value['source_text'], style,
                        value.get('display_timezone', mail_html.DEFAULT_DISPLAY_TIMEZONE),
                        value.get('max_quoted_html_bytes', mail_html.DEFAULT_MAX_QUOTED_HTML_BYTES))
        if case['op'] == 'bound-quote-suffixes':
            return list(mail_html.bound_quote_suffixes(value['binding']))
        if case['op'] == 'reviewed':
            return mail_html.reviewed_text(value['text'])
        if case['op'] == 'normalized':
            return mail_html.normalized_reviewed_text(value['text'])
        if case['op'] == 'reviewed-html':
            return mail_html.reviewed_html(value['text'])
        if case['op'] == 'fragment':
            return mail_html.html_fragment(value['text'])
        if case['op'] == 'style':
            return mail_html.validate_style(style)
        zone = value.get('display_timezone', mail_html.DEFAULT_DISPLAY_TIMEZONE)
        if case['op'] == 'timezone':
            return mail_html.validate_display_timezone(zone)
        if case['op'] == 'sent':
            return mail_html.format_sent(value['text'], zone)
        if case['op'] == 'draft':
            return list(mail_html.draft_bodies(value['body'], value['source'], value['source_text'],
                                              quote_source=value['quote_source'], style=style,
                                              display_timezone=zone, max_quoted_html_bytes=value.get('max_quoted_html_bytes', mail_html.DEFAULT_MAX_QUOTED_HTML_BYTES),
                                              recipients=value.get('recipients')))
        if case['op'] == 'reply':
            return list(mail_html.reply_bodies(value['body'], value['source'], value['source_text'], style, zone, value.get('max_quoted_html_bytes', mail_html.DEFAULT_MAX_QUOTED_HTML_BYTES)))
        raise AssertionError('Unknown presentation scenario')
    except GateError as exc:
        return {'error': 'GateError', 'message': str(exc)}


def check():
    cases = json.loads(FIXTURE.read_text())
    for case in cases:
        assert execute(case) == case['expected'], case['id']
    return len(cases)


def hidden_followup_cases():
    """Explicit Python expectations for hidden HTML scope and CSS token boundaries."""
    cases = [
        ('hidden-cell-unclosed-div', '<td><div style="display:none">pre<td>visible cell</td></tr></table><p>after</p>', '<td><td>visible cell</td></tr></table><p>after</p>'),
        ('hidden-p-next-p', '<p style="display:none">hidden<p>visible para</p><p>after</p>', '<p>visible para</p><p>after</p>'),
        ('hidden-li-next-li', '<ul><li style=display:none>h<li>visible item</ul><p>after</p>', '<ul><li>visible item</ul><p>after</p>'),
        ('hidden-cell-next-th', '<table><tr><td hidden>h<th>Visible</th></tr></table><p>After</p>', '<table><tr><th>Visible</th></tr></table><p>After</p>'),
        ('hidden-th-next-td', '<table><tr><th hidden>h<td>Visible</td></tr></table>', '<table><tr><td>Visible</td></tr></table>'),
        ('hidden-cell-next-tr', '<table><tr><td hidden>h<tr><td>Visible</td></tr></table>', '<table><tr><tr><td>Visible</td></tr></table>'),
        ('hidden-tr-next-tr', '<table><tr hidden><td>h<tr><td>Visible</td></tr></table><p>After</p>', '<table><tr><td>Visible</td></tr></table><p>After</p>'),
        ('hidden-option-next-option', '<select><option style=display:none>h<option>Visible</select><p>After</p>', 'Visible<p>After</p>'),
        ('hidden-option-next-optgroup', '<select><option style=display:none>h<optgroup><option>Visible</select><p>After</p>', 'Visible<p>After</p>'),
        ('hidden-option-select-end', '<select><option style=display:none>h</select><p>After</p>', '<p>After</p>'),
        ('hidden-ancestor-close', '<section>Before<div hidden><span>h</section><p>After</p>', '<section>Before</section><p>After</p>'),
        ('hidden-ancestor-close-same-name', '<div>Before<span hidden><div>h</div></div><p>After</p>', '<div>Before</div><p>After</p>'),
        ('hidden-parent-close-raw', '<section><div hidden><script>"</section>"</script><!-- </section> -->h</section><p>After</p>', '<section></section><p>After</p>'),
        ('hidden-nested-list-scope', '<ul><li hidden>h<ul><li>Still hidden</li></ul>h<li>Visible</ul>', '<ul><li>Visible</ul>'),
        ('hidden-nested-table-scope', '<table><tr hidden><td><table><tr><td>h</td></tr></table>h</td><tr><td>Visible</td></tr></table>', '<table><tr><td>Visible</td></tr></table>'),
        ('visibility-child-visible', '<div style="visibility:hidden">h<span style="visibility:visible">Visible<b> child</b></span>h</div><p>After</p>', '<span>Visible<b> child</b></span><p>After</p>'),
        ('visibility-nested-overrides', '<div style="visibility:hidden"><span style="visibility:visible">A<i style="visibility:hidden">h<b style="visibility:visible">B</b>h</i>C</span>h</div>', '<span>A<b>B</b>C</span>'),
        ('visibility-important-child', '<div style="visibility:hidden!important"><span style="visibility:visible">Visible</span>h</div>', '<span>Visible</span>'),
        ('display-blocks-visibility-override', '<div style="display:none"><span style="visibility:visible;display:block">h</span></div><p>After</p>', '<p>After</p>'),
        ('hidden-attribute-blocks-visibility-override', '<div hidden><span style="visibility:visible">h</span></div>', ''),
        ('font-child-size-override', '<div style="font-size:0">h<span style="font-size:12px">Visible<b> child</b></span>h</div>', '<span>Visible<b> child</b></span>'),
        ('font-visibility-independent', '<div style="font-size:0;visibility:hidden"><span style="font-size:12px">h</span><b style="font-size:12px;visibility:visible">Visible</b></div>', '<b>Visible</b>'),
        ('font-display-blocks-override', '<div style="display:none;font-size:0"><span style="font-size:12px">h</span></div>', ''),
        ('font-inherited-zero', '<div style="font-size:0">h<span>h</span><b style="font-size:inherit">h</b></div><p>After</p>', '<p>After</p>'),
        ('font-relative-zero', '<div style="font-size:0"><span style="font-size:2em">h</span><b style="font-size:120%">h</b></div>', ''),
        ('font-zero-image-visible', '<div style="font-size:0">h<img src="https://example.invalid/image"><span>h</span></div>', '<img src="https://example.invalid/image">'),
        ('font-zero-empty-break', '<div style="font-size:0">h<br></div><p>After</p>', '<p>After</p>'),
        ('visibility-select-override', '<select style="visibility:hidden"><option>h<option style="visibility:visible">Visible</select><p>After</p>', 'Visible<p>After</p>'),
        ('visibility-unclosed-parent', '<section><span style="visibility:hidden">h</section><p>After</p>', '<section></section><p>After</p>'),
        ('font-unclosed-parent', '<section><span style="font-size:0">h</section><p>After</p>', '<section></section><p>After</p>'),
        ('hidden-tr-next-section', '<table><tbody><tr hidden><td>h<tbody><tr><td>Visible</td></tr></tbody></table>', '<table><tbody><tbody><tr><td>Visible</td></tr></tbody></table>'),
        ('hidden-cell-nested-visibility', '<table><tr><td style="visibility:hidden">h<div>h<td>Visible</td></tr></table>', '<table><tr><td>Visible</td></tr></table>'),
        ('visibility-escaped-child', r'<div style="visibility:hidden">h<span style="visib\69lity:vis\69 ble">Visible</span>h</div>', '<span>Visible</span>'),
    ]
    for tag in ('ul', 'ol', 'menu'):
        cases.append(('hidden-li-end-orphan-' + tag, f'<li hidden>h</{tag}><p>After</p>', f'</{tag}><p>After</p>'))
    for tag in ('address', 'article', 'aside', 'blockquote', 'div', 'dl', 'fieldset', 'footer',
                'form', 'h1', 'header', 'hr', 'main', 'nav', 'ol', 'p', 'pre', 'section', 'table', 'ul'):
        tail = f'<{tag}>Visible' + ('' if tag == 'hr' else f'</{tag}>') + '<p>After</p>'
        expected = tail.replace('<form>', '').replace('</form>', '')
        cases.append(('hidden-p-block-' + tag, '<p hidden>h<span>h' + tail, expected))
    for tag, parent in [('p', 'section'), ('li', 'ul'), ('li', 'ol'), ('td', 'tr'),
                        ('th', 'tr'), ('td', 'table'), ('th', 'table'), ('tr', 'table')]:
        for hidden_tag in (tag, 'div'):
            prefix = f'<{parent}>' + ('' if hidden_tag == tag else f'<{tag}>')
            # Implied starts recover the containing cell/item even when a nested div is hidden.
            text = prefix + f'<{hidden_tag} hidden>h<span>h</{parent}><p>After</p>'
            cases.append((f'hidden-{tag}-{hidden_tag}-end-{parent}', text, prefix + f'</{parent}><p>After</p>'))
    for name, style in [
        ('quoted-semicolon', "font-family:'a;display:none'"),
        ('double-quoted-semicolon', 'font-family:&quot;a;display:none&quot;'),
        ('parenthesized-semicolon', 'background:url(a;display:none)'),
        ('nested-parentheses', 'background:fn(inner(a;display:none);visibility:hidden)'),
        ('escaped-semicolon', r'font-family:a\;display:none'),
        ('escaped-quote', r"font-family:'a\';display:none'"),
        ('escaped-paren', r'background:url(a\);display:none)'),
        ('hex-semicolon', r'font-family:a\3b display:none'),
        ('font-last-override', 'font-size:0;font-size:12px'),
        ('font-important-override', 'font-size:0;font-size:12px!important'),
        ('comment-semicolon', 'font-family:a/*;display:none*/'),
        ('comment-quotes', 'font-family:a/*\';display:none*/'),
        ('zero-escaped-property-data', r'font-family:a\00003b display:none'),
        ('invalid-escaped-codepoint', r'displ\110000 ay:none'),
        ('height-no-overflow', 'height:0'),
    ]:
        cases.append(('css-visible-' + name, f'<div style="{style}">Visible</div>', '<div>Visible</div>'))
    for name, style in [
        ('escaped-name', r'displ\61y:none'),
        ('escaped-name-space', r'displ\000061 y:none'),
        ('escaped-value', r'display:n\6f ne'),
        ('escaped-important', r'display:none!\69mportant;display:block'),
        ('escaped-visibility', r'visib\69lity:h\69 dden'),
        ('after-comment', 'color:red/*;display:block*/;display:none'),
        ('escaped-name-crlf', 'displ\\61\r\ny:none'),
        ('after-quoted-semicolon', "font-family:'a;display:block';display:none"),
        ('after-parentheses', 'background:url(a;display:block);display:none'),
        ('height-overflow', 'height:0;overflow:hidden'),
        ('height-overflow-units', 'height:0.00px;overflow:hidden hidden'),
        ('height-overflow-important', 'height:0!important;height:12px;overflow:hidden'),
        ('font-zero', 'font-size:0'),
        ('font-zero-line-nonzero', 'font-size:0;line-height:12px'),
    ]:
        cases.append(('css-hidden-' + name, f'<div style="{style}">h</div><p>After</p>', '<p>After</p>'))
    return cases


def extract():
    sys.path.insert(0, str(ROOT / 'managed/tests'))
    from test_reply_threading import exchange_text
    cases = []
    def case(name, op, **value):
        item = {'id': name, 'op': op, 'input': value}
        item['expected'] = execute(item)
        cases.append(item)
    def fragment_case(name, text, expected):
        # Assert the intended result before recording Python's production output.
        assert mail_html.html_fragment(text) == expected, name
        case('fragment-' + name, 'fragment', text=text)
    for name, text in [
        ('paragraphs', 'First.\n\nSecond.\nLine.\n'), ('blank-lines', 'First\r\n \t\r\n\r\nSecond'),
        ('escape', '<tag> & "quotes" and \'apostrophes\''),
        ('url', 'https://example.invalid/path?q=1&x=2'), ('unicode', 'λ → ∞\n中文 🙂 café'),
        ('trailing-blank', 'Text\n\n \t\n \t'),
        ('trailing-content-spaces', 'Text  \n \t\n'),
        ('very-long-line', '🙂 < &  λ ' * 1000), ('indented-formula', '  x  =  y\n\tα   = β  \n\n\n \t\nNext.'),
        ('empty', ''), ('leading-blank', '\n\nText'), ('spaces', 'One  two\n\tthree')]:
        case('render-' + name, 'render', text=text)
    custom = 'font-family:Calibri,Helvetica,sans-serif; font-size:14pt; color:rgb(1,2,255)'
    for name, text in [('whitespace', '  x  =  y\n\tα   = β  \n\n\n \t\nNext.'),
                       ('entities-nonbmp', '< & 🙂 𐐀'), ('long', 'Long  🙂 ' * 1000)]:
        case('html-normalized-' + name, 'html-normalized', text=text)
        case('projection-' + name, 'letter-match', text=exchange_text(mail_html.render_body(text)), expected=text, html_letter=True)
        case('legacy-projection-' + name, 'letter-match', text=exchange_text(mail_html.render_body(text)), expected=text)
    live = json.loads((ROOT / 'managed/tests/fixtures/exchange_letter.json').read_text())
    case('exact-live-exchange-projection', 'letter-match', text=live['projection'], expected=live['body'], html_letter=True)
    for name, actual in [('indent-only', live['projection'].replace('    Indented', '   Indented')),
                         ('spaces-only', live['projection'].replace('Two  spaces', 'Two spaces')),
                         ('blank-lines-less', live['projection'].replace('\r\n' * 4, '\r\n' * 3)),
                         ('blank-lines-more', live['projection'].replace('\r\n' * 4, '\r\n' * 5))]:
        case('live-owner-' + name, 'letter-match', text=actual, expected=live['body'], html_letter=True)
    pasted = '\n\n________________________________\nFrom: Old\nSent: Yesterday\nTo: Owner\nSubject: Earlier\nOld body.'
    case('owner-pasted-old-mail-is-edit', 'letter-match', text='Reviewed.' + pasted, expected='Reviewed.', html_letter=True)
    case('reviewed-headers-are-content', 'letter-match', text='Reviewed.' + pasted, expected='Reviewed.' + pasted, html_letter=True)
    case('engine-exact-suffix', 'letter-match', text='Reviewed.' + pasted, expected='Reviewed.', html_letter=True, quote_suffixes=[pasted])
    case('engine-other-quote-body-matches', 'letter-match', text='Reviewed.' + pasted, expected='Reviewed.', html_letter=True, quote_suffixes=[pasted + 'Different.'])
    reviewed = 'Reviewed.' + pasted + '\n' + mail_html.QUOTE_SEPARATOR
    for name, separator in [('hr', mail_html.QUOTE_SEPARATOR + '\n'), ('omitted-hr', '')]:
        text = reviewed + '\n' + separator + pasted.split(mail_html.QUOTE_SEPARATOR + '\n', 1)[1]
        assert mail_html.letter_matches(text, reviewed, html_letter=True, quote_suffixes=[pasted])
        case('reviewed-headers-and-rule-' + name, 'letter-match', text=text, expected=reviewed,
             html_letter=True, quote_suffixes=[pasted])
        changed = text.replace(mail_html.QUOTE_SEPARATOR, '_' * 31, 1)
        assert not mail_html.letter_matches(changed, reviewed, html_letter=True, quote_suffixes=[pasted])
        case('reviewed-headers-and-rule-edit-' + name, 'letter-match', text=changed, expected=reviewed,
             html_letter=True, quote_suffixes=[pasted])
    for name, text in [('exact', 'Reviewed.' + pasted), ('body-edit', 'Reviewed.' + pasted + 'Different.')]:
        matches = mail_html.letter_matches(text, 'Reviewed.', quote_suffixes=[pasted.lstrip('\n')])
        assert matches == (name == 'exact')
        case('legacy-quote-' + name, 'letter-match', text=text, expected='Reviewed.', quote_suffixes=[pasted.lstrip('\n')])
    quote_fixtures = json.loads((ROOT / 'managed/tests/fixtures/exchange_quote_projection.json').read_text())
    for fixture in quote_fixtures:
        suffixes = mail_html.quote_suffixes(fixture['source'], fixture['source_text'])
        binding = mail_html.quote_binding(fixture['source'], fixture['source_text'])
        assert mail_html.bound_quote_suffixes(binding) == suffixes
        for projection in ('plain', 'html'):
            text = fixture['projection']
            if projection == 'html':
                text = text.replace(mail_html.QUOTE_SEPARATOR + '\r\n', '')
            values = {'text': text, 'expected': fixture['body'], 'html_letter': True,
                      'quote_suffixes': list(suffixes)}
            assert mail_html.letter_matches(text, fixture['body'], html_letter=True, quote_suffixes=suffixes)
            prefix = 'engine-projection-' + fixture['id'] + '-' + projection
            case(prefix, 'letter-match', **values)
            for name, before, after in [
                    ('letter-indent', '  Reviewed', ' Reviewed'),
                    ('letter-spaces', 'Reviewed  formula', 'Reviewed formula'),
                    ('letter-blank-lines', '\r\n' * 3, '\r\n' * 2),
                    ('letter-content', 'x = y', 'x = z'),
                    ('letter-url', '[https://example.invalid/reviewed]', ''),
                    ('header-from', 'From: ', 'From: Wrong '),
                    ('header-sent', 'Sent: ', 'Sent: Wrong '),
                    ('header-to', 'To: ', 'To: Wrong '),
                    ('header-subject', 'Subject: ', 'Subject: Wrong '),
                    ('header-extra-cc', 'Subject: ', 'Cc: extra@example.invalid\r\nSubject: ')]:
                changed = text.replace(before, after, 1)
                assert not mail_html.letter_matches(changed, fixture['body'], html_letter=True, quote_suffixes=suffixes)
                case(prefix + '-' + name, 'letter-match', **{**values, 'text': changed})
            if fixture['source']['ccRecipients']:
                for name, changed in [('cc-edited', text.replace('Cc: ', 'Cc: Wrong ', 1)),
                                      ('cc-removed', text.replace('Cc: copy@example.invalid\r\n', '', 1))]:
                    assert not mail_html.letter_matches(changed, fixture['body'], html_letter=True, quote_suffixes=suffixes)
                    case(prefix + '-' + name, 'letter-match', **{**values, 'text': changed})
            header = text.split('Subject: Synthetic source\r\n', 1)[0] + 'Subject: Synthetic source'
            for name, changed in [
                    ('body-edit', text + 'Added quote content.'),
                    ('body-removed', header),
                    ('body-replaced', header + '\r\nArbitrary replacement history.\u034f\u2800\u200c\r\n\r\n'),
                    ('long-hr-blank-after', text.replace(mail_html.QUOTE_SEPARATOR + '\r\n', '_' * 72 + '\r\n\r\n')),
                    ('blank-before-less', text.replace('\r\n\r\n' + mail_html.QUOTE_SEPARATOR, '\r\n' + mail_html.QUOTE_SEPARATOR)),
                    ('blank-before-more', text.replace('\r\n\r\n' + mail_html.QUOTE_SEPARATOR, '\r\n' * 3 + mail_html.QUOTE_SEPARATOR))]:
                assert mail_html.letter_matches(changed, fixture['body'], html_letter=True, quote_suffixes=suffixes)
                case(prefix + '-' + name, 'letter-match', **{**values, 'text': changed})
            for name, changed in [
                    ('missing-header', fixture['body']),
                    ('header-from-indent', header.replace('From: ', ' From: ', 1)),
                    ('changed-header-then-correct-history', header.replace('Subject: ', 'Subject: Wrong ', 1) + '\r\n' + header)]:
                assert not mail_html.letter_matches(changed, fixture['body'], html_letter=True, quote_suffixes=suffixes)
                case(prefix + '-' + name, 'letter-match', **{**values, 'text': changed})
            if projection == 'plain':
                changed = header.replace(mail_html.QUOTE_SEPARATOR, 'Invalid separator')
                assert not mail_html.letter_matches(changed, fixture['body'], html_letter=True, quote_suffixes=suffixes)
                case(prefix + '-invalid-separator', 'letter-match', **{**values, 'text': changed})
            case(prefix + '-not-authorized-for-owner', 'letter-match', **{**values, 'quote_suffixes': []})
    for name, reviewed, edited in [('indent-less', '  x = y', ' x = y'),
                                  ('indent-more', '  x = y', '   x = y'),
                                  ('interior-more', 'x  = y', 'x   = y'),
                                  ('interior-less', 'x  = y', 'x = y'),
                                  ('tab-stop', '\tx = y', '        x = y')]:
        case('owner-spaces-' + name, 'letter-match', text=exchange_text(mail_html.render_body(edited)),
             expected=reviewed, html_letter=True)
    case('ordinary-exchange-spaces', 'letter-match', text=' \tα  = \tβ \t', expected='α = β', html_letter=True)
    case('nbsp-exchange-edge-spaces', 'letter-match', text='\u00a0\u00a0α\u00a0\u00a0= β \t', expected='  α  = β', html_letter=True)
    case('nbsp-reviewed-to-space-projection', 'letter-match', text='  α  = β\r\n', expected='\u00a0\u00a0α\u00a0\u00a0= β', html_letter=True)
    case('exchange-trailing-whitespace', 'letter-match', text='  α  = β \t\r\n\r\n\t', expected='  α  = β', html_letter=True)
    case('exchange-leading-blank-lines', 'letter-match', text='\r\n\r\nA\r\n', expected='\n\nA', html_letter=True)
    case('owner-leading-blank-line-is-edit', 'letter-match', text='\r\nA\r\n', expected='\n\nA', html_letter=True)
    case('exchange-cr-line-endings', 'letter-match', text='  A\r\rB\r', expected='  A\n\nB', html_letter=True)
    controls = ''.join(chr(i) for i in range(32) if i not in (9, 10, 13))
    case('render-c0-controls', 'render', text='  α' + controls + '\tβ\r\nNext.')
    case('normalize-c0-controls', 'html-normalized', text='\u00a0\u00a0α' + controls + '\tβ\r\nNext.')
    case('compare-c0-controls', 'letter-match', text='α' + controls, expected='α' + controls, html_letter=True)
    case('compare-c0-legacy', 'letter-match', text='α', expected='α' + controls)
    for name, actual, expected in [('paragraph-merge', 'A\nB', 'A\n\nB'),
                                    ('paragraph-split', 'A\n\nB', 'A\nB'),
                                    ('blank-run', 'A\n\nB', 'A\n\n\n\nB'),
                                    ('single-newline', 'A\nB', 'A\nB')]:
        case('html-' + name, 'letter-match', text=actual, expected=expected, html_letter=True)
        case('legacy-' + name, 'letter-match', text=actual, expected=expected)
    case('mail-default', 'mail-settings', config={})
    case('mail-custom-overrides-mailbox', 'mail-settings', config={'mail': {'html_style': custom, 'display_timezone': 'Etc/UTC', 'max_quoted_html_bytes': 42}, 'mailbox': {'html_style': 'invalid'}})
    for i, mail in enumerate([None, [], True, {'unknown': 1}, {'html_style': None}, {'display_timezone': 'UTC'},
                              {'max_quoted_html_bytes': True}, {'max_quoted_html_bytes': -1}, {'max_quoted_html_bytes': 262145}, {'max_quoted_html_bytes': 1.0}]):
        case('mail-invalid-' + str(i), 'mail-settings', config={'mail': mail})
    case('render-custom-style', 'render', text='Custom.', style=custom)
    case('style-default', 'style')
    for i, style in enumerate([None, 12, '', mail_html.DEFAULT_HTML_STYLE + '; background:url(x)',
                               custom.replace('14pt', '99pt'), custom.replace('255', '256'),
                               custom + '\n', custom.replace('Calibri', '" onclick="x')]):
        case('style-invalid-' + str(i), 'style', style=style)
    for name, text in [
        ('legacy', 'α\r\nβ\r\n'), ('outlook-plain', 'Reviewed.\n\n' + mail_html.QUOTE_SEPARATOR + '\nFrom: Example\nSent: date\nTo: Owner\nSubject: Earlier\nQuoted.'),
        ('outlook-html-projection', 'Reviewed.\n\nFrom: Example\nSent: date\nTo: Owner\nCc: Copy\nSubject: Earlier\nQuoted.'),
        ('original-message', 'Reviewed.\n\n-----Original Message-----\nFrom: Example\nSent: date\nTo: Owner\nQuoted.'),
        ('reviewed-rule', 'A rule\n________________________________\nMore reviewed text'),
        ('owner-edit', 'Edited words.\n\n________________________________\nFrom: Example\nSent: date\nTo: Owner\nQuoted.')]:
        case('reviewed-' + name, 'reviewed', text=text)
    case('normalization', 'normalized', text=' \tα\u001c β\u00a0γ\r\n\n________________________________\nFrom: Example\nSent: date\nTo: Owner\nQuoted.')
    case('html-quote-guard', 'reviewed-html', text='<div>Reviewed.</div><hr><div id="divRplyFwdMsg" dir="ltr">Headers</div><p>mathesis-omega-research</p>')
    case('html-legacy-guard', 'reviewed-html', text='<p>mathesis-omega-research</p>')
    case('timezone-default', 'timezone')
    for zone in mail_html.DISPLAY_OFFSETS:
        case('timezone-' + zone, 'timezone', display_timezone=zone)
        case('sent-' + zone, 'sent', text='2026-12-01T00:58:59Z', display_timezone=zone)
    for i, zone in enumerate([None, True, {}, 480, '', ' Asia/Singapore', 'asia/singapore',
                              'America/New_York', 'Europe/London', 'Etc/GMT+13', 'Etc/GMT-15',
                              'Etc/GMT+01', 'Etc/GMT+0', 'UTC', 'Asia/Singapore\n']):
        case('timezone-invalid-' + str(i), 'timezone', display_timezone=zone)
    for name, text in [('single-digits', '2026-12-01T00:58:59Z'),
                       ('noon', '2026-12-01T04:00:00Z'),
                       ('midnight', '2026-12-01T16:00:00Z'),
                       ('offset-fraction', '2026-12-01T09:58:59.1234567+01:00'),
                       ('year-rollover', '2026-12-31T23:59:59Z'),
                       ('leap-day', '2024-02-28T17:00:00Z'),
                       ('early', '0001-01-01T00:00:00Z'),
                       ('end', '9999-12-31T15:59:59Z'),
                       ('overflow', '9999-12-31T16:00:00Z'),
                       ('bad-date', '2026-02-30T00:00:00Z'),
                       ('bad-clock', '2026-12-01T24:00:00Z'),
                       ('bad-offset', '2026-12-01T00:00:00+24:00'),
                       ('bad-offset-minute', '2026-12-01T00:00:00+01:60'),
                       ('no-zone', '2026-12-01T00:00:00'), ('invalid', 'invalid'), ('empty', '')]:
        case('sent-' + name, 'sent', text=text)
    case('html-outlook-exact', 'reviewed-html', text='<div>Reviewed.</div><div id="appendonsend"></div><hr tabindex="-1" style="display:inline-block; width:98%"><div id="divRplyFwdMsg" dir="ltr"><font face="Calibri, sans-serif" color="#000000" style="font-size:11pt"><b>From:</b> Example<br><b>Sent:</b> Tuesday, December 1, 2026 8:58 AM<br><b>To:</b> Owner<br><b>Subject:</b> Earlier</font> <div>&nbsp;</div></div><div>Quoted.</div>')
    case('html-outlook-case', 'reviewed-html', text="<DIV>Reviewed.</DIV><DIV ID='divRplyFwdMsg'>Quoted.</DIV>")
    fragment = '<!-- <body>literal</body> --><table data-x="a>b"><tr><td>λ &amp; β</td></tr></table><script>"<body>"</script>'
    case('fragment-document', 'fragment', text='<HTML><head><style>.a{color:red}</style></head><BODY class="x">' + fragment + '</BODY></HTML>')
    case('fragment-already-fragment', 'fragment', text=fragment)
    case('fragment-unclosed-head', 'fragment', text='<head><style>global</style>hidden<body><p>Body.</p></body>')
    case('fragment-unclosed-head-implicit-body', 'fragment', text='<head><title>Hidden</title><style>global</style><div>Body.</div>')
    case('fragment-active', 'fragment', text='<p onclick=bad ONload=bad style="color:red">Keep</p><style>global</style><script>bad()</script><meta x><base x><link x><a href="java&#x73;cript:bad()">link</a><img src="cid:x"><img src="https://example.invalid" onerror=bad>')
    case('fragment-drop-void-elements', 'fragment', text='<embed src="data:x"><input value=x><frame src=x><base href=x><p>Keep</p>')
    case('fragment-drop-all-style-attributes', 'fragment', text='<p STYLE="display:none" style=color:red data-safe=x>Keep</p>')
    case('fragment-malformed-active', 'fragment', text='<script/x>bad()</script><p/onload=x>Keep</p><img/src=cid:x><a/href=javascript:x>Link</a>')
    case('fragment-obfuscated-urls', 'fragment', text='<a href="java&#115;cript&colon;x">a</a><a href="java&Tab;script:x">b</a><a href="java&#10;script:x">c</a>')
    case('fragment-head-string', 'fragment', text='<html><head><script>"</head>"</script></head><body><p>Body</p></body></html>')
    for name, text in [
        ('comment-abrupt-script', '<!--><script>bad()</script>--><p>Keep</p>'),
        ('comment-abrupt-dash-style', '<!---><style>div{display:none}</style>--><p>Keep</p>'),
        ('comment-bang-end', '<!-- hidden --!><script>bad()</script><p>Keep</p>'),
        ('comment-unclosed', 'A<!-- unterminated <script>bad()</script>'),
        ('comment-nested', 'A<!-- outer <!-- nested -->B<!-- tail -->C'),
        ('comment-nested-abrupt', 'A<!-- outer <!-->B<!-- tail --!>C'),
        ('comment-unicode', 'A<!-- 🙂 中文 --!>B'),
        ('bogus-comments', 'A<!x><?x></ x>B'),
        ('bogus-unclosed', 'A<?unterminated <p>hidden</p>'),
        ('bogus-quoted', 'A<!x a=">"><p>Keep</p>'),
        ('unbalanced-script-quote', '<script a="><x</script>'),
        ('unbalanced-safe-quote', '<p a="unterminated><script>bad()</script>'),
        ('quoted-tag-text', '<p data-x="a>b <x>" onclick="bad()">Keep</p>'),
        ('attribute-values', "<p data-x='a>b' ONLOAD=x><a href=javascript:x>Link</a></p>"),
        ('attribute-adjacent', '<p data-x="keep"onload="bad()" title=ok>Keep</p>'),
        ('attribute-removal-tag-fusion', '<s onload="x"cript>bad()</script><p>Keep</p>'),
        ('attribute-slashes', '<p/onload=x><img/src=cid:x>Keep</p>'),
        ('attribute-unquoted-url', '<a href=https://example.invalid/x/y>Keep</a>'),
        ('attribute-form-feed', '<p\fonclick=bad\fdata-x=ok>Keep</p>'),
        ('attribute-null', '<p data-x="\0"><script>bad()</script>Keep</p>'),
        ('attribute-unquoted-malformed', '<p a=<script>bad()</script>>Keep</p>'),
        ('tag-name-malformed', '<p<x>Keep</p><p =x>End</p>'),
        ('tag-name-custom', '<custom-element data-x="λ">Keep</custom-element>'),
        ('tag-name-unicode', '<pλ>Keep</pλ>'),
        ('stray-openers', '<<p>Keep</p><3 < p> <p'),
        ('raw-nested', '<script><script>bad()</script><p>Keep</p></script>'),
        ('raw-comments', '<style><!-->hidden <script>bad()</script></style><p>Keep</p>'),
        ('raw-self-closing', '<script/>hidden</SCRIPT ><p>Keep</p>'),
        ('raw-end-name-boundary', '<script>bad()</scripture><p>hidden</p>'),
        ('raw-end-attributes', '<script>bad()</script data-x="a>b"><p>Keep</p>'),
        ('raw-end-unbalanced', '<script>bad()</script a="><p>hidden</p>'),
        ('raw-plaintext', '<plaintext>hidden</plaintext><p>hidden</p>')]:
        case('fragment-' + name, 'fragment', text=text)
    # Preserve the original case IDs while form/button/select cease to be raw text.
    for tag in sorted((mail_html._RAW_TEXT | {'form', 'button', 'select'}) - {'plaintext'}):
        case('fragment-raw-' + tag, 'fragment',
             text=f'<{tag}>hidden <img src=x onerror=bad> <!--></{tag}><p>Keep</p>')
        case('fragment-raw-unclosed-' + tag, 'fragment', text=f'Keep<{tag}>unterminated <p>hidden</p>')
    for name, style in [
        ('display', 'display:none'),
        ('display-case-space-important', ' DiSpLaY \t: \nNoNe ! ImPoRtAnT '),
        ('display-encoded', '&#68;isplay&colon;no&#110;e&#59;'),
        ('display-unquoted', 'DISPLAY&colon;none!important'),
        ('visibility', 'visibility:hidden'),
        ('visibility-encoded', 'VISIBILITY&colon;HIDDEN&#32;!&#32;IMPORTANT'),
        ('mso', 'mso-hide:all'),
        ('mso-important', ' MSO-HIDE : ALL ! important ; color: red'),
        ('height-overflow', 'max-height:0;overflow:hidden'),
        ('height-overflow-units', 'overflow: hidden !important; max-height: 0.0px'),
        ('height-overflow-encoded', 'max-height&colon;0pt;overflow&colon;hidden'),
        ('height-overflow-pair', 'max-height:0;overflow:hidden hidden'),
        ('font-line', 'font-size:0;line-height:0'),
        ('font-line-units', ' FONT-SIZE : 0px !IMPORTANT; LINE-HEIGHT: .0pt ! important'),
        ('font-line-encoded', 'font-size&colon;0px;line-height&colon;0&#37;'),
        ('opacity', 'opacity:0'),
        ('opacity-decimal', ' OPACITY : +0.00 ! IMPORTANT'),
        ('opacity-percent', 'opacity:0%'),
        ('opacity-encoded', 'opacity&colon;&#48;&#32;!important'),
        ('display-important-wins', 'display:none!important;display:block'),
        ('display-last-wins', 'display:block;display:none'),
        ('display-last-important-wins', 'display:block!important;display:none!important')]:
        attribute = 'style=' + style if name == 'display-unquoted' else 'style="' + style + '"'
        fragment_case('hidden-' + name, '<div ' + attribute + '>Hidden preheader</div><p>Visible</p>', '<p>Visible</p>')
    for name, style in [
        ('display', 'display:block'), ('visibility', 'visibility:visible'),
        ('mso', 'mso-hide:none'), ('height-only', 'max-height:0'),
        ('overflow-only', 'overflow:hidden'), ('height-visible-overflow', 'max-height:0;overflow:visible'),
        ('height-nonzero', 'max-height:1px;overflow:hidden'),
        ('font-only', 'font-size:0'), ('line-only', 'line-height:0'),
        ('font-nonzero', 'font-size:1px;line-height:0'), ('line-nonzero', 'font-size:0;line-height:1px'),
        ('opacity', 'opacity:0.01'), ('opacity-invalid-unit', 'opacity:0px'),
        ('height-invalid-unit', 'max-height:0invalid;overflow:hidden'),
        ('display-override', 'display:none;display:block'),
        ('display-important-override', 'display:none;display:block!important'),
        ('display-important-kept', 'display:block!important;display:none')]:
        # Retain existing IDs: nonzero line height cannot make zero-size text visible.
        expected = '' if name in {'font-only', 'line-nonzero'} else '<div>Visible</div>'
        fragment_case('visible-style-' + name, '<div style="' + style + '">Visible</div>', expected)
    for name, text, expected in hidden_followup_cases():
        fragment_case(name, text, expected)
    for name, text, expected in [
        ('hidden-attribute', '<div hidden>Hidden</div><p>Visible</p>', '<p>Visible</p>'),
        ('hidden-attribute-false', '<div HiDdEn="false">Hidden</div><p>Visible</p>', '<p>Visible</p>'),
        ('hidden-attribute-until-found', '<div hidden="until-found">Hidden</div><p>Visible</p>', '<p>Visible</p>'),
        ('aria-visible', '<div aria-hidden="true">Visible</div>', '<div aria-hidden="true">Visible</div>'),
        ('aria-visible-style', '<div aria-hidden="true" style="color:red">Visible</div>', '<div aria-hidden="true">Visible</div>'),
        ('aria-hidden-style', '<div ARIA-HIDDEN="TRUE" style="display:none">Hidden</div><p>Visible</p>', '<p>Visible</p>'),
        ('hidden-nested-div', '<div>Before<div style="display:none">Hidden<div>Nested</div>Tail</div>After</div>', '<div>BeforeAfter</div>'),
        ('hidden-nested-unclosed-span', '<div>Before<div hidden><span>Hidden</div>After</div>', '<div>BeforeAfter</div>'),
        ('hidden-nested-raw', '<div>Before<div hidden><script>"</div>"</script><!-- </div> --><div>Hidden</div></div>After</div>', '<div>BeforeAfter</div>'),
        ('hidden-nested-void', '<div hidden>Hidden<br><img src=x><input><frame><hr>Tail</div><p>Visible</p>', '<p>Visible</p>'),
        ('hidden-void', '<img hidden src=x><input style="display:none"><p>Visible</p>', '<p>Visible</p>'),
        ('hidden-body', '<html><body hidden><p>Hidden</p></body></html><p>Visible</p>', '<p>Visible</p>'),
        ('hidden-unclosed', 'Before<div hidden>Hidden<p>Also hidden</p>', 'Before'),
        ('preheader-mailchimp', '<span class="mcnPreviewText" style="display:none; font-size:0px; line-height:0px; max-height:0px; max-width:0px; opacity:0; overflow:hidden; visibility:hidden; mso-hide:all;">Preview&nbsp;only</span><p>Visible</p>', '<p>Visible</p>'),
        ('preheader-mjml', '<div style="display:none;font-size:1px;color:#ffffff;line-height:1px;max-height:0px;max-width:0px;opacity:0;overflow:hidden;">Preview only</div><p>Visible</p>', '<p>Visible</p>'),
        ('preheader-outlook', '<div style="mso-hide:all;max-height:0;overflow:hidden" aria-hidden="true">Preview<div>Nested</div>&zwnj;&nbsp;</div><p>Visible</p>', '<p>Visible</p>'),
        ('form-controls', '<form action="https://example.invalid"><label for=x>Choose</label><input id=x value="Attribute only"><button type=submit>Submit</button></form><p>After</p>', 'ChooseSubmit<p>After</p>'),
        ('button-nested-markup', '<button onclick=bad><b>Button</b> text</button><p>After</p>', '<b>Button</b> text<p>After</p>'),
        ('select-options-only', '<select name="Attribute only">Discard<option value="Attribute only">One &amp; λ</option>Discard<optgroup label="Attribute only"><option>Two</option></optgroup></select><p>After</p>', 'One &amp; λTwo<p>After</p>'),
        ('select-option-markup', '<select><option><b>One</b><script>Hidden</script></option><option hidden>Hidden</option><option>Two</select><p>After</p>', 'OneTwo<p>After</p>'),
        ('select-unclosed-option', '<select><option>One<option>Two</select><p>After</p>', 'OneTwo<p>After</p>'),
        ('select-unclosed-text', '<select>Visible<p>After</p>', 'Visible<p>After</p>'),
        ('select-unclosed-with-option', '<select><option>One</option><p>After</p>', 'One<p>After</p>'),
        ('select-hidden-implicit-options', '<select><option hidden>Hidden<option>One<option style="display:none">Hidden</select><p>After</p>', 'One<p>After</p>'),
        ('select-hidden-implicit-optgroups', '<select><optgroup hidden><option>Hidden<optgroup><option>One</select><p>After</p>', 'One<p>After</p>'),
        ('option-standalone', '<option value="Attribute only">One</option><p>After</p>', 'One<p>After</p>'),
        ('button-hidden', '<button style="display:none">Hidden</button><p>After</p>', '<p>After</p>')]:
        fragment_case(name, text, expected)
    for tag in ('form', 'button', 'select', 'input', 'option', 'label'):
        fragment_case('control-unclosed-' + tag, f'Before<{tag}>Text<p>After</p>',
                      'BeforeText<p>After</p>')
    source = {'body': {'contentType': 'html', 'content': '<html><head><title>Source</title></head><body>' + fragment + '</body></html>'},
              'from': {'emailAddress': {'name': 'Professor <Example>', 'address': 'source@example.invalid'}},
              'sentDateTime': '2033-05-18T03:30:00Z', 'toRecipients': [{'emailAddress': {'address': 'owner@example.invalid'}}],
              'ccRecipients': [{'emailAddress': {'name': 'Copy', 'address': 'copy@example.invalid'}}], 'subject': 'A < B & λ'}
    for quote_source in (False, True):
        case('draft-' + ('engine' if quote_source else 'owner'), 'draft', body='Reviewed λ\nline.\n\nNext.\n',
             source=source, source_text='Original λ\nline.', quote_source=quote_source)
    case('draft-owner-plain-source', 'draft', body='Reviewed.\r\n',
         source={'body': {'contentType': 'text', 'content': 'Source.'}, 'sentDateTime': 'invalid'},
         source_text='Source.', quote_source=False)
    for name, recipients in [('same', ['source@example.invalid', 'copy@example.invalid']),
                             ('case', ['SOURCE@example.invalid']), ('new-to', ['new@example.invalid']),
                             ('new-cc', ['source@example.invalid', 'new@example.invalid'])]:
        case('can-quote-' + name, 'can-quote', source=source, recipients=recipients)
        case('draft-recipients-' + name, 'draft', body='Reviewed.', source=source, source_text='Original.', quote_source=True, recipients=recipients)
    import html.entities
    case('html-text-all-entities', 'html-text', text='<p>' + ' '.join('&' + key for key in sorted(html.entities.html5)) + '</p>')
    case('html-text-numeric-entities', 'html-text', text='<p>' + ' '.join('&#' + str(n) + ';' for n in [*range(160), 0xfdd0, 0xfffe, 0x1fffe, 0xd800, 0x10ffff, 0x110000, 0x1f642]) + '</p>')
    case('html-text-blocks', 'html-text', text='<head>hidden</head><div>A &lt; B &amp; 🙂<br>line</div><div><br></div><p>Next&nbsp;word</p><table><tr><td>Cell</td></tr></table><script>hidden</script>')
    case('quote-suffixes-filtered-source', 'quote-suffixes', source={**source, 'body': {'contentType': 'html', 'content': '<p>Visible<br>source.</p><script>Hidden</script>'}}, source_text='Original projection differs.')
    case('quote-suffixes-exact', 'quote-suffixes', source=source, source_text='Original λ\nline.')
    case('quote-binding-exact', 'quote-binding', source=source, source_text='Original λ\nline.')
    binding = mail_html.quote_binding(source, 'Original λ\nline.')
    case('quote-binding-replay-after-settings-change', 'bound-quote-suffixes', binding=binding,
         style=custom, display_timezone='Etc/UTC', max_quoted_html_bytes=0)
    case('quote-binding-invalid-version', 'bound-quote-suffixes', binding={**binding, 'version': 'unknown'})
    case('quote-binding-invalid-fields', 'bound-quote-suffixes', binding={**binding, 'fields': []})
    case('quote-binding-invalid-tail', 'bound-quote-suffixes', binding={**binding, 'html_tail': None})
    case('draft-c0-owner', 'draft', body='α' + controls, source=source, source_text='Original.', quote_source=False)
    case('draft-c0-engine', 'draft', body='α' + controls, source=source, source_text='Original.', quote_source=True)
    for name, content, limit in [('unicode-over-limit', '<p>' + '🙂' * 100 + '</p>', 128),
                                 ('at-limit', '<p>Exact.</p>', 13), ('below-limit', '<p>Exact.</p>', 12),
                                 ('disabled', '<p>Exact.</p>', 0)]:
        case('reply-cap-' + name, 'reply', body='Reviewed.', source={**source, 'body': {'contentType': 'html', 'content': content}}, source_text='Plain source.', max_quoted_html_bytes=limit)
    for i, limit in enumerate([True, -1, 262145, 1.0]):
        case('reply-invalid-cap-' + str(i), 'reply', body='Reviewed.', source=source, source_text='Original.', max_quoted_html_bytes=limit)
    case('reply-exact-source', 'reply', body='Reviewed λ\nline.\n\nNext.\n', source=source, source_text='Original λ\nline.')
    case('reply-no-cc', 'reply', body='Reviewed.', source={**source, 'ccRecipients': []}, source_text='Original.')
    case('reply-display-timezone', 'reply', body='Reviewed.', source=source, source_text='Original.', display_timezone='Etc/GMT+5')
    case('reply-custom-style', 'reply', body='Reviewed.', source=source, source_text='Original.', style=custom)
    case('reply-empty-headers-and-source', 'reply', body='Reviewed.', source={'body': {'contentType': 'html', 'content': ''}}, source_text='')
    case('reply-received-fallback', 'reply', body='Reviewed.', source={**source, 'sentDateTime': '', 'receivedDateTime': '2033-05-18T03:30:00Z'}, source_text='Original.')
    case('reply-requires-html-source', 'reply', body='Reviewed.', source={'body': {'contentType': 'text', 'content': 'Source.'}}, source_text='Source.')
    FIXTURE.write_text(json.dumps(cases, ensure_ascii=False, indent=2) + '\n')


if __name__ == '__main__':
    if '--extract' in sys.argv:
        extract()
    print(json.dumps({'passed': check()}))
