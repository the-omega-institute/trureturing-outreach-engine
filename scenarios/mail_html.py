"""Python-first pure mail presentation scenarios; no mailbox or private inputs."""
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from managed import mail_html
from managed.queue import GateError

FIXTURE = Path(__file__).with_name('mail-html.json')


def ordered_list_fixtures():
    """Invented list shapes and their complete, independently specified projections."""
    header = ('<div>On Tuesday, Cora Vale &lt;<a href="mailto:cora@example.invalid">'
              'cora@example.invalid</a>&gt; wrote:</div>'
              '<div><a href="https://example.invalid/map">Plot</a></div>')
    projected = ('On Tuesday, Cora Vale <cora@example.invalid<mailto:cora@example.invalid>> wrote:\n'
                 'Plot<https://example.invalid/map>\n')
    items = ('<li><p><strong>Seeds</strong> for the north bed.</p></li>'
             '<li><p><strong>Water</strong> before sunrise.</p></li>'
             '<li><p><strong>Soil</strong> beside the gate.</p></li>'
             '<li><p><strong>Shade</strong> for the ferns.</p></li>')
    words = ['Seeds for the north bed.', 'Water before sunrise.',
             'Soil beside the gate.', 'Shade for the ferns.']
    fixtures = []
    for name, attrs, start in [('one', ' start="1"', 1), ('default', '', 1),
                               ('three', ' start="3"', 3), ('zero', ' start="0"', 0),
                               ('decimal-type', ' type="1" start="+009"', 9),
                               ('entity-start-type', ' type="&#49;" start="&#51;"', 3),
                               ('nine-digit-limit', ' start="999999999"', 999999999),
                               ('normalized-nine-digit-limit', ' start="+000999999999"', 999999999),
                               ('unicode-reversed-name', ' reversed\u00a0', 1),
                               ('unicode-value-name', ' start="3"', 3)]:
        marked = '\n'.join(f'{start + i}. {text}' for i, text in enumerate(words))
        content = items.replace('<li>', '<li value\u00a0>') if name == 'unicode-value-name' else items
        fixtures.append((name, header + f'<ol{attrs}>' + content + '</ol>', projected + marked))
    for name, attrs in [('alphabetic', ' type="a"'), ('reversed', ' reversed'),
                         ('reversed-false', ' reversed="false"'), ('negative', ' start="-1"'),
                         ('fraction', ' start="1.5"'), ('empty', ' start=""'),
                         ('non-integer', ' start="seed"'), ('bare-start', ' start'),
                         ('duplicate-start', ' start="1" start="3"'),
                         ('large', ' start="99999999999999999999"'),
                         ('over-long-start', ' start="' + '9' * 8000 + '"'),
                         ('ten-digit-start', ' start="1000000000"'),
                         ('unicode-start-value', ' start=3\u00a0'),
                         ('unicode-type-value', ' type=1\u00a0')]:
        fixtures.append((name, header + f'<ol{attrs}>' + items + '</ol>', projected + '\n'.join(words)))
    for name, index, attr in [('first-value', 0, 'value="7"'), ('late-value', 2, 'value="7"'),
                              ('first-type-a', 0, 'type="a"'), ('late-type-a', 2, 'type="a"'),
                              ('late-type-one', 2, 'type="1"'), ('late-type-empty', 2, 'type=""'),
                              ('late-type-bare', 2, 'type')]:
        parts = items.split('<li>')[1:]
        parts[index] = ' ' + attr + '>' + parts[index]
        content = ''.join(('<li' if i == index else '<li>') + part for i, part in enumerate(parts))
        fixtures.append((name, header + '<ol>' + content + '</ol>', projected + '\n'.join(words)))
    for name, content, marked in [
            ('ol-in-ul', '<ul><li>Garden<ol start="3"><li>Seeds</li><li>Water</li></ol></li><li>Gate</li></ul>',
             '* Garden\n3. Seeds\n4. Water\n* Gate'),
            ('ul-in-ol', '<ol><li>Garden<ul><li>Seeds</li><li>Water</li></ul></li><li>Gate</li></ol>',
             '1. Garden\n* Seeds\n* Water\n2. Gate'),
            ('ol-in-ol', '<ol start="3"><li>Garden<ol><li>Seeds</li><li>Water</li></ol></li><li>Gate</li></ol>',
             '3. Garden\n1. Seeds\n2. Water\n4. Gate'),
            ('unsupported-parent', '<ol type="a"><li>Garden<ul><li>Seeds</li></ul></li><li>Gate</li></ol>',
             'Garden\n* Seeds\nGate'),
            ('unsupported-inner', '<ol><li>Garden<ol reversed><li>Seeds</li></ol></li><li>Gate</li></ol>',
             '1. Garden\nSeeds\n2. Gate')]:
        fixtures.append((name, header + content, projected + marked))
    return fixtures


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
        if case['op'] in ('quote-suffixes', 'quote-match'):
            suffixes = mail_html.quote_suffixes(value['source'], value['source_text'], style,
                        value.get('display_timezone', mail_html.DEFAULT_DISPLAY_TIMEZONE),
                        value.get('max_quoted_html_bytes', mail_html.DEFAULT_MAX_QUOTED_HTML_BYTES))
            if case['op'] == 'quote-match':
                return mail_html.letter_matches(value['text'], value['expected'], html_letter=True,
                                                quote_suffixes=suffixes)
            return list(suffixes)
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


def extract():
    cases = []
    def case(name, op, **value):
        item = {'id': name, 'op': op, 'input': value}
        item['expected'] = execute(item)
        cases.append(item)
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
        from managed.firstcontact_history import _body_text
        case('projection-' + name, 'letter-match', text=_body_text(mail_html.render_body(text), True), expected=text, html_letter=True)
        case('legacy-projection-' + name, 'letter-match', text=_body_text(mail_html.render_body(text), True), expected=text)
    pasted = '\n\n________________________________\nFrom: Old\nSent: Yesterday\nTo: Owner\nOld body.'
    case('owner-pasted-old-mail-is-edit', 'letter-match', text='Reviewed.' + pasted, expected='Reviewed.', html_letter=True)
    case('reviewed-headers-are-content', 'letter-match', text='Reviewed.' + pasted, expected='Reviewed.' + pasted, html_letter=True)
    case('engine-exact-suffix', 'letter-match', text='Reviewed.' + pasted, expected='Reviewed.', html_letter=True, quote_suffixes=[pasted])
    case('engine-other-suffix-is-edit', 'letter-match', text='Reviewed.' + pasted, expected='Reviewed.', html_letter=True, quote_suffixes=[pasted + 'Different.'])
    header = '\n\n' + mail_html.QUOTE_SEPARATOR + '\nFrom: Source\nSent: Date\nTo: Owner\nSubject: Topic\n\n'
    suffix = header + 'Label\nNext.'
    for name, body in [
            ('unlinked', 'Label<HTTPS://example.invalid>\n\n____\n\nNext.'),
            ('standalone', 'Label\n<mailto:a@example.invalid>\nNext.'),
            ('other-scheme', 'Label<ftp://example.invalid>\nNext.'),
            ('target-with-spaces', 'Label<https://example.invalid extra>\nNext.'),
            ('rule-with-text', 'Label\n____x\nNext.'),
            ('merged-lines', 'Label Next.')]:
        case('quoted-' + name, 'letter-match', text='Reviewed.' + header + body,
             expected='Reviewed.', html_letter=True, quote_suffixes=[suffix])
    case('quoted-missing-header', 'letter-match', text='Reviewed.', expected='Reviewed.',
         html_letter=True, quote_suffixes=[suffix])
    case('owner-keeps-target', 'letter-match', text='Reviewed.' + header + 'Label<https://example.invalid>\nNext.',
         expected='Reviewed.' + suffix, html_letter=True)

    # Recompute the bounded, filtered fragment independently in each adapter.
    def quoted(name, content, plain, observed, *, boundary='\n\n', **settings):
        source = {'subject': 'Topic', 'body': {'contentType': 'html', 'content': content}}
        prefix = 'Reviewed.' + boundary + mail_html.QUOTE_SEPARATOR + '\nFrom:\nSent:\nTo:\nSubject: Topic\n\n'
        case('quoted-' + name, 'quote-match', source=source, source_text=plain,
             text=prefix + observed, expected='Reviewed.', **settings)

    for name, content, marked in ordered_list_fixtures():
        quoted('ordered-' + name, content, marked, marked)
        case('quoted-ordered-' + name + '-candidates', 'quote-suffixes',
             source={'subject': 'Topic', 'body': {'contentType': 'html', 'content': content}},
             source_text=marked)
        quoted('ordered-' + name + '-missing-target', content,
               marked.replace('<mailto:cora@example.invalid>', ''),
               marked.replace('<mailto:cora@example.invalid>', ''))
    content, marked = ordered_list_fixtures()[0][1:]
    wrong = marked.replace('1. Seeds', '2. Seeds')
    quoted('ordered-wrong-number', content, wrong, wrong)
    for name, attrs in [('type-a', 'type="a"'), ('reversed', 'reversed'),
                         ('start-negative', 'start="-1"'), ('start-no', 'start="no"')]:
        quoted('ordered-unsupported-marked-' + name, content.replace('start="1"', attrs), marked, marked)

    items = ('<ul><li><p>White iris</p></li><li><p>Blue sage</p></li></ul>'
             '<div><a href="https://example.invalid/map">Map</a></div>')
    marked = '* White iris\n* Blue sage\nMap<https://example.invalid/map>'
    quoted('list-link-single-break', items, marked, marked, boundary='\n')
    quoted('list-link-blank-line', items, marked, marked)
    quoted('list-link-extra-text', items, marked, marked, boundary='\nExtra.\n')
    quoted('list-link-unmarked', items, marked, marked.replace('* ', ''))
    quoted('list-link-removed-target', items, marked, marked.replace('<https://example.invalid/map>', ''))
    for name, changed in [('moved', marked.replace('* White iris', 'White iris *')),
                          ('partial', marked.replace('* Blue', 'Blue')),
                          ('wrong-target', marked.replace('/map', '/other'))]:
        quoted('list-link-' + name, items, changed, changed, boundary='\n')
    quoted('list-link-ordered', items.replace('ul>', 'ol>'), marked, marked)
    nested = ('<ul/><li>Outside</li><ul><li/>After empty item'
              '<li data=x/><p><a href="https://example.invalid/map">Map</a></p><p>Details</p>'
              '<ol><li>Step</li></ol></li><li>End</li></ul>')
    case('quoted-list-item-boundaries', 'quote-suffixes',
         source={'subject': 'Topic', 'body': {'contentType': 'html', 'content': nested}},
         source_text='Outside\nAfter empty item\n* Map<https://example.invalid/map>\nDetails\nStep\n* End')

    flowers = '<ul><li>White iris</li><li>Blue sage</li></ul>'
    quoted('list-no-links', flowers, 'White iris\nBlue sage', '* White iris\n* Blue sage')
    quoted('list-no-links-partial', flowers, 'White iris\nBlue sage', '* White iris\nBlue sage')
    target = 'https://example.invalid/seed'
    url = 'https://example.invalid/iris'
    split = f'<a href="{target}"></a><a href="{url}">{url}</a>'
    quoted('list-split-prefix', f'<ul><li>{split}</li></ul>', url, f'* <{target}> {url}')
    quoted('list-split-moved-marker', f'<ul><li>{split}</li></ul>', url, f'<{target}> * {url}')
    # Compare bytes too. Quote matching ignores the blank lines from standalone spacers.
    spaced = ('<div>Guide</div><ul><li>&nbsp;<span>X</span></li>'
              f'<li>&nbsp;{split}</li><li><a href="https://example.invalid/map">Map</a></li></ul>')
    case('quoted-list-spacer-marker-prefix-order', 'quote-suffixes',
         source={'subject': 'Topic', 'body': {'contentType': 'html', 'content': spaced}},
         source_text='Different plain alternative.')
    # A retained split prefix still requires the attached map target, even if the plain source omits it.
    missing_map = f'Guide\n* X\n* <{target}> {url}\n* Map'
    quoted('list-split-missing-attached-target', spaced, missing_map, missing_map)

    label = '<a href="HTTPS://example.invalid">Label</a><hr>Next.'
    for name, text in [('attached', 'Label<HTTPS://example.invalid>\n\n____\n\nNext.'),
                       ('detached', 'Label <HTTPS://example.invalid>\nNext.'),
                       ('rewritten', 'Label<https://safelinks.example.invalid/redirect>\nNext.'),
                       ('relocated', 'Label\nNext.<HTTPS://example.invalid>')]:
        quoted(name, label, 'Label\nNext.', text)
    doc = '<https://example.invalid/Doc?a=1&b=2>'
    mail = '<mailto:a@example.invalid>'
    links = ('<A title="a>b" HREF="https://example.invalid/Doc?a=1&amp;b=2"><b>Doc</b></A> '
             '<a href=mailto:a@example.invalid>Contact</a><br>Visit our site')
    projected = f'Doc{doc} Contact{mail}\nVisit our site'
    for name, text in [('multiple', projected), ('labels', 'Doc Contact\nVisit our site'),
                       ('swapped', f'Doc{mail} Contact{doc}\nVisit our site'),
                       ('path-case', projected.replace('/Doc', '/doc')),
                       ('query', projected.replace('&b=2', '&b=3')),
                       ('extra', projected + doc), ('duplicate', projected.replace(mail, mail + mail)),
                       ('per-char', projected.replace('Visit', 'V<https://a.invalid>i<https://b.invalid>sit'))]:
        quoted(name, links, 'Different plain alternative.', text)
    wrong = projected.replace(doc, '<https://other.invalid>')
    quoted('plain-conflict', links, wrong, wrong)
    quoted('plain-unlinked', 'Visit our site', 'Visit our site' + doc, 'Visit our site' + doc)
    for name, content in [('filtered', '<a href="java&#115;cript:x">Label</a>'),
                          ('hidden', '<script><a href="https://example.invalid">X</a></script>Label'),
                          ('attribute', '<div title="href=https://example.invalid">Label</div>'),
                          ('empty-anchor', 'Label<a href="https://example.invalid"></a>'),
                          ('self-closing', '<a href="https://example.invalid"/>Label</a>'),
                          ('duplicate-href', '<a href="https://example.invalid" href="https://other.invalid">Label</a>'),
                          ('unsupported', '<a href="ftp://example.invalid">Label</a>')]:
        target = '<ftp://example.invalid>' if name == 'unsupported' else '<https://example.invalid>'
        quoted(name, content, 'Label', 'Label' + target)
    custom_tag = '<a href="https://example.invalid">La</a-b>bel</a>'
    quoted('custom-end-tag', custom_tag, 'Label', 'Label<https://example.invalid>')
    quoted('premature-end', custom_tag, 'Label', 'La<https://example.invalid>bel')
    quoted('visible-url', '<a href="http://example.invalid">http://example.invalid</a> '
           '<a href="mail&#116;o&colon;a@example.invalid">Contact</a>', 'Different plain alternative.',
           'http://example.invalid Contact' + mail)

    target = 'https://www.example.org/Atlas'
    url = 'https://example.org/Atlas'
    empty = f'<a href="{target}"></a>'
    linked = f'<a href="{url}">{url}</a>'
    pair = empty + linked
    prefix = f'<{target}> {url}'
    quoted('split-equal', f'<a href="{url}"></a>' + linked, url, f'<{url}> {url}')
    quoted('split-different', 'Index: ' + pair, 'Index: ' + url, 'Index: ' + prefix)
    quoted('split-after-non-space', 'Index:' + pair, 'Index:' + url, 'Index:' + prefix)
    quoted('split-self-closing', f'<a href="{target}"/>' + linked, prefix, prefix)
    # Compare exact suffixes to expose stale empty anchors and blank-line differences.
    for name, content in [
            ('two-empty-anchors', '<a href="https://other.example.org/Atlas"></a>' + pair),
            ('spacer', f'<div><a href="{target}">{url}</a></div><div>&nbsp;</div><div>{pair}</div>')]:
        case('quoted-split-' + name, 'quote-suffixes',
             source={'subject': 'Topic', 'body': {'contentType': 'html', 'content': content}},
             source_text='Different plain alternative.')

    path = 'docs/paper1_2000.pdf'
    paper = f'<a href="{path}" id="sample-link">Example Journal</a> 1 (2000) 1--2.'
    citation = paper + '<br><a href="https://example.org/Index">Index</a>'
    readback = f'Example Journal<{path}> 1 (2000) 1--2.\nIndex<https://example.org/Index>'
    for name, text in [('attached', readback), ('altered', readback.replace('paper1', 'paper2')),
                       ('moved', readback.replace(f'<{path}> 1', f' 1<{path}>')),
                       ('missing', readback.replace(f'<{path}>', ''))]:
        quoted('relative-' + name, citation, readback, text)
    # Isolate the plain-source check from any absolute target on another line.
    conflict = 'Example Journal<docs/paper2_2000.pdf> 1 (2000) 1--2.'
    quoted('relative-plain-conflict', paper, conflict, conflict)
    for name, text in [('email', 'Author <name@example.org>'), ('less-than', 'A < B')]:
        quoted('relative-' + name, 'Different HTML.', text, text)
    bare = '<a href="file">Doc</a> here'
    for name, content, text in [
            ('visible-prose', '<ul><li>item one</li></ul><p>use vector&lt;int&gt; here</p>',
             '* item one\nuse vector<int> here'),
            ('file', bare, 'Doc<file> here'),
            ('file-altered', bare, 'Doc<file2> here'),
            ('file-unlinked', 'Doc here', 'Doc<file> here'),
            ('file-after-prose', 'vector&lt;int&gt; Doc here', 'vector<int> Doc<file> here'),
            ('visible-scheme', '<ul><li>Doc&lt;https://example.invalid/guide&gt;</li></ul>',
             '* Doc<https://example.invalid/guide>'),
            ('altered-scheme', '<ul><li>Doc&lt;https://example.invalid/guide&gt;</li></ul>',
             '* Doc<https://example.invalid/other>')]:
        quoted('relative-' + name, content, text, text)
    for name, href in [
            ('root-path', '/papers/x.pdf'), ('path-query', 'docs/x.pdf?dl=1'),
            ('query', '?q=1'), ('network-path', '//cdn.example.org/x'),
            ('unicode', 'docs/λ.pdf'), ('colon', 'docs/a:b'), ('fragment', 'docs/x.pdf#p2')]:
        content = f'<p>See <a href="{href}">Doc</a> now</p>'
        text = f'See Doc<{href}> now'
        quoted('relative-plain-' + name, content, text, text)
    for name, href in [('network-path', '//cdn.example.org/x'), ('query', '?q=1')]:
        content = f'<a href="https://example.org/A">A</a> and <a href="{href}">X</a>'
        text = 'A<https://example.org/A> and X'
        quoted('relative-' + name, content, text, text)
    content = ('<a href="../Papers/Doc%20One.pdf">Doc</a> <a href="#x">Section</a> '
               '<a href="data:text/plain,x">Data</a> <a href="javascript:x">Script</a>')
    case('quoted-relative-path-and-fragment', 'quote-suffixes',
         source={'subject': 'Topic', 'body': {'contentType': 'html', 'content': content}},
         source_text='Different plain alternative.')

    for limit in (0, 64, mail_html.DEFAULT_MAX_QUOTED_HTML_BYTES):
        quoted(f'cap-{limit}-original', links, projected, projected, max_quoted_html_bytes=limit)
        quoted(f'cap-{limit}-changed', links, projected, wrong, max_quoted_html_bytes=limit)

    multiline = mail_html.quote_suffixes({
        'from': {'emailAddress': {'name': 'Source\nSubject: Early', 'address': 'source@example.invalid'}},
        'subject': 'Topic', 'body': {'contentType': 'html', 'content': 'Label<hr>Next.'}}, 'Label\nNext.')
    case('quoted-multiline-field', 'letter-match',
         text='Reviewed.' + multiline[0].replace('Topic', 'Topic<https://example.invalid>'),
         expected='Reviewed.', html_letter=True, quote_suffixes=multiline)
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
    for tag in sorted(mail_html._RAW_TEXT - {'plaintext'}):
        case('fragment-raw-' + tag, 'fragment',
             text=f'<{tag}>hidden <img src=x onerror=bad> <!--></{tag}><p>Keep</p>')
        case('fragment-raw-unclosed-' + tag, 'fragment', text=f'Keep<{tag}>unterminated <p>hidden</p>')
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
