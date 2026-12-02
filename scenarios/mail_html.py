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
                                              display_timezone=zone))
        if case['op'] == 'reply':
            return list(mail_html.reply_bodies(value['body'], value['source'], value['source_text'], style, zone))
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
        ('empty', ''), ('leading-blank', '\n\nText'), ('spaces', 'One  two\n\tthree')]:
        case('render-' + name, 'render', text=text)
    custom = 'font-family:Calibri,Helvetica,sans-serif; font-size:14pt; color:rgb(1,2,255)'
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
    case('fragment-head-string', 'fragment', text='<html><head><script>"</head>"</script></head><body><p>Body</p></body></html>')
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
