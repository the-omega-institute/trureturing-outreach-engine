"""Synthetic Graph/MIME coverage of presentation, review binding and owner edits."""
import copy
from html import escape
import io
import json
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from managed import mailbox
from managed.draft_status import _present, owner_edit
from managed.delivery import _verify_owned_draft
from managed.mail_html import (DEFAULT_HTML_STYLE, QUOTE_SEPARATOR, html_fragment,
                               render_body, reply_bodies, reviewed_html, reviewed_text,
                               format_sent, validate_style, DISPLAY_OFFSETS, normalize_html_text,
                               HTML_FORMAT_HEADER, HTML_LETTER, HTML_QUOTED, mail_settings,
                               DEFAULT_MAX_QUOTED_HTML_BYTES, draft_bodies, letter_matches, quote_suffixes)
from managed.queue import GateError, digest
from test_reply_threading import DraftGraph, exchange_text


def plain_quote_matches(fragment, plain):
    """Make the plain source agree with the readback, even for altered targets."""
    suffixes = quote_suffixes({'body': {'contentType': 'html', 'content': fragment}}, plain)
    return letter_matches('Letter' + suffixes[0], 'Letter', html_letter=True, quote_suffixes=suffixes)


class MailHTMLTests(unittest.TestCase):
    def setUp(self):
        self.packet = json.loads((Path(__file__).parent / 'fixtures/letter.json').read_text())
        self.packet.update(kind='reply', thread_id='thread', latest_inbound_message_id='<in>')
        self.graph = DraftGraph(self.packet)
        self.box = mailbox.GraphMailbox(self.graph, {'account': self.packet['sender']})

    def test_render_paragraphs_breaks_escaping_urls_and_unicode(self):
        text = 'α < β & "quotes"\nλ → ∞\r\n \t\nhttps://example.invalid/a?q=1&b=2\n\n終わり 🙂\n'
        div = '<div style="' + DEFAULT_HTML_STYLE + '">'
        self.assertEqual(render_body(text),
                         div + 'α &lt; β &amp; &quot;quotes&quot;<br>λ → ∞</div>'
                         + div + '<br></div>'
                         + div + 'https://example.invalid/a?q=1&amp;b=2</div>'
                         + div + '<br></div>' + div + '終わり 🙂</div>')
        self.assertNotIn('<a ', render_body(text))
        self.assertIn('&#x27;', render_body("it's"))

    def test_style_validation_is_bounded_and_rejects_injected_css(self):
        self.assertEqual(validate_style(DEFAULT_HTML_STYLE), DEFAULT_HTML_STYLE)
        custom = 'font-family:Calibri,Helvetica,sans-serif; font-size:14pt; color:rgb(1,2,255)'
        self.assertIn('style="' + custom + '"', render_body('text', custom))
        for value in (None, True, {}, '', DEFAULT_HTML_STYLE + '; background:url(x)',
                      DEFAULT_HTML_STYLE.replace('12pt', '99pt'),
                      DEFAULT_HTML_STYLE.replace('0,0,0', '256,0,0'),
                      DEFAULT_HTML_STYLE.replace('Aptos,', 'Aptos\" onclick=\"x,'),
                      DEFAULT_HTML_STYLE + '\n'):
            with self.subTest(value=value), self.assertRaisesRegex(GateError, 'mail.html_style'):
                mailbox.GraphMailbox(self.graph, {'account': self.packet['sender'], 'html_style': value})

    def test_fragment_keeps_raw_body_markup_and_entities_but_drops_comments(self):
        fragment = '<!-- <body>literal</body> --><div data-x="a>b">&amp; λ</div><script>"<body>"</script>'
        source = '<HTML lang="en"><head><style>.a{color:red}</style></head><BODY class="source">' + fragment + '</BODY></HTML>'
        safe = '<div data-x="a>b">&amp; λ</div>'
        self.assertEqual(html_fragment(source), safe)
        self.assertEqual(html_fragment(fragment), safe)

    def test_owner_draft_contains_only_letter_and_keeps_threading_headers(self):
        receipt = self.box.save_draft(self.packet, 'owner-draft')
        mime = self.graph.mimes[-1]
        plain = mime.get_body(preferencelist=('plain',)).get_content().replace('\r\n', '\n')
        html = mime.get_body(preferencelist=('html',)).get_content().replace('\r\n', '\n')
        self.assertEqual(plain, self.packet['body'].rstrip('\n') + '\n')
        self.assertEqual(html, render_body(self.packet['body']) + '\n')
        self.assertNotIn('appendonsend', html)
        self.assertNotIn('divRplyFwdMsg', html)
        self.assertEqual(mime['In-Reply-To'], '<in>')
        self.assertEqual(mime['References'], '<in>')
        self.assertEqual(mime['Thread-Topic'], 'Original topic')
        self.assertEqual(mime['X-Outreach-Attempt'], 'owner-draft')
        import base64
        self.assertEqual(base64.b64decode(str(mime['Thread-Index']))[:-5],
                         base64.b64decode(self.graph.index))
        self.assertEqual(receipt['content_hash'], digest(self.packet))
        self.assertEqual(self.graph.html_reads, [False])
        self.assertFalse(any(call[0].endswith('/send') for call in self.graph.calls))

    def test_create_draft_requires_explicit_quote_choice(self):
        with self.assertRaises(TypeError):
            self.box.create_draft(self.packet, 'missing-choice')
        self.assertEqual(self.graph.calls, [])

    def test_engine_reply_alternatives_match_exact_outlook_block(self):
        fragment = '<table data-x="a>b"><tr><td style="color:red">Exact &amp; λ<br>Second source line.</td></tr></table>'
        self.graph.inbound_html = '<html><head><title>Hidden</title></head><body>' + fragment + '<!-- original --></body></html>'
        self.graph.inbound['body']['content'] = 'Exact & λ\nSecond source line.'
        self.graph.inbound['from']['emailAddress']['name'] = 'Professor <Example>'
        self.graph.inbound['ccRecipients'] = [{'emailAddress': {'address': 'copy@example.invalid'}}]
        self.graph.inbound['sentDateTime'] = '2026-12-01T00:58:59Z'
        self.graph.inbound['toRecipients'][0]['emailAddress']['name'] = 'Owner'
        self.box.submit(self.packet, 'same-attempt')
        mime = self.graph.mimes[-1]
        alternatives = [p for p in mime.walk() if p.get_content_type() == 'multipart/alternative']
        self.assertEqual(len(alternatives), 1)
        self.assertEqual([p.get_content_type() for p in alternatives[0].iter_parts()], ['text/plain', 'text/html'])
        plain = mime.get_body(preferencelist=('plain',)).get_content().replace('\r\n', '\n')
        html = mime.get_body(preferencelist=('html',)).get_content().replace('\r\n', '\n')
        self.assertTrue(plain.startswith(self.packet['body']))
        self.assertEqual(plain, self.packet['body'] + '\n\n' + QUOTE_SEPARATOR
                         + '\nFrom: Professor <Example> <author@example.invalid>'
                         + '\nSent: Tuesday, December 1, 2026 8:58 AM\nTo: Owner <sender@example.invalid>'
                         + '\nCc: copy@example.invalid\nSubject: Original topic\n\nExact & λ\nSecond source line.\n')
        self.assertEqual(html, render_body(self.packet['body'])
                         + '<div id="appendonsend"></div><hr tabindex="-1" style="display:inline-block; width:98%">'
                         + '<div id="divRplyFwdMsg" dir="ltr"><font face="Calibri, sans-serif" color="#000000" style="font-size:11pt">'
                         + '<b>From:</b> Professor &lt;Example&gt; &lt;author@example.invalid&gt;<br>'
                         + '<b>Sent:</b> Tuesday, December 1, 2026 8:58 AM<br>'
                         + '<b>To:</b> Owner &lt;sender@example.invalid&gt;<br><b>Cc:</b> copy@example.invalid<br>'
                         + '<b>Subject:</b> Original topic</font> <div>&nbsp;</div></div><div>' + fragment + '</div>\n')
        self.assertEqual(mime['In-Reply-To'], '<in>')
        self.assertEqual(mime['References'], '<in>')
        self.assertEqual(mime['X-Outreach-Attempt'], 'same-attempt')
        self.assertIsNotNone(mime['Thread-Index'])
        self.assertEqual(self.box.lookup(self.packet, 'same-attempt').content_hash, digest(self.packet))
        self.assertEqual(self.graph.html_reads, [True])
        self.assertEqual(len(list(mime.iter_attachments())), len(self.packet['attachments']))

    def test_engine_tracked_reply_omits_cc_when_empty_and_calls_boundary(self):
        before_send = Mock()
        self.box.submit_tracked(self.packet, 'tracked', before_send)
        before_send.assert_called_once_with('draft-1')
        mime = self.graph.mimes[-1]
        plain = mime.get_body(preferencelist=('plain',)).get_content()
        html = mime.get_body(preferencelist=('html',)).get_content()
        self.assertNotIn('Cc:', plain)
        self.assertNotIn('<b>Cc:</b>', html)
        self.assertIn('Sent: Sunday, November 1, 2026 1:00 PM', plain)
        self.assertIn('<b>Subject:</b> Original topic</font> <div>&nbsp;</div></div><div>', html)
        self.assertEqual(self.graph.html_reads, [True])

    def test_display_timezone_validation_and_sent_formatting(self):
        for zone in (None, True, 480, {}, '', 'UTC', 'asia/singapore', 'Asia/Singapore\n',
                     'America/New_York', 'Europe/London', 'Etc/GMT+13', 'Etc/GMT-15', 'Etc/GMT+01'):
            with self.subTest(zone=zone), self.assertRaisesRegex(GateError, 'mail.display_timezone'):
                mailbox.GraphMailbox(self.graph, {'account': self.packet['sender'], 'display_timezone': zone})
        for zone in DISPLAY_OFFSETS:
            self.assertEqual(mailbox.GraphMailbox(self.graph, {'display_timezone': zone}).display_timezone, zone)
        for stamp, expected in [
            ('2026-12-01T00:58:59Z', 'Tuesday, December 1, 2026 8:58 AM'),
            ('2026-12-01T04:00:00Z', 'Tuesday, December 1, 2026 12:00 PM'),
            ('2026-12-01T16:00:00Z', 'Wednesday, December 2, 2026 12:00 AM'),
            ('2026-12-01T00:58:59.9999999+01:00', 'Tuesday, December 1, 2026 7:58 AM')]:
            with self.subTest(stamp=stamp):
                self.assertEqual(format_sent(stamp), expected)
        self.assertEqual(format_sent('2026-12-01T00:58:00Z', 'Etc/GMT+5'),
                         'Monday, November 30, 2026 7:58 PM')
        self.box = mailbox.GraphMailbox(self.graph, {'account': self.packet['sender'], 'display_timezone': 'Etc/UTC'})
        self.box.submit(self.packet, 'utc')
        self.assertIn('Sunday, November 1, 2026 5:00 AM',
                      self.graph.mimes[-1].get_body(preferencelist=('html',)).get_content())

    def test_render_has_no_trailing_empty_paragraph(self):
        expected = render_body('Letter.')
        for ending in ('\n', '\n\n', '\n \t\n', '\n\n \t\n \t'):
            self.assertEqual(render_body('Letter.' + ending), expected)
            source = {'body': {'contentType': 'html', 'content': '<p>Source.</p>'}}
            _, html = reply_bodies('Letter.' + ending, source, 'Source.')
            self.assertTrue(html.startswith(expected + '<div id="appendonsend"></div>'))

    def test_new_message_posts_only_rendered_html(self):
        packet = {**self.packet, 'kind': 'firstcontact', 'attachments': []}
        graph = Mock()
        graph.pages.return_value = []
        calls = []
        def request(path, method='GET', body=None):
            calls.append((path, method, body))
            if method == 'POST':
                self.assertEqual(body['body'], {'contentType': 'HTML', 'content': render_body(packet['body'])})
                self.assertEqual(body['internetMessageHeaders'], [{'name': 'x-outreach-attempt', 'value': 'new-attempt'},
                                                               {'name': HTML_FORMAT_HEADER, 'value': HTML_LETTER}])
                return {'id': 'new'}
            return {**calls[0][2], 'id': 'new', 'body': {'contentType': 'text', 'content': exchange_text(calls[0][2]['body']['content'])}, 'isDraft': True}
        graph.request.side_effect = request
        box = mailbox.GraphMailbox(graph, {'account': packet['sender']})
        receipt = box.save_draft(packet, 'new-attempt')
        self.assertEqual(receipt['content_hash'], digest(packet))
        self.assertNotIn('divRplyFwdMsg', calls[0][2]['body']['content'])
        graph.mime.assert_not_called()

    def test_legacy_and_owner_drafts_keep_packet_hashes_and_edits_are_detected(self):
        original = copy.deepcopy(self.packet)
        legacy = self.graph.strand('legacy', wrong=False)
        self.assertTrue(self.box.matches(legacy, self.packet))
        self.graph.drafts.clear()
        receipt = self.box.save_draft(self.packet, 'current')
        draft = self.graph.drafts[receipt['remote_id']]
        self.box.own_draft(draft, self.packet, 'current')
        self.assertEqual(self.packet, original)
        self.assertEqual(receipt['content_hash'], digest(original))
        status = _present(draft, self.packet, receipt, None)
        self.assertFalse(status['owner_edited'])
        sent = {**draft, 'isDraft': False, 'sentDateTime': '2033-05-18T03:33:20Z'}
        self.assertIsNone(owner_edit(self.packet, sent))
        self.graph.sent[draft['id']] = sent
        self.graph.drafts.clear()
        self.assertEqual(self.box.lookup(self.packet, 'current').content_hash, digest(original))
        draft['body']['content'] = draft['body']['content'].replace('2 + 3 = 5', '2 + 3 = 6')
        self.assertFalse(self.box.matches(draft, self.packet))
        self.assertTrue(_present(draft, self.packet, receipt, None)['owner_edited'])
        self.assertIsNotNone(owner_edit(self.packet, {**draft, 'sentDateTime': sent['sentDateTime']}))
        with self.assertRaisesRegex(GateError, 'preserve'):
            self.box.own_draft(draft, self.packet, 'current')

    def test_owner_pasted_old_email_is_an_edit_and_cannot_be_replaced(self):
        receipt = self.box.save_draft(self.packet, 'owner')
        draft = self.graph.drafts[receipt['remote_id']]
        for ending in ('\n\n________________________________\nFrom: Example\nSent: date\nTo: Owner\nOld.',
                       '\n\nFrom: Example\nSent: date\nTo: Owner\nOld.'):
            changed = copy.deepcopy(draft)
            changed['body']['content'] += ending
            self.assertFalse(self.box.matches(changed, self.packet))
            self.assertTrue(_present(changed, self.packet, receipt, None)['owner_edited'])
            with self.assertRaisesRegex(GateError, 'Owner edited'):
                _verify_owned_draft(self.box, changed, self.packet, receipt)
            changed['body'] = {'contentType': 'html', 'content': render_body(changed['body']['content'])}
            self.assertTrue(_present(changed, self.packet, receipt, None)['owner_edited'])

    def test_reviewed_email_headers_are_full_letter_content(self):
        self.packet['body'] += '\n\n________________________________\nFrom: Example\nSent: date\nTo: Owner\nReviewed example.'
        receipt = self.box.save_draft(self.packet, 'headers')
        draft = self.graph.drafts.pop(receipt['remote_id'])
        self.assertTrue(self.box.matches(draft, self.packet))
        self.assertFalse(_present(draft, self.packet, receipt, None)['owner_edited'])
        self.box.submit(self.packet, 'engine-headers')
        self.assertEqual(self.box.lookup(self.packet, 'engine-headers').content_hash, digest(self.packet))
        sent = self.graph.sent[next(iter(self.graph.sent))]
        sent['body']['content'] += '\nFrom: Unrelated\nSent: date\nTo: Someone\nOther source.'
        self.assertFalse(self.box.matches(sent, self.packet))

    def test_whitespace_survives_exchange_projection_owner_save_and_engine_readback(self):
        text = '  Indented  formula: x < y & z 🙂  \n\tα   =   β\n\n\n \t\nAfter.\n' + 'long & < 🙂 ' * 1500
        self.packet['body'] = text
        before = copy.deepcopy(self.packet)
        html = render_body(text)
        self.assertIn('&nbsp;&nbsp;Indented&nbsp;&nbsp;formula:', html)
        self.assertIn('<br>' + '&nbsp;' * 8 + 'α&nbsp;&nbsp;&nbsp;=', html)
        self.assertEqual(html.count('<br></div>'), 3)
        receipt = self.box.save_draft(self.packet, 'spaces')
        draft = self.graph.drafts[receipt['remote_id']]
        self.assertNotEqual(draft['body']['content'], text)
        self.assertEqual(normalize_html_text(draft['body']['content']), normalize_html_text(text))
        self.assertFalse(_present(draft, self.packet, receipt, None)['owner_edited'])
        self.assertEqual(self.box.save_draft(self.packet, 'spaces', recovery=True), receipt)
        self.graph.drafts.clear()
        self.box.submit(self.packet, 'spaces-engine')
        # A fresh adapter must recompute the exact source suffix at recovery.
        fresh = mailbox.GraphMailbox(self.graph, self.box.settings)
        self.assertEqual(fresh.lookup(self.packet, 'spaces-engine').content_hash, digest(before))
        self.assertEqual(self.packet, before)
        legacy = self.graph.message('legacy', 'legacy')
        legacy['body']['content'] = normalize_html_text(text)
        self.assertFalse(self.box.matches(legacy, self.packet))

    def test_exchange_empty_paragraph_projects_to_one_blank_line(self):
        for tag in ('div', 'p'):
            with self.subTest(tag=tag):
                self.assertEqual(exchange_text(f'<{tag}>A</{tag}><div><br></div><{tag}>B</{tag}>'),
                                 'A\n\nB')
        self.assertEqual(exchange_text(render_body('A\nB')), 'A\nB')
        self.assertEqual(normalize_html_text('A\n\n\n\nB'), 'A\n\nB')

    def test_owner_paragraph_merge_and_split_preserve_the_draft(self):
        for name, reviewed, edited in [('merge', 'A\n\nB', 'A\nB'), ('split', 'A\nB', 'A\n\nB')]:
            with self.subTest(name=name):
                self.packet['body'] = reviewed
                graph = DraftGraph(self.packet)
                box = mailbox.GraphMailbox(graph, self.box.settings)
                receipt = box.save_draft(self.packet, name)
                draft = graph.drafts[receipt['remote_id']]
                self.assertTrue(box.matches(draft, self.packet))
                draft['body']['content'] = edited
                self.assertFalse(box.matches(draft, self.packet))
                self.assertTrue(_present(draft, self.packet, receipt, None)['owner_edited'])
                with self.assertRaisesRegex(GateError, 'Owner edited'):
                    _verify_owned_draft(box, draft, self.packet, receipt)
                self.assertIn(draft['id'], graph.drafts)
                self.assertFalse(any(method == 'DELETE' for _, method, _ in graph.calls))

    def test_legacy_plain_text_comparison_keeps_blank_runs_and_indentation(self):
        self.assertTrue(letter_matches('  A\r\n\r\nB\r\n', '  A\n\nB'))
        for actual in ('A\n\nB', '  A\nB', '  A\n\n\nB'):
            self.assertFalse(letter_matches(actual, '  A\n\nB'))

    def test_any_failed_readback_discards_only_the_created_draft_and_retry_succeeds(self):
        for attachments in ([], self.packet['attachments']):
            with self.subTest(attachments=bool(attachments)):
                self.packet['attachments'] = attachments
                graph = DraftGraph(self.packet)
                box = mailbox.GraphMailbox(graph, self.box.settings)
                original = graph.mime
                def corrupt(path, content):
                    result = original(path, content)
                    graph.drafts[result['id']]['body']['content'] += '\nCorrupted.'
                    return result
                with patch.object(graph, 'mime', side_effect=corrupt):
                    with self.assertRaisesRegex(GateError, 'Created draft differs'):
                        box.create_draft(self.packet, 'bad', quote_source=False)
                self.assertEqual(graph.drafts, {})
                self.assertTrue(any(method == 'DELETE' for _, method, _ in graph.calls))
                self.assertTrue(box.create_draft(self.packet, 'retry', quote_source=False)['isDraft'])

    def test_source_fragment_removes_active_content_urls_and_cid_images(self):
        content = ('<html><head><style>div{color:red}</style><meta charset="x"><body>'
                   '<style>p{display:none}</style><script>bad()</script><link href="x"><base href="x">'
                   '<p onclick="bad()" ONload=bad data-safe="a>b">Keep &amp; 🙂</p>'
                   '<a href="java&#x73;cript:bad()">Visible</a><a href="https://example.invalid">Safe</a>'
                   '<img src="CID:image" alt="missing"><img src="https://example.invalid/image" onerror="bad()">'
                   '</body></html>')
        self.assertEqual(html_fragment(content),
                         '<p data-safe="a>b">Keep &amp; 🙂</p><a>Visible</a>'
                         '<a href="https://example.invalid">Safe</a><img src="https://example.invalid/image">')

    def test_fragment_tokenizer_handles_html5_comments_and_malformed_markup(self):
        for content, expected in [
                ('<!--><script>bad()</script>--><p>Keep</p>', '--><p>Keep</p>'),
                ('<!---><style>div{display:none}</style>--><p>Keep</p>', '--><p>Keep</p>'),
                ('<!-- hidden --!><script>bad()</script><p>Keep</p>', '<p>Keep</p>'),
                ('A<!-- unterminated <script>bad()</script>', 'A'),
                ('A<!-- outer <!-- nested -->B<!-- tail -->C', 'ABC'),
                ('A<!x><?x></ x>B', 'AB'),
                ('A<?unterminated <p>hidden</p>', 'Ahidden</p>'),
                ('<script a="><x</script>', '&lt;script a=">&lt;x'),
                ('<p a="unterminated><script>bad()</script>', '&lt;p a="unterminated>'),
                ('<p data-x="a>b <x>" onclick="bad()">Keep</p>', '<p data-x="a>b <x>">Keep</p>'),
                ("<p data-x='a>b' ONLOAD=x><a href=javascript:x>Link</a></p>", "<p data-x='a>b'><a>Link</a></p>"),
                ('<p/onload=x><img/src=cid:x>Keep</p>', '<p>Keep</p>'),
                ('<s onload="x"cript>bad()</script><p>Keep</p>', '&lt;s onload="x"cript>bad()<p>Keep</p>'),
                ('<p a=<script>bad()</script>>Keep</p>', '&lt;p a=>Keep</p>'),
                ('<<p>Keep</p><3 < p> <p', '&lt;<p>Keep</p>&lt;3 &lt; p> &lt;p'),
                ('<script><script>bad()</script><p>Keep</p></script>', '<p>Keep</p>'),
                ('<style><!-->hidden <script>bad()</script></style><p>Keep</p>', '<p>Keep</p>'),
                ('<script/>hidden</SCRIPT ><p>Keep</p>', '<p>Keep</p>'),
                ('<script>bad()</scripture><p>hidden</p>', ''),
                ('<plaintext>hidden</plaintext><p>hidden</p>', '')]:
            with self.subTest(content=content):
                self.assertEqual(html_fragment(content), expected)
        for tag in ('script', 'style', 'textarea', 'title', 'xmp', 'iframe', 'noembed', 'noframes', 'noscript'):
            with self.subTest(tag=tag):
                self.assertEqual(html_fragment(f'<{tag}>hidden <img src=x onerror=bad> <!--></{tag}><p>Keep</p>'),
                                 '<p>Keep</p>')
                self.assertEqual(html_fragment(f'Keep<{tag}>unterminated <p>hidden</p>'), 'Keep')

    def test_engine_readback_recomputes_the_rendered_sanitized_quote(self):
        self.graph.inbound_html = '<head><style>global</style><body><p>Visible &amp; 🙂</p><script>hidden</script></body>'
        self.graph.inbound['body']['content'] = 'The source projection differs from the filtered fragment.'
        self.box.submit(self.packet, 'filtered-source')
        fresh = mailbox.GraphMailbox(self.graph, self.box.settings)
        self.assertEqual(fresh.lookup(self.packet, 'filtered-source').content_hash, digest(self.packet))
        self.assertIn('Visible &amp; 🙂', self.graph.mimes[-1].get_body(preferencelist=('html',)).get_content())

    def test_exchange_quote_projection_at_creation_and_recovery(self):
        self.packet['body'] = 'Reviewed word.\n\nSecond paragraph.'
        self.graph.inbound['body']['content'] = 'Different plain alternative.'
        self.graph.inbound_html = (
            '<div>Quoted word.</div><hr>'
            '<div><a href="mailto:sender@example.invalid">Contact</a> '
            '<a href="http://old.example.invalid">www.example.invalid</a></div>'
            '<div><a href="https://notice.example.invalid/LearnAboutSenderIdentification">'
            'Safety notice</a></div>')
        draft = self.box.create_draft(self.packet, 'projected', quote_source=True)
        text = draft['body']['content']
        self.assertIn(QUOTE_SEPARATOR + '\nFrom: author@example.invalid\nSent:', text)
        self.assertIn('Quoted word.\n\n' + QUOTE_SEPARATOR + '\n\n'
                      'Contact<mailto:sender@example.invalid> www.example.invalid<http://old.example.invalid>\n\n'
                      'Safety notice<https://notice.example.invalid/LearnAboutSenderIdentification>', text)
        fresh = mailbox.GraphMailbox(self.graph, self.box.settings)
        self.assertTrue(fresh.matches(draft, self.packet))
        for original, change in [
                ('Reviewed', 'Edited'), ('Reviewed', 'Reviewed<https://other.invalid>'),
                ('word.\n\nSecond', 'word.\nSecond'), (QUOTE_SEPARATOR, '___'),
                (QUOTE_SEPARATOR + '\n', ''), ('From: author', 'From: other'),
                ('Sent: Sunday', 'Sent: Monday'), ('To: sender', 'To: other'),
                ('Subject: Original topic', 'Subject: Original topic<https://other.invalid>'),
                ('Quoted', 'Changed'), ('Contact', 'Changed'),
                ('mailto:sender', 'mailto:other'), ('http://old.', 'http://new.'),
                ('Quoted word.', 'Quoted word.<https://notice.example.invalid>'),
                ('Quoted', 'Q<https://a.invalid>u<https://b.invalid>oted'),
                ('Contact<', 'Contact <'),
                ('Safety notice', 'Safety notice!')]:
            with self.subTest(original=original, change=change):
                self.assertIn(original, text)
                draft['body']['content'] = text.replace(original, change, 1)
                self.assertFalse(fresh.matches(draft, self.packet))

    def test_exchange_list_and_link_at_creation_and_recovery(self):
        letter = 'The garden plan is ready.\n\nRegards,\nMira and Lane'
        self.packet['body'] = letter
        self.graph.inbound_html = (
            '<table><tr><td>Planting notes</td></tr></table>'
            '<ul><li><p>Water the beds.</p></li><li><p>Check the soil.</p></li></ul>'
            '<div><a href="https://example.invalid/map">Map</a></div>')
        projected = ('Planting notes\n\n  *   Water the beds.\n\n  *   Check the soil.\n\n'
                     'Map<https://example.invalid/map>')
        self.graph.inbound['body']['content'] = projected
        quote = (QUOTE_SEPARATOR + '\nFrom: author@example.invalid'
                 '\nSent: Sunday, November 1, 2026 1:00 PM\nTo: sender@example.invalid'
                 '\nSubject: Original topic\n\n' + projected)
        text = letter + '\n' + quote
        with patch('test_reply_threading.exchange_text', return_value=text):
            draft = self.box.create_draft(self.packet, 'list-and-link', quote_source=True)
        fresh = mailbox.GraphMailbox(self.graph, self.box.settings)
        self.assertEqual(fresh._quote_suffixes(draft, self.packet)[0], '\n\n' + quote)
        for boundary in ('\n', '\n\n', '\r\n', '\r\n\r\n'):
            with self.subTest(boundary=boundary):
                draft['body']['content'] = letter + boundary + quote
                self.assertTrue(fresh.matches(draft, self.packet))
        for changed in (letter, letter + quote, letter + '\nExtra line.\n' + quote,
                        text.replace('ready', 'late'), text.replace('\n\nRegards', '\nRegards'),
                        text.replace(QUOTE_SEPARATOR, '___'), text.replace('Planting', '* Planting'),
                        text.replace('*   Water', 'Water'), text.replace('soil', 'seeds'),
                        text.replace('<https://example.invalid/map>', ''),
                        text.replace('/map', '/other'), text.replace('Map<', 'Map <')):
            with self.subTest(changed=changed):
                draft['body']['content'] = changed
                self.assertFalse(fresh.matches(draft, self.packet))

    def test_list_markers_follow_spacers_and_precede_split_link_prefixes(self):
        target = 'https://example.invalid/seed'
        url = 'https://example.invalid/iris'
        fragment = ('<div>Guide</div><ul><li>&nbsp;<span>X</span></li>'
                    f'<li>&nbsp;<a href="{target}"></a><a href="{url}">{url}</a></li>'
                    '<li><a href="https://example.invalid/map">Map</a></li></ul>')
        prefix = f'<{target}> {url}'
        attached = 'Map<https://example.invalid/map>'
        marked = f'Guide\n* X\n* {prefix}\n* {attached}'
        self.assertTrue(plain_quote_matches(fragment, marked))
        self.assertFalse(plain_quote_matches(fragment, marked.replace(f'* <{target}>', f'<{target}> *')))
        # Matching ignores blank lines, so check the exact insertion and candidate order too.
        suffixes = quote_suffixes({'body': {'contentType': 'html', 'content': fragment}}, marked)
        self.assertEqual([s.partition('Guide\n')[2] for s in suffixes[1:]], [
            f'X\n{url}\nMap', f'X\n{url}\n{attached}', f'\nX\n\n{prefix}\n{attached}',
            f'* X\n* {url}\n* {attached}', f'\n* X\n\n* {prefix}\n* {attached}'])

    def test_list_markers_without_links_or_plain_markers(self):
        fragment = '<ul><li>White iris</li><li>Blue sage</li></ul>'
        plain = 'White iris\nBlue sage'
        suffixes = quote_suffixes({'body': {'contentType': 'html', 'content': fragment}}, plain)
        self.assertEqual(len(suffixes), 3)
        marked = 'Letter' + suffixes[0].replace(plain, '* White iris\n* Blue sage')
        self.assertTrue(letter_matches(marked, 'Letter', html_letter=True, quote_suffixes=suffixes))
        self.assertFalse(letter_matches(marked.replace('* Blue', 'Blue'), 'Letter',
                                        html_letter=True, quote_suffixes=suffixes))

    def test_ordered_list_fixture_projections_preserve_targets(self):
        from scenarios.mail_html import ordered_list_fixtures
        for name, fragment, marked in ordered_list_fixtures():
            with self.subTest(name=name):
                self.assertTrue(plain_quote_matches(fragment, marked))
                # Even a matching plain source cannot vouch for a removed target.
                self.assertFalse(plain_quote_matches(fragment, marked.replace('<mailto:cora@example.invalid>', '')))

    def test_ordered_list_requires_new_html_candidate_and_exact_numbers(self):
        from scenarios.mail_html import ordered_list_fixtures
        fragment, marked = ordered_list_fixtures()[0][1:]
        suffixes = quote_suffixes({'body': {'contentType': 'html', 'content': fragment}}, marked)
        actual = 'Letter' + suffixes[0]
        self.assertEqual(len(suffixes), 4)
        self.assertFalse(letter_matches(actual, 'Letter', html_letter=True, quote_suffixes=suffixes[:-1]))
        self.assertTrue(letter_matches(actual, 'Letter', html_letter=True, quote_suffixes=suffixes))
        for original, changed in [('1. Seeds', '2. Seeds'), ('2. Water', '3. Water'),
                                   ('1. Seeds', 'Seeds'), ('Seeds for', 'Seeds changed for')]:
            with self.subTest(changed=changed):
                self.assertFalse(plain_quote_matches(fragment, marked.replace(original, changed)))
        # Opening <p> breaks precede the marker; it shares the first visible line.
        self.assertIn('\n\n1. Seeds for the north bed.\n\n2. Water', suffixes[-1])

    def test_ordered_unsupported_shapes_invalidate_the_whole_list(self):
        for attrs, items in [
                ('type="a"', '<li>Seeds</li><li>Water</li>'),
                ('type="I"', '<li>Seeds</li><li>Water</li>'),
                ('reversed', '<li>Seeds</li><li>Water</li>'),
                ('start="-1"', '<li>Seeds</li><li>Water</li>'),
                ('start="1.5"', '<li>Seeds</li><li>Water</li>'),
                ('start="no"', '<li>Seeds</li><li>Water</li>'),
                ('start="1000000000"', '<li>Seeds</li><li>Water</li>'),
                ('', '<li value="1">Seeds</li><li>Water</li>'),
                ('', '<li>Seeds</li><li value="2">Water</li>'),
                ('', '<li type="a">Seeds</li><li>Water</li>'),
                ('', '<li>Seeds</li><li type="1">Water</li>'),
                ('', '<li>Seeds</li><li type="">Water</li>'),
                ('', '<li>Seeds</li><li type>Water</li>')]:
            with self.subTest(attrs=attrs, items=items):
                fragment = f'<ol {attrs}>' + items + '</ol><a href="mailto:cora@example.invalid">Cora</a>'
                suffixes = quote_suffixes({'body': {'contentType': 'html', 'content': fragment}}, 'Different.')
                self.assertEqual(len(suffixes), 3)
                self.assertFalse(plain_quote_matches(fragment, '1. Seeds\n2. Water\nCora<mailto:cora@example.invalid>'))

    def test_ordered_start_limit_applies_after_decimal_normalization(self):
        for start, first, second in [('999999999', 999999999, 1000000000),
                                      ('+000999999999', 999999999, 1000000000),
                                      ('0' * 8000 + '9', 9, 10), ('0' * 8000, 0, 1)]:
            with self.subTest(start_length=len(start)):
                fragment = f'<ol start="{start}"><li>Seeds</li><li>Water</li></ol>'
                fragment += '<a href="mailto:cora@example.invalid">Cora</a>'
                self.assertTrue(plain_quote_matches(fragment,
                    f'{first}. Seeds\n{second}. Water\nCora<mailto:cora@example.invalid>'))

    def test_long_ordered_start_with_many_items_has_linear_candidate_size(self):
        sizes = []
        for count in (4000, 8000):
            fragment = '<ol start="' + '9' * 8000 + '">' + '<li>Seed</li>' * count + '</ol>'
            fragment += '<a href="mailto:cora@example.invalid">Cora</a>'
            self.assertLess(len(fragment.encode()), DEFAULT_MAX_QUOTED_HTML_BYTES)
            suffixes = quote_suffixes({'body': {'contentType': 'html', 'content': fragment}}, 'Different.')
            self.assertEqual(len(suffixes), 3)
            self.assertTrue(suffixes[-1].endswith('Seed\n' * count + 'Cora<mailto:cora@example.invalid>'))
            size = sum(len(candidate.encode()) for candidate in suffixes)
            self.assertLessEqual(size, 3 * len(fragment.encode()) + 1024)
            sizes.append(size)
        self.assertLessEqual(sizes[1], 2 * sizes[0])

    def test_ordered_attributes_use_ascii_token_boundaries_and_decode_once(self):
        for space in ('\u00a0', '\u2003', '\u2028', '\x1c'):
            for attrs, item_attrs, numbered in [
                    (f'start=3{space}', '', False), (f'type=1{space}', '', False),
                    (f'reversed{space}', '', True), ('start=3', f'value{space}', True),
                    ('start=3', f'data=x{space}type', True),
                    ('type="&#49;" start="&#51;"', '', True),
                    ('type="&amp;#49;" start="&#51;"', '', False)]:
                with self.subTest(space=repr(space), attrs=attrs, item_attrs=item_attrs):
                    fragment = f'<ol {attrs}><li>Seeds</li><li {item_attrs}>Water</li></ol>'
                    fragment += '<a href="mailto:cora@example.invalid">Cora</a>'
                    suffixes = quote_suffixes({'body': {'contentType': 'html', 'content': fragment}}, 'Different.')
                    self.assertEqual(len(suffixes), 4 if numbered else 3)
                    if numbered:
                        first = 1 if attrs.startswith('reversed') else 3
                        self.assertTrue(suffixes[-1].endswith(
                            f'{first}. Seeds\n{first + 1}. Water\nCora<mailto:cora@example.invalid>'))

    def test_mixed_lists_keep_the_previous_unordered_only_candidate(self):
        fragment = '<ul><li>Garden<ol><li>Seeds</li></ol></li><li>Gate</li></ul>'
        fragment += '<a href="mailto:cora@example.invalid">Cora</a>'
        old = '* Garden\nSeeds\n* Gate\nCora<mailto:cora@example.invalid>'
        combined = old.replace('\nSeeds', '\n1. Seeds')
        self.assertTrue(plain_quote_matches(fragment, old))
        self.assertTrue(plain_quote_matches(fragment, combined))
        suffixes = quote_suffixes({'body': {'contentType': 'html', 'content': fragment}}, old)
        self.assertIn(old, suffixes[-2])
        self.assertIn(combined, suffixes[-1])

    def test_ordered_spacer_marker_and_split_link_candidate_order(self):
        target, url = 'https://example.invalid/seed', 'https://example.invalid/iris'
        fragment = ('<div>Guide</div><ol><li>&nbsp;<span>X</span></li>'
                    f'<li>&nbsp;<a href="{target}"></a><a href="{url}">{url}</a></li>'
                    '<li><a href="https://example.invalid/map">Map</a></li></ol>')
        prefix, attached = f'<{target}> {url}', 'Map<https://example.invalid/map>'
        marked = f'Guide\n1. X\n2. {prefix}\n3. {attached}'
        self.assertTrue(plain_quote_matches(fragment, marked))
        self.assertFalse(plain_quote_matches(fragment, marked.replace(f'2. <{target}>', f'<{target}> 2.')))
        self.assertFalse(plain_quote_matches(fragment, marked.replace('<https://example.invalid/map>', '')))
        suffixes = quote_suffixes({'body': {'contentType': 'html', 'content': fragment}}, marked)
        self.assertEqual([s.partition('Guide\n')[2] for s in suffixes[1:]], [
            f'X\n{url}\nMap', f'X\n{url}\n{attached}', f'\nX\n\n{prefix}\n{attached}',
            f'1. X\n2. {url}\n3. {attached}', f'\n1. X\n\n2. {prefix}\n3. {attached}'])

    def test_ordered_quote_at_creation_and_fresh_recovery(self):
        from scenarios.mail_html import ordered_list_fixtures
        fragment, marked = ordered_list_fixtures()[0][1:]
        self.graph.inbound_html = fragment
        self.graph.inbound['body']['content'] = marked
        suffixes = quote_suffixes(self.graph.inbound | {'body': {'contentType': 'html', 'content': fragment}}, marked)
        text = self.packet['body'] + suffixes[0]
        with patch('test_reply_threading.exchange_text', return_value=text):
            draft = self.box.create_draft(self.packet, 'ordered-quote', quote_source=True)
        fresh = mailbox.GraphMailbox(self.graph, self.box.settings)
        self.assertTrue(fresh.matches(draft, self.packet))
        for changed in (text.replace('1. Seeds', '2. Seeds'), text.replace('<mailto:cora@example.invalid>', '')):
            draft['body']['content'] = changed
            self.assertFalse(fresh.matches(draft, self.packet))

    def test_hidden_list_tags_leave_pending_markers_alone(self):
        # Exercise the parser directly, before the normal fragment filter removes the head.
        html = '<head><ul><li></head>Outside<ul><li><head></li></ul></head>Water</li><li>Soil'
        with patch('managed.mail_html.reply_bodies', return_value=('', html)):
            self.assertEqual(quote_suffixes({}, ''), ('', 'Outside\nWater\nSoil', 'Outside\n* Water\n* Soil'))

    def test_exchange_target_before_visible_url_at_creation_and_recovery(self):
        self.packet['body'] = 'The seed order is ready.'
        target = 'https://www.example.org/Seeds/'
        label = 'https://example.org/Seeds/'
        other = 'https://example.org/Tools/'
        projected = f'Spring list\nSeeds: <{target}> {label}\nTools: <{other}> {other}\n\nEnd of list.'
        self.graph.inbound['body']['content'] = projected
        self.graph.inbound_html = (
            '<div>Spring list</div>'
            f'<div>Seeds: <a href="{target}"></a><a href="{label}"><span>{label}</span></a></div>'
            f'<div><span>Tools: <a href="{other}"></a></span><span><a href="{other}">{other}</a></span></div>'
            '<div>&nbsp;</div><div>End of list.</div>')
        text = (self.packet['body'] + '\n' + QUOTE_SEPARATOR + '\nFrom: author@example.invalid'
                '\nSent: Sunday, November 1, 2026 1:00 PM\nTo: sender@example.invalid'
                '\nSubject: Original topic\n\n' + projected)
        with patch('test_reply_threading.exchange_text', return_value=text):
            draft = self.box.create_draft(self.packet, 'url-prefix', quote_source=True)
        fresh = mailbox.GraphMailbox(self.graph, self.box.settings)
        self.assertTrue(fresh.matches(draft, self.packet))
        suffixes = fresh._quote_suffixes(draft, self.packet)
        self.assertIn(normalize_html_text(suffixes[0]), map(normalize_html_text, suffixes[1:]))
        for original, change in [
                ('seed order', 'tool order'), ('Spring list', 'Autumn list'),
                (target, target.replace('/Seeds', '/Weeds')), (label, other),
                (f'<{target}> {label}\nTools: <{other}>', f'<{other}> {label}\nTools: <{target}>'),
                (f'<{target}> {label}', f'{label} <{target}>'),
                ('End of list.', 'Another item.\nEnd of list.')]:
            with self.subTest(change=change):
                draft['body']['content'] = text.replace(original, change, 1)
                self.assertFalse(fresh.matches(draft, self.packet))

    def test_prefixed_url_requires_the_rendered_target_at_that_position(self):
        target = 'https://www.example.org/Map?a=1&b=2'
        label = 'https://example.org/Map'
        href = 'https://www.example.org/Map?a=1&amp;b=2'
        empty = f'<a href="{href}"></a>'
        linked = f'<a href="{label}">{label}</a>'
        single = f'Index: <a href="{href}">{label}</a>'
        projected = f'Index: <{target}> {label}'
        attached = f'Index: {label}<{target}>'

        def matches(fragment, body):
            source = {'body': {'contentType': 'html', 'content': fragment}}
            suffixes = quote_suffixes(source, body)
            # The plain projection agrees even in the forged cases.
            return letter_matches('Letter' + suffixes[0], 'Letter', html_letter=True, quote_suffixes=suffixes)

        self.assertTrue(matches(single, attached))
        self.assertTrue(matches(single + '<br>Index: ' + empty + linked, attached + '\n' + projected))
        self.assertTrue(matches('Index: ' + empty + '&#127;' + linked, projected))
        for space in (' ', '\xa0', '\u2003', '\x1c', '\x1d', '\x1e', '\x1f'):
            with self.subTest(space=space):
                self.assertTrue(matches('Index:' + space + empty + linked, f'Index:{space}<{target}> {label}'))
        for fragment, body in [
                (single, projected),
                ('Index:<span>&#127;</span>' + empty + linked, f'Index:<{target}> {label}'),
                ('Index: ' + empty + linked, projected.replace('&b=2', '&b=3')),
                ('Index: ' + linked, projected),
                (empty + 'Index: ' + linked, projected),
                ('Index: ' + empty + '<br>' + linked, f'Index:\n<{target}> {label}'),
                (f'Index: <a href="{href}"/>' + linked, projected)]:
            with self.subTest(fragment=fragment, body=body):
                self.assertFalse(matches(fragment, body))

    def test_moved_label_prefix_requires_a_whitespace_boundary(self):
        target = 'https://t.example.org/a'
        label = 'https://l.example.org/b'

        def suffixes(fragment):
            return quote_suffixes({'body': {'contentType': 'html', 'content': fragment}}, 'Plain alternative.')

        forged_text = suffixes(f'<a href="{target}">Index:</a> {label}')[2]
        self.assertTrue(forged_text.endswith(f'Index:<{target}> {label}'))
        for fragment in [
                f'Index:<a href="{target}">{label}</a>',
                f'Index:<a href="{target}"></a><a href="{label}">{label}</a>']:
            with self.subTest(fragment=fragment):
                self.assertFalse(letter_matches('Letter' + forged_text, 'Letter',
                                                html_letter=True, quote_suffixes=suffixes(fragment)))

    def test_exchange_relative_href_at_creation_and_recovery(self):
        path = 'docs/paper1_2000.pdf'
        target = f'<{path}>'
        projected = (f'A. Example, B. Example, Sample title, Example Journal{target} 1 (2000) 1--2.\n'
                     'Index<https://example.org/Index>')
        self.graph.inbound['body']['content'] = projected
        self.graph.inbound_html = (
            '<div class="citation">A. Example, <b>B. Example</b>, Sample title, '
            f'<a href="{path}" id="sample-link">Example Journal</a>'
            ' 1 (2000) 1--2.</div><div><a href="https://example.org/Index">Index</a></div>')
        draft = self.box.create_draft(self.packet, 'relative-href', quote_source=True)
        text = draft['body']['content']
        self.assertIn(projected, text)
        fresh = mailbox.GraphMailbox(self.graph, self.box.settings)
        self.assertTrue(fresh.matches(draft, self.packet))
        for changed in (text.replace('paper1', 'paper2'),
                        text.replace('Example Journal' + target, 'Example' + target + ' Journal'),
                        text.replace(target, '')):
            with self.subTest(changed=changed):
                draft['body']['content'] = changed
                self.assertFalse(fresh.matches(draft, self.packet))

    def test_visible_angle_brackets_preserve_the_plain_list_projection(self):
        fragment = '<ul><li>item one</li></ul><p>use {} here</p>'
        for prose in ('vector<int>', '(<g>)', '<1/2>', '<www.example.org>'):
            with self.subTest(prose=prose):
                self.assertTrue(plain_quote_matches(fragment.format(escape(prose)), f'* item one\nuse {prose} here'))

    def test_relative_targets_require_html_even_when_the_plain_source_agrees(self):
        bare = '<a href="file">Doc</a> here'
        self.assertTrue(plain_quote_matches(bare, 'Doc<file> here'))
        self.assertFalse(plain_quote_matches(bare, 'Doc<file2> here'))
        self.assertFalse(plain_quote_matches('vector&lt;int&gt; Doc here', 'vector<int> Doc<file> here'))
        visible = '<ul><li>Doc&lt;https://example.invalid/guide&gt;</li></ul>'
        self.assertTrue(plain_quote_matches(visible, '* Doc<https://example.invalid/guide>'))
        self.assertFalse(plain_quote_matches(visible, '* Doc<https://example.invalid/other>'))
        link = '<a href="../Papers/Doc%20One.pdf">Doc</a> here'
        target = '<../Papers/Doc%20One.pdf>'
        self.assertTrue(plain_quote_matches(link, f'Doc{target} here'))
        self.assertFalse(plain_quote_matches(link, f'Doc{target.lower()} here'))
        self.assertFalse(plain_quote_matches(link, f'Doc here{target}'))
        for plain in (f'Doc {target} here', 'Doc <Doc.pdf> here', 'Doc<file> here', 'Doc<dir/%40user> here'):
            with self.subTest(plain=plain):
                self.assertFalse(plain_quote_matches('Doc here', plain))
        self.assertTrue(plain_quote_matches('Doc here', 'Doc<dir/@user> here'))
        for plain in ('Author <name@example.org>', 'Author<name@example.org>', 'A < B', 'See <section>'):
            with self.subTest(plain=plain):
                self.assertTrue(plain_quote_matches('Different HTML.', plain))

    def test_relative_href_boundaries(self):
        def suffixes(href):
            return quote_suffixes({'body': {'contentType': 'html', 'content': f'<a href="{href}">Doc</a>'}},
                                  'Different plain alternative.')

        for path in ('file', 'Doc.pdf', './Doc', '../Papers/Doc', '2/a_b-~.%2f%3A'):
            with self.subTest(path=path):
                self.assertTrue(suffixes(path)[-1].endswith(f'Doc<{path}>'))
        for href in ('', '/Papers/Doc', '//cdn.example.org/x', '?q=1', '#x', 'x?q=1', 'x#p',
                     'Papers/a:b', 'Docs/λ', '.hidden', '_doc', '~doc', '-doc', '%41', 'a%', 'a%2', 'a%GG',
                     'a@b', 'a b', 'a&#9;b', 'a&nbsp;b', 'a&lt;b', 'a&gt;b',
                     'javascript:x', 'data:text/plain,x', 'FTP://example.org', 'x+1.2-test:foo'):
            with self.subTest(href=href):
                self.assertEqual(len(suffixes(href)), 2)

    def test_unrendered_relative_hrefs_preserve_matching_plain_source(self):
        for href in ('/papers/x.pdf', 'docs/x.pdf?dl=1', '?q=1', '//cdn.example.org/x',
                     'docs/λ.pdf', 'docs/a:b', 'docs/x.pdf#p2'):
            with self.subTest(href=href):
                html = f'<p>See <a href="{href}">Doc</a> now</p>'
                self.assertTrue(plain_quote_matches(html, f'See Doc<{href}> now'))

    def test_unrendered_hrefs_do_not_change_absolute_link_projection(self):
        for href in ('//cdn.example.org/x', '?q=1'):
            with self.subTest(href=href):
                html = f'<a href="https://example.org/A">A</a> and <a href="{href}">X</a>'
                self.assertTrue(plain_quote_matches(html, 'A<https://example.org/A> and X'))

    def test_quoted_targets_must_match_the_rendered_anchor_at_its_label(self):
        source = {'body': {'contentType': 'html', 'content': (
            '<div><A title="a>b" HREF=\'HT&#9;TPS://example.invalid/Doc?a=1&amp;b=2\'><b>Doc</b></A> '
            '<a href=mailto:a@example.invalid>Contact</a> Site</div>'
            '<script><a href="https://hidden.invalid">Hidden</a></script>')}}
        doc = '<HTTPS://example.invalid/Doc?a=1&b=2>'
        mail = '<mailto:a@example.invalid>'
        projected = f'Doc{doc} Contact{mail} Site'
        conflict = f'Doc<https://wrong.invalid> Contact{mail} Site'
        suffixes = quote_suffixes(source, conflict)

        def matches(body):
            return letter_matches('Letter' + suffixes[0].replace(conflict, body), 'Letter',
                                  html_letter=True, quote_suffixes=suffixes)

        self.assertTrue(matches(projected))
        self.assertTrue(matches('Doc Contact Site'))
        for changed in (conflict, projected.replace('/Doc', '/doc'), projected.replace('&b=2', '&b=3'),
                        f'Doc{mail} Contact{doc} Site', f'D{doc}oc Contact{mail} Site',
                        projected + doc, projected + '<https://hidden.invalid>', f'Doc {doc} Contact{mail} Site'):
            with self.subTest(changed=changed):
                self.assertFalse(matches(changed))

    def test_quoted_targets_in_escaped_fallback_are_literal_text(self):
        source = {'body': {'contentType': 'html', 'content':
                  '<p><a href="https://html.example.invalid">Original HTML over the limit</a></p>'}}
        for limit in (0, 64):
            suffixes = quote_suffixes(source, 'Visit<https://text.example.invalid>', max_quoted_html_bytes=limit)
            text = 'Letter' + suffixes[0]
            self.assertTrue(letter_matches(text, 'Letter', html_letter=True, quote_suffixes=suffixes))
            for replacement in ('', '<https://html.example.invalid>', '<https://other.invalid>'):
                with self.subTest(limit=limit, replacement=replacement):
                    changed = text.replace('<https://text.example.invalid>', replacement)
                    self.assertFalse(letter_matches(changed, 'Letter', html_letter=True, quote_suffixes=suffixes))

    def test_quote_cap_falls_back_and_new_recipients_receive_no_source(self):
        self.graph.inbound_html = '<p>' + '🙂' * 100 + '</p>'
        self.graph.inbound['body']['content'] = 'Plain source.'
        self.box = mailbox.GraphMailbox(self.graph, {**self.box.settings, 'max_quoted_html_bytes': 64})
        self.box.submit(self.packet, 'bounded')
        html = self.graph.mimes[-1].get_body(preferencelist=('html',)).get_content()
        self.assertIn(render_body('Plain source.'), html)
        self.assertNotIn('🙂', html)
        self.packet['cc'].append('new@example.invalid')
        self.box.submit(self.packet, 'new-participant')
        mime = self.graph.mimes[-1]
        self.assertEqual(mime[HTML_FORMAT_HEADER], HTML_LETTER)
        self.assertNotIn('appendonsend', mime.get_body(preferencelist=('html',)).get_content())
        self.assertNotIn('Plain source.', mime.get_body(preferencelist=('plain',)).get_content())

    def test_oversized_mime_is_refused_before_graph_creates_a_draft(self):
        self.packet['body'] = '🙂' * (1024 * 1024)
        with self.assertRaisesRegex(GateError, 'MIME draft exceeds Graph upload limit'):
            self.box.create_draft(self.packet, 'oversized', quote_source=True)
        self.assertEqual(self.graph.mimes, [])
        self.assertEqual(self.graph.drafts, {})

    def test_mail_configuration_is_strict_and_uses_mail_block(self):
        custom = 'font-family:Calibri; font-size:14pt; color:rgb(1,2,3)'
        for mail in (None, [], True, {'unknown': 1}, {'html_style': None},
                     {'display_timezone': 'UTC'}, {'max_quoted_html_bytes': True},
                     {'max_quoted_html_bytes': -1}, {'max_quoted_html_bytes': 262145}):
            with self.subTest(mail=mail), self.assertRaises(GateError):
                mail_settings({'mail': mail})
        self.assertEqual(mail_settings({'mail': {'html_style': custom, 'display_timezone': 'Etc/UTC',
                                                 'max_quoted_html_bytes': 42},
                                        'mailbox': {'html_style': 'invalid'}}),
                         {'html_style': custom, 'display_timezone': 'Etc/UTC', 'max_quoted_html_bytes': 42})
        self.assertEqual(mail_settings({})['max_quoted_html_bytes'], DEFAULT_MAX_QUOTED_HTML_BYTES)

    def test_reviewed_text_supports_graph_hr_projection_and_legacy_newlines(self):
        for text in ('α\r\nβ\r\n', 'α\nβ\n'):
            self.assertEqual(reviewed_text(text), 'α\nβ')
        for separator in (QUOTE_SEPARATOR + '\n', '-----Original Message-----\n', ''):
            self.assertEqual(reviewed_text('Reviewed.\r\n\r\n' + separator + 'From: Example\nSent: date\nTo: Owner\nSubject: Earlier\nQUOTED'), 'Reviewed.')
        self.assertEqual(reviewed_text('A rule\n________________________________\nMore reviewed text'),
                         'A rule\n________________________________\nMore reviewed text')

    def test_html_preference_is_for_one_read_and_keeps_immutable_ids(self):
        calls = []
        class Opener:
            def open(self, request, timeout):
                calls.append(dict((k.lower(), v) for k, v in request.header_items()))
                return io.BytesIO(b'{}')
        with patch.object(mailbox, 'build_opener', return_value=Opener()):
            graph = mailbox.Graph('synthetic-placeholder')
            graph.request('/me/messages/source')
            graph.request('/me/messages/source', html_body=True)
            graph.request('/me/messages/draft')
        self.assertEqual([c['prefer'] for c in calls], [
            'outlook.body-content-type="text", IdType="ImmutableId"',
            'outlook.body-content-type="html", IdType="ImmutableId"',
            'outlook.body-content-type="text", IdType="ImmutableId"'])

    def test_duplicate_invitation_guard_ignores_html_quote(self):
        message = {'isDraft': False, 'from': {'emailAddress': {'address': self.packet['sender']}},
                   'body': {'contentType': 'html', 'content': render_body('Reviewed.')
                            + '<div id="divRplyFwdMsg" dir="ltr">Headers</div>'
                            + '<p>You may submit a short note or a conjecture</p>'}}
        self.assertIsNone(mailbox.mathesis_introduced([message], self.packet['sender']))
        message['body']['content'] = render_body('You may submit a short note or a conjecture') + message['body']['content']
        self.assertIsNotNone(mailbox.mathesis_introduced([message], self.packet['sender']))


if __name__ == '__main__':
    unittest.main()
