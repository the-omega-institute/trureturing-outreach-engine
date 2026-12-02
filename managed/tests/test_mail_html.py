"""Synthetic Graph/MIME coverage of presentation, review binding and owner edits."""
import copy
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
                               DEFAULT_MAX_QUOTED_HTML_BYTES, draft_bodies, letter_matches,
                               clean_body, quote_binding, bound_quote_suffixes, quote_suffixes)
from managed.queue import GateError, digest
from test_reply_threading import DraftGraph, exchange_text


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
            + '<b>Subject:</b> Original topic</font> <div>&nbsp;</div></div><div>' + html_fragment(fragment) + '</div>\n')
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
        before_send.assert_called_once_with('draft-1', self.box._quote_bindings['tracked'])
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
        self.assertTrue(self.box.matches(sent, self.packet))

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
        self.assertTrue(letter_matches(draft['body']['content'], text, html_letter=True))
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
        for empty in ('<div><br></div>', '<p></p>', '<p><br></p>'):
            with self.subTest(empty=empty):
                self.assertEqual(exchange_text(f'<div>A</div>{empty}<div>B</div>'),
                                 'A\r\n\r\nB\r\n')
        for text in ('A\nB', 'A\n\n\n\nB', '\n\nA', ''):
            self.assertEqual(exchange_text(render_body(text)), text.replace('\n', '\r\n') + '\r\n')
        self.assertEqual(normalize_html_text('A\n\n\n\nB'), 'A\n\n\n\nB')

    def test_exchange_projection_preserves_indentation_and_space_count_owner_edits(self):
        reviewed = '  x  =  y\n\tα   = β'
        projected = exchange_text(render_body(reviewed))
        self.assertEqual(projected, '  x  =  y\r\n        α   = β\r\n')
        self.assertTrue(letter_matches(projected.replace('\r\n', ' \t\r\n'), reviewed, html_letter=True))
        self.assertTrue(letter_matches(projected.replace(' ', '\u00a0'), reviewed, html_letter=True))
        self.assertFalse(letter_matches(' ' + projected, reviewed, html_letter=True))
        self.packet['body'] = reviewed
        receipt = self.box.save_draft(self.packet, 'indent')
        draft = self.graph.drafts[receipt['remote_id']]
        for edited in (' x  =  y\n\tα   = β', '   x  =  y\n\tα   = β',
                       '  x   =  y\n\tα   = β', '  x =  y\n\tα   = β'):
            with self.subTest(edited=edited):
                draft['body']['content'] = exchange_text(render_body(edited))
                self.assertFalse(self.box.matches(draft, self.packet))
                self.assertTrue(_present(draft, self.packet, receipt, None)['owner_edited'])
                with self.assertRaisesRegex(GateError, 'Owner edited'):
                    _verify_owned_draft(self.box, draft, self.packet, receipt)
        self.assertFalse(any(method == 'DELETE' for _, method, _ in self.graph.calls))

    def test_exact_live_exchange_projection_passes_graph_readback_and_owner_edits_fail(self):
        fixture = json.loads((Path(__file__).parent / 'fixtures/exchange_letter.json').read_text())
        self.packet['body'] = fixture['body']
        self.assertEqual(exchange_text(render_body(fixture['body'])), fixture['projection'])
        self.assertTrue(letter_matches(fixture['projection'], fixture['body'], html_letter=True))
        # Supply the measured response directly, independently of the fake's
        # projection, so changes to the fake cannot hide this regression.
        with patch('test_reply_threading.exchange_text', return_value=fixture['projection']):
            receipt = self.box.save_draft(self.packet, 'live-projection')
        draft = self.graph.drafts[receipt['remote_id']]
        self.assertEqual(draft['body']['content'], fixture['projection'])
        self.assertTrue(self.box.matches(draft, self.packet))
        self.assertEqual(receipt['content_hash'], digest(self.packet))
        for actual in (fixture['projection'].replace('    Indented', '   Indented'),
                       fixture['projection'].replace('Two  spaces', 'Two spaces'),
                       fixture['projection'].replace('\r\n' * 4, '\r\n' * 3),
                       fixture['projection'].replace('\r\n' * 4, '\r\n' * 5)):
            with self.subTest(actual=actual):
                draft['body']['content'] = actual
                self.assertFalse(letter_matches(actual, fixture['body'], html_letter=True))
                self.assertFalse(self.box.matches(draft, self.packet))
                self.assertTrue(_present(draft, self.packet, receipt, None)['owner_edited'])
                with self.assertRaisesRegex(GateError, 'Owner edited'):
                    _verify_owned_draft(self.box, draft, self.packet, receipt)
        self.assertFalse(any(method == 'DELETE' for _, method, _ in self.graph.calls))

    def test_all_disallowed_c0_controls_are_removed_before_render_and_comparison(self):
        controls = ''.join(chr(i) for i in range(32) if i not in (9, 10, 13))
        text = '  α' + controls + '\tβ\r\nNext.'
        self.assertEqual(clean_body(text), '  α\tβ\r\nNext.')
        self.assertEqual(render_body(text), render_body(clean_body(text)))
        self.assertTrue(letter_matches('α' + controls, 'α'))
        self.packet['body'] = text
        original = copy.deepcopy(self.packet)
        self.box.submit(self.packet, 'controls')
        for part in self.graph.mimes[-1].iter_parts():
            if part.get_content_type() == 'multipart/alternative':
                for alternative in part.iter_parts():
                    self.assertFalse(any(c in alternative.get_content() for c in controls))
        self.assertEqual(self.box.lookup(self.packet, 'controls').content_hash, digest(original))
        self.assertEqual(self.packet, original)

    def test_quote_drops_objects_void_elements_and_every_style_attribute(self):
        for tag in ('object', 'applet', 'textarea', 'frameset'):
            with self.subTest(tag=tag):
                self.assertEqual(html_fragment(f'<{tag} data="data:x"><p>Hidden</p></{tag}><p STYLE=bad>Keep</p>'),
                                 '<p>Keep</p>')
        self.assertEqual(html_fragment('<embed src="data:x"><input value=x><frame src=x><base href=x>'
                                       '<p style="color:blue" StYlE=color:red data-safe=x>Keep</p>'),
                         '<p data-safe=x>Keep</p>')

    def test_quote_unwraps_form_controls_without_swallowing_unclosed_content(self):
        for tag in ('form', 'button', 'select', 'input', 'option', 'label'):
            with self.subTest(tag=tag):
                self.assertEqual(html_fragment(f'Before<{tag} value="Ignore">Text<p>After</p>'),
                                 'BeforeText<p>After</p>')
        self.assertEqual(html_fragment('<form><label>Choose</label><select name="Ignore">Discard'
                                       '<option value="Ignore">One</option><option>Two</select>'
                                       '<button>Submit</button></form><p>After</p>'),
                         'ChooseOneTwoSubmit<p>After</p>')

    def test_hidden_quote_subtrees_do_not_reappear_after_styles_are_stripped(self):
        content = ('<div>Before<div STYLE="DISPLAY : NoNe ! IMPORTANT">Preheader'
                   '<div>Nested</div><script>"</div>"</script>Still hidden</div>'
                   '<span hidden="false">Hidden too</span>'
                   '<span aria-hidden="true">Visible</span>After</div>')
        self.assertEqual(html_fragment(content), '<div>Before<span aria-hidden="true">Visible</span>After</div>')

    def test_hidden_quote_html_scopes_and_css_followup_scenarios(self):
        from scenarios.mail_html import hidden_followup_cases
        for name, content, expected in hidden_followup_cases():
            with self.subTest(name=name):
                self.assertEqual(html_fragment(content), expected)

    def test_bound_recovery_survives_config_source_and_sanitizer_changes(self):
        boundary = Mock()
        self.graph.inbound_html = '<p style="color:red">Visible.</p><object>Hidden.</object>'
        self.box.submit_tracked(self.packet, 'bound', boundary)
        draft_id, binding = boundary.call_args.args
        self.assertEqual(draft_id, 'draft-1')
        self.assertEqual(dict(binding['fields'])['Sent'], 'Sunday, November 1, 2026 1:00 PM')
        self.assertEqual(binding['sanitizer_version'], 'quote-sanitizer-v2')
        fresh = mailbox.GraphMailbox(self.graph, {**self.box.settings, 'display_timezone': 'Etc/UTC',
                    'html_style': 'font-family:Calibri; font-size:14pt; color:rgb(1,2,3)', 'max_quoted_html_bytes': 0})
        with patch('managed.mail_html.html_fragment', side_effect=AssertionError('current sanitizer called')), \
             patch.object(fresh, 'thread', side_effect=AssertionError('source reopened')):
            self.assertEqual(fresh.lookup(self.packet, 'bound', quote_binding=binding).content_hash, digest(self.packet))
        sent = self.graph.sent[draft_id]
        sent['body']['content'] += '\nChanged third-party history.'
        self.assertEqual(fresh.lookup(self.packet, 'bound', quote_binding=binding).content_hash, digest(self.packet))
        sent['body']['content'] = 'Owner addition.\n' + sent['body']['content']
        with self.assertRaisesRegex(GateError, 'Actual Sent differs'):
            fresh.lookup(self.packet, 'bound', quote_binding=binding)

    def test_quote_binding_replays_both_suffixes_and_rejects_invalid_evidence(self):
        source = {**self.graph.inbound, 'body': {'contentType': 'html', 'content': self.graph.inbound_html}}
        binding = quote_binding(source, 'Source text.λ')
        self.assertEqual(bound_quote_suffixes(binding), quote_suffixes(source, 'Source text.λ'))
        for changed in ({}, {**binding, 'version': 'unknown'}, {**binding, 'fields': []},
                        {**binding, 'html_tail': None}):
            with self.subTest(changed=changed), self.assertRaisesRegex(GateError, 'quote readback binding'):
                bound_quote_suffixes(changed)

    def test_exchange_quote_projection_differences_keep_exact_letter_and_bound_headers(self):
        fixtures = json.loads((Path(__file__).parent / 'fixtures/exchange_quote_projection.json').read_text())
        for fixture in fixtures:
            with self.subTest(fixture=fixture['id']):
                packet = {**self.packet, 'body': fixture['body'], 'attachments': []}
                original = copy.deepcopy(packet)
                graph = DraftGraph(packet)
                graph.inbound.update(copy.deepcopy(fixture['source']))
                graph.inbound['body'] = {'contentType': 'text', 'content': fixture['source_text']}
                graph.inbound_html = fixture['source']['body']['content']
                box = mailbox.GraphMailbox(graph, self.box.settings)
                create = graph.mime
                def projected_readback(*args):
                    result = create(*args)
                    graph.drafts[result['id']]['body']['content'] = fixture['projection']
                    return result
                boundary = Mock()
                with patch.object(graph, 'mime', side_effect=projected_readback):
                    box.submit_tracked(packet, fixture['id'], boundary)
                remote_id, binding = boundary.call_args.args
                sent = graph.sent[remote_id]
                # Unbound attempts still verify the recorded source identity.
                fresh = mailbox.GraphMailbox(graph, self.box.settings)
                self.assertTrue(fresh.matches(sent, packet))
                # Recovery uses the original binding even after settings change.
                fresh = mailbox.GraphMailbox(graph, {**self.box.settings, 'display_timezone': 'Etc/UTC',
                                                     'max_quoted_html_bytes': 0})
                with patch.object(fresh, 'thread', side_effect=AssertionError('source reopened')):
                    self.assertEqual(fresh.lookup(packet, fixture['id'], quote_binding=binding).content_hash,
                                     digest(original))
                    header = fixture['projection'].split('Subject: Synthetic source\r\n', 1)[0] + 'Subject: Synthetic source'
                    for projection in (
                            fixture['projection'].replace(QUOTE_SEPARATOR + '\r\n', ''),
                            fixture['projection'].replace(QUOTE_SEPARATOR + '\r\n', '_' * 72 + '\r\n\r\n'),
                            fixture['projection'].replace('\r\n\r\n' + QUOTE_SEPARATOR, '\r\n' + QUOTE_SEPARATOR),
                            fixture['projection'].replace('\r\n\r\n' + QUOTE_SEPARATOR, '\r\n' * 3 + QUOTE_SEPARATOR),
                            header, header + '\r\nArbitrary replacement history.\u034f\u2800\u200c\r\n\r\n'):
                        changed = copy.deepcopy(sent)
                        changed['body']['content'] = projection
                        self.assertTrue(fresh.matches(changed, packet, quote_binding=binding))
                    for before, after in [('  Reviewed', ' Reviewed'), ('Reviewed  formula', 'Reviewed formula'),
                                          ('\r\n' * 3, '\r\n' * 2), ('x = y', 'x = z'),
                                          ('[https://example.invalid/reviewed]', '')]:
                        changed = copy.deepcopy(sent)
                        changed['body']['content'] = fixture['projection'].replace(before, after, 1)
                        self.assertFalse(fresh.matches(changed, packet, quote_binding=binding))
                    for field in ('From', 'Sent', 'To', 'Cc', 'Subject'):
                        if field == 'Cc' and not fixture['source']['ccRecipients']:
                            continue
                        changed = copy.deepcopy(sent)
                        changed['body']['content'] = fixture['projection'].replace(field + ': ', field + ': Wrong ', 1)
                        self.assertFalse(fresh.matches(changed, packet, quote_binding=binding))
                    for projection in (fixture['body'], header.replace(QUOTE_SEPARATOR, 'Invalid separator'),
                                       header.replace('From: ', ' From: ', 1),
                                       header.replace('Subject: ', 'Subject: Wrong ', 1) + '\r\n' + header):
                        changed = copy.deepcopy(sent)
                        changed['body']['content'] = projection
                        self.assertFalse(fresh.matches(changed, packet, quote_binding=binding))
                self.assertEqual(packet, original)

    def test_reviewed_email_headers_and_final_rule_are_compared_in_full(self):
        header = 'From: Example\nSent: date\nTo: Owner\nSubject: Synthetic'
        reviewed = 'Reviewed.\n\n' + header + '\nExample text.\n' + QUOTE_SEPARATOR
        for separator in ('', QUOTE_SEPARATOR + '\n\n'):
            actual = reviewed + '\n' + separator + header + '\nArbitrary history.'
            self.assertTrue(letter_matches(actual, reviewed, html_letter=True, quote_suffixes=[header]))
            self.assertFalse(letter_matches(actual.replace(QUOTE_SEPARATOR, '_' * 31, 1), reviewed,
                                            html_letter=True, quote_suffixes=[header]))
            self.assertFalse(letter_matches(actual, reviewed, html_letter=True))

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
        self.graph.inbound_html = ('<head><style>global</style><body>'
                                   '<div style="display:none">Hidden preheader</div>'
                                   '<p>Visible &amp; 🙂<button>Button text</p><script>hidden</script></body>')
        self.graph.inbound['body']['content'] = 'The source projection differs from the filtered fragment.'
        self.box.submit(self.packet, 'filtered-source')
        fresh = mailbox.GraphMailbox(self.graph, self.box.settings)
        self.assertEqual(fresh.lookup(self.packet, 'filtered-source').content_hash, digest(self.packet))
        self.assertIn('Visible &amp; 🙂', self.graph.mimes[-1].get_body(preferencelist=('html',)).get_content())
        self.assertIn('Button text', self.graph.mimes[-1].get_body(preferencelist=('html',)).get_content())
        self.assertNotIn('Hidden preheader', self.graph.mimes[-1].get_body(preferencelist=('html',)).get_content())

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
                            + '<p>mathesis-omega-research</p>'}}
        self.assertIsNone(mailbox.mathesis_introduced([message], self.packet['sender']))
        message['body']['content'] = render_body('mathesis-omega-research') + message['body']['content']
        self.assertIsNotNone(mailbox.mathesis_introduced([message], self.packet['sender']))


if __name__ == '__main__':
    unittest.main()
