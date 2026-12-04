"""Offline oracle: production Python adapter with an entirely fake HTTP opener."""
import base64
from datetime import datetime, timezone
from email import policy
from email.parser import BytesParser
import json
from pathlib import Path
import sys
from urllib.error import HTTPError
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).resolve().parents[4]))
from managed import mailbox


class _ModuleSleep:
    """Record only the adapter's own sleeps.

    Patching time.sleep globally also captured CPython's subprocess wait loop
    (the native sent-matches helper), so a slow runner recorded extra sleeps.
    """
    def __init__(self, module, sleep):
        self._module, self.sleep = module, sleep
    def __getattr__(self, name):
        return getattr(self._module, name)


def normalized_body(raw, headers):
    if raw is None:
        return None
    if headers.get('content-type') == 'text/plain':
        msg = BytesParser(policy=policy.default).parsebytes(base64.b64decode(raw))
        return {'mime': {k.lower(): str(v) for k, v in msg.items()
                         if k.lower() not in {'content-type', 'content-transfer-encoding', 'mime-version'}},
                'html': msg.get_body(preferencelist=('html',)).get_content().replace('\r\n', '\n') if msg.get_body(preferencelist=('html',)) else None,
                'body': msg.get_body(preferencelist=('plain',)).get_content().replace('\r\n', '\n'),
                'attachments': [{'name': a.get_filename(), 'media_type': a.get_content_type(),
                                 'bytes': base64.b64encode(a.get_payload(decode=True)).decode()}
                                for a in msg.iter_attachments()]}
    try:
        return json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return {'bytes': base64.b64encode(raw).decode()}


def main(case):
    if case.get('registry_render'):
        import tempfile
        from managed import registry
        from managed import submissions
        from managed.location import example_config
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'tables').mkdir()
            for key, value in case['tables'].items():
                (root / 'tables' / (key + '.json')).write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
            if 'homepage' in case: (root / 'registry-homepage.md').write_text(case['homepage'])
            registry.DATA_REPO = 'owner/private-data'
            with patch.object(registry, 'owner_labels', return_value=['Owner']), patch.object(submissions, 'settings', side_effect=lambda k: example_config()[k]):
                if case.get('evidence'):
                    registry.register_mail_thread_contacts(case['evidence'], root)
                registry.render(root)
            return {str(path.relative_to(root)): path.read_text() for path in sorted(root.rglob('*')) if path.is_file() and (path.suffix == '.md' or path.name == 'contacts.json')}
    if case.get('mime_only'):
        return normalized_body(base64.b64encode(base64.b64decode(case['raw'])), {'content-type': 'text/plain'})
    replies = iter(case['responses'])
    calls = []
    class Response:
        def __init__(self, value):
            self.status = value.get('status', 200)
            self.raw = base64.b64decode(value['raw']) if 'raw' in value else json.dumps(value.get('body', {})).encode()
        def read(self): return self.raw
        def __enter__(self): return self
        def __exit__(self, *args): pass
    class Opener:
        def open(self, request, timeout):
            headers = {k.lower(): v for k, v in request.header_items()}
            # Never export the bearer, even the synthetic placeholder.
            headers.pop('authorization', None)
            calls.append({'url': request.full_url, 'method': request.method,
                          'headers': headers, 'body': normalized_body(request.data, headers), 'timeout': timeout})
            value = next(replies)
            if value.get('error') == 'timeout': raise TimeoutError()
            if value.get('status', 200) >= 400:
                raise HTTPError(request.full_url, value['status'], 'synthetic', {}, None)
            return Response(value)
    box = mailbox.GraphMailbox(mailbox.Graph('synthetic-placeholder'), case.get('settings', {'account': 'sender@example.invalid', 'reconciled': True}), clock=lambda: 2_000_000_000.)
    box.attempt_started = case.get('attempt_started', 2_000_000_000.)
    sleeps = []
    with patch.object(mailbox, 'build_opener', return_value=Opener()), patch.object(mailbox, 'time', _ModuleSleep(mailbox.time, sleeps.append)), patch.object(mailbox.os, 'urandom', return_value=b'\x00'):
        op = case['op']; args = case.get('args', [])
        if op == 'sent_items' and args and args[0] is not None: args = [datetime.fromtimestamp(args[0], timezone.utc)]
        if op == '_read_sent_subjects': args = [datetime.fromtimestamp(v / 1_000_000, timezone.utc) for v in args]
        try:
            if op == 'batch_lookup':
                attempts, packets = args
                box.prepare_sent_readback(attempts)
                result = [vars(box.lookup(packet, attempt['key'])) for packet, attempt in zip(packets, attempts)]
                return {'result': result, 'calls': calls, 'sleeps': sleeps}
            if op == 'batch_then_lookup':
                attempts, packet, key = args
                try: box.prepare_sent_readback(attempts)
                except Exception: pass
                observed = box.lookup(packet, key)
                return {'result': vars(observed) if observed else None, 'calls': calls, 'sleeps': sleeps}
            result = getattr(box, op)(*args, **case.get('kwargs', {}))
            if isinstance(result, tuple): result = list(result)
            if hasattr(result, '__dataclass_fields__'): result = vars(result)
            return {'result': result, 'calls': calls, 'sleeps': sleeps}
        except Exception as exc:
            return {'error': type(exc).__name__, 'calls': calls, 'sleeps': sleeps}

if __name__ == '__main__':
    print(json.dumps(main(json.load(sys.stdin)), ensure_ascii=False))
