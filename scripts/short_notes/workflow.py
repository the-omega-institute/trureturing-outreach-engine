#!/usr/bin/env python3
"""Core file, GitHub, Zenodo and Pages adapters used by service.py."""
from __future__ import annotations

import base64
from contextlib import contextmanager
from contextvars import ContextVar
import copy
from datetime import date, datetime, timezone
from functools import cache, partial
import hashlib
import html
from http.client import IncompleteRead
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unicodedata
from urllib.error import HTTPError, URLError
from urllib.parse import quote, unquote, urlencode, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
import zipfile

if str(Path(__file__).resolve().parents[2]) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from managed import recording
from managed.location import DATA_BRANCH, DATA_REPO as OUTREACH, settings
PAGES = 'the-omega-institute/trureturing-pages'
SLUG = re.compile(r'[a-z0-9]+(?:-[a-z0-9]+)*')
PUBLICATION_FIELDS = {'id', 'problem_ids', 'topic', 'title', 'authors', 'date',
                      'url', 'venue', 'status', 'summary', 'evidence_url'}
METADATA_FIELDS = {'id', 'revision', 'problem_ids', 'topic', 'title', 'creators',
                   'abstract', 'summary', 'license', 'evidence_url'}
MAX_FILE = 30 * 1024 * 1024
MAX_FEED_BYTES = 8 * 1024 * 1024
MAX_INDEX_BYTES = 16 * 1024 * 1024
DEPOSITION_PAGE_SIZE = 100
MAX_DISCOVERY_PAGES = 40
MAX_DISCOVERY_PROBE_PAGES = 3
MAX_DISCOVERY_CANARY_READS = 3
DISCOVERY_QUERY_FORMS = ('keywords:"{}"', 'metadata.keywords:"{}"',
                         'metadata.subjects.subject:"{}"', '"{}"')
MAX_DISCOVERY_ATTEMPTS = 6
MAX_DISCOVERY_BACKOFF_SECONDS = 24 * 3600
MIN_CREATION_RECOVERY_SECONDS = 1800
DEFAULT_CREATION_RECOVERY_SECONDS = 3600
INITIAL_NOTES = 'Versioned short-note artifacts and publication receipts.'


def now():
    return datetime.now(timezone.utc).isoformat()


def validate_recovery_seconds(value):
    if type(value) is not int or value < MIN_CREATION_RECOVERY_SECONDS:
        raise ValueError('Creation recovery threshold must be an integer of at least 1800 seconds')
    return value


def recovery_policy(schema, *, timeout=30, **fields):
    try:
        result = subprocess.run(
            [str(Path(__file__).resolve().parents[2] / 'rust/target/release/outreach-creation-recovery')],
            input=json.dumps({'schema': schema, **fields}), text=True, capture_output=True,
            timeout=timeout, check=True)
        response = json.loads(result.stdout)
    except (OSError, ValueError, subprocess.SubprocessError):
        raise RuntimeError('Native creation-recovery unavailable') from None
    if not isinstance(response, dict) or response.get('schema') != schema:
        raise ValueError('Native creation-recovery result invalid')
    return response


def pending_creation_discovery(entry):
    """Retain the Rust scheduler's retryability across an interrupted inventory."""
    response = recovery_policy('outreach.creation-recovery.v1', entry=entry)
    if type(response.get('pending')) is not bool:
        raise ValueError('Native creation-recovery result invalid')
    return response['pending']


def encode(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + '\n').encode()


def read(path):
    return json.loads(Path(path).read_text())


def exact(value, required, optional=()):
    if not isinstance(value, dict) or set(value) - set(required) - set(optional) or set(required) - set(value):
        raise ValueError('Unexpected or missing fields: expected ' + ', '.join(sorted(required)))


def text(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError('Expected nonempty text')


def person_name(name):
    """'Mercer, Blaire' and 'Blaire Mercer' name the same person."""
    if ',' in name:
        family, given = name.split(',', 1)
        name = given + ' ' + family
    return ' '.join(name.split()).casefold()


def same_collection_authors(expected, observed):
    """Compare ordered bylines using the two supported name formats."""
    return (isinstance(observed, list) and len(expected) == len(observed)
            and all(isinstance(public, dict) and isinstance(public.get('name'), str)
                    and {**public, 'name': person_name(public['name'])}
                    == {**selected, 'name': person_name(selected['name'])}
                    for selected, public in zip(expected, observed)))


def slug(value):
    if not isinstance(value, str) or not SLUG.fullmatch(value):
        raise ValueError('Expected a stable lowercase problem/note ID')
    return value


def url(value):
    text(value)
    if re.search(r'[\s\x00-\x1f\x7f<>"\\]|%(?![0-9a-fA-F]{2})', value):
        raise ValueError('Expected a public HTTPS URL without whitespace or controls')
    parts = urlsplit(value)
    if parts.scheme != 'https' or not parts.hostname or parts.username or parts.password:
        raise ValueError('Expected a public HTTPS URL without credentials')
    parts.port
    if ':' not in parts.hostname:
        host = parts.hostname.encode('idna').decode('ascii').rstrip('.')
        if len(host) > 253 or any(not re.fullmatch(r'[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?', label)
                                for label in host.split('.')):
            raise ValueError('Invalid public HTTPS hostname')
    return value


def problem_ids(value):
    if not isinstance(value, list) or len(set(value)) != len(value):
        raise ValueError('Expected distinct explicit problem IDs')
    for item in value:
        slug(item)


def validate_metadata(note):
    exact(note, METADATA_FIELDS)
    slug(note['id'])
    if type(note['revision']) is not int or note['revision'] < 1:
        raise ValueError('Revision must be a positive integer')
    problem_ids(note['problem_ids'])
    if not note['problem_ids']:
        raise ValueError('A conjecture note needs an explicit problem ID')
    for key in ('topic', 'title', 'abstract', 'summary', 'license'):
        text(note[key])
    url(note['evidence_url'])
    if not isinstance(note['creators'], list) or not note['creators']:
        raise ValueError('Provide the actual manuscript authors')
    for creator in note['creators']:
        exact(creator, {'name'}, {'affiliation', 'orcid'})
        for value in creator.values():
            text(value)
    return note


def publication_identity(value):
    # Match Pages' existing canonical arXiv/DOI aliases without a runtime
    # dependency on its repository or its Markdown renderer.
    parts = urlsplit(url(value))
    if parts.hostname in ('doi.org', 'dx.doi.org'):
        doi = unquote(parts.path.lstrip('/')).lower()
        if not re.fullmatch(r'10\.\d{4,9}/[^\s<>"?#]+', doi):
            raise ValueError('Invalid DOI identifier')
        arxiv = re.fullmatch(r'10\.48550/arxiv\.(\d{4}\.\d{4,5})(?:v\d+)?', doi)
        return 'arxiv:' + arxiv[1] if arxiv else 'doi:' + doi
    if parts.hostname in ('arxiv.org', 'www.arxiv.org'):
        match = re.fullmatch(r'/(?:abs|html|pdf)/(\d{4}\.\d{4,5}|[a-z-]+(?:\.[A-Z]{2})?/\d{7})(?:v\d+)?(?:\.pdf)?/?', parts.path)
        if match:
            return 'arxiv:' + match[1]
    return 'url:' + urlunsplit((parts.scheme, parts.netloc.lower(), parts.path, parts.query, ''))


def validate_publication(paper):
    exact(paper, PUBLICATION_FIELDS)
    slug(paper['id'])
    problem_ids(paper['problem_ids'])
    for key in ('topic', 'title', 'authors', 'venue', 'summary'):
        text(paper[key])
    if date.fromisoformat(paper['date']) > date.today():
        raise ValueError('A public paper cannot have a future publication date')
    if paper['status'] not in ('preprint', 'accepted', 'published'):
        raise ValueError('Only an actual public preprint, accepted paper or publication belongs in the feed')
    publication_identity(paper['url'])
    url(paper['evidence_url'])
    return paper


def validate_public_note(note):
    exact(note, {'id', 'problem_ids', 'title', 'revision', 'evidence_url'},
          {'doi', 'pdf_url', 'source_url', 'mathesis_url'})
    slug(note['id'])
    problem_ids(note['problem_ids'])
    text(note['title'])
    url(note['evidence_url'])
    if not note['problem_ids'] or type(note['revision']) is not int or note['revision'] < 1:
        raise ValueError('A public note needs explicit problems and a positive revision')
    if not note.get('doi') and not note.get('mathesis_url'):
        raise ValueError('A staged or DOI-reserved draft is not a public note')
    if 'doi' in note and (not isinstance(note['doi'], str) or not re.fullmatch(r'https://doi\.org/10\.5281/zenodo\.\d+', note['doi'])):
        raise ValueError('Use the published production Zenodo DOI')
    for key in ('pdf_url', 'source_url'):
        if key in note:
            parts = urlsplit(url(note[key]))
            if parts.netloc != 'zenodo.org' or not re.fullmatch(r'/records/\d+/files/[^/]+', parts.path) or parts.query or parts.fragment:
                raise ValueError('Use the published Zenodo file URL')
    if 'mathesis_url' in note:
        parts = urlsplit(url(note['mathesis_url']))
        venue = bool(re.fullmatch(r'/papers/WP-\d{4}-\d{4,}', parts.path)) and not parts.query
        collected = (parts.path == '/papers/' + note['id']
                     and bool(re.fullmatch(r'version=[1-9]\d*', parts.query))
                     and int(parts.query[8:]) <= 2**32 - 1)
        if (parts.netloc != urlsplit(settings('mathesis')['base_url']).netloc
                or not (venue or collected) or parts.fragment):
            raise ValueError('Use a public Mathesis paper page, never a private submission')
    return note


def validate_feed(feed):
    exact(feed, {'schema_version', 'publications', 'collaborations'}, {'updated_at', 'notes'})
    if feed['schema_version'] != 'research-updates.v1':
        raise ValueError('Unsupported Pages feed')
    if 'updated_at' in feed and datetime.fromisoformat(feed['updated_at'].replace('Z', '+00:00')).tzinfo is None:
        raise ValueError('Feed timestamp needs a timezone')
    ids, identities = set(), set()
    for kind in ('publications', 'collaborations'):
        if not isinstance(feed[kind], list):
            raise ValueError('Feed entries must be arrays')
        for item in feed[kind]:
            if kind == 'publications':
                validate_publication(item)
                identity = publication_identity(item['url'])
                if identity in identities:
                    raise ValueError('Duplicate publication URL')
                identities.add(identity)
            else:
                exact(item, {'id', 'problem_ids', 'topic', 'status', 'people', 'evidence_url'}, {'summary', 'date'})
                slug(item['id'])
                problem_ids(item['problem_ids'])
                text(item['topic'])
                url(item['evidence_url'])
                if item['status'] not in ('confirmed_active', 'research_exchange') or not isinstance(item['people'], list) or not item['people'] or not item['problem_ids']:
                    raise ValueError('Invalid selected public research relationship')
                if 'summary' in item:
                    text(item['summary'])
                    if len(item['summary']) > 280:
                        raise ValueError('Keep the public research update brief')
                if 'date' in item and date.fromisoformat(item['date']) > date.today():
                    raise ValueError('A research update cannot have a future date')
                for person in item['people']:
                    exact(person, {'name', 'institution'})
                    text(person['name'])
                    text(person['institution'])
            if item['id'] in ids:
                raise ValueError('Duplicate public identity')
            ids.add(item['id'])
    note_ids = set()
    if not isinstance(feed.get('notes', []), list):
        raise ValueError('Public notes must be an array')
    for note in feed.get('notes', []):
        validate_public_note(note)
        if note['id'] in note_ids:
            raise ValueError('Duplicate public note identity')
        note_ids.add(note['id'])
    return feed


def replace_publication(feed, paper):
    """The stable ID survives a new version or a later paper with another DOI."""
    validate_feed(feed)
    validate_publication(paper)
    result = copy.deepcopy(feed)
    result['publications'] = [p for p in result['publications'] if p['id'] != paper['id']] + [paper]
    result['publications'].sort(key=lambda p: p['id'])
    if result != feed or not result.get('updated_at'):
        result['updated_at'] = now()
    validate_feed(result)
    if len(encode(result)) > MAX_FEED_BYTES:
        raise ValueError('Pages feed exceeds its 8 MiB limit')
    return result


def validate_source(path):
    """Check the selected source ZIP; never copy an entire mail/project folder."""
    with zipfile.ZipFile(path) as archive:
        names, tex, size = set(), False, 0
        for entry in archive.infolist():
            name = PurePosixPath(entry.filename)
            if (name.is_absolute() or '..' in name.parts or '\\' in entry.filename
                    or entry.filename in names or stat.S_ISLNK(entry.external_attr >> 16)):
                raise ValueError('Unsafe or duplicate source archive path')
            names.add(entry.filename)
            if any(part.lower() in ('.git', '.lake', '__pycache__', 'correspondence', 'mail') for part in name.parts):
                raise ValueError('Source archive contains private mail or build state')
            if name.suffix.lower() in ('.eml', '.emlx', '.mbox', '.log', '.aux', '.bin', '.npz', '.pkl'):
                raise ValueError('Source archive contains mail, logs or binary working data')
            if name.name.lower() in ('outreach.json', 'outreach-polished.json', 'review-polished.json', 'body.txt', 'meta.json', '.env'):
                raise ValueError('Source archive contains internal correspondence records')
            size += entry.file_size
            tex |= name.suffix == '.tex'
        if not tex or size > 64 * 1024 * 1024:
            raise ValueError('Source archive needs LaTeX and must expand to at most 64 MiB')
        if archive.testzip() is not None:
            raise ValueError('Corrupt source archive')


def prepare(metadata, pdf, source, output):
    note = validate_metadata(read(metadata))
    pdf, source, output = Path(pdf), Path(source), Path(output)
    for path in (pdf, source):
        if not path.is_file() or not 0 < path.stat().st_size <= MAX_FILE:
            raise ValueError('Each selected file must exist and be at most 30 MiB')
    with pdf.open('rb') as stream:
        if stream.read(5) != b'%PDF-':
            raise ValueError('The note must be a compiled PDF')
    validate_source(source)
    output.mkdir(parents=True, exist_ok=True)
    if list(output.iterdir()):
        raise ValueError('Use an empty output directory for this immutable package')
    version = note['revision']
    artifacts = {}
    for name, path in ((f'note-v{version}.pdf', pdf), (f'source-v{version}.zip', source)):
        shutil.copyfile(path, output / name)
        artifacts[name] = hashlib.sha256(path.read_bytes()).hexdigest()
    package = {'schema_version': 'short-note.v1', 'metadata': note, 'files': artifacts}
    (output / f'note-v{version}.json').write_bytes(encode(package))
    return output


class GitHub:
    def __init__(self, repo, token=None):
        self.repo, self.token = repo, token

    def run(self, *args, allow_missing=False):
        env = dict(os.environ)
        if self.token:
            env['GH_TOKEN'] = self.token
        options = {}
        if _discovery_deadline.get() is not None and '--paginate' in args:
            options['timeout'] = remaining_time()['remaining_ms'] / 1000
        result = recording.run(['gh', *args], capture_output=True, env=env, **options)
        if result.returncode:
            error = result.stderr.decode(errors='replace')
            if allow_missing and '(HTTP 404)' in error:
                return None
            raise RuntimeError('GitHub operation failed: ' + error.strip())
        return result.stdout

    def release(self, tag):
        raw = self.run('api', f'repos/{self.repo}/releases/tags/{tag}', allow_missing=True)
        return json.loads(raw) if raw is not None else None

    def list_releases(self):
        pages = json.loads(self.run('api', '--paginate', '--slurp', f'repos/{self.repo}/releases?per_page=100'))
        return [release for page in pages for release in page]

    def download(self, tag, name, directory):
        self.run('release', 'download', tag, '--repo', self.repo, '--pattern', name, '--dir', str(directory))
        return Path(directory) / name

    def upload(self, tag, path, replace=False):
        args = ['release', 'upload', tag, str(path), '--repo', self.repo]
        if replace:
            args.append('--clobber')
        self.run(*args)

    def create(self, tag, title):
        self.run('release', 'create', tag, '--repo', self.repo, '--title', title,
                 '--notes', INITIAL_NOTES, '--target', DATA_BRANCH, '--latest=false')

    def rate_assets(self):
        from managed.control import Releases
        control = Releases(self.repo)
        release = control.release()
        if release is None:
            return []
        names = control.run('api', '--paginate', f'repos/{self.repo}/releases/{release["id"]}/assets?per_page=100',
                            '--jq', '.[]|select(.name|startswith("zenodo-rate-"))|.name')
        return names.decode().splitlines()

    def save_rate(self, path):
        from managed.control import Releases
        control = Releases(self.repo)
        control.require_private()
        control.ensure()
        control.upload_retained(path)

    def save_state(self, tag, state):
        # Editing the release body is one atomic API operation. Replacing a
        # state.json asset would delete the only receipt before uploading it.
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'state.json'
            helper_error = ('Native short-note receipt helper is missing, stale, or failed; '
                            'rebuild with: cd rust && cargo build --locked --release --bin outreach-creation-recovery')
            oversized = 'Short-note state required fields alone exceed the 50,000-byte release description limit'
            try:
                result = subprocess.run(
                    [str(Path(__file__).resolve().parents[2] / 'rust/target/release/outreach-creation-recovery')],
                    input=json.dumps({'schema': 'outreach.receipt-state.v1', 'state': state}),
                    text=True, capture_output=True, timeout=30, check=True)
            except subprocess.CalledProcessError as error:
                if error.stderr and error.stderr.strip() == oversized:
                    raise ValueError(oversized) from error
                raise RuntimeError(helper_error) from error
            except (OSError, subprocess.TimeoutExpired) as error:
                raise RuntimeError(helper_error) from error
            try:
                response = json.loads(result.stdout)
            except (ValueError, TypeError) as error:
                raise RuntimeError(helper_error) from error
            if (not isinstance(response, dict) or response.get('schema') != 'outreach.receipt-state.v1'
                    or not isinstance(response.get('body'), str)):
                raise RuntimeError(helper_error)
            path.write_bytes(response['body'].encode())
            self.run('release', 'edit', tag, '--repo', self.repo, '--notes-file', str(path))

    def delete_asset(self, tag, name):
        self.run('release', 'delete-asset', tag, name, '--repo', self.repo, '--yes')


def tag_for(note_id):
    return 'short-note-' + slug(note_id)


def verify_package(package, directory):
    exact(package, {'schema_version', 'metadata', 'files'})
    if package['schema_version'] != 'short-note.v1':
        raise ValueError('Unsupported short-note package')
    note = validate_metadata(package['metadata'])
    expected = {f"note-v{note['revision']}.pdf", f"source-v{note['revision']}.zip"}
    if set(package['files']) != expected:
        raise ValueError('A package contains exactly its selected PDF and source ZIP')
    for name, digest in package['files'].items():
        path = Path(directory) / name
        if not path.is_file() or not 0 < path.stat().st_size <= MAX_FILE or hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise ValueError('Package artifact changed: ' + name)
    validate_source(Path(directory) / f"source-v{note['revision']}.zip")
    return note


def stage(directory, gh):
    directory = Path(directory)
    manifests = list(directory.glob('note-v*.json'))
    if len(manifests) != 1:
        raise ValueError('Stage one prepared version at a time')
    package = read(manifests[0])
    note = verify_package(package, directory)
    if manifests[0].name != f"note-v{note['revision']}.json":
        raise ValueError('Manifest filename must match the note revision')
    tag = tag_for(note['id'])
    release = gh.release(tag)
    if release is None:
        gh.create(tag, note['title'])
        release = gh.release(tag)
    existing = {a['name'] for a in release['assets']}
    for path in [directory / name for name in package['files']] + manifests:
        if path.name in existing:
            with tempfile.TemporaryDirectory() as temp:
                if gh.download(tag, path.name, temp).read_bytes() != path.read_bytes():
                    raise ValueError('Staged versions are immutable; increment revision')
        else:
            gh.upload(tag, path)
    return {'tag': tag, 'note_id': note['id'], 'revision': note['revision']}


class ZenodoRedirectError(ValueError):
    pass


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ZenodoRedirectError('Refusing to forward Zenodo credentials through a redirect')


class ZenodoHTTPError(RuntimeError):
    def __init__(self, method, code, headers=None):
        self.code = code
        self.zenodo_class = code
        self.headers = {k.lower(): v for k, v in (headers or {}).items()
                        if k.lower() in ('retry-after', 'x-ratelimit-limit', 'x-ratelimit-remaining',
                                         'x-ratelimit-reset') and isinstance(v, str) and len(v) <= 128}
        super().__init__(f'Zenodo {method} returned HTTP {code}; retained the receipt for recovery')


def zenodo_request_class(method, path):
    """Return only fixed labels, even for absolute bucket links and query URLs."""
    try:
        parts = urlsplit(path).path.strip('/').removeprefix('api/').split('/')
    except ValueError:
        return 'other'
    if '' in parts:
        return 'other'
    match method, parts:
        case 'GET', _:
            return 'read'
        case 'PUT', ['deposit', 'depositions', _]:
            return 'deposition-metadata'
        case 'DELETE', ['deposit', 'depositions', _, 'files', _]:
            return 'deposition-file-delete'
        case 'PUT', ['files', _, _]:
            return 'bucket-file'
        case 'POST', ['deposit', 'depositions', _, 'actions', 'publish']:
            return 'publish'
        case 'POST', ['deposit', 'depositions', _, 'actions', 'newversion']:
            return 'newversion'
        case 'POST', ['deposit', 'depositions']:
            return 'create'
        case _:
            return 'other'


class DiscoveryDeadline(TimeoutError):
    pass


class DeliveryBudgetExhausted(RuntimeError):
    """Defer to the next drain without recording a provider failure."""

    def __init__(self, message, *, acquired_draft=False, phase=None):
        super().__init__(message)
        self.acquired_draft = acquired_draft
        self.phase = phase


_discovery_deadline = ContextVar('discovery_deadline', default=None)
_zenodo_probe = ContextVar('zenodo_probe', default=False)


def remaining_time():
    deadline = _discovery_deadline.get()
    if deadline is None:
        return {}
    remaining = int((deadline - time.monotonic()) * 1000)
    if remaining <= 0:
        raise DiscoveryDeadline()
    return {'remaining_ms': remaining}


def discovery_timeout():
    return min(30, remaining_time().get('remaining_ms', 30000) / 1000)


def zenodo_request(zenodo, method, path, *args):
    """Tag transport failures from both the client and injected ports."""
    try:
        return zenodo.request(method, path, *args)
    except (ZenodoHTTPError, URLError, TimeoutError, ConnectionError, IncompleteRead) as error:
        error.zenodo_class = zenodo_class(error)
        if not hasattr(error, 'zenodo_request'):
            error.zenodo_request = zenodo_request_class(method, path)
        raise


def discovery_read(zenodo, path):
    remaining_time()
    record = zenodo_request(zenodo, 'GET', path)
    remaining_time()
    return record


def read_failure(error):
    try:
        remaining_time()
    except DiscoveryDeadline as expired:
        error = expired
    return {'reason': 'deadline' if isinstance(error, DiscoveryDeadline) else 'read_error',
            'error_class': zenodo_class(error)}


def zenodo_class(error):
    """Translate transport types only. No provider text enters a policy label."""
    if isinstance(error, (HTTPError, ZenodoHTTPError)):
        return error.code
    cause = error.reason if isinstance(error, URLError) else error
    if isinstance(cause, TimeoutError):
        return 'timeout'
    if isinstance(error, URLError) or isinstance(cause, (ConnectionError, IncompleteRead)):
        return 'reset'
    return 'reducer'


@contextmanager
def io_timeout(seconds):
    # urllib limits inactivity, not a trickling body or DNS resolution. The
    # hosted CLI runs on the POSIX main thread. Leave an enclosing alarm alone.
    if (not hasattr(signal, 'setitimer') or threading.current_thread() is not threading.main_thread()
            or signal.getitimer(signal.ITIMER_REAL)[0]):
        yield lambda: None
        return

    def cancel():
        signal.setitimer(signal.ITIMER_REAL, 0)

    def expired(*_):
        raise TimeoutError()

    previous = signal.signal(signal.SIGALRM, expired)
    try:
        signal.setitimer(signal.ITIMER_REAL, seconds)
        yield cancel
    finally:
        cancel()
        signal.signal(signal.SIGALRM, previous)


class Zenodo:
    def __init__(self, token, base='https://zenodo.org/api'):
        if base not in ('https://zenodo.org/api', 'https://sandbox.zenodo.org/api'):
            raise ValueError('Use the production or sandbox Zenodo API')
        token = token.strip()
        if not token or not token.isascii() or any(ord(c) < 33 or ord(c) == 127 for c in token):
            raise ValueError('Zenodo token must be a single ASCII token without embedded whitespace')
        self.token, self.base = token, base
        self.rate_errors = []

    def request(self, method, path, data=None):
        target = path if path.startswith('https:') else self.base + path
        if not target.startswith(self.base + '/'):
            raise ValueError('Zenodo returned a URL outside its API')
        headers = {'Authorization': 'Bearer ' + self.token, 'Accept': 'application/json'}
        if isinstance(data, (dict, list)):
            data = encode(data)
            headers['Content-Type'] = 'application/json'
        elif data is not None:
            headers['Content-Type'] = 'application/octet-stream'
        request = Request(target, method=method, data=data, headers=headers)
        started = time.monotonic()
        failures, error, retry_after = 0, None, None
        while True:
            left = remaining_time()
            plan = recovery_policy(
                'outreach.zenodo-request.v1', method=method, failures=failures,
                probe=_zenodo_probe.get(),
                elapsed_ms=int((time.monotonic() - started) * 1000), retry_after=retry_after,
                failure=zenodo_class(error) if error else None, timeout=discovery_timeout(), **left)
            if any(type(plan.get(k)) is not int or plan[k] < 0
                   for k in ('delay_ms', 'timeout_ms', 'request_ms')):
                raise ValueError('Native Zenodo request plan invalid')
            if not plan['timeout_ms']:
                if error is None:
                    raise TimeoutError()
                error.transient = plan['transient']
                raise error from None
            end = started + plan['request_ms'] / 1000
            if _discovery_deadline.get() is not None:
                end = min(end, _discovery_deadline.get())
            if plan['delay_ms']:
                delay = plan['delay_ms'] / 1000
                if delay >= end - time.monotonic():
                    remaining_time()
                    error.transient = plan['transient']
                    raise error from None
                time.sleep(delay)
            remaining_time()
            timeout = min(end - time.monotonic(), plan['timeout_ms'] / 1000)
            if timeout <= 0:
                raise TimeoutError()
            retry_after = None
            try:
                with io_timeout(timeout) as cancel:
                    with recording.open('zenodo', build_opener(NoRedirect), request, timeout=timeout) as response:
                        raw = response.read()
                        if method != 'GET':
                            # A completed write response may be our only recovery handle.
                            cancel()
                if method == 'GET':
                    remaining_time()
                    if time.monotonic() >= end:
                        raise TimeoutError()
                return json.loads(raw) if raw else None
            except HTTPError as exc:
                error = ZenodoHTTPError(method, exc.code, exc.headers)
                error.zenodo_request = zenodo_request_class(method, path)
                retry_after = error.headers.get('retry-after')
                exc.close()
                if error.code in (429, 503):
                    error.observed_at = now()
                    self.rate_errors.append(error)
                if error.code == 429:
                    # Never lose this observation to a discovery deadline.
                    error.transient = True
                    raise error from None
            except DiscoveryDeadline:
                raise
            except (URLError, TimeoutError, ConnectionError, IncompleteRead) as exc:
                error = TimeoutError() if zenodo_class(exc) == 'timeout' else ConnectionResetError()
                error.zenodo_class = zenodo_class(exc)
                error.zenodo_request = zenodo_request_class(method, path)
            failures += 1


# A misconfigured budget must not turn one discovery into an unbounded traversal.
MAX_DISCOVERY_PAGES_CEILING = 200


def validate_discovery_max_pages(value):
    if value is None:
        value = MAX_DISCOVERY_PAGES
    if type(value) is not int or not 1 <= value <= MAX_DISCOVERY_PAGES_CEILING:
        raise ValueError('Discovery page budget must be a positive integer no larger than '
                         f'{MAX_DISCOVERY_PAGES_CEILING}')
    return value


def deposition_inventory(zenodo, status, page_budget, note, *, q=None):
    """Enumerate the indexed owned deposit listing, ending only on an empty page.

    A complete traversal is an observation of the search index, not proof that
    an unindexed deposit does not exist. A page cap never establishes absence.
    """
    records, seen = [], {}
    diagnostic = {'pages': 0, 'skipped_submitted': 0, 'skipped_identity': 0, 'reason': None,
                  'unsubmitted_keywords': set()}
    evidence = {}
    for page in range(1, page_budget + 1):
        parameters = {'size': DEPOSITION_PAGE_SIZE, 'page': page,
                      'all_versions': 'true', 'sort': 'mostrecent'}
        if status is not None:
            parameters['status'] = status
        if q is not None:
            parameters['q'] = q
        query = urlencode(parameters)
        diagnostic['pages'] = page
        try:
            rows = discovery_read(zenodo, '/deposit/depositions?' + query)
        except Exception as error:
            diagnostic.update(read_failure(error), status=status, page=page)
            return records, diagnostic
        try:
            # Identity belongs to this adapter. Rust retains the result with
            # each fingerprint so either version can fence a changed ID.
            identity_matches = [
                isinstance(row, dict) and isinstance(row.get('metadata'), dict)
                and remote_note_identity(row['metadata'], note)
                for row in rows] if isinstance(rows, list) else []
            reduced = subprocess.run(
                [str(Path(__file__).resolve().parents[2] / 'rust/target/release/outreach-creation-recovery')],
                input=json.dumps({'schema': 'outreach.deposition-page.v1', 'rows': rows, 'seen': seen,
                                  'identity_matches': identity_matches, 'diagnostics': evidence,
                                  'note_id': note['id'], 'revision': str(note['revision'])}),
                text=True, capture_output=True, timeout=discovery_timeout(), check=True)
            reduced = json.loads(reduced.stdout)
            remaining_time()
            if (not isinstance(reduced.get('seen'), dict) or not isinstance(reduced.get('diagnostics'), dict)
                    or not isinstance(reduced.get('indices'), list)
                    or any(type(i) is not int or not 0 <= i < len(identity_matches) for i in reduced['indices'])
                    or any(type(reduced.get(k)) is not int for k in ('duplicate_rows', 'changed_unrelated_rows'))
                    or reduced['reason'] not in (None, 'duplicate', 'duplicate_conflict', 'malformed')):
                raise ValueError('Invalid inventory reducer result')
            seen = reduced['seen']
            evidence = reduced['diagnostics']
            diagnostic['evidence'] = evidence
        except Exception:
            diagnostic.update(read_failure(None), status=status, page=page)
            return records, diagnostic
        # Preserve keyword evidence before revision matching and deduplication:
        # a changed row can inherit older metadata and still fence a retry.
        diagnostic['unsubmitted_keywords'].update(
            keyword for row in (rows if isinstance(rows, list) else [])
            if isinstance(row, dict) and row.get('submitted') is False
            and isinstance(row.get('metadata'), dict)
            and isinstance(row['metadata'].get('keywords'), list)
            for keyword in row['metadata']['keywords'] if isinstance(keyword, str))
        for counter in ('duplicate_rows', 'changed_unrelated_rows'):
            if reduced[counter]:
                diagnostic[counter] = diagnostic.get(counter, 0) + reduced[counter]
        for index in reduced['indices']:
            row = rows[index]
            matches = identity_matches[index]
            # Search status can disagree with submitted, including publications
            # with pending edits. Retain matching identities for reconciliation
            # by actual status; only unrelated opposite-status rows are skipped.
            if (status is not None and row['submitted'] != (status == 'published') and not matches):
                diagnostic['skipped_submitted'] += 1
            elif q is not None and not matches:
                diagnostic['skipped_identity'] += 1
            # Keep all rows available for the full-listing canary check;
            # observe() admits only complete target identities as candidates.
            records.append(row)
        if reduced['reason']:
            diagnostic['reason'] = reduced['reason']
            return records, diagnostic
        if not rows:
            return records, diagnostic
    diagnostic['reason'] = 'page_cap'
    return records, diagnostic


def discovery_canary(zenodo, states):
    """Use a retained publication handle, with a fresh identity/keyword readback.

    Missing, unreadable or incompatible receipts disable narrowing. No query
    support is cached across attempts, accounts or production/sandbox endpoints.
    """
    reads = 0
    try:
        for state in states():
            remaining_time()
            if (not isinstance(state, dict) or state.get('zenodo_api') != zenodo.base
                    or not isinstance(state.get('id'), str) or not SLUG.fullmatch(state['id'])
                    or not isinstance(state.get('versions'), dict)):
                continue
            keyword = 'trureturing-note:' + state['id']
            for entry in state['versions'].values():
                if (not isinstance(entry, dict) or not entry.get('publication')
                        or not re.fullmatch(r'[1-9][0-9]*', str(entry.get('record_id', '')))):
                    continue
                if reads >= MAX_DISCOVERY_CANARY_READS:
                    return None
                reads += 1
                try:
                    record = discovery_read(zenodo, f"/deposit/depositions/{entry['record_id']}")
                except DiscoveryDeadline:
                    raise
                except Exception:
                    continue
                if (isinstance(record, dict) and str(record.get('id')) == str(entry['record_id'])
                        and record.get('submitted') is True and record.get('state') == 'done'
                        and isinstance(record.get('metadata'), dict)
                        and isinstance(record['metadata'].get('keywords'), list)
                        and keyword in record['metadata']['keywords']):
                    return str(entry['record_id']), keyword
    except subprocess.TimeoutExpired:
        raise DiscoveryDeadline() from None
    except DiscoveryDeadline:
        raise
    except Exception:
        # An unavailable retained store cannot validate a query. The ordinary
        # full inventory still has to complete before it can establish absence.
        pass
    return None


def zenodo_name(name):
    """Keep explicit family names; otherwise use the final name as the family."""
    parts = name.split()
    return name if ',' in name or len(parts) < 2 else parts[-1] + ', ' + ' '.join(parts[:-1])


def zenodo_text(value):
    """NFC, then ASCII equivalents of curly quotes/apostrophes and dashes.

    Only remote title and creator-name comparisons use this equivalence.
    Preserve accents, case, spacing and all other characters; never normalize
    outgoing metadata, artifacts or the immutable package manifest.
    """
    return unicodedata.normalize('NFC', value).translate(str.maketrans({
        **dict.fromkeys('\u2018\u2019\u201a\u201b', "'"),
        **dict.fromkeys('\u201c\u201d\u201e\u201f', '"'),
        **dict.fromkeys('\u2010\u2011\u2012\u2013\u2014\u2015', '-'),
    }))


def zenodo_metadata(note):
    return {'title': note['title'], 'upload_type': 'publication', 'publication_type': 'preprint',
            'creators': [{**c, 'name': zenodo_name(c['name'])} for c in note['creators']],
            'description': html.escape(note['abstract']),
            'access_right': 'open', 'license': note['license'], 'version': str(note['revision']),
            'publication_date': date.today().isoformat(),
            'keywords': ['trureturing', 'short note', 'trureturing-note:' + note['id']],
            'related_identifiers': [{'relation': 'isDerivedFrom', 'identifier': note['evidence_url']}],
            'prereserve_doi': True}


def remote_files(record):
    return {f['filename']: f for f in record.get('files', [])}


def check_remote_file(remote, name, data):
    if remote[name].get('checksum', '').removeprefix('md5:') != hashlib.md5(data).hexdigest():
        raise ValueError('Zenodo uploaded file differs: ' + name)


def check_remote_files(record, package, directory):
    remote = remote_files(record)
    if set(remote) != set(package['files']):
        raise ValueError('Zenodo file inventory differs from this note version')
    for name in package['files']:
        check_remote_file(remote, name, (Path(directory) / name).read_bytes())


def remote_note_identity(actual, note):
    """The same note keyword, exact version, title and ordered creator names."""
    creators = actual.get('creators', [])
    return (isinstance(actual.get('keywords'), list)
            and 'trureturing-note:' + note['id'] in actual['keywords']
            and actual.get('version') == str(note['revision'])
            and isinstance(actual.get('title'), str)
            and zenodo_text(actual['title']) == zenodo_text(note['title'])
            and isinstance(creators, list) and len(creators) == len(note['creators'])
            and all(isinstance(found, dict) and isinstance(found.get('name'), str)
                    and zenodo_name(zenodo_text(found['name'])) == zenodo_name(zenodo_text(expected['name']))
                    for found, expected in zip(creators, note['creators'])))


def creation_diagnostics(discovery, addition=None, *, source=None, response=None):
    """Best-effort evidence; projection failures must never interrupt recovery."""
    request = {'schema': 'outreach.creation-diagnostics.v1', 'discovery': discovery,
               'addition': addition}
    if source is not None:
        request.update(source=source, response=response)
    try:
        result = subprocess.run(
            [str(Path(__file__).resolve().parents[2] / 'rust/target/release/outreach-creation-recovery')],
            input=json.dumps(request), text=True, capture_output=True, timeout=discovery_timeout(), check=True)
        response = json.loads(result.stdout)
        return response if isinstance(response, dict) else {}
    except Exception:
        return {}


def newversion_draft_recovery(prior, state, note, draft=None, *, original_record_id=None, parent=None,
                              candidate=None):
    """Adapt direct Zenodo reads to the Rust new-version recovery policy."""
    request = {'schema': 'outreach.newversion-draft.v1', 'prior': prior,
               'versions': state['versions'], 'revision': str(note['revision']), 'note_id': note['id']}
    if draft is not None:
        request['draft'] = draft
    if original_record_id is not None:
        request['original_record_id'] = original_record_id
    if parent is not None:
        request['parent'] = parent
    if candidate is not None:
        request['candidate'] = candidate
    result = subprocess.run(
        [str(Path(__file__).resolve().parents[2] / 'rust/target/release/outreach-creation-recovery')],
        input=json.dumps(request), text=True, capture_output=True, timeout=discovery_timeout(), check=True)
    response = json.loads(result.stdout)
    if (response.get('schema') != request['schema']
            or response.get('action') not in {'read', 'read_parent', 'adopt', 'newversion_no_draft',
                                              'newversion_draft_rejected', 'malformed'}):
        raise ValueError('Native new-version recovery result invalid')
    return response


def newversion_inventory_recovery(parent, rows, state, note, original_record_id):
    """Transport the inventory to Rust's shared parent/draft adoption gate."""
    result = subprocess.run(
        [str(Path(__file__).resolve().parents[2] / 'rust/target/release/outreach-creation-recovery')],
        input=json.dumps({'schema': 'outreach.newversion-inventory.v1', 'parent': parent,
                          'rows': rows, 'versions': state['versions'], 'note_id': note['id'],
                          'revision': str(note['revision']), 'original_record_id': original_record_id}),
        text=True, capture_output=True, timeout=discovery_timeout(), check=True)
    return json.loads(result.stdout)


def empty_creation_recovery(entry, prior, counts, full, recovery_seconds, stamp, note_id,
                            unsubmitted_keywords):
    """Supply completed inventory evidence to the shared Rust retry policy."""
    request = {'schema': 'outreach.empty-creation.v1', 'entry': entry,
               'note_id': note_id,
               'inventory': {**counts, 'complete': True, 'full': full,
                             'unsubmitted_keywords': sorted(unsubmitted_keywords)},
               'recovery_seconds': recovery_seconds, 'observed_at': stamp}
    if prior is not None:
        request['prior'] = prior
    result = subprocess.run(
        [str(Path(__file__).resolve().parents[2] / 'rust/target/release/outreach-creation-recovery')],
        input=json.dumps(request), text=True, capture_output=True, timeout=discovery_timeout(), check=True)
    response = json.loads(result.stdout)
    if (response.get('schema') != request['schema']
            or response.get('action') not in {'empty', 'too_young', 'full_inventory', 'retry',
                                              'retry_consumed', 'incomplete',
                                              'newversion_draft_rejected', 'newversion_no_draft', 'malformed'}):
        raise ValueError('Native empty-creation recovery result invalid')
    return response['action']


def check_remote_metadata(record, note):
    actual = record['metadata']
    if (not remote_note_identity(actual, note)
            or any(any(found.get(k) != v for k, v in expected.items() if k != 'name')
                   for found, expected in zip(actual.get('creators', []), note['creators']))
            or actual.get('upload_type') != 'publication'
            or actual.get('publication_type') != 'preprint'
            or actual.get('access_right') != 'open' or actual.get('license') != note['license']):
        raise ValueError('Zenodo metadata differs from this note')


def discovery_checkpoint(operation, entry, discovery, **clock):
    response = recovery_policy('outreach.discovery.v1', operation=operation,
                               entry=entry, discovery=discovery, observed_at=now(), **clock)
    if not isinstance(response.get('entry'), dict) or type(response.get('budget_ms')) is not int:
        raise ValueError('Native discovery checkpoint invalid')
    if operation == 'begin' and not response['budget_ms']:
        raise DeliveryBudgetExhausted('Insufficient time to start Zenodo discovery')
    entry.clear()
    entry.update(response['entry'])
    return response['budget_ms']


def discover_creation(note, package, directory, state, entry, previous, save, zenodo,
                      recovery_seconds=DEFAULT_CREATION_RECOVERY_SECONDS, *, retained_states=None,
                      discovery_max_pages=None, drain_deadline=None):
    """Reconcile uncertain creation and durably fence its single retry."""
    validate_recovery_seconds(recovery_seconds)
    page_budget = validate_discovery_max_pages(discovery_max_pages)
    counts = {'draft_candidates': 0, 'published_candidates': 0, 'pages': 0, 'skipped_submitted': 0}
    private = creation_diagnostics(entry.get('discovery'))
    started = time.monotonic()
    clock = {}
    if drain_deadline is not None:
        reserve = publication_windows()['newversion_ms' if previous else 'request_ms']
        clock['remaining_ms'] = max(0, int((drain_deadline - started) * 1000) - reserve)
    budget = discovery_checkpoint('begin', entry, {**counts, **private}, **clock)
    save(state)

    def attention(reason, **evidence):
        discovery_checkpoint('finish', entry, {**counts, **private, 'reason': reason, **evidence})
        save(state)
        error = RuntimeError('Zenodo recovery needs_attention: ' + ', '.join(f'{k}={v}' for k, v in counts.items()))
        error.zenodo_class = entry['discovery'].get('error_class')
        error.zenodo_request = 'other' if error.zenodo_class == 'reducer' else 'read'
        raise error from None

    token = _discovery_deadline.set(started + budget / 1000)
    try:
        remaining_time()
        return reconcile_creation(note, package, directory, state, entry, previous, save, zenodo,
                                  recovery_seconds, retained_states, page_budget, counts, private, attention,
                                  drain_deadline)
    except DiscoveryDeadline:
        attention('deadline')
    finally:
        _discovery_deadline.reset(token)


def reconcile_creation(note, package, directory, state, entry, previous, save, zenodo,
                       recovery_seconds, retained_states, page_budget, counts, private, attention,
                       drain_deadline):
    full = False
    candidates = {'draft': {}, 'published': {}}
    observed_rows = []
    unsubmitted_keywords = set()

    def observe(rows, diagnostic, *, count_pages=True):
        # Public discovery counts describe the selected inventory. Canary
        # probes are validation reads and stay private; their matching rows are
        # still retained so an unusual index response can fence creation.
        unsubmitted_keywords.update(diagnostic.get('unsubmitted_keywords', []))
        private.update(creation_diagnostics(private, diagnostic.get('evidence')))
        if count_pages:
            counts['pages'] += diagnostic['pages']
            counts['skipped_submitted'] += diagnostic['skipped_submitted']
            for counter in ('duplicate_rows', 'changed_unrelated_rows'):
                if diagnostic.get(counter):
                    counts[counter] = counts.get(counter, 0) + diagnostic[counter]
        if count_pages and diagnostic['skipped_identity']:
            counts['skipped_identity'] = counts.get('skipped_identity', 0) + diagnostic['skipped_identity']
        for row in rows:
            observed_rows.append(row)
            if remote_note_identity(row['metadata'], note):
                actual_status = 'published' if row['submitted'] else 'draft'
                candidates[actual_status][str(row['id'])] = row
        for kind, matches in candidates.items():
            counts[kind + '_candidates'] = len(matches)
        if sum(len(matches) for matches in candidates.values()) > 1:
            attention('ambiguous')
        for matches in candidates.values():
            if matches:
                private['candidate_id'] = next(iter(matches))

    def inventory(status, *, q=None, cached=None):
        rows, diagnostic = (cached if cached is not None else
                            deposition_inventory(zenodo, status, page_budget, note, q=q))
        observe(rows, diagnostic)
        if diagnostic['reason']:
            # A prior published version plus a directly verified latest draft
            # has a stronger recovery handle than the search index. Keep the
            # adoption deferral until both status listings reconcile, but do
            # not consume the finite retry budget while the index is known to
            # be incomplete and no matching publication has been observed.
            waiting_for_inventory = (prior is not None and direct_draft is not None
                                      and not candidates['published']
                                      and diagnostic['reason'] in {
                                          'page_cap', 'duplicate', 'duplicate_conflict', 'read_error', 'malformed'})
            evidence = {key: diagnostic[key] for key in ('error_class', 'status', 'page') if key in diagnostic}
            attention('newversion_waiting_inventory' if waiting_for_inventory else diagnostic['reason'], **evidence)
        return rows

    def contains_canary(rows):
        return canary is not None and any(
            str(row['id']) == canary[0] and row['submitted'] and row.get('state') == 'done'
            and isinstance(row['metadata'].get('keywords'), list)
            and canary[1] in row['metadata']['keywords'] for row in rows)

    def full_inventory():
        nonlocal full
        rows = inventory('draft')
        # Published records with pending edits can appear among drafts even
        # when filtering works. Only the verified canary establishes coverage.
        if not contains_canary(rows):
            inventory('published')
        full = True

    def read_record(path, expected_id=None, *, source=None):
        try:
            record = discovery_read(zenodo, path)
        except Exception as error:
            attention(**read_failure(error))
        if source is not None:
            private.update(creation_diagnostics(private, source=source, response=record))
        if (not isinstance(record, dict) or not isinstance(record.get('metadata'), dict)
                or not re.fullmatch(r'[1-9][0-9]*', str(record.get('id', '')))
                or type(record.get('submitted')) is not bool):
            attention('malformed')
        if expected_id is not None and str(record['id']) != str(expected_id):
            attention('identity_mismatch')
        return record

    def draft_decision(*args, **kwargs):
        try:
            return newversion_draft_recovery(*args, **kwargs)
        except Exception:
            attention(**read_failure(None))

    # A lost newversion response has a stronger handle than the search index.
    # The concept's direct latest_draft may still inherit the previous revision's
    # metadata. Its status and concept handle, rather than mutable metadata,
    # decide whether it is safe to adopt.
    prior = direct_draft = None
    if previous:
        prior = read_record(f"/deposit/depositions/{previous['record_id']}", previous['record_id'], source='prior_get')
        keywords = prior['metadata'].get('keywords')
        if (not prior['submitted'] or not isinstance(keywords, list)
                or 'trureturing-note:' + note['id'] not in keywords):
            attention('identity_mismatch')
        decision = draft_decision(prior, state, note)
        if decision['action'] == 'read':
            record = read_record(decision['path'], decision['record_id'], source='draft_get')
            decision = draft_decision(prior, state, note, record)
            if decision['action'] == 'adopt':
                # Keep this stronger handle even with inherited metadata, but
                # check both listings for a publication before adopting it.
                direct_draft = record
                candidates['draft'][str(record['id'])] = record
                private['candidate_id'] = str(record['id'])
        if decision['action'] == 'malformed':
            attention('malformed')

    # Resume by handle. Earlier offsets cannot supply fresh coverage of a
    # moving search index, so repeat the listings even after a successful GET.
    candidate_id = entry['discovery'].get('candidate_id')
    if candidate_id and candidate_id not in candidates['draft']:
        record = read_record(f'/deposit/depositions/{candidate_id}', candidate_id, source='draft_get')
        try:
            status = recovery_policy(
                'outreach.discovery-candidate.v1', timeout=discovery_timeout(),
                candidate_id=candidate_id, record=record, prior=prior, versions=state['versions'],
                original_record_id=previous['record_id'] if previous else None,
                revision=str(note['revision']), note_id=note['id'],
                identity_matches=remote_note_identity(record['metadata'], note))['status']
        except Exception:
            attention(**read_failure(None))
        if status not in candidates:
            attention('identity_mismatch')
        candidates[status][str(candidate_id)] = record
        private['candidate_id'] = candidate_id

    # Legacy search field names vary across backends. Validate the same form
    # against a known publication on every attempt before trusting an empty
    # narrowed inventory. Probes also retain target identities: even a failed
    # probe can reveal an existing deposit and must fence another creation.
    canary = discovery_canary(zenodo, retained_states or (lambda: [state]))
    query = probe = None
    if canary is not None:
        _, keyword = canary
        for index, form in enumerate(DISCOVERY_QUERY_FORMS):
            rows, diagnostic = deposition_inventory(zenodo, 'published', min(page_budget, MAX_DISCOVERY_PROBE_PAGES),
                                                   note, q=form.format(keyword))
            observe(rows, diagnostic, count_pages=False)
            if diagnostic['reason'] == 'deadline':
                attention('deadline', status='published', page=diagnostic['page'], probe=index)
            if diagnostic['reason'] is None and contains_canary(rows):
                private['query_form_index'] = index
                query = form.format('trureturing-note:' + note['id'])
                if query == form.format(keyword):
                    probe = rows, diagnostic
                break
    if query is not None:
        # A published canary validates only published search documents. Read
        # both statuses, then require full coverage before replacement creation.
        inventory('draft', q=query)
        inventory('published', q=query, cached=probe)
    else:
        full_inventory()

    def reconcile_inventory_drafts():
        nonlocal prior
        if previous:
            prior = read_record(f"/deposit/depositions/{previous['record_id']}",
                                previous['record_id'], source='prior_get')
            try:
                ids = newversion_inventory_recovery(prior, observed_rows, state, note, previous['record_id'])
            except Exception:
                attention(**read_failure(None))
            for record_id in ids:
                candidates['draft'][record_id] = next(row for row in observed_rows if str(row['id']) == record_id)
                private['candidate_id'] = record_id
            counts['draft_candidates'] = len(candidates['draft'])
            if sum(len(matches) for matches in candidates.values()) > 1:
                attention('ambiguous')

    reconcile_inventory_drafts()

    def empty_decision():
        try:
            result = empty_creation_recovery(
                entry, prior, counts, full, recovery_seconds, stamp, note['id'], unsubmitted_keywords)
            remaining_time()
            return result
        except Exception:
            attention(**read_failure(None))

    retry_decision = None
    stamp = now()
    if not any(candidates.values()):
        retry_decision = empty_decision()
        if retry_decision == 'full_inventory':
            # Draft indexing may differ from the published canary. A full
            # traversal can find inherited drafts and fences first creation.
            full_inventory()
            reconcile_inventory_drafts()
            retry_decision = empty_decision()
    if candidates['published']:
        candidate = next(iter(candidates['published'].values()))
        record = read_record(f"/deposit/depositions/{int(candidate['id'])}", candidate['id'], source='draft_get')
        if not record['submitted'] or not record.get('doi'):
            attention('verification')
        if prior and not any(prior.get(key) and str(prior[key]) == str(record.get(key))
                             for key in ('conceptrecid', 'conceptdoi')):
            attention('identity_mismatch')
        # A published record is immutable. Verify before adopting its ID;
        # a metadata/file mismatch must never fall through to creation.
        try:
            check_remote_metadata(record, note)
            check_remote_files(record, package, directory)
        except (ValueError, KeyError, TypeError):
            attention('verification')
    elif candidates['draft']:
        candidate = next(iter(candidates['draft'].values()))
        record = read_record(f"/deposit/depositions/{int(candidate['id'])}", candidate['id'], source='draft_get')
        if prior:
            # Reread both retained handles immediately before adoption. The
            # listing and the POST response never supply their own anchor.
            prior = read_record(f"/deposit/depositions/{previous['record_id']}",
                                previous['record_id'], source='prior_get')
            decision = draft_decision(prior, state, note, candidate=record,
                                      original_record_id=previous['record_id'])
            if decision['action'] != 'adopt':
                attention(decision['action'])
        elif not remote_note_identity(record['metadata'], note) or record['submitted']:
            attention('identity_mismatch')
    else:
        if retry_decision == 'empty':
            entry['discovery_empty_at'] = stamp
            attention('newversion_no_draft' if prior else 'empty')
        # Enforce both clocks at the final creation decision, including
        # manual dispatch and retry_failed. Adoption above needs no delay.
        if retry_decision == 'too_young':
            attention('too_young')
        if retry_decision != 'retry':
            attention(retry_decision)
        remaining_time()
        if not publication_fits(drain_deadline, 'newversion' if previous else 'request'):
            # We observed an empty inventory, but cannot spend the single POST permit.
            reason = 'newversion_no_draft' if previous else 'empty'
            discovery_checkpoint('defer', entry, {**counts, **private, 'reason': reason})
            save(state)
            raise DeliveryBudgetExhausted('Insufficient time for replacement creation')
        discovery_checkpoint('finish', entry, {**counts, **private})
        entry.update(phase='creating', creation_retry_attempted_at=stamp, discovery_attempts=0)
        entry.pop('discovery_attempted_at', None)
        # This durable marker consumes the single retry BEFORE the POST.
        # A lost response/save can be discovered, but cannot cause a third POST.
        save(state)
        return None
    remaining_time()
    discovery_checkpoint('finish', entry, {**counts, **{key: value for key, value in private.items()
                                                       if key == 'query_form_index'}})
    entry.pop('discovery_empty_at', None)
    entry.update(record_id=record['id'], phase='uploading')
    save(state)
    return record


@cache
def publication_windows():
    windows = recovery_policy('outreach.zenodo-windows.v1')
    if any(type(windows.get(key)) is not int or windows[key] <= 0
           for key in ('request_ms', 'newversion_ms', 'publish_ms')):
        raise ValueError('Native Zenodo time windows invalid')
    return windows


def publication_fits(deadline, operation='request'):
    if deadline is None:
        return True
    window = publication_windows()[operation + '_ms']
    return deadline - time.monotonic() >= window / 1000


def publication_request(zenodo, *args, deadline=None, acquired_draft=False, phase=None):
    if not publication_fits(deadline):
        raise DeliveryBudgetExhausted('Insufficient time for Zenodo request',
                                      acquired_draft=acquired_draft, phase=phase)
    return zenodo_request(zenodo, *args)


def create_deposition(metadata, state, entry, previous, save, zenodo, note):
    # Both callers reserved the POST and its reconciliation reads before
    # saving the intent. A slow save must not consume the only retry.
    request = partial(publication_request, zenodo)
    try:
        response = (request('POST', f"/deposit/depositions/{previous['record_id']}/actions/newversion")
                    if previous else request('POST', '/deposit/depositions', {'metadata': metadata}))
    except ZenodoHTTPError as error:
        if error.code in (400, 401, 403, 404, 422):
            entry.update(phase='needs_attention' if entry.get('creation_retry_attempted_at') else 'creation_rejected',
                         response_code=error.code)
            if entry.get('creation_retry_attempted_at'):
                entry['discovery'] = {**entry['discovery'], 'reason': 'retry_consumed'}
                entry['discovery_pending'] = True
            save(state)
        raise
    if previous:
        # Keep raw observations in memory until the identity decision. Successful
        # adoption has no diagnostic subprocess or intermediate release write.
        observations = [('newversion_post', response)]
        record = prior = response
        reason = None
        failure = {}
        try:
            decision = newversion_draft_recovery(prior, state, note, original_record_id=previous['record_id'])
            if decision['action'] == 'read_parent':
                parent = request('GET', decision['path'])
                observations.append(('prior_get', parent))
                decision = newversion_draft_recovery(
                    prior, state, note, original_record_id=previous['record_id'], parent=parent)
            if decision['action'] in {'newversion_no_draft', 'malformed'}:
                prior = request('GET', f"/deposit/depositions/{previous['record_id']}")
                observations.append(('prior_get', prior))
                decision = newversion_draft_recovery(prior, state, note, original_record_id=previous['record_id'])
            if decision['action'] == 'read':
                record = request('GET', decision['path'])
                observations.append(('draft_get', record))
                parent = request('GET', f"/deposit/depositions/{previous['record_id']}")
                observations.append(('prior_get', parent))
                decision = newversion_draft_recovery(parent, state, note, candidate=record,
                                                   original_record_id=previous['record_id'])
            if decision['action'] != 'adopt':
                # A malformed parent GET can request another parent read. It
                # never becomes an unknown, non-retryable discovery reason.
                reason = ('malformed' if decision['action'] in {'read', 'read_parent'} else decision['action'])
                if reason == 'newversion_no_draft' and 'creation_retry_attempted_at' in entry:
                    reason = 'retry_consumed'
        except Exception as error:
            reason = 'read_error'
            failure['error_class'] = zenodo_class(error)
        if reason is not None:
            evidence = entry.get('discovery', {})
            for source, observed in observations:
                evidence = {**evidence, **creation_diagnostics(evidence, source=source, response=observed)}
            try:
                discovery_checkpoint('post', entry, {**evidence, 'reason': reason, **failure})
            except (RuntimeError, ValueError):
                # Preserve the pre-existing fail-closed receipt even when the
                # native process itself was the failed read after a POST.
                entry.update(phase='needs_attention', discovery_pending=True,
                             discovery={**evidence, 'reason': 'read_error', 'error_class': 'reducer'})
            save(state)
            error = RuntimeError('Zenodo new-version recovery needs_attention')
            error.zenodo_class = entry['discovery'].get('error_class')
            error.zenodo_request = 'other' if error.zenodo_class == 'reducer' else 'read'
            raise error
    else:
        record = response
    entry.update(record_id=record['id'], phase='uploading')
    # Evidence is no longer needed once the recovery handle is durable.
    entry.pop('discovery', None)
    save(state)


def publish(package, directory, state, save, zenodo, recover_record=None, reuse_draft_from=None, reserve_only=False,
            *, discover=False, recovery_seconds=DEFAULT_CREATION_RECOVERY_SECONDS, retained_states=None,
            discovery_max_pages=None, drain_deadline=None):
    """Save remote identity before upload/publish; never blindly repeat creation."""
    validate_recovery_seconds(recovery_seconds)
    validate_discovery_max_pages(discovery_max_pages)
    note = verify_package(package, directory)
    if state is None:
        state = {'schema_version': 'short-note-state.v1', 'id': note['id'],
                 'zenodo_api': zenodo.base, 'versions': {}, 'preferred': 'note'}
    if state['id'] != note['id'] or state['zenodo_api'] != zenodo.base:
        raise ValueError('Note identity or production/sandbox destination changed')
    revision = str(note['revision'])
    package_id = hashlib.sha256(encode(package)).hexdigest()
    entry = state['versions'].get(revision)
    had_record = bool(entry and entry.get('record_id'))
    if entry and entry['package_id'] != package_id:
        raise ValueError('A note revision is immutable; prepare a new revision')
    if entry and entry.get('record_id') and recover_record is not None and str(entry['record_id']) != str(recover_record):
        raise ValueError('Recovery must retain the recorded Zenodo draft ID')
    if entry and entry.get('publication'):
        return state
    published = [int(v) for v, value in state['versions'].items() if value.get('publication')]
    previous = state['versions'][str(max(published))] if published else None
    if any(int(v) > note['revision'] for v in state['versions']):
        raise ValueError('Cannot publish an older revision after a newer one')
    if (recover_record is not None and reuse_draft_from is None
            and (entry is None or entry['phase'] == 'creation_rejected')):
        raise ValueError('Recovery needs a retained creation intent for this exact revision')
    metadata = zenodo_metadata(note)
    request = partial(publication_request, zenodo, deadline=drain_deadline)
    if entry is None or entry['phase'] == 'creation_rejected':
        if reuse_draft_from is not None and (type(reuse_draft_from) is not int or not 0 < reuse_draft_from < note['revision']):
            raise ValueError('Reuse must name an earlier unpublished artifact revision')
        for number, pending in state['versions'].items():
            if (number != revision and not pending.get('publication')
                    and pending.get('phase') not in ('superseded', 'creation_rejected')
                    and number != str(reuse_draft_from)):
                raise ValueError('Resolve the existing unpublished draft or explicitly reuse it before another revision')
        entry = {'package_id': package_id, 'phase': 'creating', 'requested_at': now()}
        if reuse_draft_from is not None:
            old = state['versions'].get(str(reuse_draft_from))
            if not old or old.get('publication') or old.get('phase') == 'superseded':
                raise ValueError('Reuse must select an existing unpublished draft revision')
            if old.get('record_id') and recover_record is not None and str(old['record_id']) != str(recover_record):
                raise ValueError('Recovery must retain the recorded Zenodo draft ID')
            record_id = old.get('record_id') or recover_record
            if not record_id:
                raise ValueError('Recover the uncertain draft ID before reusing it')
            record = request('GET', f'/deposit/depositions/{int(record_id)}')
            if record.get('submitted'):
                raise ValueError('This draft was already published; recover its receipt before revising')
            if 'trureturing-note:' + note['id'] not in record.get('metadata', {}).get('keywords', []):
                raise ValueError('Draft reuse must retain the same note identity')
            if previous:
                prior = request('GET', f"/deposit/depositions/{previous['record_id']}")
                # Verify ownership as the explicitly selected source revision;
                # the ID transfer below supersedes that revision atomically.
                decision = newversion_draft_recovery(
                    prior, state, {**note, 'revision': reuse_draft_from}, candidate=record,
                    original_record_id=previous['record_id'])
                if decision['action'] != 'adopt':
                    raise ValueError('Draft reuse must retain the existing Zenodo concept')
            elif not old.get('record_id') and record['metadata'].get('version') != str(reuse_draft_from):
                raise ValueError('Recovered draft is not the requested original revision')
            old.update(phase='superseded', superseded_by=note['revision'], record_id=record['id'])
            entry.update(phase='uploading', record_id=record['id'], reused_draft_from=reuse_draft_from)
        elif not publication_fits(drain_deadline, 'newversion' if previous else 'request'):
            raise DeliveryBudgetExhausted('Insufficient time for Zenodo creation')
        state['versions'][revision] = entry
        save(state)
        if not entry.get('record_id'):
            create_deposition(metadata, state, entry, previous, save, zenodo, note)
    elif not entry.get('record_id'):
        if discover and recover_record is None and reuse_draft_from is None:
            record = discover_creation(note, package, directory, state, entry, previous, save, zenodo, recovery_seconds,
                                       retained_states=retained_states, discovery_max_pages=discovery_max_pages,
                                       drain_deadline=drain_deadline)
            if record is None:
                create_deposition(metadata, state, entry, previous, save, zenodo, note)
        elif recover_record is None:
            raise RuntimeError('Uncertain Zenodo creation: inspect the account and rerun with --recover-record ID; no second deposit was created')
        else:
            record = request('GET', f'/deposit/depositions/{int(recover_record)}')
            marker = 'trureturing-note:' + note['id']
            if (marker not in record.get('metadata', {}).get('keywords', [])
                    or (not previous and record.get('metadata', {}).get('version') != revision)):
                raise ValueError('Recovery record is not this note/version')
            if previous and str(record['id']) == str(previous['record_id']):
                raise ValueError('Recovery must name the new draft, not the old published version')
            if previous:
                prior_record = request('GET', f"/deposit/depositions/{previous['record_id']}")
                decision = newversion_draft_recovery(
                    prior_record, state, note, candidate=record, original_record_id=previous['record_id'])
                if decision['action'] != 'adopt':
                    raise ValueError('Recovery must use the existing concept\'s latest draft')
            entry['record_id'], entry['phase'] = record['id'], 'uploading'
            entry.pop('discovery', None)
            save(state)
    path = f"/deposit/depositions/{entry['record_id']}"

    def request(*args):
        return publication_request(zenodo, *args, deadline=drain_deadline,
                                   acquired_draft=not had_record, phase=entry['phase'])

    def readback_action(record=None, **failure):
        observed = {key: record.get(key) for key in ('id', 'submitted')} if isinstance(record, dict) else {}
        return recovery_policy('outreach.zenodo-readback.v1', entry={'record_id': entry['record_id']},
                               record=observed, **failure).get('action')

    def confirm_put(error, name, data):
        if readback_action(failure=error.zenodo_class, zenodo_request=error.zenodo_request) != 'read':
            return None
        # Use the single-attempt GET plan, including through the rate wrapper.
        token = _zenodo_probe.set(True)
        try:
            observed = request('GET', path)
        finally:
            _zenodo_probe.reset(token)
        if readback_action(observed) != 'upload':
            return None
        if name is None:
            check_remote_metadata(observed, note)
            # The earlier POST may have a different date. Use this PUT's payload
            # and keep the title and creator-name normalization applied above.
            for key, expected in data['metadata'].items():
                if key == 'title':
                    continue
                actual = observed['metadata'][key]
                if key == 'creators':
                    # Supplied values were checked above. Reject stale extra attributes too.
                    if any(found.keys() != sent.keys() for found, sent in zip(actual, expected, strict=True)):
                        return None
                    continue
                if key == 'prereserve_doi' and isinstance(actual, dict):
                    # Zenodo expands the request flag into a DOI reservation.
                    if str(actual.get('recid', observed['id'])) != str(observed['id']):
                        return None
                    doi = actual.get('doi')
                    actual = isinstance(doi, str) and bool(doi.strip())
                if type(actual) is not type(expected) or actual != expected:
                    return None
        else:
            check_remote_file(remote_files(observed), name, data)
        return observed

    def upload_put(target, data, *, name=None):
        try:
            return request('PUT', target, data)
        except (ZenodoHTTPError, URLError, TimeoutError) as error:
            try:
                confirmed = confirm_put(error, name, data)
            except Exception:
                # An unavailable, late or inconclusive read must leave the PUT failure intact.
                confirmed = None
            if confirmed is None:
                raise
            return confirmed

    record = request('GET', path)
    action = readback_action(record)
    if action not in ('upload', 'verify'):
        raise ValueError('Zenodo receipt identity or submission state differs')
    if action == 'upload':
        record = upload_put(path, {'metadata': metadata})
        # A new Zenodo version inherits old files. Replace its draft file set only.
        for old in record.get('files', []):
            request('DELETE', f"{path}/files/{quote(str(old['id']), safe='')}")
        bucket = record['links']['bucket']
        for name in package['files']:
            upload_put(bucket + '/' + quote(name), (Path(directory) / name).read_bytes(), name=name)
        record = request('GET', path)
        check_remote_files(record, package, directory)
        check_remote_metadata(record, note)
        reserved = record.get('metadata', {}).get('prereserve_doi', {})
        if reserve_only:
            if not isinstance(reserved, dict) or not reserved.get('doi'):
                raise ValueError('Zenodo has not returned a reserved DOI')
            entry.update(phase='doi-reserved', reserved_doi=reserved['doi'], reserved_at=now())
            save(state)
            return state
        if not publication_fits(drain_deadline, 'publish'):
            raise DeliveryBudgetExhausted('Insufficient time for Zenodo publication and verification',
                                          acquired_draft=not had_record, phase=entry['phase'])
        entry['phase'] = 'publishing'
        save(state)
        request('POST', path + '/actions/publish')
        # The publication window already includes verification of this POST.
        record = publication_request(zenodo, 'GET', path)
    check_remote_files(record, package, directory)
    if not record.get('submitted') or not record.get('doi'):
        raise ValueError('Zenodo has not returned a published DOI')
    check_remote_metadata(record, note)
    paper = {'id': note['id'], 'problem_ids': note['problem_ids'], 'topic': note['topic'],
             'title': note['title'], 'authors': ', '.join(c['name'] for c in note['creators']),
             'date': record['metadata']['publication_date'], 'url': 'https://doi.org/' + record['doi'],
             'venue': 'Zenodo', 'status': 'preprint', 'summary': note['summary'],
             'evidence_url': note['evidence_url']}
    validate_publication(paper)
    entry.update(phase='published', doi=record['doi'], concept_doi=record.get('conceptdoi'),
                 publication=paper, completed_at=now())
    if state['preferred'] == 'note':
        state['publication'] = paper
    save(state)
    return state


def promote(state, paper):
    validate_publication(paper)
    if state is None or paper['id'] != state['id'] or not state.get('publication'):
        raise ValueError('A later paper must replace an existing stable note identity')
    if state['publication'] == paper and state['preferred'] == 'paper':
        return state
    state = copy.deepcopy(state)
    state.setdefault('previous_publications', []).append(state['publication'])
    state.update(preferred='paper', publication=paper)
    return state


def pages_feed(gh, directory):
    """Read the last recoverable public feed without changing remote state."""
    release = gh.release('research-updates')
    names = {a['name'] for a in release['assets']} if release else set()
    filename = ('research-updates.pending.json' if 'research-updates.pending.json' in names
                else 'research-updates.v1.json')
    if filename in names:
        feed = read(gh.download('research-updates', filename, directory))
    elif not names:
        raw = gh.run('api', f'repos/{PAGES}/contents/site/assets/research-updates.json?ref=dev')
        feed = json.loads(base64.b64decode(json.loads(raw)['content']))
    else:
        raise ValueError('Public release has no feed or recovery asset; inspect it before replacing content')
    validate_feed(feed)
    return feed, release, names


def pages_authored_publications(gh):
    """Read the independent paper catalog that Pages merges with our feed."""
    raw = gh.run('api', f'repos/{PAGES}/contents/site/assets/research-news.json?ref=dev')
    catalog = json.loads(base64.b64decode(json.loads(raw)['content']))
    if not isinstance(catalog, dict) or not isinstance(catalog.get('publications'), list):
        raise ValueError('Unexpected Pages authored publication catalog')
    return catalog['publications']


def is_pages_publication(paper):
    """Research shows arXiv or formal acceptance/publication, never Zenodo."""
    parts = urlsplit(url(paper['url']))
    identity = publication_identity(paper['url'])
    if (parts.hostname in ('zenodo.org', 'www.zenodo.org')
            or identity.startswith('doi:10.5281/zenodo.')):
        return False
    return (identity.startswith('arxiv:') or paper.get('status', '').lower().split(' / ')[0]
            in ('accepted', 'accepted poster', 'published'))


def pages_note(note):
    """Keep the verified Mathesis reading entry; Mathesis displays the DOI."""
    if not note or not note.get('mathesis_url'):
        return None
    return {key: copy.deepcopy(note[key]) for key in
            ('id', 'problem_ids', 'title', 'revision', 'evidence_url', 'mathesis_url')}


def project_pages_feed(feed):
    """Destination-specific view; do not alter the full scientific handoff."""
    validate_feed(feed)
    return {**copy.deepcopy(feed),
            'publications': [copy.deepcopy(p) for p in feed['publications'] if is_pages_publication(p)],
            'notes': [pages_note(n) for n in feed.get('notes', []) if n.get('mathesis_url')]}


def deliver_feed(replacement, gh):
    """Publish a complete, validated projection with a recoverable asset swap."""
    validate_feed(replacement)
    if not replacement.get('updated_at') or len(encode(replacement)) > MAX_FEED_BYTES:
        raise ValueError('Released feed needs a timestamp and must fit in 8 MiB')
    replacement = project_pages_feed(replacement)
    with tempfile.TemporaryDirectory() as temp:
        feed, release, names = pages_feed(gh, temp)
        asset, pending = 'research-updates.v1.json', 'research-updates.pending.json'
        def dispatch():
            gh.run('api', f'repos/{PAGES}/dispatches', '--method', 'POST',
                   '-f', 'event_type=research-updates')
        if pending in names:
            current = Path(temp) / asset
            current.write_bytes(encode(feed))
            gh.upload('research-updates', current, replace=True)
            dispatch()
            gh.delete_asset('research-updates', pending)
        replacement = copy.deepcopy(replacement)
        if all(feed.get(k, []) == replacement.get(k, []) for k in ('publications', 'collaborations', 'notes')):
            replacement = feed if feed.get('updated_at') else replacement
            if pending in names or asset in names:
                if pending not in names:
                    dispatch()
                return {'status': 'dispatch_accepted', 'feed_updated_at': replacement['updated_at'],
                        'dispatch_accepted_at': now()}
        path = Path(temp) / asset
        path.write_bytes(encode(replacement))
        if release is None:
            gh.create('research-updates', 'Public research updates')
        pending_path = Path(temp) / pending
        pending_path.write_bytes(path.read_bytes())
        gh.upload('research-updates', pending_path)
        gh.upload('research-updates', path, replace=True)
        dispatch()
        # This only acknowledges dispatch. A later build may fail; callers
        # must read the served publication index before considering it done.
        gh.delete_asset('research-updates', pending)
        return {'status': 'dispatch_accepted', 'feed_updated_at': replacement['updated_at'],
                'dispatch_accepted_at': now()}


def sync_pages(state, gh):
    if state['zenodo_api'] != 'https://zenodo.org/api':
        raise ValueError('Sandbox output must never enter the public Pages feed')
    with tempfile.TemporaryDirectory() as temp:
        feed, _, _ = pages_feed(gh, temp)
    return deliver_feed(replace_publication(feed, state['publication']), gh)


def release_state(release, note_id):
    body = (release.get('body') or '').strip()
    if body == INITIAL_NOTES:
        return None
    state = json.loads(body)
    if (not isinstance(state, dict) or state.get('schema_version') != 'short-note-state.v1'
            or state.get('id') != note_id or not isinstance(state.get('versions'), dict)):
        raise ValueError('Private release receipt identity mismatch')
    return state


def operate(action, note_id, revision, gh, zenodo=None, paper=None, recover_record=None, pages=None, reuse_draft_from=None,
            *, discover=False, recovery_seconds=DEFAULT_CREATION_RECOVERY_SECONDS, discovery_max_pages=None,
            drain_deadline=None):
    tag = tag_for(note_id)
    release = gh.release(tag)
    if release is None:
        raise ValueError('Stage the existing short note before publishing it')
    with tempfile.TemporaryDirectory() as temp:
        state = release_state(release, note_id)

        def save(value):
            gh.save_state(tag, value)

        def retained_states():
            yield state
            for retained in gh.list_releases():
                retained_tag = retained.get('tag_name', '')
                if retained_tag.startswith('short-note-') and retained_tag != tag:
                    try:
                        yield release_state(retained, retained_tag.removeprefix('short-note-'))
                    except (ValueError, KeyError, TypeError):
                        continue

        if action in ('publish', 'reserve'):
            if revision is None or revision < 1:
                raise ValueError('Select a positive note revision')
            package = read(gh.download(tag, f'note-v{revision}.json', temp))
            if package['metadata']['id'] != note_id or package['metadata']['revision'] != revision:
                raise ValueError('Release/package identity mismatch')
            for name in package['files']:
                if name != Path(name).name or name not in (f'note-v{revision}.pdf', f'source-v{revision}.zip'):
                    raise ValueError('Invalid package asset name')
                gh.download(tag, name, temp)
            state = publish(package, temp, state, save, zenodo, recover_record, reuse_draft_from,
                            reserve_only=action == 'reserve', discover=discover, recovery_seconds=recovery_seconds,
                            retained_states=retained_states, discovery_max_pages=discovery_max_pages,
                            drain_deadline=drain_deadline)
            if action == 'reserve':
                return state
        elif action == 'promote':
            state = promote(state, paper)
            save(state)
        if state is None or not state.get('publication'):
            raise ValueError('There is no published note/paper to synchronize')
        if pages is not None:
            sync_pages(state, pages)
        return state
