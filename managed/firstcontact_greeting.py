"""First-line salutation checks, mirrored in outreach-core results/greeting.rs."""
import re
from typing import NamedTuple
import unicodedata

from .queue import GateError
from .registry import email

_TITLES = {'professor': 'Professor', 'prof.': 'Professor', 'prof': 'Professor',
           'dr.': 'Dr.', 'dr': 'Dr.'}
_PLURALS = {'professors': 'Professor', 'drs.': 'Dr.', 'drs': 'Dr.'}
_SUFFIXES = {'jr', 'sr', 'ii', 'iii', 'iv', 'v'}
_PUNCTUATION = str.maketrans("‘’‐‑", "''--")


def _addressed_salutations(addresses, root):
    from .registry import people
    index = {address: person for person in people(root) for address in person['emails']}
    for address in map(email, addresses):
        person = index.get(address)
        if person is None:
            continue
        records = person['records']
        record = next((r for r in records if email(r['email']) == address), None)
        if record is None:
            record = next((r for r in records if (r.get('salutation') or {}).get('verified') is True), None)
        if record:
            salutation = record.get('salutation') or {}
            raw = salutation.get('title')
            key = raw.strip().casefold() if isinstance(raw, str) else raw
            title = _TITLES.get(key) if isinstance(key, str) else None
            verified = salutation.get('verified') is True and (title is not None or key in (None, ''))
            yield address, person['id'], {'name': record['name'], 'salutation': {
                'title': title, 'verified': verified, 'evidence_url': salutation.get('evidence_url')}}


def firstcontact_salutations(addresses, root):
    """Keep the per-address prompt projection, including aliases."""
    return {address: record for address, _, record in _addressed_salutations(addresses, root)}


def _without_suffix(parts):
    if parts and parts[-1].casefold().rstrip('.') in _SUFFIXES:
        return parts[:-1]
    return parts


class _Recipient(NamedTuple):
    surname: str
    parts: list[str]
    expected: str | None
    allow_prefix: bool


def _surname_word(word):
    # Keep ideographs, but exclude numbers and annotations.
    return (sum(c.isalpha() for c in word) >= 2 and
            all(c in "'-" or unicodedata.category(c)[0] in 'LM' for c in word))


def _recipient(record):
    if not record['salutation']['verified']:
        return None
    name = unicodedata.normalize('NFC', record['name']).translate(_PUNCTUATION)
    fields = [part.split() for part in name.split(',')]
    if len(fields) > 1 and not _without_suffix(fields[-1]):
        fields.pop()
    if len(fields) == 2 and all(fields):  # Surname, Given
        parts = fields[1] + _without_suffix(fields[0])
    elif len(fields) == 1:
        parts = _without_suffix(fields[0])
    else:
        return None
    if len(parts) < 2:
        return None
    surname = parts[-1]
    if not _surname_word(surname):
        return None
    return _Recipient(surname, [part.casefold() for part in parts],
                      record['salutation']['title'], len(fields) == 1)


def _mentions(line, people):
    line = unicodedata.normalize('NFC', line).translate(_PUNCTUATION).casefold()
    explicit = plural = None
    name = []
    for word in re.sub(r'([,;:&])', r' \1 ', line).split() + [',']:
        if word not in {'dear', 'and', ',', ';', ':', '&'} and word not in _TITLES and word not in _PLURALS:
            name.append(word)
            continue
        if name:
            parts = _without_suffix(name)
            candidates = [i for i, person in enumerate(people) if _matches(person, parts, explicit or plural)]
            # A separate full name ends the list. Keep the plural for a
            # compound surname in the group, and always honor a direct title.
            if (plural and not explicit and len(parts) > 1 and
                    all(people[i].parts[0] == parts[0] and people[i].expected != plural for i in candidates)):
                plural = None
            if candidates:
                yield candidates, explicit or plural
            name = []
            explicit = None
        if word in _TITLES or word in _PLURALS:
            plural = _PLURALS.get(word)
            explicit = plural or _TITLES[word]
        elif word in {'dear', ';', ':'}:
            explicit = plural = None


def _ascii_spelling(recorded, word):
    if not recorded.isascii() or word.isascii():
        return False
    plain = ''.join(c for c in unicodedata.normalize('NFD', word) if unicodedata.category(c)[0] != 'M')
    return recorded in (plain, word.replace('ä', 'ae').replace('ö', 'oe').replace('ü', 'ue'))


def _matches(person, name, title):
    if not name:
        return False
    parts = person.parts
    # A whole suffix includes particles or the full name. Middle initials
    # may also be omitted when the given name disambiguates two recipients.
    if parts[-len(name):] == name or name == [parts[0], parts[-1]]:
        return True
    # Without an explicit "Surname, Given" order the family may come first.
    if (title and person.allow_prefix and parts[:len(name)] == name
            and all(len(w) > 1 and '.' not in w for w in name)):
        return True
    if (1 < len(name) <= len(parts) and name[-1] == parts[-1]
            and all(len(w.removesuffix('.')) == 1 and p.startswith(w.removesuffix('.'))
                    for w, p in zip(name[:-1], parts))):
        return True
    if len(name) == 1 and _ascii_spelling(parts[-1], name[0]):
        return True
    # Only one extra complete surname word, never a prefix of a word.
    if len(name) == 2 and name[0] == parts[-1] and _surname_word(name[1]):
        return True
    # A compound surname may be written with just its first component.
    return (len(parts) > len(name) + 1 and parts[-len(name)-1:-1] == name
            and len(name[-1]) > 1 and '.' not in name[-1]
            and name[-1] not in {'van', 'der', 'de', 'von', 'di', 'da', 'la', 'del'})


def firstcontact_greeting_gate(line, recipients, root):
    # Retain the first addressed record, even when it is unverified.
    records = {}
    for _, person_id, record in _addressed_salutations(recipients, root):
        records.setdefault(person_id, record)
    people = [person for record in records.values() if (person := _recipient(record))]
    # Reserve unambiguous names first, then prefer a matching title among
    # the remaining people who share a surname.
    seen = set()
    wrong = set()
    for candidates, title in sorted(_mentions(line, people), key=lambda pair: len(pair[0])):
        available = [i for i in candidates if i not in seen]
        index = next((i for i in available if people[i].expected == title), (available or candidates)[0])
        seen.add(index)
        if title != people[index].expected:
            wrong.add(index)
    for index, person in enumerate(people):
        if index in wrong or (person.expected and index not in seen):
            if any(i != index and p.parts[-1] == person.parts[-1] for i, p in enumerate(people)):
                expected = person.expected or 'an untitled'
                raise GateError(f'First-contact greeting is missing {expected} {person.surname}')
            raise GateError(f'First-contact greeting title differs from the registry for {person.surname}')
