"""Single-owner, stop-and-wait file log sender. All I/O runs off the MQTT loop."""
import base64
from contextlib import contextmanager
from datetime import datetime, timedelta
import fnmatch
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import tempfile
import time
import uuid

from .messages import encode, _unique

PROFILE = 'wildcard01'
TIME_TOKEN = re.compile(r'\{(yyyyMMdd|HHmm|HH)\}')


def filename_patterns(name, moment):
    # Revisit the previous period for delayed creation, including across midnight.
    if '{' not in name:
        return (name,)
    step = (timedelta(minutes=1) if '{HHmm}' in name else
            timedelta(hours=1) if '{HH}' in name else timedelta(days=1))

    def expand(stamp):
        return (name.replace('{yyyyMMdd}', stamp.strftime('%Y%m%d'))
                .replace('{HHmm}', stamp.strftime('%H%M')).replace('{HH}', stamp.strftime('%H')))

    return expand(moment), expand(moment - step)


def valid_template(path):
    if not isinstance(path, str) or len(path) > 512 or '**' in path:
        return False
    parts = path.split('/')
    return (not any(part in ('.', '..') for part in parts)
            and all(re.fullmatch('[A-Za-z0-9_.-]{1,255}', part) for part in parts[:-1])
            and len(parts[-1]) <= 255
            and bool(re.fullmatch('[A-Za-z0-9_.*?-]+', TIME_TOKEN.sub('0', parts[-1]))))


@contextmanager
def directory(path):
    # Pin every component, including parents, on the Linux target.
    if os.name == 'posix':
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        fd = os.open('/', flags)
        try:
            for part in path.parts[1:]:
                child = os.open(part, flags, dir_fd=fd)
                os.close(fd)
                fd = child
            yield fd
        finally:
            os.close(fd)
    else:
        for parent in (path, *path.parents):
            if parent.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
                raise OSError('Reparse point')
        yield path


@contextmanager
def regular(folder, name):
    if isinstance(folder, int):
        before = os.stat(name, dir_fd=folder, follow_symlinks=False)
        if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
            raise OSError('Unsafe file')
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=folder)
    else:
        path = folder / name
        before = path.lstat()
        if before.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            raise OSError('Reparse point')
        fd = os.open(path, os.O_RDONLY | os.O_BINARY)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or
                not os.path.samestat(before, info)):
            raise OSError('Unsafe file')
        yield stream, info


def anchor(stream, offset):
    start = max(0, offset - 128)
    stream.seek(start)
    data = stream.read(offset - start)
    if len(data) != offset - start:
        raise OSError('File changed')
    return hashlib.sha256(data).hexdigest()


class FileLogs:
    def __init__(self, gateway, data, root, *, clock=datetime.now):
        self.clock = clock
        self.gateway = gateway
        self.topic = f'ng/{gateway}/log'
        self.root = Path(root)
        if not self.root.is_absolute() or '..' in self.root.parts:
            raise ValueError('Absolute log directory required')
        if Path(data).resolve().is_relative_to(self.root.resolve()):
            raise ValueError('Keep agent data outside the log root')
        self.store = Path(data) / f'file-log-{gateway}.json'
        self.due = {}
        self.last = {}
        self.retry = {}
        self.heartbeat = 0

    def load(self):
        try:
            state = json.loads(self.store.read_bytes())
            if state.get('root') != self.root.as_posix() or not self.valid(state['rules']):
                raise ValueError('Invalid file log state or changed root')
            # Upgrade the original path-keyed single-flight checkpoint.
            if 'inflight' not in state:
                pending = state.pop('pending')
                state['inflight'] = {pending['generation']: pending} if pending else {}
                files = state.pop('files')
                state['files'] = {}
                for key, cursor in files.items():
                    rule, path = key.split('/', 1)
                    cursor.update(ruleId=rule, path=path)
                    state['files'][cursor['generation']] = cursor
            return state
        except FileNotFoundError:
            return dict(root=self.root.as_posix(), version=0, rules=[], files={}, inflight={})

    def save(self, state):
        f = tempfile.NamedTemporaryFile(dir=self.store.parent, delete=False)
        try:
            with f:
                f.write(encode(state))
                f.flush()
                os.fsync(f.fileno())
            os.replace(f.name, self.store)
        finally:
            Path(f.name).unlink(missing_ok=True)
        if os.name == 'posix':
            fd = os.open(self.store.parent, os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)

    def valid(self, rules):
        if not isinstance(rules, list) or len(rules) > 3:
            return False
        seen, paths = set(), set()
        for r in rules:
            if not isinstance(r, dict) or set(r) != {
                    'ruleId', 'pathTemplate', 'intervalMs', 'enabled', 'startPosition'}:
                return False
            key, path, ms = (r.get(k) for k in ('ruleId', 'pathTemplate', 'intervalMs'))
            if (not isinstance(key, str) or not re.fullmatch('[A-Za-z0-9_-]{1,32}', key)
                    or key in seen or not valid_template(path) or path in paths
                    or type(ms) is not int or not 1000 <= ms <= 3600000
                    or type(r.get('enabled')) is not bool
                    or r.get('startPosition') not in ('BEGINNING', 'END')):
                return False
            seen.add(key)
            paths.add(path)
        return True

    def report(self, s, status=None):
        return self.topic + '/config/ack', encode(dict(
            gatewayId=self.gateway, profile=PROFILE, version=s['version'], rules=s['rules'],
            status=status or ('APPLIED' if s['version'] else 'READY')))

    def receive(self, payload, config):
        try:
            msg = json.loads(payload, object_pairs_hook=_unique)
        except (ValueError, RecursionError):
            return
        if not isinstance(msg, dict) or msg.get('gatewayId') != self.gateway:
            return
        s = self.load()
        if config:
            version, rules = msg.get('version'), msg.get('rules')
            if msg.get('profile') != PROFILE or type(version) is not int or not 0 < version < 2**63:
                return
            if (not self.valid(rules) or version < s['version']
                    or version == s['version'] and rules != s['rules']):
                return self.report(dict(version=version, rules=[]), 'REJECTED')
            if version > s['version']:
                s.update(version=version, rules=rules)
                self.save(s)
                self.due.clear()
            return self.report(s)
        generation = msg.get('generation')
        if not isinstance(generation, str):
            return
        p = s['inflight'].get(generation)
        if (p and msg.get('status') == 'STORED'
                and all(type(msg.get(k)) is int for k in ('offset', 'nextOffset'))
                and all(msg.get(k) == p[k] for k in ('path','ruleId','generation','offset','nextOffset'))):
            cursor = s['files'][generation]
            cursor.update(offset=p['nextOffset'], anchor=cursor.pop('nextAnchor'))
            del s['inflight'][generation]
            self.save(s)
            self.retry.pop(generation, None)

    def read(self, s, rule, path, stream, info):
        # Hub keys continuity by the original path and generation. Track the
        # physical file independently so a rename never changes its wire key.
        identity = [info.st_dev, info.st_ino]
        rule_id = rule['ruleId']
        candidates = [f for f in s['files'].values() if f['ruleId'] == rule_id]
        c = next((f for f in reversed(candidates) if f['identity'] == identity), None)
        if c and c['generation'] in s['inflight']:
            return
        if (not c or info.st_size < c['offset'] or anchor(stream, c['offset']) != c['anchor']):
            known = c or any(f['path'] == path for f in candidates)
            start = info.st_size if not known and rule['startPosition'] == 'END' else 0
            generation = uuid.uuid4().hex
            c = s['files'][generation] = dict(identity=identity, generation=generation,
                ruleId=rule_id, path=path, template=rule['pathTemplate'],
                offset=start, initial=start, anchor=anchor(stream, start))
            self.save(s)
        stream.seek(c['offset'])
        raw = stream.read(131072)
        if raw:
            end = c['offset'] + len(raw)
            c['nextAnchor'] = anchor(stream, end)
            s['inflight'][c['generation']] = dict(gatewayId=self.gateway, ruleId=rule_id, path=c['path'],
                generation=c['generation'], initialOffset=c['initial'], offset=c['offset'],
                nextOffset=end, dataBase64=base64.b64encode(raw).decode('ascii'))
            self.save(s)
            return c['generation']

    def poll(self):
        now = time.monotonic()
        if now >= self.heartbeat:
            self.heartbeat = now + 10
            return self.report(self.load())
        s = self.load()
        due = min(s['inflight'], key=lambda g: self.retry.get(g, 0), default=None)
        if due and self.retry.get(due, 0) <= now:
            self.retry[due] = now + 5
            return self.topic, encode(s['inflight'][due])
        if len(s['inflight']) < 32:
            for r in sorted(s['rules'], key=lambda r: self.due.get(r['ruleId'], 0)):
                key = r['ruleId']
                if not r['enabled'] or now < self.due.get(key, 0):
                    continue
                self.due[key] = now + r['intervalMs'] / 1000
                try:
                    template = Path(r['pathTemplate'])
                    patterns = filename_patterns(template.name, self.clock())
                    tracked = {f['path'] for f in s['files'].values()
                               if f['ruleId'] == key and f.get('template') == r['pathTemplate']}
                    with directory(self.root / template.parent) as folder:
                        previous = self.last.get(key, '')
                        for name in sorted(os.listdir(folder), key=lambda n: (n <= previous, n)):
                            path = (template.parent / name).as_posix()
                            if (len(path) > 512 or not re.fullmatch('[A-Za-z0-9_.-]{1,255}', name)
                                    or (path not in tracked and not any(
                                        fnmatch.fnmatchcase(name, pattern) for pattern in patterns))):
                                continue
                            try:
                                with regular(folder, name) as (stream, info):
                                    generation = self.read(s, r, path, stream, info)
                            except OSError:
                                continue
                            if generation:
                                self.last[key] = name
                                self.retry[generation] = now + 5
                                return self.topic, encode(s['inflight'][generation])
                except OSError:
                    continue
