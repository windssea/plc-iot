import base64
from datetime import datetime
import json
import os
from pathlib import Path
import tempfile
import unittest

from plcnext_iot.messaging.file_logs import FileLogs, PROFILE, encode


class FileLogTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.data = Path(temp.name)
        self.root = self.data / 'logs'
        self.root.mkdir()
        self.logs = FileLogs('g', self.data, self.root)
        self.rule = dict(ruleId='run', pathTemplate='run?*.log',
                         startPosition='BEGINNING', enabled=True, intervalMs=1000)
        self.assertEqual('READY', json.loads(self.logs.poll()[1])['status'])
        self.configure()

    def configure(self, version=1, **changes):
        msg = dict(gatewayId='g', profile=PROFILE, version=version, rules=[dict(self.rule, **changes)])
        topic, payload = self.logs.receive(encode(msg), True)
        self.assertEqual('ng/g/log/config/ack', topic)
        return json.loads(payload)['status']

    def poll(self):
        self.logs.due.clear()
        self.logs.retry.clear()
        result = self.logs.poll()
        if result:
            self.assertEqual('ng/g/log', result[0])
            return json.loads(result[1])

    def ack(self, p, **changes):
        self.logs.receive(encode(dict({**p, 'status':'STORED'}, **changes)), False)

    def test_append_rotation_restart(self):
        self.assertIsNone(self.poll())
        path = self.root / 'run1.log'
        path.write_bytes(b'a\r\n\xff')
        p = self.poll()
        self.assertEqual(b'a\r\n\xff', base64.b64decode(p['dataBase64']))
        path.rename(self.root / 'run1.old')
        path.write_bytes(b'new')
        for bad in [dict(status='PUBACK'),dict(nextOffset=1),dict(generation='x'),dict(offset=False)]:
            self.ack(p, **bad)
            self.assertEqual(p, self.poll())
        self.logs = FileLogs('g', self.data, self.root)
        self.assertEqual('APPLIED', json.loads(self.logs.poll()[1])['status'])
        self.assertEqual(p, self.poll())
        self.ack(p)
        q = self.poll()
        self.assertNotEqual(p['generation'], q['generation'])
        self.assertEqual(0, q['offset'])
        self.ack(q)
        with path.open('ab') as f:
            f.write(b'123')
        r = self.poll()
        self.assertEqual((3,6), (r['offset'], r['nextOffset']))
        self.ack(r)
        path.write_bytes(b'x')
        t = self.poll()
        self.assertNotEqual(r['generation'], t['generation'])
        self.ack(t)
        self.assertIsNone(self.poll())

    def test_end_new_and_large(self):
        self.assertEqual('APPLIED', self.configure(2, startPosition='END'))
        f = self.root / 'run2abc.log'
        f.write_bytes(b'old')
        self.assertIsNone(self.poll())
        with f.open('ab') as out:
            out.write(b'x'*131073)
        p = self.poll()
        self.assertEqual((3,3,131075), (p['initialOffset'], p['offset'], p['nextOffset']))
        self.ack(p)
        self.assertEqual(131076, self.poll()['nextOffset'])

    def test_scope(self):
        for suffix in ['../a.log','*/run.log','/sub/run.log','a//b','a/**.log','./log','C:/x','[ab].log',r'..\other.log']:
            self.assertEqual('REJECTED', self.configure(2,pathTemplate=suffix))
        (self.root/'run.log').touch()
        (self.root/'sub').mkdir()
        (self.root/'sub/run1.log').write_bytes(b'private')
        outside = self.data/'outside'
        outside.write_bytes(b'secret')
        os.link(outside, self.root/'run3.log')
        try:
            (self.root/'run4.log').symlink_to(outside)
        except OSError:
            pass
        self.assertIsNone(self.poll())
        self.assertEqual(b'secret', outside.read_bytes())
        self.root.rename(self.data/'gone')
        self.assertIsNone(self.poll())
        self.assertFalse(self.root.exists())

    def test_fixed_subdirectory_and_fairness(self):
        self.assertEqual('APPLIED', self.configure(2, pathTemplate='fixed/?x*'))
        folder = self.root/'fixed'
        folder.mkdir()
        (folder/'ax').write_bytes(b'one')
        (folder/'bx.txt').write_bytes(b'two')
        (self.root/'cx').write_bytes(b'ignored')
        p = self.poll()
        self.assertEqual('fixed/ax', p['path'])
        self.ack(p)
        with (folder/'ax').open('ab') as f:
            f.write(b'more')
        q = self.poll()
        self.assertEqual('fixed/bx.txt', q['path'])
        self.ack(q)
        self.assertEqual('APPLIED', self.configure(3, pathTemplate='fixed/?x*', startPosition='END'))
        self.assertEqual(3, self.poll()['offset'])

    def test_missing_ack_and_rename_across_restart(self):
        a = self.root/'run1.log'
        a.write_bytes(b'one')
        first = self.poll()
        a.rename(self.root/'run2.log')
        a.write_bytes(b'two')
        self.logs.due.clear()
        second = json.loads(self.logs.poll()[1])
        self.assertNotEqual(second['generation'], first['generation'])
        self.assertEqual(b'two', base64.b64decode(second['dataBase64']))
        self.ack(second)
        self.logs = FileLogs('g', self.data, self.root)
        self.logs.poll()
        self.assertEqual(first, self.poll())
        self.ack(first)
        self.assertIsNone(self.poll())
        with (self.root/'run2.log').open('ab') as f:
            f.write(b'three')
        third = self.poll()
        self.assertEqual(first['path'], third['path'])
        self.assertEqual(first['generation'], third['generation'])
        self.assertEqual(3, third['offset'])
        self.assertEqual(b'three', base64.b64decode(third['dataBase64']))
        self.ack(third)
        self.assertIsNone(self.poll())

    def test_previous_checkpoint_with_pending(self):
        (self.root/'run1.log').write_bytes(b'abc')
        chunk = self.poll()
        state = self.logs.load()
        cursor = state['files'].pop(chunk['generation'])
        state['files']['run/run1.log'] = cursor
        cursor.pop('ruleId')
        cursor.pop('path')
        state['pending'] = state.pop('inflight')[chunk['generation']]
        self.logs.save(state)
        self.assertEqual(chunk, self.poll())
        self.ack(chunk)
        self.assertIsNone(self.poll())

    def test_minute_midnight_delayed_creation_tail_and_restart(self):
        moment = datetime(2026, 12, 31, 23, 59)
        self.logs.clock = lambda: moment
        template = 'test_{yyyyMMdd}_{HHmm}.log'
        self.assertEqual('APPLIED', self.configure(2, pathTemplate=template))
        self.assertIsNone(self.poll())
        self.assertEqual([], list(self.root.iterdir()))
        old = self.root/'test_20261231_2359.log'
        old.write_bytes(b'old')
        first = self.poll()
        self.assertEqual(old.name, first['path'])
        self.ack(first)
        moment = datetime(2027, 1, 1, 0, 0)
        self.assertIsNone(self.poll())
        self.assertEqual([old], list(self.root.iterdir()))
        moment = datetime(2027, 1, 1, 0, 1)
        late = self.root/'test_20270101_0000.log'
        late.write_bytes(b'late')
        p = self.poll()
        self.assertEqual(late.name, p['path'])
        self.ack(p)
        current = self.root/'test_20270101_0001.log'
        current.write_bytes(b'current')
        p = self.poll()
        self.assertEqual(current.name, p['path'])
        self.ack(p)
        with old.open('ab') as out:
            out.write(b'tail')
        self.logs = FileLogs('g', self.data, self.root, clock=lambda: moment)
        self.assertEqual(template, json.loads(self.logs.poll()[1])['rules'][0]['pathTemplate'])
        tail = self.poll()
        self.assertEqual((first['generation'], 3, b'tail'),
                         (tail['generation'], tail['offset'], base64.b64decode(tail['dataBase64'])))
        self.logs = FileLogs('g', self.data, self.root, clock=lambda: moment)
        self.logs.poll()
        self.assertEqual(tail, self.poll())
        self.ack(tail)
        self.assertIsNone(self.poll())
        self.assertEqual({old, late, current}, set(self.root.iterdir()))

    def test_calendar_rules(self):
        self.logs.clock = lambda: datetime(2026, 12, 21, 14, 7)
        for invalid in ('{yyyyMMdd}/run.log', 'a_{hhmm}.log', 'a_{HHmm.log', 'a_{mm}.log'):
            self.assertEqual('REJECTED', self.configure(2, pathTemplate=invalid))
        for version, (template, name) in enumerate([
                ('day_{yyyyMMdd}.log', 'day_20261221.log'),
                ('hour_{yyyyMMdd}_{HH}.log', 'hour_20261221_14.log'),
                ('test_{yyyyMMdd}_{HHmm}.log', 'test_20261221_1407.log')], 2):
            self.assertEqual('APPLIED', self.configure(version, pathTemplate=template))
            self.assertIsNone(self.poll())
            (self.root/name).write_bytes(b'line')
            p = self.poll()
            self.assertEqual(name, p['path'])
            self.ack(p)
            self.assertIsNone(self.poll())

    def test_linked_parent(self):
        outside = self.data/'outside'
        outside.mkdir()
        if os.name == 'nt':
            import _winapi
            _winapi.CreateJunction(str(outside), str(self.root/'escape'))
        else:
            (self.root/'escape').symlink_to(outside, target_is_directory=True)
        (outside/'secret').write_bytes(b'secret')
        self.configure(2, pathTemplate='escape/*')
        self.assertIsNone(self.poll())


class FileLogMqttTest(unittest.IsolatedAsyncioTestCase):
    async def test_retained_config_and_live_ack(self):
        import asyncio
        from types import SimpleNamespace
        from unittest.mock import patch
        from plcnext_iot.messaging.config_service import MqttConfigService
        from plcnext_iot.messaging.transport import Incoming

        topic = 'ng/g/log'
        rule = dict(ruleId='r', pathTemplate='*.txt', intervalMs=1000, enabled=True,
                    startPosition='BEGINNING')
        config = dict(gatewayId='g', version=1, profile=PROFILE, rules=[rule])
        queue = asyncio.Queue()
        queue.put_nowait(Incoming(topic+'/config', encode(config), True))
        sent = asyncio.Event()
        reports = []
        subscriptions = []

        class Connection:
            connected = False
            dropped = 0

            def __init__(self, settings, client, topics, **kwargs):
                subscriptions.extend(topics)

            async def open(self):
                self.connected = True

            async def close(self):
                self.connected = False

            async def receive(self):
                return await queue.get()

            async def publish(self, name, payload, retain=False):
                if name.startswith(topic):
                    reports.append((name, json.loads(payload), retain))
                if name == topic:
                    sent.set()

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)/'logs'
            root.mkdir()
            (root/'a.txt').write_bytes(b'abc')
            settings = SimpleNamespace(gateway_id='g', data_directory=Path(tmp))
            agent = SimpleNamespace(state='WAITING_CONFIG', settings=settings, runtime=None,
                                    active_config_version=None, active_message_id=None)
            with patch.dict(os.environ, IOT_FILE_LOG_DIRECTORY=str(root)), patch(
                    'plcnext_iot.messaging.config_service.PahoConnection', Connection):
                service = MqttConfigService(agent, None)
                service.health.run = lambda *_: asyncio.sleep(30)
                await service.start()
                try:
                    await asyncio.wait_for(sent.wait(), 3)
                    self.assertIn(topic+'/config', subscriptions)
                    self.assertIn(topic+'/ack', subscriptions)
                    self.assertIn((topic+'/config/ack', dict(config, status='APPLIED'), False), reports)
                    chunk = reports[-1][1]
                    self.assertEqual('a.txt', chunk['path'])
                    ack = encode(dict(chunk, status='STORED'))
                    queue.put_nowait(Incoming(topic+'/ack', ack, True))
                    await asyncio.sleep(.1)
                    self.assertEqual(chunk, service.logs.load()['inflight'][chunk['generation']])
                    queue.put_nowait(Incoming(topic+'/ack', ack, False))
                    async with asyncio.timeout(2):
                        while service.logs.load()['inflight']:
                            await asyncio.sleep(.02)
                    self.assertEqual(3, service.logs.load()['files'][chunk['generation']]['offset'])
                finally:
                    await service.close()
