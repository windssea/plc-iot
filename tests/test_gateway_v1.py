"""Offline v1 gateway evidence with injected transports, clock and dictionary storage."""
import asyncio
from dataclasses import replace
from datetime import datetime, timezone
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from test_phase1_events import ROOT, event, setup_engine
from test_phase1_collectors import collect, runtime_with
from test_phase1_outbox import MemoryRepository, ack
from plcnext_iot.config.models import ConfigSnapshot
from plcnext_iot.config.patch import materialize, parse_command
from plcnext_iot.contracts import validate_message
from plcnext_iot.devices.modbus import ModbusRunner
from plcnext_iot.devices.opcua import OpcUaRunner
from plcnext_iot.drivers import modbus, opcua
from plcnext_iot.messaging.messages import config_get, encode
from plcnext_iot.reporting.service import TelemetryPipeline
from plcnext_iot.storage.outbox import OutboxStore


class GatewayV1Tests(unittest.IsolatedAsyncioTestCase):
    async def test_modbus_zero(self):
        with patch.object(modbus.ModbusReader, '_read_once') as read:
            await self.check_stream('config-set', ModbusRunner, read, [0], modbus.ReadError('BAD_TIMEOUT'), 0.0)

    async def test_opcua_false_with_unchanged_source_time(self):
        data = SimpleNamespace(StatusCode=None, Value=SimpleNamespace(Value=False),
                               SourceTimestamp=datetime(2000, 1, 1, tzinfo=timezone.utc))
        with patch.object(opcua, 'Client') as client:
            client.return_value.connect = AsyncMock()
            client.return_value.disconnect = AsyncMock()
            read = AsyncMock()
            client.return_value.get_node.return_value.read_data_value = read
            await self.check_stream('config-opcua', OpcUaRunner, read, data, TimeoutError(), False)

    async def test_modbus_gap_fallback_keeps_sibling_good(self):
        _, snapshot, samples, _ = setup_engine(points=2)
        base = snapshot.devices[0]
        a, b = base.points
        b = replace(b, modbus=replace(b.modbus, address=4))
        device = replace(base, points=(a, b), connection=replace(base.connection, max_register_gap=3))
        _, runner = runtime_with(device, snapshot, samples, ModbusRunner)
        illegal = modbus.ReadError('BAD_PROTOCOL', 2)
        with patch.object(modbus.ModbusReader, '_read_once', side_effect=[illegal, illegal, [80]]) as read:
            await runner.start()
            try:
                results = await collect(samples, lambda s: s.kind == 'PHYSICAL_RESULT', 2)
                state, good, total = runner.diagnostics(device, results[-1].monotonic_time)
            finally:
                await runner.stop()
        self.assertEqual([call.args[0].count for call in read.await_args_list], [5, 1, 1])
        self.assertEqual([(s.quality, s.value) for s in results], [('BAD_PROTOCOL', None), ('GOOD', 8.0)])
        self.assertEqual((state['status'], good, total), ('DEGRADED', 1, 2))

    async def check_stream(self, fixture, driver, read, result, failure, expected):
        config = json.loads((ROOT / f'contracts/examples/valid/{fixture}.json').read_bytes())
        device = config['config']['devices'][0]
        device['connection'].update(host='unused.invalid', requestTimeoutMs=5000)
        config['config']['report']['batchIntervalMs'] = 100
        point = device['points'][0]
        if driver is OpcUaRunner:
            point.update(dataType='bool', deadband=0)
        point.update(pollIntervalMs=50, reportIntervalMs=50, staleAfterMs=300)
        snapshot = ConfigSnapshot.parse(encode(config), 'PLC-01')
        _, _, samples, _ = setup_engine()
        device = snapshot.devices[0]
        runtime, runner = runtime_with(device, snapshot, samples, driver)
        captured = asyncio.Queue()
        repo = MemoryRepository()
        pipeline = TelemetryPipeline(runtime, samples, Path('never-created'), 'PLC-01',
            on_sample=captured.put_nowait,
            store_factory=lambda path, gateway: OutboxStore(None, gateway, repository=repo, session=pipeline.session))
        await pipeline.start()
        self.addAsyncCleanup(pipeline.close)
        resume = asyncio.Event()

        async def response(*args):
            if read.await_count == 5:
                raise failure
            if read.await_count > 5:
                await resume.wait()
            return result

        read.side_effect = response
        await runner.start()
        try:
            stream = await collect(captured, lambda s: True, 7)
            self.assertEqual([s.quality for s in stream], ['UNKNOWN'] + ['GOOD'] * 4 + ['BAD_TIMEOUT', 'STALE'])
            bad, stale = stream[-2:]
            self.assertEqual((stale.kind, stale.nominal_poll_due_mono_ms), ('QUALITY_STATE', None))
            self.assertEqual(runner.events.last_result[bad.point_id], bad.monotonic_time)
            state, good, total = runner.diagnostics(device, stale.monotonic_time)
            self.assertEqual((state['status'], state['lastError'], good, total), ('OFFLINE', 'BAD_TIMEOUT', 0, 1))
            self.assertEqual(state['lastGoodTimestamp'], stream[4].timestamp)
            resume.set()
            recovered = await asyncio.wait_for(captured.get(), 2)
            stream.append(recovered)
            self.assertEqual(recovered.quality, 'GOOD')
            self.assertEqual(runner.diagnostics(device, recovered.monotonic_time)[0]['status'], 'ONLINE')
            runner._task.cancel()
            await asyncio.gather(runner._task, return_exceptions=True)
            self.assertEqual(runner.diagnostics(device, recovered.monotonic_time)[0]['lastError'], 'POLL_TASK_FAILED')
        finally:
            await runner.stop()

        sent = asyncio.Queue()
        connection = SimpleNamespace(connected=True, wait_puback=AsyncMock(),
                                     submit_publish=lambda topic, payload: sent.put_nowait(payload))
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(pipeline.send_loop(connection, 'iot/v1/gateway/PLC-01/data'))
            for sequence, sample in enumerate(stream, 1):
                payload = await asyncio.wait_for(sent.get(), 2)
                wire = json.loads(payload)
                self.assertEqual(repo.payload(wire['messageId']), payload)
                self.assertEqual(wire['sequence'], sequence)
                self.assertEqual(validate_message('data', payload), [])
                self.check_wire(sample, wire, device, expected)
                self.assertTrue(await pipeline.acknowledge(ack(wire['messageId'])))
            connection.connected = False

    def check_wire(self, sample, wire, device, expected):
        self.assertEqual(sample.timestamp, 100000 + sample.completed_mono_ms)
        self.assertEqual((wire['schemaVersion'], wire['bootId'], wire['configVersion']), (1, 'event-test', 10))
        value, = wire['values']
        self.assertEqual(value, dict(deviceId=device.device_id, pointId=sample.point_id,
                                     timestamp=sample.timestamp, value=sample.value, quality=sample.quality))
        if sample.quality == 'GOOD':
            self.assertIs(type(value['value']), type(expected))
            self.assertEqual(value['value'], expected)

    def test_change_silence_vs_three_periods_with_new_reads(self):
        for mode in ('change', 'cyclic', 'change_or_cyclic'):
            for value in (0, False):
                with self.subTest(mode=mode, value=value):
                    engine, _, samples, _ = setup_engine(mode, deadband=1, report=2000)
                    for tick in range(7):
                        reading = value if value is False or tick % 2 == 0 else 0.5
                        engine.accept(event(samples, reading, q=tick * 1000), tick)
                    batches = engine.prepare(7, 107000, force=True)
                    stamps = [json.loads(b.payload)['values'][0]['timestamp'] for b in batches]
                    self.assertEqual(stamps, [100010] if mode == 'change' else [100010, 102010, 104010, 106010])

    def test_same_millisecond_conflict_preserves_both_facts_in_either_order(self):
        for qualities in [('GOOD', 'BAD_TIMEOUT'), ('BAD_TIMEOUT', 'GOOD')]:
            engine, _, samples, _ = setup_engine('change')
            for quality in qualities:
                self.assertTrue(engine.accept(event(samples, 0, quality, q=1000), 1.01))
            batches = engine.prepare(2, 102000, force=True)
            values = [json.loads(b.payload)['values'][0] for b in batches]
            self.assertEqual([v['timestamp'] for v in values], [101010, 101010])
            self.assertEqual(tuple(v['quality'] for v in values), qualities)
            self.assertTrue(all('sourceSampleSequence' not in v for v in values))

    def test_legacy_stale_at_equality_is_not_a_new_read(self):
        _, snapshot, samples, _ = setup_engine()
        device = snapshot.devices[0]
        runtime, runner = runtime_with(device, snapshot, samples, ModbusRunner)
        context = runtime.sample_context(device.device_id, runner)
        runner.events.activate(context, {'p0': 0}, 0)
        runner.events.result(context, device.points[0], 0, 'GOOD', 0, 1)
        for now, quality in [(3.999, 'GOOD'), (4, 'STALE'), (4.001, 'STALE')]:
            runner.events.expire(now)
            self.assertEqual(runner.latest['p0'].quality, quality)
        self.assertEqual(runner.latest['p0'].timestamp, 104000)
        self.assertEqual(runner.events.last_result['p0'], 1)
        self.assertEqual(samples.captured_events, 3)

    def test_deadband_masks_bit_flip_before_next_cycle(self):
        for mode, band, expected in [('change', 1, [7]), ('change_or_cyclic', 1, [7, 7]),
                                     ('change', 0, [7, 8, 7])]:
            with self.subTest(mode=mode, band=band):
                engine, snapshot, samples, _ = setup_engine(mode, band)
                point = replace(snapshot.devices[0].points[0], scale=1)
                for tick, word in enumerate([7, 8, 7, 7, 7, 7]):
                    value = modbus.decode(point, [word])
                    engine.accept(event(samples, value, q=tick * 1000), tick)
                batches = engine.prepare(6, 106000, force=True)
                self.assertEqual([json.loads(b.payload)['values'][0]['value'] for b in batches], expected)

    def test_signed_high_bit_and_engineering_conversion(self):
        _, snapshot, _, _ = setup_engine()
        point = snapshot.devices[0].points[0]
        scaled = replace(point, scale=2, offset=1)
        self.assertEqual(modbus.decode(scaled, [8]), 17)
        self.assertEqual(opcua.decode(replace(scaled, data_type='int16'), 8), 17)
        for width, words, order in [(16, [32768], 'AB'), (32, [32768, 0], 'ABCD')]:
            for prefix, sign in [('int', -1), ('uint', 1)]:
                p = replace(point, data_type=f'{prefix}{width}', scale=1, modbus=replace(point.modbus, byte_order=order))
                self.assertEqual(modbus.decode(p, words), sign * 2 ** (width - 1))

    def test_device_replacement_includes_both_point_changes(self):
        fixtures = ROOT / 'contracts/examples/valid'
        config = json.loads((fixtures / 'config-set.json').read_bytes())
        device = config['config']['devices'][0]
        a = device['points'][0]
        b = dict(a, pointId='B', modbus=dict(a['modbus'], address=1))
        device['points'].append(b)
        active = ConfigSnapshot.parse(encode(config), 'PLC-01')
        command = json.loads((fixtures / 'config-patch.json').read_bytes())
        command['operations'][0]['device'] = device
        a['modbus']['address'] = 18
        b.update(pollIntervalMs=10000, staleAfterMs=10000)
        target = materialize(parse_command(encode(command), 'PLC-01'), active, 'PLC-01')
        points = {p.point_id: p for p in target.devices[0].points}
        self.assertEqual((points['voltage'].modbus.address, points['B'].poll_interval_ms), (18, 10000))
        self.assertEqual((points['B'].name, points['B'].unit), ('Voltage', 'V'))

    def test_legacy_threshold_and_patch_capability(self):
        for fixture in ('config-set', 'config-opcua'):
            config = json.loads((ROOT / f'contracts/examples/valid/{fixture}.json').read_bytes())
            point = config['config']['devices'][0]['points'][0]
            point['pollIntervalMs'] = 10000
            self.assertEqual([i.code for i in validate_message('configSet', encode(config))], ['INVALID_STALE_INTERVAL'])
            point['staleAfterMs'] = 10000
            self.assertEqual(validate_message('configSet', encode(config)), [])
            get = config_get('PLC-01', 10, 'session-one', active_message_id=config['messageId'], capabilities=True)
            self.assertEqual(validate_message('configGet', get), [])
            self.assertEqual(json.loads(get)['configCapabilities'], ['devicePatchV1'])
            invalid = dict(json.loads(get), configCapabilities=['sourceSampleSeqV2'])
            self.assertEqual([i.code for i in validate_message('configGet', encode(invalid))], ['SCHEMA_INVALID'])
