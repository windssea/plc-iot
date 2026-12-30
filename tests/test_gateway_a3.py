"""A3 collector checks. No broker, device or persistent storage."""
import asyncio
from dataclasses import replace
from datetime import datetime, timezone
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from test_phase1_events import setup_engine
from test_phase1_collectors import collect, runtime_with
from plcnext_iot.config.models import ConfigSnapshot, OpcUaAddress
from plcnext_iot.contracts import validate_message
from plcnext_iot.core.boot import ProcessBootContext
from plcnext_iot.core.sample_time import CaptureTime
from plcnext_iot.devices.modbus import ModbusRunner
from plcnext_iot.devices.opcua import OpcUaRunner
from plcnext_iot.drivers import modbus, opcua
from plcnext_iot.messaging.messages import encode
from plcnext_iot.points.samples import SampleBuffer
from plcnext_iot.points.events import PointEvents
from plcnext_iot.reporting.engine import ReportEngine


def replay(snapshot):
    base = snapshot.timestamp
    boot = ProcessBootContext('boot-x2-a3')
    clock = SimpleNamespace(read=lambda ms: CaptureTime(base + ms, True))
    samples = SampleBuffer(boot_context=boot, time_provider=clock, gateway_id=snapshot.gateway_id)
    engine = ReportEngine(snapshot.gateway_id, boot.boot_id, boot_context=boot)
    engine.configure(snapshot, 0, generation=1)
    paths = []
    for device, driver in zip(snapshot.devices, (ModbusRunner, OpcUaRunner), strict=True):
        runtime, runner = runtime_with(device, snapshot, samples, driver)
        context = runtime.sample_context(device.device_id, runner)
        point, = device.points
        runner.events.activate(context, {point.point_id: 0}, 0)
        paths.append((runner.events, context, point))

    for tick in range(12):
        for events, context, point in paths:
            if tick in (8, 9, 10):
                events.expire(tick + .25)
                continue
            value = False if point.opcua else 0
            quality = 'BAD_TIMEOUT' if tick == 7 else 'GOOD'
            events.result(context, point, None if tick == 7 else value, quality, tick,
                          tick + (.25 if point.opcua else .125),
                          source_timestamp_ms=base - 60000 if point.opcua and tick != 7 else None)
        while not samples._queue.empty():
            engine.accept(samples.get_nowait(), tick + 1)
        for batch in engine.prepare(tick + 1, base + (tick + 1) * 1000):
            yield batch.payload
            engine.committed(batch, tick + 1)


class ReplayTests(unittest.TestCase):
    def test_x2_exact_v1_batches_except_generated_ids(self):
        path = Path(__file__).parent / 'fixtures/gateway-a3-v1.jsonl'
        config, *batches = path.read_bytes().splitlines()
        snapshot = ConfigSnapshot.parse(config, 'X2-A3')
        self.assertEqual(len({json.loads(b)['messageId'] for b in batches}), 8)
        for raw, actual in zip(batches, replay(snapshot), strict=True):
            self.assertEqual(validate_message('data', raw, expected_gateway_id=snapshot.gateway_id), [])
            wire = json.loads(actual)
            wire['messageId'] = json.loads(raw)['messageId']
            self.assertEqual(encode(wire), raw)

    def test_last_success_survives_reload_but_not_a_new_version(self):
        _, snapshot, samples, _ = setup_engine()
        device = snapshot.devices[0]
        runtime, runner = runtime_with(device, snapshot, samples, ModbusRunner)
        context = runtime.sample_context(device.device_id, runner)
        point, = device.points
        runner.events.activate(context, {'p0': 0}, 0)
        runner.events.result(context, point, 0, 'GOOD', 0, .125)
        runner.events.result(context, point, None, 'BAD_TIMEOUT', 1, 1.125)
        runner.events.expire(5)
        restored = PointEvents(samples, {})
        restored.activate(context, {'p0': 6}, 6)
        self.assertEqual(restored.last_good_timestamp, 100125)
        restored.result(context, point, 1, 'GOOD', 6, 6.125, publish=False)
        self.assertEqual(restored.last_good_timestamp, 100125)
        restored.activate(replace(context, config_version=11), {'p0': 7}, 7)
        self.assertIsNone(restored.last_good_timestamp)


class CollectorTimingTests(unittest.IsolatedAsyncioTestCase):
    async def test_split_read_finishes_before_blocked_sibling(self):
        _, snapshot, samples, _ = setup_engine(points=2)
        device = snapshot.devices[0]
        a, b = device.points
        b = replace(b, modbus=replace(b.modbus, address=1))
        device = replace(device, points=(a, b))
        _, runner = runtime_with(device, snapshot, samples, ModbusRunner)
        blocked = asyncio.Event()
        release = asyncio.Event()

        async def read(reader, block):
            if block.count == 2:
                raise modbus.ReadError('BAD_PROTOCOL', 2)
            if block.address == 0:
                return [0]
            blocked.set()
            await release.wait()
            raise modbus.ReadError('BAD_TIMEOUT')

        with patch.object(modbus.ModbusReader, '_read_once', read):
            await runner.start()
            try:
                await asyncio.wait_for(blocked.wait(), 2)
                first = runner.latest[a.point_id]
                self.assertEqual((first.quality, first.value), ('GOOD', 0))
                release.set()
                results = await collect(samples, lambda s: s.kind == 'PHYSICAL_RESULT', 2)
                self.assertEqual(results[0], first)
                self.assertEqual(results[1].quality, 'BAD_TIMEOUT')
                self.assertEqual(samples.captured_events, 4)
            finally:
                await runner.stop()

    async def test_untimed_good_does_not_erase_last_timed_success(self):
        for driver in (ModbusRunner, OpcUaRunner):
            with self.subTest(driver=driver.__name__):
                engine, snapshot, samples, clock = setup_engine(report=50)
                device = snapshot.devices[0]
                point = replace(device.points[0], poll_interval_ms=50)
                if driver is OpcUaRunner:
                    point = replace(point, modbus=None, opcua=OpcUaAddress('ns=2;s=number'))
                    device = replace(device, protocol='opcua', connection=replace(
                        device.connection, security_policy='None', security_mode='None'))
                device = replace(device, points=(point,))
                runtime, runner = runtime_with(device, snapshot, samples, driver)
                engine.configure(runtime.snapshot, 0, generation=1)
                source = datetime(2000, 1, 1, tzinfo=timezone.utc)
                data = SimpleNamespace(Value=SimpleNamespace(Value=0), StatusCode=None, SourceTimestamp=source)
                with patch.object(modbus.ModbusReader, '_read_once', return_value=[0]), patch.object(opcua, 'Client') as client:
                    client.return_value.connect = AsyncMock()
                    client.return_value.disconnect = AsyncMock()
                    client.return_value.get_node.return_value.read_data_value = AsyncMock(return_value=data)
                    await runner.start()
                    try:
                        first, = await collect(samples, lambda s: s.quality == 'GOOD', 1)
                        self.assertTrue(engine.accept(first, first.monotonic_time))
                        clock.valid = False
                        clock.generation += 1
                        untimed, = await collect(samples, lambda s: s.timestamp is None, 1)
                        self.assertEqual(untimed.quality, 'GOOD')
                        self.assertFalse(engine.accept(untimed, untimed.monotonic_time))
                        self.assertEqual(engine.time_invalid_events, 1)
                        state = runner.diagnostics(device, untimed.monotonic_time)[0]
                        self.assertEqual(state['lastGoodTimestamp'], first.timestamp)
                        clock.valid = True
                        clock.generation += 1
                        restored, = await collect(samples, lambda s: s.timestamp is not None, 1)
                        self.assertGreater(restored.timestamp, first.timestamp)
                        self.assertTrue(engine.accept(restored, restored.monotonic_time))
                        for sample in (first, untimed, restored):
                            self.assertEqual(sample.source_timestamp_ms, 946684800000 if driver is OpcUaRunner else None)
                    finally:
                        await runner.stop()
