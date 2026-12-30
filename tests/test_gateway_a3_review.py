"""A3 review regressions with production transitions and injected protocol I/O."""
import asyncio
from dataclasses import replace
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from test_phase1_events import setup_engine
from test_phase1_collectors import collect
from plcnext_iot.config.models import OpcUaAddress
from plcnext_iot.core.sample_time import CaptureTime
from plcnext_iot.devices.modbus import ModbusRunner
from plcnext_iot.devices.opcua import OpcUaRunner
from plcnext_iot.devices.runtime import DeviceRuntime
from plcnext_iot.drivers import modbus, opcua
from plcnext_iot.messaging.health import HealthPublisher


class ReviewTests(unittest.IsolatedAsyncioTestCase):
    async def start_device(self, driver, snapshot, samples, read):
        if driver is ModbusRunner:
            self.enterContext(patch.object(modbus.ModbusReader, '_read_once', side_effect=read))
        else:
            client = self.enterContext(patch.object(opcua, 'Client')).return_value
            client.connect = AsyncMock()
            client.disconnect = AsyncMock()
            client.get_node.return_value.read_data_value = AsyncMock(side_effect=read)
        runtime = DeviceRuntime(lambda d: driver(d, runtime, samples), boot_context=samples.boot_context)
        self.addAsyncCleanup(runtime.shutdown, 2)
        transition = runtime.prepare(snapshot)
        await transition.activate()
        transition.publish()
        return runtime, runtime.runners['meter-A']

    async def test_modbus_heartbeat_during_reuse(self):
        await self.check_reuse(ModbusRunner)

    async def test_opcua_heartbeat_during_reuse(self):
        await self.check_reuse(OpcUaRunner)

    async def test_modbus_old_failure_is_not_current(self):
        await self.check_reuse(ModbusRunner, failed=True)

    async def test_opcua_old_failure_is_not_current(self):
        await self.check_reuse(OpcUaRunner, failed=True)

    async def check_reuse(self, driver, failed=False):
        _, snapshot, samples, clock = setup_engine()
        device = snapshot.devices[0]
        point = replace(device.points[0], poll_interval_ms=50)
        if driver is OpcUaRunner:
            point = replace(point, modbus=None, opcua=OpcUaAddress('ns=2;s=p0'))
            device = replace(device, protocol='opcua', connection=replace(
                device.connection, security_policy='None', security_mode='None'))
        snapshot = replace(snapshot, devices=(replace(device, points=(point,)),))
        old_read, new_read = asyncio.Event(), asyncio.Event()
        finish_old, finish_new = asyncio.Event(), asyncio.Event()
        clock.read = lambda ms: CaptureTime(200250 if finish_new.is_set() else 100125, True)
        calls = 0

        async def read(*args):
            nonlocal calls
            calls += 1
            if calls == 2:
                old_read.set()
                await finish_old.wait()
                if driver is ModbusRunner:
                    raise modbus.ReadError('BAD_PROTOCOL')
                raise TimeoutError
            if calls == 3:
                new_read.set()
                await finish_new.wait()
            return [2] if driver is ModbusRunner else SimpleNamespace(StatusCode=None, Value=SimpleNamespace(Value=2))

        runtime, runner = await self.start_device(driver, snapshot, samples, read)
        agent = SimpleNamespace(runtime=runtime, settings=SimpleNamespace(gateway_id='PLC-01'),
                                active_config_version=10, state='RUNNING')
        health = HealthPublisher(agent)

        def view():
            hb = health.snapshot('session-test', dict(batches=0, payloadBytes=0, droppedBatches=0))
            state = hb['devices'][0]
            return hb['activeConfigVersion'], hb['points']['good'], state['status'], state['lastGoodTimestamp'], state['lastError']

        await asyncio.wait_for(old_read.wait(), 2)
        self.assertEqual(view(), (10, 1, 'ONLINE', 100125, None))
        heartbeat_sent, confirm = asyncio.Event(), asyncio.Event()
        statuses = asyncio.Queue()

        def submit_publish(topic, payload, **options):
            if topic == 'heartbeat':
                heartbeat_sent.set()
            else:
                statuses.put_nowait(json.loads(payload))
            return topic

        async def wait_puback(topic):
            if topic == 'heartbeat':
                await confirm.wait()

        if failed:
            finish_old.set()
            await collect(samples, lambda s: s.quality.startswith('BAD_'), 1)
            self.assertEqual(view()[3:], (100125, 'BAD_PROTOCOL' if driver is ModbusRunner else 'BAD_TIMEOUT'))
        connection = SimpleNamespace(submit_publish=submit_publish, wait_puback=wait_puback)
        publisher = asyncio.create_task(health.run(connection, '', 'session-test'))
        self.addAsyncCleanup(self.stop_publisher, publisher)
        await asyncio.wait_for(heartbeat_sent.wait(), 2)
        transition = runtime.prepare(replace(snapshot, config_version=11, message_id='cfg-11'))
        await transition.activate()
        transition.publish()
        agent.active_config_version = 11
        self.assertIs(runtime.runners['meter-A'], runner)
        before = view()
        finish_old.set()
        await asyncio.wait_for(new_read.wait(), 2)
        pending = (11, 0, 'CONNECTING', None, None)
        self.assertEqual((before, view()), (pending, pending))
        confirm.set()
        status = await asyncio.wait_for(statuses.get(), 2)
        self.assertEqual(status['configVersion'], 11)
        self.assertEqual(status['device'], dict(deviceId='meter-A', status='CONNECTING',
                                                lastGoodTimestamp=None, lastError=None))
        finish_new.set()
        await collect(samples, lambda s: s.config_version == 11 and s.quality == 'GOOD', 1)
        self.assertEqual(view(), (11, 1, 'ONLINE', 200250, None))

    async def stop_publisher(self, task):
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

    async def test_timeout_leaves_unattempted_sibling_unread(self):
        await self.check_partial(3, True)

    async def test_exhausted_fallback_budget_leaves_tail_unread(self):
        await self.check_partial(6, False)

    async def check_partial(self, count, timeout):
        _, snapshot, samples, clock = setup_engine(points=count)
        device = snapshot.devices[0]
        points = tuple(replace(p, modbus=replace(p.modbus, address=i)) for i, p in enumerate(device.points))
        snapshot = replace(snapshot, devices=(replace(device, points=points),))
        requests = []

        async def read(block):
            requests.append((block.address, block.count))
            if block.count > 1:
                raise modbus.ReadError('BAD_PROTOCOL', 2)
            if block.address == 1:
                clock.valid = False
                clock.generation += 1
                if timeout:
                    raise modbus.ReadError('BAD_TIMEOUT')
            return [2]

        runtime, runner = await self.start_device(ModbusRunner, snapshot, samples, read)
        attempted = 2 if timeout else 4
        results = await collect(samples, lambda s: s.kind == 'PHYSICAL_RESULT', attempted)
        self.assertEqual(requests, [(0, count)] + [(i, 1) for i in range(attempted)])
        self.assertTrue(results[0].time_valid)
        self.assertIsNone(results[1].timestamp)
        self.assertEqual(results[1].quality, 'BAD_TIMEOUT' if timeout else 'GOOD')
        self.assertEqual(runner.events.last_good_timestamp, results[0].timestamp)
        self.assertEqual(set(runner.events.last_result), {p.point_id for p in points[:attempted]})
        self.assertTrue(all(runner.latest[p.point_id].quality == 'UNKNOWN' for p in points[attempted:]))
        self.assertEqual(samples.captured_events, count + attempted)
        self.assertEqual(samples.missed_poll_cycles, count - attempted)
        self.assertEqual(runtime.boot_context.accounting.snapshot()['counters']['missedPollCyclesTotal'], count - attempted)

    async def test_partial_restart_consumes_slot_once(self):
        await self.check_restart(False)

    async def test_partial_rollback_consumes_slot_once(self):
        await self.check_restart(True)

    async def test_partial_restart_skips_elapsed_slots_only(self):
        await self.check_restart(False, pause=.7)

    async def check_restart(self, rollback, pause=0):
        engine, snapshot, samples, _ = setup_engine('change', points=2)
        device = snapshot.devices[0]
        points = tuple(replace(p, poll_interval_ms=300, modbus=replace(p.modbus, address=i))
                       for i, p in enumerate(device.points))
        device = replace(device, points=points)
        snapshot = replace(snapshot, devices=(device,))
        engine.configure(snapshot, 0, generation=1)
        blocked = asyncio.Event()

        async def read(block):
            if blocked.is_set():
                return [5, 6]
            if block.count == 2:
                raise modbus.ReadError('BAD_PROTOCOL', 2)
            if block.address == 0:
                return [2]
            blocked.set()
            await asyncio.Event().wait()

        runtime, runner = await self.start_device(ModbusRunner, snapshot, samples, read)
        await asyncio.wait_for(blocked.wait(), 2)
        first, = await collect(samples, lambda s: s.kind == 'PHYSICAL_RESULT', 1)
        if rollback:
            changed = replace(device, connection=replace(device.connection, unit_id=2))
            transition = runtime.prepare(replace(snapshot, config_version=11, devices=(changed,)))
            await transition.activate()
            await transition.rollback()
        else:
            await runner.stop()
            if pause:
                await asyncio.sleep(pause)
            await runner.start()
        restart = round(asyncio.get_running_loop().time() * 1000)
        second, sibling = await collect(samples, lambda s: s.kind == 'PHYSICAL_RESULT', 2)
        periods = max(1, (restart - first.nominal_poll_due_mono_ms) // 300)
        self.assertEqual(second.nominal_poll_due_mono_ms - first.nominal_poll_due_mono_ms, periods * 300)
        self.assertEqual(sibling.nominal_poll_due_mono_ms, second.nominal_poll_due_mono_ms)
        self.assertEqual(samples.missed_poll_cycles, 1 + (periods - 1) * 2)
        for sample in (first, second):
            self.assertTrue(engine.accept(sample, sample.monotonic_time))
        batches = engine.prepare(1, second.timestamp, force=True)
        self.assertEqual([json.loads(b.payload)['values'][0]['value'] for b in batches], [0.2, 0.5])
