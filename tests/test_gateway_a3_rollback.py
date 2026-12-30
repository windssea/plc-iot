"""R06/T03: distinguish a restarted task from a new sampling context."""
import asyncio
from dataclasses import replace
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from test_phase1_collectors import collect
from test_phase1_events import setup_engine
from plcnext_iot.config.models import OpcUaAddress
from plcnext_iot.core.sample_time import CaptureTime
from plcnext_iot.devices.modbus import ModbusRunner
from plcnext_iot.devices.opcua import OpcUaRunner
from plcnext_iot.devices.runtime import DeviceRuntime
from plcnext_iot.drivers import modbus, opcua
from plcnext_iot.messaging.health import HealthPublisher


class RollbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_modbus_rollback_retains_timeout(self):
        await self.check_transition(ModbusRunner, rollback=True)

    async def test_opcua_rollback_retains_timeout(self):
        await self.check_transition(OpcUaRunner, rollback=True)

    async def test_modbus_same_context_reload_retains_timeout(self):
        await self.check_transition(ModbusRunner, rollback=True, reload=True)

    async def test_opcua_same_context_reload_retains_timeout(self):
        await self.check_transition(OpcUaRunner, rollback=True, reload=True)

    async def test_modbus_publish_isolates_timeout(self):
        await self.check_transition(ModbusRunner, rollback=False)

    async def test_opcua_publish_isolates_timeout(self):
        await self.check_transition(OpcUaRunner, rollback=False)

    async def check_transition(self, driver, *, rollback, reload=False):
        _, snapshot, samples, clock = setup_engine()
        device = snapshot.devices[0]
        point = replace(device.points[0], poll_interval_ms=80, stale_after_ms=170)
        stamp = 100000
        clock.read = lambda ms: CaptureTime(stamp, True)
        calls = 0
        resume = asyncio.Event()

        async def read(*args):
            nonlocal calls, stamp
            calls += 1
            if calls == 2:
                stamp = 100205
                if driver is ModbusRunner:
                    raise modbus.ReadError('BAD_TIMEOUT')
                await client.connection_lost_callback(None)
                raise TimeoutError
            stamp = 100125 if calls == 1 else 211111
            return [2] if driver is ModbusRunner else SimpleNamespace(StatusCode=None, Value=SimpleNamespace(Value=2))

        if driver is ModbusRunner:
            self.enterContext(patch.object(modbus.ModbusReader, '_read_once', side_effect=read))
        else:
            point = replace(point, modbus=None, opcua=OpcUaAddress('ns=2;s=p0'))
            device = replace(device, protocol='opcua', connection=replace(
                device.connection, security_policy='None', security_mode='None'))
            client = self.enterContext(patch.object(opcua, 'Client')).return_value
            client.connect = AsyncMock()
            client.disconnect = AsyncMock()
            client.get_node.return_value.read_data_value = AsyncMock(side_effect=read)
        device = replace(device, points=(point,))
        snapshot = replace(snapshot, devices=(device,))
        runtime = DeviceRuntime(lambda d: driver(d, runtime, samples), boot_context=samples.boot_context)
        self.addAsyncCleanup(runtime.shutdown, 2)
        agent = SimpleNamespace(runtime=runtime, settings=SimpleNamespace(gateway_id='PLC-01'),
                                active_config_version=10, state='RUNNING')
        health = HealthPublisher(agent)

        def view():
            hb = health.snapshot('session-test', dict(batches=0, payloadBytes=0, droppedBatches=0))
            state, = hb['devices']
            return hb['activeConfigVersion'], state['status'], state['lastError'], state['lastGoodTimestamp']

        initial = runtime.prepare(snapshot)
        await initial.activate()
        initial.publish()
        runner = runtime.runners[device.device_id]
        stream = await collect(samples, lambda s: True, 3)
        self.assertEqual([s.quality for s in stream], ['UNKNOWN', 'GOOD', 'BAD_TIMEOUT'])
        stamp = 100390
        stale = await asyncio.wait_for(samples.get(), 2)
        self.assertEqual(stale.quality, 'STALE')
        failed = (10, 'OFFLINE', 'BAD_TIMEOUT', 100125)
        self.assertEqual(view(), failed)
        last = dict(runner.events.last_result)
        context = runner.events.context
        changed = replace(device, connection=replace(device.connection, port=device.connection.port + 1))
        candidate = runtime.prepare(replace(snapshot, devices=(changed,), config_version=11, message_id='cfg-11'))
        if driver is OpcUaRunner:
            client.connect.side_effect = resume.wait
        endpoint = device.connection if rollback else changed.connection
        async with runtime.read_budget.acquire((endpoint.host.lower(), endpoint.port),
                                               asyncio.get_running_loop().time() + 2) as admitted:
            self.assertTrue(admitted)
            await candidate.activate()
            if rollback:
                await candidate.rollback()
            else:
                candidate.publish()
                agent.active_config_version = 11
            immediate = view()
            await asyncio.sleep(.13)
            self.assertEqual(calls, 2)
            if rollback:
                self.assertIs(runtime.runners[device.device_id], runner)
                self.assertEqual(runner.events.context, context)
                self.assertEqual(runner.events.last_result, last)
                self.assertIs(runner.latest[point.point_id], stale)
                self.assertEqual(samples.captured_events, 4)
                expected = failed
            else:
                self.assertIsNot(runtime.runners[device.device_id], runner)
                expected = (11, 'CONNECTING', None, None)
            delayed = view()
            if reload:
                # Reloading the same snapshot can also replace the task's Python object.
                await runtime.shutdown(2)
                reactivation = runtime.prepare(snapshot)
                await reactivation.activate()
                reactivation.publish()
                restored = runtime.runners[device.device_id]
                self.assertIsNot(restored, runner)
                async with asyncio.timeout(1):
                    while restored.events.context is None:
                        await asyncio.sleep(0)
                self.assertEqual(restored.events.context, context)
                self.assertEqual(restored.events.last_result, last)
                self.assertEqual((calls, samples.captured_events), (2, 4))
            self.assertEqual((immediate, delayed, view()), (expected,) * 3)
        resume.set()
        good, = await collect(samples, lambda s: s.quality == 'GOOD', 1)
        self.assertEqual((good.timestamp, good.config_version), (211111, agent.active_config_version))
        if rollback and not reload:
            self.assertIs(runtime.runners[device.device_id], runner)
            self.assertIsNone(runner.last_error)
        self.assertEqual(view(), (agent.active_config_version, 'ONLINE', None, 211111))
