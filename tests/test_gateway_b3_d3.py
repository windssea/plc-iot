"""Offline field configuration and first health publication on runner reload."""
import asyncio
from dataclasses import replace
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from test_phase1_collectors import collect
from test_phase1_events import ROOT, setup_engine
from plcnext_iot.config.models import ConfigSnapshot, ConfigValidationError, OpcUaAddress
from plcnext_iot.config.patch import materialize, parse_command
from plcnext_iot.contracts import validate_message
from plcnext_iot.core.sample_time import CaptureTime
from plcnext_iot.devices.modbus import ModbusRunner
from plcnext_iot.devices.opcua import OpcUaRunner
from plcnext_iot.devices.runtime import DeviceRuntime
from plcnext_iot.drivers import modbus, opcua
from plcnext_iot.messaging.health import HealthPublisher
from plcnext_iot.messaging.messages import encode
from plcnext_iot.provisioning.devices import detail, summary


class FieldConfigTests(unittest.TestCase):
    def test_field_metadata_and_rejected_patch_leave_active_snapshot_intact(self):
        fixtures = ROOT / 'contracts/examples/valid'
        for fixture in ('config-set', 'config-opcua'):
            with self.subTest(fixture=fixture):
                config = json.loads((fixtures / f'{fixture}.json').read_bytes())
                device = config['config']['devices'][0]
                device['name'] = '现场设备'
                if fixture == 'config-set':
                    device['connection'].update(maxReadRegisters=16, maxRegisterGap=0)
                point = device['points'][0]
                point.update(name='现场压力', unit='kPa', reportMode='change', deadband=1,
                             pollIntervalMs=1000, staleAfterMs=5000)
                active = ConfigSnapshot.parse(encode(config), 'PLC-01')
                original = detail(active.devices[0])
                self.assertEqual(summary(active.devices[0])['name'], '现场设备')
                self.assertEqual(original['points'], [point])
                if fixture == 'config-set':
                    self.assertEqual(original['connection'], device['connection'])
                command = json.loads((fixtures / 'config-patch.json').read_bytes())
                command['baseMessageId'] = active.message_id
                command['operations'][0].update(deviceId=device['deviceId'], device=device)
                for key, value in [('alias', '平台别名'), ('T', 60000), ('bitIndex', 3), ('name', '')]:
                    with self.subTest(key=key):
                        device['points'] = [dict(point, **{key: value})]
                        with self.assertRaises(ConfigValidationError):
                            parse_command(encode(command), 'PLC-01')
                device['points'] = [dict(point, pollIntervalMs=10000)]
                with self.assertRaises(ConfigValidationError) as rejected:
                    parse_command(encode(command), 'PLC-01')
                self.assertIn('INVALID_STALE_INTERVAL', {i.code for i in rejected.exception.issues})
                self.assertEqual(detail(active.devices[0]), original)
                device['points'][0]['staleAfterMs'] = 10000
                applied = materialize(parse_command(encode(command), 'PLC-01'), active, 'PLC-01')
                self.assertEqual(applied.devices[0].points[0], replace(active.devices[0].points[0],
                                 poll_interval_ms=10000, stale_after_ms=10000))
                self.assertEqual(detail(active.devices[0]), original)
                command.update(configVersion=12, messageId='restore-12', baseConfigVersion=11)
                command['operations'][0]['device'] = json.loads(active.wire_json)['config']['devices'][0]
                with self.assertRaises(ConfigValidationError) as mismatch:
                    materialize(parse_command(encode(command), 'PLC-01'), applied, 'PLC-01')
                self.assertEqual(mismatch.exception.issues[0].code, 'BASE_CONFIG_MISMATCH')
                command['baseMessageId'] = applied.message_id
                restored = materialize(parse_command(encode(command), 'PLC-01'), applied, 'PLC-01')
                self.assertEqual((restored.config_version, restored.devices), (12, active.devices))

    def test_signed_high_bit_decoded_before_scaling(self):
        _, snapshot, _, _ = setup_engine()
        point = snapshot.devices[0].points[0]
        for order, words in [('AB', [0x8000]), ('BA', [0x0080]), ('ABCD', [0x8000, 0]),
                             ('BADC', [0x0080, 0]), ('CDAB', [0, 0x8000]), ('DCBA', [0, 0x0080])]:
            width = len(order) * 8
            for prefix, sign in [('int', -1), ('uint', 1)]:
                raw = sign * 2 ** (width - 1)
                p = replace(point, data_type=f'{prefix}{width}', scale=.5, offset=1,
                            modbus=replace(point.modbus, byte_order=order))
                self.assertEqual(modbus.decode(p, words), raw * .5 + 1)
                self.assertEqual(opcua.decode(p, raw), raw * .5 + 1)
                with self.assertRaises(ValueError):
                    opcua.decode(p, raw + sign * 2 ** (width - 1))


class HealthReloadTests(unittest.IsolatedAsyncioTestCase):
    async def test_heartbeat_period_and_status_change_only(self):
        _, snapshot, _, _ = setup_engine()
        device = snapshot.devices[0]
        sent = []
        now = 0

        def diagnostics(device, tick):
            error = 'BAD_TIMEOUT' if tick >= 1 else None
            return dict(deviceId=device.device_id, status='OFFLINE' if error else 'ONLINE',
                        lastError=error, lastGoodTimestamp=1000 if not tick else 1500), int(not error), 1

        async def advance(seconds):
            nonlocal now
            self.assertEqual(seconds, .5)
            now += seconds
            if now > 30:
                raise asyncio.CancelledError

        runtime = SimpleNamespace(snapshot=snapshot, runners={device.device_id: SimpleNamespace(diagnostics=diagnostics)})
        agent = SimpleNamespace(runtime=runtime, settings=SimpleNamespace(gateway_id='PLC-01'),
                                active_config_version=10, state='RUNNING')
        connection = SimpleNamespace(wait_puback=AsyncMock(),
            submit_publish=lambda topic, payload, **kw: sent.append((now, topic)))
        clock = SimpleNamespace(monotonic=lambda: now, time_ns=lambda: int((now + 100) * 1e9))
        with patch('plcnext_iot.messaging.health.time', clock), \
                patch('plcnext_iot.messaging.health.asyncio', SimpleNamespace(sleep=advance)):
            with self.assertRaises(asyncio.CancelledError):
                await HealthPublisher(agent).run(connection, '', 'session-test')
        self.assertEqual(sent, [(0, 'heartbeat'), (0, 'device/status'), (1, 'device/status'), (30, 'heartbeat')])

    async def test_modbus_same_and_new_context(self):
        await self.check_first_report(ModbusRunner)

    async def test_opcua_same_and_new_context(self):
        await self.check_first_report(OpcUaRunner)

    async def check_first_report(self, driver):
        _, snapshot, samples, clock = setup_engine()
        device = snapshot.devices[0]
        point = replace(device.points[0], poll_interval_ms=50, stale_after_ms=200)
        clock.read = lambda ms: CaptureTime(100125, True)
        calls = 0

        async def read(*args):
            nonlocal calls
            calls += 1
            if calls == 1:
                return [0] if driver is ModbusRunner else SimpleNamespace(StatusCode=None, Value=SimpleNamespace(Value=0))
            if calls == 2:
                if driver is ModbusRunner:
                    raise modbus.ReadError('BAD_TIMEOUT')
                raise TimeoutError
            await asyncio.Event().wait()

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
        snapshot = replace(snapshot, devices=(replace(device, points=(point,)),))
        runtime = DeviceRuntime(lambda d: driver(d, runtime, samples), boot_context=samples.boot_context)
        self.addAsyncCleanup(runtime.shutdown, 2)
        agent = SimpleNamespace(runtime=runtime, settings=SimpleNamespace(gateway_id='PLC-01'),
                                active_config_version=10, state='RUNNING')
        transition = runtime.prepare(snapshot)
        await transition.activate()
        transition.publish()
        await collect(samples, lambda s: s.quality == 'STALE', 1)
        self.assertEqual(samples.captured_events, 4)
        for version, yield_before_publish in [(10, False), (10, True), (11, True)]:
            with self.subTest(version=version, yield_before_publish=yield_before_publish):
                expected = ('OFFLINE', 'BAD_TIMEOUT', 100125) if version == 10 else ('CONNECTING', None, None)
                await runtime.shutdown(2)
                target = snapshot if version == 10 else replace(snapshot, config_version=11, message_id='cfg-11')
                transition = runtime.prepare(target)
                await transition.activate()
                if yield_before_publish:
                    await asyncio.sleep(0)
                transition.publish()
                agent.active_config_version = version
                health = HealthPublisher(agent, boot_context=runtime.boot_context)
                immediate = health.snapshot('session-test', {})['devices'][0]
                self.assertIsNone(runtime.runners[device.device_id].events.context)
                sent = asyncio.Queue()
                connection = SimpleNamespace(connected=True, wait_puback=AsyncMock(),
                    submit_publish=lambda topic, payload, **kw: sent.put_nowait((topic, payload)))
                task = asyncio.create_task(health.run(connection, '', 'session-test'))
                try:
                    topic, heartbeat = await asyncio.wait_for(sent.get(), 2)
                    self.assertEqual(topic, 'heartbeat')
                    self.assertEqual(validate_message('heartbeat', heartbeat), [])
                    topic, status = await asyncio.wait_for(sent.get(), 2)
                    self.assertEqual(topic, 'device/status')
                    self.assertEqual(validate_message('deviceStatus', status), [])
                    first = json.loads(heartbeat)['devices'][0]
                    self.assertEqual(json.loads(status)['device'], first)
                    self.assertEqual(json.loads(status)['configVersion'], version)
                    self.assertEqual((first['status'], first['lastError'], first['lastGoodTimestamp']), expected)
                    self.assertEqual(immediate, first)
                    if version == 10:
                        self.assertEqual(samples.captured_events, 4)
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
