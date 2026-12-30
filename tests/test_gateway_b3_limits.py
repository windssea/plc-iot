"""B3: exercise the SDK handoff and comparison before display formatting."""
from dataclasses import replace
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from test_phase1_collectors import collect, runtime_with
from test_phase1_events import ROOT, event, setup_engine
from plcnext_iot.config.models import ConfigSnapshot, OpcUaAddress
from plcnext_iot.devices.modbus import ModbusRunner
from plcnext_iot.drivers import modbus, opcua
from plcnext_iot.messaging.messages import encode
from plcnext_iot.provisioning.devices import detail


class ReadLimitTests(unittest.IsolatedAsyncioTestCase):
    async def test_register_limit_applies_to_merging_not_single_point_width(self):
        split = [(0, 1), (4, 1)]
        for limit, gap, expected in [(1, None, [(0, 2)]), (None, None, split),
                                     (16, 2, split), (16, 3, [(0, 5)]), (4, 2, split), (4, 3, split)]:
            with self.subTest(limit=limit, gap=gap):
                wire = json.loads((ROOT / 'contracts/examples/valid/config-set.json').read_bytes())
                device = wire['config']['devices'][0]
                connection = device['connection']
                connection['host'] = 'unused.invalid'
                if limit is not None:
                    connection['maxReadRegisters'] = limit
                if gap is not None:
                    connection['maxRegisterGap'] = gap
                point = device['points'][0]
                point['scale'] = 1
                if limit == 1:
                    point['dataType'] = 'uint32'
                    point['modbus']['byteOrder'] = 'ABCD'
                else:
                    device['points'].append(dict(point, pointId='other', modbus=dict(point['modbus'], address=4)))
                snapshot = ConfigSnapshot.parse(encode(wire), 'PLC-01')
                device = snapshot.devices[0]
                self.assertEqual(detail(device)['connection'], connection)
                _, _, samples, _ = setup_engine()
                _, runner = runtime_with(device, snapshot, samples, ModbusRunner)
                calls = []

                async def read(address, *, count, device_id):
                    calls.append((address, count))
                    return SimpleNamespace(isError=lambda: False, function_code=3,
                                           registers=list(range(address + 1, address + count + 1)))

                with patch.object(modbus, 'AsyncModbusTcpClient') as client:
                    client.return_value.connect = AsyncMock(return_value=True)
                    client.return_value.read_holding_registers = read
                    await runner.start()
                    try:
                        results = await collect(samples, lambda s: s.kind == 'PHYSICAL_RESULT', len(device.points))
                        if limit == 1:
                            completed = results[0].monotonic_time
                            statuses = [runner.diagnostics(device, completed + ms / 1000)[0]['status']
                                        for ms in (4999, 5000, 5001)]
                            self.assertEqual(statuses, ['ONLINE', 'OFFLINE', 'OFFLINE'])
                    finally:
                        await runner.stop()
                self.assertEqual(calls, expected)
                self.assertEqual([s.value for s in results], [65538] if limit == 1 else [1, 5])

    def test_deadband_compares_unrounded_engineering_values(self):
        for driver in (modbus, opcua):
            for scale, band, raw, expected in [(1, 1, (7, 8, 7), [7]),
                                                (.1, .1, (2, 3), [.2, .30000000000000004])]:
                with self.subTest(driver=driver.__name__, scale=scale):
                    engine, snapshot, samples, _ = setup_engine('change', band)
                    device = snapshot.devices[0]
                    point = replace(device.points[0], scale=scale)
                    if driver is opcua:
                        point = replace(point, modbus=None, opcua=OpcUaAddress('ns=2;s=p0'))
                        device = replace(device, protocol='opcua')
                    engine.configure(replace(snapshot, devices=(replace(device, points=(point,)),)), 0)
                    values = [driver.decode(point, [v] if driver is modbus else v) for v in raw]
                    if scale == .1:
                        self.assertEqual(values[1] - values[0], .10000000000000003)
                    for tick, value in enumerate(values):
                        engine.accept(event(samples, value, q=tick * 1000), tick)
                    batches = engine.prepare(3, 103000, force=True)
                    self.assertEqual([json.loads(b.payload)['values'][0]['value'] for b in batches], expected)
