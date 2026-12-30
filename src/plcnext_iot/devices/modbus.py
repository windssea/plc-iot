"""Restartable block polling with bounded admission and point diagnostics."""
import asyncio

from plcnext_iot.devices.runtime import device_diagnostics
from plcnext_iot.drivers.modbus import ModbusReader, ReadError
from plcnext_iot.messaging.v2_protocol import backoff_with_jitter
from plcnext_iot.points.read_plan import plan_reads
from plcnext_iot.points.events import PointEvents
from plcnext_iot.points.slots import skipped_after


class ModbusRunner:
    def __init__(self, device, runtime, samples):
        self.device, self.runtime, self.samples = device, runtime, samples
        self._task = None
        self._reader = None
        self.latest = {}
        self.skipped_polls = 0
        self.events = PointEvents(samples, self.latest)

    @property
    def last_error(self):
        return self.events.last_error

    async def start(self):
        if self._task is not None and not self._task.done():
            return
        self._reader = ModbusReader(self.device.connection, self.runtime.modbus_connections)
        self._task = asyncio.create_task(self._poll(), name='modbus:' + self.device.device_id)

    async def stop(self):
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if self._reader is not None:
            self._reader.close()
            self._reader = None

    def diagnostics(self, device, now):
        return device_diagnostics(self, device, now)

    async def _poll(self):
        loop = asyncio.get_running_loop()
        blocks, deadlines, active = (), [], None
        reconnect_at, fail_attempts = 0, 0
        connection = self.device.connection
        endpoint = (connection.host.lower(), connection.port)

        def on_fallback(point, value, quality):
            # A slow sibling must not move this completed read or its clock generation forward.
            nonlocal completed
            current = self.runtime.sample_context(self.device.device_id, self)
            self.events.result(context, point, value, quality, nominal, loop.time(), publish=context == current)
            completed += 1

        monitor = asyncio.create_task(self._states(), name='modbus-states:' + self.device.device_id)
        try:
            while True:
                context = self.runtime.sample_context(self.device.device_id, self)
                if context is None:
                    await asyncio.sleep(0.01)
                    continue
                if context != active:
                    active = context
                    conn = context.device.connection
                    blocks = plan_reads(
                        context.device.points,
                        max_read_registers=conn.max_read_registers,
                        max_register_gap=conn.max_register_gap,
                    )
                    origin = loop.time()
                    self.events.activate(context, {p.point_id: origin for b in blocks for p in b.points}, origin)
                    deadlines = self.events.plan.setdefault('modbus', [origin] * len(blocks))
                    for i, block in enumerate(blocks):
                        interval = block.poll_interval_ms / 1000
                        elapsed = skipped_after(deadlines[i], origin, interval)
                        if elapsed:
                            self._missed(elapsed * len(block.points))
                            deadlines[i] += elapsed * interval
                    self.events.plan['next_nominal'] = {p.point_id: deadlines[i]
                        for i, block in enumerate(blocks) for p in block.points}
                fallback_budget = 4
                for index, block in enumerate(blocks):
                    if loop.time() < deadlines[index]:
                        continue
                    interval = block.poll_interval_ms / 1000
                    context = self.runtime.sample_context(self.device.device_id, self)
                    if context != active:
                        break
                    nominal = deadlines[index]
                    completed = 0
                    try:
                        if loop.time() < reconnect_at:
                            continue
                        async with self.runtime.read_budget.acquire(endpoint, nominal + interval) as admitted:
                            if not admitted or self.runtime.sample_context(self.device.device_id, self) != context:
                                continue
                            try:
                                results, used = await self._reader.read_block(block, fallback_budget, on_fallback)
                                fallback_budget -= used
                            except ReadError as exc:
                                results = {p.point_id: (None, exc.quality) for p in block.points}
                        errors = [quality for _, quality in results.values() if quality != 'GOOD']
                        transport = next((q for q in errors if q in ('BAD_CONNECTION', 'BAD_TIMEOUT')), None)
                        current = self.runtime.sample_context(self.device.device_id, self)
                        if transport:
                            delay = backoff_with_jitter(
                                fail_attempts,
                                base_s=0.5,
                                cap_s=30.0,
                                device_key=self.device.device_id,
                            )
                            reconnect_at = loop.time() + delay
                            fail_attempts += 1
                        elif results and not errors:
                            reconnect_at, fail_attempts = 0, 0
                        captured = loop.time()
                        for point in block.points[completed:len(results)]:
                            value, quality = results[point.point_id]
                            self.events.result(context, point, value, quality, nominal, captured,
                                               publish=context == current)
                            completed += 1
                        if context == current and errors:
                            self.events.last_error = transport or errors[0]
                    finally:
                        # Cancellation may follow an already published prefix of this slot.
                        retired = (self.runtime.sample_published_at
                                   if self.runtime.sample_context(self.device.device_id,self) != context else None)
                        missed = skipped_after(nominal, loop.time(), interval, retired_at=retired)
                        self._missed((missed + 1) * len(block.points) - completed)
                        deadlines[index] = nominal + (missed + 1) * interval
                        for point in block.points:
                            self.events.plan['next_nominal'][point.point_id] = deadlines[index]
                if self.runtime.sample_context(self.device.device_id, self) == active:
                    self.events.expire(loop.time())
                await asyncio.sleep(max(0, min(min(deadlines, default=loop.time()+0.05), self.events.next_expiry()) - loop.time()))
        finally:
            monitor.cancel()
            await asyncio.gather(monitor, return_exceptions=True)
            self._reader.close()

    async def _states(self):
        while True:
            if self.runtime.sample_context(self.device.device_id, self) == self.events.context:
                self.events.expire(asyncio.get_running_loop().time())
            await asyncio.sleep(0.05)

    def _missed(self, count):
        self.skipped_polls += count
        self.samples.missed_poll_cycles += count
        self.samples.boot_context.accounting.add('missedPollCyclesTotal',count)
