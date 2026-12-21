"""Isolated Docker Hub test. Run only on the dedicated hub-wildcard-test network."""
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from plcnext_iot.messaging.file_logs import FileLogs
from plcnext_iot.messaging.settings import MqttSettings
from plcnext_iot.messaging.transport import PahoConnection


async def main(data):
    root = data / 'input'
    folder = root / 'logs'
    folder.mkdir(parents=True)
    a = folder / 'a.log'
    a.write_bytes(b'one\n')
    topic = 'ng/g/log'
    settings = MqttSettings('hub-wildcard-mqtt', 1883, tls=False)
    first = None
    stored = []
    for phase in range(2):
        logs = FileLogs('g', data, root)
        conn = PahoConnection(settings, 'wildcard01-linux-g', [topic+'/config', topic+'/ack'])
        await conn.open()
        try:
            while True:
                out = logs.poll()
                if out:
                    print('TX', *out, flush=True)
                    await conn.publish(*out)
                try:
                    incoming = await asyncio.wait_for(conn.receive(), .15)
                except TimeoutError:
                    continue
                print('RX', incoming.topic, incoming.payload, flush=True)
                msg = json.loads(incoming.payload)
                if incoming.topic.endswith('/config'):
                    reply = logs.receive(incoming.payload, True)
                    if reply:
                        print('TX', *reply, flush=True)
                        await conn.publish(*reply)
                    continue
                if incoming.retained or msg.get('status') != 'STORED':
                    continue
                if first is None:
                    first = msg
                    (folder / 'b.log').write_bytes(b'two\n')
                    continue
                logs.receive(incoming.payload, False)
                assert msg['generation'] not in logs.load()['inflight']
                stored.append(msg)
                if phase == 0:
                    assert msg['path'] == 'logs/b.log'
                    assert first['generation'] in logs.load()['inflight']
                    break
                if len(stored) == 2:
                    assert msg == first
                    a.rename(folder/'z.log')
                    with (folder/'z.log').open('ab') as f:
                        f.write(b'three\n')
                    a.write_bytes(b'four\n')
                if len(stored) == 4:
                    assert sorted(m['nextOffset'] for m in stored) == [4,4,5,10]
                    assert len({m['generation'] for m in stored}) == 3
                    assert not logs.load()['inflight']
                    check = FileLogs('g', data, root)
                    check.poll()
                    assert check.poll() is None
                    print('PASS 4 stored segments, 3 generations, no replay after restart')
                    return
        finally:
            await conn.close()


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        asyncio.run(asyncio.wait_for(main(Path(tmp)), 120))
