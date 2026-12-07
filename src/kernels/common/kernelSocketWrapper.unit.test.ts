// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

import { EventEmitter } from 'events';
import { assert } from 'chai';
import { KernelSocketWrapper } from './kernelSocketWrapper';

class FakeWebSocket extends EventEmitter {
    public onopen = null;
    public onerror = null;
    public onclose = null;
    public onmessage = null;

    public send(_data: unknown, _callback: unknown): void {
        // No-op for receive-hook tests.
    }

    public close(): void {
        // No-op for receive-hook tests.
    }
}

suite('KernelSocketWrapper receive hook isolation', () => {
    test('Delivers the original message after a rejected hook', async () => {
        const Socket = KernelSocketWrapper(FakeWebSocket);
        const socket = new Socket();
        const payload = Buffer.from('message');
        socket.addReceiveHook(async () => {
            throw new Error('receive hook failed');
        });
        const delivered = new Promise<unknown[]>((resolve) => socket.on('message', (...args) => resolve(args)));

        socket.emit('message', payload, false);

        assert.deepEqual(await delivered, [payload, false]);
    });

    test('Waits for other hooks and preserves FIFO after a hook fails', async () => {
        const Socket = KernelSocketWrapper(FakeWebSocket);
        const socket = new Socket();
        const events: string[] = [];
        let release!: () => void;
        const gate = new Promise<void>((resolve) => {
            release = resolve;
        });
        let entered!: () => void;
        const started = new Promise<void>((resolve) => {
            entered = resolve;
        });
        socket.addReceiveHook(async () => {
            throw new Error('receive hook failed');
        });
        socket.addReceiveHook(async (data) => {
            if (data === 'first') {
                entered();
                await gate;
            }
            events.push(`hook:${data}`);
        });
        const delivered = new Promise<void>((resolve) => {
            socket.on('message', (data) => {
                events.push(`message:${data}`);
                if (data === 'second') {
                    resolve();
                }
            });
        });

        socket.emit('message', 'first');
        socket.emit('message', 'second');
        try {
            await started;
            await new Promise<void>((resolve) => setImmediate(resolve));
            assert.deepEqual(events, []);
        } finally {
            release();
        }
        await delivered;
        assert.deepEqual(events, ['hook:first', 'message:first', 'hook:second', 'message:second']);
    });

    test('Continues delivering subsequent messages after a provider listener throws', async () => {
        const Socket = KernelSocketWrapper(FakeWebSocket);
        const socket = new Socket();
        socket.addReceiveHook(async () => {});
        const delivered = new Promise<string>((resolve) => {
            socket.on('message', (data: string) => {
                if (data === 'first') {
                    throw new Error('provider failed');
                }
                resolve(data);
            });
        });

        socket.emit('message', 'first');
        socket.emit('message', 'second');

        assert.strictEqual(await delivered, 'second');
    });
});
