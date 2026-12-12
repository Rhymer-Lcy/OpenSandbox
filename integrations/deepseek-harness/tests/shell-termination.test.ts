// Copyright 2026 The OpenSandbox Authors
// SPDX-License-Identifier: Apache-2.0

// Termination reporting at the execd boundary. Event orders are driven explicitly; where a
// clock matters it is a stubbed performance.now(), so no assertion depends on host scheduling.

import { Context } from '@deepseek-ai/cordis';
import type { ServerStreamEvent } from '@alibaba-group/opensandbox';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { RemoteShell } from '../src/shell.js';
import type { BindingState, BoundSandbox } from '../src/types.js';
import { deferred, fakeSandbox } from './fixtures/sdk-facade.js';

function fixture(options: { settlementTimeoutMs?: number } = {}) {
  const sdk = fakeSandbox('sandbox-t');
  sdk.commands.getCommandStatus.mockImplementation(async id => ({ id, running: false, exitCode: 0 }));
  const descriptor = Object.freeze({ version: 1 as const, sessionId: 'session-t', sandboxId: sdk.sandbox.id, remoteCwd: '/workspace' });
  let state: BindingState = 'open';
  const binding: BoundSandbox = Object.freeze({ descriptor, sandbox: sdk.sandbox,
    get state() { return state; },
    close: async () => { state = 'closed'; }, kill: async () => { state = 'killed'; }, toJSON: () => descriptor });
  return { ...sdk, shell: new RemoteShell(new Context(), { binding, ...options }) };
}
function controlled(sdk: ReturnType<typeof fakeSandbox>) {
  const items: (ServerStreamEvent | null)[] = [];
  let wake = deferred<void>();
  sdk.commands.runStream.mockImplementation(async function* () {
    for (;;) {
      while (!items.length) await wake.promise;
      const item = items.shift();
      if (!items.length) wake = deferred<void>();
      if (item === null) return;
      if (item) yield item;
    }
  });
  return { send(item: ServerStreamEvent | null) { items.push(item); wake.resolve(); } };
}
const terminal = (ename: string, evalue?: unknown): ServerStreamEvent =>
  ({ type: 'error', error: { ename, ...(evalue === undefined ? {} : { evalue }), traceback: [] } }) as ServerStreamEvent;
async function tick() { for (let i = 0; i < 15; i++) await Promise.resolve(); }
afterEach(() => { vi.useRealTimers(); vi.restoreAllMocks(); });

describe('exit statuses reported by execd', () => {
  it('reports -1 (Go ExitCode for a signal death) as a null exit code without inventing a signal', async () => {
    const f = fixture(); const flow = controlled(f);
    const h = await f.shell.execute(f.shell.resolve({ command: 'kill -TERM $$', timeoutMs: 60_000 }));
    flow.send({ type: 'init', text: 'cmd' });
    flow.send(terminal('CommandExecError', '-1'));
    expect(await h.result()).toMatchObject({ exitCode: null, signal: null, timedOut: false, aborted: false });
    expect(h.exitCode).toBeNull(); expect(h.status).toBe('completed');
  });
  it.each([0, 1, 7, 128, 143, 255])('keeps the legitimate exit status %s', async code => {
    const f = fixture(); const flow = controlled(f);
    const h = await f.shell.execute(f.shell.resolve({ command: 'exit', timeoutMs: 60_000 }));
    flow.send({ type: 'init', text: 'cmd' });
    flow.send(terminal('CommandExecError', String(code)));
    expect(await h.result()).toMatchObject({ exitCode: code, signal: null, timedOut: false, aborted: false });
  });
  it.each(['-2', '-9', '-255', '1.5', '', 'signal: killed', '9007199254740993'])(
    'rejects the out-of-contract exit value %j as a runner failure', async value => {
      const f = fixture(); const flow = controlled(f);
      const h = await f.shell.execute(f.shell.resolve({ command: 'exit', timeoutMs: 60_000 }));
      flow.send({ type: 'init', text: 'cmd' });
      flow.send(terminal('CommandExecError', value));
      await expect(h.result()).rejects.toMatchObject({ code: 'runner_failed' });
      expect(h.exitCode).toBeNull();
    });
  it('rejects a terminal event without an exit value as a runner failure', async () => {
    const f = fixture(); const flow = controlled(f);
    const h = await f.shell.execute(f.shell.resolve({ command: 'exit', timeoutMs: 60_000 }));
    flow.send({ type: 'init', text: 'cmd' });
    flow.send(terminal('CommandExecError'));
    await expect(h.result()).rejects.toMatchObject({ code: 'runner_failed' });
  });
  it('reports a status-confirmed signal death after a local stop as a null exit code', async () => {
    const f = fixture(); const flow = controlled(f);
    f.commands.getCommandStatus.mockResolvedValue({ id: 'cmd', running: false, exitCode: -1 });
    const h = await f.shell.execute(f.shell.resolve({ command: 'sleep 20', onExpiry: 'none' }));
    flow.send({ type: 'init', text: 'cmd' }); await tick();
    expect(h.kill()).toBe(true);
    await h.done;
    expect(await h.result()).toMatchObject({ exitCode: null, signal: null, timedOut: false, aborted: false });
  });
  it.each([-2, 1.5])('treats the out-of-contract status exit %s like the stream does', async exitCode => {
    const f = fixture(); const flow = controlled(f);
    f.commands.getCommandStatus.mockResolvedValue({ id: 'cmd', running: false, exitCode });
    const h = await f.shell.execute(f.shell.resolve({ command: 'sleep 20', onExpiry: 'none' }));
    flow.send({ type: 'init', text: 'cmd' }); await tick();
    expect(h.kill()).toBe(true);
    await h.done;
    await expect(h.result()).rejects.toMatchObject({ code: 'runner_failed' });
  });
  it('keeps a status without an exit code as an unknown (null) exit after a local stop', async () => {
    const f = fixture(); const flow = controlled(f);
    f.commands.getCommandStatus.mockResolvedValue({ id: 'cmd', running: false });
    const h = await f.shell.execute(f.shell.resolve({ command: 'sleep 20', onExpiry: 'none' }));
    flow.send({ type: 'init', text: 'cmd' }); await tick();
    expect(h.kill()).toBe(true);
    await h.done;
    expect(await h.result()).toMatchObject({ exitCode: null, timedOut: false, aborted: false });
  });
});

describe('explicit execd CommandTimeout', () => {
  /** Monotonic clock under test control; the deadline timer itself never runs unless faked. */
  function clock(start = 0) {
    let now = start;
    vi.spyOn(performance, 'now').mockImplementation(() => now);
    return { set(ms: number) { now = ms; } };
  }
  it('classifies CommandTimeout as a timeout, even when it arrives before the local timer runs', async () => {
    const t = clock(); const f = fixture(); const flow = controlled(f);
    const h = await f.shell.execute(f.shell.resolve({ command: 'sleep 20', timeoutMs: 1500 }));
    flow.send({ type: 'init', text: 'cmd' }); await tick();
    t.set(1502);
    flow.send(terminal('CommandTimeout', '-1'));
    expect(await h.result()).toMatchObject({ exitCode: null, signal: null, timedOut: true, aborted: false, timeoutMs: 1500 });
    expect(h.status).toBe('killed');
    expect(f.commands.interrupt).not.toHaveBeenCalled();
  });
  it('keeps an exit status that execd reports together with CommandTimeout', async () => {
    const f = fixture(); const flow = controlled(f);
    const h = await f.shell.execute(f.shell.resolve({ command: 'sleep 20', timeoutMs: 1500 }));
    flow.send({ type: 'init', text: 'cmd' });
    flow.send(terminal('CommandTimeout', '7'));
    expect(await h.result()).toMatchObject({ exitCode: 7, timedOut: true, aborted: false });
  });
  it.each(['wait: no child processes', 'signal: killed', '', undefined])('classifies CommandTimeout with the exit value %j as a timeout with a null exit code', async value => {
    const f = fixture(); const flow = controlled(f);
    const h = await f.shell.execute(f.shell.resolve({ command: 'sleep 20', timeoutMs: 1500 }));
    flow.send({ type: 'init', text: 'cmd' });
    flow.send(terminal('CommandTimeout', value));
    expect(await h.result()).toMatchObject({ exitCode: null, timedOut: true, aborted: false });
  });
  it.each(['-2', '-255', '1.5', '+7', '1e3', '9007199254740993'])(
    'rejects CommandTimeout with the out-of-contract exit value %j as a runner failure, like CommandExecError', async value => {
      const f = fixture(); const flow = controlled(f);
      const h = await f.shell.execute(f.shell.resolve({ command: 'sleep 20', timeoutMs: 1500 }));
      flow.send({ type: 'init', text: 'cmd' });
      flow.send(terminal('CommandTimeout', value));
      await expect(h.result()).rejects.toMatchObject({ code: 'runner_failed' });
      expect(h.exitCode).toBeNull();
    });
  it('rejects CommandTimeout as a runner failure when no deadline was sent (onExpiry none)', async () => {
    const f = fixture(); const flow = controlled(f);
    const h = await f.shell.execute(f.shell.resolve({ command: 'sleep 20', timeoutMs: 1500, onExpiry: 'none' }));
    expect(f.commands.runStream.mock.calls[0]?.[1]?.timeoutSeconds).toBeUndefined();
    flow.send({ type: 'init', text: 'cmd' });
    flow.send(terminal('CommandTimeout', '-1'));
    await expect(h.result()).rejects.toMatchObject({ code: 'runner_failed' });
  });
  it.each(['CommandFailed', undefined])('still rejects the unknown terminal name %j', async name => {
    const f = fixture(); const flow = controlled(f);
    const h = await f.shell.execute(f.shell.resolve({ command: 'sleep 20', timeoutMs: 1500 }));
    flow.send({ type: 'init', text: 'cmd' });
    flow.send({ type: 'error', error: { ...(name ? { ename: name } : {}), evalue: '-1' } } as ServerStreamEvent);
    await expect(h.result()).rejects.toMatchObject({ code: 'runner_failed' });
  });
  it('keeps the first recorded cause when an abort precedes CommandTimeout', async () => {
    const f = fixture(); const flow = controlled(f);
    f.commands.getCommandStatus.mockResolvedValue({ id: 'cmd', running: true });
    const ac = new AbortController();
    const h = await f.shell.execute(f.shell.resolve({ command: 'sleep 20', timeoutMs: 1500, signal: ac.signal }));
    flow.send({ type: 'init', text: 'cmd' }); await tick();
    ac.abort(); await tick();
    flow.send(terminal('CommandTimeout', '-1'));
    expect(await h.result()).toMatchObject({ exitCode: null, timedOut: false, aborted: true });
  });
  it('keeps an explicit kill as neither timeout nor abort when CommandTimeout follows', async () => {
    const f = fixture(); const flow = controlled(f);
    f.commands.getCommandStatus.mockResolvedValue({ id: 'cmd', running: true });
    const h = await f.shell.execute(f.shell.resolve({ command: 'sleep 20', timeoutMs: 1500 }));
    flow.send({ type: 'init', text: 'cmd' }); await tick();
    expect(h.kill()).toBe(true); await tick();
    flow.send(terminal('CommandTimeout', '-1'));
    expect(await h.result()).toMatchObject({ exitCode: null, timedOut: false, aborted: false });
    expect(h.status).toBe('killed');
  });
  it('lets a CommandTimeout that follows a local timeout settle the same timeout', async () => {
    vi.useFakeTimers(); const f = fixture(); const flow = controlled(f);
    f.commands.getCommandStatus.mockResolvedValue({ id: 'cmd', running: true });
    const h = await f.shell.execute(f.shell.resolve({ command: 'sleep 20', timeoutMs: 5 }));
    flow.send({ type: 'init', text: 'cmd' }); await tick();
    await vi.advanceTimersByTimeAsync(5);
    expect(f.commands.interrupt).toHaveBeenCalledWith('cmd');
    flow.send(terminal('CommandTimeout', '-1')); await vi.advanceTimersByTimeAsync(1);
    expect(await h.result()).toMatchObject({ exitCode: null, timedOut: true, aborted: false });
  });
  it('does not reclassify a run that a local timeout already settled', async () => {
    vi.useFakeTimers(); const f = fixture(); const flow = controlled(f);
    f.commands.getCommandStatus.mockResolvedValue({ id: 'cmd', running: false, exitCode: -1 });
    const h = await f.shell.execute(f.shell.resolve({ command: 'sleep 20', timeoutMs: 5 }));
    flow.send({ type: 'init', text: 'cmd' }); await tick();
    await vi.advanceTimersByTimeAsync(5); await h.done;
    const settled = await h.result();
    flow.send(terminal('CommandTimeout', '7')); flow.send(null); await tick();
    expect(await h.result()).toBe(settled);
    expect(settled).toMatchObject({ exitCode: null, timedOut: true, aborted: false });
  });
});
