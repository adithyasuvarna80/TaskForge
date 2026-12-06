import { provideHttpClient } from '@angular/common/http';
import { provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { vi } from 'vitest';
import { AuthService } from './auth.service';
import { EventsService } from './events.service';
import { RealtimeEvent } from './models';

class FakeWebSocket {
  static instances: FakeWebSocket[] = [];
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;

  readonly url: string;
  readonly protocols?: string | string[];
  readyState = FakeWebSocket.CONNECTING;
  closeCalls = 0;

  onopen: ((ev: Event) => unknown) | null = null;
  onmessage: ((ev: MessageEvent) => unknown) | null = null;
  onerror: ((ev: Event) => unknown) | null = null;
  onclose: ((ev: CloseEvent) => unknown) | null = null;

  constructor(url: string, protocols?: string | string[]) {
    this.url = url;
    this.protocols = protocols;
    FakeWebSocket.instances.push(this);
  }

  close(): void {
    this.closeCalls += 1;
    this.readyState = FakeWebSocket.CLOSED;
  }

  triggerOpen(): void {
    this.readyState = FakeWebSocket.OPEN;
    this.onopen?.(new Event('open'));
  }

  triggerMessage(payload: unknown): void {
    this.onmessage?.({ data: JSON.stringify(payload) } as MessageEvent);
  }

  triggerClose(): void {
    this.readyState = FakeWebSocket.CLOSED;
    this.onclose?.(new CloseEvent('close'));
  }
}

describe('EventsService', () => {
  const originalWebSocket = globalThis.WebSocket;

  beforeEach(() => {
    vi.useFakeTimers();
    FakeWebSocket.instances = [];
    localStorage.clear();
    TestBed.configureTestingModule({
      providers: [provideRouter([]), provideHttpClient(), provideHttpClientTesting()],
    });
  });

  afterEach(() => {
    globalThis.WebSocket = originalWebSocket;
    vi.useRealTimers();
    localStorage.clear();
  });

  it('batches rapid burst events via bufferTime(250)', () => {
    const events = TestBed.inject(EventsService);
    const batches: RealtimeEvent[][] = [];
    const sub = events.events$.subscribe((batch) => batches.push(batch));

    for (let i = 0; i < 50; i += 1) {
      events.emitEvent({
        type: 'job.completed',
        timestamp: '2026-12-05T12:00:00Z',
        job_id: `job-${i}`,
        state: 'succeeded',
      });
    }

    // No emission before 250ms window flushes
    vi.advanceTimersByTime(100);
    expect(batches.length).toBe(0);

    // Single batched emission at 250ms containing all 50 events
    vi.advanceTimersByTime(200);
    expect(batches.length).toBe(1);
    expect(batches[0].length).toBe(50);

    sub.unsubscribe();
  });

  it('ignores callbacks from an older socket after a newer socket is created', () => {
    globalThis.WebSocket = FakeWebSocket as unknown as typeof WebSocket;

    const auth = TestBed.inject(AuthService);
    const events = TestBed.inject(EventsService);
    auth.accessToken.set('token-1');
    TestBed.tick();

    const initialCount = FakeWebSocket.instances.length;
    events.connect('token-1');
    expect(FakeWebSocket.instances.length).toBe(initialCount + 1);
    const oldSocket = FakeWebSocket.instances[FakeWebSocket.instances.length - 1];
    const origOldClose = oldSocket.onclose;
    const origOldMsg = oldSocket.onmessage;

    // Replace with a newer socket before the old socket's close/message callbacks settle
    events.connect('token-2');
    expect(FakeWebSocket.instances.length).toBe(initialCount + 2);
    const newSocket = FakeWebSocket.instances[FakeWebSocket.instances.length - 1];
    expect(oldSocket.closeCalls).toBe(1);

    newSocket.triggerOpen();
    expect(events.connectionState()).toBe('connected');

    // Simulate delayed close and late message arriving from the superseded socket
    origOldClose?.(new CloseEvent('close'));
    origOldMsg?.({
      data: JSON.stringify({
        type: 'job_failed',
        timestamp: '2026-12-06T08:00:00Z',
        job_id: 'stale-job',
      }),
    } as MessageEvent);

    vi.advanceTimersByTime(35_000);

    // Newer socket must stay connected without triggering reconnect or accepting stale frames
    expect(events.connectionState()).toBe('connected');
    expect(FakeWebSocket.instances.length).toBe(initialCount + 2);
    expect(events.latestBatch().length).toBe(0);
  });

  it('does not trigger reconnection on intentional disconnect', () => {
    globalThis.WebSocket = FakeWebSocket as unknown as typeof WebSocket;

    const auth = TestBed.inject(AuthService);
    const events = TestBed.inject(EventsService);
    auth.accessToken.set('token-1');
    TestBed.tick();

    expect(FakeWebSocket.instances.length).toBe(1);
    const activeSocket = FakeWebSocket.instances[0];
    const activeOnClose = activeSocket.onclose;
    activeSocket.triggerOpen();
    expect(events.connectionState()).toBe('connected');

    // Active socket retains close handler and handles intentional close without reconnecting
    events.disconnect();
    expect(events.connectionState()).toBe('disconnected');
    expect(activeSocket.onclose).toBeTruthy();

    activeOnClose?.(new CloseEvent('close'));
    vi.advanceTimersByTime(35_000);

    expect(events.connectionState()).toBe('disconnected');
    expect(FakeWebSocket.instances.length).toBe(1);
  });
});
