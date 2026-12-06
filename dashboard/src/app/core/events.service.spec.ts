import { provideHttpClient } from '@angular/common/http';
import { provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { vi } from 'vitest';
import { EventsService } from './events.service';
import { RealtimeEvent } from './models';

describe('EventsService', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    TestBed.configureTestingModule({
      providers: [provideRouter([]), provideHttpClient(), provideHttpClientTesting()],
    });
  });

  afterEach(() => {
    vi.useRealTimers();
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
});
