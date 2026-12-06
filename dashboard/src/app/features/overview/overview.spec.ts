import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { vi } from 'vitest';
import { EventsService } from '../../core/events.service';
import { Overview } from './overview';

describe('Overview', () => {
  let httpMock: HttpTestingController;
  let events: EventsService;

  beforeEach(async () => {
    vi.useFakeTimers();
    await TestBed.configureTestingModule({
      imports: [Overview],
      providers: [provideRouter([]), provideHttpClient(), provideHttpClientTesting()],
    }).compileComponents();

    httpMock = TestBed.inject(HttpTestingController);
    events = TestBed.inject(EventsService);
  });

  afterEach(() => {
    vi.useRealTimers();
    httpMock.verify();
  });

  it('renders KPI cards and keeps throughput chart strictly per-250ms-batch', () => {
    const fixture = TestBed.createComponent(Overview);
    fixture.detectChanges();

    httpMock.expectOne('/api/v1/stats/overview?window=1h').flush({
      window: '1h',
      queued: 42,
      running: 5,
      succeeded: 300,
      failed: 8,
      cancelled: 2,
      throughput_per_min: 12.5,
      success_rate: 0.974,
      p50_wait_ms: 14.2,
      p99_wait_ms: 98.4,
      queue_depth: 42,
      workers_alive: 2,
    });
    httpMock.expectOne('/api/v1/queues').flush({ results: [] });
    httpMock.expectOne('/api/v1/workers').flush({ results: [] });
    fixture.detectChanges();

    const comp = fixture.componentInstance as unknown as {
      throughputSeries: () => { completed: number; failed: number; enqueued: number }[];
    };
    // Cumulative API window totals (300, 8, 42) must never be seeded into per-batch series
    expect(comp.throughputSeries()).toEqual([]);

    // Emitting a real 250ms batch records strictly the batch counts (2 completed, 1 failed)
    events.emitEvent({
      type: 'job_completed',
      timestamp: '2026-12-06T08:00:00Z',
      job_id: 'j-1',
    });
    events.emitEvent({
      type: 'job_completed',
      timestamp: '2026-12-06T08:00:00Z',
      job_id: 'j-2',
    });
    events.emitEvent({
      type: 'job_failed',
      timestamp: '2026-12-06T08:00:00Z',
      job_id: 'j-3',
    });
    vi.advanceTimersByTime(300);
    fixture.detectChanges();

    expect(comp.throughputSeries().length).toBe(1);
    expect(comp.throughputSeries()[0].completed).toBe(2);
    expect(comp.throughputSeries()[0].failed).toBe(1);
    expect(comp.throughputSeries()[0].enqueued).toBe(0);

    const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
    expect(text).toContain('42');
    expect(text).toContain('97.4%');
    expect(text).toContain('14.2 ms');
    expect(text).toContain('98.4 ms');
    expect(text).toContain('events / 250 ms batch');
  });

  it('cancels stale requests on window switch and prevents out-of-order overwrites', () => {
    const fixture = TestBed.createComponent(Overview);
    fixture.detectChanges();

    // Pending initial 1h requests
    const staleStats = httpMock.expectOne('/api/v1/stats/overview?window=1h');
    const staleQueues = httpMock.expectOne('/api/v1/queues');
    const staleWorkers = httpMock.expectOne('/api/v1/workers');

    // User switches window to 5m before 1h completes
    fixture.componentInstance.setWindow('5m');

    expect(staleStats.cancelled).toBe(true);
    expect(staleQueues.cancelled).toBe(true);
    expect(staleWorkers.cancelled).toBe(true);

    httpMock.expectOne('/api/v1/stats/overview?window=5m').flush({
      window: '5m',
      queued: 3,
      running: 1,
      succeeded: 12,
      failed: 0,
      cancelled: 0,
      throughput_per_min: 2.4,
      success_rate: 1.0,
      p50_wait_ms: 4.5,
      p99_wait_ms: 9.0,
      queue_depth: 3,
      workers_alive: 1,
    });
    httpMock.expectOne('/api/v1/queues').flush({ results: [] });
    httpMock.expectOne('/api/v1/workers').flush({ results: [] });
    fixture.detectChanges();

    const comp = fixture.componentInstance as unknown as {
      stats: () => { window: string; succeeded: number } | null;
    };
    expect(comp.stats()?.window).toBe('5m');
    expect(comp.stats()?.succeeded).toBe(12);
  });
});
