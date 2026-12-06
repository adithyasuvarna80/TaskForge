import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { vi } from 'vitest';
import { EventsService } from '../../core/events.service';
import { Jobs } from './jobs';

describe('Jobs', () => {
  let httpMock: HttpTestingController;
  let events: EventsService;

  beforeEach(async () => {
    vi.useFakeTimers();
    await TestBed.configureTestingModule({
      imports: [Jobs],
      providers: [provideRouter([]), provideHttpClient(), provideHttpClientTesting()],
    }).compileComponents();

    httpMock = TestBed.inject(HttpTestingController);
    events = TestBed.inject(EventsService);
  });

  afterEach(() => {
    vi.useRealTimers();
    httpMock.verify();
  });

  it('loads jobs and updates rows in place on buffered WebSocket events', () => {
    const fixture = TestBed.createComponent(Jobs);
    fixture.detectChanges();

    httpMock.expectOne('/api/v1/jobs?limit=50').flush({
      results: [
        {
          id: '01950000-0000-7000-8000-000000000001',
          queue: 'default',
          task: 'demo_tasks.send_email',
          state: 'queued',
          priority: 0,
          attempts: 0,
          max_attempts: 3,
          timeout_s: 60,
          run_at: '2026-12-05T12:00:00Z',
          worker_id: null,
          lease_expires_at: null,
          cancel_requested: false,
          last_error: null,
          replay_count: 0,
          created_at: '2026-12-05T12:00:00Z',
          started_at: null,
          finished_at: null,
        },
      ],
      next_cursor: null,
      has_more: false,
    });
    fixture.detectChanges();

    events.emitEvent({
      type: 'job.completed',
      timestamp: '2026-12-05T12:00:02Z',
      job_id: '01950000-0000-7000-8000-000000000001',
      state: 'succeeded',
      attempts: 1,
      worker_id: 'worker-1',
    });
    vi.advanceTimersByTime(300);
    fixture.detectChanges();

    const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
    expect(text).toContain('demo_tasks.send_email');
    expect(text).toContain('succeeded');
    expect(text).toContain('worker-1');
  });
});
