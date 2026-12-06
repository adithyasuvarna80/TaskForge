import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { Dlq } from './dlq';

describe('Dlq', () => {
  let httpMock: HttpTestingController;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [Dlq],
      providers: [provideRouter([]), provideHttpClient(), provideHttpClientTesting()],
    }).compileComponents();

    httpMock = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    httpMock.verify();
  });

  it('renders grouped error summaries and dead job rows', () => {
    const fixture = TestBed.createComponent(Dlq);
    fixture.detectChanges();

    httpMock.expectOne('/api/v1/dlq?limit=50').flush({
      results: [
        {
          id: '01950000-0000-7000-8000-000000000002',
          queue: 'emails',
          task: 'demo_tasks.flaky',
          state: 'dead',
          priority: 0,
          attempts: 3,
          max_attempts: 3,
          timeout_s: 60,
          run_at: '2026-12-05T12:00:00Z',
          worker_id: null,
          lease_expires_at: null,
          cancel_requested: false,
          last_error: 'ValueError: upstream unreachable',
          replay_count: 0,
          created_at: '2026-12-05T12:00:00Z',
          started_at: '2026-12-05T12:00:01Z',
          finished_at: '2026-12-05T12:00:05Z',
          payload: {},
          result: null,
          idempotency_key: null,
          attempt_history: [],
        },
      ],
      groups: [
        {
          task: 'demo_tasks.flaky',
          error_signature: 'ValueError: upstream unreachable',
          count: 4,
          latest_failed_at: '2026-12-05T12:00:05Z',
        },
      ],
      next_cursor: null,
      has_more: false,
    });
    fixture.detectChanges();

    const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
    expect(text).toContain('demo_tasks.flaky');
    expect(text).toContain('ValueError: upstream unreachable');
    expect(text).toContain('4');
  });
});
