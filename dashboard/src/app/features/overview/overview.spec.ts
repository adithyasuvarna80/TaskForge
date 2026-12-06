import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { EventsService } from '../../core/events.service';
import { Overview } from './overview';

describe('Overview', () => {
  let httpMock: HttpTestingController;
  let events: EventsService;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [Overview],
      providers: [provideRouter([]), provideHttpClient(), provideHttpClientTesting()],
    }).compileComponents();

    httpMock = TestBed.inject(HttpTestingController);
    events = TestBed.inject(EventsService);
  });

  afterEach(() => {
    httpMock.verify();
  });

  it('renders KPI cards and charts after initial API load', () => {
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

    const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
    expect(text).toContain('42');
    expect(text).toContain('97.4%');
    expect(text).toContain('14.2 ms');
    expect(text).toContain('98.4 ms');
    expect(events).toBeTruthy();
  });
});
