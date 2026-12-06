import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { isValidFiveFieldCron } from './schedule-dialog';
import { Schedules } from './schedules';

describe('Schedules & cron validation', () => {
  let httpMock: HttpTestingController;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [Schedules],
      providers: [provideHttpClient(), provideHttpClientTesting()],
    }).compileComponents();

    httpMock = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    httpMock.verify();
  });

  it('validates 5-field cron expressions accurately', () => {
    expect(isValidFiveFieldCron('*/5 * * * *')).toBe(true);
    expect(isValidFiveFieldCron('0 9 * * 1-5')).toBe(true);
    expect(isValidFiveFieldCron('* * *')).toBe(false);
    expect(isValidFiveFieldCron('not a valid cron expr')).toBe(false);
  });

  it('displays schedules with next three run times', () => {
    const fixture = TestBed.createComponent(Schedules);
    fixture.detectChanges();

    httpMock.expectOne('/api/v1/schedules').flush({
      results: [
        {
          id: '01950000-0000-7000-8000-000000000003',
          name: 'five-min-digest',
          cron_expression: '*/5 * * * *',
          task: 'demo_tasks.send_email',
          queue: 'emails',
          payload: {},
          enabled: true,
          last_run_at: null,
          next_run_at: '2026-12-05T12:05:00Z',
          next_runs: ['2026-12-05T12:05:00Z', '2026-12-05T12:10:00Z', '2026-12-05T12:15:00Z'],
          created_at: '2026-12-05T12:00:00Z',
          updated_at: '2026-12-05T12:00:00Z',
        },
      ],
    });
    fixture.detectChanges();

    const el = fixture.nativeElement as HTMLElement;
    expect(el.textContent).toContain('five-min-digest');
    expect(el.textContent).toContain('*/5 * * * *');
    expect(el.querySelectorAll('.runs-list li').length).toBe(3);
  });
});
