import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { Health } from './health';

describe('Health', () => {
  let httpMock: HttpTestingController;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [Health],
      providers: [provideHttpClient(), provideHttpClientTesting()],
    }).compileComponents();

    httpMock = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    httpMock.verify();
  });

  it('shows loading state initially and connected state on 200 /healthz', () => {
    const fixture = TestBed.createComponent(Health);
    fixture.detectChanges();

    const el = fixture.nativeElement as HTMLElement;
    expect(el.textContent).toContain('Checking API connection');

    httpMock.expectOne('/healthz').flush({ status: 'ok' });
    httpMock.expectOne('/readyz').flush({ status: 'ready', database: 'ok' });
    fixture.detectChanges();

    expect(el.textContent).toContain('API Connected');
    expect(el.textContent).toContain('Database Ready');
  });

  it('shows error state when /healthz fails', () => {
    const fixture = TestBed.createComponent(Health);
    fixture.detectChanges();

    httpMock.expectOne('/healthz').flush('down', { status: 502, statusText: 'Bad Gateway' });
    httpMock
      .expectOne('/readyz')
      .flush(
        { status: 'not_ready', database: 'unavailable' },
        { status: 503, statusText: 'Service Unavailable' },
      );
    fixture.detectChanges();

    const el = fixture.nativeElement as HTMLElement;
    expect(el.textContent).toContain('API Disconnected');
    expect(el.textContent).toContain('HTTP 502');
  });
});
