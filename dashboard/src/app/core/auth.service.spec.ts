import { HttpClient, provideHttpClient, withInterceptors } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { forkJoin } from 'rxjs';
import { authInterceptor } from './auth.interceptor';
import { AuthService } from './auth.service';

describe('AuthService & authInterceptor', () => {
  let auth: AuthService;
  let http: HttpClient;
  let httpMock: HttpTestingController;

  beforeEach(() => {
    localStorage.clear();
    TestBed.configureTestingModule({
      providers: [
        provideRouter([{ path: 'login', children: [] }]),
        provideHttpClient(withInterceptors([authInterceptor])),
        provideHttpClientTesting(),
      ],
    });
    auth = TestBed.inject(AuthService);
    http = TestBed.inject(HttpClient);
    httpMock = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    auth.logout(false);
    httpMock.verify();
  });

  it('logs in via demoLogin and marks demo mode flag', () => {
    let username = '';
    auth.demoLogin().subscribe((res) => {
      username = res.user?.username ?? '';
    });

    const req = httpMock.expectOne('/api/v1/auth/demo-login');
    expect(req.request.method).toBe('POST');
    req.flush({
      access: 'demo-access',
      refresh: 'demo-refresh',
      user: { id: 9, username: 'demo_viewer', is_demo: true },
    });

    expect(username).toBe('demo_viewer');
    expect(auth.isAuthenticated()).toBe(true);
    expect(auth.isDemo()).toBe(true);
  });

  it('coalesces concurrent 401 responses into a single refresh request', () => {
    auth.accessToken.set('expired-token');
    auth.refreshToken.set('valid-refresh');

    let results: unknown[] = [];
    forkJoin([http.get('/api/v1/queues'), http.get('/api/v1/workers')]).subscribe((res) => {
      results = res;
    });

    const r1 = httpMock.expectOne('/api/v1/queues');
    const r2 = httpMock.expectOne('/api/v1/workers');
    expect(r1.request.headers.get('Authorization')).toBe('Bearer expired-token');
    r1.flush({ detail: 'expired' }, { status: 401, statusText: 'Unauthorized' });
    r2.flush({ detail: 'expired' }, { status: 401, statusText: 'Unauthorized' });

    const refreshReqs = httpMock.match('/api/v1/auth/refresh');
    expect(refreshReqs.length).toBe(1);
    refreshReqs[0].flush({ access: 'fresh-token', refresh: 'fresh-refresh' });

    const retry1 = httpMock.expectOne('/api/v1/queues');
    const retry2 = httpMock.expectOne('/api/v1/workers');
    expect(retry1.request.headers.get('Authorization')).toBe('Bearer fresh-token');
    expect(retry2.request.headers.get('Authorization')).toBe('Bearer fresh-token');
    retry1.flush({ results: [] });
    retry2.flush({ results: [] });

    expect(results.length).toBe(2);
    expect(auth.accessToken()).toBe('fresh-token');
  });
});
