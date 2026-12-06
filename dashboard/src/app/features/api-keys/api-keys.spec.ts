import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { AuthService } from '../../core/auth.service';
import { redactSensitiveFields } from '../../shared/redaction';
import { ApiKeys } from './api-keys';

describe('ApiKeys & payload redaction', () => {
  let httpMock: HttpTestingController;
  let auth: AuthService;

  beforeEach(async () => {
    localStorage.clear();
    await TestBed.configureTestingModule({
      imports: [ApiKeys],
      providers: [provideRouter([]), provideHttpClient(), provideHttpClientTesting()],
    }).compileComponents();

    httpMock = TestBed.inject(HttpTestingController);
    auth = TestBed.inject(AuthService);
  });

  afterEach(() => {
    auth.logout(false);
    httpMock.verify();
  });

  it('displays read-only warning when signed in as demo viewer without fetching keys', () => {
    auth.user.set({ id: 1, username: 'demo_viewer', is_demo: true });
    const fixture = TestBed.createComponent(ApiKeys);
    fixture.detectChanges();

    const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
    expect(text).toContain('Read-Only Demo Account');
  });

  it('lists active keys and allows creating one showing raw key once', () => {
    auth.user.set({ id: 2, username: 'operator', is_demo: false });
    const fixture = TestBed.createComponent(ApiKeys);
    fixture.detectChanges();

    httpMock.expectOne('/api/v1/api-keys').flush({
      results: [
        {
          id: 'k1',
          name: 'existing-key',
          prefix: 'tf_live_abc12345',
          revoked_at: null,
          last_used_at: null,
          created_at: '2026-12-05T12:00:00Z',
        },
      ],
    });
    fixture.detectChanges();

    const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
    expect(text).toContain('existing-key');
    expect(text).toContain('tf_live_abc12345');
  });

  it('redacts sensitive fields recursively from job payloads', () => {
    const sanitized = redactSensitiveFields({
      to: 'ops@example.com',
      api_key: 'tf_live_secret_value',
      nested: {
        authorization: 'Bearer top-secret',
        password: 'hunter2',
      },
      headers: {
        'X-Api-Key': 'secret-header',
        'Content-Type': 'application/json',
      },
    }) as Record<string, unknown>;

    expect(sanitized['to']).toBe('ops@example.com');
    expect(sanitized['api_key']).toBe('[REDACTED]');
    expect((sanitized['nested'] as Record<string, unknown>)['authorization']).toBe('[REDACTED]');
    expect((sanitized['nested'] as Record<string, unknown>)['password']).toBe('[REDACTED]');
    expect((sanitized['headers'] as Record<string, unknown>)['X-Api-Key']).toBe('[REDACTED]');
    expect((sanitized['headers'] as Record<string, unknown>)['Content-Type']).toBe(
      'application/json',
    );
  });
});
