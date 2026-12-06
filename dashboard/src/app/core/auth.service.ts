import { Injectable, computed, inject, signal } from '@angular/core';
import { Router } from '@angular/router';
import { Observable, finalize, map, shareReplay, tap, throwError } from 'rxjs';
import { ApiService } from './api.service';
import { AuthTokensResponse, AuthUser } from './models';

const ACCESS_KEY = 'taskforge_access_token';
const REFRESH_KEY = 'taskforge_refresh_token';
const USER_KEY = 'taskforge_auth_user';

interface PersistedSession {
  access: string | null;
  refresh: string | null;
  user: AuthUser | null;
}

@Injectable({
  providedIn: 'root',
})
export class AuthService {
  private readonly api = inject(ApiService);
  private readonly router = inject(Router);

  private readonly initial = this.loadPersisted();
  private inFlightRefresh$: Observable<string> | null = null;

  readonly accessToken = signal<string | null>(this.initial.access);
  readonly refreshToken = signal<string | null>(this.initial.refresh);
  readonly user = signal<AuthUser | null>(this.initial.user);

  readonly isAuthenticated = computed(() => Boolean(this.accessToken()));
  readonly isDemo = computed(() => Boolean(this.user()?.is_demo));
  readonly username = computed(() => this.user()?.username ?? 'Operator');

  login(username: string, password: string): Observable<AuthTokensResponse> {
    return this.api.login(username, password).pipe(tap((res) => this.persistSession(res)));
  }

  demoLogin(): Observable<AuthTokensResponse> {
    return this.api.demoLogin().pipe(tap((res) => this.persistSession(res)));
  }

  refreshAccessToken(): Observable<string> {
    if (this.inFlightRefresh$) {
      return this.inFlightRefresh$;
    }

    const refresh = this.refreshToken();
    if (!refresh) {
      return throwError(() => new Error('No refresh token available.'));
    }

    this.inFlightRefresh$ = this.api.refreshToken(refresh).pipe(
      tap((res) => {
        this.accessToken.set(res.access);
        if (res.refresh) {
          this.refreshToken.set(res.refresh);
        }
        this.writeStorage(this.accessToken(), this.refreshToken(), this.user());
      }),
      map((res) => res.access),
      finalize(() => {
        this.inFlightRefresh$ = null;
      }),
      shareReplay(1),
    );

    return this.inFlightRefresh$;
  }

  logout(redirect = true): void {
    this.accessToken.set(null);
    this.refreshToken.set(null);
    this.user.set(null);
    this.inFlightRefresh$ = null;
    if (typeof localStorage !== 'undefined') {
      localStorage.removeItem(ACCESS_KEY);
      localStorage.removeItem(REFRESH_KEY);
      localStorage.removeItem(USER_KEY);
    }
    if (redirect) {
      void this.router.navigate(['/login']);
    }
  }

  private persistSession(tokens: AuthTokensResponse): void {
    const nextUser = tokens.user ?? this.user();
    this.accessToken.set(tokens.access);
    if (tokens.refresh) {
      this.refreshToken.set(tokens.refresh);
    }
    if (nextUser) {
      this.user.set(nextUser);
    }
    this.writeStorage(this.accessToken(), this.refreshToken(), this.user());
  }

  private writeStorage(access: string | null, refresh: string | null, user: AuthUser | null): void {
    if (typeof localStorage === 'undefined') {
      return;
    }
    if (access) localStorage.setItem(ACCESS_KEY, access);
    if (refresh) localStorage.setItem(REFRESH_KEY, refresh);
    if (user) localStorage.setItem(USER_KEY, JSON.stringify(user));
  }

  private loadPersisted(): PersistedSession {
    if (typeof localStorage === 'undefined') {
      return { access: null, refresh: null, user: null };
    }
    const access = localStorage.getItem(ACCESS_KEY);
    const refresh = localStorage.getItem(REFRESH_KEY);
    let user: AuthUser | null = null;
    const rawUser = localStorage.getItem(USER_KEY);
    if (rawUser) {
      try {
        user = JSON.parse(rawUser) as AuthUser;
      } catch {
        user = null;
      }
    }
    return { access, refresh, user };
  }
}
