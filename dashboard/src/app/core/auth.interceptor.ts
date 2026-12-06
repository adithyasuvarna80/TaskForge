import { HttpErrorResponse, HttpInterceptorFn } from '@angular/common/http';
import { inject } from '@angular/core';
import { catchError, switchMap, throwError } from 'rxjs';
import { AuthService } from './auth.service';

const PUBLIC_AUTH_PATHS = ['/api/v1/auth/login', '/api/v1/auth/demo-login', '/api/v1/auth/refresh'];

export const authInterceptor: HttpInterceptorFn = (req, next) => {
  const auth = inject(AuthService);

  if (PUBLIC_AUTH_PATHS.some((path) => req.url.includes(path)) || !req.url.includes('/api/v1/')) {
    return next(req);
  }

  const token = auth.accessToken();
  const authedReq = token
    ? req.clone({
        setHeaders: {
          Authorization: `Bearer ${token}`,
        },
      })
    : req;

  return next(authedReq).pipe(
    catchError((err: unknown) => {
      if (err instanceof HttpErrorResponse && err.status === 401 && auth.refreshToken()) {
        return auth.refreshAccessToken().pipe(
          switchMap((newToken) =>
            next(
              req.clone({
                setHeaders: {
                  Authorization: `Bearer ${newToken}`,
                },
              }),
            ),
          ),
          catchError((refreshErr) => {
            auth.logout(true);
            return throwError(() => refreshErr);
          }),
        );
      }
      if (err instanceof HttpErrorResponse && err.status === 401) {
        auth.logout(true);
      }
      return throwError(() => err);
    }),
  );
};
