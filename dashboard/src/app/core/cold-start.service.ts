import { HttpInterceptorFn } from '@angular/common/http';
import { Injectable, inject, signal } from '@angular/core';
import { finalize } from 'rxjs';

@Injectable({
  providedIn: 'root',
})
export class ColdStartService {
  readonly isColdStarting = signal(false);

  private activeSlowCount = 0;

  trackRequest(): () => void {
    let triggered = false;
    const timer = setTimeout(() => {
      triggered = true;
      this.activeSlowCount += 1;
      this.isColdStarting.set(true);
    }, 2500);

    return () => {
      clearTimeout(timer);
      if (triggered) {
        this.activeSlowCount = Math.max(0, this.activeSlowCount - 1);
        if (this.activeSlowCount === 0) {
          this.isColdStarting.set(false);
        }
      }
    };
  }
}

export const coldStartInterceptor: HttpInterceptorFn = (req, next) => {
  const coldStart = inject(ColdStartService);
  const done = coldStart.trackRequest();
  return next(req).pipe(finalize(() => done()));
};
