import { DatePipe } from '@angular/common';
import { Component, OnInit, inject, signal } from '@angular/core';
import { MatButtonModule } from '@angular/material/button';
import { MatCardModule } from '@angular/material/card';
import { MatIconModule } from '@angular/material/icon';
import { MatProgressSpinnerModule } from '@angular/material/progress-spinner';
import { catchError, forkJoin, map, of } from 'rxjs';
import { ApiService, HealthResponse, ReadinessResponse } from '../../core/api.service';
import { EventsService } from '../../core/events.service';

type ProbeState = 'loading' | 'connected' | 'error';

interface ProbeResult<T> {
  ok: boolean;
  data: T | null;
  error: string | null;
}

@Component({
  selector: 'app-health',
  imports: [DatePipe, MatButtonModule, MatCardModule, MatIconModule, MatProgressSpinnerModule],
  templateUrl: './health.html',
  styleUrl: './health.scss',
})
export class Health implements OnInit {
  private readonly api = inject(ApiService);
  protected readonly events = inject(EventsService);

  protected readonly status = signal<ProbeState>('loading');
  protected readonly healthPayload = signal<HealthResponse | null>(null);
  protected readonly readinessPayload = signal<ReadinessResponse | null>(null);
  protected readonly readinessOk = signal<boolean | null>(null);
  protected readonly errorMessage = signal<string | null>(null);
  protected readonly lastCheckedAt = signal<Date | null>(null);

  ngOnInit(): void {
    this.checkHealth();
  }

  checkHealth(): void {
    this.status.set('loading');
    this.errorMessage.set(null);

    const health$ = this.api.getHealth().pipe(
      map((data): ProbeResult<HealthResponse> => ({ ok: true, data, error: null })),
      catchError((err: { status?: number; message?: string }) =>
        of<ProbeResult<HealthResponse>>({
          ok: false,
          data: null,
          error: err.status
            ? `HTTP ${err.status}: API health endpoint failed`
            : 'Unable to reach TaskForge API (/healthz)',
        }),
      ),
    );

    const readiness$ = this.api.getReadiness().pipe(
      map((data): ProbeResult<ReadinessResponse> => ({ ok: true, data, error: null })),
      catchError(() =>
        of<ProbeResult<ReadinessResponse>>({
          ok: false,
          data: { status: 'not_ready', database: 'unavailable' },
          error: 'Database readiness check returned unavailable',
        }),
      ),
    );

    forkJoin({ health: health$, readiness: readiness$ }).subscribe(({ health, readiness }) => {
      this.lastCheckedAt.set(new Date());
      this.readinessPayload.set(readiness.data);
      this.readinessOk.set(readiness.ok);

      if (health.ok && health.data) {
        this.healthPayload.set(health.data);
        this.status.set('connected');
      } else {
        this.healthPayload.set(null);
        this.errorMessage.set(health.error ?? 'Unknown connection error');
        this.status.set('error');
      }
    });
  }
}
