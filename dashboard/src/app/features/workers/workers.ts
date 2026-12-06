import { DatePipe } from '@angular/common';
import {
  ChangeDetectionStrategy,
  Component,
  DestroyRef,
  OnInit,
  inject,
  signal,
} from '@angular/core';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { MatButtonModule } from '@angular/material/button';
import { MatIconModule } from '@angular/material/icon';
import { ApiService } from '../../core/api.service';
import { EventsService } from '../../core/events.service';
import { WorkerInfo } from '../../core/models';
import { StatePanel } from '../../shared/state-panel/state-panel';
import { StatusBadge } from '../../shared/status-badge/status-badge';

const STALE_THRESHOLD_MS = 30_000;

@Component({
  selector: 'app-workers',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [DatePipe, MatButtonModule, MatIconModule, StatePanel, StatusBadge],
  templateUrl: './workers.html',
})
export class Workers implements OnInit {
  private readonly api = inject(ApiService);
  private readonly events = inject(EventsService);
  private readonly destroyRef = inject(DestroyRef);

  protected readonly workers = signal<WorkerInfo[]>([]);
  protected readonly loading = signal(true);
  protected readonly error = signal<string | null>(null);

  ngOnInit(): void {
    this.loadWorkers();

    this.events.events$.pipe(takeUntilDestroyed(this.destroyRef)).subscribe((batch) => {
      const heartbeats = batch.filter(
        (ev) => (ev.type === 'worker.heartbeat' || ev.type === 'worker_heartbeat') && ev.worker_id,
      );
      if (heartbeats.length === 0) {
        return;
      }
      const byId = new Map(heartbeats.map((ev) => [ev.worker_id!, ev]));
      let missingWorker = false;
      this.workers.update((list) => {
        const knownIds = new Set(list.map((w) => w.worker_id));
        for (const wid of byId.keys()) {
          if (!knownIds.has(wid)) {
            missingWorker = true;
          }
        }
        return list.map((w) => {
          const ev = byId.get(w.worker_id);
          if (!ev) return w;
          return {
            ...w,
            active_jobs: ev.active_jobs ?? w.active_jobs,
            status: ev.status ?? w.status,
            last_heartbeat_at: ev.timestamp,
          };
        });
      });
      if (missingWorker) {
        this.loadWorkers(true);
      }
    });
  }

  loadWorkers(silent = false): void {
    if (!silent) {
      this.loading.set(true);
    }
    this.error.set(null);

    this.api.getWorkers().subscribe({
      next: (res) => {
        this.loading.set(false);
        this.workers.set(res.results);
      },
      error: (err: { error?: { detail?: string } }) => {
        this.loading.set(false);
        this.error.set(err.error?.detail || 'Failed to load worker registry.');
      },
    });
  }

  isStale(worker: WorkerInfo): boolean {
    if (worker.status === 'offline') {
      return true;
    }
    const lastMs = new Date(worker.last_heartbeat_at).getTime();
    return Number.isNaN(lastMs) || Date.now() - lastMs > STALE_THRESHOLD_MS;
  }
}
