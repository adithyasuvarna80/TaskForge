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
import { FormsModule } from '@angular/forms';
import { MatButtonModule } from '@angular/material/button';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatIconModule } from '@angular/material/icon';
import { MatInputModule } from '@angular/material/input';
import { MatSelectModule } from '@angular/material/select';
import { ActivatedRoute, Router, RouterLink } from '@angular/router';
import { ApiService } from '../../core/api.service';
import { EventsService } from '../../core/events.service';
import { JobState, JobSummary, RealtimeEvent } from '../../core/models';
import { StatePanel } from '../../shared/state-panel/state-panel';
import { StatusBadge } from '../../shared/status-badge/status-badge';

@Component({
  selector: 'app-jobs',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    DatePipe,
    FormsModule,
    MatButtonModule,
    MatFormFieldModule,
    MatIconModule,
    MatInputModule,
    MatSelectModule,
    RouterLink,
    StatePanel,
    StatusBadge,
  ],
  templateUrl: './jobs.html',
  styleUrl: './jobs.scss',
})
export class Jobs implements OnInit {
  private readonly api = inject(ApiService);
  private readonly events = inject(EventsService);
  private readonly route = inject(ActivatedRoute);
  private readonly router = inject(Router);
  private readonly destroyRef = inject(DestroyRef);

  protected readonly jobs = signal<JobSummary[]>([]);
  protected readonly loading = signal(true);
  protected readonly error = signal<string | null>(null);
  protected readonly nextCursor = signal<string | null>(null);
  protected readonly hasMore = signal(false);
  protected readonly cursorHistory = signal<(string | null)[]>([]);
  protected readonly currentCursor = signal<string | null>(null);

  protected queueFilter = '';
  protected stateFilter = '';
  protected taskFilter = '';
  protected searchFilter = '';

  protected readonly states: JobState[] = ['queued', 'running', 'succeeded', 'dead', 'cancelled'];

  ngOnInit(): void {
    const qp = this.route.snapshot.queryParamMap;
    this.queueFilter = qp.get('queue') ?? '';
    this.stateFilter = qp.get('state') ?? '';
    this.taskFilter = qp.get('task') ?? '';
    this.searchFilter = qp.get('search') ?? '';

    this.loadJobs(null, false);

    this.events.events$.pipe(takeUntilDestroyed(this.destroyRef)).subscribe((batch) => {
      this.applyBufferedRowUpdates(batch);
    });
  }

  applyFilters(): void {
    this.cursorHistory.set([]);
    this.loadJobs(null, true);
  }

  resetFilters(): void {
    this.queueFilter = '';
    this.stateFilter = '';
    this.taskFilter = '';
    this.searchFilter = '';
    this.applyFilters();
  }

  loadJobs(cursor: string | null = this.currentCursor(), pushHistory = false): void {
    this.loading.set(true);
    this.error.set(null);

    if (pushHistory && cursor === null) {
      this.cursorHistory.set([]);
    }
    this.currentCursor.set(cursor);

    this.api
      .getJobs({
        queue: this.queueFilter.trim() || undefined,
        state: this.stateFilter || undefined,
        task: this.taskFilter.trim() || undefined,
        search: this.searchFilter.trim() || undefined,
        cursor,
        limit: 50,
      })
      .subscribe({
        next: (res) => {
          this.loading.set(false);
          this.jobs.set(res.results);
          this.nextCursor.set(res.next_cursor);
          this.hasMore.set(res.has_more);
        },
        error: (err: { error?: { detail?: string } }) => {
          this.loading.set(false);
          this.error.set(err.error?.detail || 'Failed to load jobs.');
        },
      });
  }

  nextPage(): void {
    const next = this.nextCursor();
    if (!next) return;
    this.cursorHistory.update((h) => [...h, this.currentCursor()]);
    this.loadJobs(next, false);
  }

  prevPage(): void {
    const history = this.cursorHistory();
    if (history.length === 0) return;
    const prev = history[history.length - 1] ?? null;
    this.cursorHistory.set(history.slice(0, -1));
    this.loadJobs(prev, false);
  }

  openJob(jobId: string): void {
    void this.router.navigate(['/jobs', jobId]);
  }

  private applyBufferedRowUpdates(batch: RealtimeEvent[]): void {
    const updatesById = new Map<string, RealtimeEvent>();
    for (const ev of batch) {
      if (ev.job_id) {
        updatesById.set(ev.job_id, ev);
      }
    }
    if (updatesById.size === 0) {
      return;
    }

    this.jobs.update((rows) => {
      let changed = false;
      const updated = rows.map((row) => {
        const ev = updatesById.get(row.id);
        if (!ev) {
          return row;
        }
        changed = true;
        return {
          ...row,
          state: ev.state ?? row.state,
          attempts: ev.attempt ?? ev.attempts ?? row.attempts,
          worker_id: ev.worker_id !== undefined ? (ev.worker_id ?? null) : row.worker_id,
          last_error: ev.error !== undefined ? (ev.error ?? null) : row.last_error,
        };
      });

      // Only prepend new jobs onto page 1 when filters permit and not paginated back.
      if (!this.currentCursor() && !this.searchFilter.trim()) {
        const existingIds = new Set(updated.map((r) => r.id));
        const createdRows: JobSummary[] = [];
        for (const ev of batch) {
          if (
            (ev.type === 'job.created' || ev.type === 'job_created') &&
            ev.job_id &&
            !existingIds.has(ev.job_id) &&
            (!this.queueFilter || ev.queue === this.queueFilter) &&
            (!this.stateFilter || (ev.state ?? 'queued') === this.stateFilter) &&
            (!this.taskFilter || ev.task === this.taskFilter)
          ) {
            existingIds.add(ev.job_id);
            changed = true;
            createdRows.unshift({
              id: ev.job_id,
              queue: ev.queue ?? 'default',
              task: ev.task ?? 'unknown',
              state: ev.state ?? 'queued',
              priority: 0,
              attempts: ev.attempt ?? ev.attempts ?? 0,
              max_attempts: 3,
              timeout_s: 300,
              run_at: ev.timestamp,
              worker_id: ev.worker_id ?? null,
              lease_expires_at: null,
              cancel_requested: false,
              last_error: null,
              replay_count: 0,
              created_at: ev.timestamp,
              started_at: null,
              finished_at: null,
            });
          }
        }
        if (createdRows.length > 0) {
          return [...createdRows, ...updated].slice(0, 50);
        }
      }

      return changed ? updated : rows;
    });
  }
}
