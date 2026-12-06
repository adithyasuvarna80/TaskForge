import { DatePipe } from '@angular/common';
import {
  ChangeDetectionStrategy,
  Component,
  DestroyRef,
  OnInit,
  computed,
  inject,
  signal,
} from '@angular/core';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { FormsModule } from '@angular/forms';
import { MatButtonModule } from '@angular/material/button';
import { MatCheckboxModule } from '@angular/material/checkbox';
import { MatDialog } from '@angular/material/dialog';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatIconModule } from '@angular/material/icon';
import { MatInputModule } from '@angular/material/input';
import { MatProgressBarModule } from '@angular/material/progress-bar';
import { MatSnackBar } from '@angular/material/snack-bar';
import { MatTooltipModule } from '@angular/material/tooltip';
import { RouterLink } from '@angular/router';
import { ApiService } from '../../core/api.service';
import { AuthService } from '../../core/auth.service';
import { EventsService } from '../../core/events.service';
import { DLQErrorGroup, DLQReplayResponse, JobDetail } from '../../core/models';
import { ConfirmDialog } from '../../shared/confirm-dialog/confirm-dialog';
import { StatePanel } from '../../shared/state-panel/state-panel';
import { StatusBadge } from '../../shared/status-badge/status-badge';

@Component({
  selector: 'app-dlq',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    DatePipe,
    FormsModule,
    MatButtonModule,
    MatCheckboxModule,
    MatFormFieldModule,
    MatIconModule,
    MatInputModule,
    MatProgressBarModule,
    MatTooltipModule,
    RouterLink,
    StatePanel,
    StatusBadge,
  ],
  templateUrl: './dlq.html',
  styleUrl: './dlq.scss',
})
export class Dlq implements OnInit {
  private readonly api = inject(ApiService);
  private readonly events = inject(EventsService);
  private readonly dialog = inject(MatDialog);
  private readonly snackBar = inject(MatSnackBar);
  private readonly destroyRef = inject(DestroyRef);

  protected readonly auth = inject(AuthService);

  protected readonly jobs = signal<JobDetail[]>([]);
  protected readonly groups = signal<DLQErrorGroup[]>([]);
  protected readonly loading = signal(true);
  protected readonly error = signal<string | null>(null);
  protected readonly nextCursor = signal<string | null>(null);
  protected readonly hasMore = signal(false);

  protected readonly selectedIds = signal<Set<string>>(new Set());
  protected readonly selectAllMatching = signal(false);
  protected readonly expandedJobId = signal<string | null>(null);
  protected readonly replaying = signal(false);
  protected readonly replayResult = signal<DLQReplayResponse | null>(null);

  protected queueFilter = '';
  protected taskFilter = '';
  protected errorFilter = '';

  private refreshTimer: ReturnType<typeof setTimeout> | null = null;

  protected readonly allPageSelected = computed(() => {
    const rows = this.jobs();
    const selected = this.selectedIds();
    return rows.length > 0 && rows.every((row) => selected.has(row.id));
  });

  protected readonly someSelected = computed(() => this.selectedIds().size > 0);

  ngOnInit(): void {
    this.loadDlq();

    this.events.events$.pipe(takeUntilDestroyed(this.destroyRef)).subscribe((batch) => {
      if (
        batch.some(
          (ev) =>
            ev.type === 'job.failed' ||
            ev.type === 'job_failed' ||
            ev.type === 'job.updated' ||
            ev.type === 'job_updated',
        )
      ) {
        if (!this.refreshTimer) {
          this.refreshTimer = setTimeout(() => {
            this.refreshTimer = null;
            this.loadDlq(null, true);
          }, 1200);
        }
      }
    });

    this.destroyRef.onDestroy(() => {
      if (this.refreshTimer) {
        clearTimeout(this.refreshTimer);
      }
    });
  }

  loadDlq(cursor: string | null = null, silent = false): void {
    if (!silent) {
      this.loading.set(true);
    }
    this.error.set(null);

    this.api
      .getDlq({
        queue: this.queueFilter.trim() || undefined,
        task: this.taskFilter.trim() || undefined,
        error: this.errorFilter.trim() || undefined,
        cursor,
        limit: 50,
      })
      .subscribe({
        next: (res) => {
          this.loading.set(false);
          this.jobs.set(res.results);
          this.groups.set(res.groups);
          this.nextCursor.set(res.next_cursor);
          this.hasMore.set(res.has_more);
          if (!cursor) {
            this.selectedIds.set(new Set());
            this.selectAllMatching.set(false);
          }
        },
        error: (err: { error?: { detail?: string } }) => {
          this.loading.set(false);
          this.error.set(err.error?.detail || 'Failed to load Dead Letters.');
        },
      });
  }

  applyGroupFilter(group: DLQErrorGroup): void {
    this.taskFilter = group.task;
    this.errorFilter = group.error_signature;
    this.loadDlq();
  }

  resetFilters(): void {
    this.queueFilter = '';
    this.taskFilter = '';
    this.errorFilter = '';
    this.loadDlq();
  }

  toggleRowSelection(jobId: string, checked: boolean): void {
    this.selectAllMatching.set(false);
    this.selectedIds.update((prev) => {
      const next = new Set(prev);
      if (checked) {
        next.add(jobId);
      } else {
        next.delete(jobId);
      }
      return next;
    });
  }

  toggleSelectPage(checked: boolean): void {
    this.selectAllMatching.set(false);
    if (!checked) {
      this.selectedIds.set(new Set());
      return;
    }
    this.selectedIds.set(new Set(this.jobs().map((j) => j.id)));
  }

  enableSelectAllMatching(): void {
    this.selectedIds.set(new Set(this.jobs().map((j) => j.id)));
    this.selectAllMatching.set(true);
  }

  toggleExpandAttempts(jobId: string): void {
    this.expandedJobId.update((prev) => (prev === jobId ? null : jobId));
  }

  confirmReplay(): void {
    if (this.auth.isDemo() || this.replaying()) {
      return;
    }
    const useFilters = this.selectAllMatching();
    const ids = Array.from(this.selectedIds());
    if (!useFilters && ids.length === 0) {
      return;
    }

    const filterPayload = {
      queue: this.queueFilter.trim() || undefined,
      task: this.taskFilter.trim() || undefined,
      error: this.errorFilter.trim() || undefined,
      all: !this.queueFilter.trim() && !this.taskFilter.trim() && !this.errorFilter.trim(),
    };

    this.dialog
      .open(ConfirmDialog, {
        data: {
          title: useFilters
            ? 'Replay all matching dead jobs?'
            : `Replay ${ids.length} selected dead job(s)?`,
          message: useFilters
            ? 'All dead jobs matching the current filters will be reset to queued with preserved attempt history.'
            : 'Selected dead jobs will be re-enqueued safely while preserving historical attempts.',
          confirmLabel: 'Replay Jobs',
        },
      })
      .afterClosed()
      .subscribe((confirmed) => {
        if (!confirmed) {
          return;
        }
        this.replaying.set(true);
        this.replayResult.set(null);

        const call$ = useFilters
          ? this.api.replayDlqByFilters(filterPayload)
          : this.api.replayDlqByIds(ids);

        call$.subscribe({
          next: (result) => {
            this.replaying.set(false);
            this.replayResult.set(result);
            this.snackBar.open(`Replayed ${result.replayed_count} job(s).`, 'OK', {
              duration: 4500,
            });
            this.loadDlq();
          },
          error: (err: { error?: { detail?: string } }) => {
            this.replaying.set(false);
            this.snackBar.open(err.error?.detail || 'DLQ replay failed.', 'Dismiss', {
              duration: 4500,
            });
          },
        });
      });
  }
}
