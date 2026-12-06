import { DatePipe, DecimalPipe, JsonPipe } from '@angular/common';
import {
  ChangeDetectionStrategy,
  Component,
  DestroyRef,
  OnInit,
  computed,
  inject,
  input,
  signal,
} from '@angular/core';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { MatButtonModule } from '@angular/material/button';
import { MatDialog } from '@angular/material/dialog';
import { MatIconModule } from '@angular/material/icon';
import { MatSnackBar } from '@angular/material/snack-bar';
import { MatTooltipModule } from '@angular/material/tooltip';
import { RouterLink } from '@angular/router';
import { ApiService } from '../../core/api.service';
import { AuthService } from '../../core/auth.service';
import { EventsService } from '../../core/events.service';
import { JobDetail } from '../../core/models';
import { ConfirmDialog } from '../../shared/confirm-dialog/confirm-dialog';
import { redactSensitiveFields } from '../../shared/redaction';
import { StatePanel } from '../../shared/state-panel/state-panel';
import { StatusBadge } from '../../shared/status-badge/status-badge';

@Component({
  selector: 'app-job-detail',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    DatePipe,
    DecimalPipe,
    JsonPipe,
    MatButtonModule,
    MatIconModule,
    MatTooltipModule,
    RouterLink,
    StatePanel,
    StatusBadge,
  ],
  templateUrl: './job-detail.html',
  styleUrl: './job-detail.scss',
})
export class JobDetailPage implements OnInit {
  private readonly api = inject(ApiService);
  private readonly events = inject(EventsService);
  private readonly dialog = inject(MatDialog);
  private readonly snackBar = inject(MatSnackBar);
  private readonly destroyRef = inject(DestroyRef);

  protected readonly auth = inject(AuthService);

  /** Route parameter bound automatically via withComponentInputBinding(). */
  readonly id = input.required<string>();

  protected readonly job = signal<JobDetail | null>(null);
  protected readonly loading = signal(true);
  protected readonly error = signal<string | null>(null);
  protected readonly acting = signal(false);

  protected readonly redactedPayload = computed(() => {
    const j = this.job();
    return j ? redactSensitiveFields(j.payload) : null;
  });

  protected readonly redactedResult = computed(() => {
    const j = this.job();
    return j && j.result !== null ? redactSensitiveFields(j.result) : null;
  });

  protected readonly canCancel = computed(() => {
    const j = this.job();
    return Boolean(j && (j.state === 'queued' || (j.state === 'running' && !j.cancel_requested)));
  });

  protected readonly canRetry = computed(() => this.job()?.state === 'dead');

  ngOnInit(): void {
    this.loadJob();

    this.events.events$.pipe(takeUntilDestroyed(this.destroyRef)).subscribe((batch) => {
      const targetId = this.id();
      if (batch.some((ev) => ev.job_id === targetId)) {
        this.loadJob(true);
      }
    });
  }

  loadJob(silent = false): void {
    if (!silent) {
      this.loading.set(true);
    }
    this.error.set(null);

    this.api.getJob(this.id()).subscribe({
      next: (detail) => {
        this.loading.set(false);
        this.job.set(detail);
      },
      error: (err: { error?: { detail?: string } }) => {
        this.loading.set(false);
        this.error.set(err.error?.detail || 'Failed to load job details.');
      },
    });
  }

  confirmCancel(): void {
    const j = this.job();
    if (!j || !this.canCancel()) return;

    this.dialog
      .open(ConfirmDialog, {
        data: {
          title: 'Cancel job?',
          message:
            j.state === 'running'
              ? `Request cooperative cancellation for running job ${j.id}?`
              : `Cancel queued job ${j.id} immediately?`,
          confirmLabel: 'Cancel Job',
          warn: true,
        },
      })
      .afterClosed()
      .subscribe((confirmed) => {
        if (!confirmed) return;
        this.acting.set(true);
        this.api.cancelJob(j.id).subscribe({
          next: (updated) => {
            this.acting.set(false);
            this.job.set(updated);
            this.snackBar.open('Cancellation submitted.', 'OK', { duration: 3500 });
          },
          error: (err: { error?: { detail?: string } }) => {
            this.acting.set(false);
            this.snackBar.open(err.error?.detail || 'Failed to cancel job.', 'Dismiss', {
              duration: 4500,
            });
          },
        });
      });
  }

  confirmRetry(): void {
    const j = this.job();
    if (!j || !this.canRetry()) return;

    this.dialog
      .open(ConfirmDialog, {
        data: {
          title: 'Retry dead job?',
          message: `Re-enqueue dead job ${j.id} back to "${j.queue}" while preserving historical attempt records?`,
          confirmLabel: 'Retry Job',
        },
      })
      .afterClosed()
      .subscribe((confirmed) => {
        if (!confirmed) return;
        this.acting.set(true);
        this.api.retryJob(j.id).subscribe({
          next: (updated) => {
            this.acting.set(false);
            this.job.set(updated);
            this.snackBar.open('Dead job re-enqueued.', 'OK', { duration: 3500 });
          },
          error: (err: { error?: { detail?: string } }) => {
            this.acting.set(false);
            this.snackBar.open(err.error?.detail || 'Failed to retry job.', 'Dismiss', {
              duration: 4500,
            });
          },
        });
      });
  }
}
