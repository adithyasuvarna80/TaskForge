import { DecimalPipe } from '@angular/common';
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
import { MatDialog } from '@angular/material/dialog';
import { MatIconModule } from '@angular/material/icon';
import { MatSnackBar } from '@angular/material/snack-bar';
import { MatTooltipModule } from '@angular/material/tooltip';
import { RouterLink } from '@angular/router';
import { ApiService } from '../../core/api.service';
import { AuthService } from '../../core/auth.service';
import { EventsService } from '../../core/events.service';
import { QueueInfo } from '../../core/models';
import { ConfirmDialog, ConfirmDialogData } from '../../shared/confirm-dialog/confirm-dialog';
import { StatePanel } from '../../shared/state-panel/state-panel';
import { StatusBadge } from '../../shared/status-badge/status-badge';

@Component({
  selector: 'app-queues',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    DecimalPipe,
    MatButtonModule,
    MatIconModule,
    MatTooltipModule,
    RouterLink,
    StatePanel,
    StatusBadge,
  ],
  templateUrl: './queues.html',
  styleUrl: './queues.scss',
})
export class Queues implements OnInit {
  private readonly api = inject(ApiService);
  private readonly dialog = inject(MatDialog);
  private readonly snackBar = inject(MatSnackBar);
  private readonly events = inject(EventsService);
  private readonly destroyRef = inject(DestroyRef);

  protected readonly auth = inject(AuthService);
  protected readonly queues = signal<QueueInfo[]>([]);
  protected readonly loading = signal(true);
  protected readonly error = signal<string | null>(null);
  protected readonly mutatingQueue = signal<string | null>(null);

  private refreshTimer: ReturnType<typeof setTimeout> | null = null;

  ngOnInit(): void {
    this.loadQueues();

    this.events.events$.pipe(takeUntilDestroyed(this.destroyRef)).subscribe(() => {
      if (!this.refreshTimer) {
        this.refreshTimer = setTimeout(() => {
          this.refreshTimer = null;
          this.loadQueues(true);
        }, 1200);
      }
    });

    this.destroyRef.onDestroy(() => {
      if (this.refreshTimer) {
        clearTimeout(this.refreshTimer);
      }
    });
  }

  loadQueues(silent = false): void {
    if (!silent) {
      this.loading.set(true);
    }
    this.error.set(null);

    this.api.getQueues().subscribe({
      next: (res) => {
        this.loading.set(false);
        this.queues.set(res.results);
      },
      error: (err: { error?: { detail?: string } }) => {
        this.loading.set(false);
        this.error.set(err.error?.detail || 'Unable to load queues.');
      },
    });
  }

  failureRate(queue: QueueInfo): number {
    const completed = queue.counts.succeeded + queue.counts.dead;
    if (completed === 0) {
      return 0;
    }
    return (queue.counts.dead / completed) * 100;
  }

  toggleQueuePause(queue: QueueInfo): void {
    const pausing = !queue.paused;
    const data: ConfirmDialogData = {
      title: pausing ? `Pause queue "${queue.name}"?` : `Resume queue "${queue.name}"?`,
      message: pausing
        ? 'Workers will stop claiming queued jobs from this queue until it is resumed.'
        : 'Workers will immediately resume claiming queued jobs from this queue.',
      confirmLabel: pausing ? 'Pause Queue' : 'Resume Queue',
      warn: pausing,
    };

    this.dialog
      .open(ConfirmDialog, { data })
      .afterClosed()
      .subscribe((confirmed) => {
        if (!confirmed) {
          return;
        }
        this.mutatingQueue.set(queue.name);
        const call$ = pausing ? this.api.pauseQueue(queue.name) : this.api.resumeQueue(queue.name);
        call$.subscribe({
          next: (updated) => {
            this.mutatingQueue.set(null);
            this.queues.update((list) =>
              list.map((item) => (item.name === updated.name ? updated : item)),
            );
            this.snackBar.open(
              `Queue "${updated.name}" is now ${updated.paused ? 'paused' : 'active'}.`,
              'OK',
              { duration: 3500 },
            );
          },
          error: (err: { error?: { detail?: string } }) => {
            this.mutatingQueue.set(null);
            this.snackBar.open(err.error?.detail || 'Queue state change failed.', 'Dismiss', {
              duration: 4500,
            });
          },
        });
      });
  }
}
