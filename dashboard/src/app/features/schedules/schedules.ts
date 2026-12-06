import { DatePipe } from '@angular/common';
import { ChangeDetectionStrategy, Component, OnInit, inject, signal } from '@angular/core';
import { MatButtonModule } from '@angular/material/button';
import { MatDialog } from '@angular/material/dialog';
import { MatIconModule } from '@angular/material/icon';
import { MatSlideToggleModule } from '@angular/material/slide-toggle';
import { MatSnackBar } from '@angular/material/snack-bar';
import { MatTooltipModule } from '@angular/material/tooltip';
import { ApiService } from '../../core/api.service';
import { AuthService } from '../../core/auth.service';
import { ScheduleInfo } from '../../core/models';
import { ConfirmDialog } from '../../shared/confirm-dialog/confirm-dialog';
import { StatePanel } from '../../shared/state-panel/state-panel';
import { ScheduleDialog } from './schedule-dialog';

@Component({
  selector: 'app-schedules',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    DatePipe,
    MatButtonModule,
    MatIconModule,
    MatSlideToggleModule,
    MatTooltipModule,
    StatePanel,
  ],
  templateUrl: './schedules.html',
  styleUrl: './schedules.scss',
})
export class Schedules implements OnInit {
  private readonly api = inject(ApiService);
  private readonly dialog = inject(MatDialog);
  private readonly snackBar = inject(MatSnackBar);

  protected readonly auth = inject(AuthService);
  protected readonly schedules = signal<ScheduleInfo[]>([]);
  protected readonly loading = signal(true);
  protected readonly error = signal<string | null>(null);

  ngOnInit(): void {
    this.loadSchedules();
  }

  loadSchedules(): void {
    this.loading.set(true);
    this.error.set(null);

    this.api.getSchedules().subscribe({
      next: (res) => {
        this.loading.set(false);
        this.schedules.set(res.results);
      },
      error: (err: { error?: { detail?: string } }) => {
        this.loading.set(false);
        this.error.set(err.error?.detail || 'Failed to load schedules.');
      },
    });
  }

  openCreateDialog(): void {
    this.dialog
      .open(ScheduleDialog, { data: { schedule: null } })
      .afterClosed()
      .subscribe((saved: ScheduleInfo | undefined) => {
        if (!saved) return;
        this.schedules.update((list) => [...list, saved]);
        this.snackBar.open(`Created schedule "${saved.name}".`, 'OK', { duration: 3500 });
      });
  }

  openEditDialog(schedule: ScheduleInfo): void {
    this.dialog
      .open(ScheduleDialog, { data: { schedule } })
      .afterClosed()
      .subscribe((saved: ScheduleInfo | undefined) => {
        if (!saved) return;
        this.schedules.update((list) => list.map((s) => (s.id === saved.id ? saved : s)));
        this.snackBar.open(`Updated schedule "${saved.name}".`, 'OK', { duration: 3500 });
      });
  }

  toggleEnabled(schedule: ScheduleInfo, enabled: boolean): void {
    this.api.updateSchedule(schedule.id, { enabled }).subscribe({
      next: (updated) => {
        this.schedules.update((list) => list.map((s) => (s.id === updated.id ? updated : s)));
      },
      error: (err: { error?: { detail?: string } }) => {
        this.snackBar.open(err.error?.detail || 'Failed to toggle schedule.', 'Dismiss', {
          duration: 4500,
        });
      },
    });
  }

  confirmDelete(schedule: ScheduleInfo): void {
    this.dialog
      .open(ConfirmDialog, {
        data: {
          title: `Delete schedule "${schedule.name}"?`,
          message: 'Recurring execution will stop permanently.',
          confirmLabel: 'Delete Schedule',
          warn: true,
        },
      })
      .afterClosed()
      .subscribe((confirmed) => {
        if (!confirmed) return;
        this.api.deleteSchedule(schedule.id).subscribe({
          next: () => {
            this.schedules.update((list) => list.filter((s) => s.id !== schedule.id));
            this.snackBar.open(`Deleted schedule "${schedule.name}".`, 'OK', { duration: 3500 });
          },
          error: (err: { error?: { detail?: string } }) => {
            this.snackBar.open(err.error?.detail || 'Failed to delete schedule.', 'Dismiss', {
              duration: 4500,
            });
          },
        });
      });
  }
}
