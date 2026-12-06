import { ChangeDetectionStrategy, Component, inject, signal } from '@angular/core';
import {
  AbstractControl,
  FormBuilder,
  ReactiveFormsModule,
  ValidationErrors,
  Validators,
} from '@angular/forms';
import { MatButtonModule } from '@angular/material/button';
import { MAT_DIALOG_DATA, MatDialogModule, MatDialogRef } from '@angular/material/dialog';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatSlideToggleModule } from '@angular/material/slide-toggle';
import { ApiService } from '../../core/api.service';
import { ScheduleInfo, ScheduleMutationPayload } from '../../core/models';

export interface ScheduleDialogData {
  schedule: ScheduleInfo | null;
}

const CRON_FIELD_TOKEN =
  /^(\*|[0-9]{1,2}(-[0-9]{1,2})?)(\/[1-9][0-9]*)?(,(\*|[0-9]{1,2}(-[0-9]{1,2})?)(\/[1-9][0-9]*)?)*$/;

export function isValidFiveFieldCron(raw: string): boolean {
  const normalized = raw.trim().replace(/\s+/g, ' ');
  if (!normalized) return false;
  const parts = normalized.split(' ');
  if (parts.length !== 5) return false;
  return parts.every((field) => CRON_FIELD_TOKEN.test(field));
}

function cronValidator(control: AbstractControl<string>): ValidationErrors | null {
  return isValidFiveFieldCron(control.value || '') ? null : { invalidCron: true };
}

function jsonObjectValidator(control: AbstractControl<string>): ValidationErrors | null {
  try {
    const parsed: unknown = JSON.parse(control.value || '{}');
    if (parsed === null || Array.isArray(parsed) || typeof parsed !== 'object') {
      return { invalidJsonObject: true };
    }
    return null;
  } catch {
    return { invalidJsonObject: true };
  }
}

@Component({
  selector: 'app-schedule-dialog',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    MatButtonModule,
    MatDialogModule,
    MatFormFieldModule,
    MatInputModule,
    MatSlideToggleModule,
    ReactiveFormsModule,
  ],
  template: `
    <h2 mat-dialog-title>{{ isEdit ? 'Edit Schedule' : 'Create Schedule' }}</h2>
    <mat-dialog-content>
      <form [formGroup]="form" class="schedule-form">
        <mat-form-field appearance="outline">
          <mat-label>Schedule Name</mat-label>
          <input matInput formControlName="name" placeholder="hourly-digest" />
          @if (form.controls.name.invalid && form.controls.name.touched) {
            <mat-error>Name is required</mat-error>
          }
        </mat-form-field>

        <mat-form-field appearance="outline">
          <mat-label>Cron Expression (5 fields UTC)</mat-label>
          <input matInput formControlName="cron_expression" placeholder="*/5 * * * *" />
          @if (form.controls.cron_expression.invalid && form.controls.cron_expression.touched) {
            <mat-error>Enter a valid 5-field cron expression (e.g. */5 * * * *)</mat-error>
          }
        </mat-form-field>

        <mat-form-field appearance="outline">
          <mat-label>Task Name</mat-label>
          <input matInput formControlName="task" placeholder="demo_tasks.send_email" />
          @if (form.controls.task.invalid && form.controls.task.touched) {
            <mat-error>Task name is required</mat-error>
          }
        </mat-form-field>

        <mat-form-field appearance="outline">
          <mat-label>Queue</mat-label>
          <input matInput formControlName="queue" placeholder="default" />
        </mat-form-field>

        <mat-form-field appearance="outline">
          <mat-label>JSON Payload</mat-label>
          <textarea matInput rows="3" formControlName="payloadJson"></textarea>
          @if (form.controls.payloadJson.invalid && form.controls.payloadJson.touched) {
            <mat-error>Payload must be a valid JSON object</mat-error>
          }
        </mat-form-field>

        <mat-slide-toggle formControlName="enabled">Enabled</mat-slide-toggle>

        @if (serverError()) {
          <p class="error-text">{{ serverError() }}</p>
        }
      </form>
    </mat-dialog-content>
    <mat-dialog-actions align="end">
      <button mat-button type="button" (click)="dialogRef.close()">Cancel</button>
      <button mat-flat-button color="primary" type="button" [disabled]="saving()" (click)="save()">
        {{ saving() ? 'Saving…' : isEdit ? 'Save Changes' : 'Create Schedule' }}
      </button>
    </mat-dialog-actions>
  `,
  styles: `
    .schedule-form {
      display: flex;
      flex-direction: column;
      gap: 10px;
      min-width: min(460px, 82vw);
      padding-top: 6px;
    }
  `,
})
export class ScheduleDialog {
  private readonly fb = inject(FormBuilder);
  private readonly api = inject(ApiService);
  protected readonly dialogRef = inject(MatDialogRef<ScheduleDialog, ScheduleInfo>);
  private readonly data = inject<ScheduleDialogData>(MAT_DIALOG_DATA);

  protected readonly isEdit = Boolean(this.data.schedule);
  protected readonly saving = signal(false);
  protected readonly serverError = signal<string | null>(null);

  protected readonly form = this.fb.nonNullable.group({
    name: [this.data.schedule?.name ?? '', [Validators.required]],
    cron_expression: [
      this.data.schedule?.cron_expression ?? '*/5 * * * *',
      [Validators.required, cronValidator],
    ],
    task: [this.data.schedule?.task ?? 'demo_tasks.send_email', [Validators.required]],
    queue: [this.data.schedule?.queue ?? 'default', [Validators.required]],
    payloadJson: [
      JSON.stringify(this.data.schedule?.payload ?? { to: 'ops@example.com' }, null, 2),
      [jsonObjectValidator],
    ],
    enabled: [this.data.schedule?.enabled ?? true],
  });

  save(): void {
    if (this.form.invalid || this.saving()) {
      this.form.markAllAsTouched();
      return;
    }
    this.saving.set(true);
    this.serverError.set(null);

    const raw = this.form.getRawValue();
    const payload: ScheduleMutationPayload = {
      name: raw.name.trim(),
      cron_expression: raw.cron_expression.trim().replace(/\s+/g, ' '),
      task: raw.task.trim(),
      queue: raw.queue.trim() || 'default',
      payload: JSON.parse(raw.payloadJson) as Record<string, unknown>,
      enabled: raw.enabled,
    };

    const call$ = this.data.schedule
      ? this.api.updateSchedule(this.data.schedule.id, payload)
      : this.api.createSchedule(payload);

    call$.subscribe({
      next: (saved) => {
        this.saving.set(false);
        this.dialogRef.close(saved);
      },
      error: (err: { error?: Record<string, unknown> }) => {
        this.saving.set(false);
        const detail = err.error?.['detail'];
        const cronErr = err.error?.['cron_expression'];
        this.serverError.set(
          (typeof detail === 'string' && detail) ||
            (Array.isArray(cronErr) && String(cronErr[0])) ||
            'Failed to save schedule. Check cron syntax and uniqueness.',
        );
      },
    });
  }
}
