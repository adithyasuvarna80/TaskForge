import { ChangeDetectionStrategy, Component, input, output } from '@angular/core';
import { MatButtonModule } from '@angular/material/button';
import { MatIconModule } from '@angular/material/icon';
import { MatProgressSpinnerModule } from '@angular/material/progress-spinner';

@Component({
  selector: 'app-state-panel',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [MatButtonModule, MatIconModule, MatProgressSpinnerModule],
  template: `
    @if (mode() === 'loading') {
      <div class="state-box" role="status" aria-live="polite">
        <mat-spinner diameter="32" />
        <p>{{ message() || 'Loading data…' }}</p>
      </div>
    } @else if (mode() === 'error') {
      <div class="state-box state-error" role="alert">
        <mat-icon>error_outline</mat-icon>
        <p>{{ message() || 'Failed to load data.' }}</p>
        @if (showRetry()) {
          <button mat-stroked-button type="button" (click)="retry.emit()">Retry</button>
        }
      </div>
    } @else {
      <div class="state-box">
        <mat-icon>{{ emptyIcon() }}</mat-icon>
        <p>{{ message() || 'No items found.' }}</p>
      </div>
    }
  `,
  styles: `
    .state-box {
      display: flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
      gap: 10px;
      padding: 36px 20px;
      text-align: center;
      color: var(--tf-text-muted);
      background: var(--tf-surface-elevated);
      border: 1px dashed var(--tf-border);
      border-radius: 10px;
    }
    .state-box p {
      margin: 0;
      max-width: 440px;
    }
    .state-error {
      color: var(--tf-status-dead-fg);
      border-color: var(--tf-status-dead-fg);
    }
  `,
})
export class StatePanel {
  readonly mode = input.required<'loading' | 'empty' | 'error'>();
  readonly message = input<string | null>(null);
  readonly emptyIcon = input('inbox');
  readonly showRetry = input(true);
  readonly retry = output<void>();
}
