import { ChangeDetectionStrategy, Component, computed, input } from '@angular/core';

@Component({
  selector: 'app-status-badge',
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    <span class="badge" [class]="toneClass()">
      <span class="dot" aria-hidden="true"></span>
      <span>{{ displayText() }}</span>
    </span>
  `,
  styles: `
    .badge {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      padding: 2px 9px;
      border-radius: 999px;
      font-size: 0.75rem;
      font-weight: 600;
      text-transform: capitalize;
      white-space: nowrap;
    }
    .dot {
      width: 6px;
      height: 6px;
      border-radius: 50%;
      background: currentColor;
    }
    .tone-queued {
      background: var(--tf-status-queued-bg);
      color: var(--tf-status-queued-fg);
    }
    .tone-running {
      background: var(--tf-status-running-bg);
      color: var(--tf-status-running-fg);
    }
    .tone-succeeded {
      background: var(--tf-status-succeeded-bg);
      color: var(--tf-status-succeeded-fg);
    }
    .tone-dead {
      background: var(--tf-status-dead-bg);
      color: var(--tf-status-dead-fg);
    }
    .tone-cancelled {
      background: var(--tf-status-cancelled-bg);
      color: var(--tf-status-cancelled-fg);
    }
    .tone-warning {
      background: var(--tf-status-warning-bg);
      color: var(--tf-status-warning-fg);
    }
  `,
})
export class StatusBadge {
  readonly status = input.required<string>();
  readonly label = input<string | null>(null);

  protected readonly displayText = computed(() => this.label() ?? this.status().replace(/_/g, ' '));

  protected readonly toneClass = computed(() => {
    switch (this.status()) {
      case 'queued':
      case 'enabled':
      case 'connecting':
        return 'tone-queued';
      case 'running':
      case 'draining':
      case 'reconnecting':
        return 'tone-running';
      case 'succeeded':
      case 'active':
      case 'connected':
        return 'tone-succeeded';
      case 'dead':
      case 'failed':
      case 'offline':
      case 'revoked':
        return 'tone-dead';
      case 'timed_out':
      case 'reclaimed':
      case 'paused':
      case 'stale':
      case 'warning':
        return 'tone-warning';
      default:
        return 'tone-cancelled';
    }
  });
}
