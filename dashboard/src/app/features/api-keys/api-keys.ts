import { Clipboard } from '@angular/cdk/clipboard';
import { DatePipe } from '@angular/common';
import { ChangeDetectionStrategy, Component, OnInit, inject, signal } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { MatButtonModule } from '@angular/material/button';
import { MatDialog } from '@angular/material/dialog';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatIconModule } from '@angular/material/icon';
import { MatInputModule } from '@angular/material/input';
import { MatSnackBar } from '@angular/material/snack-bar';
import { MatTooltipModule } from '@angular/material/tooltip';
import { ApiService } from '../../core/api.service';
import { AuthService } from '../../core/auth.service';
import { APIKeyCreatedResponse, APIKeyInfo } from '../../core/models';
import { ConfirmDialog } from '../../shared/confirm-dialog/confirm-dialog';
import { StatePanel } from '../../shared/state-panel/state-panel';
import { StatusBadge } from '../../shared/status-badge/status-badge';

@Component({
  selector: 'app-api-keys',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    DatePipe,
    FormsModule,
    MatButtonModule,
    MatFormFieldModule,
    MatIconModule,
    MatInputModule,
    MatTooltipModule,
    StatePanel,
    StatusBadge,
  ],
  templateUrl: './api-keys.html',
  styleUrl: './api-keys.scss',
})
export class ApiKeys implements OnInit {
  private readonly api = inject(ApiService);
  private readonly dialog = inject(MatDialog);
  private readonly clipboard = inject(Clipboard);
  private readonly snackBar = inject(MatSnackBar);

  protected readonly auth = inject(AuthService);
  protected readonly keys = signal<APIKeyInfo[]>([]);
  protected readonly loading = signal(false);
  protected readonly error = signal<string | null>(null);
  protected readonly creating = signal(false);
  protected readonly createdSecret = signal<APIKeyCreatedResponse | null>(null);

  protected newKeyName = '';

  ngOnInit(): void {
    if (!this.auth.isDemo()) {
      this.loadKeys();
    }
  }

  loadKeys(): void {
    if (this.auth.isDemo()) {
      return;
    }
    this.loading.set(true);
    this.error.set(null);

    this.api.getApiKeys().subscribe({
      next: (res) => {
        this.loading.set(false);
        this.keys.set(res.results);
      },
      error: (err: { error?: { detail?: string } }) => {
        this.loading.set(false);
        this.error.set(err.error?.detail || 'Failed to load API keys.');
      },
    });
  }

  createKey(): void {
    const trimmed = this.newKeyName.trim();
    if (!trimmed || this.auth.isDemo() || this.creating()) {
      return;
    }
    this.creating.set(true);
    this.api.createApiKey(trimmed).subscribe({
      next: (created) => {
        this.creating.set(false);
        this.newKeyName = '';
        this.createdSecret.set(created);
        this.keys.update((list) => [created, ...list]);
      },
      error: (err: { error?: { detail?: string } }) => {
        this.creating.set(false);
        this.snackBar.open(err.error?.detail || 'Failed to create API key.', 'Dismiss', {
          duration: 4500,
        });
      },
    });
  }

  copyRawKey(rawKey: string): void {
    this.clipboard.copy(rawKey);
    this.snackBar.open('Raw API key copied to clipboard.', 'OK', { duration: 3000 });
  }

  confirmRevoke(key: APIKeyInfo): void {
    if (this.auth.isDemo() || key.revoked_at) {
      return;
    }
    this.dialog
      .open(ConfirmDialog, {
        data: {
          title: `Revoke API key "${key.name}"?`,
          message: `Requests using prefix ${key.prefix} will immediately fail with 401 Unauthorized.`,
          confirmLabel: 'Revoke Key',
          warn: true,
        },
      })
      .afterClosed()
      .subscribe((confirmed) => {
        if (!confirmed) return;
        this.api.revokeApiKey(key.id).subscribe({
          next: (updated) => {
            this.keys.update((list) => list.map((k) => (k.id === updated.id ? updated : k)));
            this.snackBar.open(`Revoked "${updated.name}".`, 'OK', { duration: 3500 });
          },
          error: (err: { error?: { detail?: string } }) => {
            this.snackBar.open(err.error?.detail || 'Failed to revoke key.', 'Dismiss', {
              duration: 4500,
            });
          },
        });
      });
  }
}
