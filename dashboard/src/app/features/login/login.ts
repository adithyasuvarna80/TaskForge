import { ChangeDetectionStrategy, Component, inject, signal } from '@angular/core';
import { FormBuilder, ReactiveFormsModule, Validators } from '@angular/forms';
import { MatButtonModule } from '@angular/material/button';
import { MatCardModule } from '@angular/material/card';
import { MatDividerModule } from '@angular/material/divider';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatIconModule } from '@angular/material/icon';
import { MatInputModule } from '@angular/material/input';
import { MatProgressSpinnerModule } from '@angular/material/progress-spinner';
import { ActivatedRoute, Router } from '@angular/router';
import { AuthService } from '../../core/auth.service';
import { ThemeService } from '../../core/theme.service';

@Component({
  selector: 'app-login',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    MatButtonModule,
    MatCardModule,
    MatDividerModule,
    MatFormFieldModule,
    MatIconModule,
    MatInputModule,
    MatProgressSpinnerModule,
    ReactiveFormsModule,
  ],
  templateUrl: './login.html',
  styleUrl: './login.scss',
})
export class Login {
  private readonly fb = inject(FormBuilder);
  private readonly auth = inject(AuthService);
  private readonly router = inject(Router);
  private readonly route = inject(ActivatedRoute);
  protected readonly theme = inject(ThemeService);

  protected readonly form = this.fb.nonNullable.group({
    username: ['', [Validators.required]],
    password: ['', [Validators.required]],
  });

  protected readonly submitting = signal(false);
  protected readonly demoLoading = signal(false);
  protected readonly error = signal<string | null>(null);
  protected readonly hidePassword = signal(true);

  submit(): void {
    if (this.form.invalid || this.submitting()) {
      this.form.markAllAsTouched();
      return;
    }
    this.error.set(null);
    this.submitting.set(true);
    const { username, password } = this.form.getRawValue();
    this.auth.login(username.trim(), password).subscribe({
      next: () => {
        this.submitting.set(false);
        this.navigateAfterLogin();
      },
      error: (err: { status?: number; error?: { detail?: string } }) => {
        this.submitting.set(false);
        this.error.set(
          err.error?.detail ||
            (err.status === 401
              ? 'Invalid username or password.'
              : 'Unable to sign in right now. Check API connectivity.'),
        );
      },
    });
  }

  signInDemo(): void {
    if (this.demoLoading() || this.submitting()) {
      return;
    }
    this.error.set(null);
    this.demoLoading.set(true);
    this.auth.demoLogin().subscribe({
      next: () => {
        this.demoLoading.set(false);
        this.navigateAfterLogin();
      },
      error: (err: { error?: { detail?: string } }) => {
        this.demoLoading.set(false);
        this.error.set(err.error?.detail || 'Demo login is currently unavailable.');
      },
    });
  }

  private navigateAfterLogin(): void {
    const nextUrl = this.route.snapshot.queryParamMap.get('next');
    if (nextUrl && nextUrl.startsWith('/')) {
      void this.router.navigateByUrl(nextUrl);
      return;
    }
    void this.router.navigate(['/overview']);
  }
}
