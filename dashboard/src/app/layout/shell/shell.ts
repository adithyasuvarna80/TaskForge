import { BreakpointObserver, Breakpoints } from '@angular/cdk/layout';
import { ChangeDetectionStrategy, Component, inject, signal } from '@angular/core';
import { toSignal } from '@angular/core/rxjs-interop';
import { MatButtonModule } from '@angular/material/button';
import { MatIconModule } from '@angular/material/icon';
import { MatListModule } from '@angular/material/list';
import { MatMenuModule } from '@angular/material/menu';
import { MatSidenavModule } from '@angular/material/sidenav';
import { MatSnackBar } from '@angular/material/snack-bar';
import { MatToolbarModule } from '@angular/material/toolbar';
import { MatTooltipModule } from '@angular/material/tooltip';
import { Router, RouterLink, RouterLinkActive, RouterOutlet } from '@angular/router';
import { map } from 'rxjs';
import { ApiService } from '../../core/api.service';
import { AuthService } from '../../core/auth.service';
import { ColdStartService } from '../../core/cold-start.service';
import { EventsService } from '../../core/events.service';
import { ThemeService } from '../../core/theme.service';
import { StatusBadge } from '../../shared/status-badge/status-badge';

interface NavItem {
  label: string;
  route: string;
  icon: string;
}

@Component({
  selector: 'app-shell',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    MatButtonModule,
    MatIconModule,
    MatListModule,
    MatMenuModule,
    MatSidenavModule,
    MatToolbarModule,
    MatTooltipModule,
    RouterLink,
    RouterLinkActive,
    RouterOutlet,
    StatusBadge,
  ],
  templateUrl: './shell.html',
  styleUrl: './shell.scss',
})
export class Shell {
  private readonly breakpointObserver = inject(BreakpointObserver);
  private readonly api = inject(ApiService);
  private readonly snackBar = inject(MatSnackBar);
  private readonly router = inject(Router);

  protected readonly auth = inject(AuthService);
  protected readonly theme = inject(ThemeService);
  protected readonly events = inject(EventsService);
  protected readonly coldStart = inject(ColdStartService);

  protected readonly burstRunning = signal(false);

  protected readonly isHandset = toSignal(
    this.breakpointObserver.observe([Breakpoints.Handset]).pipe(map((res) => res.matches)),
    { initialValue: false },
  );

  protected readonly navItems: NavItem[] = [
    { label: 'Overview', route: '/overview', icon: 'dashboard' },
    { label: 'Queues', route: '/queues', icon: 'layers' },
    { label: 'Jobs', route: '/jobs', icon: 'list_alt' },
    { label: 'Dead Letters', route: '/dlq', icon: 'report_problem' },
    { label: 'Workers', route: '/workers', icon: 'dns' },
    { label: 'Schedules', route: '/schedules', icon: 'schedule' },
    { label: 'API Keys', route: '/api-keys', icon: 'vpn_key' },
    { label: 'System Health', route: '/health', icon: 'monitor_heart' },
  ];

  triggerDemoBurst(): void {
    if (this.burstRunning()) {
      return;
    }
    this.burstRunning.set(true);
    this.api.runDemoBurst().subscribe({
      next: (res) => {
        this.burstRunning.set(false);
        this.snackBar.open(
          `Enqueued ${res.enqueued_count} mixed demo jobs (${res.breakdown.failing_tasks} failing, ${res.breakdown.delayed_tasks} delayed).`,
          'View Jobs',
          { duration: 5000 },
        );
        if (!this.router.url.startsWith('/overview') && !this.router.url.startsWith('/jobs')) {
          void this.router.navigate(['/overview']);
        }
      },
      error: (err: { error?: { detail?: string } }) => {
        this.burstRunning.set(false);
        this.snackBar.open(
          err.error?.detail || 'Failed to enqueue demo burst. Ensure TASKFORGE_ENABLE_DEMO=true.',
          'Dismiss',
          { duration: 5000 },
        );
      },
    });
  }

  reconnectEvents(): void {
    this.events.connect();
  }
}
