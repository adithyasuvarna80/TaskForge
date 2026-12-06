import { Routes } from '@angular/router';
import { authGuard } from './core/auth.guard';

export const routes: Routes = [
  {
    path: 'login',
    loadComponent: () => import('./features/login/login').then((m) => m.Login),
    title: 'Sign In — TaskForge',
  },
  {
    path: '',
    loadComponent: () => import('./layout/shell/shell').then((m) => m.Shell),
    canActivate: [authGuard],
    children: [
      { path: '', redirectTo: 'overview', pathMatch: 'full' },
      {
        path: 'overview',
        loadComponent: () => import('./features/overview/overview').then((m) => m.Overview),
        title: 'Overview — TaskForge',
      },
      {
        path: 'queues',
        loadComponent: () => import('./features/queues/queues').then((m) => m.Queues),
        title: 'Queues — TaskForge',
      },
      {
        path: 'jobs',
        loadComponent: () => import('./features/jobs/jobs').then((m) => m.Jobs),
        title: 'Jobs — TaskForge',
      },
      {
        path: 'jobs/:id',
        loadComponent: () =>
          import('./features/job-detail/job-detail').then((m) => m.JobDetailPage),
        title: 'Job Detail — TaskForge',
      },
      {
        path: 'dlq',
        loadComponent: () => import('./features/dlq/dlq').then((m) => m.Dlq),
        title: 'Dead Letters — TaskForge',
      },
      {
        path: 'workers',
        loadComponent: () => import('./features/workers/workers').then((m) => m.Workers),
        title: 'Workers — TaskForge',
      },
      {
        path: 'schedules',
        loadComponent: () => import('./features/schedules/schedules').then((m) => m.Schedules),
        title: 'Schedules — TaskForge',
      },
      {
        path: 'api-keys',
        loadComponent: () => import('./features/api-keys/api-keys').then((m) => m.ApiKeys),
        title: 'API Keys — TaskForge',
      },
      {
        path: 'health',
        loadComponent: () => import('./features/health/health').then((m) => m.Health),
        title: 'System Health — TaskForge',
      },
    ],
  },
  { path: '**', redirectTo: 'overview' },
];
