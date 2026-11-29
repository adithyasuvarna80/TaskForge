import { Routes } from '@angular/router';
import { Health } from './features/health/health';

export const routes: Routes = [
  { path: '', redirectTo: 'health', pathMatch: 'full' },
  { path: 'health', component: Health, title: 'System Health — TaskForge' },
  { path: '**', redirectTo: 'health' },
];
