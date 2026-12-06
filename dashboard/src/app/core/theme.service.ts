import { DOCUMENT } from '@angular/common';
import { Injectable, effect, inject, signal } from '@angular/core';

export type ThemeMode = 'light' | 'dark';

const STORAGE_KEY = 'taskforge_theme';

@Injectable({
  providedIn: 'root',
})
export class ThemeService {
  private readonly document = inject(DOCUMENT);

  readonly mode = signal<ThemeMode>(this.loadInitialTheme());

  constructor() {
    effect(() => {
      const current = this.mode();
      const root = this.document.documentElement;
      if (current === 'dark') {
        root.classList.add('theme-dark');
      } else {
        root.classList.remove('theme-dark');
      }
      if (typeof localStorage !== 'undefined') {
        localStorage.setItem(STORAGE_KEY, current);
      }
    });
  }

  toggle(): void {
    this.mode.update((prev) => (prev === 'dark' ? 'light' : 'dark'));
  }

  setMode(next: ThemeMode): void {
    this.mode.set(next);
  }

  private loadInitialTheme(): ThemeMode {
    if (typeof localStorage !== 'undefined') {
      const saved = localStorage.getItem(STORAGE_KEY);
      if (saved === 'dark' || saved === 'light') {
        return saved;
      }
    }
    return 'dark';
  }
}
