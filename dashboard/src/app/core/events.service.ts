import { DestroyRef, Injectable, effect, inject, signal } from '@angular/core';
import { Observable, Subject, bufferTime, filter, map, share } from 'rxjs';
import { environment } from '../../environments/environment';
import { AuthService } from './auth.service';
import { RealtimeEvent } from './models';

export type EventStreamState =
  'placeholder' | 'disconnected' | 'connecting' | 'connected' | 'reconnecting';

@Injectable({
  providedIn: 'root',
})
export class EventsService {
  private readonly auth = inject(AuthService);
  private readonly destroyRef = inject(DestroyRef);

  readonly connectionState = signal<EventStreamState>('disconnected');
  readonly latestBatch = signal<RealtimeEvent[]>([]);
  readonly lastEventAt = signal<string | null>(null);

  private readonly rawEvents$ = new Subject<RealtimeEvent>();
  private socket: WebSocket | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private retryAttempt = 0;
  private manuallyClosed = false;

  readonly events$: Observable<RealtimeEvent[]> = this.rawEvents$.pipe(
    bufferTime(250),
    filter((batch) => batch.length > 0),
    map((batch) => batch),
    share(),
  );

  constructor() {
    const sub = this.events$.subscribe((batch) => {
      this.latestBatch.set(batch);
      this.lastEventAt.set(batch[batch.length - 1]?.timestamp ?? null);
    });

    effect(() => {
      const token = this.auth.accessToken();
      if (token) {
        this.connect(token);
      } else {
        this.disconnect();
      }
    });

    this.destroyRef.onDestroy(() => {
      sub.unsubscribe();
      this.disconnect();
    });
  }

  /** Push a synthetic or parsed event into the buffered pipeline (also useful for testing). */
  emitEvent(event: RealtimeEvent): void {
    this.rawEvents$.next(event);
  }

  connect(tokenOverride?: string): void {
    const token = tokenOverride ?? this.auth.accessToken();
    if (!token || typeof WebSocket === 'undefined') {
      return;
    }
    this.clearReconnectTimer();
    this.manuallyClosed = false;

    if (this.socket) {
      const staleSocket = this.socket;
      staleSocket.onopen = null;
      staleSocket.onmessage = null;
      staleSocket.onerror = null;
      staleSocket.onclose = null;
      this.socket = null;
      if (staleSocket.readyState <= WebSocket.OPEN) {
        staleSocket.close();
      }
    }

    this.connectionState.set(this.retryAttempt > 0 ? 'reconnecting' : 'connecting');
    const url = this.buildWebSocketUrl();

    try {
      const ws = new WebSocket(url, [`taskforge-jwt.${token}`]);
      this.socket = ws;

      ws.onopen = () => {
        if (this.socket !== ws) {
          return;
        }
        this.retryAttempt = 0;
        this.connectionState.set('connected');
      };

      ws.onmessage = (message) => {
        if (this.socket !== ws) {
          return;
        }
        try {
          const parsed = JSON.parse(String(message.data)) as RealtimeEvent;
          if (parsed && parsed.type) {
            this.rawEvents$.next(parsed);
          }
        } catch {
          // Ignore non-JSON keepalive frames safely.
        }
      };

      ws.onerror = () => {
        if (this.socket !== ws) {
          return;
        }
        // Error handler triggers close; backoff reconnect handled cleanly in onclose.
      };

      ws.onclose = () => {
        if (this.manuallyClosed) {
          if (this.socket === ws) {
            this.socket = null;
          }
          this.connectionState.set('disconnected');
          return;
        }
        if (this.socket !== ws) {
          return;
        }
        this.socket = null;
        if (!this.auth.accessToken()) {
          this.connectionState.set('disconnected');
          return;
        }
        this.scheduleReconnect();
      };
    } catch {
      this.connectionState.set('disconnected');
      this.scheduleReconnect();
    }
  }

  disconnect(): void {
    this.manuallyClosed = true;
    this.clearReconnectTimer();
    this.retryAttempt = 0;
    const active = this.socket;
    this.socket = null;
    if (active && active.readyState <= WebSocket.OPEN) {
      active.close();
    }
    this.connectionState.set('disconnected');
  }

  private scheduleReconnect(): void {
    this.clearReconnectTimer();
    this.connectionState.set('reconnecting');
    const baseDelay = Math.min(30000, 1000 * 2 ** this.retryAttempt);
    this.retryAttempt += 1;
    const jitter = Math.floor(Math.random() * 400);
    this.reconnectTimer = setTimeout(() => {
      if (this.auth.accessToken() && !this.manuallyClosed) {
        this.connect();
      }
    }, baseDelay + jitter);
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private buildWebSocketUrl(): string {
    if (environment.wsBaseUrl) {
      const normalized = environment.wsBaseUrl.replace(/\/$/, '');
      return `${normalized}/ws/events`;
    }
    if (typeof window !== 'undefined') {
      const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
      return `${protocol}//${window.location.host}/ws/events`;
    }
    return '/ws/events';
  }
}
