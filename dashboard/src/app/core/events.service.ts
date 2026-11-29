import { Injectable, signal } from '@angular/core';

export type EventStreamState = 'placeholder' | 'disconnected' | 'connecting' | 'connected';

/**
 * Placeholder WebSocket event service.
 * Real-time /ws/events streaming and RxJS bufferTime(250) batching
 * will be implemented in Phase 5 & Phase 6.
 */
@Injectable({
  providedIn: 'root',
})
export class EventsService {
  readonly connectionState = signal<EventStreamState>('placeholder');
}
