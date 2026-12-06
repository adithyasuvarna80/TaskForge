import { DatePipe, DecimalPipe } from '@angular/common';
import {
  ChangeDetectionStrategy,
  Component,
  DestroyRef,
  OnInit,
  computed,
  inject,
  signal,
} from '@angular/core';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { MatButtonModule } from '@angular/material/button';
import { MatButtonToggleModule } from '@angular/material/button-toggle';
import { MatIconModule } from '@angular/material/icon';
import { RouterLink } from '@angular/router';
import { EMPTY, Subject, catchError, forkJoin, map, switchMap } from 'rxjs';
import { ApiService } from '../../core/api.service';
import { EventsService } from '../../core/events.service';
import { OverviewStats, QueueInfo, RealtimeEvent, WorkerInfo } from '../../core/models';
import { AppChart, ChartOption } from '../../shared/chart/chart';
import { StatePanel } from '../../shared/state-panel/state-panel';
import { StatusBadge } from '../../shared/status-badge/status-badge';

interface ThroughputBucket {
  label: string;
  completed: number;
  failed: number;
  enqueued: number;
}

@Component({
  selector: 'app-overview',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    AppChart,
    DatePipe,
    DecimalPipe,
    MatButtonModule,
    MatButtonToggleModule,
    MatIconModule,
    RouterLink,
    StatePanel,
    StatusBadge,
  ],
  templateUrl: './overview.html',
  styleUrl: './overview.scss',
})
export class Overview implements OnInit {
  private readonly api = inject(ApiService);
  private readonly events = inject(EventsService);
  private readonly destroyRef = inject(DestroyRef);

  protected readonly window = signal('1h');
  protected readonly loading = signal(true);
  protected readonly error = signal<string | null>(null);

  protected readonly stats = signal<OverviewStats | null>(null);
  protected readonly queues = signal<QueueInfo[]>([]);
  protected readonly workers = signal<WorkerInfo[]>([]);
  protected readonly recentEvents = signal<RealtimeEvent[]>([]);
  protected readonly throughputSeries = signal<ThroughputBucket[]>([]);

  private readonly loadRequests$ = new Subject<{ silent: boolean; requestId: number }>();
  private requestCounter = 0;
  private refreshTimer: ReturnType<typeof setTimeout> | null = null;

  protected readonly throughputChartOption = computed<ChartOption>(() => {
    const series = this.throughputSeries();
    return {
      tooltip: { trigger: 'axis' },
      legend: { data: ['Completed', 'Failed', 'Enqueued'], bottom: 0 },
      grid: { top: 18, left: 42, right: 16, bottom: 42 },
      xAxis: { type: 'category', data: series.map((b) => b.label) },
      yAxis: { type: 'value', minInterval: 1 },
      series: [
        {
          name: 'Completed',
          type: 'line',
          smooth: true,
          data: series.map((b) => b.completed),
          itemStyle: { color: '#22c55e' },
        },
        {
          name: 'Failed',
          type: 'line',
          smooth: true,
          data: series.map((b) => b.failed),
          itemStyle: { color: '#ef4444' },
        },
        {
          name: 'Enqueued',
          type: 'line',
          smooth: true,
          data: series.map((b) => b.enqueued),
          itemStyle: { color: '#3b82f6' },
        },
      ],
    };
  });

  protected readonly queueDepthChartOption = computed<ChartOption>(() => {
    const queueList = this.queues();
    return {
      tooltip: { trigger: 'axis' },
      legend: { data: ['Queued', 'Running', 'Dead'], bottom: 0 },
      grid: { top: 18, left: 42, right: 16, bottom: 42 },
      xAxis: { type: 'category', data: queueList.map((q) => q.name) },
      yAxis: { type: 'value', minInterval: 1 },
      series: [
        {
          name: 'Queued',
          type: 'bar',
          stack: 'depth',
          data: queueList.map((q) => q.counts.queued),
          itemStyle: { color: '#3b82f6' },
        },
        {
          name: 'Running',
          type: 'bar',
          stack: 'depth',
          data: queueList.map((q) => q.counts.running),
          itemStyle: { color: '#f59e0b' },
        },
        {
          name: 'Dead',
          type: 'bar',
          stack: 'depth',
          data: queueList.map((q) => q.counts.dead),
          itemStyle: { color: '#ef4444' },
        },
      ],
    };
  });

  protected readonly stateDistributionOption = computed<ChartOption>(() => {
    const s = this.stats();
    return {
      tooltip: { trigger: 'item' },
      legend: { bottom: 0 },
      series: [
        {
          name: 'Job States',
          type: 'pie',
          radius: ['46%', '72%'],
          center: ['50%', '44%'],
          avoidLabelOverlap: true,
          label: { show: false },
          data: [
            { name: 'Queued', value: s?.queued ?? 0, itemStyle: { color: '#3b82f6' } },
            { name: 'Running', value: s?.running ?? 0, itemStyle: { color: '#f59e0b' } },
            { name: 'Succeeded', value: s?.succeeded ?? 0, itemStyle: { color: '#22c55e' } },
            { name: 'Dead', value: s?.failed ?? 0, itemStyle: { color: '#ef4444' } },
            { name: 'Cancelled', value: s?.cancelled ?? 0, itemStyle: { color: '#64748b' } },
          ],
        },
      ],
    };
  });

  ngOnInit(): void {
    this.loadRequests$
      .pipe(
        switchMap((req) => {
          if (!req.silent) {
            this.loading.set(true);
          }
          this.error.set(null);
          return forkJoin({
            stats: this.api.getStatsOverview(this.window()),
            queues: this.api.getQueues(),
            workers: this.api.getWorkers(),
          }).pipe(
            map((data) => ({ requestId: req.requestId, ...data })),
            catchError((err: { error?: { detail?: string } }) => {
              if (req.requestId === this.requestCounter) {
                this.loading.set(false);
                this.error.set(err.error?.detail || 'Failed to load live overview telemetry.');
              }
              return EMPTY;
            }),
          );
        }),
        takeUntilDestroyed(this.destroyRef),
      )
      .subscribe(({ requestId, stats, queues, workers }) => {
        if (requestId !== this.requestCounter) {
          return;
        }
        this.loading.set(false);
        this.stats.set(stats);
        this.queues.set(queues.results);
        this.workers.set(workers.results);
      });

    this.loadOverview();

    this.events.events$.pipe(takeUntilDestroyed(this.destroyRef)).subscribe((batch) => {
      this.applyEventBatch(batch);
    });

    this.destroyRef.onDestroy(() => {
      if (this.refreshTimer) {
        clearTimeout(this.refreshTimer);
      }
    });
  }

  setWindow(nextWindow: string): void {
    this.window.set(nextWindow);
    this.loadOverview();
  }

  loadOverview(silent = false): void {
    if (!silent && this.refreshTimer) {
      clearTimeout(this.refreshTimer);
      this.refreshTimer = null;
    }
    const requestId = ++this.requestCounter;
    this.loadRequests$.next({ silent, requestId });
  }

  protected isStaleWorker(worker: WorkerInfo): boolean {
    if (worker.status === 'offline') {
      return true;
    }
    const ageMs = Date.now() - new Date(worker.last_heartbeat_at).getTime();
    return ageMs > 30_000;
  }

  private applyEventBatch(batch: RealtimeEvent[]): void {
    // Batch comes pre-aggregated via RxJS bufferTime(250) to keep signal updates cheap.
    let completed = 0;
    let failed = 0;
    let enqueued = 0;

    for (const ev of batch) {
      if (ev.type === 'job.completed' || ev.type === 'job_completed') completed += 1;
      else if (ev.type === 'job.failed' || ev.type === 'job_failed') failed += 1;
      else if (ev.type === 'job.created' || ev.type === 'job_created') enqueued += 1;
    }

    const label = new Date().toLocaleTimeString([], {
      hour12: false,
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
    });

    if (completed > 0 || failed > 0 || enqueued > 0) {
      this.throughputSeries.update((prev) => [
        ...prev.slice(-19),
        { label, completed, failed, enqueued },
      ]);
    }

    const feedItems = batch.filter(
      (ev) =>
        ev.type !== 'worker.heartbeat' &&
        ev.type !== 'worker_heartbeat' &&
        ev.type !== 'stats_update',
    );
    if (feedItems.length > 0) {
      this.recentEvents.update((prev) => [...feedItems.slice().reverse(), ...prev].slice(0, 20));
    }

    const hasJobOrStatsEvent = batch.some(
      (ev) => ev.type !== 'worker.heartbeat' && ev.type !== 'worker_heartbeat',
    );
    if (hasJobOrStatsEvent && !this.refreshTimer) {
      this.refreshTimer = setTimeout(() => {
        this.refreshTimer = null;
        this.loadOverview(true);
      }, 1500);
    }
  }
}
