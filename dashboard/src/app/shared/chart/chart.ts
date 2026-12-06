import {
  AfterViewInit,
  ChangeDetectionStrategy,
  Component,
  DestroyRef,
  ElementRef,
  effect,
  inject,
  input,
  viewChild,
} from '@angular/core';
import { BarChart, LineChart, PieChart } from 'echarts/charts';
import { GridComponent, LegendComponent, TooltipComponent } from 'echarts/components';
import * as echarts from 'echarts/core';
import { CanvasRenderer } from 'echarts/renderers';
import { ThemeService } from '../../core/theme.service';

echarts.use([
  LineChart,
  BarChart,
  PieChart,
  GridComponent,
  TooltipComponent,
  LegendComponent,
  CanvasRenderer,
]);

export type ChartOption = echarts.EChartsCoreOption;

@Component({
  selector: 'app-chart',
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: ` <div #host class="chart-host" [style.height.px]="height()"></div> `,
  styles: `
    .chart-host {
      width: 100%;
      min-height: 200px;
    }
  `,
})
export class AppChart implements AfterViewInit {
  private readonly theme = inject(ThemeService);
  private readonly destroyRef = inject(DestroyRef);
  private readonly hostRef = viewChild.required<ElementRef<HTMLDivElement>>('host');

  readonly option = input.required<ChartOption>();
  readonly height = input<number>(240);

  private instance: echarts.ECharts | null = null;
  private resizeObserver: ResizeObserver | null = null;

  constructor() {
    effect(() => {
      const opt = this.option();
      const mode = this.theme.mode();
      if (!this.instance) {
        return;
      }
      const textColor = mode === 'dark' ? '#cbd5e1' : '#334155';
      const splitLineColor = mode === 'dark' ? '#1e293b' : '#e2e8f0';
      this.instance.setOption(
        {
          backgroundColor: 'transparent',
          textStyle: { color: textColor },
          ...opt,
          ...(opt['xAxis'] && !Array.isArray(opt['xAxis'])
            ? {
                xAxis: {
                  axisLabel: { color: textColor },
                  axisLine: { lineStyle: { color: splitLineColor } },
                  ...(opt['xAxis'] as Record<string, unknown>),
                },
              }
            : {}),
          ...(opt['yAxis'] && !Array.isArray(opt['yAxis'])
            ? {
                yAxis: {
                  axisLabel: { color: textColor },
                  splitLine: { lineStyle: { color: splitLineColor } },
                  ...(opt['yAxis'] as Record<string, unknown>),
                },
              }
            : {}),
        },
        true,
      );
    });

    this.destroyRef.onDestroy(() => {
      this.resizeObserver?.disconnect();
      this.instance?.dispose();
      this.instance = null;
    });
  }

  ngAfterViewInit(): void {
    const el = this.hostRef().nativeElement;
    if (typeof window === 'undefined' || typeof navigator === 'undefined') {
      return;
    }
    if (navigator.userAgent.toLowerCase().includes('jsdom')) {
      return;
    }
    try {
      const probe = document.createElement('canvas');
      if (!probe.getContext('2d')) {
        return;
      }
      this.instance = echarts.init(el);
      const current = this.option();
      if (current) {
        this.instance.setOption({ backgroundColor: 'transparent', ...current }, true);
      }
      if (typeof ResizeObserver !== 'undefined') {
        this.resizeObserver = new ResizeObserver(() => {
          this.instance?.resize();
        });
        this.resizeObserver.observe(el);
      }
    } catch {
      // Non-canvas test environments (e.g. jsdom) omit WebGL/2D contexts safely.
      this.instance = null;
    }
  }
}
