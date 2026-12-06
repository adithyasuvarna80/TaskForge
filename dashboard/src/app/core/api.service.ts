import { HttpClient, HttpParams } from '@angular/common/http';
import { Injectable, inject } from '@angular/core';
import { Observable } from 'rxjs';
import { environment } from '../../environments/environment';
import {
  APIKeyCreatedResponse,
  APIKeyInfo,
  AuthTokensResponse,
  DLQPageResponse,
  DLQReplayResponse,
  DemoBurstResponse,
  HealthResponse,
  JobDetail,
  JobsPageResponse,
  OverviewStats,
  QueueInfo,
  ReadinessResponse,
  ScheduleInfo,
  ScheduleMutationPayload,
  WorkerInfo,
} from './models';

export type { HealthResponse, ReadinessResponse } from './models';

export interface JobsQueryParams {
  queue?: string;
  state?: string;
  task?: string;
  search?: string;
  cursor?: string | null;
  limit?: number;
}

export interface DlqQueryParams {
  queue?: string;
  task?: string;
  error?: string;
  cursor?: string | null;
  limit?: number;
}

@Injectable({
  providedIn: 'root',
})
export class ApiService {
  private readonly http = inject(HttpClient);
  private readonly baseUrl = environment.apiBaseUrl;

  getHealth(): Observable<HealthResponse> {
    return this.http.get<HealthResponse>(`${this.baseUrl}/healthz`);
  }

  getReadiness(): Observable<ReadinessResponse> {
    return this.http.get<ReadinessResponse>(`${this.baseUrl}/readyz`);
  }

  login(username: string, password: string): Observable<AuthTokensResponse> {
    return this.http.post<AuthTokensResponse>(`${this.baseUrl}/api/v1/auth/login`, {
      username,
      password,
    });
  }

  demoLogin(): Observable<AuthTokensResponse> {
    return this.http.post<AuthTokensResponse>(`${this.baseUrl}/api/v1/auth/demo-login`, {});
  }

  refreshToken(refresh: string): Observable<AuthTokensResponse> {
    return this.http.post<AuthTokensResponse>(`${this.baseUrl}/api/v1/auth/refresh`, {
      refresh,
    });
  }

  getStatsOverview(window = '1h'): Observable<OverviewStats> {
    const params = new HttpParams().set('window', window);
    return this.http.get<OverviewStats>(`${this.baseUrl}/api/v1/stats/overview`, { params });
  }

  getJobs(query: JobsQueryParams = {}): Observable<JobsPageResponse> {
    let params = new HttpParams();
    if (query.queue) params = params.set('queue', query.queue);
    if (query.state) params = params.set('state', query.state);
    if (query.task) params = params.set('task', query.task);
    if (query.search) params = params.set('search', query.search);
    if (query.cursor) params = params.set('cursor', query.cursor);
    if (query.limit) params = params.set('limit', String(query.limit));
    return this.http.get<JobsPageResponse>(`${this.baseUrl}/api/v1/jobs`, { params });
  }

  getJob(jobId: string): Observable<JobDetail> {
    return this.http.get<JobDetail>(`${this.baseUrl}/api/v1/jobs/${encodeURIComponent(jobId)}`);
  }

  retryJob(jobId: string): Observable<JobDetail> {
    return this.http.post<JobDetail>(
      `${this.baseUrl}/api/v1/jobs/${encodeURIComponent(jobId)}/retry`,
      {},
    );
  }

  cancelJob(jobId: string): Observable<JobDetail> {
    return this.http.post<JobDetail>(
      `${this.baseUrl}/api/v1/jobs/${encodeURIComponent(jobId)}/cancel`,
      {},
    );
  }

  getDlq(query: DlqQueryParams = {}): Observable<DLQPageResponse> {
    let params = new HttpParams();
    if (query.queue) params = params.set('queue', query.queue);
    if (query.task) params = params.set('task', query.task);
    if (query.error) params = params.set('error', query.error);
    if (query.cursor) params = params.set('cursor', query.cursor);
    if (query.limit) params = params.set('limit', String(query.limit));
    return this.http.get<DLQPageResponse>(`${this.baseUrl}/api/v1/dlq`, { params });
  }

  replayDlqByIds(jobIds: string[]): Observable<DLQReplayResponse> {
    return this.http.post<DLQReplayResponse>(`${this.baseUrl}/api/v1/dlq/replay`, {
      job_ids: jobIds,
    });
  }

  replayDlqByFilters(filters: {
    queue?: string;
    task?: string;
    error?: string;
    all?: boolean;
  }): Observable<DLQReplayResponse> {
    return this.http.post<DLQReplayResponse>(`${this.baseUrl}/api/v1/dlq/replay`, {
      filters,
    });
  }

  getQueues(): Observable<{ results: QueueInfo[] }> {
    return this.http.get<{ results: QueueInfo[] }>(`${this.baseUrl}/api/v1/queues`);
  }

  pauseQueue(queueName: string): Observable<QueueInfo> {
    return this.http.post<QueueInfo>(
      `${this.baseUrl}/api/v1/queues/${encodeURIComponent(queueName)}/pause`,
      {},
    );
  }

  resumeQueue(queueName: string): Observable<QueueInfo> {
    return this.http.post<QueueInfo>(
      `${this.baseUrl}/api/v1/queues/${encodeURIComponent(queueName)}/resume`,
      {},
    );
  }

  getWorkers(): Observable<{ results: WorkerInfo[] }> {
    return this.http.get<{ results: WorkerInfo[] }>(`${this.baseUrl}/api/v1/workers`);
  }

  getSchedules(): Observable<{ results: ScheduleInfo[] }> {
    return this.http.get<{ results: ScheduleInfo[] }>(`${this.baseUrl}/api/v1/schedules`);
  }

  createSchedule(payload: ScheduleMutationPayload): Observable<ScheduleInfo> {
    return this.http.post<ScheduleInfo>(`${this.baseUrl}/api/v1/schedules`, payload);
  }

  updateSchedule(
    scheduleId: string,
    payload: Partial<ScheduleMutationPayload>,
  ): Observable<ScheduleInfo> {
    return this.http.patch<ScheduleInfo>(
      `${this.baseUrl}/api/v1/schedules/${encodeURIComponent(scheduleId)}`,
      payload,
    );
  }

  deleteSchedule(scheduleId: string): Observable<void> {
    return this.http.delete<void>(
      `${this.baseUrl}/api/v1/schedules/${encodeURIComponent(scheduleId)}`,
    );
  }

  getApiKeys(): Observable<{ results: APIKeyInfo[] }> {
    return this.http.get<{ results: APIKeyInfo[] }>(`${this.baseUrl}/api/v1/api-keys`);
  }

  createApiKey(name: string): Observable<APIKeyCreatedResponse> {
    return this.http.post<APIKeyCreatedResponse>(`${this.baseUrl}/api/v1/api-keys`, { name });
  }

  revokeApiKey(keyId: string): Observable<APIKeyInfo> {
    return this.http.post<APIKeyInfo>(
      `${this.baseUrl}/api/v1/api-keys/${encodeURIComponent(keyId)}/revoke`,
      {},
    );
  }

  runDemoBurst(): Observable<DemoBurstResponse> {
    return this.http.post<DemoBurstResponse>(`${this.baseUrl}/api/v1/demo/burst`, {});
  }
}
