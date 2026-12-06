export interface HealthResponse {
  status: string;
}

export interface ReadinessResponse {
  status: string;
  database: string;
}

export interface AuthUser {
  id: number | null;
  username: string;
  is_demo: boolean;
}

export interface AuthTokensResponse {
  access: string;
  refresh?: string;
  user?: AuthUser;
}

export type JobState = 'queued' | 'running' | 'succeeded' | 'dead' | 'cancelled';

export interface AttemptRecord {
  id: number;
  generation: number;
  attempt_number: number;
  worker_id: string | null;
  started_at: string;
  finished_at: string | null;
  duration_ms: number | null;
  outcome: 'running' | 'succeeded' | 'failed' | 'timed_out' | 'cancelled' | 'reclaimed';
  error: string | null;
  traceback: string | null;
  retry_delay_s: number | null;
}

export interface JobSummary {
  id: string;
  queue: string;
  task: string;
  state: JobState;
  priority: number;
  attempts: number;
  max_attempts: number;
  timeout_s: number | null;
  run_at: string;
  worker_id: string | null;
  lease_expires_at: string | null;
  cancel_requested: boolean;
  last_error: string | null;
  replay_count: number;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
}

export interface JobDetail extends JobSummary {
  payload: Record<string, unknown>;
  result: Record<string, unknown> | null;
  idempotency_key: string | null;
  attempt_history: AttemptRecord[];
}

export interface JobsPageResponse {
  results: JobSummary[];
  next_cursor: string | null;
  has_more: boolean;
}

export interface DLQErrorGroup {
  task: string;
  error_signature: string;
  count: number;
  latest_failed_at: string | null;
}

export interface DLQPageResponse {
  results: JobDetail[];
  groups: DLQErrorGroup[];
  next_cursor: string | null;
  has_more: boolean;
}

export interface DLQReplayResponse {
  replayed_count: number;
  replayed_ids: string[];
}

export interface QueueCounts {
  queued: number;
  running: number;
  succeeded: number;
  dead: number;
  cancelled: number;
}

export interface QueueInfo {
  name: string;
  paused: boolean;
  default_max_attempts: number;
  default_timeout_s: number;
  default_priority: number;
  created_at: string;
  updated_at: string;
  counts: QueueCounts;
}

export interface WorkerInfo {
  worker_id: string;
  hostname: string;
  pid: number;
  queues: string[];
  concurrency: number;
  active_jobs: number;
  status: 'active' | 'draining' | 'offline';
  last_heartbeat_at: string;
  started_at: string;
}

export interface ScheduleInfo {
  id: string;
  name: string;
  cron_expression: string;
  task: string;
  queue: string;
  payload: Record<string, unknown>;
  enabled: boolean;
  last_run_at: string | null;
  next_run_at: string | null;
  next_runs: string[];
  created_at: string;
  updated_at: string;
}

export interface ScheduleMutationPayload {
  name: string;
  cron_expression: string;
  task: string;
  queue: string;
  payload: Record<string, unknown>;
  enabled: boolean;
}

export interface APIKeyInfo {
  id: string;
  name: string;
  prefix: string;
  revoked_at: string | null;
  last_used_at: string | null;
  created_at: string;
}

export interface APIKeyCreatedResponse extends APIKeyInfo {
  key: string;
}

export interface OverviewStats {
  window: string;
  queued: number;
  running: number;
  succeeded: number;
  failed: number;
  cancelled: number;
  throughput_per_min: number;
  success_rate: number;
  p50_wait_ms: number;
  p99_wait_ms: number;
  queue_depth: number;
  workers_alive: number;
}

export interface DemoBurstResponse {
  enqueued_count: number;
  breakdown: {
    succeeded_tasks: number;
    failing_tasks: number;
    delayed_tasks: number;
    slow_tasks: number;
  };
}

export interface RealtimeEvent {
  type:
    | 'job.created'
    | 'job.updated'
    | 'job.completed'
    | 'job.failed'
    | 'worker.heartbeat'
    | 'job_created'
    | 'job_updated'
    | 'job_completed'
    | 'job_failed'
    | 'worker_heartbeat'
    | 'stats_update';
  timestamp: string;
  job_id?: string;
  queue?: string;
  task?: string;
  state?: JobState;
  attempt?: number;
  attempts?: number;
  worker_id?: string;
  error?: string;
  active_jobs?: number;
  status?: 'active' | 'draining' | 'offline';
  queues?: string[];
  hostname?: string;
  queued?: number;
  running?: number;
  succeeded?: number;
  failed?: number;
  workers_alive?: number;
}
