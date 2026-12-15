import { useCallback, useEffect, useMemo, useState, type FormEvent } from "react";
import {
  Activity, AlertCircle, ArrowLeft, ArrowRight, BarChart3, CheckCircle2,
  Clock3, Cpu, Database, FileUp, Gauge, HardDrive, Layers3,
  LayoutDashboard, Loader2, Play, Plus, RefreshCw, Settings2, Terminal,
} from "lucide-react";
import {
  Bar, BarChart, CartesianGrid, Cell, Line, LineChart, ResponsiveContainer,
  Tooltip, XAxis, YAxis,
} from "recharts";

type Engine = {
  id: string;
  name: string;
  description: string;
  available: boolean;
};

type Query = {
  id: string;
  name: string;
  description: string;
  parameters: {
    name: string;
    type: string;
    default: number;
    minimum: number;
    maximum: number;
  }[];
};

type Dataset = {
  id: string;
  name: string;
  granularity: string;
  file_count: number;
  total_bytes: number;
  created_at: string;
  files: string[];
};

type Job = {
  id: string;
  dataset_id: string;
  engine: string;
  query: string;
  status: string;
  options: Record<string, unknown>;
  result: { rows?: { key: string; value: unknown }[]; row_count?: number } | null;
  duration_seconds: number | null;
  exit_code: number | null;
  stdout: string | null;
  stderr: string | null;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
};

type JobLog = {
  id: number;
  job_id: string;
  timestamp: string;
  stream: "stdout" | "stderr";
  message: string;
};

type JobMetric = {
  id: number;
  job_id: string;
  timestamp: string;
  elapsed_seconds: number;
  cpu_percent: number;
  memory_bytes: number;
};

const API_BASE = (import.meta.env.VITE_API_BASE_URL || "").replace(/\/$/, "");

async function api<T>(path: string, options?: RequestInit): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, options);

  if (!response.ok) {
    let message = `Request failed (${response.status})`;

    try {
      const body = await response.json();
      message = body.detail || message;
    } catch {
      // Keep the HTTP status message.
    }

    throw new Error(message);
  }

  return response.json() as Promise<T>;
}

const engineColors: Record<string, string> = {
  mapreduce: "#d94b61",
  spark_rdd: "#a99be8",
  spark_sql: "#8b9be8",
};

const engineShort: Record<string, string> = {
  mapreduce: "MapReduce",
  spark_rdd: "Spark RDD",
  spark_sql: "Spark SQL",
};

function formatDuration(seconds: number | null) {
  if (seconds === null || !Number.isFinite(seconds)) return "—";
  if (seconds < 1) return `${(seconds * 1000).toFixed(0)} ms`;
  if (seconds < 60) return `${seconds.toFixed(2)} s`;
  return `${(seconds / 60).toFixed(1)} min`;
}

function formatBytes(bytes: number) {
  if (!bytes) return "0 B";

  const units = ["B", "KB", "MB", "GB", "TB"];
  const index = Math.min(
    Math.floor(Math.log(bytes) / Math.log(1024)),
    units.length - 1,
  );

  return `${(bytes / 1024 ** index).toFixed(index === 0 ? 0 : 1)} ${units[index]}`;
}

function formatDate(date: string | null) {
  if (!date) return "—";

  const parsed = new Date(date);
  if (Number.isNaN(parsed.getTime())) return "—";

  return parsed.toLocaleString([], {
    month: "short",
    day: "numeric",
    year: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function isActiveJob(status: string) {
  return status === "pending" || status === "running";
}

/**
 * Accept either a direct array or a conventional wrapped API response.
 * Supported examples:
 *   [...]
 *   { "logs": [...] }
 *   { "metrics": [...] }
 *   { "items": [...] }
 */
function extractArray<T>(response: unknown, key: string): T[] {
  if (Array.isArray(response)) return response as T[];

  if (response && typeof response === "object") {
    const record = response as Record<string, unknown>;

    if (Array.isArray(record[key])) return record[key] as T[];
    if (Array.isArray(record.items)) return record.items as T[];
  }

  return [];
}

function StatusBadge({ status }: { status: string }) {
  const normalized = status.toLowerCase();

  const className =
    normalized === "completed" ? "status status-success" :
    normalized === "running" ? "status status-running" :
    normalized === "pending" ? "status status-pending" :
    normalized === "failed" ? "status status-failed" :
    "status";

  return (
    <span className={className}>
      <span className="status-dot" />
      {status}
    </span>
  );
}

function App() {
  const [activePage, setActivePage] = useState("Overview");

  const [engines, setEngines] = useState<Engine[]>([]);
  const [queries, setQueries] = useState<Query[]>([]);
  const [datasets, setDatasets] = useState<Dataset[]>([]);
  const [jobs, setJobs] = useState<Job[]>([]);

  const [selectedJobId, setSelectedJobId] = useState<string | null>(null);
  const [selectedJob, setSelectedJob] = useState<Job | null>(null);
  const [jobLogs, setJobLogs] = useState<JobLog[]>([]);
  const [jobMetrics, setJobMetrics] = useState<JobMetric[]>([]);

  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState("");

  const [apiOnline, setApiOnline] = useState(false);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [submitting, setSubmitting] = useState(false);

  const [datasetId, setDatasetId] = useState("");
  const [engineId, setEngineId] = useState("spark_sql");
  const [queryId, setQueryId] = useState("event_type_counts");
  const [topK, setTopK] = useState(10);
  const [minActivity, setMinActivity] = useState(3);
  const [runner, setRunner] = useState("inline");
  const [master, setMaster] = useState("local[2]");

  const [uploadName, setUploadName] = useState("");
  const [uploadGranularity, setUploadGranularity] = useState("hourly");
  const [uploadFiles, setUploadFiles] = useState<FileList | null>(null);
  const [uploading, setUploading] = useState(false);

  const selectedQuery = queries.find((query) => query.id === queryId);
  const selectedEngine = engines.find((engine) => engine.id === engineId);

  const loadData = useCallback(async (quiet = false) => {
    if (!quiet) setRefreshing(true);

    try {
      const [health, engineData, queryData, datasetData, jobData] = await Promise.all([
        api<{ success: boolean }>("/api/v1/health"),
        api<{ engines: Engine[] }>("/api/v1/engines"),
        api<{ queries: Query[] }>("/api/v1/queries"),
        api<Dataset[]>("/api/v1/datasets"),
        api<Job[]>("/api/v1/jobs?limit=100"),
      ]);

      setApiOnline(Boolean(health.success));
      setEngines(engineData.engines);
      setQueries(queryData.queries);
      setDatasets(datasetData);
      setJobs(jobData);
      setError("");
      setDatasetId((current) => current || datasetData[0]?.id || "");
    } catch (err) {
      setApiOnline(false);
      setError(
        err instanceof Error
          ? err.message
          : "Unable to connect to the backend.",
      );
    } finally {
      setLoading(false);
      setRefreshing(false);
    }
  }, []);

  useEffect(() => {
    const initialFetch = window.setTimeout(() => void loadData(), 0);
    const interval = window.setInterval(() => void loadData(true), 5000);

    return () => {
      window.clearTimeout(initialFetch);
      window.clearInterval(interval);
    };
  }, [loadData]);

  /**
   * Retrieves one job and its associated historical logs and metrics.
   *
   * Expected backend routes:
   *   GET /api/v1/jobs/{job_id}
   *   GET /api/v1/jobs/{job_id}/logs
   *   GET /api/v1/jobs/{job_id}/metrics
   */
  const loadJobDetails = useCallback(async (
    jobId: string,
    quiet = false,
  ): Promise<Job | null> => {
    if (!quiet) setDetailLoading(true);

    setDetailError("");

    try {
      const [job, logsResponse, metricsResponse] = await Promise.all([
        api<Job>(`/api/v1/jobs/${jobId}`),
        api<unknown>(`/api/v1/jobs/${jobId}/logs`),
        api<unknown>(`/api/v1/jobs/${jobId}/metrics`),
      ]);

      setSelectedJob(job);
      setJobLogs(extractArray<JobLog>(logsResponse, "logs"));
      setJobMetrics(extractArray<JobMetric>(metricsResponse, "metrics"));

      return job;
    } catch (err) {
      setDetailError(
        err instanceof Error
          ? err.message
          : "Unable to retrieve execution details.",
      );

      return null;
    } finally {
      if (!quiet) setDetailLoading(false);
    }
  }, []);

  /**
   * Load the selected job immediately.
   * Continue refreshing while pending/running.
   * Stop refreshing after completion or failure.
   */
  useEffect(() => {
    if (activePage !== "Run Details" || !selectedJobId) return;

    let cancelled = false;
    let interval: number | undefined;

    const refreshDetails = async (quiet = false) => {
      if (cancelled) return;

      const job = await loadJobDetails(selectedJobId, quiet);

      if (cancelled) return;

      if (job && !isActiveJob(job.status) && interval !== undefined) {
        window.clearInterval(interval);
        interval = undefined;
      }
    };

    setSelectedJob(null);
    setJobLogs([]);
    setJobMetrics([]);
    setDetailError("");
    setDetailLoading(true);

    void refreshDetails(false);

    interval = window.setInterval(() => {
      void refreshDetails(true);
    }, 5000);

    return () => {
      cancelled = true;

      if (interval !== undefined) {
        window.clearInterval(interval);
      }
    };
  }, [activePage, selectedJobId, loadJobDetails]);

  const completedJobs = useMemo(
    () => jobs.filter(
      (job) => job.status === "completed" && job.duration_seconds !== null,
    ),
    [jobs],
  );

  const runningJobs = jobs.filter((job) => job.status === "running").length;
  const pendingJobs = jobs.filter((job) => job.status === "pending").length;
  const failedJobs = jobs.filter((job) => job.status === "failed").length;

  const averageDuration = completedJobs.length
    ? completedJobs.reduce(
        (sum, job) => sum + (job.duration_seconds || 0),
        0,
      ) / completedJobs.length
    : null;

  const enginePerformance = useMemo(() => {
    return ["mapreduce", "spark_rdd", "spark_sql"].map((engine) => {
      const engineJobs = completedJobs.filter(
        (job) => job.engine === engine,
      );

      return {
        engine: engineShort[engine],
        id: engine,
        average: engineJobs.length
          ? Number((
              engineJobs.reduce(
                (sum, job) => sum + (job.duration_seconds || 0),
                0,
              ) / engineJobs.length
            ).toFixed(3))
          : 0,
        runs: engineJobs.length,
      };
    });
  }, [completedJobs]);

  const metricChartData = useMemo(() => {
    return [...jobMetrics]
      .sort(
        (a, b) =>
          new Date(a.timestamp).getTime() -
          new Date(b.timestamp).getTime(),
      )
      .map((metric) => ({
        time: new Date(metric.timestamp).toLocaleTimeString([], {
          minute: "2-digit",
          second: "2-digit",
        }),
        elapsed: Number(metric.elapsed_seconds.toFixed(1)),
        cpu: Number(metric.cpu_percent.toFixed(2)),
        memory: Number(
          (metric.memory_bytes / (1024 * 1024)).toFixed(2),
        ),
      }));
  }, [jobMetrics]);

  const sortedLogs = useMemo(
    () => [...jobLogs].sort(
      (a, b) =>
        new Date(a.timestamp).getTime() -
        new Date(b.timestamp).getTime(),
    ),
    [jobLogs],
  );

  async function handleSubmitJob(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();

    if (!datasetId) {
      setError("Upload or select a dataset before submitting a benchmark.");
      return;
    }

    const options: Record<string, unknown> = {};

    if (queryId === "top_repos" || queryId === "star_fork_ratio") {
      options.top_k = topK;
    }

    if (queryId === "star_fork_ratio") {
      options.min_activity = minActivity;
    }

    if (engineId === "mapreduce") {
      options.runner = runner;
    }

    if (engineId.startsWith("spark")) {
      options.master = master;
    }

    setSubmitting(true);
    setError("");
    setNotice("");

    try {
      await api<Job>("/api/v1/jobs", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          dataset_id: datasetId,
          engine: engineId,
          query: queryId,
          options,
        }),
      });

      setNotice(
        "Benchmark queued successfully. The worker will pick it up shortly.",
      );

      setActivePage("History");
      await loadData(true);
    } catch (err) {
      setError(
        err instanceof Error
          ? err.message
          : "Unable to submit benchmark.",
      );
    } finally {
      setSubmitting(false);
    }
  }

  async function handleUpload(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();

    if (!uploadName.trim() || !uploadFiles?.length) {
      setError("Enter a dataset name and select one or more .json.gz files.");
      return;
    }

    const form = new FormData();
    form.append("name", uploadName.trim());
    form.append("granularity", uploadGranularity);

    Array.from(uploadFiles).forEach((file) => {
      form.append("files", file);
    });

    setUploading(true);
    setError("");
    setNotice("");

    try {
      const dataset = await api<Dataset>("/api/v1/datasets", {
        method: "POST",
        body: form,
      });

      setNotice(`Dataset "${dataset.name}" uploaded successfully.`);
      setUploadName("");
      setUploadFiles(null);
      setDatasetId(dataset.id);

      await loadData(true);
    } catch (err) {
      setError(
        err instanceof Error
          ? err.message
          : "Dataset upload failed.",
      );
    } finally {
      setUploading(false);
    }
  }

  function openJobDetails(jobId: string) {
    setSelectedJobId(jobId);
    setActivePage("Run Details");
  }

  const navigation = [
    { name: "Overview", icon: LayoutDashboard },
    { name: "Run benchmark", icon: Play },
    { name: "Datasets", icon: Database },
    { name: "History", icon: Clock3 },
  ];

  const selectedDataset = selectedJob
    ? datasets.find((dataset) => dataset.id === selectedJob.dataset_id)
    : undefined;

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark"><Activity size={21} /></div>
          <div>
            <div className="brand-name">LACHESIS</div>
            <div className="brand-caption">DISTRIBUTED SYSTEMS BENCHMARKS</div>
          </div>
        </div>

        <div className="workspace-label">WORKSPACE</div>

        <nav className="nav-list">
          {navigation.map(({ name, icon: Icon }) => (
            <button
              key={name}
              className={`nav-item ${activePage === name ? "active" : ""}`}
              onClick={() => setActivePage(name)}
            >
              <Icon size={17} strokeWidth={1.8} />
              <span>{name}</span>
              {name === "History" && jobs.length > 0 && (
                <span className="nav-count">{jobs.length}</span>
              )}
            </button>
          ))}
        </nav>

        <div className="sidebar-divider" />

        <div className="workspace-label">EXECUTION ENGINES</div>

        <div className="engine-list">
          {engines.map((engine) => (
            <div className="engine-side-item" key={engine.id}>
              <span
                className="engine-dot"
                style={{
                  background: engineColors[engine.id] || "#8b95a5",
                }}
              />
              <span>{engineShort[engine.id] || engine.name}</span>
              <span className={`tiny-indicator ${engine.available ? "online" : ""}`} />
            </div>
          ))}

          {!engines.length && (
            <div className="muted small">Waiting for API…</div>
          )}
        </div>

        <div className="sidebar-bottom">
          <div className="sidebar-system">
            <div className="system-topline">
              <span className={`pulse ${apiOnline ? "pulse-on" : ""}`} />
              <span>{apiOnline ? "API CONNECTED" : "API DISCONNECTED"}</span>
            </div>
            <div className="system-detail">Local benchmark environment</div>
          </div>

          <div className="sidebar-footer">
            ECE516 FINAL PROJECT <span>·</span> 2026
          </div>
        </div>
      </aside>

      <main className="main-area">
        <header className="topbar">
          <div className="breadcrumbs">
            <span>Workspace</span>
            <span className="crumb-separator">/</span>
            <strong>{activePage}</strong>
          </div>

          <div className="topbar-actions">
            <div className={`connection-pill ${apiOnline ? "connected" : "disconnected"}`}>
              <span className="pulse" />
              {apiOnline ? "System operational" : "Backend offline"}
            </div>

            <button
              className="icon-button"
              title="Refresh data"
              onClick={() => void loadData()}
            >
              <RefreshCw
                size={16}
                className={refreshing ? "spin" : ""}
              />
            </button>

            <div className="avatar">E</div>
          </div>
        </header>

        <div className="page-content">
          {error && (
            <div className="alert alert-error">
              <AlertCircle size={17} />
              <span>{error}</span>
              <button onClick={() => setError("")}>Dismiss</button>
            </div>
          )}

          {notice && (
            <div className="alert alert-success">
              <CheckCircle2 size={17} />
              <span>{notice}</span>
              <button onClick={() => setNotice("")}>Dismiss</button>
            </div>
          )}

          {/* OVERVIEW */}
          {activePage === "Overview" && (
            <>
              <section className="page-heading">
                <div>
                  <div className="eyebrow">
                    DISTRIBUTED COMPUTING · PERFORMANCE INTELLIGENCE
                  </div>
                  <h1>
                    Benchmark overview<span className="heading-period">.</span>
                  </h1>
                  <p>
                    Monitor workloads, compare execution engines, and
                    understand system performance.
                  </p>
                </div>

                <button
                  className="primary-button"
                  onClick={() => setActivePage("Run benchmark")}
                >
                  <Plus size={17} /> New benchmark <ArrowRight size={15} />
                </button>
              </section>

              <section className="metric-grid">
                <MetricCard
                  label="Total executions"
                  value={String(jobs.length)}
                  detail={`${completedJobs.length} completed`}
                  icon={Layers3}
                />
                <MetricCard
                  label="Average runtime"
                  value={formatDuration(averageDuration)}
                  detail="Across completed runs"
                  icon={Gauge}
                />
                <MetricCard
                  label="Active executions"
                  value={String(runningJobs + pendingJobs)}
                  detail={`${runningJobs} running · ${pendingJobs} queued`}
                  icon={Activity}
                />
                <MetricCard
                  label="Datasets available"
                  value={String(datasets.length)}
                  detail={`${datasets.reduce(
                    (sum, dataset) => sum + dataset.file_count,
                    0,
                  )} source files`}
                  icon={Database}
                />
              </section>

              <section className="overview-grid">
                <div className="panel performance-panel">
                  <div className="panel-heading">
                    <div>
                      <div className="panel-kicker">ENGINE ANALYTICS</div>
                      <h2>Execution performance</h2>
                    </div>
                    <span className="panel-tag">
                      Average runtime · seconds
                    </span>
                  </div>

                  {completedJobs.length ? (
                    <div className="chart-wrap">
                      <ResponsiveContainer width="100%" height="100%">
                        <BarChart
                          data={enginePerformance}
                          margin={{ top: 12, right: 12, left: 0, bottom: 0 }}
                        >
                          <CartesianGrid
                            strokeDasharray="3 5"
                            vertical={false}
                            stroke="#29313c"
                          />
                          <XAxis
                            dataKey="engine"
                            tick={{ fill: "#8993a1", fontSize: 11 }}
                            axisLine={false}
                            tickLine={false}
                          />
                          <YAxis
                            tick={{ fill: "#8993a1", fontSize: 11 }}
                            axisLine={false}
                            tickLine={false}
                            width={45}
                          />
                          <Tooltip
                            cursor={false}
                            contentStyle={{
                              background: "#191d28",
                              border: "1px solid #633044",
                              borderRadius: 9,
                              color: "#edf0f7",
                            }}
                            labelStyle={{ color: "#edf0f7" }}
                            itemStyle={{ color: "#e5a0ae" }}
                            formatter={(value) => [
                              `${value} s`,
                              "Average runtime",
                            ]}
                          />
                          <Bar
                            dataKey="average"
                            radius={[5, 5, 0, 0]}
                            maxBarSize={55}
                          >
                            {enginePerformance.map((entry) => (
                              <Cell
                                key={entry.id}
                                fill={engineColors[entry.id]}
                              />
                            ))}
                          </Bar>
                        </BarChart>
                      </ResponsiveContainer>
                    </div>
                  ) : (
                    <EmptyChart
                      icon={BarChart3}
                      title="No benchmark results yet"
                      description="Run a workload to populate engine performance analytics."
                    />
                  )}

                  <div className="chart-legend">
                    {enginePerformance.map((entry) => (
                      <div key={entry.id}>
                        <span style={{ background: engineColors[entry.id] }} />
                        {entry.engine}
                        <strong>{entry.runs} runs</strong>
                      </div>
                    ))}
                  </div>
                </div>

                <div className="panel engine-panel">
                  <div className="panel-heading">
                    <div>
                      <div className="panel-kicker">COMPUTE ENVIRONMENT</div>
                      <h2>Execution engines</h2>
                    </div>
                    <span className="live-label">
                      <span className="pulse pulse-on" /> LIVE
                    </span>
                  </div>

                  <div className="engine-cards">
                    {engines.map((engine) => (
                      <div className="engine-card" key={engine.id}>
                        <div
                          className="engine-card-icon"
                          style={{ color: engineColors[engine.id] }}
                        >
                          <Cpu size={19} />
                        </div>
                        <div className="engine-card-copy">
                          <strong>
                            {engineShort[engine.id] || engine.name}
                          </strong>
                          <span>{engine.description}</span>
                        </div>
                        <span className="available-mark">
                          <CheckCircle2 size={15} />
                        </span>
                      </div>
                    ))}

                    {!engines.length && (
                      <div className="empty-inline">
                        Engine information unavailable.
                      </div>
                    )}
                  </div>

                  <div className="engine-summary">
                    <div>
                      <span>Registered engines</span>
                      <strong>{engines.length}</strong>
                    </div>
                    <div>
                      <span>Failed executions</span>
                      <strong className={failedJobs ? "text-warning" : ""}>
                        {failedJobs}
                      </strong>
                    </div>
                  </div>
                </div>
              </section>

              <section className="panel history-panel">
                <div className="panel-heading">
                  <div>
                    <div className="panel-kicker">LATEST ACTIVITY</div>
                    <h2>Recent benchmark runs</h2>
                  </div>
                  <button
                    className="text-button"
                    onClick={() => setActivePage("History")}
                  >
                    View all <ArrowRight size={14} />
                  </button>
                </div>

                <JobTable
                  jobs={jobs.slice(0, 6)}
                  datasets={datasets}
                  onSelectJob={openJobDetails}
                />
              </section>
            </>
          )}

          {/* RUN BENCHMARK */}
          {activePage === "Run benchmark" && (
            <>
              <section className="page-heading">
                <div>
                  <div className="eyebrow">WORKLOAD ORCHESTRATION</div>
                  <h1>
                    Configure benchmark<span className="heading-period">.</span>
                  </h1>
                  <p>
                    Choose a dataset, processing engine, and query to launch
                    an execution.
                  </p>
                </div>
              </section>

              <div className="run-layout">
                <form className="panel run-form" onSubmit={handleSubmitJob}>
                  <div className="panel-heading">
                    <div>
                      <div className="panel-kicker">01 / INPUT</div>
                      <h2>Dataset selection</h2>
                    </div>
                    <Database size={19} className="heading-icon" />
                  </div>

                  <label className="field-label">Source dataset</label>
                  <select
                    className="field-control"
                    value={datasetId}
                    onChange={(event) => setDatasetId(event.target.value)}
                    required
                  >
                    <option value="">Select a dataset…</option>
                    {datasets.map((dataset) => (
                      <option key={dataset.id} value={dataset.id}>
                        {dataset.name} · {dataset.granularity} ·{" "}
                        {dataset.file_count} files
                      </option>
                    ))}
                  </select>

                  {datasets.length > 0 && datasetId && (
                    <div className="dataset-info">
                      <HardDrive size={16} />
                      <span>
                        {formatBytes(
                          datasets.find(
                            (dataset) => dataset.id === datasetId,
                          )?.total_bytes || 0,
                        )}
                      </span>
                      <span>·</span>
                      <span>
                        {
                          datasets.find(
                            (dataset) => dataset.id === datasetId,
                          )?.file_count
                        }{" "}
                        files
                      </span>
                    </div>
                  )}

                  {!datasets.length && (
                    <div className="inline-warning">
                      No datasets registered. Upload a dataset in the Datasets
                      section first.
                    </div>
                  )}

                  <div className="form-divider" />

                  <div className="panel-heading">
                    <div>
                      <div className="panel-kicker">02 / COMPUTE</div>
                      <h2>Processing engine</h2>
                    </div>
                    <Cpu size={19} className="heading-icon" />
                  </div>

                  <div className="engine-select-grid">
                    {engines.map((engine) => (
                      <button
                        type="button"
                        key={engine.id}
                        onClick={() => setEngineId(engine.id)}
                        className={`engine-choice ${
                          engineId === engine.id ? "selected" : ""
                        }`}
                      >
                        <span
                          className="engine-choice-dot"
                          style={{
                            background: engineColors[engine.id],
                          }}
                        />
                        <strong>
                          {engineShort[engine.id] || engine.name}
                        </strong>
                        <span>{engine.description}</span>
                        {engineId === engine.id && (
                          <CheckCircle2 size={16} className="choice-check" />
                        )}
                      </button>
                    ))}
                  </div>

                  {engineId === "mapreduce" && (
                    <div className="field-block">
                      <label className="field-label">MapReduce runner</label>
                      <select
                        className="field-control"
                        value={runner}
                        onChange={(event) => setRunner(event.target.value)}
                      >
                        <option value="inline">Inline runner</option>
                        <option value="local">Local runner</option>
                      </select>
                    </div>
                  )}

                  {engineId.startsWith("spark") && (
                    <div className="field-block">
                      <label className="field-label">Spark master</label>
                      <select
                        className="field-control"
                        value={master}
                        onChange={(event) => setMaster(event.target.value)}
                      >
                        <option value="local[2]">local[2] · 2 threads</option>
                        <option value="local[4]">local[4] · 4 threads</option>
                        <option value="local[*]">
                          local[*] · all available cores
                        </option>
                      </select>
                    </div>
                  )}

                  <div className="form-divider" />

                  <div className="panel-heading">
                    <div>
                      <div className="panel-kicker">03 / WORKLOAD</div>
                      <h2>Query configuration</h2>
                    </div>
                    <Settings2 size={19} className="heading-icon" />
                  </div>

                  <label className="field-label">Benchmark query</label>
                  <select
                    className="field-control"
                    value={queryId}
                    onChange={(event) => setQueryId(event.target.value)}
                  >
                    {queries.map((query) => (
                      <option key={query.id} value={query.id}>
                        {query.name}
                      </option>
                    ))}
                  </select>

                  <p className="field-description">
                    {selectedQuery?.description}
                  </p>

                  {(queryId === "top_repos" ||
                    queryId === "star_fork_ratio") && (
                    <div className="field-block">
                      <label className="field-label">Top K results</label>
                      <input
                        className="field-control"
                        type="number"
                        min="1"
                        max="100"
                        value={topK}
                        onChange={(event) =>
                          setTopK(Number(event.target.value))
                        }
                      />
                    </div>
                  )}

                  {queryId === "star_fork_ratio" && (
                    <div className="field-block">
                      <label className="field-label">Minimum activity</label>
                      <input
                        className="field-control"
                        type="number"
                        min="1"
                        max="1000000"
                        value={minActivity}
                        onChange={(event) =>
                          setMinActivity(Number(event.target.value))
                        }
                      />
                    </div>
                  )}

                  <div className="run-summary">
                    <div>
                      <span>Selected engine</span>
                      <strong>
                        {selectedEngine
                          ? engineShort[selectedEngine.id] ||
                            selectedEngine.name
                          : engineId}
                      </strong>
                    </div>
                    <div>
                      <span>Selected workload</span>
                      <strong>{selectedQuery?.name || queryId}</strong>
                    </div>
                    <div>
                      <span>Dataset</span>
                      <strong>
                        {datasets.find(
                          (dataset) => dataset.id === datasetId,
                        )?.name || "Not selected"}
                      </strong>
                    </div>
                  </div>

                  <button
                    className="primary-button submit-button"
                    type="submit"
                    disabled={
                      submitting || !datasetId || !engines.length
                    }
                  >
                    {submitting ? (
                      <Loader2 size={17} className="spin" />
                    ) : (
                      <Play size={16} />
                    )}
                    {submitting
                      ? "Submitting benchmark…"
                      : "Launch benchmark"}
                    <ArrowRight size={16} />
                  </button>
                </form>

                <div className="run-aside">
                  <div className="panel info-panel">
                    <div className="panel-kicker">EXECUTION PIPELINE</div>
                    <h2>How it works</h2>
                    <div className="pipeline">
                      <PipelineStep
                        number="01"
                        title="Configure"
                        text="Select dataset, engine, and query."
                      />
                      <PipelineStep
                        number="02"
                        title="Queue"
                        text="The API persists your job in PostgreSQL."
                      />
                      <PipelineStep
                        number="03"
                        title="Execute"
                        text="The worker launches the selected engine."
                      />
                      <PipelineStep
                        number="04"
                        title="Analyze"
                        text="Runtime and query output are saved for comparison."
                      />
                    </div>
                  </div>

                  <div className="panel info-panel">
                    <div className="panel-kicker">AVAILABLE WORKLOADS</div>
                    <h2>Query catalog</h2>
                    {queries.map((query) => (
                      <div className="query-catalog-item" key={query.id}>
                        <strong>{query.name}</strong>
                        <span>{query.description}</span>
                      </div>
                    ))}
                  </div>
                </div>
              </div>
            </>
          )}

          
          {/* DATASETS */}
          {/*activePage === "Datasets" && (
            <>
              <section className="page-heading">
                <div>
                  <div className="eyebrow">DATA MANAGEMENT</div>
                  <h1>
                    Dataset library<span className="heading-period">.</span>
                  </h1>
                  <p>
                    Manage compressed GH Archive datasets used by benchmark
                    workloads.
                  </p>
                </div>
              </section>

              <div className="dataset-layout">
                <section className="panel dataset-list-panel">
                  <div className="panel-heading">
                    <div>
                      <div className="panel-kicker">REGISTERED SOURCES</div>
                      <h2>Available datasets</h2>
                    </div>
                    <span className="panel-tag">
                      {datasets.length} datasets
                    </span>
                  </div>

                  {datasets.length ? (
                    datasets.map((dataset) => (
                      <div className="dataset-row" key={dataset.id}>
                        <div className="dataset-icon">
                          <Database size={20} />
                        </div>
                        <div className="dataset-copy">
                          <strong>{dataset.name}</strong>
                          <span>
                            {dataset.granularity} granularity ·{" "}
                            {dataset.file_count} files ·{" "}
                            {formatBytes(dataset.total_bytes)}
                          </span>
                          <small>
                            Added {formatDate(dataset.created_at)}
                          </small>
                        </div>
                        <button
                          className="outline-button"
                          onClick={() => {
                            setDatasetId(dataset.id);
                            setActivePage("Run benchmark");
                          }}
                        >
                          Use dataset <ArrowRight size={14} />
                        </button>
                      </div>
                    ))
                  ) : (
                    <EmptyChart
                      icon={Database}
                      title="No datasets registered"
                      description="Upload .json.gz files to start running benchmarks."
                    />
                  )}
                </section>

                <form
                  className="panel upload-panel"
                  onSubmit={handleUpload}
                >
                  <div className="panel-kicker">ADD DATA</div>
                  <h2>Upload dataset</h2>
                  <p className="field-description">
                    Upload one or more compressed JSON Lines files. Files are
                    validated by the backend before registration.
                  </p>

                  <label className="field-label">Dataset name</label>
                  <input
                    className="field-control"
                    value={uploadName}
                    onChange={(event) => setUploadName(event.target.value)}
                    placeholder="e.g. GH Archive — January 2015"
                    required
                  />

                  <label className="field-label">Granularity</label>
                  <select
                    className="field-control"
                    value={uploadGranularity}
                    onChange={(event) =>
                      setUploadGranularity(event.target.value)
                    }
                  >
                    <option value="hourly">Hourly</option>
                    <option value="daily">Daily</option>
                    <option value="weekly">Weekly</option>
                  </select>

                  <label className="field-label">
                    Compressed data files
                  </label>

                  <label className="file-drop">
                    <FileUp size={24} />
                    <strong>
                      {uploadFiles?.length
                        ? `${uploadFiles.length} files selected`
                        : "Choose .json.gz files"}
                    </strong>
                    <span>Multiple files supported</span>
                    <input
                      type="file"
                      accept=".gz,.json.gz"
                      multiple
                      onChange={(event) =>
                        setUploadFiles(event.target.files)
                      }
                    />
                  </label>

                  <button
                    className="primary-button submit-button"
                    type="submit"
                    disabled={uploading}
                  >
                    {uploading ? (
                      <Loader2 size={17} className="spin" />
                    ) : (
                      <Plus size={17} />
                    )}
                    {uploading ? "Uploading…" : "Upload dataset"}
                  </button>
                </form>
              </div>
            </>
          )*/}


          {/* DATASETS */}
          {activePage === "Datasets" && (
            <>
              <section className="page-heading">
                <div>
                  <div className="eyebrow">DATA MANAGEMENT</div>
                  <h1>
                    GH Archive datasets<span className="heading-period">.</span>
                  </h1>
                  <p>
                    Manage GitHub public event datasets used by LACHESIS benchmark workloads.
                  </p>
                </div>
              </section>

              <div className="dataset-layout">
                <section className="panel dataset-list-panel">
                  <div className="panel-heading">
                    <div>
                      <div className="panel-kicker">REGISTERED SOURCES</div>
                      <h2>Available datasets</h2>
                    </div>
                    <span className="panel-tag">
                      {datasets.length} datasets
                    </span>
                  </div>

                  {datasets.length ? (
                    datasets.map((dataset) => (
                      <div className="dataset-row" key={dataset.id}>
                        <div className="dataset-icon">
                          <Database size={20} />
                        </div>
                        <div className="dataset-copy">
                          <strong>{dataset.name}</strong>
                          <span>
                            {dataset.granularity} granularity ·{" "}
                            {dataset.file_count} files ·{" "}
                            {formatBytes(dataset.total_bytes)}
                          </span>
                          <small>
                            Added {formatDate(dataset.created_at)}
                          </small>
                        </div>
                        <button
                          className="outline-button"
                          onClick={() => {
                            setDatasetId(dataset.id);
                            setActivePage("Run benchmark");
                          }}
                        >
                          Use dataset <ArrowRight size={14} />
                        </button>
                      </div>
                    ))
                  ) : (
                    <EmptyChart
                      icon={Database}
                      title="No datasets registered"
                      description="Upload GH Archive event data to start running benchmarks."
                    />
                  )}
                </section>

                <form
                  className="panel upload-panel"
                  onSubmit={handleUpload}
                >
                  <div className="panel-kicker">ADD DATA</div>
                  <h2>Upload GH Archive data</h2>
                  <p className="field-description">
                    LACHESIS is designed specifically to benchmark GitHub public event
                    data from GH Archive across Hadoop MapReduce, Spark RDD, and Spark SQL.
                    Only GH Archive-compatible datasets are supported.
                  </p>

                  <div className="field-description">
                    <strong>Dataset source</strong>
                    <p>
                      Obtain your data from{" "}
                      <a
                        href="https://www.gharchive.org/"
                        target="_blank"
                        rel="noopener noreferrer"
                      >
                        GH Archive
                      </a>
                      . Upload compressed JSON Lines files containing GH Archive events.
                    </p>
                  </div>

                  <label className="field-label">Dataset name</label>
                  <input
                    className="field-control"
                    value={uploadName}
                    onChange={(event) => setUploadName(event.target.value)}
                    placeholder="e.g. GH Archive — January 2015"
                    required
                  />

                  <label className="field-label">Data granularity</label>
                  <select
                    className="field-control"
                    value={uploadGranularity}
                    onChange={(event) =>
                      setUploadGranularity(event.target.value)
                    }
                  >
                    <option value="hourly">Hourly</option>
                    <option value="daily">Daily</option>
                    <option value="weekly">Weekly</option>
                  </select>

                  <label className="field-label">
                    Compressed GH Archive files
                  </label>

                  <label className="file-drop">
                    <FileUp size={24} />
                    <strong>
                      {uploadFiles?.length
                        ? `${uploadFiles.length} files selected`
                        : "Choose GH Archive .json.gz files"}
                    </strong>
                    <span>Multiple files supported</span>
                    <input
                      type="file"
                      accept=".gz,.json.gz"
                      multiple
                      onChange={(event) =>
                        setUploadFiles(event.target.files)
                      }
                    />
                  </label>

                  <button
                    className="primary-button submit-button"
                    type="submit"
                    disabled={uploading}
                  >
                    {uploading ? (
                      <Loader2 size={17} className="spin" />
                    ) : (
                      <Plus size={17} />
                    )}
                    {uploading ? "Uploading…" : "Upload GH Archive dataset"}
                  </button>
                </form>
              </div>
            </>
          )}


          {/* HISTORY */}
          {activePage === "History" && (
            <>
              <section className="page-heading">
                <div>
                  <div className="eyebrow">EXECUTION OBSERVABILITY</div>
                  <h1>
                    Benchmark history<span className="heading-period">.</span>
                  </h1>
                  <p>
                    Track submitted jobs, execution status, and recorded
                    results.
                  </p>
                </div>

                <button
                  className="outline-button"
                  onClick={() => void loadData()}
                >
                  <RefreshCw size={15} /> Refresh history
                </button>
              </section>

              <section className="metric-grid history-metrics">
                <MetricCard
                  label="Total jobs"
                  value={String(jobs.length)}
                  detail="All recorded executions"
                  icon={Layers3}
                />
                <MetricCard
                  label="Completed"
                  value={String(completedJobs.length)}
                  detail="Successful runs"
                  icon={CheckCircle2}
                />
                <MetricCard
                  label="Running / queued"
                  value={String(runningJobs + pendingJobs)}
                  detail="Awaiting completion"
                  icon={Activity}
                />
                <MetricCard
                  label="Failed"
                  value={String(failedJobs)}
                  detail="Review execution logs"
                  icon={AlertCircle}
                />
              </section>

              <section className="panel history-panel">
                <div className="panel-heading">
                  <div>
                    <div className="panel-kicker">JOB REGISTRY</div>
                    <h2>All executions</h2>
                  </div>
                  <span className="panel-tag">
                    Auto-refresh · 5 seconds
                  </span>
                </div>

                <JobTable
                  jobs={jobs}
                  datasets={datasets}
                  onSelectJob={openJobDetails}
                />
              </section>

              <section className="panel history-panel">
                <div className="panel-heading">
                  <div>
                    <div className="panel-kicker">EXECUTION OUTPUT</div>
                    <h2>Latest job details</h2>
                  </div>
                  <Terminal size={18} className="heading-icon" />
                </div>

                {jobs[0] ? (
                  <div className="job-detail">
                    <div className="detail-line">
                      <span>Job ID</span>
                      <code>{jobs[0].id}</code>
                    </div>
                    <div className="detail-line">
                      <span>Exit code</span>
                      <strong>{jobs[0].exit_code ?? "—"}</strong>
                    </div>
                    <div className="detail-line">
                      <span>Duration</span>
                      <strong>
                        {formatDuration(jobs[0].duration_seconds)}
                      </strong>
                    </div>
                    <div className="detail-line">
                      <span>Result rows</span>
                      <strong>{jobs[0].result?.row_count ?? "—"}</strong>
                    </div>

                    {jobs[0].stderr && (
                      <pre className="log-output">{jobs[0].stderr}</pre>
                    )}

                    {jobs[0].result?.rows && (
                      <pre className="log-output">
                        {JSON.stringify(
                          jobs[0].result.rows.slice(0, 20),
                          null,
                          2,
                        )}
                      </pre>
                    )}
                  </div>
                ) : (
                  <div className="empty-inline">
                    No job output is available yet.
                  </div>
                )}
              </section>
            </>
          )}

          {/* RUN DETAILS */}
          {activePage === "Run Details" && (
            <>
              <section className="page-heading">
                <div>
                  <div className="eyebrow">EXECUTION OBSERVABILITY</div>
                  <h1>
                    Run details<span className="heading-period">.</span>
                  </h1>
                  <p>
                    Historical performance metrics, execution logs, and
                    workload results for an individual benchmark.
                  </p>
                </div>

                <button
                  className="outline-button"
                  onClick={() => setActivePage("History")}
                >
                  <ArrowLeft size={15} /> Back to history
                </button>
              </section>

              {selectedJobId && (
                <div
                  className="panel"
                  style={{ marginBottom: 18, padding: "15px 20px" }}
                >
                  <div className="panel-kicker">SELECTED EXECUTION</div>
                  <div
                    style={{
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "space-between",
                      flexWrap: "wrap",
                      gap: 12,
                      marginTop: 8,
                    }}
                  >
                    <code style={{ overflowWrap: "anywhere" }}>
                      {selectedJobId}
                    </code>

                    {selectedJob && (
                      <StatusBadge status={selectedJob.status} />
                    )}
                  </div>
                </div>
              )}

              {detailError && (
                <div className="alert alert-error">
                  <AlertCircle size={17} />
                  <span>{detailError}</span>
                  <button
                    onClick={() => {
                      if (selectedJobId) {
                        void loadJobDetails(selectedJobId);
                      }
                    }}
                  >
                    Retry
                  </button>
                </div>
              )}

              {detailLoading && !selectedJob && (
                <section className="panel">
                  <div
                    style={{
                      display: "flex",
                      alignItems: "center",
                      gap: 12,
                      padding: 24,
                    }}
                  >
                    <Loader2 size={20} className="spin" />
                    <span>Loading execution details…</span>
                  </div>
                </section>
              )}

              {!selectedJob && !detailLoading && !detailError && (
                <section className="panel">
                  <EmptyChart
                    icon={Activity}
                    title="Select an execution"
                    description="Open a job from Overview or History to inspect its execution details."
                  />
                </section>
              )}

              {selectedJob && (
                <>
                  <section className="page-heading" style={{ marginTop: 8 }}>
                    <div>
                      <div className="eyebrow">BENCHMARK EXECUTION</div>
                      <h2 style={{ marginBottom: 6 }}>
                        {engineShort[selectedJob.engine] ||
                          selectedJob.engine}
                        {" · "}
                        {selectedJob.query.replaceAll("_", " ")}
                      </h2>
                      <p>
                        {selectedDataset?.name ||
                          `Dataset ${selectedJob.dataset_id}`}
                      </p>
                    </div>

                    <button
                      className="outline-button"
                      onClick={() => {
                        if (selectedJobId) {
                          void loadJobDetails(selectedJobId);
                        }
                      }}
                      disabled={detailLoading}
                    >
                      <RefreshCw
                        size={15}
                        className={detailLoading ? "spin" : ""}
                      />
                      Refresh details
                    </button>
                  </section>

                  <section className="metric-grid">
                    <MetricCard
                      label="Execution status"
                      value={selectedJob.status}
                      detail={`Exit code: ${selectedJob.exit_code ?? "—"}`}
                      icon={Activity}
                    />
                    <MetricCard
                      label="Runtime"
                      value={formatDuration(selectedJob.duration_seconds)}
                      detail="Recorded execution duration"
                      icon={Gauge}
                    />
                    <MetricCard
                      label="Result rows"
                      value={String(
                        selectedJob.result?.row_count ??
                          selectedJob.result?.rows?.length ??
                          "—",
                      )}
                      detail="Query output records"
                      icon={Database}
                    />
                    <MetricCard
                      label="Resource samples"
                      value={String(jobMetrics.length)}
                      detail="Recorded monitoring points"
                      icon={Cpu}
                    />
                  </section>

                  <section className="panel history-panel">
                    <div className="panel-heading">
                      <div>
                        <div className="panel-kicker">EXECUTION METADATA</div>
                        <h2>Run information</h2>
                      </div>
                      <Layers3 size={18} className="heading-icon" />
                    </div>

                    <div
                      className="detail-metadata-grid"
                      style={{
                        display: "grid",
                        gridTemplateColumns:
                          "repeat(auto-fit, minmax(190px, 1fr))",
                        gap: 18,
                        padding: "8px 0",
                      }}
                    >
                      <MetadataItem
                        label="Job ID"
                        value={selectedJob.id}
                        mono
                      />
                      <MetadataItem
                        label="Dataset"
                        value={selectedDataset?.name || selectedJob.dataset_id}
                      />
                      <MetadataItem
                        label="Engine"
                        value={
                          engineShort[selectedJob.engine] ||
                          selectedJob.engine
                        }
                      />
                      <MetadataItem
                        label="Query"
                        value={selectedJob.query.replaceAll("_", " ")}
                      />
                      <MetadataItem
                        label="Created"
                        value={formatDate(selectedJob.created_at)}
                      />
                      <MetadataItem
                        label="Started"
                        value={formatDate(selectedJob.started_at)}
                      />
                      <MetadataItem
                        label="Finished"
                        value={formatDate(selectedJob.finished_at)}
                      />
                      <MetadataItem
                        label="Exit code"
                        value={String(selectedJob.exit_code ?? "—")}
                      />
                    </div>

                    <div className="form-divider" />

                    <div className="panel-kicker">EXECUTION OPTIONS</div>
                    <pre
                      className="log-output"
                      style={{ marginTop: 12, maxHeight: 220 }}
                    >
                      {JSON.stringify(selectedJob.options || {}, null, 2)}
                    </pre>
                  </section>

                  <section className="overview-grid">
                    <div className="panel performance-panel">
                      <div className="panel-heading">
                        <div>
                          <div className="panel-kicker">
                            RESOURCE MONITORING
                          </div>
                          <h2>CPU utilization</h2>
                        </div>
                        <span className="panel-tag">Percent</span>
                      </div>

                      {metricChartData.length ? (
                        <div className="chart-wrap">
                          <ResponsiveContainer width="100%" height="100%">
                            <LineChart
                              data={metricChartData}
                              margin={{
                                top: 12,
                                right: 12,
                                left: 0,
                                bottom: 0,
                              }}
                            >
                              <CartesianGrid
                                strokeDasharray="3 5"
                                vertical={false}
                                stroke="#29313c"
                              />
                              <XAxis
                                dataKey="time"
                                tick={{
                                  fill: "#8993a1",
                                  fontSize: 10,
                                }}
                                axisLine={false}
                                tickLine={false}
                              />
                              <YAxis
                                tick={{
                                  fill: "#8993a1",
                                  fontSize: 10,
                                }}
                                axisLine={false}
                                tickLine={false}
                                width={42}
                              />
                              <Tooltip
                                contentStyle={{
                                  background: "#191d28",
                                  border: "1px solid #633044",
                                  borderRadius: 9,
                                  color: "#edf0f7",
                                }}
                                labelStyle={{ color: "#edf0f7" }}
                              />
                              <Line
                                type="monotone"
                                dataKey="cpu"
                                name="CPU utilization"
                                stroke="#d97c91"
                                strokeWidth={2}
                                dot={false}
                                activeDot={{ r: 4 }}
                              />
                            </LineChart>
                          </ResponsiveContainer>
                        </div>
                      ) : (
                        <EmptyChart
                          icon={Cpu}
                          title="No CPU samples recorded"
                          description="CPU history will appear here when the backend stores resource metrics for this execution."
                        />
                      )}
                    </div>

                    <div className="panel performance-panel">
                      <div className="panel-heading">
                        <div>
                          <div className="panel-kicker">
                            RESOURCE MONITORING
                          </div>
                          <h2>Memory consumption</h2>
                        </div>
                        <span className="panel-tag">MB</span>
                      </div>

                      {metricChartData.length ? (
                        <div className="chart-wrap">
                          <ResponsiveContainer width="100%" height="100%">
                            <LineChart
                              data={metricChartData}
                              margin={{
                                top: 12,
                                right: 12,
                                left: 0,
                                bottom: 0,
                              }}
                            >
                              <CartesianGrid
                                strokeDasharray="3 5"
                                vertical={false}
                                stroke="#29313c"
                              />
                              <XAxis
                                dataKey="time"
                                tick={{
                                  fill: "#8993a1",
                                  fontSize: 10,
                                }}
                                axisLine={false}
                                tickLine={false}
                              />
                              <YAxis
                                tick={{
                                  fill: "#8993a1",
                                  fontSize: 10,
                                }}
                                axisLine={false}
                                tickLine={false}
                                width={48}
                              />
                              <Tooltip
                                contentStyle={{
                                  background: "#191d28",
                                  border: "1px solid #633044",
                                  borderRadius: 9,
                                  color: "#edf0f7",
                                }}
                                labelStyle={{ color: "#edf0f7" }}
                                formatter={(value) => [
                                  `${value} MB`,
                                  "Memory",
                                ]}
                              />
                              <Line
                                type="monotone"
                                dataKey="memory"
                                name="Memory"
                                stroke="#9c91e4"
                                strokeWidth={2}
                                dot={false}
                                activeDot={{ r: 4 }}
                              />
                            </LineChart>
                          </ResponsiveContainer>
                        </div>
                      ) : (
                        <EmptyChart
                          icon={HardDrive}
                          title="No memory samples recorded"
                          description="Memory history will appear here when the backend stores resource metrics for this execution."
                        />
                      )}
                    </div>
                  </section>

                  <section className="panel history-panel">
                    <div className="panel-heading">
                      <div>
                        <div className="panel-kicker">EXECUTION LOGS</div>
                        <h2>Complete run output</h2>
                      </div>
                      <span className="panel-tag">
                        {jobLogs.length} recorded log entries
                      </span>
                    </div>

                    {sortedLogs.length ? (
                      <div
                        className="log-output"
                        style={{
                          maxHeight: 550,
                          overflowY: "auto",
                          padding: 16,
                        }}
                      >
                        {sortedLogs.map((log) => (
                          <div
                            key={log.id}
                            style={{
                              display: "grid",
                              gridTemplateColumns:
                                "155px 65px minmax(0, 1fr)",
                              gap: 12,
                              padding: "6px 0",
                              borderBottom: "1px solid #29313c",
                              fontSize: 12,
                              lineHeight: 1.6,
                            }}
                          >
                            <span style={{ color: "#8993a1" }}>
                              {formatDate(log.timestamp)}
                            </span>
                            <strong
                              style={{
                                color:
                                  log.stream === "stderr"
                                    ? "#e58a8a"
                                    : "#9c91e4",
                                textTransform: "uppercase",
                              }}
                            >
                              {log.stream}
                            </strong>
                            <span style={{ overflowWrap: "anywhere" }}>
                              {log.message}
                            </span>
                          </div>
                        ))}
                      </div>
                    ) : (
                      <div className="empty-inline">
                        No individual log records were returned for this run.
                      </div>
                    )}

                    {(selectedJob.stdout || selectedJob.stderr) && (
                      <>
                        <div className="form-divider" />

                        <div className="panel-kicker">
                          RAW PROCESS OUTPUT
                        </div>

                        {selectedJob.stdout && (
                          <>
                            <h3 style={{ margin: "14px 0 8px" }}>stdout</h3>
                            <pre className="log-output">
                              {selectedJob.stdout}
                            </pre>
                          </>
                        )}

                        {selectedJob.stderr && (
                          <>
                            <h3 style={{ margin: "14px 0 8px" }}>stderr</h3>
                            <pre className="log-output">
                              {selectedJob.stderr}
                            </pre>
                          </>
                        )}
                      </>
                    )}
                  </section>

                  <section className="panel history-panel">
                    <div className="panel-heading">
                      <div>
                        <div className="panel-kicker">QUERY OUTPUT</div>
                        <h2>Benchmark results</h2>
                      </div>
                      <span className="panel-tag">
                        {selectedJob.result?.row_count ??
                          selectedJob.result?.rows?.length ??
                          0}{" "}
                        rows
                      </span>
                    </div>

                    {selectedJob.result?.rows?.length ? (
                      <div className="table-scroll">
                        <table className="data-table">
                          <thead>
                            <tr>
                              <th>Key</th>
                              <th>Value</th>
                            </tr>
                          </thead>
                          <tbody>
                            {selectedJob.result.rows.map((row, index) => (
                              <tr key={`${row.key}-${index}`}>
                                <td>{row.key}</td>
                                <td>
                                  {typeof row.value === "object" &&
                                  row.value !== null
                                    ? JSON.stringify(row.value)
                                    : String(row.value)}
                                </td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    ) : (
                      <div className="empty-inline">
                        No query result rows are available for this execution.
                      </div>
                    )}
                  </section>
                </>
              )}
            </>
          )}

          <footer className="page-footer">
            <span>
              LACHESIS <span className="footer-dot">·</span> DISTRIBUTED
              SYSTEMS BENCHMARKS
            </span>
            <span>
              {loading
                ? "Connecting…"
                : apiOnline
                  ? "Connected to benchmark API"
                  : "Waiting for backend connection"}
            </span>
          </footer>
        </div>
      </main>
    </div>
  );
}

function MetadataItem({
  label,
  value,
  mono = false,
}: {
  label: string;
  value: string;
  mono?: boolean;
}) {
  return (
    <div style={{ minWidth: 0 }}>
      <div
        className="panel-kicker"
        style={{ marginBottom: 7 }}
      >
        {label}
      </div>
      <div
        style={{
          color: "#e2e5ed",
          fontSize: 13,
          lineHeight: 1.5,
          overflowWrap: "anywhere",
          fontFamily: mono ? "monospace" : "inherit",
        }}
      >
        {value}
      </div>
    </div>
  );
}

function MetricCard({
  label,
  value,
  detail,
  icon: Icon,
}: {
  label: string;
  value: string;
  detail: string;
  icon: typeof Activity;
}) {
  return (
    <div className="metric-card">
      <div className="metric-top">
        <span>{label}</span>
        <div className="metric-icon"><Icon size={17} /></div>
      </div>
      <div className="metric-value">{value}</div>
      <div className="metric-detail">{detail}</div>
    </div>
  );
}

function EmptyChart({
  icon: Icon,
  title,
  description,
}: {
  icon: typeof Activity;
  title: string;
  description: string;
}) {
  return (
    <div className="empty-chart">
      <div className="empty-chart-icon"><Icon size={23} /></div>
      <strong>{title}</strong>
      <span>{description}</span>
    </div>
  );
}

function PipelineStep({
  number,
  title,
  text,
}: {
  number: string;
  title: string;
  text: string;
}) {
  return (
    <div className="pipeline-step">
      <span>{number}</span>
      <div>
        <strong>{title}</strong>
        <p>{text}</p>
      </div>
    </div>
  );
}

function JobTable({
  jobs,
  datasets,
  onSelectJob,
}: {
  jobs: Job[];
  datasets: Dataset[];
  onSelectJob: (jobId: string) => void;
}) {
  if (!jobs.length) {
    return (
      <EmptyChart
        icon={Activity}
        title="No executions found"
        description="Your benchmark runs will appear here after submission."
      />
    );
  }

  return (
    <div className="table-scroll">
      <table className="data-table">
        <thead>
          <tr>
            <th>Execution</th>
            <th>Engine</th>
            <th>Workload</th>
            <th>Dataset</th>
            <th>Runtime</th>
            <th>Status</th>
            <th>Submitted</th>
          </tr>
        </thead>

        <tbody>
          {jobs.map((job) => (
            <tr key={job.id}>
              <td>
                <button
                  className="job-id job-id-button"
                  onClick={() => onSelectJob(job.id)}
                  title={`View details for job ${job.id}`}
                >
                  #{job.id.slice(0, 8)}
                </button>
              </td>

              <td>
                <span className="engine-table">
                  <span
                    style={{
                      background: engineColors[job.engine] || "#8b95a5",
                    }}
                  />
                  {engineShort[job.engine] || job.engine}
                </span>
              </td>

              <td>{job.query.replaceAll("_", " ")}</td>

              <td>
                {datasets.find(
                  (dataset) => dataset.id === job.dataset_id,
                )?.name || job.dataset_id.slice(0, 8)}
              </td>

              <td className="runtime-cell">
                {formatDuration(job.duration_seconds)}
              </td>

              <td><StatusBadge status={job.status} /></td>

              <td className="date-cell">
                {formatDate(job.created_at)}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export default App;