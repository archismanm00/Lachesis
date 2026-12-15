
import json
import logging
import os
import queue
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

import psutil
from sqlalchemy import select

from backend.app.core.config import settings
from backend.app.db.session import SessionLocal
from backend.app.models.benchmark import (
    BenchmarkJob,
    Dataset,
    JobLog,
    JobMetric,
)


logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

logger = logging.getLogger("ece516.worker")

POLL_INTERVAL = float(os.getenv("WORKER_POLL_INTERVAL", "2"))
JOB_TIMEOUT = int(os.getenv("JOB_TIMEOUT_SECONDS", "3600"))
METRIC_INTERVAL = float(os.getenv("WORKER_METRIC_INTERVAL", "1"))
LOG_BATCH_SIZE = 50
LOG_FLUSH_INTERVAL = 1.0

PROJECT_ROOT = settings.project_root

ENGINE_DIRECTORIES = {
    "mapreduce": PROJECT_ROOT / "MapReduce",
    "spark_rdd": PROJECT_ROOT / "spark_rdd",
    "spark_sql": PROJECT_ROOT / "spark_sql",
}


def utc_now():
    return datetime.now(timezone.utc)


def claim_job():
    """Atomically claim one pending job from PostgreSQL."""

    with SessionLocal() as db:
        statement = (
            select(BenchmarkJob)
            .where(BenchmarkJob.status == "pending")
            .order_by(BenchmarkJob.created_at.asc())
            .with_for_update(skip_locked=True)
            .limit(1)
        )

        job = db.execute(statement).scalar_one_or_none()

        if job is None:
            return None

        job.status = "running"
        job.started_at = utc_now()
        db.commit()

        logger.info("Claimed benchmark job %s", job.id)
        return job.id


def build_command(engine, query, granularity, options):
    engine_dir = ENGINE_DIRECTORIES[engine]

    command = [
        sys.executable,
        "run_query.py",
        query,
    ]

    if engine == "mapreduce":
        command.extend([
            "--granularity",
            granularity,
            "--runner",
            options.get("runner", "inline"),
        ])
    else:
        command.extend([
            "--granularity",
            granularity,
            "--master",
            options.get("master", "local[2]"),
        ])

    if query in {"top_repos", "star_fork_ratio"}:
        command.extend([
            "--top-k",
            str(options.get("top_k", 10)),
        ])

    if query == "star_fork_ratio":
        command.extend([
            "--min-activity",
            str(options.get("min_activity", 3)),
        ])

    return command, engine_dir


def parse_results(stdout):
    rows = []

    for line in stdout.splitlines():
        if "\t" not in line:
            continue

        key, raw_value = line.split("\t", 1)

        if not key.strip():
            continue

        value = raw_value.strip()

        try:
            parsed_value = json.loads(value)
        except (json.JSONDecodeError, ValueError):
            parsed_value = value

        rows.append({
            "key": key.strip(),
            "value": parsed_value,
        })

    return {
        "rows": rows,
        "row_count": len(rows),
    }


def dataset_path_exists(path: Path, granularity: str) -> bool:
    directory = path / granularity

    return directory.is_dir() and any(
        directory.glob("*.json.gz")
    )


def decode_output(value):
    if value is None:
        return None

    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")

    return str(value)


def read_stream(stream, stream_name, output_queue):
    """Read one subprocess stream without blocking the other stream."""

    try:
        for line in stream:
            output_queue.put((
                stream_name,
                line,
                utc_now(),
            ))
    except Exception:
        logger.exception("Error reading subprocess %s", stream_name)
    finally:
        stream.close()


def persist_activity(job_id, log_entries=None, metric=None):
    """Persist a batch of log entries and optionally one metric sample."""

    with SessionLocal() as db:
        if log_entries:
            db.add_all([
                JobLog(
                    job_id=job_id,
                    timestamp=timestamp,
                    stream=stream_name,
                    message=message,
                )
                for stream_name, message, timestamp in log_entries
            ])

        if metric is not None:
            db.add(
                JobMetric(
                    job_id=job_id,
                    timestamp=metric["timestamp"],
                    elapsed_seconds=metric["elapsed_seconds"],
                    cpu_percent=metric["cpu_percent"],
                    memory_bytes=metric["memory_bytes"],
                )
            )

        if log_entries or metric is not None:
            db.commit()


def get_process_tree(root_process):
    """Return the root process and currently accessible descendants."""

    processes = []

    try:
        processes.append(root_process)
        processes.extend(root_process.children(recursive=True))
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        pass

    return processes


def prime_process_tree(root_process):
    """Initialize CPU counters before collecting interval measurements."""

    for process in get_process_tree(root_process):
        try:
            process.cpu_percent(interval=None)
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue


def sample_process_tree(root_process, elapsed_seconds):
    """Measure combined CPU percentage and RSS memory for the process tree."""

    total_cpu = 0.0
    total_memory = 0

    for process in get_process_tree(root_process):
        try:
            total_cpu += process.cpu_percent(interval=None)
            total_memory += process.memory_info().rss
        except (
            psutil.NoSuchProcess,
            psutil.AccessDenied,
            psutil.ZombieProcess,
        ):
            continue

    return {
        "timestamp": utc_now(),
        "elapsed_seconds": elapsed_seconds,
        "cpu_percent": total_cpu,
        "memory_bytes": total_memory,
    }


def terminate_process_tree(process):
    """Terminate descendants and the root process, then force-kill if needed."""

    try:
        root = psutil.Process(process.pid)
        descendants = root.children(recursive=True)
        processes = descendants + [root]

        for child in descendants:
            try:
                child.terminate()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass

        try:
            root.terminate()
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass

        _, alive = psutil.wait_procs(processes, timeout=5)

        for remaining in alive:
            try:
                remaining.kill()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass

        psutil.wait_procs(alive, timeout=5)

    except psutil.NoSuchProcess:
        pass
    except Exception:
        logger.exception("Error terminating process tree %s", process.pid)

    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def execute_job(job_id: UUID):
    with SessionLocal() as db:
        job = db.get(BenchmarkJob, job_id)

        if job is None:
            return

        dataset = db.get(Dataset, job.dataset_id)

        if dataset is None:
            job.status = "failed"
            job.stderr = "Dataset record no longer exists."
            job.finished_at = utc_now()
            db.commit()
            return

        engine = job.engine
        query = job.query
        granularity = dataset.granularity
        dataset_path = Path(dataset.storage_path).resolve()
        options = dict(job.options or {})

    if engine not in ENGINE_DIRECTORIES:
        finish_failure(job_id, "Unsupported execution engine.")
        return

    if not dataset_path_exists(dataset_path, granularity):
        finish_failure(
            job_id,
            f"Dataset directory does not exist: {dataset_path / granularity}",
        )
        return

    command, engine_dir = build_command(
        engine,
        query,
        granularity,
        options,
    )

    env = os.environ.copy()
    env["DATA_DIR"] = str(dataset_path)
    env["PYTHONUNBUFFERED"] = "1"

    if engine.startswith("spark"):
        env.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    logger.info("Executing job %s: %s", job_id, command)

    start = time.perf_counter()
    deadline = start + JOB_TIMEOUT

    process = None
    stdout_chunks = []
    stderr_chunks = []
    pending_logs = []

    output_queue = queue.Queue()

    try:
        process = subprocess.Popen(
            command,
            cwd=str(engine_dir),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
        )

        monitored_process = psutil.Process(process.pid)
        prime_process_tree(monitored_process)

        # Capture the initial resource state.
        initial_metric = sample_process_tree(
            monitored_process,
            0.0,
        )
        persist_activity(job_id, metric=initial_metric)

        stdout_thread = threading.Thread(
            target=read_stream,
            args=(process.stdout, "stdout", output_queue),
            daemon=True,
        )
        stderr_thread = threading.Thread(
            target=read_stream,
            args=(process.stderr, "stderr", output_queue),
            daemon=True,
        )

        stdout_thread.start()
        stderr_thread.start()

        reader_threads = [stdout_thread, stderr_thread]

        next_metric = time.monotonic() + METRIC_INTERVAL
        next_log_flush = time.monotonic() + LOG_FLUSH_INTERVAL
        timed_out = False

        while (
            process.poll() is None
            or any(thread.is_alive() for thread in reader_threads)
            or not output_queue.empty()
        ):
            now = time.monotonic()

            # Stop the complete process tree when the timeout is reached.
            if (
                process.poll() is None
                and not timed_out
                and now >= deadline
            ):
                timed_out = True
                logger.warning("Job %s exceeded its timeout.", job_id)
                terminate_process_tree(process)

            # Sample resource usage while the benchmark is running.
            if (
                process.poll() is None
                and not timed_out
                and now >= next_metric
            ):
                elapsed = time.perf_counter() - start

                metric = sample_process_tree(
                    monitored_process,
                    elapsed,
                )

                persist_activity(
                    job_id,
                    log_entries=pending_logs,
                    metric=metric,
                )

                pending_logs = []
                next_metric = now + METRIC_INTERVAL
                next_log_flush = now + LOG_FLUSH_INTERVAL

            try:
                stream_name, line, timestamp = output_queue.get(
                    timeout=0.1
                )

                if stream_name == "stdout":
                    stdout_chunks.append(line)
                else:
                    stderr_chunks.append(line)

                pending_logs.append((
                    stream_name,
                    line.rstrip("\r\n"),
                    timestamp,
                ))

            except queue.Empty:
                pass

            # Persist logs periodically, even if the process is still running.
            now = time.monotonic()

            if (
                len(pending_logs) >= LOG_BATCH_SIZE
                or (
                    pending_logs
                    and now >= next_log_flush
                )
            ):
                persist_activity(
                    job_id,
                    log_entries=pending_logs,
                )
                pending_logs = []
                next_log_flush = now + LOG_FLUSH_INTERVAL

        for thread in reader_threads:
            thread.join(timeout=2)

        if pending_logs:
            persist_activity(
                job_id,
                log_entries=pending_logs,
            )

        duration = time.perf_counter() - start
        return_code = process.returncode

        stdout = "".join(stdout_chunks)
        stderr = "".join(stderr_chunks)

        timeout_message = (
            f"Job exceeded timeout of {JOB_TIMEOUT} seconds."
            if timed_out
            else None
        )

        result = parse_results(stdout)

        with SessionLocal() as db:
            job = db.get(BenchmarkJob, job_id)

            if job is None:
                return

            job.duration_seconds = duration
            job.exit_code = return_code
            job.stdout = stdout[-100_000:]
            job.stderr = (
                f"{timeout_message}\n{stderr}"
                if timeout_message
                else stderr[-100_000:]
            )
            job.finished_at = utc_now()

            if return_code == 0 and not timed_out:
                job.status = "completed"
                job.result = result

                logger.info(
                    "Job %s completed in %.3f seconds with %s rows",
                    job_id,
                    duration,
                    result["row_count"],
                )
            else:
                job.status = "failed"
                job.result = None

                logger.error(
                    "Job %s failed with exit code %s",
                    job_id,
                    return_code,
                )

            db.commit()

    except Exception as exc:
        duration = time.perf_counter() - start

        if process is not None and process.poll() is None:
            terminate_process_tree(process)

        stdout = "".join(stdout_chunks)
        stderr = "".join(stderr_chunks)

        logger.exception("Unexpected error executing job %s", job_id)

        finish_failure(
            job_id,
            str(exc),
            duration=duration,
            stdout=stdout,
            stderr=stderr,
        )


def finish_failure(
    job_id,
    error,
    duration=None,
    stdout=None,
    stderr=None,
):
    with SessionLocal() as db:
        job = db.get(BenchmarkJob, job_id)

        if job is None:
            return

        job.status = "failed"
        job.stderr = (
            error if stderr is None else f"{error}\n{stderr}"
        )
        job.stdout = stdout[-100_000:] if stdout else stdout
        job.duration_seconds = duration
        job.finished_at = utc_now()

        db.commit()

    logger.error("Job %s failed: %s", job_id, error)


def main():
    logger.info("ECE516 benchmark worker started.")
    logger.info("Polling interval: %s seconds", POLL_INTERVAL)
    logger.info("Job timeout: %s seconds", JOB_TIMEOUT)
    logger.info("Metric sampling interval: %s seconds", METRIC_INTERVAL)

    while True:
        try:
            job_id = claim_job()

            if job_id is None:
                time.sleep(POLL_INTERVAL)
                continue

            execute_job(job_id)

        except Exception:
            logger.exception("Worker loop encountered an error.")
            time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
