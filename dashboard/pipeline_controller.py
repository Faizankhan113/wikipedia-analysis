"""Single-process lifecycle manager for this project's local Compose services."""

import math
import os
import re
import subprocess
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SERVICES = ("kafka", "producer", "spark")
SESSION_SECONDS = 60
READY_TIMEOUT = 180
POLL_SECONDS = 3

# The Compose commands wrap both jobs in "bash -c ... && sleep infinity".
# Docker signals the wrapper. Also send TERM to the actual Python/JVM process
# so Spark can run its shutdown hooks while Kafka is still available.
SIGNAL_JOB = """
import os, signal
from pathlib import Path

for process in Path('/proc').glob('[0-9]*'):
    try:
        args = (process / 'cmdline').read_bytes().split(b'\\0')
        if not args[0]:
            continue
        executable = os.path.basename(args[0])
        if ((executable.startswith(b'python') and args[1:2] == [b'python_wikipedia.py'])
                or (executable == b'java' and b'/jobs/spark-streaming.py' in args)):
            os.kill(int(process.name), signal.SIGTERM)
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        continue
"""


class PipelineError(Exception):
    pass


@dataclass(frozen=True)
class Container:
    id: str
    status: str
    started: str
    finished: str

    @property
    def active(self):
        return self.status not in ("created", "exited", "dead")

    def same_run(self, other):
        return other is not None and (self.id, self.started) == (other.id, other.started)


class Docker:
    """Use a pinned local Docker endpoint and fixed Compose file, without a shell."""

    def __init__(self):
        self.endpoint = None

    @staticmethod
    def _run(*args, timeout=10):
        try:
            result = subprocess.run(
                ["docker", *args], cwd=ROOT, capture_output=True, text=True,
                encoding="utf-8", errors="replace", timeout=timeout, check=True,
            )
            return result.stdout.strip()
        except subprocess.TimeoutExpired as exc:
            raise PipelineError(f"Docker command timed out after {timeout}s.") from exc
        except subprocess.CalledProcessError as exc:
            detail = (exc.stderr or "").strip().splitlines()
            message = detail[-1][:220] if detail else "Check that Docker is running."
            raise PipelineError(f"Docker failed. {message}") from exc
        except OSError as exc:
            raise PipelineError("Cannot run Docker. Check your Docker installation.") from exc

    def _local_host(self):
        if not self.endpoint:
            host = self._run("context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
            if not host.startswith(("unix:///", "npipe:////./pipe/")):
                raise PipelineError("Select a local Docker context before starting.")
            self.endpoint = host
        return self.endpoint

    def command(self, *args, timeout=10):
        return self._run("--host", self._local_host(), *args, timeout=timeout)

    def compose(self, *args, timeout=10):
        return self.command("compose", "-f", "docker-compose.yml", *args, *SERVICES,
                            timeout=timeout)

    def inspect(self):
        ids = self.compose("ps", "--all", "--quiet", "--no-trunc").split()
        if not ids:
            return {}
        if not all(re.fullmatch("[0-9a-f]{64}", value) for value in ids):
            raise PipelineError("Unexpected Compose container IDs.")
        lines = self.command(
            "inspect", "--type", "container", "--format",
            "{{.Name}} {{.Id}} {{.State.Status}} {{.State.StartedAt}} {{.State.FinishedAt}}", *ids,
        )
        result = {}
        for line in lines.splitlines():
            fields = line.split()
            if len(fields) != 5:
                raise PipelineError("Unexpected Docker inspection response.")
            name, cid, status, started, finished = fields
            name = name.lstrip("/")
            if name not in SERVICES or cid not in ids:
                raise PipelineError("Unexpected Compose service. Check the project.")
            result[name] = Container(cid, status, started, finished)
        if len(result) != len(ids):
            raise PipelineError("Could not identify all Compose containers.")
        return result

    def create(self):
        self.compose("create", "--no-recreate", timeout=300)

    def start(self, container):
        # The CLI treats an already-running container as a successful start.
        # Use the local Engine's response to distinguish 204 (started) from 304.
        if not re.fullmatch("[0-9a-f]{64}", container.id):
            raise PipelineError("Unexpected Docker container ID.")
        command = ["docker", "--host", self._local_host(), "system", "dial-stdio"]
        request = (f"POST /containers/{container.id}/start HTTP/1.1\r\n"
                   "Host: docker\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        try:
            read_fd, write_fd = os.pipe()
            # Keep stdin open until the Engine closes the HTTP connection.
            with os.fdopen(read_fd, "rb") as reader, os.fdopen(write_fd, "wb") as writer:
                writer.write(request.encode("ascii"))
                writer.flush()
                result = subprocess.run(command, cwd=ROOT, stdin=reader, capture_output=True,
                                        timeout=90, check=True)
        except (OSError, subprocess.SubprocessError) as exc:
            raise PipelineError("Docker start could not be confirmed. Check Docker.") from exc
        status = result.stdout.split(b"\r\n", 1)[0].split()
        if len(status) >= 2 and status[0] == b"HTTP/1.1":
            if status[1] == b"204":
                return
            if status[1] == b"304":
                raise PipelineError("A container was already started outside this session.")
        raise PipelineError("Docker start could not be confirmed. Check Docker.")

    def _resume_for_stop(self, name, owned):
        current = self.inspect().get(name)
        if current and current.active and current.same_run(owned):
            if current.status == "paused":
                self.command("unpause", current.id)
                current = self.inspect().get(name)
            if current and current.active and current.same_run(owned):
                return current
        return None

    def stop(self, services):
        for name in ("producer", "spark"):
            if name not in services:
                continue
            job = self._resume_for_stop(name, services[name])
            if job is None:
                continue
            try:
                self.command("exec", job.id, "python3", "-c", SIGNAL_JOB)
            except PipelineError:
                # The container may already be exiting. Fall back to normal stop.
                pass
        if "producer" in services or "spark" in services:
            current = self.inspect()
            jobs = [current[name].id for name in ("producer", "spark")
                    if name in current and current[name].active
                    and current[name].same_run(services.get(name))]
            if jobs:
                self.command("stop", "--time", "20", *jobs, timeout=55)
        if "kafka" in services:
            kafka = self._resume_for_stop("kafka", services["kafka"])
            if kafka:
                self.command("stop", "--time", "20", kafka.id, timeout=35)


class PipelineController:
    def __init__(self, cache, docker=None):
        self.cache = cache
        self.docker = docker or Docker()
        self.lock = threading.Lock()
        self.wake = threading.Event()
        self.state = "Stopped"
        self.error = None
        self.session_error = None
        self.containers = {}
        self.owned = {}
        self.pending_starts = {}
        self.deadline = None
        self.worker = None

    def _response(self, error=None):
        remaining = max(0, math.ceil(self.deadline - time.monotonic())) if self.deadline else 0
        return {
            "state": self.state,
            "managed": self._needs_cleanup() or self.state in ("Starting", "Stopping"),
            "remaining_seconds": remaining,
            "error": error or self.error,
            "containers": {name: c.status for name, c in self.containers.items()},
        }

    def _check_idle(self):
        # No worker is active. Existing running containers are always external.
        try:
            self.containers = self.docker.inspect()
        except PipelineError as exc:
            self.state, self.error = "Failed", str(exc)
            self.containers = {}
            return False
        active = [c for c in self.containers.values() if c.active]
        if self.session_error:
            self.state, self.error = "Failed", self.session_error
        elif active:
            if len(active) == len(SERVICES) and all(c.status == "running" for c in active):
                self.state, self.error = "Running", None
            else:
                self.state, self.error = "Failed", "External services are partially active."
        else:
            self.state, self.error = "Stopped", None
        return True

    def _needs_cleanup(self):
        return bool(self.owned or self.pending_starts)

    def status(self):
        with self.lock:
            if not self.worker and not self._needs_cleanup():
                self._check_idle()
            return self._response()

    def _launch(self, state, target):
        self.state, self.error = state, None
        self.wake.clear()
        self.worker = threading.Thread(target=target, daemon=True, name="pipeline-session")
        self.worker.start()
        return self._response(), 202

    def start(self):
        with self.lock:
            if self.worker or self._needs_cleanup():
                return self._response("A session is already active or needs cleanup."), 409
            if not self._check_idle():
                return self._response(), 503
            if any(c.active for c in self.containers.values()):
                return self._response("External containers are active. Stop them manually first."), 409
            return self._launch("Starting", self._session)

    def extend(self):
        with self.lock:
            if not self.deadline or time.monotonic() >= self.deadline:
                return self._response("No active managed session to extend."), 409
            self.deadline = time.monotonic() + SESSION_SECONDS
            return self._response(), 200

    def stop(self):
        with self.lock:
            if self.state == "Failed" and self._needs_cleanup() and not self.worker:
                return self._launch("Stopping", self._shutdown)
            if self.state != "Running" or not self.owned:
                return self._response("No running managed session to stop."), 409
            self.state, self.deadline = "Stopping", None
            self.wake.set()
            return self._response(), 202

    def _startup(self):
        self.docker.create()
        before = self.docker.inspect()
        if set(before) != set(SERVICES) or any(c.active for c in before.values()):
            raise PipelineError("Expected three stopped Compose containers. Check Docker.")
        _, previous, _ = self.cache.snapshot(limit=1)
        started = datetime.now(timezone.utc)
        for name in SERVICES:
            self.docker.start(before[name])
            with self.lock:
                self.pending_starts[name] = before[name]

        ownership_error = self._reconcile_starts(self._inspect_after_start())
        if ownership_error:
            raise PipelineError(ownership_error)

        timeout = time.monotonic() + READY_TIMEOUT
        while time.monotonic() < timeout:
            self._check_running()
            _, latest, _ = self.cache.snapshot(limit=1)
            if (latest and started < latest <= datetime.now(timezone.utc)
                    and (previous is None or latest > previous)):
                return
            time.sleep(POLL_SECONDS)
        raise PipelineError("Timed out waiting for fresh committed Spark output.")

    def _check_running(self):
        current = self.docker.inspect()
        with self.lock:
            self.containers = current
        for name in SERVICES:
            container = current.get(name)
            if not container or container.status != "running" or not container.same_run(self.owned.get(name)):
                raise PipelineError(f"{name} stopped or was replaced. Check Docker logs.")

    def _inspect_after_start(self):
        for _ in range(2):
            try:
                return self.docker.inspect()
            except PipelineError:
                time.sleep(POLL_SECONDS)
        return self.docker.inspect()

    def _reconcile_starts(self, current):
        uncertain = []
        with self.lock:
            self.containers = current
            for name, before in self.pending_starts.items():
                container = current.get(name)
                if not container or not container.active:
                    continue
                # A different FinishedAt means the acknowledged run exited and
                # the active run could have been started by another Docker user.
                if (container.id == before.id and container.started != before.started
                        and container.finished == before.finished):
                    self.owned[name] = container
                else:
                    uncertain.append(name)
            self.pending_starts.clear()
        if uncertain:
            return "Could not establish ownership of " + ", ".join(uncertain) + ". Check Docker."
        return None

    def _session(self):
        failure = None
        try:
            self._startup()
            with self.lock:
                self.state = "Running"
                self.deadline = time.monotonic() + SESSION_SECONDS
            while True:
                with self.lock:
                    if not self.deadline or time.monotonic() >= self.deadline:
                        self.state, self.deadline = "Stopping", None
                        break
                    delay = min(POLL_SECONDS, self.deadline - time.monotonic())
                if not self.wake.wait(delay) and delay == POLL_SECONDS:
                    self._check_running()
        except Exception as exc:
            failure = str(exc)
        finally:
            self._shutdown(failure)

    def _shutdown(self, failure=None):
        with self.lock:
            self.state, self.deadline = "Stopping", None
        try:
            current = self._inspect_after_start() if self.pending_starts else self.docker.inspect()
            ownership_error = self._reconcile_starts(current)
            if ownership_error:
                failure = f"{failure or ''} {ownership_error}".strip()
            managed = {name: c for name, c in current.items()
                       if c.active and c.same_run(self.owned.get(name))}
            if managed:
                self.docker.stop(managed)
                current = self.docker.inspect()
            with self.lock:
                self.containers = current
                self.owned = {name: c for name, c in current.items()
                              if c.active and c.same_run(self.owned.get(name))}
                if self.owned:
                    raise PipelineError("Some managed containers are still active.")
        except Exception as exc:
            failure = f"{failure or ''} Shutdown failed. {exc}".strip()
        with self.lock:
            self.error = self.session_error = failure
            self.state = "Failed" if failure else "Stopped"
            self.worker = None
