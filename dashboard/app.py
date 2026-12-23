"""Local analytics and session management for the Wikipedia pipeline."""

from datetime import datetime, timedelta, timezone
from pathlib import Path

from flask import Flask, jsonify, render_template, request

from spark_cache import SparkCache, timestamp
from pipeline_controller import PipelineController

OUTPUT = Path(__file__).resolve().parents[1] / "jobs" / "output_csv"
LIVE_WINDOWS = 30
FRESHNESS = timedelta(seconds=45)


def iso(date):
    return date.isoformat().replace("+00:00", "Z") if date else None


def summarize(rows):
    total = sum(row.total for row in rows)

    def weighted(field):
        if not total:
            return None
        return round(sum(row.total * getattr(row, field) for row in rows) / total, 1)

    return {"total": total, "human_pct": weighted("human"), "bot_pct": weighted("bot")}


def create_app(directory=OUTPUT, docker=None):
    app = Flask(__name__)
    app.config["TRUSTED_HOSTS"] = ["localhost", "127.0.0.1"]
    cache = SparkCache(directory)
    pipeline = PipelineController(cache, docker)
    app.extensions["pipeline"] = pipeline

    @app.before_request
    def local_controls():
        if not request.path.startswith("/api/pipeline/"):
            return
        origin = request.headers.get("Origin")
        if (request.remote_addr not in ("127.0.0.1", "::1")
                or (origin and origin != request.host_url.rstrip("/"))
                or request.headers.get("Sec-Fetch-Site") == "cross-site"):
            return jsonify(error="Pipeline controls are local only."), 403
        if request.method == "POST" and not request.is_json:
            return jsonify(error="Send a JSON request."), 415

    @app.get("/api/pipeline/status")
    def pipeline_status():
        return jsonify(pipeline.status()), 200, {"Cache-Control": "no-store"}

    @app.post("/api/pipeline/start")
    def start():
        return pipeline.start()

    @app.post("/api/pipeline/stop")
    def stop():
        return pipeline.stop()

    @app.post("/api/pipeline/extend")
    def extend():
        return pipeline.extend()

    @app.get("/")
    def index():
        return render_template("index.html")

    def analytics(mode, start, end, now):
        limit = LIVE_WINDOWS if mode == "live" else None
        rows, latest, count = cache.snapshot(start, end, limit)
        recent = latest is not None and now - FRESHNESS <= latest <= now
        response = jsonify(
            mode=mode,
            updated_at=iso(now),
            latest_window_end=iso(latest),
            recent_output=recent,
            available_windows=count,
            summary=summarize(rows),
            windows=[{"start": iso(row.start), "end": iso(row.end), "total": row.total,
                      "bot_pct": row.bot, "human_pct": row.human}
                     for row in rows],
        )
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.get("/api/live")
    def live():
        now = datetime.now(timezone.utc)
        end = now.replace(second=now.second // 10 * 10, microsecond=0)
        return analytics("live", end - timedelta(minutes=5), end, now)

    @app.get("/api/history")
    def history():
        try:
            start = timestamp(request.args["start"]) if request.args.get("start") else None
            end = timestamp(request.args["end"]) if request.args.get("end") else None
        except (ValueError, OverflowError):
            return jsonify(error="Enter a valid UTC date and time."), 400
        if start and end and start >= end:
            return jsonify(error="The start must be earlier than the end."), 400
        return analytics("history", start, end, datetime.now(timezone.utc))

    return app


if __name__ == "__main__":
    create_app().run(host="127.0.0.1", port=5000, use_reloader=False)
