"use strict";

const $ = id => document.getElementById(id);
const root = document.documentElement;
const chartColors = { activity: "blue", human: "purple", bot: "mint" };

function readPalette() {
  const style = getComputedStyle(root);
  const names = [...Object.values(chartColors), "muted", "grid", "panel", "tooltip"];
  return Object.fromEntries(names.map(name => [name, style.getPropertyValue("--" + name).trim()]));
}

let palette = readPalette();
const number = new Intl.NumberFormat("en-US");
const percent = value => value == null ? "—" : value.toFixed(1) + "%";
const day = date => new Date(date).toLocaleDateString("en-GB", {
  timeZone: "Asia/Kolkata",
  day: "numeric",
  month: "short",
  year: "numeric"
});

const clock = date => new Date(date).toLocaleTimeString("en-GB", {
  timeZone: "Asia/Kolkata",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
  hourCycle: "h23"
});

const istInput = date => date
  ? new Date(Date.parse(date) + 19800000).toISOString().slice(0, 19)
  : "";

Chart.defaults.font.family = getComputedStyle(document.body).fontFamily;
Chart.defaults.plugins.tooltip.backgroundColor = () => palette.tooltip;
Chart.defaults.animation = false;
Chart.defaults.maintainAspectRatio = false;
Chart.defaults.plugins.legend.display = false;

function makeTrend(id, color, small = false) {
  return new Chart($(id), {
    type: "line",
    data: { datasets: [{
      label: "Events", data: [], fill: true, spanGaps: 10000,
      borderColor: () => palette[color], borderWidth: small ? 1.8 : 2.6,
      pointBackgroundColor: () => palette[color], pointRadius: 0, pointHoverRadius: 5,
      cubicInterpolationMode: "monotone",
      backgroundColor({chart}) {
        const area = chart.chartArea;
        if (!area) return "transparent";
        const fill = chart.ctx.createLinearGradient(0, area.top, 0, area.bottom);
        fill.addColorStop(0, palette[color] + "55");
        fill.addColorStop(1, palette[color] + "02");
        return fill;
      }
    }] },
    options: {
      events: small ? [] : ["mousemove", "mouseout", "click", "touchstart", "touchmove"],
      interaction: { intersect: false, mode: "nearest", axis: "x" },
      plugins: { tooltip: { callbacks: {
        title: items => day(items[0].parsed.x) + " · " + clock(items[0].parsed.x) + " IST"
      } } },
      scales: {
        x: {
          type: "linear", display: !small, bounds: "data",
          grid: { display: false }, border: { display: false },
          ticks: {
            color: () => palette.muted,
            padding: 9, maxRotation: 0, maxTicksLimit: 8,
            callback(value) {
              return this.max - this.min >= 86400000 ? day(value).slice(0, -5) : clock(value);
            }
          }
        },
        y: {
          display: !small, beginAtZero: !small,
          ticks: { color: () => palette.muted, padding: 10, maxTicksLimit: 6, precision: 0 },
          border: { display: false, dash: [4, 5] },
          grid: { color: () => palette.grid, drawTicks: false }
        }
      }
    }
  });
}

const line = makeTrend("line", chartColors.activity);
const trends = Object.fromEntries(Object.entries(chartColors).map(([key, color]) =>
  [key, makeTrend(key + "-trend", color, true)]
));
const donut = new Chart($("donut"), {
  type: "doughnut",
  data: {
    labels: ["Human", "Bot"],
    datasets: [{ data: [], backgroundColor: ({dataIndex}) => dataIndex === 0 ? palette.purple : palette.mint,
      borderColor: () => palette.panel, borderWidth: 3, borderRadius: 4 }]
  },
  options: { cutout: "74%", plugins: { tooltip: { callbacks: {
    label: item => " " + percent(item.parsed)
  } } } }
});

function labelThemeButton() {
  const next = root.dataset.theme === "dark" ? "light" : "dark";
  $("theme").title = "Switch to " + next + " theme";
  $("theme").setAttribute("aria-label", $("theme").title);
}

labelThemeButton();
$("theme").addEventListener("click", () => {
  root.dataset.theme = root.dataset.theme === "dark" ? "light" : "dark";
  try {
    localStorage.setItem("wikipedia-theme", root.dataset.theme);
  } catch { /* Keep switching available even when storage is blocked. */ }
  labelThemeButton();
  palette = readPalette();
  for (const chart of [line, donut, ...Object.values(trends)]) chart.update("none");
});

function updateTrend(chart, rows, field) {
  const points = rows.map(row => ({ x: Date.parse(row.start), y: row[field] }));
  const dataset = chart.data.datasets[0];
  dataset.data = points;
  // Keep isolated windows visible and leave gaps when Spark had no output.
  dataset.pointRadius = points.map(({x}, i) =>
    x - points[i - 1]?.x === 10000 || points[i + 1]?.x - x === 10000 ? 0 : 3);
  const axis = chart.options.scales.x;
  axis.min = points.length === 1 ? points[0].x - 10000 : undefined;
  axis.max = points.length === 1 ? points[0].x + 10000 : undefined;
  chart.update("none");
}

function rangeText(rows) {
  if (mode === "live") return "Last 5 minutes · IST";

  const first = filters.start
    ? filters.start + "+05:30"
    : rows[0]?.start;

  const last = filters.end
    ? filters.end + "+05:30"
    : rows.at(-1)?.end;

  if (!first && !last) return "All historical windows · IST";

  const start = first
    ? day(first) + " · " + clock(first)
    : "Beginning";

  const end = last
    ? (first && day(first) === day(last) ? "" : day(last) + " · ")
      + clock(last)
    : "Latest";

  return start + " – " + end + " IST";
}

function render({windows, summary}) {
  $("period").textContent = rangeText(windows);
  $("activity").textContent = $("ring-total").textContent = windows.length ? number.format(summary.total) : "—";
  for (const key of ["human", "bot"]) {
    $(key).textContent = $(key + "-share").textContent = percent(summary[key + "_pct"]);
    updateTrend(trends[key], windows.filter(row => row.total > 0), key + "_pct");
  }
  updateTrend(trends.activity, windows, "total");
  updateTrend(line, windows, "total");
  $("line-empty").hidden = windows.length > 0;
  $("line-empty").textContent = mode === "live"
    ? "No windows in the last 5 minutes. Check History for earlier activity."
    : "No committed windows in this date range.";
  $("ring-empty").hidden = summary.total > 0;
  $("ring-empty").textContent = "No events to display";
  donut.data.datasets[0].data = summary.total ? [summary.human_pct, summary.bot_pct] : [];
  donut.update("none");
}

let mode;
let filters = {};
let history;
let pending;
let countdownInterval;
let pipelineRequest;
let pipelinePoll;
let followStart = false;

function setCountdown(seconds) {
  clearInterval(countdownInterval);
  const timer = $("countdown");
  if (seconds === null) {
    timer.textContent = "--:--";
    timer.removeAttribute("datetime");
    return;
  }
  const end = performance.now() + seconds * 1000;
  function tick() {
    const remaining = Math.max(0, Math.ceil((end - performance.now()) / 1000));
    timer.textContent = [Math.floor(remaining / 60), remaining % 60]
      .map(value => String(value).padStart(2, "0")).join(":");
    timer.dateTime = "PT" + remaining + "S";
    if (!remaining) {
      clearInterval(countdownInterval);
      $("extend").disabled = true;
    }
  }
  if (seconds) countdownInterval = setInterval(tick, 1000);
  tick();
}

const controls = ["start", "stop", "extend"];
const messages = {
  Stopped: "Start a 60-second session once Spark is ready.",
  Starting: "Starting services and waiting for fresh Spark output…",
  Running: "Extend resets the countdown to 60 seconds.",
  Stopping: "Stopping managed containers…",
  Failed: "Check Docker and try again."
};

function renderPipeline({state, managed, remaining_seconds, containers, error}) {
  $("pipeline-loading").hidden = state !== "Starting";
  const external = !managed && Object.values(containers).some(
    status => !["created", "exited", "dead"].includes(status));
  const running = managed && state === "Running";
  $("status").textContent = "Pipeline " + state.toLowerCase();
  $("status").parentElement.className = "status " +
    (state === "Failed" ? "failed" : state === "Running" ? "active" : "idle");
  $("status").parentElement.title = Object.entries(containers)
    .map(([name, status]) => name + " " + status).join(", ");
  $("session-message").className = error ? "failed" : "";
  $("session-message").textContent = error || (external
    ? "Started outside the dashboard. Manage these containers manually."
    : messages[state]);
  $("start").disabled = managed || external || !["Stopped", "Failed"].includes(state);
  $("stop").disabled = !running && !(managed && state === "Failed");
  $("extend").disabled = !running || !remaining_seconds;
  setCountdown(running ? remaining_seconds : external ? null : state === "Stopping" ? 0 : 60);
  if (followStart && running) selectMode("live");
  if (state !== "Starting") followStart = false;
}

async function pipeline(action = "status") {
  const change = action !== "status";
  clearTimeout(pipelinePoll);
  pipelineRequest?.abort();
  const controller = new AbortController();
  pipelineRequest = controller;
  const timeout = setTimeout(() => controller.abort(), 45000);
  let delay = 5000;
  if (change) {
    controls.forEach(id => $(id).disabled = true);
      if (action === "start") {
        $("pipeline-loading").hidden = false;
        }
    $("session-message").textContent = "Sending request…";
  }
  try {
    const options = change ? {
      method: "POST", headers: {"Content-Type": "application/json"}, body: "{}"
    } : {};
    const response = await fetch("/api/pipeline/" + action, {...options, signal: controller.signal});
    const result = await response.json();
    if (pipelineRequest !== controller) return;
    if (!result.state) throw new Error(result.error);
    if (action === "start" && response.ok) followStart = true;
    renderPipeline(result);
    if (result.managed) delay = 1500;
  } catch {
    if (pipelineRequest !== controller) return;
    $("pipeline-loading").hidden = true;
    $("status").parentElement.className = "status failed";
    $("status").textContent = "Status unknown";
    $("session-message").textContent = "Cannot reach the pipeline controller. Retrying…";
    controls.forEach(id => $(id).disabled = true);
  } finally {
    clearTimeout(timeout);
    if (pipelineRequest === controller) {
      pipelineRequest = null;
      pipelinePoll = setTimeout(() => pipeline(), delay);
    }
  }
}

controls.forEach(id => $(id).onclick = () => pipeline(id));
pipeline();

async function getData(path, signal) {
  const response = await fetch(path, {signal});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || "Analytics unavailable.");
  return data;
}

async function refresh() {
  if (pending) return;
  const controller = new AbortController();
  pending = controller;
  const timeout = setTimeout(() => controller.abort(), 15000);
  try {
    const live = await getData("/api/live", controller.signal);
    if (!mode) mode = live.available_windows && !live.recent_output ? "history" : "live";
    if (mode === "history") {
      // An immutable window is never revised. Fetch history again only on new data or filters.
      if (history?.available_windows !== live.available_windows ||
          history?.latest_window_end !== live.latest_window_end) {
        const params = new URLSearchParams();

        if (filters.start) {
          params.set("start", filters.start + "+05:30");
        }

        if (filters.end) {
          params.set("end", filters.end + "+05:30");
        }

        history = await getData("/api/history?" + params, controller.signal);
        render(history);
      }
    } else {
      render(live);
    }
    for (const id of ["live", "history"]) $(id).setAttribute("aria-pressed", mode === id);
    $("updated").textContent = clock(live.updated_at) + " IST";
    $("updated").dateTime = live.updated_at;
    $("error").hidden = true;
  } catch (error) {
    if (pending !== controller) return;
    $("error").hidden = false;
    $("error").textContent = "Could not refresh analytics. Retrying automatically.";
    if (!$("updated").dateTime) {
      $("period").textContent = "Waiting for the dashboard API";
      $("line-empty").textContent = $("ring-empty").textContent = "Data unavailable";
    }
    console.error(error);
  } finally {
    clearTimeout(timeout);
    if (pending === controller) pending = null;
  }
}

function showFilters(open) {
  $("filters").hidden = !open;
  $("range").setAttribute("aria-expanded", open);
  if (open) {
    $("from").value = filters.start || istInput(history?.windows[0]?.start);
    $("until").value = filters.end || istInput(history?.windows.at(-1)?.end);
    $("validation").textContent = "";
    $("from").focus();
  }
}

function selectMode(next, range = filters) {
  showFilters(false);
  pending?.abort();
  pending = null;
  history = null;
  mode = next;
  filters = range;
  refresh();
}

$("live").onclick = () => selectMode("live");
$("history").onclick = () => selectMode("history");
$("range").onclick = () => showFilters($("filters").hidden);
$("reset").onclick = () => selectMode("history", {});
$("filters").onsubmit = event => {
  event.preventDefault();
  const start = $("from").value;
  const end = $("until").value;
  if (start && end && start >= end) {
    $("validation").textContent = "The start must be earlier than the end.";
    return;
  }
  selectMode("history", {start, end});
};
document.addEventListener("keydown", event => {
  if (event.key === "Escape" && !$("filters").hidden) {
    showFilters(false);
    $("range").focus();
  }
});
document.addEventListener("click", event => {
  if (!event.target.closest(".tools")) showFilters(false);
});

refresh();
setInterval(refresh, 5000);
