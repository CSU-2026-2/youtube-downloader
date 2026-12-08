"use strict";

const $ = (id) => document.getElementById(id);
const TERMINAL = ["completed", "failed"];
const STATUS = { queued: "В очереди", processing: "Конвертация", completed: "Готово", failed: "Ошибка" };

let token = localStorage.getItem("ytmp3_token");
let pollTimer = null;

async function ensureToken(force) {
  if (token && !force) return token;
  const res = await fetch("/api/v1/auth/token", {
    method: "POST",
    headers: token ? { Authorization: "Bearer " + token } : {},
  });
  if (!res.ok) throw new Error("Не удалось получить токен");
  token = (await res.json()).token;
  localStorage.setItem("ytmp3_token", token);
  return token;
}

async function api(path, opts = {}, retried = false) {
  await ensureToken();
  const res = await fetch(path, {
    ...opts,
    headers: { ...(opts.headers || {}), Authorization: "Bearer " + token, "Content-Type": "application/json" },
  });
  if (res.status === 401 && !retried) {
    token = null;
    localStorage.removeItem("ytmp3_token");
    await ensureToken(true);
    return api(path, opts, true);
  }
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(errorText(res.status, body.error));
  return body;
}

function errorText(code, msg) {
  if (code === 429) return "Слишком много запросов, подождите немного.";
  if (code === 503) return "Сервис временно недоступен, попробуйте через минуту.";
  if (code === 400) return "Нужна ссылка на ролик YouTube.";
  return msg || "Что-то пошло не так.";
}

const ERRORS = {
  "video is private": "Ролик приватный.",
  "video is unavailable": "Ролик недоступен или удалён.",
  "video is age-restricted": "Ролик с возрастным ограничением.",
  "live streams are not supported": "Трансляции не поддерживаются.",
  "video has not been published yet": "Ролик ещё не опубликован.",
  "video is for channel members only": "Ролик только для спонсоров канала.",
  "video is not available in the server's region": "Ролик недоступен в регионе сервера.",
  "YouTube is rate limiting the server, try again later": "YouTube ограничил запросы, попробуйте позже.",
  "queue is unavailable, try again later": "Очередь недоступна, попробуйте позже.",
  "processing took too long": "Конвертация заняла слишком много времени.",
};

function jobError(msg) {
  if (!msg) return "Не удалось сконвертировать.";
  if (msg.startsWith("video is too long")) return "Ролик слишком длинный.";
  return ERRORS[msg] || "Не удалось сконвертировать.";
}

function fmtDuration(s) {
  if (!s) return "";
  const m = Math.floor(s / 60), r = String(s % 60).padStart(2, "0");
  return m >= 60 ? `${Math.floor(m / 60)}:${String(m % 60).padStart(2, "0")}:${r}` : `${m}:${r}`;
}

function fmtSize(b) {
  return b ? (b / 1048576).toFixed(1) + " МБ" : "";
}

function el(tag, attrs = {}, ...children) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") e.className = v;
    else if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
    else e.setAttribute(k, v);
  }
  for (const c of children) if (c !== null && c !== undefined) e.append(c);
  return e;
}

async function download(id, btn) {
  btn.disabled = true;
  try {
    const d = await api(`/api/v1/jobs/${encodeURIComponent(id)}/download`);
    window.location.href = d.url;
  } catch (e) {
    showError(e.message);
  } finally {
    btn.disabled = false;
  }
}

function renderCurrent(job) {
  const box = $("current");
  box.hidden = false;
  box.replaceChildren();
  const meta = [job.bitrate + " kbps", fmtDuration(job.duration_sec), fmtSize(job.size_bytes)].filter(Boolean).join(" · ");
  const info = el("div", { class: "info" },
    el("div", { class: "title" }, job.title || job.video_id),
    el("div", { class: "meta" }, job.status === "failed" ? jobError(job.error) : `${STATUS[job.status]} · ${meta}`),
  );
  if (!TERMINAL.includes(job.status)) {
    const bar = el("div", { class: "bar" }, el("div"));
    bar.firstChild.style.width = Math.max(job.progress, 3) + "%";
    info.append(bar);
  }
  if (job.stale) info.append(el("div", { class: "meta" }, "Нет связи с сервисом, показан последний известный статус."));
  box.append(el("img", { src: `https://i.ytimg.com/vi/${job.video_id}/mqdefault.jpg`, alt: "" }), info);
  if (job.status === "completed") {
    const btn = el("button", { class: "btn", type: "button" }, "Скачать MP3");
    btn.addEventListener("click", () => download(job.id, btn));
    box.append(btn);
  }
}

async function loadHistory() {
  try {
    const { jobs } = await api("/api/v1/jobs?limit=20");
    const list = $("history");
    list.replaceChildren();
    $("empty").hidden = jobs.length > 0;
    for (const j of jobs) {
      const li = el("li", { class: "card" },
        el("span", { class: "title" }, j.title || j.video_id),
        el("span", { class: "badge " + j.status }, STATUS[j.status] || j.status),
      );
      if (j.status === "completed") {
        const btn = el("button", { class: "btn secondary", type: "button" }, "Скачать");
        btn.addEventListener("click", () => download(j.id, btn));
        li.append(btn);
      }
      list.append(li);
    }
  } catch (e) {
    console.warn(e);
  }
}

function poll(id) {
  clearTimeout(pollTimer);
  let delay = 800;
  const tick = async () => {
    try {
      const job = await api(`/api/v1/jobs/${encodeURIComponent(id)}`);
      renderCurrent(job);
      if (TERMINAL.includes(job.status)) {
        loadHistory();
        return;
      }
      delay = 1000;
    } catch (e) {
      delay = Math.min(delay * 2, 10000);
    }
    pollTimer = setTimeout(tick, delay);
  };
  tick();
}

function showError(msg) {
  $("error").textContent = msg;
  $("error").hidden = !msg;
}

$("form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  showError("");
  const btn = $("submit");
  btn.disabled = true;
  try {
    const job = await api("/api/v1/jobs", {
      method: "POST",
      body: JSON.stringify({ url: $("url").value.trim(), bitrate: Number($("bitrate").value) }),
    });
    renderCurrent(job);
    if (TERMINAL.includes(job.status)) loadHistory();
    else poll(job.id);
  } catch (e) {
    showError(e.message);
  } finally {
    btn.disabled = false;
  }
});

loadHistory();
