(() => {
  const appBase = document.querySelector('meta[name="drop-status-base"]')?.content || "";
  const apiUrl = (path) => `${appBase}${path}`;
  const form = document.querySelector("#run-form");
  const limitInput = document.querySelector("#max-domains");
  const ahrefsButton = document.querySelector("#ahrefs-button");
  const waybackButton = document.querySelector("#wayback-button");
  const deduplicateDomains = document.querySelector("#deduplicate-domains");
  const stopButton = document.querySelector("#stop-button");
  const connection = document.querySelector("#connection-state");
  const statusPill = document.querySelector("#run-status");
  const progressCaption = document.querySelector("#progress-caption");
  const progressCount = document.querySelector("#progress-count");
  const progressBar = document.querySelector(".progress-track");
  const progressFill = document.querySelector("#progress-fill");
  const resultsBody = document.querySelector("#results-body");
  const activityLog = document.querySelector("#activity-log");
  const updatedStat = document.querySelector("#stat-updated");
  const errorsStat = document.querySelector("#stat-errors");
  const modeStat = document.querySelector("#stat-mode");

  let activeTaskId = null;
  let eventSource = null;
  let resultCount = 0;

  function setStatus(status, label) {
    statusPill.dataset.status = status;
    statusPill.lastElementChild.textContent = label;
  }

  function setConnection(ready, label) {
    connection.dataset.state = ready ? "ready" : "error";
    connection.lastElementChild.textContent = label;
  }

  function log(message) {
    const empty = activityLog.querySelector(".log-empty");
    if (empty) empty.remove();
    const line = document.createElement("p");
    line.textContent = `${new Date().toLocaleTimeString("uk-UA", { hour: "2-digit", minute: "2-digit" })}  ${message}`;
    activityLog.append(line);
    activityLog.scrollTop = activityLog.scrollHeight;
  }

  function setCredential(name, ready) {
    const row = document.querySelector(`[data-config="${name}"]`);
    if (!row) return;
    row.dataset.ready = String(ready);
    row.querySelector(".credential-state").textContent = ready ? "Підключено" : "Не налаштовано";
  }

  async function checkHealth() {
    try {
      const response = await fetch(apiUrl("/api/health"), { headers: { Accept: "application/json" } });
      if (!response.ok) throw new Error(response.status === 503 ? "Не налаштований захист віддаленого доступу" : `HTTP ${response.status}`);
      const data = await response.json();
      setCredential("airtable", data.configured.airtable);
      setCredential("ahrefs", data.configured.ahrefs);
      setCredential("access_password", data.configured.access_password);
      const ready = data.configured.airtable && data.configured.ahrefs;
      setConnection(ready, ready ? "Підключення готові" : "Перевірте налаштування");
      limitInput.max = String(data.max_domains);
    } catch (error) {
      setConnection(false, error.message || "Помилка підключення");
      log(`Статус конфігурації: ${error.message || "помилка"}`);
    }
  }

  function setBusy(busy) {
    ahrefsButton.disabled = busy;
    waybackButton.disabled = busy;
    stopButton.disabled = !busy;
    limitInput.disabled = busy;
  }

  function updateProgress(data) {
    const total = Number(data.total || 0);
    const processed = Number(data.processed || 0);
    const percent = total ? Math.min(100, Math.round((processed / total) * 100)) : 0;
    progressCount.textContent = `${processed} / ${total}`;
    progressCaption.textContent = total ? "Обробка доменів" : "Завантаження записів";
    progressFill.style.width = `${percent}%`;
    progressBar.setAttribute("aria-valuenow", String(percent));
    updatedStat.textContent = String(data.updated ?? 0);
    errorsStat.textContent = String(data.errors ?? 0);
  }

  function addResult(data) {
    const empty = resultsBody.querySelector(".empty-row");
    if (empty) empty.remove();
    const row = document.createElement("tr");
    const metrics = data.metrics || {};
    const lastYear = metrics["Wayback Last Year"];
    const lastYearDisplay = Number(lastYear) > 0 ? lastYear : "—";
    const values = [
      data.domain || "—",
      metrics["Backlinks 1k+"] ?? "—",
      lastYearDisplay,
      metrics["Wayback Theme Count (est.)"] ?? "—",
      metrics["Casino/Adult History"] ?? "—",
    ];
    for (const value of values) {
      const cell = document.createElement("td");
      cell.textContent = String(value);
      row.append(cell);
    }
    const archiveState = document.createElement("td");
    archiveState.textContent = metrics["Wayback Status"] ?? "—";
    archiveState.title = metrics["Wayback Evidence"] || "No Wayback evidence available.";
    row.append(archiveState);
    const state = document.createElement("td");
    state.className = "row-state";
    if (data.issues?.length) {
      state.textContent = "Помилка";
      state.dataset.state = "error";
      state.title = data.issues.join("; ");
    } else if (data.mode === "preview") {
      state.textContent = "Preview";
      state.dataset.state = "preview";
    } else {
      state.textContent = "Записано";
    }
    row.append(state);
    resultsBody.prepend(row);
    resultCount += 1;
    while (resultsBody.children.length > 100) resultsBody.lastElementChild.remove();
    if (data.issues?.length) log(`${data.domain}: ${data.issues.join("; ")}`);
  }

  function finish(status) {
    if (eventSource) eventSource.close();
    eventSource = null;
    activeTaskId = null;
    setBusy(false);
    const labels = { done: "Завершено", partial: "Є помилки", error: "Помилка", stopped: "Зупинено" };
    setStatus(status, labels[status] || status);
    progressCaption.textContent = labels[status] || "Завершено";
  }

  function subscribe(taskId) {
    eventSource = new EventSource(apiUrl(`/api/events/${encodeURIComponent(taskId)}`));
    eventSource.addEventListener("log", (event) => {
      const data = JSON.parse(event.data);
      log(data.message || "");
    });
    eventSource.addEventListener("status", (event) => {
      const data = JSON.parse(event.data);
      const labels = { loading: "Завантаження", running: "В роботі", done: "Завершено", partial: "Є помилки", stopped: "Зупинено", error: "Помилка" };
      setStatus(data.status, labels[data.status] || data.status);
      if (["done", "partial", "stopped", "error"].includes(data.status)) finish(data.status);
    });
    eventSource.addEventListener("counts", (event) => updateProgress(JSON.parse(event.data)));
    eventSource.addEventListener("result", (event) => addResult(JSON.parse(event.data)));
    eventSource.addEventListener("error", (event) => {
      if (!event.data) return;
      const data = JSON.parse(event.data);
      log(data.message || "Помилка завдання");
      setStatus("error", "Помилка");
    });
    eventSource.addEventListener("done", () => {
      if (activeTaskId) finish("done");
    });
    eventSource.onerror = () => {
      if (eventSource?.readyState === EventSource.CLOSED && activeTaskId) {
        log("З’єднання з журналом завершено.");
      }
    };
  }

  async function startRun(scope) {
    if (!limitInput.reportValidity()) return;
    const apply = true;
    const maxDomains = Number(limitInput.value);
    const scopeLabel = scope === "ahrefs" ? "показники Ahrefs" : "перевірки Wayback";
    const writeNote = scope === "ahrefs"
      ? "Заповнені значення не змінюватимуться."
      : "Порожні поля заповняться, а результати зі статусом Partial будуть перераховані.";
    const dedupeNote = deduplicateDomains.checked
      ? " Перед цим будуть видалені лише дублікати без окремих даних."
      : "";
    if (apply && !window.confirm(`Записати ${scopeLabel} в Airtable для до ${maxDomains} доменів? ${writeNote}${dedupeNote}`)) return;

    resultsBody.replaceChildren();
    activityLog.replaceChildren();
    resultCount = 0;
    progressCount.textContent = "0 / 0";
    progressCaption.textContent = "Створення запуску";
    progressFill.style.width = "0%";
    progressBar.setAttribute("aria-valuenow", "0");
    updatedStat.textContent = "0";
    errorsStat.textContent = "0";
    modeStat.textContent = apply ? "ЗАПИС" : "PREVIEW";
    setBusy(true);
    setStatus("running", "Запуск");

    try {
      const response = await fetch(apiUrl("/api/run"), {
        method: "POST",
        headers: { "Content-Type": "application/json", Accept: "application/json" },
        body: JSON.stringify({ max_domains: maxDomains, apply, scope, deduplicate_domains: deduplicateDomains.checked }),
      });
      const data = await response.json();
      if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
      activeTaskId = data.task_id;
      log(`${scopeLabel}; ${apply ? "результати будуть записані в Airtable." : "preview без змін в Airtable."}`);
      subscribe(activeTaskId);
    } catch (error) {
      setBusy(false);
      setStatus("error", "Не запущено");
      progressCaption.textContent = error.message || "Не вдалося створити запуск";
      log(error.message || "Не вдалося створити запуск");
    }
  }

  ahrefsButton.addEventListener("click", () => startRun("ahrefs"));
  waybackButton.addEventListener("click", () => startRun("wayback_years"));
  form.addEventListener("submit", (event) => event.preventDefault());

  stopButton.addEventListener("click", async () => {
    if (!activeTaskId) return;
    stopButton.disabled = true;
    try {
      await fetch(apiUrl(`/api/stop/${encodeURIComponent(activeTaskId)}`), { method: "POST" });
      log("Запит на зупинку надіслано.");
    } catch (error) {
      log(`Не вдалося зупинити: ${error.message}`);
      stopButton.disabled = false;
    }
  });

  checkHealth();
})();