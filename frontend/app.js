const BOOKING_API = "http://localhost:8001";
const ANALYTICS_API = "http://localhost:8002";

const TYPE_LABELS = {
  room: "Переговорная",
  workspace: "Рабочее место",
  equipment: "Оборудование"
};

const STATUS_LABELS = {
  confirmed: "Подтверждена",
  pending: "Ожидает",
  cancelled: "Отменена",
  expired: "Просрочена"
};

const EVENT_LABELS = {
  created: "Создана заявка",
  confirmed: "Подтверждена бронь",
  cancelled: "Отменена бронь",
  expired: "Истёк тайм-аут",
  conflict_rejected: "Конфликт слота"
};

let selectedResourceId = null;
let resourceChartInstance = null;
let hoursChartInstance = null;

function todayISO() {
  const d = new Date();
  const offset = d.getTimezoneOffset();
  const local = new Date(d.getTime() - offset * 60000);
  return local.toISOString().split("T")[0];
}

function showNotice(text, isError = false) {
  const box = document.getElementById("bookingNotice");
  box.textContent = text;
  box.className = "notice " + (isError ? "err" : "ok");
}

function switchTab(tab, btn) {
  document.querySelectorAll(".tab-btn").forEach(b => b.classList.remove("active"));
  btn.classList.add("active");

  document.getElementById("tab-booking").classList.toggle("hidden", tab !== "booking");
  document.getElementById("tab-my").classList.toggle("hidden", tab !== "my");
  document.getElementById("tab-analytics").classList.toggle("hidden", tab !== "analytics");

  if (tab === "my") loadBookings();
  if (tab === "analytics") loadAnalytics();
}

function initHourSelects() {
  const startSel = document.getElementById("startHour");
  const endSel = document.getElementById("endHour");
  startSel.innerHTML = "";
  endSel.innerHTML = "";

  for (let h = 9; h <= 19; h++) {
    startSel.add(new Option(`${String(h).padStart(2, "0")}:00`, h));
  }
  for (let h = 10; h <= 20; h++) {
    endSel.add(new Option(`${String(h).padStart(2, "0")}:00`, h));
  }
  startSel.value = "10";
  endSel.value = "11";
}

async function loadUsers() {
  const res = await fetch(`${BOOKING_API}/api/users`);
  const users = await res.json();
  const sel = document.getElementById("userSelect");
  sel.innerHTML = "";
  users.forEach(u => sel.add(new Option(`${u.full_name} (${u.department})`, u.user_id)));
}

async function loadResources() {
  const res = await fetch(`${BOOKING_API}/api/resources`);
  const resources = await res.json();
  const list = document.getElementById("resourcesList");
  list.innerHTML = "";

  resources.forEach((r, idx) => {
    if (!selectedResourceId && idx === 0) selectedResourceId = r.resource_id;
    const card = document.createElement("div");
    card.className = "resource-card" + (r.resource_id === selectedResourceId ? " selected" : "");
    card.onclick = () => {
      selectedResourceId = r.resource_id;
      loadResources();
      loadAvailability();
    };
    card.innerHTML = `
      <div class="resource-title">${r.name}</div>
      <div class="resource-meta">${TYPE_LABELS[r.resource_type] || r.resource_type} | ${r.location} | Мест: ${r.capacity}</div>
      <div class="resource-meta" style="margin-top:3px;">${r.description || ""}</div>
    `;
    list.appendChild(card);
  });

  if (selectedResourceId) loadAvailability();
}

async function loadAvailability() {
  if (!selectedResourceId) return;
  const date = document.getElementById("dateInput").value;
  const res = await fetch(`${BOOKING_API}/api/resources/${selectedResourceId}/availability?date=${date}`);
  const data = await res.json();

  document.getElementById("selectedResourceTitle").textContent =
    `${data.resource.name} — слоты на ${data.date}`;

  const grid = document.getElementById("slotsGrid");
  grid.innerHTML = "";

  data.slots.forEach(s => {
    const div = document.createElement("div");
    let cls = "slot-free";
    let stateText = "Свободно";
    if (!s.available) {
      cls = s.booking.status === "pending" ? "slot-pending" : "slot-busy";
      stateText = s.booking.status === "pending" ? `Ожидает (${s.booking.user_id})` : `Занято (${s.booking.user_id})`;
    }
    div.className = `slot-item ${cls}`;
    div.innerHTML = `<div style="font-weight:600;">${s.label}</div><div style="margin-top:3px; font-size:0.78rem;">${stateText}</div>`;
    grid.appendChild(div);
  });
}

async function createBooking() {
  const payload = {
    user_id: document.getElementById("userSelect").value,
    resource_id: selectedResourceId,
    date: document.getElementById("dateInput").value,
    start_hour: Number(document.getElementById("startHour").value),
    end_hour: Number(document.getElementById("endHour").value),
    purpose: document.getElementById("purposeInput").value.trim() || "Рабочая встреча",
    auto_confirm: !document.getElementById("requireConfirm").checked
  };

  if (payload.end_hour <= payload.start_hour) {
    showNotice("Время окончания должно быть больше времени начала.", true);
    return;
  }

  const res = await fetch(`${BOOKING_API}/api/bookings`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload)
  });

  const data = await res.json();
  if (!res.ok) {
    showNotice(`Ошибка (${res.status}): ${data.detail}`, true);
  } else {
    const statusText = STATUS_LABELS[data.status] || data.status;
    showNotice(`Создана заявка ${data.booking_id} (статус: ${statusText}).`);
  }
  await loadAvailability();
}

async function runConcurrencyTest() {
  const date = document.getElementById("dateInput").value;
  const startHour = Number(document.getElementById("startHour").value);
  const endHour = Number(document.getElementById("endHour").value);
  if (endHour <= startHour) {
    showNotice("Выберите корректный интервал для теста.", true);
    return;
  }

  showNotice("Отправка 10 одновременных запросов на один слот...");
  const requests = Array.from({ length: 10 }, (_, idx) =>
    fetch(`${BOOKING_API}/api/bookings`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        user_id: `u-test-${idx + 1}`,
        resource_id: selectedResourceId,
        date,
        start_hour: startHour,
        end_hour: endHour,
        purpose: `Конкурентная заявка #${idx + 1}`,
        auto_confirm: true
      })
    })
  );

  const responses = await Promise.all(requests);
  const okCount = responses.filter(r => r.status === 201).length;
  const conflictCount = responses.filter(r => r.status === 409).length;

  showNotice(
    `Тест конкуренции завершён: успешно создано = ${okCount}, отклонено (409 Conflict) = ${conflictCount}.`,
    okCount === 0
  );
  await loadAvailability();
}

async function loadBookings() {
  const status = document.getElementById("statusFilter").value;
  const url = status ? `${BOOKING_API}/api/bookings?status=${status}` : `${BOOKING_API}/api/bookings`;
  const res = await fetch(url);
  const items = await res.json();

  const tbody = document.getElementById("bookingsTableBody");
  tbody.innerHTML = "";

  items.forEach(b => {
    const tr = document.createElement("tr");
    const statusLabel = STATUS_LABELS[b.status] || b.status;
    let actions = "-";
    if (b.status === "pending") {
      actions = `
        <button class="btn btn-success btn-sm" onclick="confirmBooking('${b.booking_id}')">Подтвердить</button>
        <button class="btn btn-danger btn-sm" onclick="cancelBooking('${b.booking_id}')">Отменить</button>
      `;
    } else if (b.status === "confirmed") {
      actions = `<button class="btn btn-danger btn-sm" onclick="cancelBooking('${b.booking_id}')">Отменить</button>`;
    }

    tr.innerHTML = `
      <td><code>${b.booking_id}</code></td>
      <td>${b.user_id}</td>
      <td>${b.resource_id}</td>
      <td>${b.date} ${String(b.start_hour).padStart(2, "0")}:00–${String(b.end_hour).padStart(2, "0")}:00</td>
      <td>${b.purpose}</td>
      <td><span class="badge badge-${b.status}">${statusLabel}</span></td>
      <td>${actions}</td>
    `;
    tbody.appendChild(tr);
  });
}

async function confirmBooking(bookingId) {
  await fetch(`${BOOKING_API}/api/bookings/${bookingId}/confirm`, { method: "POST" });
  await loadBookings();
  await loadAvailability();
}

async function cancelBooking(bookingId) {
  await fetch(`${BOOKING_API}/api/bookings/${bookingId}/cancel`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ reason: "Отменено через веб-интерфейс" })
  });
  await loadBookings();
  await loadAvailability();
}

async function loadAnalytics() {
  const days = document.getElementById("analyticsDays").value;

  const [sumRes, resLoadRes, hoursRes, eventsRes] = await Promise.all([
    fetch(`${ANALYTICS_API}/api/analytics/summary?days=${days}`),
    fetch(`${ANALYTICS_API}/api/analytics/resource-load?days=${days}`),
    fetch(`${ANALYTICS_API}/api/analytics/popular-hours?days=${days}`),
    fetch(`${ANALYTICS_API}/api/analytics/recent-events?limit=15`)
  ]);

  const summary = await sumRes.json();
  const resourceLoad = await resLoadRes.json();
  const popularHours = await hoursRes.json();
  const recentEvents = await eventsRes.json();

  document.getElementById("kpiTotal").textContent = summary.total_requests;
  document.getElementById("kpiHours").textContent = `${summary.confirmed_hours} ч`;
  document.getElementById("kpiCancelRate").textContent = `${summary.cancel_and_expire_rate_pct}%`;
  document.getElementById("kpiConflicts").textContent = summary.conflict_count;

  if (resourceChartInstance) resourceChartInstance.destroy();
  resourceChartInstance = new Chart(document.getElementById("resourceChart"), {
    type: "bar",
    data: {
      labels: resourceLoad.map(r => r.name),
      datasets: [
        { label: "Занято (часов)", data: resourceLoad.map(r => r.booked_hours), backgroundColor: "#63b3ed" },
        { label: "Отмены", data: resourceLoad.map(r => r.cancelled_bookings), backgroundColor: "#fc8181" }
      ]
    },
    options: {
      plugins: { legend: { labels: { color: "#e2e8f0" } } },
      scales: {
        x: { ticks: { color: "#a0aec0" } },
        y: { ticks: { color: "#a0aec0" }, beginAtZero: true }
      }
    }
  });

  if (hoursChartInstance) hoursChartInstance.destroy();
  hoursChartInstance = new Chart(document.getElementById("hoursChart"), {
    type: "line",
    data: {
      labels: popularHours.map(h => h.hour),
      datasets: [
        {
          label: "Успешные брони",
          data: popularHours.map(h => h.bookings_count),
          borderColor: "#68d391",
          backgroundColor: "rgba(104, 211, 145, 0.2)",
          tension: 0.25
        },
        {
          label: "Конфликты",
          data: popularHours.map(h => h.conflicts_count),
          borderColor: "#f6ad55",
          tension: 0.25
        }
      ]
    },
    options: {
      plugins: { legend: { labels: { color: "#e2e8f0" } } },
      scales: {
        x: { ticks: { color: "#a0aec0" } },
        y: { ticks: { color: "#a0aec0" }, beginAtZero: true }
      }
    }
  });

  const tbody = document.getElementById("eventsTableBody");
  tbody.innerHTML = "";
  recentEvents.forEach(ev => {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${ev.event_time}</td>
      <td>${EVENT_LABELS[ev.event_type] || ev.event_type}</td>
      <td>${ev.resource_id}</td>
      <td>${ev.user_id}</td>
      <td>${ev.slot_start} (${ev.duration_minutes} мин)</td>
      <td>${ev.reason || "-"}</td>
    `;
    tbody.appendChild(tr);
  });
}

window.onload = async () => {
  document.getElementById("dateInput").value = todayISO();
  initHourSelects();
  await loadUsers();
  await loadResources();
};
