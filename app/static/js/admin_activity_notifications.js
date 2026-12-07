(function () {
  "use strict";

  const root = document.getElementById("ait-admin-notif-root");
  if (!root) return;

  const feedUrl = root.getAttribute("data-feed-url");
  const markReadUrl = root.getAttribute("data-mark-read-url");
  const adminActor = (root.getAttribute("data-admin-actor") || "").trim();
  const pollIntervalMs = Math.max(
    5000,
    parseInt(root.getAttribute("data-poll-interval") || "30000", 10) || 30000
  );
  const dismissMs = Math.max(
    2000,
    parseInt(root.getAttribute("data-dismiss-ms") || "6000", 10) || 6000
  );

  const toastHost = document.getElementById("ait-admin-notif-toasts");
  const bellWrapper = document.getElementById("ait-admin-notif-wrapper");
  const bellBtn = document.getElementById("ait-admin-notif-bell");
  const badgeEl = document.getElementById("ait-admin-notif-badge");
  const panelEl = document.getElementById("ait-admin-notif-panel");
  const listEl = document.getElementById("ait-admin-notif-list");
  const markReadBtn = document.getElementById("ait-admin-notif-mark-read");
  const closeBtn = document.getElementById("ait-admin-notif-close");

  const LS_PREFIX = "ait_admin_notif_";
  const LS_LEGACY_ALERTED_KEY = "ait_admin_notif_alerted_id";
  const LS_LEGACY_LAST_READ_KEY = "ait_admin_notif_last_read_id";
  const LS_SESSION_ENDED_KEY = "ait_admin_notif_session_ended";
  const LS_ALERTED_KEY = adminActor
    ? "ait_admin_notif_alerted_id:" + adminActor
    : LS_LEGACY_ALERTED_KEY;
  const LS_LAST_READ_KEY = adminActor
    ? "ait_admin_notif_last_read_id:" + adminActor
    : LS_LEGACY_LAST_READ_KEY;
  const CHANNEL_NAME = "ait_admin_activity_notif";

  const STYLE_BY_TYPE = {
    registration: {
      card: "bg-emerald-50 border-emerald-200 text-emerald-950",
      pill: "bg-emerald-100 text-emerald-800 border-emerald-200",
      dot: "bg-emerald-500",
    },
    login: {
      card: "bg-blue-50 border-blue-200 text-blue-950",
      pill: "bg-blue-100 text-blue-800 border-blue-200",
      dot: "bg-blue-500",
    },
    enrolment: {
      card: "bg-purple-50 border-purple-200 text-purple-950",
      pill: "bg-purple-100 text-purple-800 border-purple-200",
      dot: "bg-purple-500",
    },
  };

  let cursorId = 0;
  let latestId = 0;
  let lastReadId = 0;
  let unreadCount = 0;
  let recentEvents = [];
  let settings = { registration: true, login: true, enrolment: true, sound: false };
  let pollTimer = null;
  let inFlight = false;
  let lastPollAt = 0;
  let audioCtx = null;
  let audioBlocked = false;
  let bc = null;
  let terminated = false;
  let activeAbort = null;

  function clearAllNotifStorage(keepCurrentActor) {
    try {
      const toRemove = [];
      for (let i = 0; i < window.localStorage.length; i++) {
        const k = window.localStorage.key(i);
        if (!k || !k.startsWith(LS_PREFIX)) continue;
        if (
          keepCurrentActor &&
          adminActor &&
          (k === LS_ALERTED_KEY || k === LS_LAST_READ_KEY)
        ) {
          continue;
        }
        toRemove.push(k);
      }
      toRemove.forEach(function (k) {
        window.localStorage.removeItem(k);
      });
    } catch (_e) {
      // Ignore storage access failures
    }
  }

  function removeDomNodes() {
    if (toastHost) toastHost.innerHTML = "";
    if (listEl) listEl.innerHTML = "";
    if (badgeEl) {
      badgeEl.textContent = "0";
      badgeEl.classList.add("hidden");
    }
    if (panelEl) panelEl.classList.add("hidden");
    if (bellWrapper && bellWrapper.parentNode) {
      bellWrapper.parentNode.removeChild(bellWrapper);
    }
    if (root && root.parentNode) {
      root.parentNode.removeChild(root);
    }
  }

  function teardownNotifications(broadcastEnd) {
    if (terminated) return;
    terminated = true;
    stopPolling();
    if (activeAbort) {
      try {
        activeAbort.abort();
      } catch (_e) {
        // Ignore abort errors
      }
      activeAbort = null;
    }
    inFlight = false;
    cursorId = 0;
    latestId = 0;
    lastReadId = 0;
    unreadCount = 0;
    recentEvents = [];
    clearAllNotifStorage(false);
    if (broadcastEnd) {
      broadcast({ type: "session_ended", actor: adminActor });
      try {
        window.localStorage.setItem(LS_SESSION_ENDED_KEY, String(Date.now()));
        window.localStorage.removeItem(LS_SESSION_ENDED_KEY);
      } catch (_e) {
        // Ignore storage errors
      }
    }
    if (bc) {
      try {
        bc.close();
      } catch (_e) {
        // Ignore close errors
      }
      bc = null;
    }
    removeDomNodes();
  }

  if (!feedUrl || !adminActor) {
    teardownNotifications(false);
    return;
  }
  clearAllNotifStorage(true);

  function readLsInt(key) {
    try {
      const val = parseInt(window.localStorage.getItem(key) || "0", 10);
      return Number.isFinite(val) && val > 0 ? val : 0;
    } catch (_e) {
      return 0;
    }
  }

  function writeLsInt(key, val) {
    try {
      const current = readLsInt(key);
      if (val > current) {
        window.localStorage.setItem(key, String(val));
      }
    } catch (_e) {
      // Ignore storage quota/privacy mode failures
    }
  }

  function csrfToken() {
    const meta = document.querySelector('meta[name="csrf-token"]');
    return meta ? meta.getAttribute("content") || "" : "";
  }

  function formatLocalTime(isoStr, fallbackText) {
    if (!isoStr) return fallbackText || "";
    try {
      const d = new Date(isoStr);
      if (Number.isNaN(d.getTime())) return fallbackText || "";
      return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
    } catch (_e) {
      return fallbackText || "";
    }
  }

  function formatLocalDateTime(isoStr, fallbackText) {
    if (!isoStr) return fallbackText || "";
    try {
      const d = new Date(isoStr);
      if (Number.isNaN(d.getTime())) return fallbackText || "";
      return d.toLocaleString([], {
        day: "2-digit",
        month: "short",
        year: "numeric",
        hour: "2-digit",
        minute: "2-digit",
      });
    } catch (_e) {
      return fallbackText || "";
    }
  }

  function broadcast(message) {
    if (!bc) return;
    try {
      bc.postMessage(message);
    } catch (_e) {
      // Ignore broadcast errors
    }
  }

  function updateBadge(count) {
    unreadCount = Math.max(0, parseInt(count, 10) || 0);
    if (!badgeEl) return;
    if (unreadCount > 0) {
      badgeEl.textContent = unreadCount > 99 ? "99+" : String(unreadCount);
      badgeEl.classList.remove("hidden");
    } else {
      badgeEl.textContent = "0";
      badgeEl.classList.add("hidden");
    }
  }

  function playGentleTone() {
    if (!settings.sound || audioBlocked) return;
    try {
      const AudioContextCtor = window.AudioContext || window.webkitAudioContext;
      if (!AudioContextCtor) {
        audioBlocked = true;
        return;
      }
      if (!audioCtx) {
        audioCtx = new AudioContextCtor();
      }
      if (audioCtx.state === "suspended") {
        audioCtx.resume().catch(function () {
          audioBlocked = true;
        });
        if (audioCtx.state === "suspended") {
          audioBlocked = true;
          return;
        }
      }
      const now = audioCtx.currentTime;
      const osc = audioCtx.createOscillator();
      const gain = audioCtx.createGain();
      osc.type = "sine";
      osc.frequency.setValueAtTime(660, now);
      osc.frequency.exponentialRampToValueAtTime(880, now + 0.14);

      gain.gain.setValueAtTime(0.0001, now);
      gain.gain.exponentialRampToValueAtTime(0.04, now + 0.02);
      gain.gain.exponentialRampToValueAtTime(0.0001, now + 0.18);

      osc.connect(gain);
      gain.connect(audioCtx.destination);
      osc.start(now);
      osc.stop(now + 0.19);
    } catch (_e) {
      audioBlocked = true;
    }
  }

  // Unlock audio cleanly on first explicit user interaction if autoplay was blocked
  function unlockAudioOnce() {
    if (!audioBlocked) return;
    audioBlocked = false;
    if (audioCtx && audioCtx.state === "suspended") {
      audioCtx.resume().catch(function () {
        audioBlocked = true;
      });
    }
  }
  window.addEventListener("pointerdown", unlockAudioOnce, { passive: true });

  function showLiveToast(ev) {
    if (!toastHost) return;
    const style = STYLE_BY_TYPE[ev.event_type] || STYLE_BY_TYPE.login;

    const card = document.createElement("div");
    card.className =
      "pointer-events-auto rounded-xl border px-3.5 py-2.5 shadow-lg transition-all duration-300 opacity-0 translate-y-1 " +
      style.card;
    card.setAttribute("role", "status");
    card.setAttribute("data-ait-notif-toast", ev.event_type);
    card.setAttribute("data-event-id", String(ev.id));

    const topRow = document.createElement("div");
    topRow.className = "flex items-center justify-between gap-2";

    const labelWrap = document.createElement("div");
    labelWrap.className = "flex items-center gap-1.5 min-w-0";

    const dot = document.createElement("span");
    dot.className = "inline-block h-2 w-2 shrink-0 rounded-full " + style.dot;
    labelWrap.appendChild(dot);

    const labelEl = document.createElement("span");
    labelEl.className = "text-xs font-semibold tracking-tight truncate";
    labelEl.textContent = ev.event_label || "User Activity";
    labelWrap.appendChild(labelEl);

    const closeToastBtn = document.createElement("button");
    closeToastBtn.type = "button";
    closeToastBtn.className =
      "shrink-0 rounded px-1 text-sm leading-none opacity-60 hover:opacity-100 focus:outline-none";
    closeToastBtn.setAttribute("aria-label", "Dismiss notification");
    closeToastBtn.textContent = "\u00d7";

    topRow.appendChild(labelWrap);
    topRow.appendChild(closeToastBtn);
    card.appendChild(topRow);

    const nameEl = document.createElement("div");
    nameEl.className = "mt-1 text-sm font-medium leading-snug break-words";
    nameEl.textContent = ev.user_name || "AIT User";
    card.appendChild(nameEl);

    const metaParts = [];
    if (ev.programme_name) metaParts.push(ev.programme_name);
    if (ev.country_name) metaParts.push(ev.country_name);
    if (metaParts.length > 0) {
      const metaEl = document.createElement("div");
      metaEl.className = "mt-0.5 text-xs opacity-85 break-words";
      metaEl.textContent = metaParts.join(" \u2022 ");
      card.appendChild(metaEl);
    }

    const timeText = formatLocalTime(ev.created_at, ev.display_time);
    if (timeText) {
      const timeEl = document.createElement("div");
      timeEl.className = "mt-1 text-[11px] opacity-70";
      timeEl.textContent = timeText;
      card.appendChild(timeEl);
    }

    function removeCard() {
      if (!card.parentNode) return;
      card.classList.add("opacity-0", "translate-y-1");
      window.setTimeout(function () {
        if (card.parentNode) card.parentNode.removeChild(card);
      }, 260);
    }

    closeToastBtn.addEventListener("click", function (e) {
      e.stopPropagation();
      removeCard();
    });

    toastHost.appendChild(card);

    // Trigger subtle entrance transition without touching focus
    window.requestAnimationFrame(function () {
      card.classList.remove("opacity-0", "translate-y-1");
    });

    // Keep at most 4 stacked toasts on screen
    while (toastHost.children.length > 4) {
      toastHost.removeChild(toastHost.firstElementChild);
    }

    window.setTimeout(removeCard, dismissMs);
  }

  function renderPanelList() {
    if (!listEl) return;
    listEl.textContent = "";

    if (!recentEvents || recentEvents.length === 0) {
      const empty = document.createElement("div");
      empty.className = "px-4 py-6 text-center text-xs text-slate-500";
      empty.textContent = "No recent user activity recorded yet.";
      listEl.appendChild(empty);
      return;
    }

    recentEvents.forEach(function (ev) {
      const isRead = ev.is_read || (lastReadId > 0 && ev.id <= lastReadId);
      const style = STYLE_BY_TYPE[ev.event_type] || STYLE_BY_TYPE.login;

      const row = document.createElement("div");
      row.className =
        "px-4 py-3 text-left transition-colors " +
        (isRead ? "bg-white" : "bg-amber-50/45");
      row.setAttribute("data-activity-id", String(ev.id));
      row.setAttribute("data-read-state", isRead ? "read" : "unread");

      const header = document.createElement("div");
      header.className = "flex items-center justify-between gap-2";

      const pill = document.createElement("span");
      pill.className =
        "inline-flex items-center rounded-full border px-2 py-0.5 text-[11px] font-semibold " +
        style.pill;
      pill.textContent = ev.event_label || "User Activity";
      header.appendChild(pill);

      const statusBadge = document.createElement("span");
      statusBadge.className = isRead
        ? "text-[11px] font-medium text-slate-400"
        : "inline-flex items-center gap-1 text-[11px] font-semibold text-amber-700";
      if (!isRead) {
        const unreadDot = document.createElement("span");
        unreadDot.className = "inline-block h-1.5 w-1.5 rounded-full bg-amber-500";
        statusBadge.appendChild(unreadDot);
      }
      statusBadge.appendChild(document.createTextNode(isRead ? "Read" : "Unread"));
      header.appendChild(statusBadge);
      row.appendChild(header);

      const userEl = document.createElement("div");
      userEl.className = "mt-1.5 text-sm font-medium text-slate-900 break-words";
      userEl.textContent = ev.user_name || "AIT User";
      row.appendChild(userEl);

      const detailParts = [];
      if (ev.programme_name) detailParts.push(ev.programme_name);
      if (ev.country_name) detailParts.push(ev.country_name);
      if (detailParts.length > 0) {
        const detailsEl = document.createElement("div");
        detailsEl.className = "mt-0.5 text-xs text-slate-600 break-words";
        detailsEl.textContent = detailParts.join(" \u2022 ");
        row.appendChild(detailsEl);
      }

      const dtText = formatLocalDateTime(ev.created_at, ev.display_time);
      if (dtText) {
        const timeEl = document.createElement("div");
        timeEl.className = "mt-1 text-[11px] text-slate-400";
        timeEl.textContent = dtText;
        row.appendChild(timeEl);
      }

      listEl.appendChild(row);
    });
  }

  function mergeRecentEvents(incoming, prepend) {
    if (!Array.isArray(incoming) || incoming.length === 0) return;
    const byId = new Map();
    if (prepend) {
      incoming.forEach(function (ev) {
        byId.set(ev.id, ev);
      });
      recentEvents.forEach(function (ev) {
        if (!byId.has(ev.id)) byId.set(ev.id, ev);
      });
    } else {
      incoming.forEach(function (ev) {
        byId.set(ev.id, ev);
      });
    }
    recentEvents = Array.from(byId.values())
      .sort(function (a, b) {
        return b.id - a.id;
      })
      .slice(0, 25);
  }

  function applySettings(newSettings) {
    if (newSettings && typeof newSettings === "object") {
      settings = {
        registration: Boolean(newSettings.registration),
        login: Boolean(newSettings.login),
        enrolment: Boolean(newSettings.enrolment),
        sound: Boolean(newSettings.sound),
      };
    }
  }

  function isUnauthorizedResponse(resp) {
    if (!resp) return true;
    if (resp.type === "opaqueredirect" || resp.redirected) return true;
    if (resp.status === 401 || resp.status === 403) return true;
    const ctype = (resp.headers && resp.headers.get("content-type")) || "";
    if (resp.ok && ctype && ctype.toLowerCase().indexOf("application/json") === -1) {
      return true;
    }
    return false;
  }

  function makeFetchOptions(extra) {
    const opts = Object.assign(
      {
        credentials: "same-origin",
        cache: "no-store",
        redirect: "manual",
      },
      extra || {}
    );
    if ("AbortController" in window) {
      activeAbort = new AbortController();
      opts.signal = activeAbort.signal;
    }
    return opts;
  }

  function fetchInitial(refreshPanel) {
    if (terminated || !feedUrl || inFlight) return Promise.resolve();
    inFlight = true;
    lastPollAt = Date.now();
    return window
      .fetch(
        feedUrl + "?limit=25",
        makeFetchOptions({
          method: "GET",
          headers: { Accept: "application/json" },
        })
      )
      .then(function (resp) {
        if (terminated) return null;
        if (isUnauthorizedResponse(resp)) {
          teardownNotifications(true);
          return null;
        }
        if (!resp.ok) return null;
        return resp.json();
      })
      .then(function (data) {
        if (terminated || !data || typeof data !== "object") return;
        if (!data.admin_actor || String(data.admin_actor) !== adminActor) {
          teardownNotifications(true);
          return;
        }
        applySettings(data.settings);
        latestId = Math.max(latestId, parseInt(data.latest_id, 10) || 0);
        lastReadId = Math.max(lastReadId, parseInt(data.last_read_id, 10) || 0);
        if (cursorId === 0) {
          cursorId = latestId;
          // Seed cross-tab alerted cursor with existing history so offline events don't pop up
          writeLsInt(LS_ALERTED_KEY, latestId);
        } else {
          cursorId = Math.max(cursorId, latestId);
        }
        mergeRecentEvents(data.events || [], false);
        updateBadge(data.unread_count);
        if (refreshPanel || (panelEl && !panelEl.classList.contains("hidden"))) {
          renderPanelList();
        }
      })
      .catch(function () {
        // Silent failure: never disrupt administrator workflow
      })
      .finally(function () {
        inFlight = false;
        activeAbort = null;
      });
  }

  function pollIncremental() {
    if (terminated || !feedUrl || inFlight || document.hidden) return Promise.resolve();
    if (cursorId === 0 && latestId === 0 && lastPollAt === 0) {
      return fetchInitial(false);
    }
    inFlight = true;
    lastPollAt = Date.now();
    const url = feedUrl + "?after_id=" + encodeURIComponent(String(cursorId)) + "&limit=25";
    return window
      .fetch(
        url,
        makeFetchOptions({
          method: "GET",
          headers: { Accept: "application/json" },
        })
      )
      .then(function (resp) {
        if (terminated) return null;
        if (isUnauthorizedResponse(resp)) {
          teardownNotifications(true);
          return null;
        }
        if (!resp.ok) return null;
        return resp.json();
      })
      .then(function (data) {
        if (terminated || !data || typeof data !== "object") return;
        if (!data.admin_actor || String(data.admin_actor) !== adminActor) {
          teardownNotifications(true);
          return;
        }
        applySettings(data.settings);
        lastReadId = Math.max(lastReadId, parseInt(data.last_read_id, 10) || 0);
        latestId = Math.max(latestId, parseInt(data.latest_id, 10) || 0);

        const incoming = Array.isArray(data.events) ? data.events : [];
        let showedAnyPopup = false;

        if (incoming.length > 0) {
          mergeRecentEvents(incoming, true);

          const alreadyAlertedId = readLsInt(LS_ALERTED_KEY);
          let maxSeenInBatch = alreadyAlertedId;

          incoming.forEach(function (ev) {
            if (ev.id > cursorId) cursorId = ev.id;
            if (ev.id > alreadyAlertedId) {
              if (ev.id > maxSeenInBatch) maxSeenInBatch = ev.id;
              if (settings[ev.event_type]) {
                showLiveToast(ev);
                showedAnyPopup = true;
              }
            }
          });

          if (maxSeenInBatch > alreadyAlertedId) {
            writeLsInt(LS_ALERTED_KEY, maxSeenInBatch);
          }

          if (showedAnyPopup) {
            playGentleTone();
          }

          broadcast({
            type: "events_synced",
            actor: adminActor,
            latestId: Math.max(latestId, cursorId),
            unreadCount: data.unread_count,
          });
        }

        if (latestId > cursorId) cursorId = latestId;
        updateBadge(data.unread_count);
        if (panelEl && !panelEl.classList.contains("hidden")) {
          renderPanelList();
        }
      })
      .catch(function () {
        // Silent failure: never disrupt administrator workflow
      })
      .finally(function () {
        inFlight = false;
        activeAbort = null;
      });
  }

  function stopPolling() {
    if (pollTimer !== null) {
      window.clearInterval(pollTimer);
      pollTimer = null;
    }
  }

  function startPolling() {
    stopPolling();
    if (terminated || document.hidden) return;
    pollTimer = window.setInterval(function () {
      if (!terminated && !document.hidden) {
        pollIncremental();
      }
    }, pollIntervalMs);
  }

  function openPanel() {
    if (terminated || !panelEl || !bellBtn) return;
    panelEl.classList.remove("hidden");
    bellBtn.setAttribute("aria-expanded", "true");
    renderPanelList();
    fetchInitial(true);
  }

  function closePanel() {
    if (!panelEl || !bellBtn) return;
    panelEl.classList.add("hidden");
    bellBtn.setAttribute("aria-expanded", "false");
  }

  function markAllRead() {
    if (terminated || !markReadUrl) return;
    if (markReadBtn) markReadBtn.disabled = true;
    window
      .fetch(
        markReadUrl,
        makeFetchOptions({
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Accept: "application/json",
            "X-CSRFToken": csrfToken(),
          },
          body: JSON.stringify({ up_to_id: latestId || cursorId || null }),
        })
      )
      .then(function (resp) {
        if (terminated) return null;
        if (isUnauthorizedResponse(resp)) {
          teardownNotifications(true);
          return null;
        }
        if (!resp.ok) return null;
        return resp.json();
      })
      .then(function (data) {
        if (terminated || !data || !data.ok) return;
        lastReadId = Math.max(lastReadId, parseInt(data.last_read_id, 10) || 0);
        writeLsInt(LS_LAST_READ_KEY, lastReadId);
        recentEvents = recentEvents.map(function (ev) {
          return Object.assign({}, ev, { is_read: ev.id <= lastReadId });
        });
        updateBadge(data.unread_count || 0);
        renderPanelList();
        broadcast({
          type: "mark_read",
          actor: adminActor,
          lastReadId: lastReadId,
          unreadCount: data.unread_count || 0,
        });
      })
      .catch(function () {
        // Ignore network failure quietly
      })
      .finally(function () {
        if (markReadBtn) markReadBtn.disabled = false;
        activeAbort = null;
      });
  }

  // UI event bindings
  if (bellBtn) {
    bellBtn.addEventListener("click", function (e) {
      e.stopPropagation();
      if (panelEl && panelEl.classList.contains("hidden")) {
        openPanel();
      } else {
        closePanel();
      }
    });
  }

  if (closeBtn) {
    closeBtn.addEventListener("click", function (e) {
      e.stopPropagation();
      closePanel();
    });
  }

  if (markReadBtn) {
    markReadBtn.addEventListener("click", function (e) {
      e.stopPropagation();
      markAllRead();
    });
  }

  document.addEventListener("click", function (e) {
    if (
      panelEl &&
      !panelEl.classList.contains("hidden") &&
      bellWrapper &&
      !bellWrapper.contains(e.target)
    ) {
      closePanel();
    }
  });

  document.addEventListener("keydown", function (e) {
    if (e.key === "Escape" && panelEl && !panelEl.classList.contains("hidden")) {
      closePanel();
    }
  });

  // Tear down immediately if user submits Sign Out or switches account via Sign In
  document.addEventListener("submit", function (e) {
    const form = e && e.target;
    if (!form || !form.getAttribute) return;
    const action = (form.getAttribute("action") || window.location.pathname || "").toLowerCase();
    if (action.indexOf("/logout") !== -1 || action.indexOf("/login") !== -1) {
      teardownNotifications(true);
    }
  });

  // Visibility-aware polling pause/resume & immediate re-verification on tab switch / bfcache
  document.addEventListener("visibilitychange", function () {
    if (terminated) return;
    if (document.hidden) {
      stopPolling();
    } else {
      startPolling();
      if (Date.now() - lastPollAt >= 3000) {
        pollIncremental();
      }
    }
  });

  window.addEventListener("focus", function () {
    if (terminated || document.hidden) return;
    if (Date.now() - lastPollAt >= 3000) {
      pollIncremental();
    }
  });

  window.addEventListener("pageshow", function (e) {
    if (terminated) return;
    if (e && e.persisted) {
      closePanel();
      if (toastHost) toastHost.innerHTML = "";
      fetchInitial(false);
    }
  });

  // Cross-tab coordination via BroadcastChannel + storage fallback
  if ("BroadcastChannel" in window) {
    try {
      bc = new BroadcastChannel(CHANNEL_NAME);
      bc.onmessage = function (msg) {
        if (terminated) return;
        const payload = msg && msg.data;
        if (!payload || typeof payload !== "object") return;
        if (payload.type === "session_ended") {
          teardownNotifications(false);
          return;
        }
        if (payload.actor && String(payload.actor) !== adminActor) {
          teardownNotifications(false);
          return;
        }
        if (payload.type === "mark_read") {
          lastReadId = Math.max(lastReadId, parseInt(payload.lastReadId, 10) || 0);
          recentEvents = recentEvents.map(function (ev) {
            return Object.assign({}, ev, { is_read: ev.id <= lastReadId });
          });
          updateBadge(payload.unreadCount || 0);
          if (panelEl && !panelEl.classList.contains("hidden")) {
            renderPanelList();
          }
        } else if (payload.type === "events_synced") {
          const syncedLatest = parseInt(payload.latestId, 10) || 0;
          if (syncedLatest > cursorId) cursorId = syncedLatest;
          if (typeof payload.unreadCount === "number") {
            updateBadge(payload.unreadCount);
          }
        }
      };
    } catch (_e) {
      bc = null;
    }
  }

  window.addEventListener("storage", function (e) {
    if (terminated) return;
    if (e.key === LS_SESSION_ENDED_KEY) {
      teardownNotifications(false);
      return;
    }
    if (e.key === LS_LAST_READ_KEY) {
      const syncedRead = readLsInt(LS_LAST_READ_KEY);
      if (syncedRead > lastReadId) {
        lastReadId = syncedRead;
        recentEvents = recentEvents.map(function (ev) {
          return Object.assign({}, ev, { is_read: ev.id <= lastReadId });
        });
        if (panelEl && !panelEl.classList.contains("hidden")) {
          renderPanelList();
        }
      }
    }
  });

  // Expose minimal safe diagnostic handle
  window.AITAdminNotifications = {
    pollNow: pollIncremental,
    refresh: function () {
      return fetchInitial(true);
    },
    teardown: function () {
      teardownNotifications(false);
    },
  };

  // Boot once and start visibility-aware 30s polling
  fetchInitial(false).finally(function () {
    if (!terminated) {
      startPolling();
    }
  });
})();
