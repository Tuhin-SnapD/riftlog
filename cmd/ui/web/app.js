(() => {
  "use strict";

  const state = {
    services: [],
    selectedService: "riftlog",
    snap: null,
    events: [],
    lastSeq: 0,
    pauseStream: false,
    selectedEvSeq: null,
    autoTimer: null,
    autoCounter: 1,
    txnOps: [
      ["w", 1, 10],
      ["r", 1, null],
      ["w", 2, 20],
    ],
    results: [],
    hasDocSvg: false,
    activeWorkload: null,
    activeEvvTab: "svg",
    activeNodeLog: null,
    nodeCoords: {},
    packets: [], // live animated dots
    animRunning: false,
  };

  const $ = (id) => document.getElementById(id);

  // ---------- Helpers ----------
  function esc(s) {
    return String(s ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function normPair(a, b) {
    return a > b ? `${b}|${a}` : `${a}|${b}`;
  }

  function msgColor(type, status) {
    if (status === "partitioned" || status === "dropped" || status === "error") return "#f87171";
    if (!type) return "#8b9bb4";
    if (type.startsWith("read") || type.startsWith("cas") || type.startsWith("write") || type === "error") return "#38bdf8";
    if (type === "sync" || type === "sync_ok" || type === "gossip" || type === "gossip_ok" || type === "gc_merge" || type === "gc_merge_ok") return "#a78bfa";
    if (type === "append" || type === "append_ok" || type === "send" || type === "send_ok" || type === "broadcast" || type === "add" || type === "txn" || type === "txn_ok") return "#34d399";
    return "#94a3b8";
  }

  async function api(path, opts = {}) {
    const res = await fetch(path, {
      headers: { "Content-Type": "application/json" },
      ...opts,
    });
    return res.json();
  }

  function pretty(obj) {
    return JSON.stringify(obj, null, 2);
  }

  function setRpcResult(data, metaText = "") {
    $("rpc-meta").textContent = metaText;
    $("rpc-result").textContent = typeof data === "string" ? data : pretty(data);
  }

  function currentServiceInfo() {
    return state.services.find((s) => s.id === (state.snap?.running ? state.snap.service : state.selectedService))
      || state.services.find((s) => s.id === state.selectedService)
      || null;
  }

  // ---------- Tabs ----------
  document.querySelectorAll(".tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".tab").forEach((b) => b.classList.remove("active"));
      document.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
      btn.classList.add("active");
      $(`tab-${btn.dataset.tab}`).classList.add("active");
      if (btn.dataset.tab === "evidence") loadEvidence();
    });
  });

  // ---------- Boot ----------
  async function init() {
    const data = await api("/api/services");
    state.services = data.services || [];
    renderServicePills();
    syncServiceControls();
    connectSSE();
    loadEvidence();
  }

  function renderServicePills() {
    const el = $("service-pills");
    el.innerHTML = state.services
      .map((s) => {
        const active = s.id === state.selectedService ? "active" : "";
        const dis = !s.available ? "disabled" : "";
        return `<button class="svc-pill ${active} ${dis}" data-svc="${esc(s.id)}" title="${esc(s.summary)}">${esc(s.name)}</button>`;
      })
      .join("");
    el.querySelectorAll(".svc-pill").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const svc = state.services.find((s) => s.id === btn.dataset.svc);
        if (!svc || !svc.available) return;
        state.selectedService = svc.id;
        renderServicePills();
        syncServiceControls();
        await startCluster();
      });
    });
  }

  function syncServiceControls() {
    const svc = state.services.find((s) => s.id === state.selectedService);
    if (!svc) return;
    const sel = $("node-count");
    sel.innerHTML = "";
    for (let n = svc.minNodes; n <= svc.maxNodes; n++) {
      const opt = document.createElement("option");
      opt.value = n;
      opt.textContent = n;
      if (n === svc.defaultNodes) opt.selected = true;
      sel.appendChild(opt);
    }
    $("topo-wrap").hidden = !svc.hasTopology;
    $("service-banner").innerHTML = `
      <div><strong>${esc(svc.name)}</strong><span>${esc(svc.summary)}</span></div>
      <div class="mono muted" style="font-size:11.5px">${svc.available ? esc(svc.binaryPath) : "binary missing"}</div>
    `;
  }

  async function startCluster() {
    stopAutoTraffic();
    const svc = state.services.find((s) => s.id === state.selectedService);
    if (!svc) return;
    const cfg = {
      service: svc.id,
      nodeCount: Number($("node-count").value || svc.defaultNodes),
      topology: svc.hasTopology ? $("topology-select").value : "full",
    };
    state.events = [];
    state.lastSeq = 0;
    state.selectedEvSeq = null;
    $("ev-detail").hidden = true;
    const snap = await api("/api/cluster/start", { method: "POST", body: JSON.stringify(cfg) });
    if (snap.error) {
      setRpcResult(snap.error, "start failed");
      return;
    }
    applySnapshot(snap);
    renderRPCPanel(true);
    setRpcResult(`Started ${cfg.service} cluster with ${cfg.nodeCount} node(s).`, "ready");
  }

  async function stopCluster() {
    stopAutoTraffic();
    const snap = await api("/api/cluster/stop", { method: "POST" });
    applySnapshot(snap);
  }

  $("btn-start").addEventListener("click", startCluster);
  $("btn-stop").addEventListener("click", stopCluster);

  // ---------- SSE ----------
  function connectSSE() {
    const es = new EventSource("/api/stream");
    const pill = $("sse-pill");
    es.onopen = () => {
      pill.className = "pill pill-ok";
      pill.innerHTML = `<span class="dot"></span>Live Stream`;
    };
    es.onerror = () => {
      pill.className = "pill pill-bad";
      pill.innerHTML = `<span class="dot"></span>Reconnecting…`;
    };
    es.addEventListener("snapshot", (e) => {
      const snap = JSON.parse(e.data);
      const svcChanged = !state.snap || state.snap.service !== snap.service;
      if (snap.service && snap.running && state.selectedService !== snap.service && !state.snap) {
        state.selectedService = snap.service;
        renderServicePills();
        syncServiceControls();
      }
      applySnapshot(snap);
      if (svcChanged) renderRPCPanel(true);
    });
    es.addEventListener("event", (e) => {
      const ev = JSON.parse(e.data);
      if (ev.seq <= state.lastSeq) return;
      state.lastSeq = ev.seq;
      spawnPacket(ev);
      if (!state.pauseStream) {
        state.events.push(ev);
        if (state.events.length > 400) state.events.splice(0, state.events.length - 400);
        renderEventsThrottled();
      }
    });
  }

  function applySnapshot(snap) {
    state.snap = snap;
    if (Array.isArray(snap.events) && snap.events.length > 0 && state.events.length === 0) {
      state.events = snap.events.slice(-400);
      state.lastSeq = state.events[state.events.length - 1].seq;
    } else if (Array.isArray(snap.events) && snap.events.length === 0) {
      state.events = [];
      state.lastSeq = 0;
    }
    renderKPIs();
    renderTopology();
    renderIsolateButtons();
    renderStateMatrix();
    renderLinKV();
    renderEvents();
    renderSpacetime();

    // sync fault sliders only when user isn't dragging
    if (snap.faults) {
      if (document.activeElement !== $("lat-slider")) {
        $("lat-slider").value = snap.faults.latencyMs || 0;
        $("lat-val").textContent = `${snap.faults.latencyMs || 0}ms`;
      }
      if (document.activeElement !== $("drop-slider")) {
        $("drop-slider").value = snap.faults.dropPct || 0;
        $("drop-val").textContent = `${snap.faults.dropPct || 0}%`;
      }
    }
  }

  function renderKPIs() {
    const s = state.snap;
    if (!s) return;
    $("kpi-status").textContent = s.running ? `${s.service} (${s.nodes.length})` : "Stopped";
    $("kpi-status").className = "kpi-value " + (s.running ? "text-emerald" : "muted");
    $("kpi-total").textContent = s.stats.total;
    $("kpi-delivered").textContent = s.stats.delivered;
    $("kpi-dropped").textContent = s.stats.partitioned + s.stats.dropped;
    $("kpi-parts").textContent = (s.partitions || []).length;
    $("kpi-linkv-wrap").hidden = !s.usesLinKV;
    $("linkv-card").hidden = !s.usesLinKV;
    if (s.usesLinKV) {
      $("kpi-linkv").textContent = `${s.linKVStats.casOk} / ${s.linKVStats.casFail}`;
    }
  }

  // ---------- Nemesis ----------
  $("btn-split").addEventListener("click", async () => {
    const snap = await api("/api/cluster/partition", { method: "POST", body: JSON.stringify({ action: "split" }) });
    applySnapshot(snap);
  });
  $("btn-heal").addEventListener("click", async () => {
    const snap = await api("/api/cluster/partition", { method: "POST", body: JSON.stringify({ action: "heal" }) });
    applySnapshot(snap);
  });
  $("lat-slider").addEventListener("input", (e) => {
    $("lat-val").textContent = `${e.target.value}ms`;
  });
  $("lat-slider").addEventListener("change", pushFaults);
  $("drop-slider").addEventListener("input", (e) => {
    $("drop-val").textContent = `${e.target.value}%`;
  });
  $("drop-slider").addEventListener("change", pushFaults);

  async function pushFaults() {
    await api("/api/cluster/faults", {
      method: "POST",
      body: JSON.stringify({
        latencyMs: Number($("lat-slider").value),
        dropPct: Number($("drop-slider").value),
      }),
    });
  }

  function renderIsolateButtons() {
    const el = $("isolate-buttons");
    const nodes = state.snap?.nodes || [];
    const html = nodes
      .map((n) => `<button class="btn btn-ghost btn-sm" data-iso="${esc(n.id)}" title="Isolate ${esc(n.id)} from all peers & lin-kv">Isolate ${esc(n.id)}</button>`)
      .join("");
    if (el.dataset.sig === html) return;
    el.dataset.sig = html;
    el.innerHTML = html;
    el.querySelectorAll("[data-iso]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const snap = await api("/api/cluster/partition", {
          method: "POST",
          body: JSON.stringify({ action: "isolate", node: btn.dataset.iso }),
        });
        applySnapshot(snap);
      });
    });
  }

  // ---------- Interactive Topology SVG + Packet Animations ----------
  function computeCoords(snap) {
    const coords = {};
    const nodes = snap.nodes || [];
    const W = 760, H = 360;
    const cx = snap.usesLinKV ? 330 : 380;
    const cy = 185;
    const n = nodes.length;
    if (n === 1) {
      coords[nodes[0].id] = { x: cx, y: cy };
    } else if (n === 2) {
      coords[nodes[0].id] = { x: cx - 120, y: cy };
      coords[nodes[1].id] = { x: cx + 120, y: cy };
    } else if (n === 3) {
      coords[nodes[0].id] = { x: cx, y: 74 };
      coords[nodes[1].id] = { x: cx - 140, y: 266 };
      coords[nodes[2].id] = { x: cx + 140, y: 266 };
    } else {
      const rx = snap.usesLinKV ? 175 : 220;
      const ry = 122;
      nodes.forEach((nd, i) => {
        const a = -Math.PI / 2 + (i * 2 * Math.PI) / n;
        coords[nd.id] = { x: Math.round(cx + rx * Math.cos(a)), y: Math.round(cy + ry * Math.sin(a)) };
      });
    }
    if (snap.usesLinKV) {
      coords["lin-kv"] = { x: 645, y: 185 };
    }
    coords["c1"] = { x: 76, y: 185 };
    return coords;
  }

  function renderTopology() {
    const svg = $("topo-svg");
    const snap = state.snap;
    if (!snap || !snap.running || snap.nodes.length === 0) {
      svg.innerHTML = `<text x="380" y="185" text-anchor="middle" fill="#8b9bb4" font-size="14">Cluster stopped — choose a service and click Restart Cluster</text>`;
      return;
    }
    const coords = computeCoords(snap);
    state.nodeCoords = coords;
    const partSet = new Set(snap.partitions || []);
    const nodeIds = snap.nodes.map((n) => n.id);

    // Collect clickable links
    const links = [];
    const seen = new Set();
    const addLink = (a, b, isTopo = true, isLinKV = false) => {
      const k = normPair(a, b);
      if (seen.has(k)) return;
      seen.add(k);
      links.push({ a, b, k, partitioned: partSet.has(k), isTopo, isLinKV });
    };
    if (snap.service === "broadcast") {
      for (const a of nodeIds) {
        for (const b of snap.topoEdges?.[a] || []) addLink(a, b, true, false);
      }
      // also show partitioned non-topo edges if user created any
      for (const p of partSet) {
        const [a, b] = p.split("|");
        if (coords[a] && coords[b]) addLink(a, b, false, a === "lin-kv" || b === "lin-kv");
      }
    } else {
      for (let i = 0; i < nodeIds.length; i++) {
        for (let j = i + 1; j < nodeIds.length; j++) addLink(nodeIds[i], nodeIds[j], true, false);
      }
    }
    if (snap.usesLinKV) {
      for (const a of nodeIds) addLink(a, "lin-kv", true, true);
    }

    const edgeSVG = links
      .map((l) => {
        const pa = coords[l.a], pb = coords[l.b];
        if (!pa || !pb) return "";
        const stroke = l.partitioned
          ? "#f87171"
          : l.isLinKV
            ? "rgba(56,189,248,0.34)"
            : "rgba(139,155,180,0.32)";
        const dash = l.partitioned ? 'stroke-dasharray="7 6"' : l.isLinKV ? 'stroke-dasharray="3 4"' : "";
        const sw = l.partitioned ? 2.5 : 1.75;
        const mx = (pa.x + pb.x) / 2, my = (pa.y + pb.y) / 2;
        return `
          <g class="edge-wrap">
            <line class="edge-hit" x1="${pa.x}" y1="${pa.y}" x2="${pb.x}" y2="${pb.y}" data-a="${esc(l.a)}" data-b="${esc(l.b)}" data-part="${l.partitioned ? "1" : "0"}"></line>
            <line class="edge-line" x1="${pa.x}" y1="${pa.y}" x2="${pb.x}" y2="${pb.y}" stroke="${stroke}" stroke-width="${sw}" ${dash}></line>
            ${l.partitioned ? `<g transform="translate(${mx},${my})"><circle r="10" fill="#1b1116" stroke="#f87171" stroke-width="1.5"></circle><path d="M-4,-4 L4,4 M4,-4 L-4,4" stroke="#f87171" stroke-width="1.8" stroke-linecap="round"></path></g>` : ""}
          </g>`;
      })
      .join("");

    // Subtle client indicator lines
    const cPos = coords["c1"];
    const clientLine = nodeIds[0]
      ? `<line x1="${cPos.x + 26}" y1="${cPos.y}" x2="${coords[nodeIds[0]].x}" y2="${coords[nodeIds[0]].y}" stroke="rgba(148,163,184,0.12)" stroke-dasharray="2 4" />`
      : "";

    const nodesSVG = snap.nodes
      .map((nd) => {
        const p = coords[nd.id];
        const summary = nodeMiniSummary(snap, nd);
        const isolated = partSet.size > 0 &&
          snap.nodes.filter((o) => o.id !== nd.id).every((o) => partSet.has(normPair(nd.id, o.id)));
        const stroke = !nd.alive ? "#f87171" : isolated ? "#fbbf24" : "#34d399";
        return `
          <g class="node-group" transform="translate(${p.x},${p.y})">
            <rect x="-46" y="-29" width="92" height="58" rx="11" fill="#131c2e" stroke="${stroke}" stroke-width="2"></rect>
            <circle cx="-31" cy="-14" r="4" fill="${nd.alive ? "#34d399" : "#f87171"}"></circle>
            <text x="-21" y="-10" fill="#e6edf7" font-family="ui-monospace,monospace" font-size="13" font-weight="700">${esc(nd.id)}</text>
            <text x="0" y="9" text-anchor="middle" fill="#a7f3d0" font-family="ui-monospace,monospace" font-size="10.5">${esc(summary)}</text>
            <text x="0" y="22" text-anchor="middle" fill="#6f82a3" font-family="ui-monospace,monospace" font-size="9.5">tx:${nd.sentCount} rx:${nd.recvCount}</text>
          </g>`;
      })
      .join("");

    const linKVSVG = snap.usesLinKV
      ? `<g transform="translate(${coords["lin-kv"].x},${coords["lin-kv"].y})">
           <rect x="-56" y="-42" width="112" height="84" rx="12" fill="#0d2233" stroke="#38bdf8" stroke-width="2"></rect>
           <text x="0" y="-14" text-anchor="middle" fill="#38bdf8" font-family="ui-monospace,monospace" font-size="13" font-weight="700">lin-kv</text>
           <text x="0" y="4" text-anchor="middle" fill="#bae6fd" font-family="ui-monospace,monospace" font-size="10">linearizable</text>
           <text x="0" y="20" text-anchor="middle" fill="#7dd3fc" font-family="ui-monospace,monospace" font-size="10">r:${snap.linKVStats.reads} cas:${snap.linKVStats.casOk}/${snap.linKVStats.casFail}</text>
           <text x="0" y="33" text-anchor="middle" fill="#5e9ec4" font-family="ui-monospace,monospace" font-size="9.5">${Object.keys(snap.linKV || {}).length} keys</text>
         </g>`
      : "";

    const clientSVG = `
      <g transform="translate(${cPos.x},${cPos.y})">
        <rect x="-28" y="-22" width="56" height="44" rx="9" fill="#182235" stroke="#64748b" stroke-width="1.5"></rect>
        <text x="0" y="-2" text-anchor="middle" fill="#e6edf7" font-family="ui-monospace,monospace" font-size="12" font-weight="700">c1</text>
        <text x="0" y="13" text-anchor="middle" fill="#94a3b8" font-size="9.5">client</text>
      </g>`;

    svg.innerHTML = `${clientLine}${edgeSVG}<g id="packet-layer"></g>${clientSVG}${linKVSVG}${nodesSVG}`;

    svg.querySelectorAll(".edge-hit").forEach((el) => {
      el.addEventListener("click", async () => {
        const snap2 = await api("/api/cluster/partition", {
          method: "POST",
          body: JSON.stringify({
            action: "link",
            a: el.dataset.a,
            b: el.dataset.b,
            partitioned: el.dataset.part !== "1",
          }),
        });
        applySnapshot(snap2);
      });
    });
  }

  function nodeMiniSummary(snap, nd) {
    switch (snap.service) {
      case "riftlog":
      case "kafka": {
        let total = 0;
        for (const m of Object.values(nd.logs || {})) total += Object.keys(m).length;
        return `${total} entries`;
      }
      case "broadcast":
        return `${(nd.messages || []).length} msgs`;
      case "gcounter":
        return `sum = ${nd.counterSum || 0}`;
      case "txnkv":
        return nd.txnRetries ? `retry:${nd.txnRetries}` : "cached";
      case "uniqid":
        return `${nd.genCount || 0} IDs`;
      default:
        return "ready";
    }
  }

  function spawnPacket(ev) {
    const a = state.nodeCoords[ev.src];
    const b = state.nodeCoords[ev.dest];
    if (!a || !b) return;
    if (state.packets.length > 48) state.packets.shift();
    state.packets.push({
      ax: a.x, ay: a.y, bx: b.x, by: b.y,
      color: msgColor(ev.type, ev.status),
      fail: ev.status === "partitioned" || ev.status === "dropped",
      t0: performance.now(),
      dur: ev.status === "partitioned" ? 380 : 460,
    });
    if (!state.animRunning) {
      state.animRunning = true;
      requestAnimationFrame(tickPackets);
    }
  }

  function tickPackets(now) {
    const layer = document.getElementById("packet-layer");
    const alive = [];
    let html = "";
    for (const p of state.packets) {
      const u = (now - p.t0) / p.dur;
      if (u >= 1) continue;
      alive.push(p);
      const frac = p.fail ? Math.min(u, 0.45) : u;
      const x = p.ax + (p.bx - p.ax) * frac;
      const y = p.ay + (p.by - p.ay) * frac;
      const op = p.fail && u > 0.45 ? Math.max(0, 1 - (u - 0.45) / 0.55) : 1;
      html += `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${p.fail ? 5.2 : 4.2}" fill="${p.color}" opacity="${op.toFixed(2)}"></circle>`;
    }
    state.packets = alive;
    if (layer) layer.innerHTML = html;
    if (alive.length > 0) {
      requestAnimationFrame(tickPackets);
    } else {
      state.animRunning = false;
    }
  }

  // ---------- Per-node State Matrix ----------
  function renderStateMatrix() {
    const snap = state.snap;
    const el = $("state-matrix");
    const actions = $("state-actions");
    if (!snap || !snap.running) {
      el.innerHTML = `<div class="empty-state">Cluster is stopped.</div>`;
      actions.innerHTML = "";
      return;
    }

    if (snap.service === "riftlog" || snap.service === "kafka") {
      $("state-title").textContent = "Log Replica Matrix (Offsets & Holes)";
      $("state-desc").textContent = "Green = entry present · Dashed amber = HOLE (poll stops here!) · Indigo ring = committed offset.";
      actions.innerHTML = `<button class="btn btn-sm btn-ghost" id="btn-poll-all">Poll All Nodes</button>`;
      const pollAll = $("btn-poll-all");
      if (pollAll) pollAll.onclick = () => pollAllLogNodes();

      const keySet = new Set();
      for (const nd of snap.nodes) {
        for (const k of Object.keys(nd.logs || {})) keySet.add(k);
      }
      const keys = [...keySet].sort();
      if (keys.length === 0) {
        el.innerHTML = `<div class="empty-state">No log entries yet — send a message or click <strong>Burst 6 Sends</strong> to watch offsets replicate.</div>`;
        return;
      }
      el.innerHTML = keys
        .map((key) => {
          let maxOff = -1;
          for (const nd of snap.nodes) {
            for (const o of Object.keys(nd.logs?.[key] || {})) {
              const n = Number(o);
              if (n > maxOff) maxOff = n;
            }
          }
          const kvOff = snap.linKV?.[`commitlog/offset/${key}`];
          if (typeof kvOff === "number" && kvOff - 1 > maxOff) maxOff = kvOff - 1;
          const kvCommit = snap.linKV?.[`commitlog/commit/${key}`];

          const rows = snap.nodes
            .map((nd) => {
              const map = nd.logs?.[key] || {};
              const commit = Math.max(nd.commits?.[key] ?? -1, typeof kvCommit === "number" ? kvCommit : -1);
              let slots = "";
              for (let off = 0; off <= maxOff; off++) {
                const has = Object.prototype.hasOwnProperty.call(map, String(off));
                const committed = commit >= 0 && off <= commit;
                if (has) {
                  slots += `<span class="slot slot-ok ${committed ? "slot-committed" : ""}" title="key=${esc(key)} offset=${off} msg=${esc(JSON.stringify(map[String(off)]))}${committed ? " (committed)" : ""}">${off}:${esc(String(map[String(off)]).slice(0, 6))}</span>`;
                } else {
                  slots += `<span class="slot slot-hole" title="HOLE at offset ${off} — poll() stops here until anti-entropy sync repairs it!">${off}:HOLE</span>`;
                }
              }
              return `<div class="log-row"><span class="log-node-label">${esc(nd.id)}</span><div class="slot-strip">${slots || '<span class="muted">empty</span>'}</div></div>`;
            })
            .join("");
          return `<div class="log-key-block">
            <div class="log-key-title"><span>key = "${esc(key)}"</span><span class="muted">hi=${maxOff} · lin-kv commit=${kvCommit ?? "—"}</span></div>
            ${rows}
          </div>`;
        })
        .join("");
      return;
    }

    if (snap.service === "broadcast") {
      $("state-title").textContent = "Broadcast Set Convergence";
      $("state-desc").textContent = "Purple = present · Dashed amber = missing from this replica (healed by 150ms delta gossip).";
      actions.innerHTML = `<button class="btn btn-sm btn-ghost" id="btn-read-all-bc">Read All Nodes</button>`;
      $("btn-read-all-bc").onclick = () => readAllNodes({ type: "read" });

      const union = new Set();
      snap.nodes.forEach((nd) => (nd.messages || []).forEach((m) => union.add(m)));
      const all = [...union].sort((a, b) => a - b);
      el.innerHTML = `<div class="node-state-grid">${snap.nodes
        .map((nd) => {
          const have = new Set(nd.messages || []);
          const pct = all.length ? Math.round((have.size / all.length) * 100) : 100;
          const chips = all.length
            ? all.map((m) => `<span class="chip ${have.has(m) ? "" : "chip-missing"}">${m}</span>`).join("")
            : `<span class="muted">no messages yet</span>`;
          return `<div class="node-card">
            <div class="node-card-head"><span class="node-badge">${esc(nd.id)}</span><span class="node-meta ${pct === 100 ? "text-emerald" : "text-amber"}">${have.size}/${all.length} (${pct}%)</span></div>
            <div class="chip-list">${chips}</div>
          </div>`;
        })
        .join("")}</div>`;
      return;
    }

    if (snap.service === "gcounter") {
      $("state-title").textContent = "CRDT G-Counter Slots";
      $("state-desc").textContent = "Each node owns one slot; 50ms gc_merge computes per-node max union.";
      actions.innerHTML = `<button class="btn btn-sm btn-ghost" id="btn-read-all-gc">Read All Nodes</button>`;
      $("btn-read-all-gc").onclick = () => readAllNodes({ type: "read" });

      const ids = snap.nodes.map((n) => n.id);
      el.innerHTML = `<div class="node-state-grid">${snap.nodes
        .map((nd) => {
          const rows = ids
            .map((k) => `<div class="crdt-row"><span>${esc(k)}</span><strong>${nd.counters?.[k] || 0}</strong></div>`)
            .join("");
          return `<div class="node-card">
            <div class="node-card-head"><span class="node-badge">${esc(nd.id)}</span><span class="node-meta">sum</span></div>
            <div class="crdt-total">${nd.counterSum || 0}</div>
            <div class="crdt-table" style="margin-top:8px">${rows}</div>
          </div>`;
        })
        .join("")}</div>`;
      return;
    }

    if (snap.service === "txnkv") {
      $("state-title").textContent = "Per-Node Cached Register & CAS Contention";
      $("state-desc").textContent = "Each node caches txnkv/state locally and retries the full transaction whenever CAS loses a race.";
      actions.innerHTML = "";
      el.innerHTML = `<div class="node-state-grid">${snap.nodes
        .map((nd) => `<div class="node-card">
          <div class="node-card-head"><span class="node-badge">${esc(nd.id)}</span><span class="node-meta ${nd.txnRetries ? "text-amber" : ""}">${nd.txnRetries || 0} CAS retries</span></div>
          <pre class="code-box" style="max-height:110px">${esc(nd.txnCache || "{}")}</pre>
        </div>`)
        .join("")}</div>`;
      return;
    }

    if (snap.service === "uniqid") {
      $("state-title").textContent = "Unique ID Verification";
      $("state-desc").textContent = "Zero inter-node coordination — totally available under any partition.";
      actions.innerHTML = "";
      const u = snap.uniqueIds || { total: 0, duplicates: 0, sample: [] };
      el.innerHTML = `
        <div class="kpi-row" style="margin:0">
          <div class="kpi"><div class="kpi-label">Total Generated</div><div class="kpi-value text-emerald">${u.total}</div></div>
          <div class="kpi"><div class="kpi-label">Duplicates</div><div class="kpi-value ${u.duplicates === 0 ? "text-emerald" : "text-crimson"}">${u.duplicates}</div></div>
        </div>
        <div class="chip-list">${(u.sample || []).map((id) => `<span class="chip">${esc(id)}</span>`).join("") || '<span class="muted">Generate IDs to verify uniqueness across partitions.</span>'}</div>`;
      return;
    }

    $("state-title").textContent = "Node Status";
    $("state-desc").textContent = "Minimal echo node echoes incoming JSON payloads verbatim.";
    actions.innerHTML = "";
    el.innerHTML = `<div class="node-state-grid">${snap.nodes
      .map((nd) => `<div class="node-card"><div class="node-card-head"><span class="node-badge">${esc(nd.id)}</span><span class="node-meta">tx:${nd.sentCount} rx:${nd.recvCount}</span></div></div>`)
      .join("")}</div>`;
  }

  // ---------- lin-kv Inspector ----------
  function renderLinKV() {
    const snap = state.snap;
    if (!snap || !snap.usesLinKV) return;
    $("linkv-reads").textContent = `${snap.linKVStats.reads} reads · ${snap.linKVStats.notFound} 404`;
    const entries = Object.entries(snap.linKV || {}).sort((a, b) => a[0].localeCompare(b[0]));
    $("linkv-table").innerHTML = entries.length
      ? entries.map(([k, v]) => `<div class="kv-row"><span class="kv-k">${esc(k)}</span><span class="kv-v">${esc(typeof v === "string" ? v : JSON.stringify(v))}</span></div>`).join("")
      : `<div class="empty-state">No keys written to lin-kv yet.</div>`;
  }

  // ---------- Service-specific RPC Panel ----------
  function nodeOptionsHTML(selected) {
    return (state.snap?.nodes || [])
      .map((n) => `<option value="${esc(n.id)}" ${n.id === selected ? "selected" : ""}>${esc(n.id)}</option>`)
      .join("");
  }

  async function callRPC(node, body) {
    const data = await api("/api/cluster/rpc", {
      method: "POST",
      body: JSON.stringify({ node, body, timeoutMs: 4500 }),
    });
    setRpcResult(data.ok ? data.reply : data, `${data.ok ? "OK" : "ERR"} · ${data.latencyMs}ms`);
    return data;
  }

  async function readAllNodes(body) {
    const results = {};
    for (const nd of state.snap?.nodes || []) {
      const r = await api("/api/cluster/rpc", {
        method: "POST",
        body: JSON.stringify({ node: nd.id, body, timeoutMs: 3000 }),
      });
      results[nd.id] = r.ok ? r.reply.body : { error: r.error };
    }
    setRpcResult(results, `queried ${(state.snap?.nodes || []).length} nodes`);
  }

  async function pollAllLogNodes() {
    const key = ($("rl-key")?.value || "orders").trim() || "orders";
    const from = Number($("rl-from")?.value || 0);
    await readAllNodes({ type: "poll", offsets: { [key]: from } });
  }

  function stopAutoTraffic() {
    if (state.autoTimer) {
      clearInterval(state.autoTimer);
      state.autoTimer = null;
    }
    const b = document.getElementById("btn-auto");
    if (b) {
      b.classList.remove("btn-active-warn");
      b.textContent = "Auto Traffic";
    }
  }

  function renderRPCPanel() {
    const el = $("rpc-panel");
    const svc = state.snap?.service || state.selectedService;
    const opts = nodeOptionsHTML();

    if (svc === "riftlog" || svc === "kafka") {
      el.innerHTML = `
        <div class="form-row-3">
          <div class="field"><label>Node</label><select id="rl-node">${opts}</select></div>
          <div class="field"><label>Key</label><input id="rl-key" class="input input-mono" value="orders" /></div>
          <div class="field"><label>Message</label><input id="rl-msg" class="input input-mono" value="101" /></div>
        </div>
        <div class="btn-row">
          <button class="btn btn-primary btn-sm" id="btn-rl-send">send</button>
          <button class="btn btn-violet-soft btn-sm" id="btn-rl-burst">Burst 6 Sends</button>
          <button class="btn btn-ghost btn-sm" id="btn-auto">Auto Traffic</button>
        </div>
        <div class="form-row">
          <div class="field"><label>Poll / Commit Offset</label><input id="rl-from" class="input input-mono" type="number" min="0" value="0" /></div>
          <div class="field"><label>&nbsp;</label><div class="btn-row">
            <button class="btn btn-sm" id="btn-rl-poll">poll</button>
            <button class="btn btn-sm" id="btn-rl-commit">commit</button>
            <button class="btn btn-sm" id="btn-rl-list">list</button>
          </div></div>
        </div>`;

      $("btn-rl-send").onclick = async () => {
        const msgRaw = $("rl-msg").value;
        const msgVal = /^-?\d+(\.\d+)?$/.test(msgRaw) ? Number(msgRaw) : msgRaw;
        await callRPC($("rl-node").value, { type: "send", key: $("rl-key").value || "orders", msg: msgVal });
        if (/^\d+$/.test(msgRaw)) $("rl-msg").value = String(Number(msgRaw) + 1);
      };
      $("btn-rl-burst").onclick = async () => {
        const nodes = state.snap?.nodes || [];
        const key = $("rl-key").value || "orders";
        for (let i = 0; i < 6; i++) {
          const nd = nodes[i % nodes.length];
          const val = Number($("rl-msg").value) || state.autoCounter++;
          $("rl-msg").value = String(val + 1);
          await callRPC(nd.id, { type: "send", key, msg: val });
        }
      };
      $("btn-auto").onclick = () => {
        if (state.autoTimer) {
          stopAutoTraffic();
          return;
        }
        $("btn-auto").classList.add("btn-active-warn");
        $("btn-auto").textContent = "Stop Auto";
        state.autoTimer = setInterval(() => {
          const nodes = state.snap?.nodes || [];
          if (!nodes.length) return;
          const nd = nodes[state.autoCounter % nodes.length];
          const val = state.autoCounter++;
          api("/api/cluster/rpc", {
            method: "POST",
            body: JSON.stringify({ node: nd.id, body: { type: "send", key: $("rl-key")?.value || "orders", msg: val }, timeoutMs: 3000 }),
          });
        }, 700);
      };
      $("btn-rl-poll").onclick = () =>
        callRPC($("rl-node").value, { type: "poll", offsets: { [$("rl-key").value || "orders"]: Number($("rl-from").value || 0) } });
      $("btn-rl-commit").onclick = () =>
        callRPC($("rl-node").value, { type: "commit_offsets", offsets: { [$("rl-key").value || "orders"]: Number($("rl-from").value || 0) } });
      $("btn-rl-list").onclick = () =>
        callRPC($("rl-node").value, { type: "list_committed_offsets", keys: [$("rl-key").value || "orders"] });
      return;
    }

    if (svc === "txnkv") {
      el.innerHTML = `
        <div class="field"><label>Node</label><select id="tx-node">${opts}</select></div>
        <div id="tx-ops" style="display:flex;flex-direction:column;gap:6px"></div>
        <div class="btn-row">
          <button class="btn btn-ghost btn-sm" id="btn-tx-add">+ Add Op</button>
          <button class="btn btn-primary btn-sm" id="btn-tx-run">Run Txn</button>
          <button class="btn btn-violet-soft btn-sm" id="btn-tx-race">Race 3 Nodes</button>
        </div>`;
      const drawOps = () => {
        $("tx-ops").innerHTML = state.txnOps
          .map(
            (op, idx) => `<div class="txn-op-row">
              <select data-txi="${idx}" data-txf="0">
                <option value="r" ${op[0] === "r" ? "selected" : ""}>r</option>
                <option value="w" ${op[0] === "w" ? "selected" : ""}>w</option>
              </select>
              <input class="input input-mono input-sm" placeholder="key" data-txi="${idx}" data-txf="1" value="${esc(op[1])}" />
              <input class="input input-mono input-sm" placeholder="${op[0] === "r" ? "null" : "value"}" data-txi="${idx}" data-txf="2" value="${op[2] === null ? "" : esc(op[2])}" ${op[0] === "r" ? "disabled" : ""} />
              <button class="btn btn-ghost btn-sm" data-txdel="${idx}">×</button>
            </div>`
          )
          .join("");
        $("tx-ops").querySelectorAll("[data-txi]").forEach((inp) => {
          inp.addEventListener("change", () => {
            const i = Number(inp.dataset.txi), f = Number(inp.dataset.txf);
            if (f === 0) {
              state.txnOps[i][0] = inp.value;
              if (inp.value === "r") state.txnOps[i][2] = null;
              else if (state.txnOps[i][2] === null) state.txnOps[i][2] = 0;
              drawOps();
            } else {
              state.txnOps[i][f] = /^-?\d+(\.\d+)?$/.test(inp.value) ? Number(inp.value) : inp.value;
            }
          });
        });
        $("tx-ops").querySelectorAll("[data-txdel]").forEach((b) => {
          b.addEventListener("click", () => {
            state.txnOps.splice(Number(b.dataset.txdel), 1);
            drawOps();
          });
        });
      };
      drawOps();
      $("btn-tx-add").onclick = () => {
        state.txnOps.push(["w", Math.floor(Math.random() * 5) + 1, Math.floor(Math.random() * 99)]);
        drawOps();
      };
      $("btn-tx-run").onclick = () => callRPC($("tx-node").value, { type: "txn", txn: state.txnOps });
      $("btn-tx-race").onclick = async () => {
        const nodes = state.snap?.nodes || [];
        const res = await Promise.all(
          nodes.slice(0, 3).map((nd, i) =>
            api("/api/cluster/rpc", {
              method: "POST",
              body: JSON.stringify({
                node: nd.id,
                body: { type: "txn", txn: [["w", i + 1, Math.floor(Math.random() * 100)], ["r", 1, null]] },
                timeoutMs: 4500,
              }),
            })
          )
        );
        setRpcResult(res, `raced ${res.length} concurrent txns`);
      };
      return;
    }

    if (svc === "broadcast") {
      el.innerHTML = `
        <div class="form-row">
          <div class="field"><label>Node</label><select id="bc-node">${opts}</select></div>
          <div class="field"><label>Message (int)</label><input id="bc-msg" class="input input-mono" type="number" value="1" /></div>
        </div>
        <div class="btn-row">
          <button class="btn btn-primary btn-sm" id="btn-bc-send">broadcast</button>
          <button class="btn btn-violet-soft btn-sm" id="btn-bc-burst">Burst 5 Random</button>
          <button class="btn btn-sm" id="btn-bc-read">read</button>
          <button class="btn btn-ghost btn-sm" id="btn-bc-all">Read All</button>
        </div>`;
      $("btn-bc-send").onclick = async () => {
        const v = Number($("bc-msg").value || 0);
        await callRPC($("bc-node").value, { type: "broadcast", message: v });
        $("bc-msg").value = String(v + 1);
      };
      $("btn-bc-burst").onclick = async () => {
        const nodes = state.snap?.nodes || [];
        for (let i = 0; i < 5; i++) {
          const nd = nodes[Math.floor(Math.random() * nodes.length)];
          const v = Number($("bc-msg").value || 1);
          $("bc-msg").value = String(v + 1);
          await callRPC(nd.id, { type: "broadcast", message: v });
        }
      };
      $("btn-bc-read").onclick = () => callRPC($("bc-node").value, { type: "read" });
      $("btn-bc-all").onclick = () => readAllNodes({ type: "read" });
      return;
    }

    if (svc === "gcounter") {
      el.innerHTML = `
        <div class="form-row">
          <div class="field"><label>Node</label><select id="gc-node">${opts}</select></div>
          <div class="field"><label>Delta</label><input id="gc-delta" class="input input-mono" type="number" value="5" /></div>
        </div>
        <div class="btn-row">
          <button class="btn btn-primary btn-sm" id="btn-gc-add">add</button>
          <button class="btn btn-violet-soft btn-sm" id="btn-gc-burst">Add Burst</button>
          <button class="btn btn-sm" id="btn-gc-read">read</button>
          <button class="btn btn-ghost btn-sm" id="btn-gc-all">Read All</button>
        </div>`;
      $("btn-gc-add").onclick = () => callRPC($("gc-node").value, { type: "add", delta: Number($("gc-delta").value || 1) });
      $("btn-gc-burst").onclick = async () => {
        const nodes = state.snap?.nodes || [];
        for (let i = 0; i < 6; i++) {
          const nd = nodes[i % nodes.length];
          await callRPC(nd.id, { type: "add", delta: Math.floor(Math.random() * 10) + 1 });
        }
      };
      $("btn-gc-read").onclick = () => callRPC($("gc-node").value, { type: "read" });
      $("btn-gc-all").onclick = () => readAllNodes({ type: "read" });
      return;
    }

    if (svc === "uniqid") {
      el.innerHTML = `
        <div class="field"><label>Node</label><select id="uq-node">${opts}</select></div>
        <div class="btn-row">
          <button class="btn btn-primary btn-sm" id="btn-uq-gen">generate</button>
          <button class="btn btn-violet-soft btn-sm" id="btn-uq-burst">Burst 30 IDs Across Cluster</button>
        </div>`;
      $("btn-uq-gen").onclick = () => callRPC($("uq-node").value, { type: "generate" });
      $("btn-uq-burst").onclick = async () => {
        const nodes = state.snap?.nodes || [];
        const ids = [];
        for (let i = 0; i < 30; i++) {
          const nd = nodes[i % nodes.length];
          const r = await api("/api/cluster/rpc", {
            method: "POST",
            body: JSON.stringify({ node: nd.id, body: { type: "generate" }, timeoutMs: 2000 }),
          });
          if (r.ok) ids.push(r.reply.body.id);
        }
        setRpcResult({ count: ids.length, unique: new Set(ids).size, sample: ids.slice(0, 12) }, `generated ${ids.length}`);
      };
      return;
    }

    el.innerHTML = `
      <div class="form-row">
        <div class="field"><label>Node</label><select id="ec-node">${opts}</select></div>
        <div class="field"><label>Payload</label><input id="ec-msg" class="input input-mono" value="hello riftlog" /></div>
      </div>
      <div class="btn-row"><button class="btn btn-primary btn-sm" id="btn-ec-send">echo</button></div>`;
    $("btn-ec-send").onclick = () => callRPC($("ec-node").value, { type: "echo", echo: $("ec-msg").value });
  }

  // ---------- Wire Events + Live Spacetime Diagram ----------
  let evTimer = null;
  function renderEventsThrottled() {
    if (evTimer) return;
    evTimer = setTimeout(() => {
      evTimer = null;
      renderEvents();
      renderSpacetime();
    }, 90);
  }

  $("ev-filter").addEventListener("input", renderEvents);
  $("ev-faults-only").addEventListener("change", renderEvents);
  $("btn-pause-ev").addEventListener("click", () => {
    state.pauseStream = !state.pauseStream;
    $("btn-pause-ev").textContent = state.pauseStream ? "Resume" : "Pause";
    $("btn-pause-ev").classList.toggle("btn-active-warn", state.pauseStream);
  });

  function renderEvents() {
    const filter = ($("ev-filter").value || "").toLowerCase().trim();
    const faultsOnly = $("ev-faults-only").checked;
    const rows = state.events
      .filter((ev) => {
        if (faultsOnly && ev.status === "delivered") return false;
        if (!filter) return true;
        return `${ev.src} ${ev.dest} ${ev.type} ${ev.status}`.toLowerCase().includes(filter);
      })
      .slice(-80)
      .reverse();

    const tbody = $("ev-tbody");
    if (rows.length === 0) {
      tbody.innerHTML = `<tr><td colspan="4" class="muted" style="text-align:center;padding:16px">No matching messages yet.</td></tr>`;
      return;
    }
    tbody.innerHTML = rows
      .map(
        (ev) => `<tr class="ev-row ${ev.seq === state.selectedEvSeq ? "ev-selected" : ""}" data-seq="${ev.seq}">
          <td class="muted">${ev.relMs}</td>
          <td>${esc(ev.src)} → ${esc(ev.dest)}</td>
          <td style="color:${msgColor(ev.type, ev.status)}">${esc(ev.type)}</td>
          <td><span class="status-tag st-${esc(ev.status)}">${esc(ev.status)}</span></td>
        </tr>`
      )
      .join("");
    tbody.querySelectorAll(".ev-row").forEach((tr) => {
      tr.addEventListener("click", () => {
        const seq = Number(tr.dataset.seq);
        state.selectedEvSeq = seq;
        const ev = state.events.find((e) => e.seq === seq);
        if (ev) {
          $("ev-detail").hidden = false;
          $("ev-detail").textContent = pretty({ src: ev.src, dest: ev.dest, status: ev.status, body: ev.body });
        }
        renderEvents();
      });
    });
  }

  function renderSpacetime() {
    const svg = $("spacetime-svg");
    const snap = state.snap;
    if (!snap || !snap.running) {
      svg.innerHTML = `<text x="320" y="140" text-anchor="middle" fill="#8b9bb4" font-size="13">Start a cluster to see live message arrows.</text>`;
      return;
    }
    const cols = ["c1", ...snap.nodes.map((n) => n.id)];
    if (snap.usesLinKV) cols.push("lin-kv");
    const recent = state.events.slice(-26);
    const W = 640;
    const padX = 52;
    const stepX = cols.length > 1 ? (W - 2 * padX) / (cols.length - 1) : 0;
    const rowH = 19;
    const topY = 30;
    const H = Math.max(260, topY + recent.length * rowH + 22);
    svg.setAttribute("viewBox", `0 0 ${W} ${H}`);

    const xOf = {};
    cols.forEach((c, i) => (xOf[c] = padX + i * stepX));

    const lines = cols
      .map(
        (c) => `
        <text x="${xOf[c]}" y="16" text-anchor="middle" fill="${c === "lin-kv" ? "#38bdf8" : c === "c1" ? "#94a3b8" : "#e6edf7"}" font-family="ui-monospace,monospace" font-size="11.5" font-weight="700">${esc(c)}</text>
        <line x1="${xOf[c]}" y1="22" x2="${xOf[c]}" y2="${H - 10}" stroke="rgba(139,155,180,0.2)" stroke-width="1.5"></line>`
      )
      .join("");

    const arrows = recent
      .map((ev, i) => {
        const x1 = xOf[ev.src], x2 = xOf[ev.dest];
        if (x1 === undefined || x2 === undefined) return "";
        const y = topY + i * rowH + 10;
        const col = msgColor(ev.type, ev.status);
        const fail = ev.status === "partitioned" || ev.status === "dropped";
        const ex = fail ? x1 + (x2 - x1) * 0.55 : x2;
        const dash = fail ? 'stroke-dasharray="4 3"' : "";
        const midX = (x1 + ex) / 2;
        return `
          <line x1="${x1}" y1="${y}" x2="${ex}" y2="${y}" stroke="${col}" stroke-width="1.6" ${dash} marker-end="url(#arr)"></line>
          <text x="${midX}" y="${y - 3}" text-anchor="middle" fill="${col}" font-family="ui-monospace,monospace" font-size="9">${esc(ev.type)}${fail ? " ✕" : ""}</text>`;
      })
      .join("");

    svg.innerHTML = `
      <defs>
        <marker id="arr" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
          <path d="M 0 1 L 8 4 L 0 7 z" fill="#94a3b8"></path>
        </marker>
      </defs>
      ${lines}${arrows}`;
  }

  // ---------- Maelstrom Evidence Explorer ----------
  $("btn-reload-evidence").addEventListener("click", loadEvidence);
  document.querySelectorAll(".evv-tab").forEach((b) => {
    b.addEventListener("click", () => {
      document.querySelectorAll(".evv-tab").forEach((x) => x.classList.remove("active"));
      b.classList.add("active");
      state.activeEvvTab = b.dataset.evv;
      renderEvidenceViewer();
    });
  });

  async function loadEvidence() {
    const data = await api("/api/results");
    state.results = data.results || [];
    state.hasDocSvg = Boolean(data.hasDocSvg);
    $("arch-doc-svg-card").hidden = !state.hasDocSvg;

    const el = $("evidence-cards");
    if (state.results.length === 0) {
      el.innerHTML = `<div class="empty-state">No Maelstrom runs found in <code>results/</code>. Run <code>make workloads</code> to populate live evidence.</div>`;
      $("evidence-viewer").hidden = true;
      return;
    }
    el.innerHTML = state.results
      .map((r) => {
        const active = state.activeWorkload === r.name ? "active" : "";
        const badge = r.valid
          ? `<span class="pill pill-ok" style="padding:2px 8px;font-size:10.5px">VALID</span>`
          : `<span class="pill pill-bad" style="padding:2px 8px;font-size:10.5px">INVALID</span>`;
        const extra = r.lostCount !== undefined
          ? `<span>lost: ${r.lostCount} · stable: ${r.stableCount ?? "—"}</span>`
          : r.dupCount !== undefined
            ? `<span>duplicates: ${r.dupCount}</span>`
            : "";
        return `<button class="ev-card ${active}" data-wl="${esc(r.name)}">
          <div class="ev-card-top"><span class="ev-name">${esc(r.name)}</span>${badge}</div>
          <div class="ev-stats">
            <span>avail: ${(r.availability * 100).toFixed(2)}%</span>
            <span>server msgs/op: ${r.srvMsgsPerOp.toFixed(2)}</span>
            ${extra}
          </div>
        </button>`;
      })
      .join("");
    el.querySelectorAll(".ev-card").forEach((b) => {
      b.addEventListener("click", () => {
        state.activeWorkload = b.dataset.wl;
        state.activeNodeLog = null;
        loadEvidence();
        renderEvidenceViewer();
      });
    });
    if (!state.activeWorkload && state.results.length) {
      const def = state.results.find((r) => r.name === "riftlog") || state.results[0];
      state.activeWorkload = def.name;
      renderEvidenceViewer();
      el.querySelector(`[data-wl="${def.name}"]`)?.classList.add("active");
    }
  }

  async function renderEvidenceViewer() {
    const wr = state.results.find((r) => r.name === state.activeWorkload);
    if (!wr) return;
    $("evidence-viewer").hidden = false;
    $("evv-title").textContent = `${wr.name} — Maelstrom Evidence`;
    $("evv-sub").textContent = `valid=${wr.valid} · availability=${(wr.availability * 100).toFixed(2)}% · server msgs/op=${wr.srvMsgsPerOp.toFixed(2)}`;
    const body = $("evv-body");
    const t = state.activeEvvTab;
    const base = `/api/results/${encodeURIComponent(wr.name)}`;

    if (t === "svg") {
      body.innerHTML = wr.hasSvg
        ? `<img src="${base}/messages.svg" alt="${esc(wr.name)} Lamport spacetime diagram" />`
        : `<div class="empty-state">No messages.svg generated for this run.</div>`;
    } else if (t === "timeline") {
      body.innerHTML = wr.hasTimeline
        ? `<iframe src="${base}/timeline.html" title="${esc(wr.name)} timeline"></iframe>`
        : `<div class="empty-state">No timeline.html generated for this run.</div>`;
    } else if (t === "edn") {
      const txt = await fetch(`${base}/results.edn`).then((r) => r.text());
      body.innerHTML = `<pre>${esc(txt)}</pre>`;
    } else if (t === "history") {
      if (!wr.hasHistory) {
        body.innerHTML = `<div class="empty-state">No history.txt available.</div>`;
        return;
      }
      const txt = await fetch(`${base}/history.txt`).then((r) => r.text());
      body.innerHTML = `<pre>${esc(txt.slice(0, 60000))}</pre>`;
    } else if (t === "logs") {
      const logs = wr.nodeLogs || [];
      if (!logs.length) {
        body.innerHTML = `<div class="empty-state">No node logs recorded.</div>`;
        return;
      }
      const chosen = state.activeNodeLog && logs.includes(state.activeNodeLog) ? state.activeNodeLog : logs[0];
      const txt = await fetch(`${base}/node-logs/${encodeURIComponent(chosen)}`).then((r) => r.text());
      body.innerHTML = `
        <div class="log-picker">${logs
          .map((lf) => `<button class="btn btn-sm ${lf === chosen ? "btn-primary" : "btn-ghost"}" data-lf="${esc(lf)}">${esc(lf)}</button>`)
          .join("")}</div>
        <pre>${esc(txt.slice(0, 60000))}</pre>`;
      body.querySelectorAll("[data-lf]").forEach((b) => {
        b.addEventListener("click", () => {
          state.activeNodeLog = b.dataset.lf;
          renderEvidenceViewer();
        });
      });
    }
  }

  init();
})();
