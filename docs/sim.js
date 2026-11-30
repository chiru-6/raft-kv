// Raft simulator for the raft-kv demo page. Plain JS, no dependencies.
// Mirrors the Go implementation's rules: randomized election timeouts, optional
// Pre-Vote, a no-op entry at the start of each term, commit only by counting
// replicas of current-term entries, and fast conflict backtracking.
"use strict";

// ---------------------------------------------------------------- timing (simulated ms)
const ELECTION_MIN = 1500, ELECTION_MAX = 3000;
const HEARTBEAT = 600;
const LAT_MIN = 260, LAT_MAX = 420;
const BATCH = 4;

// ---------------------------------------------------------------- state
let nodes = [], msgs = [], now = 0, speed = 1, paused = false, selected = null;
let events = [], putCounter = 0, lastCommitLogged = 0, scenarioTimers = [];
const KEYS = ["user:1", "cart:7", "lock", "greeting", "config", "session"];
const VALS = ["alice", "bob", "3 items", "hello", "v2", "carol", "on", "42"];

const $ = (s) => document.querySelector(s);
const rnd = (a, b) => a + Math.random() * (b - a);
const majority = () => Math.floor(nodes.length / 2) + 1;
const lastIndex = (n) => n.log.length;
const lastTerm = (n) => (n.log.length ? n.log[n.log.length - 1].term : 0);
const termAt = (n, i) => (i <= 0 ? 0 : n.log[i - 1]?.term ?? -1);
const byId = (id) => nodes.find((n) => n.id === id);

function makeNode(i) {
  return {
    id: "n" + (i + 1), alive: true, group: 0,
    // persistent (survives a crash, like raft-kv's log.dat + state.json)
    term: 0, votedFor: null, log: [],
    // volatile
    state: "follower", leader: null, commit: 0, applied: 0, kv: {},
    deadline: 0, timeoutLen: 0, lastHeard: -1e9,
    votes: new Set(), preVotes: new Set(),
    next: {}, match: {}, hbDue: 0,
  };
}

function resetTimer(n) {
  n.timeoutLen = rnd(ELECTION_MIN, ELECTION_MAX);
  n.deadline = now + n.timeoutLen;
}

function reset() {
  scenarioTimers.forEach(clearTimeout); scenarioTimers = [];
  document.querySelectorAll(".scenarios button").forEach((b) => b.classList.remove("on"));
  const size = Number($("#size").value);
  now = 0; msgs = []; events = []; putCounter = 0; lastCommitLogged = 0; selected = null;
  nodes = Array.from({ length: size }, (_, i) => makeNode(i));
  // Staggered first timeouts so the very first election is quick but not simultaneous.
  nodes.forEach((n) => { n.timeoutLen = rnd(700, 1600); n.deadline = n.timeoutLen; });
  log(`Cluster of ${size} started. Every node is a follower with an empty log.`);
  layout(); renderAll();
}

// ---------------------------------------------------------------- messaging
function send(from, to, type, body) {
  msgs.push({ from: from.id, to: to.id, type, body, sent: now, arrive: now + rnd(LAT_MIN, LAT_MAX), dropped: false });
}
function broadcast(from, type, bodyFn) {
  nodes.forEach((p) => { if (p !== from) send(from, p, type, bodyFn(p)); });
}
function reachable(a, b) { return a.alive && b.alive && a.group === b.group; }

// ---------------------------------------------------------------- role changes
function becomeFollower(n, term, why) {
  const was = n.state;
  if (term > n.term) { n.term = term; n.votedFor = null; }
  n.state = "follower";
  n.votes.clear(); n.preVotes.clear();
  if (was === "leader") log(`${n.id} steps down: ${why || "saw a higher term"} (now term ${n.term}).`, "warn");
}

function startElection(n) {
  if ($("#prevote").checked) {
    n.state = "precandidate";
    n.preVotes = new Set([n.id]);
    resetTimer(n);
    log(`${n.id} timed out and asks "would you vote for me in term ${n.term + 1}?" (Pre-Vote).`);
    broadcast(n, "PreVote", () => ({ term: n.term + 1, lastIndex: lastIndex(n), lastTerm: lastTerm(n) }));
    checkPreVotes(n);
  } else {
    becomeCandidate(n, true);
  }
}

function becomeCandidate(n, timedOut) {
  n.term += 1;
  n.state = "candidate";
  n.votedFor = n.id;
  n.leader = null;
  n.votes = new Set([n.id]);
  resetTimer(n);
  log(`${n.id} ${timedOut ? "timed out and " : ""}starts an election for term ${n.term}.`);
  broadcast(n, "RequestVote", () => ({ term: n.term, lastIndex: lastIndex(n), lastTerm: lastTerm(n) }));
  checkVotes(n);
}

function checkPreVotes(n) {
  if (n.state === "precandidate" && n.preVotes.size >= majority()) becomeCandidate(n, false);
}
function checkVotes(n) {
  if (n.state === "candidate" && n.votes.size >= majority()) becomeLeader(n);
}

function becomeLeader(n) {
  n.state = "leader";
  n.leader = n.id;
  nodes.forEach((p) => { n.next[p.id] = lastIndex(n) + 1; n.match[p.id] = 0; });
  // A no-op lets entries from earlier terms commit (Raft §5.4.2 / §8).
  n.log.push({ term: n.term, cmd: "no-op" });
  n.match[n.id] = lastIndex(n);
  log(`${n.id} won ${n.votes.size} of ${nodes.length} votes and is leader for term ${n.term}.`, "hi");
  heartbeat(n);
}

function heartbeat(n) {
  n.hbDue = now + HEARTBEAT;
  nodes.forEach((p) => { if (p !== n) sendAppend(n, p); });
}

function sendAppend(n, p) {
  const prev = n.next[p.id] - 1;
  const entries = n.log.slice(prev, prev + BATCH);
  send(n, p, "AppendEntries", { term: n.term, prevIndex: prev, prevTerm: termAt(n, prev), entries, commit: n.commit });
}

function upToDate(n, b) {
  return b.lastTerm > lastTerm(n) || (b.lastTerm === lastTerm(n) && b.lastIndex >= lastIndex(n));
}

// ---------------------------------------------------------------- message handlers
function deliver(m) {
  const from = byId(m.from), to = byId(m.to), b = m.body;
  if (!to || !from || !reachable(from, to)) { m.dropped = true; return; }
  switch (m.type) {
    case "PreVote": {
      // Deny if we've heard from a live leader recently: that's what stops a rejoining node disrupting things.
      const heardRecently = now - to.lastHeard < ELECTION_MIN;
      const granted = b.term > to.term && upToDate(to, b) && !heardRecently && to.state !== "leader";
      send(to, from, "PreVoteResp", { term: to.term, granted });
      break;
    }
    case "PreVoteResp":
      if (b.term > to.term) { becomeFollower(to, b.term); resetTimer(to); break; }
      if (to.state === "precandidate" && b.granted) { to.preVotes.add(from.id); checkPreVotes(to); }
      break;
    case "RequestVote": {
      if (b.term > to.term) becomeFollower(to, b.term, `${from.id} started term ${b.term}`);
      const granted = b.term === to.term && (to.votedFor === null || to.votedFor === from.id) && upToDate(to, b);
      if (granted) { to.votedFor = from.id; resetTimer(to); }
      send(to, from, "VoteResp", { term: to.term, granted });
      break;
    }
    case "VoteResp":
      if (b.term > to.term) { becomeFollower(to, b.term); resetTimer(to); break; }
      if (to.state === "candidate" && b.term === to.term && b.granted) { to.votes.add(from.id); checkVotes(to); }
      break;
    case "AppendEntries": {
      if (b.term < to.term) { send(to, from, "AppendResp", { term: to.term, ok: false }); break; }
      if (b.term > to.term || to.state !== "follower") becomeFollower(to, b.term, `${from.id} is leader for term ${b.term}`);
      if (to.leader !== from.id) to.leader = from.id;
      to.lastHeard = now;
      resetTimer(to);
      // Log matching check.
      if (b.prevIndex > lastIndex(to)) {
        send(to, from, "AppendResp", { term: to.term, ok: false, conflictIndex: lastIndex(to) + 1 });
        break;
      }
      if (b.prevIndex > 0 && termAt(to, b.prevIndex) !== b.prevTerm) {
        const ct = termAt(to, b.prevIndex);
        let ci = b.prevIndex;
        while (ci > 1 && termAt(to, ci - 1) === ct) ci--;
        send(to, from, "AppendResp", { term: to.term, ok: false, conflictTerm: ct, conflictIndex: ci });
        break;
      }
      b.entries.forEach((e, k) => {
        const idx = b.prevIndex + 1 + k;
        if (idx <= lastIndex(to) && termAt(to, idx) !== e.term) {
          const dropped = lastIndex(to) - idx + 1;
          to.log.length = idx - 1;
          log(`${to.id} drops ${dropped} conflicting entr${dropped === 1 ? "y" : "ies"} from index ${idx}.`, "warn");
        }
        if (idx > lastIndex(to)) to.log.push({ ...e });
      });
      const matchIdx = b.prevIndex + b.entries.length;
      if (b.commit > to.commit) to.commit = Math.min(b.commit, matchIdx);
      send(to, from, "AppendResp", { term: to.term, ok: true, match: matchIdx });
      break;
    }
    case "AppendResp": {
      if (b.term > to.term) { becomeFollower(to, b.term, `${from.id} has term ${b.term}`); resetTimer(to); break; }
      if (to.state !== "leader" || b.term !== to.term) break;
      if (b.ok) {
        to.match[from.id] = Math.max(to.match[from.id], b.match);
        to.next[from.id] = to.match[from.id] + 1;
        advanceCommit(to);
      } else {
        // Fast backtracking: skip a whole term per round trip.
        let next = b.conflictIndex;
        if (b.conflictTerm !== undefined) {
          for (let i = lastIndex(to); i >= 1; i--) if (termAt(to, i) === b.conflictTerm) { next = i + 1; break; }
        }
        to.next[from.id] = Math.max(1, Math.min(next, lastIndex(to) + 1));
      }
      if (to.next[from.id] <= lastIndex(to)) sendAppend(to, from);
      break;
    }
  }
}

function advanceCommit(l) {
  for (let i = lastIndex(l); i > l.commit; i--) {
    if (termAt(l, i) !== l.term) break; // only current-term entries commit by counting
    const count = nodes.filter((p) => (p === l ? lastIndex(l) : l.match[p.id]) >= i).length;
    if (count >= majority()) { l.commit = i; break; }
  }
}

function apply(n) {
  while (n.applied < n.commit) {
    n.applied++;
    const e = n.log[n.applied - 1];
    if (e && e.cmd !== "no-op") n.kv[e.key] = e.val;
  }
}

// ---------------------------------------------------------------- client actions
function put() {
  const leaders = nodes.filter((n) => n.alive && n.state === "leader").sort((a, b) => b.term - a.term);
  const l = leaders[0];
  if (!l) { log("PUT failed: no leader right now. A real client would retry after a short wait.", "bad"); return; }
  const key = KEYS[putCounter % KEYS.length], val = VALS[(putCounter * 3) % VALS.length];
  putCounter++;
  l.log.push({ term: l.term, cmd: `${key}=${val}`, key, val });
  l.match[l.id] = lastIndex(l);
  log(`Client PUT ${key}=${val} → leader ${l.id} appends it at index ${lastIndex(l)}.`);
  nodes.forEach((p) => { if (p !== l && l.next[p.id] === lastIndex(l)) sendAppend(l, p); });
  if (nodes.length === 1) advanceCommit(l);
}

function crashOrRestart(n) {
  if (n.alive) {
    n.alive = false;
    const wasLeader = n.state === "leader";
    n.state = "follower"; n.leader = null; n.votes.clear(); n.preVotes.clear();
    log(`${n.id} crashed${wasLeader ? " (it was the leader)" : ""}.`, "bad");
  } else {
    n.alive = true;
    // Volatile state is lost; term, vote and log come back from disk.
    n.commit = 0; n.applied = 0; n.kv = {}; n.state = "follower"; n.leader = null; n.lastHeard = -1e9;
    resetTimer(n);
    log(`${n.id} restarted from its on-disk log (${lastIndex(n)} entries, term ${n.term}).`);
  }
  renderAll();
}

function toggleIsolate(n) {
  n.group = n.group ? 0 : 1;
  log(n.group ? `${n.id} is cut off from the rest of the cluster.` : `${n.id}'s network is back.`, n.group ? "bad" : undefined);
  renderAll();
}

function forceTimeout(n) {
  if (!n.alive || n.state === "leader") return;
  n.deadline = now;
}

// ---------------------------------------------------------------- main loop
function step(dt) {
  now += dt;
  for (const n of nodes) {
    if (!n.alive) continue;
    if (n.state === "leader") { if (now >= n.hbDue) heartbeat(n); }
    else if (now >= n.deadline) startElection(n);
  }
  const due = msgs.filter((m) => m.arrive <= now && !m.done);
  due.sort((a, b) => a.arrive - b.arrive).forEach((m) => { m.done = true; deliver(m); });
  // Keep dropped messages briefly so you can see them fail.
  msgs = msgs.filter((m) => !m.done || (m.dropped && now - m.arrive < 300));
  nodes.forEach((n) => { if (n.alive) apply(n); });
  const l = nodes.find((n) => n.alive && n.state === "leader");
  if (l && l.commit > lastCommitLogged) {
    const e = l.log[l.commit - 1];
    if (e && e.cmd !== "no-op") log(`Index ${l.commit} (${e.cmd}) committed: a majority stores it.`, "hi");
    lastCommitLogged = l.commit;
  }
}

let lastFrame = performance.now(), uiTick = 0;
function frame(t) {
  const dt = Math.min(64, t - lastFrame); lastFrame = t;
  if (!paused) step(dt * speed);
  renderCluster();
  if (++uiTick % 6 === 0) renderPanels();
  requestAnimationFrame(frame);
}

// ---------------------------------------------------------------- rendering
const NS = "http://www.w3.org/2000/svg";
const svg = $("#cluster");
let pos = {};
function el(tag, attrs, parent) {
  const e = document.createElementNS(NS, tag);
  for (const k in attrs) e.setAttribute(k, attrs[k]);
  if (parent) parent.appendChild(e);
  return e;
}
function layout() {
  pos = {};
  const cx = 300, cy = 240, r = nodes.length === 3 ? 140 : 160;
  nodes.forEach((n, i) => {
    const a = -Math.PI / 2 + (i * 2 * Math.PI) / nodes.length;
    pos[n.id] = { x: cx + r * Math.cos(a), y: cy + r * Math.sin(a) };
  });
}
const css = (v) => getComputedStyle(document.documentElement).getPropertyValue(v).trim();
const MSG_COLOR = { AppendEntries: "--ae", PreVote: "--pre", PreVoteResp: "--pre", RequestVote: "--vote", VoteResp: "--vote", AppendResp: "--ae" };
const TERM_COLORS = ["#00add8", "#f2933d", "#b48cff", "#3fbf7f", "#f2555a", "#e6c84a", "#ff7eb6", "#5fd3c6"];
const termColor = (t) => TERM_COLORS[(t - 1) % TERM_COLORS.length];

function arc(cx, cy, r, frac) {
  frac = Math.max(0, Math.min(0.9999, frac));
  const a0 = -Math.PI / 2, a1 = a0 + frac * 2 * Math.PI;
  const x0 = cx + r * Math.cos(a0), y0 = cy + r * Math.sin(a0), x1 = cx + r * Math.cos(a1), y1 = cy + r * Math.sin(a1);
  return `M${x0},${y0} A${r},${r} 0 ${frac > 0.5 ? 1 : 0} 1 ${x1},${y1}`;
}

function renderCluster() {
  svg.replaceChildren();
  const links = el("g", {}, svg);
  for (let i = 0; i < nodes.length; i++) for (let j = i + 1; j < nodes.length; j++) {
    const a = nodes[i], b = nodes[j], pa = pos[a.id], pb = pos[b.id];
    const cut = a.group !== b.group;
    el("line", { x1: pa.x, y1: pa.y, x2: pb.x, y2: pb.y, stroke: cut ? css("--bad") : css("--border"), "stroke-width": 1, "stroke-dasharray": cut ? "3 6" : "", opacity: cut ? 0.5 : 1 }, links);
  }
  // messages
  for (const m of msgs) {
    const a = pos[m.from], b = pos[m.to];
    let p = (now - m.sent) / (m.arrive - m.sent);
    if (m.dropped) p = 1;
    p = Math.max(0, Math.min(1, p));
    const x = a.x + (b.x - a.x) * p, y = a.y + (b.y - a.y) * p;
    const isResp = /Resp$/.test(m.type);
    const hb = m.type === "AppendEntries" && m.body.entries.length === 0;
    const color = m.dropped ? css("--bad") : css(hb ? "--hb" : MSG_COLOR[m.type]);
    if (m.dropped) {
      const g = el("g", { opacity: Math.max(0, 1 - (now - m.arrive) / 300) }, svg);
      el("path", { d: `M${x - 5},${y - 5}L${x + 5},${y + 5}M${x + 5},${y - 5}L${x - 5},${y + 5}`, stroke: color, "stroke-width": 2.5 }, g);
      continue;
    }
    const sending = !hb && m.type === "AppendEntries";
    el("circle", { cx: x, cy: y, r: isResp ? 3.5 : sending ? 7 : 5.5, fill: isResp ? "none" : color, stroke: color, "stroke-width": isResp ? 2 : 0 }, svg);
    if (sending) {
      const t = el("text", { x, y: y + 3.5, "text-anchor": "middle", "font-size": 9, "font-weight": 700, fill: "#04222b" }, svg);
      t.textContent = m.body.entries.length;
    }
  }
  // nodes
  for (const n of nodes) {
    const { x, y } = pos[n.id];
    const g = el("g", { class: "node", tabindex: 0, role: "button", "aria-label": `${n.id}, ${n.alive ? n.state : "crashed"}, term ${n.term}` }, svg);
    g.addEventListener("click", () => select(n.id));
    g.addEventListener("keydown", (e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); select(n.id); } });
    const R = 36;
    const fill = !n.alive ? "#1a1f27" : n.state === "leader" ? css("--leader") : n.state === "candidate" || n.state === "precandidate" ? "#3a2e14" : css("--surface-2");
    if (n.id === selected) el("circle", { cx: x, cy: y, r: R + 13, fill: "none", stroke: css("--text"), "stroke-width": 1.5, "stroke-dasharray": "2 4" }, g);
    if (n.group) el("circle", { cx: x, cy: y, r: R + 18, fill: "none", stroke: css("--bad"), "stroke-width": 2, "stroke-dasharray": "6 5" }, g);
    el("circle", { class: "body", cx: x, cy: y, r: R, fill, stroke: !n.alive ? css("--down") : n.state === "leader" ? css("--leader") : n.state === "follower" ? css("--border") : css("--cand"), "stroke-width": 2, "stroke-dasharray": n.alive ? "" : "4 4" }, g);
    if (n.alive && n.state !== "leader") {
      const frac = 1 - (n.deadline - now) / n.timeoutLen;
      el("path", { d: arc(x, y, R + 6, frac), fill: "none", stroke: n.state === "follower" ? css("--muted") : css("--cand"), "stroke-width": 3, "stroke-linecap": "round" }, g);
    }
    const dark = n.alive && n.state === "leader";
    const t1 = el("text", { x, y: y - 3, "text-anchor": "middle", "font-size": 16, "font-weight": 700, fill: dark ? "#04222b" : n.alive ? css("--text") : css("--down") }, g);
    t1.textContent = n.id;
    const t2 = el("text", { x, y: y + 14, "text-anchor": "middle", "font-size": 10.5, fill: dark ? "#04222b" : css("--muted") }, g);
    t2.textContent = n.alive ? `term ${n.term}` : "down";
    const label = !n.alive ? "crashed" : n.state === "precandidate" ? "pre-vote" : n.state;
    const ly = y > 240 ? y + R + 30 : y - R - 24;
    const t3 = el("text", { x, y: ly, "text-anchor": "middle", "font-size": 11, "font-weight": 600, fill: !n.alive ? css("--down") : n.state === "leader" ? css("--leader") : n.state === "follower" ? css("--muted") : css("--cand") }, g);
    t3.textContent = label + (n.state === "candidate" ? ` ${n.votes.size}/${nodes.length}` : n.state === "precandidate" ? ` ${n.preVotes.size}/${nodes.length}` : "");
  }
}

function renderPanels() {
  // status line
  const leaders = nodes.filter((n) => n.alive && n.state === "leader");
  const st = $("#status");
  const realLeader = leaders.find((l) => nodes.filter((p) => reachable(l, p)).length >= majority());
  if (realLeader) st.innerHTML = `<span class="dot" style="background:var(--ok)"></span>Leader ${realLeader.id}, term ${realLeader.term} · commit index ${realLeader.commit}`;
  else if (leaders.length) st.innerHTML = `<span class="dot" style="background:var(--cand)"></span>${leaders[0].id} thinks it's leader but can't reach a majority`;
  else st.innerHTML = `<span class="dot" style="background:var(--bad)"></span>No leader · election in progress`;

  // logs
  const maxLen = Math.max(1, ...nodes.map((n) => n.log.length));
  const show = 14, start = Math.max(1, maxLen - show + 1);
  let html = `<div class="idx"><span></span><div class="cells">`;
  for (let i = start; i < start + show; i++) html += `<span>${i <= maxLen ? i : ""}</span>`;
  html += `</div></div>`;
  for (const n of nodes) {
    html += `<div class="logrow ${n.state === "leader" && n.alive ? "leader" : ""} ${n.alive ? "" : "dead"}"><span class="who">${n.id}</span><div class="cells">`;
    for (let i = start; i < start + show; i++) {
      const e = n.log[i - 1];
      if (!e) { html += `<span class="cell gap"></span>`; continue; }
      const c = termColor(e.term);
      const committed = i <= n.commit;
      html += `<span class="cell ${committed ? "" : "unc"}" style="background:${c};border-color:${c}" title="index ${i} · term ${e.term} · ${e.cmd}${committed ? " · committed" : " · not committed"}">${e.term}</span>`;
    }
    html += `</div></div>`;
  }
  $("#logs").innerHTML = html;

  // key-value
  const keys = [...new Set(nodes.flatMap((n) => Object.keys(n.kv)))].sort();
  if (!keys.length) $("#kv").innerHTML = `<p class="empty">Nothing written yet. Press <b>PUT a key</b>.</p>`;
  else {
    let t = `<table><tr><th>key</th>${nodes.map((n) => `<th>${n.id}</th>`).join("")}</tr>`;
    for (const k of keys) t += `<tr><td>${k}</td>${nodes.map((n) => k in n.kv ? `<td>${n.kv[k]}</td>` : `<td class="miss">–</td>`).join("")}</tr>`;
    $("#kv").innerHTML = t + `</table>`;
  }

  // events
  $("#events").innerHTML = events.slice(-40).reverse().map((e) => `<li class="${e.cls || ""}"><time>${(e.t / 1000).toFixed(1)}s</time><span>${e.text}</span></li>`).join("");

  // toolbar
  const s = byId(selected);
  $("#sel-name").textContent = s ? s.id : "none";
  $("#crash").disabled = $("#isolate").disabled = !s;
  $("#timeout").disabled = !s || !s.alive || s.state === "leader";
  $("#crash").textContent = s && !s.alive ? "Restart" : "Crash";
  $("#isolate").textContent = s && s.group ? "Reconnect" : "Isolate";
}
function renderAll() { renderCluster(); renderPanels(); }

function log(text, cls) { events.push({ t: now, text, cls }); if (events.length > 200) events.shift(); }
function select(id) { selected = selected === id ? null : id; renderAll(); }

// ---------------------------------------------------------------- guided scenarios
function later(ms, fn) { scenarioTimers.push(setTimeout(fn, ms / speed)); }
function waitForLeader(fn, tries = 60) {
  const l = nodes.find((n) => n.alive && n.state === "leader" && n.group === 0);
  if (l) return fn(l);
  if (tries > 0) scenarioTimers.push(setTimeout(() => waitForLeader(fn, tries - 1), 250));
}
const scenarios = {
  crash() {
    waitForLeader((l) => {
      select(l.id); log(`Scenario: crashing the leader ${l.id}. Watch the follower rings.`, "warn");
      crashOrRestart(l);
      later(7000, () => { log(`Scenario: restarting ${l.id}. It rejoins as a follower.`, "warn"); crashOrRestart(l); });
    });
  },
  write() {
    waitForLeader(() => { for (let i = 0; i < 5; i++) later(i * 900, put); });
  },
  partition() {
    waitForLeader((l) => {
      const f = nodes.find((n) => n !== l && n.alive);
      const pv = $("#prevote").checked;
      select(f.id);
      log(`Scenario: isolating ${f.id} with Pre-Vote ${pv ? "ON" : "OFF"}. Watch its term${pv ? " stay put" : " climb"}.`, "warn");
      toggleIsolate(f);
      later(9000, () => {
        log(`Scenario: reconnecting ${f.id}. ${pv ? "The leader should keep its job." : "Its higher term will force the leader to step down."}`, "warn");
        toggleIsolate(f);
      });
      later(14000, () => log(`Scenario done. Flip the Pre-Vote switch and run it again to compare.`, "warn"));
    });
  },
};

// ---------------------------------------------------------------- wiring
$("#put").addEventListener("click", put);
$("#crash").addEventListener("click", () => { const s = byId(selected); if (s) crashOrRestart(s); });
$("#isolate").addEventListener("click", () => { const s = byId(selected); if (s) toggleIsolate(s); });
$("#timeout").addEventListener("click", () => { const s = byId(selected); if (s) forceTimeout(s); });
$("#pause").addEventListener("click", (e) => { paused = !paused; e.target.setAttribute("aria-pressed", paused); e.target.textContent = paused ? "Resume" : "Pause"; });
$("#speed").addEventListener("input", (e) => { speed = Number(e.target.value); });
$("#reset").addEventListener("click", reset);
$("#size").addEventListener("change", reset);
$("#prevote").addEventListener("change", (e) => log(`Pre-Vote turned ${e.target.checked ? "on" : "off"}.`));
document.querySelectorAll("[data-scenario]").forEach((b) => b.addEventListener("click", () => {
  reset();
  b.classList.add("on");
  scenarios[b.dataset.scenario]();
}));
document.addEventListener("keydown", (e) => {
  if (e.target.closest("input, select, textarea")) return;
  if (e.key === "p") $("#put").click();
  if (e.key === " " && e.target === document.body) { e.preventDefault(); $("#pause").click(); }
});

reset();
requestAnimationFrame(frame);

// Exposed for the headless check in CI.
window.__raft = { nodes: () => nodes, step, put, crashOrRestart, toggleIsolate, majority };
