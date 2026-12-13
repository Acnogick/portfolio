"use strict";
// Pulse Chat: realtime chat demo.
// The "server" and "socket" run in the browser so the demo works on a static host,
// but the client logic (optimistic send, acks, ordering by server sequence,
// gap detection, resume after reconnect, outbox) is the same as against a real WebSocket.
const PEOPLE = {
    alex: { name: "Alex", color: "#6d5efc" },
    maya: { name: "Maya", color: "#f0607a" },
};
const lab = { latency: 250, shuffle: true };
const $ = (sel, root = document) => root.querySelector(sel);
const uid = () => Math.random().toString(36).slice(2, 10);
const wait = (ms) => new Promise(r => setTimeout(r, ms));
const jitter = () => lab.latency * (lab.shuffle ? 0.3 + Math.random() * 1.6 : 1);
function log(text, tone = "info") {
    const box = $("#log");
    const row = document.createElement("div");
    row.className = "log-row " + tone;
    const time = new Date().toLocaleTimeString("en-US", { hour12: false });
    row.innerHTML = `<span>${time}</span>${text}`;
    box.prepend(row);
    while (box.children.length > 60)
        box.lastElementChild?.remove();
}
// ---------- mock server ----------
class MockServer {
    constructor() {
        this.msgs = [];
        this.seq = 0;
        this.sockets = new Map();
        const lines = [
            ["maya", "Hey! Saw you also like hiking 🏔"],
            ["alex", "Yes! Mostly weekend trips. You?"],
            ["maya", "Same. Last month I did the Lake Trail loop"],
            ["alex", "Nice, how long did it take?"],
            ["maya", "About 6 hours with breaks"],
            ["alex", "That's a solid day"],
        ];
        const start = Date.now() - 1000 * 60 * 60 * 30;
        for (let i = 0; i < 48; i++) {
            const [from, text] = lines[i % lines.length];
            this.msgs.push({ clientId: uid(), seq: ++this.seq, from, kind: "text", text, at: start + i * 60000 * 30, status: "read" });
        }
    }
    connect(user, sock) { this.sockets.set(user, sock); }
    disconnect(user) { this.sockets.delete(user); }
    other(u) { return u === "alex" ? "maya" : "alex"; }
    push(to, ev) { this.sockets.get(to)?.deliver(ev); }
    receive(from, ev) {
        if (ev.t === "send") {
            // idempotent: a resent message (same clientId) gets the same seq
            const dup = this.msgs.find(m => m.clientId === ev.msg.clientId);
            const stored = dup ?? { ...ev.msg, seq: ++this.seq, at: Date.now(), status: "sent" };
            if (!dup)
                this.msgs.push(stored);
            this.push(from, { t: "ack", clientId: stored.clientId, seq: stored.seq, at: stored.at });
            if (!dup)
                this.push(this.other(from), { t: "msg", msg: { ...stored } });
        }
        else if (ev.t === "receipt") {
            const m = this.msgs.find(x => x.seq === ev.seq);
            if (m) {
                m.status = ev.status;
                this.push(m.from, { t: "receipt", seq: ev.seq, status: ev.status });
            }
        }
        else if (ev.t === "typing") {
            this.push(this.other(from), { t: "typing", from });
        }
        else if (ev.t === "resume") {
            const missed = this.msgs.filter(m => m.seq > ev.afterSeq);
            this.push(from, { t: "history", msgs: missed.map(m => ({ ...m })), hasMore: false, mode: "resume" });
        }
        else if (ev.t === "page") {
            const older = this.msgs.filter(m => m.seq < ev.beforeSeq);
            const page = older.slice(-20);
            this.push(from, { t: "history", msgs: page.map(m => ({ ...m })), hasMore: older.length > 20, mode: "page" });
        }
    }
}
class MockSocket {
    constructor(server, user) {
        this.server = server;
        this.user = user;
        this.open = false;
        this.onopen = () => { };
        this.onclose = () => { };
        this.onmessage = (_) => { };
        // client -> server keeps FIFO order, like a single TCP connection
        this.upAt = 0;
    }
    async connect() {
        await wait(300 + Math.random() * 400);
        this.open = true;
        this.server.connect(this.user, this);
        this.onopen();
    }
    drop() {
        if (!this.open)
            return;
        this.open = false;
        this.server.disconnect(this.user);
        this.onclose();
    }
    send(ev) {
        if (!this.open)
            throw new Error("socket closed");
        this.upAt = Math.max(Date.now(), this.upAt) + lab.latency * (0.3 + Math.random() * 0.4);
        setTimeout(() => this.open && this.server.receive(this.user, ev), this.upAt - Date.now());
    }
    // server -> client: with jitter on, events may overtake each other (e.g. fan-out through several nodes)
    deliver(ev) {
        setTimeout(() => this.open && this.onmessage(ev), jitter());
    }
}
// ---------- chat client ----------
class ChatClient {
    constructor(server, me, root) {
        this.server = server;
        this.me = me;
        this.msgs = new Map();
        this.lastSeq = 0;
        this.oldestSeq = Infinity;
        this.hasMore = true;
        this.outbox = [];
        this.online = true;
        this.retry = 0;
        this.typingTimer = 0;
        this.lastTypingSent = 0;
        this.loadingPage = false;
        this.recStart = 0;
        this.el = root;
        this.list = $(".msgs", root);
        this.input = $("input.compose", root);
        this.sock = this.makeSocket();
        this.bindUI();
        this.sock.connect();
    }
    get peer() { return this.me === "alex" ? "maya" : "alex"; }
    makeSocket() {
        const s = new MockSocket(this.server, this.me);
        s.onopen = () => {
            this.retry = 0;
            this.setConn("online");
            log(`${PEOPLE[this.me].name}: connected, resume after #${this.lastSeq}`, "ok");
            if (this.lastSeq === 0)
                s.send({ t: "page", beforeSeq: Number.MAX_SAFE_INTEGER });
            else
                s.send({ t: "resume", afterSeq: this.lastSeq });
            this.flushOutbox();
        };
        s.onclose = () => {
            this.setConn("offline");
            log(`${PEOPLE[this.me].name}: connection lost`, "warn");
            this.scheduleReconnect();
        };
        s.onmessage = ev => this.onEvent(ev);
        return s;
    }
    scheduleReconnect() {
        if (!this.online)
            return;
        const delay = Math.min(8000, 500 * 2 ** this.retry) * (0.7 + Math.random() * 0.6);
        this.retry++;
        this.setConn("reconnecting", Math.round(delay / 100) / 10);
        setTimeout(() => {
            if (!this.online || this.sock.open)
                return;
            this.sock = this.makeSocket();
            this.sock.connect();
        }, delay);
    }
    setOnline(on) {
        this.online = on;
        if (!on)
            this.sock.drop();
        else if (!this.sock.open) {
            this.retry = 0;
            this.scheduleReconnect();
        }
    }
    flushOutbox() {
        // resend every message the server has not acked yet, in the order the user wrote them
        this.outbox = [];
        const pending = [...this.msgs.values()].filter(m => m.from === this.me && !m.seq).sort((a, b) => a.at - b.at);
        if (pending.length)
            log(`${PEOPLE[this.me].name}: resending ${pending.length} unacked message(s) in order`);
        pending.forEach(m => this.transmit(m));
    }
    transmit(m) {
        if (!this.sock.open) {
            this.outbox.push(m);
            return;
        }
        this.sock.send({ t: "send", msg: { ...m } });
        // if no ack in 5s, queue again; server dedupes by clientId
        setTimeout(() => {
            const cur = this.msgs.get(m.clientId);
            if (cur && !cur.seq && this.sock.open)
                this.flushOutbox();
        }, 5000);
    }
    send(partial) {
        const m = { clientId: uid(), from: this.me, at: Date.now(), status: "sending", ...partial };
        this.msgs.set(m.clientId, m);
        this.render(true);
        this.transmit(m);
    }
    onEvent(ev) {
        if (ev.t === "ack") {
            const m = this.msgs.get(ev.clientId);
            if (m && !m.seq) {
                m.seq = ev.seq;
                m.at = ev.at;
                m.status = "sent";
                this.bumpSeq(ev.seq);
                this.render();
            }
        }
        else if (ev.t === "msg") {
            this.ingest([ev.msg]);
            this.sock.send({ t: "receipt", seq: ev.msg.seq, status: "delivered" });
            this.markRead();
            $(".typing", this.el).classList.remove("show");
        }
        else if (ev.t === "receipt") {
            for (const m of this.msgs.values()) {
                if (m.seq === ev.seq && m.from === this.me && rank(ev.status) > rank(m.status))
                    m.status = ev.status;
            }
            this.render();
        }
        else if (ev.t === "typing") {
            const t = $(".typing", this.el);
            t.classList.add("show");
            clearTimeout(this.typingTimer);
            this.typingTimer = window.setTimeout(() => t.classList.remove("show"), 3000);
        }
        else if (ev.t === "history") {
            const atTop = ev.mode === "page" && this.lastSeq > 0;
            const prevH = this.list.scrollHeight;
            this.ingest(ev.msgs);
            if (ev.mode === "page") {
                this.hasMore = ev.hasMore;
                this.loadingPage = false;
            }
            if (ev.mode === "resume" && ev.msgs.length) {
                log(`${PEOPLE[this.me].name}: synced ${ev.msgs.length} missed message(s)`, "ok");
                this.markRead();
            }
            if (atTop)
                this.list.scrollTop = this.list.scrollHeight - prevH;
            else
                this.list.scrollTop = this.list.scrollHeight;
        }
    }
    ingest(arr) {
        let maxIncoming = 0;
        for (const m of arr) {
            const existing = [...this.msgs.values()].find(x => x.clientId === m.clientId);
            if (existing) {
                if (!existing.seq)
                    existing.seq = m.seq;
                continue;
            }
            this.msgs.set(m.clientId, { ...m });
            maxIncoming = Math.max(maxIncoming, m.seq);
            this.oldestSeq = Math.min(this.oldestSeq, m.seq);
        }
        // gap detection: an event arrived before an earlier one, ask the server for what we missed
        if (arr.length === 1 && maxIncoming > this.lastSeq + 1 && this.lastSeq > 0) {
            log(`${PEOPLE[this.me].name}: gap detected (#${this.lastSeq} → #${maxIncoming}), resyncing`, "warn");
            this.sock.send({ t: "resume", afterSeq: this.lastSeq });
        }
        this.bumpSeq(maxIncoming);
        this.render(true);
    }
    bumpSeq(s) {
        // lastSeq only advances over a contiguous run so resume never skips messages
        const seqs = new Set([...this.msgs.values()].map(m => m.seq).filter(Boolean));
        let n = this.lastSeq;
        while (seqs.has(n + 1))
            n++;
        if (this.lastSeq === 0)
            n = Math.max(n, s);
        this.lastSeq = n;
    }
    markRead() {
        if (document.hidden)
            return;
        for (const m of this.msgs.values()) {
            if (m.from === this.peer && m.seq && m.status !== "read") {
                m.status = "read";
                if (this.sock.open)
                    this.sock.send({ t: "receipt", seq: m.seq, status: "read" });
            }
        }
    }
    setConn(state, secs) {
        const b = $(".conn", this.el);
        b.className = "conn " + state;
        b.textContent = state === "online" ? "Online" : state === "offline" ? "Offline" : `Reconnecting in ${secs}s`;
    }
    bindUI() {
        const form = $("form", this.el);
        form.addEventListener("submit", e => {
            e.preventDefault();
            const text = this.input.value.trim();
            if (!text)
                return;
            this.input.value = "";
            this.send({ kind: "text", text });
        });
        this.input.addEventListener("input", () => {
            if (Date.now() - this.lastTypingSent > 1500 && this.sock.open) {
                this.lastTypingSent = Date.now();
                this.sock.send({ t: "typing" });
            }
        });
        $(".photo-in", this.el).addEventListener("change", e => {
            const f = e.target.files?.[0];
            if (f)
                this.send({ kind: "photo", url: URL.createObjectURL(f) });
            e.target.value = "";
        });
        $(".mic", this.el).addEventListener("click", () => this.toggleVoice());
        this.list.addEventListener("scroll", () => {
            if (this.list.scrollTop < 40 && this.hasMore && !this.loadingPage && this.sock.open && this.oldestSeq !== Infinity) {
                this.loadingPage = true;
                $(".loader", this.el).classList.add("show");
                this.sock.send({ t: "page", beforeSeq: this.oldestSeq });
                log(`${PEOPLE[this.me].name}: loading older messages before #${this.oldestSeq}`);
            }
        });
        $(".net-toggle", this.el).addEventListener("click", ev => {
            const btn = ev.currentTarget;
            const goOff = btn.dataset.on === "1";
            btn.dataset.on = goOff ? "0" : "1";
            btn.textContent = goOff ? "Reconnect" : "Drop connection";
            this.setOnline(!goOff);
        });
    }
    async toggleVoice() {
        const btn = $(".mic", this.el);
        if (this.recorder && this.recorder.state === "recording") {
            this.recorder.stop();
            return;
        }
        try {
            const stream = await navigator.mediaDevices.getUserMedia({ audio: true });
            const chunks = [];
            this.recorder = new MediaRecorder(stream);
            this.recorder.ondataavailable = e => chunks.push(e.data);
            this.recorder.onstop = () => {
                stream.getTracks().forEach(t => t.stop());
                btn.classList.remove("rec");
                const duration = Math.max(1, Math.round((Date.now() - this.recStart) / 1000));
                this.send({ kind: "voice", url: URL.createObjectURL(new Blob(chunks)), duration, transcript: "Transcript appears here once the speech-to-text service returns it." });
            };
            this.recStart = Date.now();
            this.recorder.start();
            btn.classList.add("rec");
        }
        catch {
            // no microphone permission: send a sample voice note so the UI can still be reviewed
            this.send({ kind: "voice", duration: 7, transcript: "Sample voice note: want to grab coffee before the hike on Saturday?" });
        }
    }
    render(stick = false) {
        const nearBottom = this.list.scrollHeight - this.list.scrollTop - this.list.clientHeight < 80;
        const sorted = [...this.msgs.values()].sort((a, b) => {
            if (a.seq && b.seq)
                return a.seq - b.seq;
            if (a.seq)
                return -1;
            if (b.seq)
                return 1;
            return a.at - b.at;
        });
        let html = "";
        let lastDay = "";
        for (const m of sorted) {
            const day = new Date(m.at).toLocaleDateString("en-US", { weekday: "short", month: "short", day: "numeric" });
            if (day !== lastDay) {
                html += `<div class="day">${day}</div>`;
                lastDay = day;
            }
            const mine = m.from === this.me;
            const time = new Date(m.at).toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit" });
            let body = "";
            if (m.kind === "text")
                body = esc(m.text || "");
            else if (m.kind === "photo")
                body = `<img src="${m.url}" alt="Photo">`;
            else
                body = `<div class="voice">${m.url ? `<audio controls src="${m.url}"></audio>` : `<div class="wave"><b>▶</b>${"<i></i>".repeat(18)}</div>`}<small>0:${String(m.duration).padStart(2, "0")}</small><p>${esc(m.transcript || "")}</p></div>`;
            html += `<div class="row ${mine ? "me" : "them"}"><div class="bubble ${m.kind}">${body}<div class="meta">${time}${mine ? ticks(m.status) : ""}</div></div></div>`;
        }
        this.list.innerHTML = html;
        $(".loader", this.el).classList.toggle("show", this.loadingPage);
        if (stick || nearBottom)
            this.list.scrollTop = this.list.scrollHeight;
    }
}
function rank(s) { return ["failed", "sending", "sent", "delivered", "read"].indexOf(s); }
function esc(s) { return s.replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c])); }
function ticks(s) {
    if (s === "sending")
        return `<span class="tick clock" title="Sending">◷</span>`;
    if (s === "sent")
        return `<span class="tick" title="Sent">✓</span>`;
    if (s === "delivered")
        return `<span class="tick" title="Delivered">✓✓</span>`;
    if (s === "read")
        return `<span class="tick read" title="Read">✓✓</span>`;
    return `<span class="tick fail">!</span>`;
}
// ---------- boot ----------
const server = new MockServer();
const clients = {
    alex: new ChatClient(server, "alex", $("#pane-alex")),
    maya: new ChatClient(server, "maya", $("#pane-maya")),
};
$("#latency").addEventListener("input", e => {
    lab.latency = +e.target.value;
    $("#latency-val").textContent = lab.latency + " ms";
});
$("#shuffle").addEventListener("change", e => { lab.shuffle = e.target.checked; });
document.querySelectorAll(".tabs button").forEach(b => b.addEventListener("click", () => {
    document.querySelectorAll(".tabs button").forEach(x => x.classList.toggle("active", x === b));
    document.body.dataset.tab = b.dataset.tab;
}));
void clients;
log("Demo started: two clients connected to an in-browser mock server", "ok");
