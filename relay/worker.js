import { connect } from 'cloudflare:sockets';
import { DurableObject } from 'cloudflare:workers';

const BROKERS = { hivemq: 'broker.hivemq.com', emqx: 'broker.emqx.io' };
const TOPIC = /^lucky-wheel\/[A-Za-z0-9_-]{1,32}\/[scgj]$/;
const MAX_PACKET = 4096;
const PUB_BURST = 20, PUB_PER_S = 5;

const td = new TextDecoder('utf-8', { fatal: true });

function topicAt(b, p) {
	if (p + 2 > b.length) return null;
	const n = (b[p] << 8) | b[p + 1];
	if (p + 2 + n > b.length) return null;
	try { return [td.decode(b.subarray(p + 2, p + 2 + n)), p + 2 + n]; } catch (e) { return null; }
}

class Gate {
	constructor() {
		this.buf = new Uint8Array(0);
		this.connected = false;
		this.tokens = PUB_BURST;
		this.at = Date.now();
	}
	push(chunk) {
		const b = new Uint8Array(this.buf.length + chunk.length);
		b.set(this.buf);
		b.set(chunk, this.buf.length);
		const out = [];
		let p = 0;
		for (;;) {
			if (b.length - p < 2) break;
			let len = 0, mul = 1, i = p + 1, done = false;
			for (let k = 0; k < 4 && i < b.length; k++, i++) {
				len += (b[i] & 0x7f) * mul;
				mul *= 128;
				if (!(b[i] & 0x80)) { done = true; i++; break; }
			}
			if (!done) {
				if (i - p - 1 >= 4) return null;
				break;
			}
			const total = i - p + len;
			if (total > MAX_PACKET) return null;
			if (b.length - p < total) break;
			const v = this.check(b.subarray(p, p + total), i - p);
			if (v === null) return null;
			if (v) out.push(b.subarray(p, p + total));
			p += total;
		}
		this.buf = b.slice(p);
		if (this.buf.length > MAX_PACKET) return null;
		if (!out.length) return new Uint8Array(0);
		const n = out.reduce((s, x) => s + x.length, 0), r = new Uint8Array(n);
		let o = 0;
		for (const x of out) { r.set(x, o); o += x.length; }
		return r;
	}

	check(pkt, h) {
		const type = pkt[0] >> 4;
		if (!this.connected) {
			if (type !== 1) return null;
			this.connected = true;
			return true;
		}
		switch (type) {
			case 3: {
				const t = topicAt(pkt, h);
				if (!t || !TOPIC.test(t[0])) return null;
				const now = Date.now();
				this.tokens = Math.min(PUB_BURST, this.tokens + (now - this.at) * PUB_PER_S / 1000);
				this.at = now;
				if (this.tokens < 1) return false;
				this.tokens -= 1;
				return true;
			}
			case 8:
			case 10: {
				let p = h + 2, any = false;
				while (p < pkt.length) {
					const t = topicAt(pkt, p);
					if (!t || !TOPIC.test(t[0])) return null;
					p = t[1] + (type === 8 ? 1 : 0);
					any = true;
				}
				return any && p === pkt.length ? true : null;
			}
			case 4: case 5: case 6: case 7:
			case 12: case 14:
				return true;
			default:
				return null;
		}
	}
}

export class ConnLimiter extends DurableObject {
	hit(limit) {
		const now = Date.now();
		if (!this.start || now - this.start >= 60000) { this.start = now; this.n = 0; }
		if (this.n >= limit) return false;
		this.n++;
		return true;
	}
}

async function allowed(env, ip) {
	const limit = parseInt(env.CONNECTS_PER_MIN, 10);
	if (!env.LIMITER || !(limit > 0)) return true;
	try {
		return await env.LIMITER.get(env.LIMITER.idFromName(ip)).hit(limit);
	} catch (e) {
		return true;
	}
}

export default {
	async fetch(request, env) {
		const url = new URL(request.url);
		const host = BROKERS[url.pathname.replace(/^\/+|\/+$/g, '')];
		if (request.headers.get('Upgrade') !== 'websocket') {
			return new Response('Lucky wheel relay. Use wss://' + url.host + '/hivemq or /emqx.\n', { status: host ? 426 : 200 });
		}
		if (!host) return new Response('Unknown broker\n', { status: 404 });
		const origins = String(env.ALLOWED_ORIGINS || '').split(',').map((s) => s.trim()).filter(Boolean);
		const origin = request.headers.get('Origin') || '';
		if (!origins.includes(origin)) return new Response('Origin not allowed\n', { status: 403 });
		if (!(await allowed(env, request.headers.get('CF-Connecting-IP') || 'unknown'))) {
			return new Response('Too many connections, try again in a minute\n', { status: 429, headers: { 'Retry-After': '60' } });
		}

		let socket;
		try { socket = connect({ hostname: host, port: 1883 }); } catch (e) { return new Response('Broker unreachable\n', { status: 502 }); }
		const [client, server] = Object.values(new WebSocketPair());
		server.accept();
		const writer = socket.writable.getWriter();
		const gate = new Gate();
		let closed = false;
		const closeAll = (code, why) => {
			if (closed) return;
			closed = true;
			try { server.close(code, why); } catch (e) {}
			try { socket.close(); } catch (e) {}
		};
		server.addEventListener('message', (e) => {
			if (closed) return;
			const data = typeof e.data === 'string' ? new TextEncoder().encode(e.data) : new Uint8Array(e.data);
			const pass = gate.push(data);
			if (pass === null) { closeAll(1008, 'not allowed'); return; }
			if (pass.length) writer.write(pass).catch(() => closeAll(1011, 'broker write failed'));
		});
		server.addEventListener('close', () => closeAll(1000, ''));
		server.addEventListener('error', () => closeAll(1011, 'client error'));
		(async () => {
			const reader = socket.readable.getReader();
			try {
				for (;;) {
					const { value, done } = await reader.read();
					if (done) break;
					server.send(value);
				}
				closeAll(1000, 'broker closed');
			} catch (e) {
				closeAll(1011, 'broker read failed');
			}
		})();
		const wanted = (request.headers.get('Sec-WebSocket-Protocol') || '').split(',').map((s) => s.trim());
		const headers = wanted.includes('mqtt') ? { 'Sec-WebSocket-Protocol': 'mqtt' } : {};
		return new Response(null, { status: 101, webSocket: client, headers });
	}
};
