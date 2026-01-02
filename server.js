import http from 'http';
import { WebSocketServer } from 'ws';

/**
 * Simple WS relay:
 * - ESP32 connects to wss://<render-host>/control?role=device&id=cam1
 * - Browser connects to wss://<render-host>/control?role=ui&id=cam1
 * - Server forwards ui -> device messages (and optional device -> ui status)
 *
 * Notes:
 * - Render provides PORT as an env var.
 * - We use a single HTTP server and upgrade to WS manually so we can gate by path.
 */

const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
	if (req.url === '/health') {
		res.writeHead(200, { 'content-type': 'text/plain' });
		res.end('ok\n');
		return;
	}
	res.writeHead(200, { 'content-type': 'text/plain' });
	res.end('WS relay running. Use /control\n');
});

// IMPORTANT: noServer mode so we can route upgrades by pathname
const wss = new WebSocketServer({ noServer: true });

// roomId => { device: ws|null, uis: Set<ws> }
const rooms = new Map();

function getRoom(id) {
	if (!rooms.has(id)) rooms.set(id, { device: null, uis: new Set() });
	return rooms.get(id);
}

function safeJsonParse(s) {
	try {
		return JSON.parse(s);
	} catch {
		return null;
	}
}

server.on('upgrade', (req, socket, head) => {
	const url = new URL(req.url, `http://${req.headers.host}`);
	const pathname = url.pathname;

	if (pathname !== '/control') {
		socket.destroy();
		return;
	}

	wss.handleUpgrade(req, socket, head, (ws) => {
		wss.emit('connection', ws, req, url);
	});
});

wss.on('connection', (ws, req, url) => {
	// Example: /control?role=device&id=cam1
	const role = url.searchParams.get('role') || 'ui';
	const id = url.searchParams.get('id') || 'default';

	const room = getRoom(id);

	ws._meta = { role, id };
	ws.isAlive = true;

	ws.on('pong', () => (ws.isAlive = true));

	// Register
	if (role === 'device') {
		// only one device per room
		if (room.device && room.device.readyState === 1) {
			room.device.close(1013, 'Device replaced');
		}
		room.device = ws;

		// tell UIs device is online
		for (const ui of room.uis) {
			if (ui.readyState === 1) ui.send(JSON.stringify({ type: 'device_status', online: true }));
		}
	} else {
		room.uis.add(ws);
		// tell UI if device already online
		const online = !!(room.device && room.device.readyState === 1);
		ws.send(JSON.stringify({ type: 'device_status', online }));
	}

	ws.on('message', (buf) => {
		const msgStr = buf.toString('utf8');
		const msg = safeJsonParse(msgStr);

		// If it's not JSON, ignore (keeps it robust)
		if (!msg) return;

		// UI -> Device: forward servo commands
		if (role === 'ui') {
			if (!room.device || room.device.readyState !== 1) {
				ws.send(JSON.stringify({ type: 'error', message: 'device_offline' }));
				return;
			}

			// Expected:
			// { type:"set", pan:90, tilt:65, aux:65 }
			// We forward it unchanged.
			room.device.send(JSON.stringify(msg));
			return;
		}

		// Device -> UI: forward status/telemetry if you want it
		if (role === 'device') {
			// Example device might send {type:"ack", pan:..., tilt:...}
			for (const ui of room.uis) {
				if (ui.readyState === 1) ui.send(JSON.stringify(msg));
			}
		}
	});

	ws.on('close', () => {
		const { role, id } = ws._meta || {};
		const room = rooms.get(id);
		if (!room) return;

		if (role === 'device' && room.device === ws) {
			room.device = null;
			for (const ui of room.uis) {
				if (ui.readyState === 1) ui.send(JSON.stringify({ type: 'device_status', online: false }));
			}
		} else if (role === 'ui') {
			room.uis.delete(ws);
		}

		// cleanup empty rooms
		if (!room.device && room.uis.size === 0) rooms.delete(id);
	});
});

// Keep connections alive (Render can be picky; NATs can be picky)
const interval = setInterval(() => {
	for (const ws of wss.clients) {
		if (ws.isAlive === false) {
			ws.terminate();
			continue;
		}
		ws.isAlive = false;
		ws.ping();
	}
}, 30000);

server.listen(PORT, () => {
	console.log(`WS relay listening on :${PORT}`);
	console.log(`Upgrade path: /control`);
});
