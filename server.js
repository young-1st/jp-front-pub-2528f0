const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');
const UUID = (process.env.FRONT_UUID || '').replace(/-/g, '');
const server = http.createServer((req, res) => { res.writeHead(200); res.end('ok'); });
const wss = new WebSocketServer({ server });
wss.on('connection', (ws) => {
  let conn = null, queue = [], headerDone = false;
  ws.on('message', (data) => {
    if (!headerDone) {
      headerDone = true;
      try {
        const want = Buffer.from(UUID, 'hex');
        if (!data.slice(1, 17).equals(want)) { ws.close(); return; }
        let off = 17;
        off += 1 + data[off];
        off += 1;
        const port = data.readUInt16BE(off); off += 2;
        const atype = data[off]; off += 1;
        let host = '';
        if (atype === 1) { host = [...data.slice(off, off + 4)].join('.'); off += 4; }
        else if (atype === 2) { const len = data[off]; off += 1; host = data.slice(off, off + len).toString(); off += len; }
        else if (atype === 3) { const p = []; for (let i = 0; i < 8; i++) { p.push(data.readUInt16BE(off).toString(16)); off += 2; } host = p.join(':'); }
        const rest = data.slice(off);
        conn = net.connect(port, host, () => {
          ws.send(Buffer.from([0, 0]));
          if (rest.length) conn.write(rest);
          for (const q of queue) conn.write(q);
          queue = [];
        });
        conn.on('data', (d) => { if (ws.readyState === 1) ws.send(d); });
        conn.on('close', () => { try { ws.close(); } catch {} });
        conn.on('error', () => { try { ws.close(); } catch {} });
      } catch { try { ws.close(); } catch {} }
    } else if (conn && conn.writable) conn.write(data);
    else queue.push(data);
  });
  ws.on('close', () => { try { conn && conn.destroy(); } catch {} });
});
server.listen(process.env.PORT || 10000);
