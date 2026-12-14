const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const UUID = (process.env.UUID || '').toLowerCase();
// 节点清单：域名|中文备注，多个用逗号分隔。部署拿到域名后填这里或用环境变量 NODES 覆盖
const NODES = process.env.NODES || 'us-west-production-a48c1ebf.up.railway.app|美国加利福尼亚机房,sg-production-5fc81f83.up.railway.app|新加坡机房';

function uuidToBytes(u) {
  return Buffer.from(u.replace(/-/g, ''), 'hex');
}

const server = http.createServer((req, res) => {
  if (req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
  } else if (req.url === '/sub') {
    const links = NODES.split(',').filter(Boolean).map((entry) => {
      const [domain, name] = entry.split('|');
      return `vless://${UUID}@${domain}:443?encryption=none&security=tls&type=ws&host=${domain}&path=%2Fws#${encodeURIComponent(name || domain)}`;
    });
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end(Buffer.from(links.join('\n')).toString('base64'));
  } else {
    res.writeHead(404);
    res.end('not found');
  }
});

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws) => {
  ws.once('message', (msg) => {
    try {
      const buf = Buffer.isBuffer(msg) ? msg : Buffer.from(msg);
      // VLESS 头: version(1) uuid(16) addonLen(1) addon cmd(1) port(2) addrType(1) addr
      if (buf.length < 24 || buf[0] !== 0) return ws.close();
      if (!buf.subarray(1, 17).equals(uuidToBytes(UUID))) return ws.close();
      let off = 18 + buf[17];
      const cmd = buf[off]; off += 1;
      if (cmd !== 1) return ws.close(); // 只支持 TCP
      const port = buf.readUInt16BE(off); off += 2;
      const addrType = buf[off]; off += 1;
      let host;
      if (addrType === 1) { host = [...buf.subarray(off, off + 4)].join('.'); off += 4; }
      else if (addrType === 2) { const len = buf[off]; host = buf.subarray(off + 1, off + 1 + len).toString(); off += 1 + len; }
      else if (addrType === 3) {
        const parts = [];
        for (let i = 0; i < 8; i++) parts.push(buf.readUInt16BE(off + i * 2).toString(16));
        host = parts.join(':'); off += 16;
      } else return ws.close();
      const payload = buf.subarray(off);

      const tcp = net.connect(port, host, () => {
        ws.send(Buffer.from([0, 0])); // VLESS 响应头
        if (payload.length) tcp.write(payload);
        ws.on('message', (d) => tcp.write(d));
        tcp.on('data', (d) => { if (ws.readyState === 1) ws.send(d); });
      });
      tcp.on('error', () => ws.close());
      tcp.on('close', () => ws.close());
      ws.on('close', () => tcp.destroy());
      ws.on('error', () => tcp.destroy());
    } catch (e) { ws.close(); }
  });
});

server.listen(PORT, () => console.log('listening on', PORT));
