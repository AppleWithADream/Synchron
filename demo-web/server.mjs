import {createServer, request} from 'node:http';
import {readFile} from 'node:fs/promises';

const port = Number(process.env.SYNCHRON_DEMO_PORT || 4173);
const gatewayPort = Number(process.env.SYNCHRON_GATEWAY_PORT || 8080);
const files = new Map([
  ['/', ['index.html', 'text/html; charset=utf-8']],
  ['/styles.css', ['styles.css', 'text/css; charset=utf-8']],
  ['/app.js', ['app.js', 'text/javascript; charset=utf-8']],
  ['/icons.png', ['icons.png', 'image/png']],
  ['/favicon.png', ['favicon.png', 'image/png']],
]);
const routes = {
  GET: /^\/(api\/v1\/tasks\/1|search\/v1\/tasks\/1\/(products|documents\/[0-9]{1,32}))$/,
  POST: /^\/api\/v1\/tasks\/1\/(start|stop|check|repair)$/,
};

function problem(res, status, msg) {
  res.writeHead(status, {'Content-Type': 'application/json; charset=utf-8'});
  res.end(JSON.stringify({code: 0, msg}));
}

createServer(async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('X-Content-Type-Options', 'nosniff');
  const origin = req.headers.origin;
  if (req.headers.host !== '127.0.0.1:' + port || (origin && origin !== 'http://' + req.headers.host)) {
    problem(res, 403, '请从本机的 Demo 入口访问。');
    return;
  }
  if (!req.url?.startsWith('/') || req.url.startsWith('//')) {
    problem(res, 400, '请求路径无效。');
    return;
  }
  const url = new URL(req.url, 'http://127.0.0.1');
  const file = files.get(url.pathname);
  if (file && req.method === 'GET') {
    try {
      const body = await readFile(new URL(file[0], import.meta.url));
      res.writeHead(200, {'Content-Type': file[1]});
      res.end(body);
    } catch {
      problem(res, 500, '前端文件读取失败。');
    }
    return;
  }
  if (!routes[req.method]?.test(url.pathname)) {
    problem(res, 404, '该接口不在 Demo 的访问范围内。');
    return;
  }
  const {authorization} = req.headers;
  if (!authorization?.startsWith('Bearer ')) {
    problem(res, 401, '请先输入网关管理令牌。');
    return;
  }
  const upstream = request({
    hostname: '127.0.0.1', port: gatewayPort, method: req.method,
    path: url.pathname + url.search, headers: {authorization, accept: 'application/json'},
  }, reply => {
    res.writeHead(reply.statusCode, {
      'Content-Type': reply.headers['content-type'] || 'application/json',
      'X-Request-Id': reply.headers['x-request-id'] || '',
    });
    reply.on('error', () => res.destroy());
    reply.pipe(res);
  });
  upstream.setTimeout(65_000, () => upstream.destroy(new Error('timeout')));
  upstream.on('error', error => {
    if (res.headersSent) res.destroy();
    else if (error.message === 'timeout') problem(res, 504, '网关响应超时，请刷新状态确认操作结果。');
    else problem(res, 502, '连不上本机网关，请先启动 synchron-gateway。');
  });
  res.on('close', () => upstream.destroy());
  req.resume();
  upstream.end();
}).listen(port, '127.0.0.1', () => {
  console.log('Synchron Demo  http://127.0.0.1:' + port);
});
