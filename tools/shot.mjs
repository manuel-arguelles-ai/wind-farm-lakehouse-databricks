// uso: node tools/shot.mjs <url> <salida.png> [esperaMs] [ancho] [alto]
// Abre una pestaña nueva en el Chrome de debug :9229 por CDP directo (sin adjuntarse a las demás pestañas), captura y la cierra.
const [url, out, wait = '15000', w = '1440', h = '1000'] = process.argv.slice(2);
import fs from 'node:fs';
const t = await (await fetch('http://127.0.0.1:9229/json/new?about:blank', { method: 'PUT' })).json();
const ws = new WebSocket(t.webSocketDebuggerUrl); await new Promise(r => ws.onopen = r);
let id = 0; const pend = new Map();
ws.onmessage = e => { const m = JSON.parse(e.data); if (m.id && pend.has(m.id)) { pend.get(m.id)(m.result ?? m.error); pend.delete(m.id); } };
const send = (method, params = {}) => new Promise(r => { pend.set(++id, r); ws.send(JSON.stringify({ id, method, params })); });
await send('Emulation.setDeviceMetricsOverride', { width: +w, height: +h, deviceScaleFactor: +(process.env.DSF||1), mobile: false });
await send('Page.navigate', { url });
await new Promise(r => setTimeout(r, +wait));
const js = process.env.SHOT_JS; if (js) console.log(JSON.stringify((await send('Runtime.evaluate', { expression: js, returnByValue: true, awaitPromise: true })).result?.value));
if (process.env.SHOT_CLICKS) { for (const par of process.env.SHOT_CLICKS.split(';')) { const [x, y] = par.split(',').map(Number); for (const type of ['mousePressed', 'mouseReleased']) await send('Input.dispatchMouseEvent', { type, x, y, button: 'left', clickCount: 1 }); await new Promise(r => setTimeout(r, 7000)); } }
if (process.env.SHOT_CLICK) { const [x, y] = process.env.SHOT_CLICK.split(',').map(Number); for (const type of ['mousePressed', 'mouseReleased']) await send('Input.dispatchMouseEvent', { type, x, y, button: 'left', clickCount: 1 }); await new Promise(r => setTimeout(r, 6000)); }
const s = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: process.env.SHOT_FULL === '1' });
fs.writeFileSync(out, Buffer.from(s.data, 'base64'));
const info = await send('Runtime.evaluate', { expression: 'document.title + " | " + location.href', returnByValue: true });
console.log(info.result?.value);
ws.close(); await fetch('http://127.0.0.1:9229/json/close/' + t.id);
