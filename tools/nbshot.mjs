// uso: node tools/nbshot.mjs <html> <salida.png> [textoInicio] [textoFin] [ancho]
// Renderiza un notebook exportado (jobs export-run) y captura completo o el tramo entre dos textos.
import { chromium } from '/Users/macdenix/clawd/node_modules/playwright-core/index.mjs';
const [html, out, desde, hasta, ancho = '1100'] = process.argv.slice(2);
const b = await chromium.launch({ channel: 'chrome', headless: true });
const ctx = await b.newContext({ viewport: { width: +ancho, height: 7000 }, deviceScaleFactor: +(process.env.DSF||2) });
const p = await ctx.newPage();
await p.goto('file://' + html); await p.waitForTimeout(6000);
if (!desde) { await p.screenshot({ path: out, fullPage: true }); }
else {
  const y = await p.evaluate(([a, z]) => {
    const find = t => { let best = null; const w = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
      while (w.nextNode()) { if (w.currentNode.textContent.includes(t)) { const r = w.currentNode.parentElement.getBoundingClientRect(); if (r.height > 0) { best = r; break; } } } return best; };
    const top = z && z[0] === '^'; const A = find(a), Z = z ? find(top ? z.slice(1) : z) : null; return [A && A.top + scrollY, Z && (top ? Z.top - 24 : Z.bottom) + scrollY];
  }, [desde, hasta]);
  console.log(JSON.stringify(y));
  const y0 = Math.max(0, y[0] - 14), y1 = (y[1] ?? y[0] + 600) + 14;
  await p.screenshot({ path: out, fullPage: true, clip: { x: 0, y: y0, width: +ancho, height: y1 - y0 } });
}
await b.close();
