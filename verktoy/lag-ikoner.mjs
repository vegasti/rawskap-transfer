// App-ikonet til Rawbyte Transfer (31/12, Vegard: «et burgunder ikon»): de to pilene fra det grønne ikonet, på den samme
// burgunder flisa som Rawbyte-appen, så de hører sammen, men kan skilles i oppgavelinja.
// Bruk: node verktoy/lag-ikoner.mjs <sti til en node_modules med sharp> — skriver hele settet i src-tauri/icons.
import { writeFileSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

const sharp = createRequire(import.meta.url)(join(process.argv[2] || '', 'sharp'));
const UT = join(dirname(fileURLToPath(import.meta.url)), '..', 'src-tauri', 'icons');
const DEFS = `<defs><linearGradient id="g" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#83404f"/><stop offset="1" stop-color="#69303f"/></linearGradient><linearGradient id="h" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#fff" stop-opacity=".2"/><stop offset=".4" stop-color="#fff" stop-opacity="0"/></linearGradient></defs>`;
const FLIS = 'M512.0,256.0L511.9,322.9L511.8,344.2L511.4,359.7L511.0,372.3L510.4,383.1L509.7,392.6L508.9,401.1L508.0,408.9L506.9,416.0L505.7,422.7L504.4,428.9L502.9,434.6L501.3,440.1L499.6,445.2L497.7,450.0L495.7,454.6L493.5,458.9L491.2,463.0L488.7,466.9L486.1,470.5L483.3,474.0L480.4,477.3L477.3,480.4L474.0,483.3L470.5,486.1L466.9,488.7L463.0,491.2L458.9,493.5L454.6,495.7L450.0,497.7L445.2,499.6L440.1,501.3L434.6,502.9L428.9,504.4L422.7,505.7L416.0,506.9L408.9,508.0L401.1,508.9L392.6,509.7L383.1,510.4L372.3,511.0L359.7,511.4L344.2,511.8L322.9,511.9L256.0,512.0L189.1,511.9L167.8,511.8L152.3,511.4L139.7,511.0L128.9,510.4L119.4,509.7L110.9,508.9L103.1,508.0L96.0,506.9L89.3,505.7L83.1,504.4L77.4,502.9L71.9,501.3L66.8,499.6L62.0,497.7L57.4,495.7L53.1,493.5L49.0,491.2L45.1,488.7L41.5,486.1L38.0,483.3L34.7,480.4L31.6,477.3L28.7,474.0L25.9,470.5L23.3,466.9L20.8,463.0L18.5,458.9L16.3,454.6L14.3,450.0L12.4,445.2L10.7,440.1L9.1,434.6L7.6,428.9L6.3,422.7L5.1,416.0L4.0,408.9L3.1,401.1L2.3,392.6L1.6,383.1L1.0,372.3L0.6,359.7L0.2,344.2L0.1,322.9L0.0,256.0L0.1,189.1L0.2,167.8L0.6,152.3L1.0,139.7L1.6,128.9L2.3,119.4L3.1,110.9L4.0,103.1L5.1,96.0L6.3,89.3L7.6,83.1L9.1,77.4L10.7,71.9L12.4,66.8L14.3,62.0L16.3,57.4L18.5,53.1L20.8,49.0L23.3,45.1L25.9,41.5L28.7,38.0L31.6,34.7L34.7,31.6L38.0,28.7L41.5,25.9L45.1,23.3L49.0,20.8L53.1,18.5L57.4,16.3L62.0,14.3L66.8,12.4L71.9,10.7L77.4,9.1L83.1,7.6L89.3,6.3L96.0,5.1L103.1,4.0L110.9,3.1L119.4,2.3L128.9,1.6L139.7,1.0L152.3,0.6L167.8,0.2L189.1,0.1L256.0,0.0L322.9,0.1L344.2,0.2L359.7,0.6L372.3,1.0L383.1,1.6L392.6,2.3L401.1,3.1L408.9,4.0L416.0,5.1L422.7,6.3L428.9,7.6L434.6,9.1L440.1,10.7L445.2,12.4L450.0,14.3L454.6,16.3L458.9,18.5L463.0,20.8L466.9,23.3L470.5,25.9L474.0,28.7L477.3,31.6L480.4,34.7L483.3,38.0L486.1,41.5L488.7,45.1L491.2,49.0L493.5,53.1L495.7,57.4L497.7,62.0L499.6,66.8L501.3,71.9L502.9,77.4L504.4,83.1L505.7,89.3L506.9,96.0L508.0,103.1L508.9,110.9L509.7,119.4L510.4,128.9L511.0,139.7L511.4,152.3L511.8,167.8L511.9,189.1Z';
const GLANS = `<path d="${FLIS}" fill="none" stroke="url(#h)" stroke-width="5" transform="translate(256 256) scale(.988) translate(-256 -256)"/>`;
// Pil opp og pil ned, midtstilt om (256, 256). Små størrelser får større piler, ellers blir de borte i 16 px.
const PILER = 'M197 153.5L256 223H223V332.5A26 26 0 0 1 171 332.5V223H138Z M315 358.5L256 289H289V179.5A26 26 0 0 1 341 179.5V289H374Z';
const ikonSvg = (px, skala = 1) => {
  const s = px < 40 ? 1.5 : 1.28;
  const inn = `<path d="${FLIS}" fill="url(#g)"/>${px >= 40 ? GLANS : ''}<path d="${PILER}" fill="#fff" transform="translate(256 256) scale(${s}) translate(-256 -256)"/>`;
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512" width="${px}" height="${px}">${DEFS}<g transform="translate(256 256) scale(${skala}) translate(-256 -256)">${inn}</g></svg>`;
};
const png = (px, skala) => sharp(Buffer.from(ikonSvg(px, skala)), { density: 72 }).png({ compressionLevel: 9 }).toBuffer();

async function ico(storrelser) {
  const bilder = await Promise.all(storrelser.map(s => png(s)));
  const hode = Buffer.alloc(6 + 16 * storrelser.length);
  hode.writeUInt16LE(1, 2); hode.writeUInt16LE(storrelser.length, 4);
  let pos = hode.length;
  storrelser.forEach((s, i) => {
    const p = 6 + 16 * i;
    hode[p] = hode[p + 1] = s >= 256 ? 0 : s;
    hode.writeUInt16LE(1, p + 4); hode.writeUInt16LE(32, p + 6); hode.writeUInt32LE(bilder[i].length, p + 8); hode.writeUInt32LE(pos, p + 12);
    pos += bilder[i].length;
  });
  return Buffer.concat([hode, ...bilder]);
}
async function icns() {
  const MAC = 824 / 1024;   // macOS-rutenettet har luft rundt flisa
  const T = [['icp4', 16], ['icp5', 32], ['icp6', 64], ['ic07', 128], ['ic08', 256], ['ic09', 512], ['ic10', 1024], ['ic11', 32], ['ic12', 64], ['ic13', 256], ['ic14', 512]];
  const deler = await Promise.all(T.map(async ([type, s]) => { const b = await png(s, MAC), h = Buffer.alloc(8); h.write(type, 0, 'ascii'); h.writeUInt32BE(b.length + 8, 4); return Buffer.concat([h, b]); }));
  const h = Buffer.alloc(8); h.write('icns', 0, 'ascii'); h.writeUInt32BE(8 + deler.reduce((a, b) => a + b.length, 0), 4);
  return Buffer.concat([h, ...deler]);
}

const SETT = { '32x32.png': 32, '128x128.png': 128, '128x128@2x.png': 256, 'icon.png': 512, 'StoreLogo.png': 50, 'Square30x30Logo.png': 30, 'Square44x44Logo.png': 44,
  'Square71x71Logo.png': 71, 'Square89x89Logo.png': 89, 'Square107x107Logo.png': 107, 'Square142x142Logo.png': 142, 'Square150x150Logo.png': 150, 'Square284x284Logo.png': 284, 'Square310x310Logo.png': 310 };
for (const [f, s] of Object.entries(SETT)) writeFileSync(join(UT, f), await png(s));
writeFileSync(join(UT, 'icon.ico'), await ico([16, 20, 24, 32, 40, 48, 64, 256]));
writeFileSync(join(UT, 'icon.icns'), await icns());
console.log('ikonene er skrevet til', UT);
