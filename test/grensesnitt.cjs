// GRENSESNITT-RIGG for Rawbyte Transfer.
//
// Appen er Tauri, men frontend-en er ren HTML/JS i én fil — så den kan kjøres i headless Chrome med
// en stubb for window.__TAURI__. Da kan oppførsel MÅLES (rektangler, klasser, tekst) i stedet for å
// vurderes på et skjermbilde.
//
// ⚠ KJØR DENNE FØR DU TAGGER EN VERSJON. Utrullingen er elleve minutter CI pluss manuell
// publisering; dette tar under et minutt. 17/9 ble fire feil funnet på én ettermiddag, og tre av
// dem satt i logikk som så åpenbart riktig ut ved lesing — blant annet et 6 px gap som bare lot seg
// fastslå ved å måle det.
//
//   npm run test:ui     (eller: node test/grensesnitt.cjs)
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const http = require('http');

const KILDE = path.join(__dirname, '..', 'src', 'index.html');
const CHROME = 'C:/Program Files/Google/Chrome/Application/chrome.exe';
const sov = ms => new Promise(r => setTimeout(r, ms));
const getJson = u => new Promise((res, rej) => http.get(u, r => { let d = ''; r.on('data', c => d += c); r.on('end', () => res(JSON.parse(d))); }).on('error', rej));

// Fire filer i rota, to i en undermappe — nok til aa proeve spenn-valg og undermappe-sti.
const FILER = [
  { id: 'a1', filnavn: 'RAW00001.ARW', bytes: 65000000, mappeId: 'm1', opprettet: '2026-09-17T10:00:00Z' },
  { id: 'a2', filnavn: 'RAW00002.ARW', bytes: 66000000, mappeId: 'm1', opprettet: '2026-09-17T10:01:00Z', xxh64: 'aaaaaaaaaaaaaaaa' },
  { id: 'a3', filnavn: 'RAW00003.ARW', bytes: 67000000, mappeId: 'm1', opprettet: '2026-09-17T10:02:00Z', xxh64: 'bbbbbbbbbbbbbbbb' },
  { id: 'a4', filnavn: 'RAW00004.ARW', bytes: 68000000, mappeId: 'm1', opprettet: '2026-09-17T10:03:00Z' },
  { id: 'b1', filnavn: 'UNDER01.ARW', bytes: 61000000, mappeId: 'm2', opprettet: '2026-09-17T10:04:00Z' },
  { id: 'b2', filnavn: 'UNDER02.ARW', bytes: 62000000, mappeId: 'm2', opprettet: '2026-09-17T10:05:00Z' },
];
const MAPPER = [
  { id: 'm1', navn: 'Jobb 17. sept', forelderId: '' },
  { id: 'm2', navn: 'Utvalg', forelderId: 'm1' },
];

const STUBB = `<script>
// Språket følger navigator.language. ?en=1: engelsk modus; ellers norsk, uansett hvilket språk maskinen har.
{ const sprak = /[?&]en=1/.test(location.search) ? 'en-GB' : 'nb-NO'; Object.defineProperty(navigator, 'language', { get: () => sprak, configurable: true }); }
window.__TAURI__ = (() => {
  const data = { mapper: ${JSON.stringify(MAPPER)}, filer: ${JSON.stringify(FILER)}, konto: { navn: 'Rigg' } };
  window.__kall = [];
  // Lytterne tas vare på, så riggen kan sende hendelser selv: window.__send('framdrift', { … }).
  const lyttere = {};
  window.__send = (navn, payload) => (lyttere[navn] || []).forEach(cb => cb({ payload }));
  const invoke = async (cmd, args) => {
    window.__kall.push({ cmd, args });
    // Feiltekstene (24/10): window.__avvis[cmd] er teksten kallet avvises med (som Rusts Err), window.__svar[cmd] svaret.
    if (window.__avvis && Object.prototype.hasOwnProperty.call(window.__avvis, cmd)) throw window.__avvis[cmd];
    // Et svar som er en funksjon kalles med argumentene (6/11) — f.eks. et løfte riggen selv løser, så en jobb kan stå «laster».
    if (window.__svar && Object.prototype.hasOwnProperty.call(window.__svar, cmd)) { const s = window.__svar[cmd]; return typeof s === 'function' ? s(args) : s; }
    if (cmd === 'hent_liste') return data;
    // To av seks mangler lokalt — det er det «N nye» skal telle.
    if (cmd === 'mangler_lokalt') return ['a3', 'b2'];
    if (cmd === 'sjekk_versjon') return { ny: false };
    if (cmd === 'maskinnavn') return 'rigg';
    // Lokket (8/11): ?lokk=1 er en bærbar; ellers en maskin uten lokk.
    if (cmd === 'har_lokk') return /[?&]lokk=1/.test(location.search);
    // «Denne maskinen» (0.3.6): stasjonslista finnes, alt under den feiler — som en fjernet disk.
    if (cmd === 'les_lokal') { if (!args || !args.sti) return { mapper: ['C:\\\\'], filer: [], rot: true }; throw 'No such file or directory (os error 2)'; }
    if (cmd === 'lightroom_status') return { lightroom: true, installert: '1.1.0', tilgjengelig: '1.2.1', sti: 'C:/rigg/Modules/rawskap.lrdevplugin' };
    if (cmd === 'installer_lightroom') return { versjon: '1.2.1', sti: 'C:/rigg/Modules/rawskap.lrdevplugin' };
    // Minnekort (T4): et kort med to filer, og en innlesing som sier trygt når riggen ikke sier noe annet.
    if (cmd === 'les_mappe') return [{ sti: 'F:/DCIM/100MSDCF/DSC0001.ARW', relativ: 'DCIM/100MSDCF/DSC0001.ARW', bytes: 25000000 }, { sti: 'F:/DCIM/100MSDCF/DSC0001.JPG', relativ: 'DCIM/100MSDCF/DSC0001.JPG', bytes: 9000000 }];
    if (cmd === 'last_inn') return { ok: 2, feil: [], kopiert: [], trygt: window.__innTrygt !== false };
    return null;
  };
  const butikk = new Map([['kobling', { portal: 'https://rawskap.no', nokkel: 'x' }], ['maal', 'C:/ned']]);
  window.__butikk = butikk;
  // ?inn=1: reservekopien ble slått på i en tidligere økt (T4) — valget skal huskes.
  if (/[?&]inn=1/.test(location.search)) butikk.set('pref', { innReserve: true, innReserveSti: 'E:\\\\Reserve' });
  // Selvoppdateringen av Lightroom-pluginen venter 15 s i appen — i riggen 300 ms.
  window.__lrAutoMs = 300;
  // ?lrav=1: brukeren har slått av «Oppdater automatisk».
  if (/[?&]lrav=1/.test(location.search)) butikk.set('pref', { lrAuto: false });
  // ?ko=1: en uferdig opplastingsjobb i køen fra forrige økt — én fil ble aldri ferdig, én ble
  // hoppet over (fantes fra før). Brukes av sjekken for «Fjern» (0.3.0).
  if (/[?&]ko=1/.test(location.search)) butikk.set('ko', [{ id: 'jtest', type: 'opp', navn: 'Test-opplasting', status: 'feil', mappeId: 'm1', feil: [],
    filer: [{ sti: 'C:/test/a.arw', relativ: 'a.arw', bytes: 30000000, filnavn: 'a.arw' }, { sti: 'C:/test/b.arw', relativ: 'b.arw', bytes: 30000000, filnavn: 'b.arw', hopp: true }] }]);
  return {
    core: { invoke },
    event: { listen: async (navn, cb) => { (lyttere[navn] = lyttere[navn] || []).push(cb); return () => {}; } },
    dialog: { open: async () => (window.__dialog || []).shift() ?? null },
    shell: { open: async () => {} },
    app: { getVersion: async () => '0.2.8' },
    store: { load: async () => ({ get: async k => butikk.get(k), set: async (k, v) => { butikk.set(k, v); }, save: async () => {} }) },
    notification: { isPermissionGranted: async () => true, requestPermission: async () => 'granted', sendNotification: (o) => { (window.__varsler = window.__varsler || []).push(o); } },
    autostart: { isEnabled: async () => false, enable: async () => {}, disable: async () => {} },
    webview: { getCurrentWebview: () => ({ onDragDropEvent: async () => () => {} }) },
  };
})();
</script>
`;

(async () => {
  const ut = path.join(os.tmpdir(), 'transfer-rigg');
  fs.mkdirSync(ut, { recursive: true });
  const html = fs.readFileSync(KILDE, 'utf8').replace('<script type="module">', STUBB + '<script type="module">');
  const fil = path.join(ut, 'rigg.html');
  fs.writeFileSync(fil, html, 'utf8');

  const chrome = spawn(CHROME, ['--headless=new', '--disable-gpu', '--remote-debugging-port=9361',
    '--window-size=1500,950', '--allow-file-access-from-files',
    '--user-data-dir=' + path.join(os.tmpdir(), 'cdp-rigg'), 'about:blank'], { stdio: 'ignore' });
  try {
    await sov(2500);
    const mål = await getJson('http://127.0.0.1:9361/json');
    const side = mål.find(t => t.type === 'page' && t.webSocketDebuggerUrl);
    const ws = new WebSocket(side.webSocketDebuggerUrl);
    let id = 0; const venter = new Map(); const feil = [];
    const send = (m, p = {}) => new Promise(res => { const i = ++id; venter.set(i, res); ws.send(JSON.stringify({ id: i, method: m, params: p })); });
    ws.onmessage = e => {
      const m = JSON.parse(e.data);
      if (m.id && venter.has(m.id)) { venter.get(m.id)(m.result || { __feil: m.error }); venter.delete(m.id); }
      else if (m.method === 'Runtime.exceptionThrown') feil.push(String(m.params.exceptionDetails.exception?.description || m.params.exceptionDetails.text).slice(0, 200));
    };
    await new Promise(r => ws.onopen = r);
    await send('Page.enable'); await send('Runtime.enable');
    const ev = async expr => {
      const r = await send('Runtime.evaluate', { expression: expr, returnByValue: true, awaitPromise: true });
      if (r.__feil || r.exceptionDetails) return { __feil: r.exceptionDetails?.exception?.description || JSON.stringify(r.__feil) };
      return r.result?.value;
    };
    await send('Page.navigate', { url: 'file:///' + fil.replace(/\\/g, '/') });
    await sov(3500);

    let ok = 0;
    const sjekk = (navn, faktisk, ventet) => {
      const a = JSON.stringify(faktisk), b = JSON.stringify(ventet);
      if (a === b) { ok++; console.log('  ✓', navn); }
      else { feil.push(navn); console.log('  ✗', navn, '\n     fikk:      ' + a + '\n     forventet: ' + b); }
    };

    console.log('0. Oppstartsskjerm og tooltips');
    // ⚠ Blir oppstartsskjermen staaende, skjuler den HELE appen — den maa vekk naar appen er klar.
    sjekk('oppstartsskjermen er fjernet etter oppstart', await ev(`!document.getElementById('oppstart')`), true);
    // Rawskap heter Rawbyte (14/11): riggen starter med en kobling lagret mot rawskap.no — den skal vaere flyttet.
    sjekk('en kobling lagret mot rawskap.no er flyttet til rawbyte.no', await ev(`[document.getElementById('portal').value, window.__butikk.get('kobling').portal]`), ['https://rawbyte.no', 'https://rawbyte.no']);
    // data-t-tt gjelder BARE naar spraaket er engelsk (se `if (!erNo)`), saa title= maa staa paa
    // norsk i HTML-en. Et tomt title ga ingen tooltip i det hele tatt — det var feilen 18/9.
    sjekk('«Følg mappa» har tooltip', await ev(`(document.getElementById('folg-mappe').title || '').length > 40`), true);
    sjekk('«Last ned nye» har tooltip', await ev(`(document.getElementById('last-ned-nye').title || '').length > 40`), true);

    console.log('\n1. Rendrer grensesnittet');
    // Rota har ingen filer direkte — naviger inn i mappa foerst (klikk paa mappe-raden).
    sjekk('rota viser mappa', await ev(`document.querySelectorAll('#filer .filrad.mappe').length`), 1);
    await ev(`document.querySelector('#filer .filrad.mappe').click()`);
    await sov(900);
    sjekk('mappa viser fire filer', await ev(`document.querySelectorAll('#filer .filrad[data-id]').length`), 4);
    sjekk('og undermappa', await ev(`document.querySelectorAll('#filer .filrad.mappe').length`), 1);
    // GiB på Windows (0.3.5): størrelsen får Utforskers tall som tooltip (65 000 000 B = 62,0 MiB), og forklaringen står i Innstillinger.
    if (await ev(`/Windows/i.test(navigator.userAgent)`)) {
      sjekk('størrelsen har MiB/GiB-tooltip på Windows', await ev(`/62[,.]0 MiB/.test(document.querySelector('#filer .filrad[data-id] .tall')?.title || '')`), true);
      sjekk('forklaringen vises i Innstillinger på Windows', await ev(`!document.getElementById('gib-forklaring').hidden`), true);
    }

    console.log('\n2. «N nye»');
    await sov(800);
    sjekk('knappen teller de to som mangler lokalt (inkl. én i undermappe)',
      await ev(`(() => { const k = document.getElementById('last-ned-nye'); return k && !k.hidden && /\\(2\\)/.test(k.textContent); })()`), true);

    console.log('\n3. Flervalg');
    sjekk('klikk velger én', await ev(`(() => { const r = document.querySelectorAll('#filer .filrad[data-id]'); r[0].dispatchEvent(new MouseEvent('click', { bubbles: true })); return document.querySelectorAll('.filrad.valgt').length; })()`), 1);
    sjekk('valgbaren kommer fram', await ev(`!document.getElementById('valgbar').hidden`), true);
    sjekk('shift-klikk tar spennet', await ev(`(() => { const r = document.querySelectorAll('#filer .filrad[data-id]'); r[2].dispatchEvent(new MouseEvent('click', { bubbles: true, shiftKey: true })); return document.querySelectorAll('.filrad.valgt').length; })()`), 3);
    sjekk('ctrl-klikk tar én ut', await ev(`(() => { const r = document.querySelectorAll('#filer .filrad[data-id]'); r[0].dispatchEvent(new MouseEvent('click', { bubbles: true, ctrlKey: true })); return document.querySelectorAll('.filrad.valgt').length; })()`), 2);
    sjekk('tøm nullstiller og skjuler baren', await ev(`(() => { const b = document.getElementById('valgbar'); [...b.querySelectorAll('button')].pop().click(); return { valgte: document.querySelectorAll('.filrad.valgt').length, skjult: b.hidden }; })()`), { valgte: 0, skjult: true });

    console.log('\n4. Følg mappa');
    sjekk('av til å begynne med', await ev(`/Følg mappa/.test(document.getElementById('folg-mappe').textContent)`), true);
    sjekk('slår seg på og starter en jobb', await ev(`(async () => { document.getElementById('folg-mappe').click(); await new Promise(r => setTimeout(r, 900)); return { paa: /Følger/.test(document.getElementById('folg-mappe').textContent), jobber: document.querySelectorAll('#overf-panel .jobbrad:not(.hode)').length }; })()`), { paa: true, jobber: 1 });
    sjekk('og lar seg stoppe', await ev(`(async () => { document.getElementById('folg-mappe').click(); await new Promise(r => setTimeout(r, 300)); return /Følg mappa/.test(document.getElementById('folg-mappe').textContent); })()`), true);

    console.log('\n5. Ingen gap over den klebrige overskriftsraden');
    // ⚠ MÅLT, ikke vurdert. Rullefeltet hadde 6 px toppfyll mens raden er sticky på top:0 — altså
    // 6 px NEDENFOR toppen, og innhold skled opp i stripa. Det lot seg ikke se på et skjermbilde.
    const m = await ev(`(() => {
      document.getElementById('vis-overf').click();
      const v = document.getElementById('visning-overf'); const liste = document.getElementById('overf-panel');
      const hode = liste.querySelector('.jobbrad.hode'); const rad = liste.querySelector('.jobbrad:not(.hode)');
      const cs = e => e ? getComputedStyle(e) : null;
      const r = e => { if (!e) return null; const b = e.getBoundingClientRect(); return { t: Math.round(b.top), b: Math.round(b.bottom), l: Math.round(b.left), r: Math.round(b.right) }; };
      return {
        visningBg: cs(v)?.backgroundColor, listeBg: cs(liste)?.backgroundColor, listePad: cs(liste)?.padding,
        hodeBg: cs(hode)?.backgroundColor, hodeRekt: r(hode), listeRekt: r(liste), radRekt: r(rad),
        hodeKolonner: cs(hode)?.gridTemplateColumns, radKolonner: cs(rad)?.gridTemplateColumns,
        gapOver: hode && liste ? Math.round(hode.getBoundingClientRect().top - liste.getBoundingClientRect().top) : null,
      };
    })()`);
    sjekk('overskriftsraden ligger flush med toppen av rullefeltet', m.gapOver, 0);
    sjekk('hode og rad har samme kolonner', m.hodeKolonner === m.radKolonner, true);

    console.log('\n6. Om-fanen: loggmappa (0.3.0)');
    sjekk('knappen «Åpne loggmappa» finnes', await ev(`!!document.getElementById('om-loggmappe')`), true);
    sjekk('og ber Rust åpne mappa', await ev(`(async () => { document.getElementById('om-loggmappe').click(); await new Promise(r => setTimeout(r, 150)); return window.__kall.some(k => k.cmd === 'apne_loggmappe'); })()`), true);

    console.log('\n6b. Lightroom-fanen (0.3.1)');
    // Selvoppdateringen har alt kjørt (300 ms etter oppstart): stubben sier 1.1.0 installert, 1.2.1 ute.
    const auto = await ev(`({ kall: window.__kall.filter(k => k.cmd === 'installer_lightroom').length, varsler: (window.__varsler || []).filter(v => /Lightroom/.test(v.title)).map(v => v.title + ' | ' + v.body) })`);
    sjekk('selvoppdateringen installerte den nye versjonen', auto.kall, 1);
    sjekk('og sa fra med et skrivebordsvarsel', auto.varsler, ['Lightroom-pluginen er oppdatert | Versjon 1.2.1 er installert. Start Lightroom på nytt for å bruke den.']);
    const lr = await ev(`(async () => {
      document.querySelector('[data-side="lightroom"]').click();
      await new Promise(r => setTimeout(r, 200));
      const status = document.getElementById('lr-status').textContent;
      const knapp = document.getElementById('lr-installer').textContent;
      const synlig = document.getElementById('side-lightroom').classList.contains('på');
      document.getElementById('lr-installer').click();
      await new Promise(r => setTimeout(r, 200));
      const kall = window.__kall.filter(k => k.cmd === 'installer_lightroom').length;
      return { synlig, status, knapp, installert: kall === 2, etter: document.getElementById('lr-status').textContent, bryter: document.getElementById('p-lr-auto').checked };
    })()`);
    sjekk('fanen åpner seg', lr.synlig, true);
    sjekk('statusen viser installert og ny versjon', lr.status, 'Installert: 1.1.0 · ny versjon 1.2.1');
    sjekk('knappen sier «Oppdater»', lr.knapp, 'Oppdater');
    sjekk('knappen ber Rust installere', lr.installert, true);
    sjekk('og sier fra etterpå', lr.etter, '1.2.1 installert. Start Lightroom på nytt.');

    console.log('\n6c. «Oppdater automatisk» av (0.3.3)');
    await send('Page.navigate', { url: 'file:///' + fil.replace(/\\/g, '/') + '?lrav=1' });
    await sov(2500);
    sjekk('bryteren av → ingen selvoppdatering', await ev(`window.__kall.filter(k => k.cmd === 'installer_lightroom').length`), 0);
    sjekk('og bryteren vises som av', await ev(`(async () => { document.getElementById('vis-innst').click(); await new Promise(r => setTimeout(r, 200)); return document.getElementById('p-lr-auto').checked; })()`), false);

    console.log('\n7. «Fjern» på en uferdig opplasting rydder hos serveren (0.3.0)');
    await send('Page.navigate', { url: 'file:///' + fil.replace(/\\/g, '/') + '?ko=1' });
    await sov(3500);
    const forkastet = await ev(`(async () => {
      document.getElementById('vis-overf').click();
      await new Promise(r => setTimeout(r, 300));
      const rad = [...document.querySelectorAll('#overf-panel .jobbrad:not(.hode)')].find(r => /Test-opplasting/.test(r.textContent));
      if (!rad) return 'fant ikke jobben';
      rad.querySelector('.meny-knapp').click();
      const fjern = [...rad.querySelectorAll('.meny button')].find(b => /^Fjern/.test(b.textContent.trim()));
      if (!fjern) return 'fant ikke Fjern';
      fjern.click();
      await new Promise(r => setTimeout(r, 200));
      const k = window.__kall.find(k => k.cmd === 'forkast_opplasting');
      return k ? k.args.filer.map(f => f.sti) : 'ikke kalt';
    })()`);
    sjekk('forkast_opplasting får fila som ikke ble ferdig — ikke den som ble hoppet over', forkastet, ['C:/test/a.arw']);

    console.log('\n7b. Lokal filleser — stiskjøt følger plattformen (0.3.6)');
    // Vegard på Mac 22/10: «Volumes/Kiwi\Korea» → «No such file or directory», og ingen vei tilbake. Skjøten
    // skal bruke «/» på Mac-stier (også uten ledende «/») og «\» bare på rene Windows-stier; «..» fra en
    // stasjonsrot gir stasjonslista (tom sti).
    const skjot = await ev(`JSON.stringify([
      window.__rawskapLok.lokSkjot('/Volumes/Kiwi', 'Korea'), window.__rawskapLok.lokSkjot('Volumes/Kiwi/', 'Korea'),
      window.__rawskapLok.lokSkjot('C:\\\\', 'Bilder'), window.__rawskapLok.lokSkjot('C:\\\\Bilder', 'Jobb'), window.__rawskapLok.lokSkjot('', 'C:\\\\'),
      window.__rawskapLok.lokOpp('/Volumes/Kiwi/Korea'), window.__rawskapLok.lokOpp('/Volumes/Kiwi'), window.__rawskapLok.lokOpp('Volumes/Kiwi/'),
      window.__rawskapLok.lokOpp('C:\\\\Bilder'), window.__rawskapLok.lokOpp('C:\\\\'), window.__rawskapLok.lokOpp('/Users/v'), window.__rawskapLok.lokOpp('/'),
    ])`);
    sjekk('skjøt og «..» på Mac og Windows', JSON.parse(skjot), ['/Volumes/Kiwi/Korea', 'Volumes/Kiwi/Korea', 'C:\\Bilder', 'C:\\Bilder\\Jobb', 'C:\\', '/Volumes/Kiwi', '', '', 'C:\\', '', '/Users', '']);
    // Feiler mappa (stubben kaster for alt annet enn stasjonslista), står «..»-raden der likevel.
    const tilbake = await ev(`(async () => {
      document.getElementById('lok-toggle').click();
      await new Promise(r => setTimeout(r, 300));
      const rot = [...document.querySelectorAll('#lok-liste .lok-rad')].find(r => /^C:|^\\//.test(r.querySelector('.navn')?.textContent || ''));
      if (!rot) return 'ingen stasjon: ' + document.getElementById('lok-liste').textContent.slice(0, 80);
      rot.click();
      await new Promise(r => setTimeout(r, 300));
      const rader = [...document.querySelectorAll('#lok-liste .lok-rad .navn')].map(e => e.textContent);
      return rader[0] === '..' && /No such file/.test(document.getElementById('lok-liste').textContent) ? 'ok' : JSON.stringify(rader);
    })()`);
    sjekk('«..» vises også når mappa feiler', tilbake, 'ok');

    // (23/10, Vegard: «satt en opplasting på pause, men viser failed/cancelled») — pause og kø er ikke feil.
    const sammendrag = await ev(`JSON.stringify([
      window.__rawskapOverf.overfSammendrag([{ status: 'pauset' }]),
      window.__rawskapOverf.overfSammendrag([{ status: 'ferdig' }, { status: 'kø' }, { status: 'feil' }, { status: 'avbrutt' }]),
      window.__rawskapOverf.overfSammendrag([]).andel,
    ])`);
    const [pause, blanding, tom] = JSON.parse(sammendrag);
    sjekk('pause telles som pause, ikke feil', [pause.tekst, pause.andel], ['1 på pause', 0]);
    sjekk('hver status for seg i sammendraget', [blanding.tekst, blanding.andel], ['1 ferdig · 1 i kø · 1 feilet · 1 avbrutt', 25]);
    sjekk('tom liste gir tom strek', tom, 0);

    // Framdrift på app-ikonet (0.3.7): verdien som går til Rust, og at ikonet skjules når ingenting går (-1).
    const framdrift = JSON.parse(await ev(`JSON.stringify(window.__kall.filter(k => k.cmd === 'sett_framdrift').map(k => k.args.prosent))`));
    sjekk('framdriften regnes: skjult, ubestemt, prosent', JSON.parse(await ev(`JSON.stringify([[false, 0.5], [true, null], [true, 0.4269], [true, 1.2]].map(([a, x]) => window.__rawskapOverf.framdriftVerdi(a, x)))`)), [-1, -2, 42, 100]);
    sjekk('og skjules når ingenting går', framdrift[framdrift.length - 1], -1);

    // Tiden igjen (6/11, Vegard: «i transfer så hopper tiden veldig»): Korea-jobben simulert — 680 GB igjen, 12 MB/s
    // ± 80 % og 7 s stopp hvert 97. sekund, en prøve i sekundet som i appen. Med 10-sekundersnittet gikk tiden fra 10
    // til 109 timer; nå skal den holde seg rolig og aldri hoppe mer enn 15 minutter fra ett sekund til neste.
    const eta = JSON.parse(await ev(`JSON.stringify((() => {
      const { snittFart, etaSteg } = window.__rawskapOverf;
      let seed = 7; const r = () => ((seed = (seed * 1103515245 + 12345) % 2 ** 31) / 2 ** 31);
      const kjor = (total, b, sekunder, fra) => {
        const prover = []; let eta = null; const vist = [];
        for (let s = 0; s < sekunder && b < total; s++) {
          b = Math.min(total, b + (s % 97 > 90 ? 0 : 12e6 * (0.2 + 1.6 * r())));
          prover.push({ t: s * 1000, b }); while (prover.length > 2 && prover[0].t < s * 1000 - 60000) prover.shift();
          const bps = snittFart(prover, 60000);
          eta = etaSteg(eta, bps > 1000 && b < total ? (total - b) / bps : null);
          if (s >= fra && eta != null) vist.push(eta);
        }
        return { min: Math.min(...vist), max: Math.max(...vist), hopp: Math.max(...vist.slice(1).map((x, i) => Math.abs(x - vist[i] + 1))) };
      };
      return { lang: kjor(1433.32e9, 754.01e9, 1800, 60), kort: kjor(9e8, 0, 75, 5) };
    })())`));
    sjekk('tiden igjen holder seg rolig på en lang jobb (12–21 t, ikke 10–109)', eta.lang.min > 12 * 3600 && eta.lang.max < 21 * 3600, true);
    sjekk('… og hopper aldri mer enn 15 min fra ett sekund til neste', eta.lang.hopp < 15 * 60, true);
    sjekk('en kort jobb teller jevnt ned (høyst 3 s hopp)', eta.kort.hopp <= 3, true);
    sjekk('snittFart bruker aldri den nyeste prøven alene', JSON.parse(await ev(`JSON.stringify(window.__rawskapOverf.snittFart([{ t: 0, b: 0 }, { t: 1000, b: 5e6 }], 10000))`)), 5e6);

    console.log('\n7c. Minnekort: reservekopi og «trygt å formatere» (T4)');
    await send('Page.navigate', { url: 'file:///' + fil.replace(/\\/g, '/') });
    await sov(3000);
    const inn = await ev(`(async () => {
      const v = ms => new Promise(r => setTimeout(r, ms));
      const $ = id => document.getElementById(id);
      const sett = (on) => { const b = $('inn-reserve-bryter'); b.checked = on; b.dispatchEvent(new Event('change')); };
      const statusTekst = () => [...document.querySelectorAll('#overf-panel .jobbrad:not(.hode)')].filter(r => r.textContent.includes('⇪')).map(r => r.querySelector('.st').textContent.trim());
      $('vis-innlast').click(); await v(150);
      const av = { bryter: $('inn-reserve-bryter').checked, radSkjult: $('inn-reserve-rad').classList.contains('skjult') };
      window.__dialog = ['F:\\\\', 'D:\\\\Arkiv'];
      $('inn-velg-kilde').click(); await v(150);
      $('inn-velg-maal').click(); await v(150);
      const klarUten = !$('inn-start').disabled;
      sett(true); await v(100);
      const sperretUtenMappe = $('inn-start').disabled;
      window.__dialog = ['E:\\\\Reserve'];
      $('inn-velg-reserve').click(); await v(150);
      const klarMed = !$('inn-start').disabled;
      const p = window.__butikk.get('pref') || {};
      const husket = { innReserve: p.innReserve, innReserveSti: p.innReserveSti };
      $('inn-start').click(); await v(700);
      const k1 = window.__kall.filter(k => k.cmd === 'last_inn').pop();
      const trygt = statusTekst()[0];
      // Andre runde: reservekopien av, og en innlesing som IKKE er trygg.
      $('vis-innlast').click(); await v(150);
      sett(false); await v(100);
      window.__innTrygt = false; window.__dialog = ['F:\\\\'];
      $('inn-velg-kilde').click(); await v(150);
      $('inn-start').click(); await v(700);
      const k2 = window.__kall.filter(k => k.cmd === 'last_inn').pop();
      return { av, klarUten, sperretUtenMappe, klarMed, husket, maal: k1 && k1.args.maal, reserve1: k1 && k1.args.reserve, reserve2: k2 && k2.args.reserve, trygt, ikkeTrygt: statusTekst()[0], antall: window.__kall.filter(k => k.cmd === 'last_inn').length };
    })()`);
    sjekk('reservekopien står av som standard', inn.av, { bryter: false, radSkjult: true });
    sjekk('uten reservekopi kan innlesingen starte', inn.klarUten, true);
    sjekk('reservekopi på uten mappe sperrer start', inn.sperretUtenMappe, true);
    sjekk('med mappe kan den starte', inn.klarMed, true);
    sjekk('valget huskes', inn.husket, { innReserve: true, innReserveSti: 'E:\\Reserve' });
    sjekk('Rust får arkivet og reservekopien', [inn.maal, inn.reserve1], ['D:\\Arkiv', 'E:\\Reserve']);
    sjekk('og ingen reservekopi når den er av', inn.reserve2, null);
    sjekk('«trygt å formatere» vises når Rust sier trygt', /trygt å formatere|safe to format/.test(inn.trygt || ''), true);
    sjekk('og ellers ikke', /trygt å formatere|safe to format/.test(inn.ikkeTrygt || '') || !inn.ikkeTrygt, false);
    sjekk('to innlesinger', inn.antall, 2);

    // Hold maskinen våken (6/11): på mens en jobb laster, av når køen er tom — og bryteren i Innstillinger (standard på).
    const vaak = JSON.parse(await ev(`JSON.stringify(window.__kall.filter(k => k.cmd === 'hold_vaaken').map(k => k.args.paa))`));
    sjekk('maskinen holdes våken mens innlesingen går', vaak.includes(true), true);
    sjekk('og slippes når køen er tom', vaak[vaak.length - 1], false);
    sjekk('aldri to like kall på rad', vaak.every((v, i) => i === 0 || v !== vaak[i - 1]), true);
    sjekk('bryteren står på som standard', await ev(`(async () => { document.getElementById('vis-innst').click(); await new Promise(r => setTimeout(r, 150)); return document.getElementById('p-vaaken').checked; })()`), true);
    sjekk('og huskes når den slås av', await ev(`(async () => { const b = document.getElementById('p-vaaken'); b.checked = false; b.dispatchEvent(new Event('change')); await new Promise(r => setTimeout(r, 150)); return window.__butikk.get('pref').vaaken; })()`), false);

    // Lokket (8/11): linja står bare på en maskin med lokk, og knappen åpner Windows' side — appen endrer ingenting selv.
    sjekk('uten lokk: ingen lokk-linje', await ev(`document.getElementById('lokk-rad').hidden`), true);
    for (const [q, tekst] of [['?lokk=1', /^Lukker du lokket, sover maskinen$/], ['?lokk=1&en=1', /^Closing the lid puts the computer to sleep$/]]) {
      await send('Page.navigate', { url: 'file:///' + fil.replace(/\\/g, '/') + q });
      await sov(3000);
      const l = JSON.parse(await ev(`(async () => { document.getElementById('vis-innst').click(); await new Promise(r => setTimeout(r, 150)); const rad = document.getElementById('lokk-rad');
        document.getElementById('p-lokk').click(); await new Promise(r => setTimeout(r, 50));
        return JSON.stringify({ vist: !rad.hidden && rad.offsetParent !== null, tekst: rad.querySelector('.tekst').textContent, knapp: document.getElementById('p-lokk').textContent,
          aapnet: window.__kall.filter(k => k.cmd === 'aapne_lokk_innstilling').length, endret: window.__kall.some(k => /powercfg|lokk_sett|sett_lokk/.test(k.cmd)) }); })()`));
      sjekk(`med lokk (${q}): linja vises`, l.vist, true);
      sjekk(`med lokk (${q}): teksten`, tekst.test(l.tekst), true);
      sjekk(`med lokk (${q}): knappen åpner Windows-siden én gang`, l.aapnet, 1);
      sjekk(`med lokk (${q}): appen endrer ingenting selv`, l.endret, false);
    }

    await send('Page.navigate', { url: 'file:///' + fil.replace(/\\/g, '/') + '?inn=1' });
    await sov(3000);
    sjekk('husket reservekopi vises ved oppstart', await ev(`(async () => { document.getElementById('vis-innlast').click(); await new Promise(r => setTimeout(r, 150)); return { paa: document.getElementById('inn-reserve-bryter').checked, sti: document.getElementById('inn-reserve-sti').textContent, synlig: !document.getElementById('inn-reserve-rad').classList.contains('skjult') }; })()`), { paa: true, sti: 'E:\\Reserve', synlig: true });

    console.log('\n7d. Feiltekstene fra Rust på engelsk (24/10)');
    // Rust skriver feilene på norsk. I engelsk modus gjør feilTekst dem om der de kommer inn: avviste kall, `feil` i
    // jobbresultatene og `feil` i framdrift-hendelsene. Norsk modus: uendret. Ukjent tekst: uendret. Signalene koden
    // sammenligner mot (Avbrutt, DELING_LAAST, DELING_LAAST:<lås>) skal virke som før i begge språk.
    const FORVENT = {
      no: {
        enhet: ['Tidsavbrudd — prøv igjen', 'Fikk ikke gitt kopien navnet /Volumes/Arkiv/DSC0001.ARW: navnet er tatt', 'Del 3 av 9 feilet (Lageret svarte 503) — prøv igjen, den fortsetter fra del 3', '«RAW00001.ARW» finnes fra før'],
        avvist: ['Fikk ikke kontakt — sjekk nettforbindelsen', 'Portalen svarte 503'],
        laast: 'Delingen ble ikke åpnet fordi den er låst.',
        jobb: { status: 'feil', feil: ['Nøkkelen er ugyldig — lag en ny', 'Ufullstendig: 10 av 20 bytes — prøv igjen (fortsetter der den slapp)'] },
        fram: ['✕ Lageret svarte 503', '✕ Avbrutt'], fram2: ['✕ Delingen krever passord', '✕ Noe helt annet gikk galt'], avbruttOrd: 'avbrutt',
      },
      en: {
        enhet: ['Timed out — try again', 'Could not give the copy the name /Volumes/Arkiv/DSC0001.ARW: the name is taken', 'Part 3 of 9 failed (Storage returned 503) — try again, it resumes from part 3', '“RAW00001.ARW” already exists'],
        avvist: ['Could not connect — check your network connection', 'Rawbyte returned 503'],
        laast: 'The share was not opened because it is locked.',
        jobb: { status: 'feil', feil: ['The key is invalid — create a new one', 'Incomplete: 10 of 20 bytes — try again (resumes where it left off)'] },
        fram: ['✕ Storage returned 503', '✕ Cancelled'], fram2: ['✕ The share requires a password', '✕ Noe helt annet gikk galt'], avbruttOrd: 'cancelled',
      },
    };
    for (const sprak of ['no', 'en']) {
      await send('Page.navigate', { url: 'file:///' + fil.replace(/\\/g, '/') + (sprak === 'en' ? '?en=1' : '') });
      await sov(3000);
      const r = await ev(`(async () => {
        const v = ms => new Promise(r => setTimeout(r, ms));
        const $ = id => document.getElementById(id);
        const F = window.__rawskapFeil.feilTekst;
        const enhet = ['Tidsavbrudd — prøv igjen', 'Fikk ikke gitt kopien navnet /Volumes/Arkiv/DSC0001.ARW: navnet er tatt', 'Del 3 av 9 feilet (Lageret svarte 503) — prøv igjen, den fortsetter fra del 3', '«RAW00001.ARW» finnes fra før'].map(F);
        const ukjent = 'Fila er i bruk av en annen prosess. (os error 32)';
        const signaler = ['Avbrutt', 'DELING_LAAST', 'DELING_LAAST:passord'];
        const urort = F(ukjent) === ukjent && signaler.every(s => F(s) === s);
        // Avviste kall: «Åpne delingen» i overføringsvisningen viser feilen i linja nederst.
        const apne = async tekst => { window.__avvis = { hent_deling: tekst }; $('deling-lenke2').value = 'abcdefgh'; $('apne-deling2').click(); await v(250); return $('overf-tekst').textContent; };
        const avvist = [await apne('Fikk ikke kontakt — sjekk nettforbindelsen'), await apne('Portalen svarte 503')];
        const ukjentAvvist = await apne('Delingen finnes ikke lenger');
        // DELING_LAAST:inviterte → appen spør (egen prompt); Avbryt → «ikke åpnet fordi den er låst».
        window.__avvis = { hent_deling: 'DELING_LAAST:inviterte' }; $('deling-lenke2').value = 'abcdefgh'; $('apne-deling2').click(); await v(250);
        const spurt = $('prompt-bak').classList.contains('åpen');
        $('prompt-avbryt').click(); await v(250);
        const laast = $('overf-tekst').textContent;
        window.__avvis = {};
        // Jobbresultatet: «Følg mappa» i mappa laster ned de to som mangler (a3, b2), og Rust svarer med to feil.
        document.querySelector('#filer .filrad.mappe').click(); await v(600);
        window.__svar = { last_ned: { ok: 0, feil: [{ id: 'a3', feil: 'Nøkkelen er ugyldig — lag en ny' }, { id: 'b2', feil: 'Ufullstendig: 10 av 20 bytes — prøv igjen (fortsetter der den slapp)' }] } };
        $('folg-mappe').click(); await v(900); $('folg-mappe').click(); await v(200);
        const k1 = (window.__butikk.get('ko') || [])[0] || {};
        const jobb = { status: k1.status, feil: (k1.feil || []).map(f => f.feil) };
        // Framdrift-hendelser med feil for de to filene, så lista tegnet på nytt fra tilstanden.
        const rad = id => (document.querySelector('#f-' + id + ' .status') || {}).textContent;
        window.__send('framdrift', { id: 'a3', hentet: 0, total: 67000000, status: 'feil', feil: 'Lageret svarte 503' });
        window.__send('framdrift', { id: 'b2', hentet: 0, total: 62000000, status: 'feil', feil: 'Avbrutt' });
        await v(50);
        const fram = [rad('a3'), rad('b2')];
        window.__send('framdrift', { id: 'a3', hentet: 0, total: 67000000, status: 'feil', feil: 'DELING_LAAST' });
        window.__send('framdrift', { id: 'b2', hentet: 0, total: 62000000, status: 'feil', feil: 'Noe helt annet gikk galt' });
        await v(50);
        const fram2 = [rad('a3'), rad('b2')];
        $('rydd-ferdige').click(); await v(150);
        const tegnet = [rad('a3'), rad('b2')];
        // «Avbrutt» i jobbresultatet gjør jobben avbrutt (ikke feilet), i begge språk.
        window.__svar = { last_ned: { ok: 1, feil: [{ id: 'a3', feil: 'Avbrutt' }] } };
        $('folg-mappe').click(); await v(900); $('folg-mappe').click(); await v(200);
        const k2 = (window.__butikk.get('ko') || [])[0] || {};
        const avbrutt = { status: k2.status, feil: (k2.feil || []).map(f => f.feil), rad: (document.querySelector('#jb-' + k2.id + ' .st') || {}).textContent };
        window.__svar = {};
        return { enhet, urort, avvist, ukjentAvvist, spurt, laast, jobb, fram, fram2, tegnet, avbrutt };
      })()`);
      const f = FORVENT[sprak], s = sprak.toUpperCase();
      if (r && r.__feil) { sjekk(`${s}: feiltekst-runden kjørte`, r.__feil, null); continue; }
      sjekk(`${s}: feilTekst — eksakt, mønster med sti, innfelt feil, «navn»`, r.enhet, f.enhet);
      sjekk(`${s}: ukjent tekst og signalene står urørt`, r.urort, true);
      sjekk(`${s}: avvist kall vises på riktig språk`, r.avvist, f.avvist);
      sjekk(`${s}: avvist kall med ukjent tekst vises uendret`, r.ukjentAvvist, 'Delingen finnes ikke lenger');
      sjekk(`${s}: DELING_LAAST:inviterte gjenkjennes fortsatt (spør, så «låst»)`, [r.spurt, r.laast], [true, f.laast]);
      sjekk(`${s}: feil i jobbresultatet`, r.jobb, f.jobb);
      sjekk(`${s}: feil i framdrift-hendelser (og Avbrutt)`, r.fram, f.fram);
      sjekk(`${s}: DELING_LAAST og ukjent tekst i framdrift`, r.fram2, f.fram2);
      sjekk(`${s}: samme tekst når lista tegnes på nytt`, r.tegnet, f.fram2);
      sjekk(`${s}: Avbrutt i jobbresultatet gir avbrutt jobb`, [r.avbrutt.status, r.avbrutt.feil, (r.avbrutt.rad || '').includes(f.avbruttOrd)], ['avbrutt', ['Avbrutt'], true]);
    }

    console.log('\n7e. Opplasting: sidefiler og samme fil i en annen mappe (6/11)');
    // Jobben: en Inspire-mappe med MXF + DJI-sidefilene, en løs Sony-XML uten klipp, en fil som ligger i «Jobb 17. sept»
    // med samme navn og størrelse, en omdøpt kopi (samme størrelse + sjekksum som RAW00002), en fil med samme størrelse
    // som RAW00003 men annen sjekksum, og en liten fil.
    const D = 'D:/Inspire/';
    const INSPIRE = [
      ['A013C023_261005RY.MXF', 900000000], ['A013C023_261005RYM01.XML', 3000], ['A013C023_261005RYR01.BIM', 50000],
      ['C0001M01.XML', 2000], ['RAW00001.ARW', 65000000], ['omdopt.ARW', 66000000], ['annen.ARW', 67000000], ['liten.png', 1000],
    ].map(([n, b]) => ({ sti: D + n, relativ: n, bytes: b }));
    const opp = async (pref) => ev(`(async () => {
      const v = ms => new Promise(r => setTimeout(r, ms));
      const $ = id => document.getElementById(id);
      $('vis-innst').click(); await v(100);
      const kopi = $('p-oppkopi'), side = $('p-sidefiler');
      const standard = { kopi: kopi.value, sidefiler: side.checked };
      kopi.value = ${JSON.stringify(pref.kopi)}; kopi.dispatchEvent(new Event('change'));
      side.checked = ${JSON.stringify(pref.sidefiler)}; side.dispatchEvent(new Event('change'));
      window.__kall.length = 0;
      window.__svar = { les_mappe: ${JSON.stringify(INSPIRE)}, last_opp: a => ({ ok: a.filer.length, feil: [] }),
        hash_filer: { hasher: { '${D}omdopt.ARW': 'aaaaaaaaaaaaaaaa', '${D}annen.ARW': 'cccccccccccccccc' }, avbrutt: false } };
      window.__dialog = ['D:/Inspire'];
      $('last-opp-mappe').click(); await v(900);
      const k = window.__kall.find(k => k.cmd === 'last_opp');
      const h = window.__kall.find(k => k.cmd === 'hash_filer');
      const rad = n => ((document.getElementById('f-${D}' + n) || {}).querySelector?.('.status') || {}).textContent;
      const jobb = [...document.querySelectorAll('#overf-panel .jobbrad:not(.hode)')].map(r => r.querySelector('.st').textContent.trim())[0];
      window.__svar = {};
      return { standard, sendt: k ? k.args.filer.map(f => f.sti.replace('${D}', '')) : null, hashet: h ? h.args.filer.map(f => f.sti.replace('${D}', '')) : null,
        rader: ['RAW00001.ARW', 'omdopt.ARW', 'A013C023_261005RYM01.XML'].map(rad), jobb };
    })()`);
    await send('Page.navigate', { url: 'file:///' + fil.replace(/\\/g, '/') });
    await sov(3000);
    const o1 = await opp({ kopi: 'hopp', sidefiler: false });
    sjekk('standard: hopp over kopier, ikke last opp sidefiler', o1.standard, { kopi: 'hopp', sidefiler: false });
    sjekk('sidefilene og kopiene sendes ikke; løs XML, ny fil, annen sjekksum og liten fil sendes', o1.sendt, ['A013C023_261005RY.MXF', 'C0001M01.XML', 'annen.ARW', 'liten.png']);
    sjekk('sjekksum bare for filer med lik størrelse og kjent sjekksum i skapet', o1.hashet, ['omdopt.ARW', 'annen.ARW']);
    sjekk('radene sier hvor kopien ligger, og at sidefila ble liggende', o1.rader, ['✓ finnes i «Jobb 17. sept»', '✓ finnes i «Jobb 17. sept»', '– kameraets sidefil — ikke lastet opp']);
    sjekk('jobben teller kopiene som «fantes», ikke sidefilene', /2 fantes allerede/.test(o1.jobb || ''), true);
    const o2 = await opp({ kopi: 'last', sidefiler: true });
    sjekk('med begge valgene av sendes alt, uten sjekksum', [o2.sendt && o2.sendt.length, o2.hashet], [INSPIRE.length, null]);
    sjekk('valgene huskes', await ev(`(() => { const p = window.__butikk.get('pref'); return [p.oppKopi, p.oppSidefiler]; })()`), ['last', true]);

    console.log('\n7f. Del og send (6/11)');
    const delSend = async (medJobb) => ev(`(async () => {
      const v = ms => new Promise(r => setTimeout(r, ms));
      const $ = id => document.getElementById(id);
      window.__kall.length = 0;
      window.__svar = { del_mappe: { token: 'tok123', id: 'recDel1' }, send_deling: { ok: true, sendt: 2 }, opplasting_okt: { oktId: 'okt_1' } };
      const tre = () => [...document.querySelectorAll('#tre button')].find(b => b.title === 'Jobb 17. sept');
      if (${medJobb}) {
        tre().click(); await v(200);
        window.__svar.les_mappe = [{ sti: 'D:/Ny/x.ARW', relativ: 'x.ARW', bytes: 1234 }];
        window.__svar.last_opp = () => new Promise(r => { window.__slipp = r; });
        window.__dialog = ['D:/Ny'];
        $('last-opp-mappe').click(); await v(700);
      }
      tre().dispatchEvent(new MouseEvent('contextmenu', { bubbles: true, clientX: 200, clientY: 200 })); await v(100);
      const valg = [...document.querySelectorAll('#kmeny button')].find(b => /Del og send/.test(b.textContent));
      if (!valg) return { feil: 'fant ikke valget i mappemenyen' };
      valg.click(); await v(150);
      const apen = $('send-bak').classList.contains('åpen'), ventSynlig = !$('send-vent-rad').hidden, ventPaa = $('send-vent').checked;
      $('send-ok').click(); await v(100);
      const tomAvvist = [$('send-bak').classList.contains('åpen'), $('send-feil').textContent];
      $('send-til').value = 'Ola@firma.no; kari@x.no, ikke-en-adresse'; $('send-melding').value = ' Her er filene ';
      $('send-ok').click(); await v(400);
      const del = window.__kall.find(k => k.cmd === 'del_mappe');
      const forSlutt = window.__kall.filter(k => k.cmd === 'send_deling').map(k => k.args.naarFerdig);
      const tekstFor = $('overf-tekst').textContent;
      if (${medJobb}) { window.__slipp({ ok: 1, feil: [] }); await v(600); }
      const kall = window.__kall.map(k => k.cmd === 'opplasting_okt' ? 'okt:' + k.args.data.action : k.cmd);
      window.__svar = {};
      return { apen, ventSynlig, ventPaa, tomAvvist, del: del && { mappeId: del.args.mappeId, mottakere: del.args.mottakere, melding: del.args.melding },
        forSlutt, tekstFor, etter: window.__kall.filter(k => k.cmd === 'send_deling').map(k => k.args), sendIndeks: kall.indexOf('send_deling'), oktFerdig: kall.indexOf('okt:okt-ferdig'),
        tekstEtter: $('overf-tekst').textContent, utklipp: null };
    })()`);
    await send('Page.navigate', { url: 'file:///' + fil.replace(/\\/g, '/') });
    await sov(3000);
    const s1 = await delSend(false);
    if (s1 && s1.feil) sjekk('Del og send finnes i mappemenyen', s1.feil, null);
    else {
      sjekk('vinduet åpnes, uten «når ferdig» når ingen opplasting går hit', [s1.apen, s1.ventSynlig], [true, false]);
      sjekk('tom mottakerliste avvises i vinduet', s1.tomAvvist, [true, 'Skriv minst én e-postadresse.']);
      sjekk('delingen lages med gyldige adresser og meldingen', s1.del, { mappeId: 'm1', mottakere: ['ola@firma.no', 'kari@x.no'], melding: 'Her er filene' });
      sjekk('og sendes med en gang', s1.forSlutt, [false]);
      sjekk('linja sier hvor mange den gikk til', /sendt til 2/.test(s1.tekstFor), true);
    }
    const s2 = await delSend(true);
    if (s2 && s2.feil) sjekk('Del og send med opplasting', s2.feil, null);
    else {
      sjekk('med opplasting hit: «send når ferdig» vises og står på', [s2.ventSynlig, s2.ventPaa], [true, true]);
      sjekk('ingenting sendes før jobben er ferdig', s2.forSlutt, []);
      sjekk('linja sier at den venter', /sendes når opplastingen er ferdig/.test(s2.tekstFor), true);
      sjekk('når jobben er ferdig, bes portalen sende når økta lukkes', s2.etter, [{ portal: 'https://rawbyte.no', nokkel: 'x', id: 'recDel1', naarFerdig: true }]);
      sjekk('og det skjer FØR økta lukkes', s2.sendIndeks >= 0 && s2.oktFerdig > s2.sendIndeks, true);
    }

    console.log('\n7g. Feil som gjelder hele jobben, og disken som ble borte (6/11)');
    await send('Page.navigate', { url: 'file:///' + fil.replace(/\\/g, '/') });
    await sov(3000);
    const hj = await ev(`(async () => {
      const v = ms => new Promise(r => setTimeout(r, ms));
      const $ = id => document.getElementById(id);
      const hf = window.__rawskapOverf.hovedFeil;
      const regel = [
        hf([{ feil: 'A' }, { feil: 'A' }, { feil: 'B' }]),
        hf([{ feil: 'A' }, { feil: 'B' }]),
        hf([{ feil: 'Avbrutt' }, { feil: 'Avbrutt' }, { feil: 'A' }]),
        hf([]),
      ];
      document.querySelector('#filer .filrad.mappe').click(); await v(600);
      window.__svar = { last_ned: () => new Promise(r => { window.__slipp = r; }) };
      $('folg-mappe').click(); await v(900);
      window.__send('framdrift', { id: 'a3', hentet: 0, total: 67000000, status: 'venterDisk' });
      await v(50);
      const venter = (document.querySelector('#f-a3 .status') || {}).textContent;
      window.__slipp({ ok: 0, feil: [{ id: 'a3', feil: 'Ikke nok plass på disken' }, { id: 'b2', feil: 'Ikke nok plass på disken' }] });
      await v(500);
      $('folg-mappe').click(); await v(200);
      const k = (window.__butikk.get('ko') || [])[0] || {};
      const rad = (document.querySelector('#jb-' + k.id + ' .st') || {}).textContent;
      const varsel = (window.__varsler || []).filter(x => /feilet/.test(x.title)).map(x => x.body).pop();
      const hist = (window.__butikk.get('historikk') || [])[0] || {};
      $('ofane-hist').click(); await v(100);
      const histRad = ($('hist-panel').querySelector('.jobbrad:not(.hode) .st') || {}).textContent;
      window.__svar = {};
      return { regel, venter, status: k.status, rad, varsel, aarsak: hist.aarsak, histRad };
    })()`);
    sjekk('grunnen er den flest feilet med (over halvparten), «Avbrutt» teller ikke', hj.regel, ['A', '', 'A', '']);
    sjekk('fila sier at den venter på disken', hj.venter, 'venter på disken …');
    sjekk('jobben feilet og raden sier hvorfor', [hj.status, /2 feilet: Ikke nok plass på disken/.test(hj.rad || '')], ['feil', true]);
    sjekk('skrivebordsvarselet sier hvorfor', /2 feilet: Ikke nok plass på disken$/.test(hj.varsel || ''), true);
    sjekk('historikken husker grunnen', [hj.aarsak, /2 feilet: Ikke nok plass på disken/.test(hj.histRad || '')], ['Ikke nok plass på disken', true]);

    // Lagringsbiten heter «Filer» på norsk (Rawbyte, 23/11) — i løpende tekst «i Rawbyte», «filene dine».
    // Leser kilden uten kommentarer og interne nøkler (data-t="skapet", oppdaterSkap …).
    console.log('\n7h. Ordvalg: Filer, ikke skapet (19/12)');
    {
      const fs = require('fs'), path = require('path');
      const kilde = f => fs.readFileSync(path.join(__dirname, '..', f), 'utf8')
        .replace(/<!--[\s\S]*?-->/g, '').replace(/\/\*[\s\S]*?\*\//g, '').replace(/^\s*\/\/.*$/gm, '').replace(/\s\/\/ .*$/gm, '')
        .replace(/data-t(-\w+)?="[^"]*"/g, '').replace(/\b\w+: '/g, "'");
      const treff = [];
      for (const f of ['src/index.html', 'src-tauri/src/lib.rs']) {
        for (const m of kilde(f).matchAll(/(['"`>])([^'"`<>\n]*\b[Ss]kap(et|ets)\b[^'"`<>\n]*)/g)) treff.push(`${f}: ${m[2].trim().slice(0, 80)}`);
      }
      sjekk('ingen «skapet» i norsk tekst (heter Filer / Rawbyte)', treff.length, 0);
      if (treff.length) console.log('   ', JSON.stringify(treff.slice(0, 8)));
    }

    console.log('\n7i. Filene på vei i mappa (19/12, Vegard: «de vises ikke før jeg har trykt oppdater»)');
    await send('Page.navigate', { url: 'file:///' + fil.replace(/\\/g, '/') });
    await sov(3000);
    const pv = await ev(`(async () => {
      const v = ms => new Promise(r => setTimeout(r, ms));
      const $ = id => document.getElementById(id);
      const tre = () => [...document.querySelectorAll('#tre button')].find(b => b.title === 'Utvalg');
      tre().click(); await v(200);
      window.__kall.length = 0;
      window.__svar = { les_mappe: [{ sti: 'D:/Ny/x.ARW', relativ: 'x.ARW', bytes: 1000 }, { sti: 'D:/Ny/y.ARW', relativ: 'y.ARW', bytes: 3000 }],
        last_opp: () => new Promise(r => { window.__slipp = r; }) };
      window.__dialog = [['D:/Ny/x.ARW', 'D:/Ny/y.ARW']];
      $('last-opp-filer').click(); await v(700);
      const rader = () => [...document.querySelectorAll('#filer .filrad:not(.hode)')].map(r => [r.classList.contains('paavei') ? 'vei' : 'fil', r.querySelector('.navn').textContent, (r.querySelector('.status') || {}).textContent || '']);
      const straks = rader();
      window.__send('framdrift', { id: 'D:/Ny/x.ARW', hentet: 500, total: 1000, status: 'laster' }); await v(50);
      const halv = [document.querySelector('#filer .filrad.paavei .bar i').style.width, rader()[0][2]];
      // x er ferdig: lista hentes på nytt, og x står som en vanlig fil (y er fortsatt på vei)
      const hentFor = window.__kall.filter(k => k.cmd === 'hent_liste').length;
      window.__svar.hent_liste = { mapper: ${JSON.stringify(MAPPER)}, filer: [...${JSON.stringify(FILER)}, { id: 'n1', filnavn: 'x.ARW', bytes: 1000, mappeId: 'm2', opprettet: '2026-12-19T20:00:00Z' }], konto: { navn: 'Rigg' } };
      window.__send('framdrift', { id: 'D:/Ny/x.ARW', hentet: 1000, total: 1000, status: 'ferdig' }); await v(900);
      const etterX = [window.__kall.filter(k => k.cmd === 'hent_liste').length - hentFor, rader()];
      // Overføringer åpen når jobben blir ferdig: den blir stående (før byttet appen tilbake til mappa)
      $('vis-overf').click(); await v(150);
      window.__send('framdrift', { id: 'D:/Ny/y.ARW', hentet: 3000, total: 3000, status: 'ferdig' });
      window.__slipp({ ok: 2, feil: [] }); await v(900);
      const overfAapen = $('visning-overf').classList.contains('åpen');
      window.__svar = {};
      return { straks, halv, etterX, overfAapen };
    })()`);
    sjekk('filene står i mappa med en gang, og venter', pv.straks.filter(r => r[0] === 'vei'), [['vei', 'x.ARW', 'venter'], ['vei', 'y.ARW', 'venter']]);
    sjekk('linja og teksten følger fila', pv.halv, ['50%', '500 B / 1 kB']);
    sjekk('en ferdig fil henter lista én gang, og blir en vanlig rad', [pv.etterX[0], pv.etterX[1].filter(r => /^[xy]\.ARW$/.test(r[1])).map(r => r.slice(0, 2))], [1, [['vei', 'y.ARW'], ['fil', 'x.ARW']]]);
    sjekk('Overføringer blir stående åpen når opplastingen er ferdig', pv.overfAapen, true);

    console.log('\n8. Konsoll');
    const konsoll = feil.filter(f => typeof f === 'string' && /Error|error/.test(f));
    sjekk('ingen unntak i konsollen', konsoll.length, 0);
    if (konsoll.length) console.log('   ', JSON.stringify(konsoll.slice(0, 5)));

    const feilet = feil.length - konsoll.length;
    console.log(`\n${feilet === 0 && konsoll.length === 0 ? '✓' : '✗'} ${ok} sjekker passerte, ${feil.length} feilet`);
    ws.close();
    if (feil.length) process.exitCode = 1;
  } finally { chrome.kill(); }
})().catch(e => { console.error('rigg feilet:', e.message); process.exit(1); });
