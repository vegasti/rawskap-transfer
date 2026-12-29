// VIDEO (flyttet fra Transfers src-tauri/src/lib.rs 22/12-2026): avspillingskopien (H.264 1080p med lyd), plakaten,
// scrubbe-stripa, mål og varighet, og de lokale proxyene (DJI, Premiere, Resolve). Transfer og Rawbyte lager NØYAKTIG
// det samme herfra — før hadde Rawbyte sin egen utgave, og den laget kopien uten lyd.
//
// Craten kjenner ikke ffmpeg selv: appen gir den gjennom `Ffmpeg` (Transfers sidecar, Rawbytes egen prosess).
//
// Stigen (2160/720/540 + HLS) lages IKKE her — den lager Rawcode av originalen. Her er bare 1080p-kopien.
use crate::{meld, mime_fra, put_proxy_med, Framdrift, Melder, OppFil, Stopp, Struper};
use base64::Engine;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Det videoløypa trenger av appen i tillegg til framdriften: å kjøre ffmpeg.
///
/// Egen trait (0.3.0) så løypa kan kjøres uten en ekte Tauri-app.
pub trait Ffmpeg: Melder {
    /// Kjør ffmpeg med `args` og gi (stdout, stderr). `Err` = den kom ikke i gang (eller appen avbrøt den); en feilkode
    /// fra ffmpeg kan gis som `Ok` — kopien måles uansett etterpå (`proxy_holder`).
    fn ffmpeg(&self, args: &[String]) -> impl Future<Output = Result<(Vec<u8>, String), String>> + Send;
    /// Fartsgrensen avspillingskopien sendes med. None = ubegrenset (Transfer).
    fn struper(&self) -> Option<Arc<Struper>> { None }
    /// Appens «Avbryt»: da prøves ikke neste koder, og kopien slutter å gå opp.
    fn stopp(&self) -> Option<Stopp> { None }
}

fn av<K: Ffmpeg>(app: &K) -> bool { app.stopp().is_some_and(|s| s.av()) }

/// Varighet/mål og bildene — SAMME kontrakt som nettleseren sender i fullfør, så serveren er uendret. ffprobe er droppet
/// (115 MB); metadata leses fra `ffmpeg -i` sin stderr.
pub struct VideoInfo { pub bredde: u32, pub hoyde: u32, pub varighet: f64, pub poster: Option<String>, pub sprite: Option<String>, pub frames: u32 }

pub fn er_video(navn: &str) -> bool { mime_fra(navn).starts_with("video/") || navn.to_ascii_lowercase().ends_with(".mxf") }

/// Stien uten endelse, i små bokstaver — det en LRF og videoen den hører til har felles.
fn stamme(sti: &str) -> Option<String> { std::path::Path::new(sti).with_extension("").to_str().map(|s| s.to_ascii_lowercase()) }
fn er_lrf(sti: &str) -> bool { sti.to_ascii_lowercase().ends_with(".lrf") }

/// DJI legger X.LRF (lavoppløst opptak) ved siden av X.MOV — det ER en proxy. Ligger BEGGE i jobben, blir LRF-en
/// avspillingskopi for MOV-en (`finn_lokal_proxy` finner den) i stedet for et eget, uspillbart kort i skapet. En jobb med
/// bare LRF-er røres ikke: da har brukeren valgt dem med vilje. Gir `true` for hver sti som skal ut av jobben.
pub fn lrf_som_proxy(stier: &[&str]) -> Vec<bool> {
    let videoer: std::collections::HashSet<String> = stier.iter().filter(|s| er_video(s) && !er_lrf(s)).filter_map(|s| stamme(s)).collect();
    stier.iter().map(|s| er_lrf(s) && stamme(s).is_some_and(|x| videoer.contains(&x))).collect()
}

/// Som `lrf_som_proxy`, for opplastingslista: (LRF-ene som blir avspillingskopi, resten).
pub fn skill_lrf(filer: Vec<OppFil>) -> (Vec<OppFil>, Vec<OppFil>) {
    let ut = lrf_som_proxy(&filer.iter().map(|f| f.sti.as_str()).collect::<Vec<_>>());
    let (a, b): (Vec<_>, Vec<_>) = filer.into_iter().zip(ut).partition(|(_, p)| *p);
    (a.into_iter().map(|x| x.0).collect(), b.into_iter().map(|x| x.0).collect())
}

/// Les hodene i fila (billig): stderr fra `ffmpeg -i`.
pub async fn probe<K: Ffmpeg>(app: &K, sti: &str) -> String {
    app.ffmpeg(&["-hide_banner".into(), "-i".into(), sti.into()]).await.unwrap_or_default().1
}

pub fn parse_varighet(stderr: &str) -> f64 {
    if let Some(i) = stderr.find("Duration: ") {
        let t = &stderr[i + 10..]; let t = t.split(',').next().unwrap_or("").trim();
        let d: Vec<f64> = t.split(':').filter_map(|x| x.trim().parse::<f64>().ok()).collect();
        if d.len() == 3 { return d[0] * 3600.0 + d[1] * 60.0 + d[2]; }
    }
    0.0
}
pub fn parse_dim(stderr: &str) -> (u32, u32) {
    for linje in stderr.lines().filter(|l| l.contains("Video:")) {
        for ord in linje.split(|c: char| c == ' ' || c == ',') {
            if let Some((a, b)) = ord.split_once('x') {
                if let (Ok(w), Ok(h)) = (a.parse::<u32>(), b.parse::<u32>()) { if w >= 16 && h >= 16 { return (w, h); } }
            }
        }
    }
    (0, 0)
}

/// Målene slik filmen VISES. En telefon lagrer et stående opptak liggende (3840 × 2160) med en rotasjon ved siden av, og
/// kortet og spilleren i Rawbyte former rammen etter det vi melder (29/12: stående klipp sto lite i en liggende ramme).
/// ffmpeg skriver «Display Matrix: rotation of -90.00 degrees» (eldre: «displaymatrix: …») rett under videosporet.
pub fn vist_maal(stderr: &str) -> (u32, u32) {
    let (w, h) = parse_dim(stderr);
    let snudd = stderr.lines().skip_while(|l| !l.contains("Video:")).filter_map(|l| {
        l.to_lowercase().split_once("rotation of ").and_then(|(_, r)| r.split_whitespace().next().and_then(|g| g.parse::<f64>().ok()))
    }).next().is_some_and(|g| (g.abs().round() as i64) % 180 == 90);
    if snudd { (h, w) } else { (w, h) }
}

/// Fikk ffmpeg i det hele tatt åpnet videostrømmen?
///
/// ⚠ 31/8: på DJIs ProRes RAW gir mov-demukseren bare 2 pakker — men den LESER
/// HELE FILA først (målt: 13,49 av 13,50 GB, 65 s). Appen kjørte fire slike
/// passeringer per klipp — probe, proxy, plakat, sprite — altså ~76 GB lesing
/// over nettverket for å produsere ingenting. Vegards A013C0036 (19 GB) sto
/// to timer i etterbehandling mens de andre opplastingene delte båndbredden.
///
/// Probe-linja sier det rett ut, og den er billig. Sier den dette, hopper vi
/// over ALT lokalt arbeid og lar serveren om fila. Bredde/høyde/varighet
/// leses fortsatt ut — de kommer fra containeren og er riktige.
pub fn probe_ubrukelig(stderr: &str) -> bool {
    stderr.contains("Could not find codec parameters")
}

/// Er den ferdige proxyen faktisk hele klippet — eller bare de første bildene?
///
/// ⚠ 31/8: ffmpeg dekoder DJIs ProRes RAW HQ (aprh) bare ett bilde inn i fila
/// («unspecified pixel format», gjelder både vår nightly og 8.1.1), og
/// AVSLUTTER MED KODE 0. Resultatet er en 25 kB mp4 på 0,08 sekunder — som
/// passerte den gamle vakta på 10 kB og ble lastet opp og merket «klar».
/// En proxy som lyver om at den er klippet er verre enn ingen proxy: da vet
/// serveren i det minste at fila trenger behandling.
async fn proxy_holder<K: Ffmpeg>(app: &K, ut: &str, kilde: f64) -> bool {
    if tokio::fs::metadata(ut).await.map(|m| m.len() <= 10_000).unwrap_or(true) { return false; }
    if kilde <= 0.0 { return true; }  // ukjent kilde — da er størrelsen alt vi har, som før
    let Ok((_, err)) = app.ffmpeg(&["-hide_banner".into(), "-i".into(), ut.into()]).await else { return true };
    // 90 %: et par bilder kan falle av i enden uten at proxyen er ubrukelig.
    parse_varighet(&err) >= kilde * 0.9
}

/// Finn en proxy brukeren allerede har laget for dette klippet (0.2.0, Vegard:
/// «jeg lager ofte proxies lokalt, så det er ofte unødvendig å lage disse på
/// nytt»). Ren filsystem-titting — billig nok til å kalles i hver løype.
/// Mønstrene, i prioritert rekkefølge:
///   1. DJI:      <mappe>/<stamme>.LRF (Mavic legger lavoppløst opptak ved
///                siden av masteren — det ER en proxy)
///   2. Enkelt:   <mappe>/Proxy|Proxies/<stamme>[_Proxy].mov|mp4 (Premiere &
///                håndlagde oppsett)
///   3. Resolve:  <forfar>/Proxy/ProxyMedia/<kildens sti fra volumroten>/
///                <stamme>.mov|mp4 — Resolve SPEILER hele kildestien under
///                ProxyMedia (verifisert mot Vegards Rakettnatt-oppsett 31/8)
pub fn finn_lokal_proxy(sti: &str) -> Option<String> {
    let p = std::path::Path::new(sti);
    let (dir, stem) = (p.parent()?, p.file_stem()?.to_str()?.to_string());
    let fins = |c: std::path::PathBuf| if c.is_file() { Some(c.to_string_lossy().to_string()) } else { None };
    for e in ["LRF", "lrf"] {
        if let Some(t) = fins(dir.join(format!("{stem}.{e}"))) { return Some(t); }
    }
    let navn: Vec<String> = ["mov", "mp4"].iter()
        .flat_map(|e| [format!("{stem}.{e}"), format!("{stem}_Proxy.{e}")]).collect();
    for m in ["Proxy", "Proxies"] {
        for n in &navn { if let Some(t) = fins(dir.join(m).join(n)) { return Some(t); } }
    }
    // Kildemappa uten stasjonsprefiks/rot — det Resolve speiler under ProxyMedia.
    let rel: std::path::PathBuf = dir.components()
        .filter(|c| matches!(c, std::path::Component::Normal(_))).collect();
    let mut a = Some(dir);
    for _ in 0..8 {
        let Some(base) = a else { break };
        let pm = base.join("Proxy").join("ProxyMedia");
        if pm.is_dir() {
            for n in &navn {
                if let Some(t) = fins(pm.join(&rel).join(n)) { return Some(t); }
                if let Some(t) = fins(pm.join(n)) { return Some(t); }
            }
        }
        a = base.parent();
    }
    None
}

pub async fn video_info<K: Ffmpeg>(app: &K, sti: &str) -> VideoInfo {
    let mut v = VideoInfo { bredde: 0, hoyde: 0, varighet: 0.0, poster: None, sprite: None, frames: 0 };
    let (_, err) = match app.ffmpeg(&["-hide_banner".into(), "-i".into(), sti.into()]).await { Ok(x) => x, Err(_) => return v };
    v.varighet = parse_varighet(&err);
    let (w, h) = vist_maal(&err); v.bredde = w; v.hoyde = h;
    // Målene og varigheten er gode (de kommer fra containeren) — men å be om
    // bilder ut av en strøm ffmpeg ikke fikk åpnet koster en full gjennomlesing
    // per forsøk og gir ingenting.
    if probe_ubrukelig(&err) { return v; }
    // Poster: midten, men maks 5 s inn (som nettleseren). Maks 1280 bred.
    let t = if v.varighet > 0.0 { (v.varighet / 2.0).min(5.0) } else { 1.0 };
    // Binær ut via stdout ødelegges av shell-pluginens tekstbehandling (22/8:
    // «glitch-poster») — skriv til temp-fil og les den.
    // ⚠ Unikt navn per KALL, ikke per prosess (0.3.0) — se rand_suffiks.
    let tmp = std::env::temp_dir().join(format!("rawskap-poster-{}.jpg", rand_suffiks()));
    if app.ffmpeg(&["-hide_banner".into(), "-loglevel".into(), "error".into(), "-y".into(), "-ss".into(), format!("{t:.2}"), "-i".into(), sti.into(), "-frames:v".into(), "1".into(), "-vf".into(), "scale='min(1280,iw)':-2".into(), "-q:v".into(), "4".into(), tmp.to_string_lossy().to_string()]).await.is_ok() {
        if let Ok(jpg) = tokio::fs::read(&tmp).await { if jpg.len() > 1000 { v.poster = Some(format!("data:image/jpeg;base64,{}", base64::engine::general_purpose::STANDARD.encode(&jpg))); } }
        let _ = tokio::fs::remove_file(&tmp).await;
    }
    // Sprite: N = clamp(round(dur), 12, 48) frames jevnt fordelt, 200 px høye, vannrett stripe.
    if v.varighet > 0.5 {
        let n = (v.varighet.round() as u32).clamp(12, 48);
        let fps = n as f64 / v.varighet;
        let vf = format!("fps={fps:.6},scale=-2:200,tile={n}x1");
        let tmp = std::env::temp_dir().join(format!("rawskap-sprite-{}.jpg", rand_suffiks()));
        if app.ffmpeg(&["-hide_banner".into(), "-loglevel".into(), "error".into(), "-y".into(), "-i".into(), sti.into(), "-vf".into(), vf, "-frames:v".into(), "1".into(), "-q:v".into(), "5".into(), tmp.to_string_lossy().to_string()]).await.is_ok() {
            if let Ok(jpg) = tokio::fs::read(&tmp).await { if jpg.len() > 1000 { v.sprite = Some(format!("data:image/jpeg;base64,{}", base64::engine::general_purpose::STANDARD.encode(&jpg))); v.frames = n; } }
            let _ = tokio::fs::remove_file(&tmp).await;
        }
    }
    v
}

/// Lager en H.264-avspillingsproxy lokalt og laster den opp til lageret.
///
/// HVORFOR HER (30/8, Vegard): uten dette blir en ProRes-master hentet av
/// Cloudflare Stream (som feiler på formatet) og DERETTER lastet ned igjen av
/// Rawcode for lokal enkoding — for en 8K ProRes RAW-fil er det to ganger 8 GB
/// for én klipp. Appen har allerede ffmpeg OG fila på disk; den lager jo
/// plakaten og spriten fra den. Da er det her proxyen hører hjemme.
///
/// Returnerer størrelsen på proxyen, eller None om noe røk — en manglende
/// proxy skal ALDRI velte selve opplastingen. Da faller vi tilbake til den
/// gamle løypa (Stream/Rawcode), som fortsatt virker.
pub async fn lag_og_last_opp_proxy<K: Ffmpeg>(app: &K, bare: &reqwest::Client, portal: &str, sti: &str, put_url: &str, id: &str, total: u64, kilde_varighet: f64, prov_remux: bool) -> Option<u64> {
    // `sti` ≠ `id` betyr at kilden er en LOKAL proxy (Resolve/LRF) — si det i
    // fasen, så brukeren ser hvorfor dette steget plutselig går på sekunder.
    let lokal = sti != id;
    app.framdrift(Framdrift { id: id.to_string(), hentet: total, total, status: if lokal { "proxyLokal".into() } else { "proxy".into() }, feil: None });
    let ut = std::env::temp_dir().join(format!("rawskap-proxy-{}.mp4", rand_suffiks()));
    let ut_s = ut.to_string_lossy().to_string();
    // REMUX-VEIEN: kilden er alt H.264 ≤1920 — bare bytt container og legg
    // faststart-flagget. Feiler den (rart lydspor, korrupt fil), faller vi
    // videre til full enkoding under.
    if prov_remux {
        let args: Vec<String> = ["-hide_banner", "-loglevel", "error", "-y", "-i", sti,
            "-c:v", "copy", "-c:a", "aac", "-b:a", "128k", "-movflags", "+faststart", &ut_s]
            .iter().map(|s| s.to_string()).collect();
        if app.ffmpeg(&args).await.is_ok() && proxy_holder(app, &ut_s, kilde_varighet).await {
            let svar = put_proxy_med(bare, portal, put_url, &ut, app.struper(), app.stopp()).await;
            let _ = tokio::fs::remove_file(&ut).await;
            return svar;
        }
        let _ = tokio::fs::remove_file(&ut).await;
    }

    // MASKINVARE-ENKODING FØRST. Å skalere 8K ned til 1080p på CPU tar minutter
    // per klipp; NVENC/VideoToolbox gjør det i sanntid eller raskere. libx264
    // står sist som reservevei — den finnes ALLTID, og maskinvare-enkoderen kan
    // mangle (Mac uten VideoToolbox-støtte for kilden, driverfeil, virtuell
    // maskin). Vi prøver etter tur og tar den første som gir en fil.
    // ⚠ IKKE libx264: den innebygde ffmpeg-en er en LGPL-build, og x264 er GPL —
    // «Unknown encoder 'libx264'» (målt 30/8). Reserveveien er libopenh264, som
    // ER med i LGPL-builder. Den tar ikke -crf, bare bitrate.
    #[cfg(target_os = "macos")]
    let enkodere: &[(&str, &[&str])] = &[
        ("h264_videotoolbox", &["-q:v", "55"]),
        ("libopenh264", &["-b:v", "8M"]),
    ];
    #[cfg(not(target_os = "macos"))]
    let enkodere: &[(&str, &[&str])] = &[
        ("h264_nvenc", &["-preset", "p4", "-rc", "vbr", "-cq", "26", "-b:v", "0"]),
        // AMD og Intel (22/12). Finnes ikke kortet, feiler ffmpeg ved åpning av koderen — på et øyeblikk — og neste prøves.
        ("h264_amf", &["-rc", "vbr_peak", "-b:v", "8M", "-maxrate", "14M"]),
        ("h264_qsv", &["-b:v", "8M", "-maxrate", "14M"]),
        ("libopenh264", &["-b:v", "8M"]),
    ];

    let mut ok = false;
    for (enk, kvalitet) in enkodere {
        if av(app) { break; }
        let mut args: Vec<String> = vec![
            "-hide_banner".into(), "-loglevel".into(), "error".into(), "-y".into(),
            "-i".into(), sti.into(),
            // 1080p-tak. `-2` runder høyden til partall — H.264 krever det.
            "-vf".into(), "scale='min(1920,iw)':-2".into(),
            "-c:v".into(), (*enk).into(),
        ];
        args.extend(kvalitet.iter().map(|s| (*s).into()));
        args.extend([
            "-pix_fmt".into(), "yuv420p".into(), "-movflags".into(), "+faststart".into(),
            "-c:a".into(), "aac".into(), "-b:a".into(), "128k".into(),
            ut_s.clone(),
        ]);
        if app.ffmpeg(&args).await.is_ok() && proxy_holder(app, &ut_s, kilde_varighet).await { ok = true; break; }
        let _ = tokio::fs::remove_file(&ut).await;
    }
    if !ok { let _ = tokio::fs::remove_file(&ut).await; return None; }
    let svar = put_proxy_med(bare, portal, put_url, &ut, app.struper(), app.stopp()).await;
    let _ = tokio::fs::remove_file(&ut).await;
    svar
}

/// Unikt suffiks for temp-filer.
///
/// ⚠ Prosess-id alene er IKKE unikt (fikset 0.3.0): opptil seks filer lastes opp samtidig i samme
/// prosess, og to videoer som ble ferdige samtidig skrev plakaten og spriten sin til SAMME temp-fil
/// — med feil plakat på feil video som resultat. Telleren gjør hvert kall unikt.
pub fn rand_suffiks() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    static TELLER: AtomicU64 = AtomicU64::new(0);
    let ns = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0) % 1_000_000;
    format!("{}-{ns}-{}", std::process::id(), TELLER.fetch_add(1, Ordering::Relaxed))
}

/// Avspillingskopien for `sti` (`Etterarbeid::avspillingskopi`): bare video, og bare når serveren faktisk tilbød en proxy-URL.
pub async fn avspillingskopi<K: Ffmpeg>(app: &K, bare: &reqwest::Client, portal: &str, sti: &str, navn: &str, put_url: &str, total: u64) -> Option<u64> {
    if put_url.is_empty() || !er_video(navn) { return None; }
    // Original-proben er billig (bare container-hodene) og gir fasiten:
    // varighet + om strømmen i det hele tatt kan leses.
    let e = probe(app, sti).await;
    let orig_lesbar = !probe_ubrukelig(&e);
    let orig_var = parse_varighet(&e);
    // LOKAL PROXY FØRST: har brukeren alt laget en (Resolve/LRF/Premiere), er
    // det bortkastet å enkode masteren på nytt — og for ProRes RAW er det
    // ENESTE vei til en avspillingskopi i det hele tatt. Kandidaten må dekke
    // klippet (≥90 % av varigheten), ellers later vi som den ikke finnes.
    if let Some(lp) = finn_lokal_proxy(sti) {
        let pe = probe(app, &lp).await;
        let p_var = parse_varighet(&pe);
        if !probe_ubrukelig(&pe) && (orig_var <= 0.0 || p_var >= orig_var * 0.9) {
            // Alt H.264 i spillbar størrelse? Da holder en remux — sekunder,
            // ikke minutter, og ingen generasjon tapt kvalitet.
            let remux = kan_remuxes(&pe);
            let fasit = if orig_var > 0.0 { orig_var } else { p_var };
            if let Some(n) = lag_og_last_opp_proxy(app, bare, portal, &lp, put_url, sti, total, fasit, remux).await { return Some(n); }
        }
    }
    if !orig_lesbar || av(app) { return None; }
    lag_og_last_opp_proxy(app, bare, portal, sti, put_url, sti, total, orig_var, false).await
}

/// Alt H.264 i spillbar størrelse (fra `probe`)? Da holder en remux.
pub fn kan_remuxes(stderr: &str) -> bool {
    let (w, _) = parse_dim(stderr);
    stderr.contains("Video: h264") && w > 0 && w <= 1920
}

/// Ingen proxy å sende? Si HVORFOR når grunnen er at formatet ikke kan leses (ProRes RAW): serveren dropper da
/// Stream-forsøket, og fila meldes «utenProxy» (`Etterarbeid::ulesbar_video`). Proben er billig.
pub async fn ulesbar_video<K: Ffmpeg>(app: &K, sti: &str, navn: &str) -> bool {
    er_video(navn) && probe_ubrukelig(&probe(app, sti).await)
}

/// Mål, varighet, plakat og stripe inn i fullfør-kroppen (`Etterarbeid::videofelt`).
pub async fn videofelt<K: Ffmpeg>(app: &K, sti: &str, navn: &str, bytes: u64, body: &mut serde_json::Value) {
    if !er_video(navn) { return; }
    meld(app, sti, bytes, bytes, "thumbs");
    let mut vi = video_info(app, sti).await;
    // Ingen plakat (ProRes RAW: strømmen kan ikke leses)? Den lokale
    // proxyen kan. Bildene hentes derfra; MÅL og VARIGHET beholdes fra
    // originalens container — kortet skal si 8192x4320, ikke 1024x540.
    if vi.poster.is_none() {
        if let Some(lp) = finn_lokal_proxy(sti) {
            let vp = video_info(app, &lp).await;
            vi.poster = vp.poster;
            vi.sprite = vp.sprite;
            vi.frames = vp.frames;
            if vi.varighet <= 0.0 { vi.varighet = vp.varighet; }
            if vi.bredde == 0 { vi.bredde = vp.bredde; vi.hoyde = vp.hoyde; }
        }
    }
    if vi.bredde > 0 { body["bredde"] = serde_json::json!(vi.bredde); body["hoyde"] = serde_json::json!(vi.hoyde); }
    if vi.varighet > 0.0 { body["varighet"] = serde_json::json!(vi.varighet); }
    if let Some(p) = vi.poster { body["posterBase64"] = serde_json::json!(p); }
    if let Some(sp) = vi.sprite { body["spriteBase64"] = serde_json::json!(sp); body["spriteFrames"] = serde_json::json!(vi.frames); }
}

#[cfg(test)]
mod tester {
    use super::*;
    use std::path::{Path, PathBuf};

    #[test]
    fn varighet_og_maal_leses_av_probelinjene() {
        let e = "  Duration: 00:01:02.50, start: 0.0\n  Stream #0:0[0x1](und): Video: h264 (High) (avc1 / 0x31637661), yuv420p, 1920x1080 [SAR 1:1], 50 fps";
        assert_eq!(parse_varighet(e), 62.5);
        assert_eq!(parse_dim(e), (1920, 1080));
        assert!(kan_remuxes(e));
        assert!(!kan_remuxes(&e.replace("1920x1080", "3840x2160")), "4K kodes om");
        assert!(!kan_remuxes(&e.replace("h264", "prores")));
        assert!(probe_ubrukelig("Could not find codec parameters for stream 0"));
    }

    #[test]
    fn maalene_er_slik_filmen_vises() {
        let e = |r: &str| format!("  Stream #0:0[0x1](eng): Video: hevc (Main) (hvc1 / 0x31637668), yuv420p, 3840x2160, 60 fps\n    Side data:\n      {r}\n  Stream #0:1: Audio: aac");
        for r in ["Display Matrix: rotation of -90.00 degrees", "displaymatrix: rotation of 90.00 degrees", "Display Matrix: rotation of 270.00 degrees"] {
            assert_eq!(vist_maal(&e(r)), (2160, 3840), "{r}");
        }
        for r in ["Display Matrix: rotation of 180.00 degrees", "Display Matrix: rotation of -0.00 degrees", "noe annet"] {
            assert_eq!(vist_maal(&e(r)), (3840, 2160), "{r}");
        }
        assert_eq!(parse_dim(&e("Display Matrix: rotation of -90.00 degrees")), (3840, 2160), "filas egne mål avgjør fortsatt om den må kodes om");
        assert_eq!(vist_maal(""), (0, 0));
    }

    #[test]
    fn lrf_ved_siden_av_videoen_blir_kopien_og_ikke_en_egen_fil() {
        assert_eq!(lrf_som_proxy(&["D:/a/DJI_1.MOV", "D:/a/dji_1.lrf", "D:/a/DJI_2.LRF", "D:/a/x.jpg"]), [false, true, false, false]);
        assert_eq!(lrf_som_proxy(&["a/1.LRF", "a/2.LRF"]), [false, false], "bare LRF-er: valgt med vilje");
        assert_eq!(lrf_som_proxy(&["b/1.MOV", "a/1.LRF"]), [false, false], "en annen mappe hører ikke sammen");
    }

    #[test]
    fn lokale_proxyer_finnes_der_dji_premiere_og_resolve_legger_dem() {
        let rot = std::env::temp_dir().join(format!("skapflyt-proxy-{}", rand_suffiks()));
        let dag = rot.join("Film/Dag 1");
        let skriv = |p: PathBuf| { std::fs::create_dir_all(p.parent().unwrap()).unwrap(); std::fs::write(&p, b"x").unwrap(); p };
        let kilde = |n: &str| dag.join(n).to_string_lossy().to_string();
        let funn = |n: &str| finn_lokal_proxy(&kilde(n)).map(PathBuf::from);
        assert_eq!(funn("A.MOV"), None);
        let lrf = skriv(dag.join("A.LRF"));
        assert_eq!(funn("A.MOV").unwrap().canonicalize().unwrap(), lrf.canonicalize().unwrap());
        let premiere = skriv(dag.join("Proxies/B_Proxy.mp4"));
        assert_eq!(funn("B.mxf"), Some(premiere));
        let speil: PathBuf = dag.components().filter(|c| matches!(c, std::path::Component::Normal(_))).collect();
        let resolve = skriv(rot.join("Proxy/ProxyMedia").join(speil).join("C.mov"));
        assert_eq!(funn("C.mov"), Some(resolve));
        let _ = std::fs::remove_dir_all(&rot);
    }

    /// ffmpeg fra `SKAPFLYT_FFMPEG`; uten den hoppes testene over (cratens CI har ingen ffmpeg).
    #[derive(Clone)]
    struct Ekte { ffmpeg: PathBuf, statuser: Arc<std::sync::Mutex<Vec<String>>>, stopp: Option<Stopp> }
    impl Melder for Ekte {
        fn framdrift(&self, f: Framdrift) { self.statuser.lock().unwrap().push(f.status); }
    }
    impl Ffmpeg for Ekte {
        fn ffmpeg(&self, args: &[String]) -> impl Future<Output = Result<(Vec<u8>, String), String>> + Send {
            let c = tokio::process::Command::new(&self.ffmpeg).args(args).kill_on_drop(true).output();
            async move { c.await.map(|o| (o.stdout, String::from_utf8_lossy(&o.stderr).to_string())).map_err(|e| e.to_string()) }
        }
        fn stopp(&self) -> Option<Stopp> { self.stopp.clone() }
    }
    fn ekte() -> Option<Ekte> {
        let f = std::env::var_os("SKAPFLYT_FFMPEG").map(PathBuf::from)?;
        Some(Ekte { ffmpeg: f, statuser: Default::default(), stopp: None })
    }
    async fn lag(app: &Ekte, ut: &Path, args: &[&str]) {
        let mut a: Vec<String> = ["-hide_banner", "-loglevel", "error", "-y"].iter().chain(args).map(|s| s.to_string()).collect();
        a.push(ut.to_string_lossy().to_string());
        let (_, e) = app.ffmpeg(&a).await.unwrap();
        assert!(ut.is_file(), "testfila ble ikke laget: {e}");
    }
    /// Et lager som tar imot én PUT om gangen og gir kroppen tilbake.
    async fn lager() -> (String, Arc<std::sync::Mutex<Vec<Vec<u8>>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/kopi", l.local_addr().unwrap());
        let mottatt: Arc<std::sync::Mutex<Vec<Vec<u8>>>> = Default::default();
        let m = mottatt.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                let mut b = Vec::new();
                let mut buf = vec![0u8; 65536];
                loop {
                    let n = s.read(&mut buf).await.unwrap_or(0);
                    if n == 0 { break; }
                    b.extend_from_slice(&buf[..n]);
                    if let Some(h) = b.windows(4).position(|w| w == b"\r\n\r\n") {
                        let hode = String::from_utf8_lossy(&b[..h]).to_ascii_lowercase();
                        let lengde: usize = hode.lines().find_map(|l| l.strip_prefix("content-length: ")).and_then(|x| x.trim().parse().ok()).unwrap_or(0);
                        if b.len() >= h + 4 + lengde { m.lock().unwrap().push(b[h + 4..].to_vec()); break; }
                    }
                }
                let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
            }
        });
        (url, mottatt)
    }

    /// Lyden SKAL være med i kopien (Rawbytes egen utgave hadde `-an` fra 0.1.53 til 0.1.74), 4K skal ned til 1080p, og
    /// feltene skal ha originalens mål.
    #[tokio::test]
    async fn kopien_har_lyd_og_er_1080p() {
        let Some(app) = ekte() else { return };
        let mappe = std::env::temp_dir().join(format!("skapflyt-video-{}", rand_suffiks()));
        std::fs::create_dir_all(&mappe).unwrap();
        let sti = mappe.join("klipp.mov");
        lag(&app, &sti, &["-f", "lavfi", "-i", "testsrc2=s=3840x2160:r=25:d=2", "-f", "lavfi", "-i", "sine=f=440:d=2", "-c:v", "prores_ks", "-profile:v", "0", "-c:a", "pcm_s16le"]).await;
        let (url, mottatt) = lager().await;
        let s = sti.to_string_lossy().to_string();
        let n = avspillingskopi(&app, &reqwest::Client::new(), "http://127.0.0.1:9", &s, "klipp.mov", &url, 1).await.expect("kopien ble laget og sendt");
        let kopi = mottatt.lock().unwrap().pop().unwrap();
        assert_eq!(kopi.len() as u64, n);
        let kf = mappe.join("kopi.mp4");
        std::fs::write(&kf, kopi).unwrap();
        let p = probe(&app, &kf.to_string_lossy()).await;
        assert!(p.contains("Audio: aac"), "kopien mangler lyd: {p}");
        assert!(p.contains("Video: h264") && parse_dim(&p) == (1920, 1080), "{p}");
        assert_eq!(*app.statuser.lock().unwrap(), ["proxy"]);
        let mut body = serde_json::json!({});
        videofelt(&app, &s, "klipp.mov", 1, &mut body).await;
        assert_eq!((body["bredde"].as_u64(), body["hoyde"].as_u64()), (Some(3840), Some(2160)));
        assert_eq!(body["spriteFrames"], 12);
        assert!(body["posterBase64"].as_str().unwrap().starts_with("data:image/jpeg;base64,"));

        // En ferdig lokal proxy (LRF) brukes som den er: pakkes om, ikke kodet på nytt.
        lag(&app, &mappe.join("lrf.mp4"), &["-i", &kf.to_string_lossy(), "-c", "copy"]).await;
        std::fs::rename(mappe.join("lrf.mp4"), mappe.join("klipp.LRF")).unwrap();
        app.statuser.lock().unwrap().clear();
        avspillingskopi(&app, &reqwest::Client::new(), "http://127.0.0.1:9", &s, "klipp.mov", &url, 1).await.expect("den lokale proxyen ble sendt");
        assert_eq!(*app.statuser.lock().unwrap(), ["proxyLokal"]);

        // Avbrutt, ikke en video, eller ingen adresse: ingenting sendes.
        let antall = mottatt.lock().unwrap().len();
        let av = Ekte { stopp: Some(Stopp { global: Arc::new(true.into()), sett: Default::default(), id: String::new() }), ..app.clone() };
        assert_eq!(avspillingskopi(&av, &reqwest::Client::new(), "http://127.0.0.1:9", &s, "klipp.mov", &url, 1).await, None);
        assert_eq!(avspillingskopi(&app, &reqwest::Client::new(), "http://127.0.0.1:9", &s, "klipp.mov", "", 1).await, None);
        assert_eq!(avspillingskopi(&app, &reqwest::Client::new(), "http://127.0.0.1:9", &s, "bilde.jpg", &url, 1).await, None);
        assert_eq!(mottatt.lock().unwrap().len(), antall);
        let _ = std::fs::remove_dir_all(&mappe);
    }
}
