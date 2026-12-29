#!/usr/bin/env python3
"""
MAORCITO: servidor propio. Guarda todo en tu máquina: mensajes, fotos y videos, sin límite de tamaño.
No necesita instalar nada: usa solo el Python que ya trae Ubuntu (3.8 o más).

PROBAR
    python3 index.py
    Al arrancar muestra la CLAVE. Con esa clave y la dirección de tu servidor se conecta la app.

DEJARLO SIEMPRE ENCENDIDO (Ubuntu)
    sudo git clone https://github.com/ivanhb-mg/MAORCITO-.git /opt/maorcito
    sudo python3 /opt/maorcito/index.py --servicio        crea el servicio, lo enciende y muestra la clave
    Sin git: crea la carpeta /opt/maorcito y copia ahí los archivos index.

CUANDO SUBAS UNA VERSIÓN NUEVA
    cd /opt/maorcito && git pull && sudo systemctl restart maorcito
    La carpeta datos/ no se toca. No la subas a GitHub: ahí están la clave y sus cosas.

SALIR A INTERNET (la app necesita una dirección https)
    Con Cloudflare Tunnel y tu dominio:
        Zero Trust > Networks > Tunnels > tu túnel > Public Hostname > Add
        Subdomain: maorcito    Domain: tu dominio    Service: HTTP  localhost:8095
        Queda en https://maorcito.tudominio.com
    Sin dominio, con Tailscale (gratis y la dirección no cambia):
        sudo tailscale funnel --bg 8095
        Queda en https://tu-equipo.tu-red.ts.net
    Esa dirección y la clave se escriben una sola vez en la app.

DÓNDE QUEDA CADA COSA
    datos/maorcito.db    mensajes, diario, citas, avatares…
    datos/media/         fotos, videos y audios originales
    datos/respaldos/     una copia diaria de la base, las últimas 14

LOS AVISOS
    Con los avisos activados en la app, el servidor avisa solo: cumplemes, aniversario, eventos, tradiciones
    y la racha cuando está por cortarse. Funciona en Android y en iPhone (iOS 16.4 o más, con la app agregada a inicio).

LAS BÚSQUEDAS
    Para buscar canciones, series y películas y para poner imagen a los enlaces, el servidor consulta
    servicios públicos (iTunes, TVmaze, Wikidata, Wikipedia). Solo manda lo que ustedes escriben en el buscador.
"""
import argparse, base64, calendar, datetime, gzip, hmac, html, http.client, ipaddress, json, os, queue, re, secrets, shutil, sqlite3, subprocess, sys, threading, time
import urllib.error, urllib.request
from collections import OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urljoin, urlsplit

VERSION = 5
AQUI = Path(__file__).resolve().parent
TIPOS = {'image/jpeg': 'jpg', 'image/png': 'png', 'image/webp': 'webp', 'image/gif': 'gif', 'image/heic': 'heic', 'image/heif': 'heif', 'image/avif': 'avif',
         'video/mp4': 'mp4', 'video/webm': 'webm', 'video/quicktime': 'mov', 'video/3gpp': '3gp', 'video/x-matroska': 'mkv',
         'audio/webm': 'weba', 'audio/ogg': 'ogg', 'audio/mp4': 'm4a', 'audio/mpeg': 'mp3', 'audio/aac': 'aac', 'audio/wav': 'wav'}
POR_EXT = {e: t for t, e in TIPOS.items()}
RUTA = re.compile(r'^(?!\.)[\w.~:@+-]{1,60}/[\w.~:@+-]{1,160}$')
MEDIO = re.compile(r'^([\w-]{16,40})\.\w{2,5}$')
PAGINA = {'/': ('index.html', 'text/html; charset=utf-8'), '/index.html': ('index.html', 'text/html; charset=utf-8'), '/index.js': ('index.js', 'text/javascript; charset=utf-8'),
          '/index.json': ('index.json', 'application/manifest+json'), '/index.png': ('index.png', 'image/png')}
CANDADO = threading.RLock()          # una escritura a la vez
CLIENTES = {}                        # par -> {'cola', 'pres', 'visto'}
VISTOS = OrderedDict()               # operaciones ya aplicadas, por si un celular reintenta
FALLOS = {}                          # ip -> [intentos, hasta]
C = argparse.Namespace()             # configuración
DB = None
SEQ = 0
ERA = ''                             # identifica a esta base: si cambias de servidor, los celulares lo notan


# ───────── Base de datos ─────────
def abre_db():
    global DB, SEQ, ERA
    DB = sqlite3.connect(C.datos / 'maorcito.db', check_same_thread=False, isolation_level=None)
    DB.executescript('''
        PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
        CREATE TABLE IF NOT EXISTS docs(ruta TEXT PRIMARY KEY, datos TEXT, seq INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS docs_seq ON docs(seq);
        CREATE TABLE IF NOT EXISTS push(endpoint TEXT PRIMARY KEY, yo TEXT, t INTEGER);
        CREATE TABLE IF NOT EXISTS avisos(id INTEGER PRIMARY KEY AUTOINCREMENT, para TEXT, datos TEXT, t INTEGER);
        CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
    ''')
    DB.execute("INSERT OR IGNORE INTO meta VALUES('era', ?)", (secrets.token_hex(8),))
    ERA = DB.execute("SELECT v FROM meta WHERE k='era'").fetchone()[0]
    SEQ = DB.execute('SELECT COALESCE(MAX(seq),0) FROM docs').fetchone()[0]


def mezcla(a, b):
    r = dict(a)
    for k, v in b.items():
        r[k] = mezcla(r[k], v) if isinstance(v, dict) and isinstance(r.get(k), dict) else v
    return r


def aplica(o, par):
    """Aplica una operación y la reparte a todos los celulares conectados."""
    global SEQ
    oid, op, ruta, datos = str(o.get('id', ''))[:80], o.get('op'), o.get('ruta', ''), o.get('datos')
    if not RUTA.match(ruta) or op not in ('set', 'update', 'delete') or (op != 'delete' and not isinstance(datos, dict)):
        return {'id': oid, 'mal': 'invalid_argument'}
    with CANDADO:
        if oid and oid in VISTOS:
            return {'id': oid, 'seq': VISTOS[oid]}
        if op == 'delete':
            texto = None
        else:
            if op == 'update':
                f = DB.execute('SELECT datos FROM docs WHERE ruta=?', (ruta,)).fetchone()
                datos_f = mezcla(json.loads(f[0]), datos) if f and f[0] else datos
            else:
                datos_f = datos
            texto = json.dumps(datos_f, ensure_ascii=False, separators=(',', ':'))
            if len(texto) > 6_000_000:
                return {'id': oid, 'mal': 'quota_exceeded'}
        SEQ += 1
        DB.execute('INSERT INTO docs(ruta,datos,seq) VALUES(?,?,?) ON CONFLICT(ruta) DO UPDATE SET datos=excluded.datos, seq=excluded.seq', (ruta, texto, SEQ))
        if oid:
            VISTOS[oid] = SEQ
            while len(VISTOS) > 5000:
                VISTOS.popitem(last=False)
        reparte('op', {'seq': SEQ, 'id': oid, 'op': op, 'ruta': ruta, 'datos': datos}, SEQ)
        return {'id': oid, 'seq': SEQ}


def cambios(desde):
    return [[r, json.loads(d) if d else None, s] for r, d, s in DB.execute('SELECT ruta,datos,seq FROM docs WHERE seq>? ORDER BY seq', (desde,))]


# ───────── En vivo ─────────
def reparte(evento, datos, seq=None, menos=None):
    m = f'event: {evento}\n' + (f'id: {seq}\n' if seq else '') + 'data: ' + json.dumps(datos, ensure_ascii=False, separators=(',', ':')) + '\n\n'
    b = m.encode()
    for par, c in list(CLIENTES.items()):
        if par != menos:
            try:
                c['cola'].put_nowait(b)
            except queue.Full:
                c['cola'] = None          # se quedó muy atrás: que vuelva a conectarse
                CLIENTES.pop(par, None)


def pares():
    reparte('pares', [{'par': p, 'pres': c['pres']} for p, c in CLIENTES.items()])


def saludo(desde):
    """Lo primero que recibe un celular al conectarse: todo lo que cambió desde la última vez."""
    return ('event: hola\ndata: ' + json.dumps({'seq': SEQ, 'era': ERA, 'hora': int(time.time() * 1000), 'docs': cambios(desde)}, ensure_ascii=False, separators=(',', ':')) + '\n\n').encode()


def echa(par, c):
    """Saca a un celular que ya no responde."""
    if CLIENTES.get(par) is c:
        CLIENTES.pop(par)
        if c['cola']:
            try:
                c['cola'].put_nowait(None)
            except queue.Full:
                pass
        pares()


def visible(yo):
    return any(c['pres'].get('yo') == yo and c['pres'].get('ve') for c in CLIENTES.values())


# ───────── Avisos con la app cerrada (Web Push directo al navegador, sin Firebase) ─────────
b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b'=').decode()


def llave_push():
    pem = C.datos / 'push.pem'
    try:
        if not pem.exists():
            subprocess.run(['openssl', 'ecparam', '-name', 'prime256v1', '-genkey', '-noout', '-out', str(pem)], check=True, capture_output=True)
            os.chmod(pem, 0o600)
        der = subprocess.run(['openssl', 'ec', '-in', str(pem), '-pubout', '-outform', 'DER'], check=True, capture_output=True).stdout
        return b64(der[-65:])
    except (OSError, subprocess.CalledProcessError):
        return ''


def firma(audiencia):
    cuerpo = b64(b'{"typ":"JWT","alg":"ES256"}') + '.' + b64(json.dumps({'aud': audiencia, 'exp': int(time.time()) + 40000, 'sub': C.contacto}).encode())
    d = subprocess.run(['openssl', 'dgst', '-sha256', '-sign', str(C.datos / 'push.pem')], input=cuerpo.encode(), check=True, capture_output=True).stdout
    i = 2 if d[1] < 128 else 3
    def entero(i):
        n = d[i + 1]
        return d[i + 2:i + 2 + n].lstrip(b'\0').rjust(32, b'\0'), i + 2 + n
    r, i = entero(i)
    s, _ = entero(i)
    return cuerpo + '.' + b64(r + s)


def empuja(yo):
    with CANDADO:
        destinos = DB.execute('SELECT endpoint FROM push WHERE yo=?', (yo,)).fetchall()
    for (fin,) in destinos:
        u = urlsplit(fin)
        try:
            q = urllib.request.Request(fin, data=b'', method='POST', headers={'TTL': '86400', 'Urgency': 'high', 'Authorization': f'vapid t={firma(f"{u.scheme}://{u.netloc}")}, k={C.push}'})
            urllib.request.urlopen(q, timeout=12).close()
        except urllib.error.HTTPError as e:
            if e.code in (404, 410):
                with CANDADO:
                    DB.execute('DELETE FROM push WHERE endpoint=?', (fin,))
        except Exception:
            pass


def avisar(para, a):
    """Deja el aviso guardado y despierta al celular, que viene a recogerlo."""
    with CANDADO:
        DB.execute('INSERT INTO avisos(para,datos,t) VALUES(?,?,?)', (para, json.dumps(a, ensure_ascii=False), int(time.time())))
        DB.execute('DELETE FROM avisos WHERE t<?', (int(time.time()) - 172800,))
    if C.push:
        threading.Thread(target=empuja, args=(para,), daemon=True).start()


# ───────── Recordatorios: cumplemes, eventos, tradiciones y la racha ─────────
def lee_doc(ruta):
    f = DB.execute('SELECT datos FROM docs WHERE ruta=?', (ruta,)).fetchone()
    return json.loads(f[0]) if f and f[0] else {}


def del_mes(d, desde):
    """Cuántos meses cumplen ese día, o 0. Si empezaron un 31, en los meses cortos cae el último día."""
    toca = min(desde.day, calendar.monthrange(d.year, d.month)[1])
    return max(0, (d.year - desde.year) * 12 + d.month - desde.month) if d.day == toca else 0


def cuanto(n):
    a = n // 12
    return f"{a} {'año' if a == 1 else 'años'}" if n % 12 == 0 else f"{n} {'mes' if n == 1 else 'meses'}"


def recordatorios(ahora):
    """Lo que toca avisar en este momento, según la hora de cada celular: [(para, clave, aviso)]."""
    with CANDADO:
        perfil, est = lee_doc('pareja/perfil'), {k: lee_doc('estado/' + k) for k in 'ab'}
        eventos = [(r[7:], json.loads(d)) for r, d in DB.execute("SELECT ruta,datos FROM docs WHERE ruta LIKE 'fechas/%' AND datos IS NOT NULL")]
    try:
        desde = datetime.date.fromisoformat(perfil.get('desde') or '2026-01-01')
    except ValueError:
        return []
    l = []
    for k, otro in (('a', 'b'), ('b', 'a')):
        if not est[k]:
            continue
        aqui = datetime.datetime.fromtimestamp(ahora, datetime.timezone.utc) + datetime.timedelta(minutes=int(est[k].get('tz', -300)))
        hoy, man = aqui.date(), aqui.date() + datetime.timedelta(days=1)
        amor = (perfil.get(otro) or {}).get('n') or 'tu amor'
        def pon(clave, titulo, texto, ir, tag):
            l.append((k, f'rec:{k}:{hoy}:{clave}', {'titulo': titulo, 'texto': texto, 'ir': ir, 'tag': tag}))
        if 8 <= aqui.hour < 12 and del_mes(hoy, desde):
            pon('mes', f'Hoy cumplen {cuanto(del_mes(hoy, desde))} 💞', f'Dile algo bonito a {amor}. La app tiene una idea para hoy', 'hoy', 'cumplemes')
        if 19 <= aqui.hour < 23 and del_mes(man, desde):
            pon('mes-', f'Mañana cumplen {cuanto(del_mes(man, desde))}', 'Todavía hay tiempo de preparar algo', 'hoy', 'cumplemes')
        for i, f in eventos:
            d = f.get('date') or ''
            for dia, cuando in ((hoy, 'Hoy'), (man, 'Mañana')):
                if not (d == str(dia) or (f.get('r') and d <= str(dia) and d[5:] == str(dia)[5:])):
                    continue
                t, h = f.get('title') or 'Tienen algo pendiente', f.get('hora') or ''
                x = (f'A las {h}. ' if h else '') + (f"En {f['lugar']}" if f.get('lugar') else (f.get('nota') or '')[:100])
                if (cuando == 'Hoy' and 8 <= aqui.hour < 12) or (cuando == 'Mañana' and 19 <= aqui.hour < 23):
                    pon(f'ev:{i}:{cuando}', f'{cuando}: {t}', x or 'Está en su calendario', 'diario', 'ev' + i[:20])
                if cuando == 'Hoy' and re.match(r'^\d\d:\d\d$', h):
                    falta = int(h[:2]) * 60 + int(h[3:]) - aqui.hour * 60 - aqui.minute
                    if 0 < falta <= 60:
                        pon(f'ev:{i}:1h', f'En {falta} min: {t}', x, 'diario', 'ev' + i[:20])
        dias, suyos, ayer = est[k].get('dias') or {}, est[otro].get('dias') or {}, str(hoy - datetime.timedelta(days=1))
        if 20 <= aqui.hour < 23 and dias.get(ayer) and suyos.get(ayer) and not dias.get(str(hoy)):
            n, q = 0, hoy - datetime.timedelta(days=1)
            while dias.get(str(q)) and suyos.get(str(q)):
                n, q = n + 1, q - datetime.timedelta(days=1)
            if n > 1:
                pon('racha', f'Su racha de {n} días 🔥', f'Entra un momento para que no se corte con {amor}', 'hoy', 'racha')
    return l


def recuerda_fechas():
    while True:
        time.sleep(C.cada)
        try:
            for para, clave, a in recordatorios(time.time()):
                with CANDADO:
                    nuevo = DB.execute('INSERT OR IGNORE INTO meta VALUES(?,?)', (clave, str(int(time.time())))).rowcount
                if nuevo:
                    avisar(para, a)
            with CANDADO:
                DB.execute("DELETE FROM meta WHERE k LIKE 'rec:%' AND CAST(v AS INTEGER) < ?", (int(time.time()) - 864000,))
        except Exception as e:
            print('Recordatorios:', e, file=sys.stderr)


# ───────── Buscador: canciones, películas y enlaces con su imagen ─────────
# Tu servidor pregunta por ustedes a estos servicios públicos. Nunca abre direcciones de tu propia red.
SERVICIOS = {'itunes.apple.com', 'api.tvmaze.com', 'www.wikidata.org', 'es.wikipedia.org', 'en.wikipedia.org', 'api.themoviedb.org', 'www.youtube.com', 'open.spotify.com', 'www.tiktok.com', 'soundcloud.com', 'noembed.com', 'www.googleapis.com'}
MIRADO = OrderedDict()               # lo último que se buscó: (qué, dirección) -> (hasta, respuesta)


def de_afuera(ip):
    return ipaddress.ip_address(ip.split('%')[0]).is_global


def solo_afuera(base):
    class Conexion(base):
        def connect(self):
            super().connect()
            if not de_afuera(self.sock.getpeername()[0]):
                self.close()
                raise OSError('esa dirección es de una red interna')
    return Conexion


class PorHttp(urllib.request.HTTPHandler):
    def http_open(self, req):
        return self.do_open(solo_afuera(http.client.HTTPConnection), req)


class PorHttps(urllib.request.HTTPSHandler):
    def https_open(self, req):
        return self.do_open(solo_afuera(http.client.HTTPSConnection), req)


NAVEGA = urllib.request.build_opener(urllib.request.ProxyHandler({}), PorHttp, PorHttps)


def trae(url, tope, corta=False):
    """Descarga una dirección pública. corta=True: basta con el comienzo (para leer el título de una página)."""
    u = urlsplit(url)
    if u.scheme not in ('http', 'https') or not u.hostname or u.username or u.port not in (None, 80, 443):
        raise ValueError('dirección')
    q = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) Maorcito/5', 'Accept-Language': 'es-PE,es;q=0.9,en;q=0.5', 'Accept': '*/*'})
    with NAVEGA.open(q, timeout=9) as r:
        b = r.read(tope + 1)
        if len(b) > tope and not corta:
            raise ValueError('muy grande')
        return r.headers.get_content_type(), b[:tope], r.headers.get_content_charset(), r.geturl()


def recuerda(que, url, hace, dura=21600):
    """Guarda la respuesta un rato para no repetir el mismo pedido."""
    with CANDADO:
        v = MIRADO.get((que, url))
    if v and v[0] > time.time():
        return v[1]
    d = hace()
    with CANDADO:
        MIRADO[(que, url)] = (time.time() + dura, d)
        while len(MIRADO) > 400:
            MIRADO.popitem(last=False)
    return d


def busca_json(url):
    u = urlsplit(url)
    if u.scheme != 'https' or u.hostname not in SERVICIOS or (u.hostname in ('www.youtube.com', 'open.spotify.com', 'www.tiktok.com', 'soundcloud.com') and not u.path.startswith('/oembed')):
        raise ValueError('servicio')
    if u.hostname == 'www.googleapis.com' and u.path != '/youtube/v3/search':
        raise ValueError('servicio')
    return json.loads(trae(url, 4_000_000)[1])


def mira_enlace(url):
    """El título y la imagen de una página, como los que muestra WhatsApp."""
    tipo, b, letra, final = trae(url, 600_000, corta=True)
    if tipo.startswith('image/'):
        return {'t': '', 'img': final, 's': urlsplit(final).hostname}
    if 'html' not in tipo:
        return {'t': '', 'img': '', 's': urlsplit(final).hostname}
    t = b.decode(letra or 'utf-8', 'replace')
    metas = {}
    for m in re.findall(r'<meta\s[^>]{1,3000}>', t, re.I):
        k = re.search(r'(?:property|name)\s*=\s*["\']?([\w:.-]+)', m, re.I)
        v = re.search(r'content\s*=\s*("([^"]*)"|\'([^\']*)\')', m, re.I)
        if k and v:
            metas.setdefault(k[1].lower(), html.unescape(v[2] or v[3] or '').strip())
    titulo = re.search(r'<title[^>]*>([^<]{1,400})', t, re.I)
    img = metas.get('og:image') or metas.get('twitter:image') or metas.get('og:image:url') or ''
    return {'t': (metas.get('og:title') or metas.get('twitter:title') or html.unescape(titulo[1] if titulo else '')).strip()[:200],
            'd': (metas.get('og:description') or metas.get('description') or '')[:240], 'img': urljoin(final, img)[:900] if img else '', 's': (metas.get('og:site_name') or urlsplit(final).hostname or '')[:60]}


# ───────── Pedidos ─────────
class Pedido(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    server_version = 'Maorcito'
    sys_version = ''

    def log_message(self, *a):
        if C.detalle:
            super().log_message(*a)

    # -- respuestas --
    def cabeza(self, codigo, tipo, largo=None, **mas):
        self.send_response(codigo)
        self.send_header('Content-Type', tipo)
        if largo is not None:
            self.send_header('Content-Length', str(largo))
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Headers', 'Authorization, Content-Type, Range')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, DELETE, OPTIONS')
        self.send_header('Access-Control-Expose-Headers', 'Content-Length, Content-Range')
        self.send_header('Access-Control-Max-Age', '86400')
        self.send_header('Cross-Origin-Resource-Policy', 'cross-origin')
        self.send_header('X-Content-Type-Options', 'nosniff')
        for k, v in mas.items():
            self.send_header(k.replace('_', '-'), v)
        self.end_headers()

    def json(self, d, codigo=200):
        b, mas = json.dumps(d, ensure_ascii=False, separators=(',', ':')).encode(), {'Cache_Control': 'no-store'}
        if len(b) > 1400 and 'gzip' in self.headers.get('Accept-Encoding', ''):
            b, mas['Content_Encoding'] = gzip.compress(b, 5), 'gzip'
        self.cabeza(codigo, 'application/json; charset=utf-8', len(b), **mas)
        self.wfile.write(b)

    def cuerpo(self, tope=12_000_000):
        n = int(self.headers.get('Content-Length') or 0)
        if n > tope:
            raise ValueError('muy grande')
        return json.loads(self.rfile.read(n) or b'{}')

    def permiso(self, q):
        ip = self.headers.get('CF-Connecting-IP') or (self.headers.get('X-Forwarded-For') or '').split(',')[0].strip() or self.client_address[0]
        n, hasta = FALLOS.get(ip, (0, 0))
        if n >= 25 and time.time() < hasta:
            self.json({'error': 'espera'}, 429)
            return False
        dada = (self.headers.get('Authorization') or '').replace('Bearer ', '', 1) or q.get('clave', [''])[0]
        if hmac.compare_digest(dada.encode(), C.clave.encode()):
            FALLOS.pop(ip, None)
            return True
        FALLOS[ip] = (n + 1, time.time() + 300)
        self.close_connection = True
        self.json({'error': 'clave'}, 401)
        return False

    # -- verbos --
    def do_OPTIONS(self):
        self.cabeza(204, 'text/plain', 0)

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        u = urlsplit(self.path)
        q, p = parse_qs(u.query, keep_blank_values=True), u.path
        try:
            if p in PAGINA:
                return self.archivo(AQUI / PAGINA[p][0], PAGINA[p][1])
            if p == '/api/hola':
                return self.json({'app': 'maorcito', 'v': VERSION, 'hora': int(time.time() * 1000)})
            if p.startswith('/m/'):
                return self.medio(p[3:], q)
            if not p.startswith('/api/'):
                return self.json({'error': 'no existe'}, 404)
            if not self.permiso(q):
                return
            if p == '/api/vivo':
                return self.vivo(q)
            if p == '/api/cambios':
                with CANDADO:
                    d = {'docs': cambios(int(q.get('desde', ['0'])[0])), 'seq': SEQ}
                return self.json(d)
            if p == '/api/avisos':
                para = q.get('para', [''])[0]
                with CANDADO:
                    f = DB.execute('SELECT id,datos FROM avisos WHERE para=? ORDER BY id', (para,)).fetchall()
                    DB.execute('DELETE FROM avisos WHERE para=?', (para,))
                return self.json([json.loads(x[1]) for x in f][-6:])
            if p == '/api/push':
                return self.json({'llave': C.push})
            if p in ('/api/json', '/api/mira', '/api/img'):
                return self.busca(p[5:], q.get('u', [''])[0][:2000])
            if p == '/api/espacio':
                t = shutil.disk_usage(C.datos)
                a = [x.stat().st_size for x in (C.datos / 'media').iterdir()]
                return self.json({'archivos': len(a), 'usado': sum(a), 'libre': t.free, 'total': t.total})
            self.json({'error': 'no existe'}, 404)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            self.close_connection = True

    def do_POST(self):
        u = urlsplit(self.path)
        q, p = parse_qs(u.query, keep_blank_values=True), u.path
        try:
            if not self.permiso(q):
                return
            if p == '/api/op':
                d = self.cuerpo()
                return self.json({'r': [aplica(o, d.get('par')) for o in d.get('ops', [])[:500]]})
            if p == '/api/sala':
                d = self.cuerpo(400_000)
                par = str(d.get('par', ''))[:60]
                with CANDADO:
                    c = CLIENTES.get(par)
                    if c:
                        c['visto'] = time.time()
                        if isinstance(d.get('pres'), dict) and d['pres'] != c['pres']:
                            c['pres'] = d['pres']
                            pares()
                if d.get('tema'):
                    reparte('sala', {'par': par, 'tema': str(d['tema'])[:40], 'datos': d.get('datos')}, menos=par)
                return self.json({'ok': 1, 'dentro': bool(c)})
            if p == '/api/adios':
                self.rfile.read(int(self.headers.get('Content-Length') or 0))
                par = q.get('par', [''])[0]
                with CANDADO:
                    if par in CLIENTES:
                        echa(par, CLIENTES[par])
                return self.json({'ok': 1})
            if p == '/api/aviso':
                d = self.cuerpo(20_000)
                para = str(d.get('para', ''))[:4]
                if visible(para) and not d.get('prueba'):
                    return self.json({'visible': 1})
                a = {k: str(d.get(k, ''))[:300] for k in ('titulo', 'texto', 'ir', 'tag')}
                avisar(para, a)
                return self.json({'ok': 1})
            if p == '/api/push':
                d = self.cuerpo(20_000)
                fin = str(d.get('endpoint', ''))
                if fin.startswith('https://'):
                    with CANDADO:
                        DB.execute('INSERT INTO push(endpoint,yo,t) VALUES(?,?,?) ON CONFLICT(endpoint) DO UPDATE SET yo=excluded.yo', (fin, str(d.get('yo', ''))[:4], int(time.time())))
                return self.json({'ok': 1})
            if p == '/api/sube':
                return self.sube(q)
            self.json({'error': 'no existe'}, 404)
        except ValueError:
            self.close_connection = True
            self.json({'error': 'pedido'}, 400)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            self.close_connection = True

    def do_DELETE(self):
        u = urlsplit(self.path)
        if not self.permiso(parse_qs(u.query, keep_blank_values=True)):
            return
        n = MEDIO.match(u.path[3:]) if u.path.startswith('/m/') else None
        if n:
            for x in list((C.datos / 'media').glob(n[1] + '.*')) + list((C.datos / 'media').glob(n[1] + '-[op].*')):
                x.unlink(missing_ok=True)      # la copia ligera, el original y la portada del video
        self.json({'ok': 1})

    # -- buscador --
    def busca(self, que, url):
        try:
            if que == 'json':
                return self.json(recuerda(que, url, lambda: busca_json(url)))
            if que == 'mira':
                return self.json(recuerda(que, url, lambda: mira_enlace(url)))
            tipo, b, _, _ = trae(url, 9_000_000)
            if tipo not in TIPOS or not tipo.startswith('image/'):
                raise ValueError('tipo')
            self.cabeza(200, tipo, len(b), Cache_Control='private, max-age=604800')
            self.wfile.write(b)
        except (BrokenPipeError, ConnectionResetError):
            raise
        except (OSError, ValueError, http.client.HTTPException) as e:
            self.json({'error': 'sin respuesta', 'nota': str(e)[:120]}, 502)

    # -- archivos de la app --
    def archivo(self, ruta, tipo):
        if not ruta.exists():
            return self.json({'app': 'maorcito', 'nota': f'Pon {ruta.name} junto a index.py para abrir la app desde aquí'}, 404)
        b, mas = ruta.read_bytes(), {'Cache_Control': 'no-cache'}
        if 'gzip' in self.headers.get('Accept-Encoding', ''):
            b, mas['Content_Encoding'] = gzip.compress(b, 6), 'gzip'
        self.cabeza(200, tipo, len(b), **mas)
        if self.command != 'HEAD':
            self.wfile.write(b)

    # -- fotos, videos y audios: por partes al subir, por tramos al ver --
    def sube(self, q):
        tmp = q.get('id', [''])[0]
        tipo = q.get('tipo', [''])[0].split(';')[0].strip().lower()
        pos, fin = int(q.get('pos', ['0'])[0]), q.get('fin', [''])[0]
        n = int(self.headers.get('Content-Length') or 0)
        if not re.match(r'^[\w-]{16,40}$', tmp) or tipo not in TIPOS or pos < 0:
            self.rfile.read(min(n, 50_000_000))
            return self.json({'error': 'tipo'}, 400)
        if shutil.disk_usage(C.datos).free < n + 300_000_000:
            self.close_connection = True
            return self.json({'error': 'espacio'}, 507)
        parcial = C.datos / 'tmp' / tmp
        with open(parcial, 'r+b' if parcial.exists() else 'w+b') as f:
            f.seek(pos)
            while n > 0:
                b = self.rfile.read(min(n, 262144))
                if not b:
                    raise ConnectionResetError
                f.write(b)
                n -= len(b)
        if not fin:
            return self.json({'ok': 1})
        nombre = f'{tmp}.{TIPOS[tipo]}'
        parcial.replace(C.datos / 'media' / nombre)
        self.json({'id': nombre})

    def medio(self, nombre, q):
        ruta, m = C.datos / 'media' / nombre, MEDIO.match(nombre)
        if m and 'original' in q:
            ruta = next((C.datos / 'media').glob(m[1] + '-o.*'), ruta)
        if not m or not ruta.exists():
            return self.json({'error': 'no existe'}, 404)
        total, tipo = ruta.stat().st_size, POR_EXT.get(ruta.suffix[1:], 'application/octet-stream')
        mas = {'Accept_Ranges': 'bytes', 'Cache_Control': 'private, max-age=31536000, immutable'}
        if 'bajar' in q:
            mas['Content_Disposition'] = f'attachment; filename="{ruta.name}"'
        a, z, codigo = 0, total - 1, 200
        r = re.match(r'bytes=(\d*)-(\d*)$', self.headers.get('Range') or '')
        if r and (r[1] or r[2]) and total:
            a, z = (int(r[1]), min(int(r[2] or total - 1), total - 1)) if r[1] else (max(0, total - int(r[2])), total - 1)
            if a > z:
                return self.cabeza(416, tipo, 0, Content_Range=f'bytes */{total}')
            codigo, mas['Content_Range'] = 206, f'bytes {a}-{z}/{total}'
        self.cabeza(codigo, tipo, max(0, z - a + 1), **mas)
        if self.command == 'HEAD':
            return
        with open(ruta, 'rb') as f:
            f.seek(a)
            falta = z - a + 1
            while falta > 0:
                b = f.read(min(262144, falta))
                if not b:
                    break
                self.wfile.write(b)
                falta -= len(b)

    # -- conexión en vivo --
    def vivo(self, q):
        par = q.get('par', [''])[0][:60] or secrets.token_hex(6)
        desde, corto = int(q.get('desde', ['0'])[0]), 'corto' in q
        with CANDADO:
            c = CLIENTES.get(par)
            if not (corto and c and c['corto'] and 'sigue' in q):
                nuevo = {'cola': queue.Queue(maxsize=4000), 'pres': c['pres'] if c else {}, 'visto': time.time(), 'corto': corto}
                if c and c['cola']:
                    c['cola'].put(None)
                CLIENTES[par] = c = nuevo
                c['cola'].put(saludo(desde))
                pares()
        if corto:
            return self.vivo_corto(c)
        self.close_connection = True
        self.cabeza(200, 'text/event-stream; charset=utf-8', Cache_Control='no-cache, no-transform', X_Accel_Buffering='no', Connection='close')
        try:
            self.wfile.write(b':' + b' ' * 2048 + b'\n\n')
            while True:
                try:
                    b = c['cola'].get(timeout=14)
                except queue.Empty:
                    b = b'event: p\ndata: 1\n\n'
                if b is None or c['cola'] is None:
                    break
                self.wfile.write(b)
                self.wfile.flush()
        except (AttributeError, OSError):
            pass
        finally:
            with CANDADO:
                echa(par, c)

    def vivo_corto(self, c):
        """Para túneles que no dejan pasar la conexión abierta: responde apenas hay algo y el celular vuelve a preguntar."""
        trozos, tope = [], time.time() + 20
        try:
            while not trozos and time.time() < tope:
                c['visto'] = time.time()
                try:
                    trozos.append(c['cola'].get(timeout=2))
                except queue.Empty:
                    continue
            while True:
                trozos.append(c['cola'].get_nowait())
        except queue.Empty:
            pass
        c['visto'] = time.time()
        b = b''.join(x for x in trozos if x) or b'event: p\ndata: 1\n\n'
        self.cabeza(200, 'text/plain; charset=utf-8', len(b), Cache_Control='no-store')
        self.wfile.write(b)


class Servidor(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 64


def cuida():
    """Saca a los celulares que se fueron sin avisar; copia la base cada día y limpia subidas a medias."""
    proxima = 0
    while True:
        time.sleep(10)
        with CANDADO:
            for par, c in list(CLIENTES.items()):
                if time.time() - c['visto'] > 80:
                    echa(par, c)
        if time.time() < proxima:
            continue
        proxima = time.time() + 3600
        try:
            destino = C.datos / 'respaldos' / time.strftime('%Y-%m-%d.db')
            if not destino.exists():
                with CANDADO:
                    copia = sqlite3.connect(destino)
                    DB.backup(copia)
                    copia.close()
                for viejo in sorted((C.datos / 'respaldos').glob('*.db'))[:-14]:
                    viejo.unlink()
            for t in (C.datos / 'tmp').iterdir():
                if time.time() - t.stat().st_mtime > 172800:
                    t.unlink()
        except Exception as e:
            print('Respaldo:', e, file=sys.stderr)


def servicio():
    """Deja el servidor encendido siempre, como servicio de Ubuntu."""
    dueno = os.environ.get('SUDO_USER') or 'root'
    subprocess.run(['chown', '-R', f'{dueno}:', str(AQUI)], check=True)
    Path('/etc/systemd/system/maorcito.service').write_text(f'''[Unit]
Description=Maorcito
After=network-online.target
Wants=network-online.target

[Service]
User={dueno}
WorkingDirectory={AQUI}
ExecStart={sys.executable} {AQUI / 'index.py'} --puerto {C.puerto} --datos {C.datos}
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
''')
    subprocess.run(['systemctl', 'daemon-reload'], check=True)
    subprocess.run(['systemctl', 'enable', '--now', 'maorcito'], check=True)
    subprocess.run(['systemctl', 'restart', 'maorcito'], check=True)


def main():
    a = argparse.ArgumentParser(description='Servidor de Maorcito')
    a.add_argument('--puerto', type=int, default=int(os.environ.get('PUERTO', 8095)))
    a.add_argument('--escucha', default='127.0.0.1', help='127.0.0.1 si usas túnel; 0.0.0.0 para abrirlo en tu red')
    a.add_argument('--datos', type=Path, default=AQUI / 'datos')
    a.add_argument('--clave', default=os.environ.get('CLAVE', ''))
    a.add_argument('--contacto', default='https://github.com/ivanhb-mg')
    a.add_argument('--cada', type=int, default=60, help='segundos entre cada revisión de recordatorios')
    a.add_argument('--servicio', action='store_true')
    a.add_argument('--detalle', action='store_true', help='muestra cada pedido')
    a.parse_args(namespace=C)
    C.datos = C.datos.resolve()
    for d in ('media', 'tmp', 'respaldos'):
        (C.datos / d).mkdir(parents=True, exist_ok=True)
    guardada = C.datos / 'clave.txt'
    if not C.clave:
        if not guardada.exists():
            guardada.write_text('-'.join(secrets.token_hex(2) for _ in range(4)))
            os.chmod(guardada, 0o600)
        C.clave = guardada.read_text().strip()
    if C.servicio:
        servicio()
        print(f'\nMaorcito quedó encendido en localhost:{C.puerto}\nCLAVE: {C.clave}\n')
        return
    abre_db()
    C.push = llave_push()
    threading.Thread(target=cuida, daemon=True).start()
    threading.Thread(target=recuerda_fechas, daemon=True).start()
    s = Servidor((C.escucha, C.puerto), Pedido)
    print(f'Maorcito encendido en http://{C.escucha}:{C.puerto}\nCLAVE: {C.clave}\nDatos: {C.datos}\nAvisos con la app cerrada: {"sí" if C.push else "no (falta openssl)"}', flush=True)
    try:
        s.serve_forever()
    except KeyboardInterrupt:
        print('\nApagado')


if __name__ == '__main__':
    main()
