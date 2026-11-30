#!/usr/bin/env python3
"""
Читатель Яндекс.Мессенджера (messenger.360.yandex.ru) на чистом stdlib.

Авторизация: куки залогиненного профиля/контейнера Firefox, домен .yandex.ru.
Транспорт: xiva WebSocket wss://push.yandex.ru/v2/subscribe/websocket (cookie-only handshake).
Чтение: WS-метод `history` с ChatId приватного чата.

Всё, что привязано к человеку и машине (профиль, контейнер, guid, uid), лежит в
yamb_config (~/.config/yandex-messenger/config.json), а не в коде — см. `yamb_config.py --init`.

Протокол снят реверсом веб-клиента (см. conarti/yandex-messenger-mcp) и HAR-записи.
"""
import os, re, ssl, socket, json, base64, hashlib, struct, sqlite3, shutil, tempfile, sys, time

import yamb_config

SERVICE = "messenger-prod"
WS_HOST = "push.yandex.ru"
WS_PORT = 443
WS_PATH = "/v2/subscribe/websocket"


# Идентичность читается из конфига ЛЕНИВО, функциями, а не константами модуля:
# импорт обязан проходить и без конфига — этим модулем пользуется сам `yamb_config --init`.
def my_guid():
    return yamb_config.require("my_guid")

def my_uid():
    return yamb_config.require("my_uid")

# --- 1. куки залогиненного профиля/контейнера Firefox ---
def load_cookie_jar(profile=None, container_id=None):
    profile = profile or yamb_config.require("firefox_profile")
    container_id = container_id if container_id is not None else yamb_config.require("container_id")

    con = yamb_config.open_cookies(profile)  # копия БД: Firefox может быть запущен
    where, params = yamb_config.container_clause(container_id)
    rows = con.execute(
        "SELECT name, value, host FROM moz_cookies "
        f"WHERE {where} "
        "AND (host = '.yandex.ru' OR host = 'push.yandex.ru' OR host = 'yandex.ru')",
        params,
    ).fetchall()
    con.close()
    # dedup по имени: при дублях берём последнее (обычно свежее)
    jar = {}
    for name, value, host in rows:
        jar[name] = value
    return jar

def load_cookies():
    return "; ".join(f"{k}={v}" for k, v in load_cookie_jar().items())

# --- 2. минимальный WebSocket-клиент (RFC6455) ---
class WS:
    def __init__(self, host, port, path, cookie, origin="https://yandex.ru", timeout=20):
        raw = socket.create_connection((host, port), timeout=timeout)
        ctx = ssl.create_default_context()
        self.s = ctx.wrap_socket(raw, server_hostname=host)
        key = base64.b64encode(os.urandom(16)).decode()
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {host}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            f"Origin: {origin}\r\n"
            f"Cookie: {cookie}\r\n"
            "User-Agent: Mozilla/5.0\r\n"
            "\r\n"
        )
        self.s.sendall(req.encode())
        resp = self._read_http_headers()
        status = resp.split("\r\n", 1)[0]
        if "101" not in status:
            raise RuntimeError(f"handshake failed: {status}\n{resp[:500]}")
        self.buf = b""

    def _read_http_headers(self):
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = self.s.recv(4096)
            if not chunk:
                break
            data += chunk
        head, _, rest = data.partition(b"\r\n\r\n")
        self._pending = rest
        return head.decode("latin1")

    def _recv(self, n):
        while len(self._pending) < n:
            chunk = self.s.recv(65536)
            if not chunk:
                raise ConnectionError("socket closed")
            self._pending += chunk
        out, self._pending = self._pending[:n], self._pending[n:]
        return out

    def send(self, data, opcode=0x2):
        # клиент ОБЯЗАН маскировать (RFC6455 §5.3)
        fin_op = 0x80 | opcode
        n = len(data)
        if n < 126:
            hdr = struct.pack("!BB", fin_op, 0x80 | n)
        elif n < 65536:
            hdr = struct.pack("!BBH", fin_op, 0x80 | 126, n)
        else:
            hdr = struct.pack("!BBQ", fin_op, 0x80 | 127, n)
        mask = os.urandom(4)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        self.s.sendall(hdr + mask + masked)

    def recv_frame(self):
        b0, b1 = self._recv(2)
        opcode = b0 & 0x0F
        masked = b1 & 0x80
        ln = b1 & 0x7F
        if ln == 126:
            ln = struct.unpack("!H", self._recv(2))[0]
        elif ln == 127:
            ln = struct.unpack("!Q", self._recv(8))[0]
        mask = self._recv(4) if masked else None
        payload = self._recv(ln) if ln else b""
        if mask:
            payload = bytes(c ^ mask[i % 4] for i, c in enumerate(payload))
        return opcode, payload

    def close(self):
        try: self.s.close()
        except Exception: pass

# --- 3. кодек кадров xiva ---
def enc_uint(v):
    if v < 0x80: return bytes([v])
    if v < 0x100: return bytes([0xcc, v])
    if v < 0x10000: return bytes([0xcd, v >> 8, v & 0xff])
    return b"\xce" + struct.pack("!I", v)

def enc_str(v):
    b = v.encode()
    if len(b) < 0x20: return bytes([0xa0 | len(b)]) + b
    if len(b) < 0x100: return bytes([0xd9, len(b)]) + b
    return bytes([0xda]) + struct.pack("!H", len(b)) + b

def encode_data_frame(seq, method, payload):
    header = bytes([0x93]) + enc_uint(0) + enc_uint(seq) + enc_str(method)
    data_section = bytes([0x05]) + b"\x00" * 11
    return bytes([0x01]) + header + data_section + json.dumps(payload).encode()

def _dec_elem(buf, off):
    tag = buf[off]
    if tag < 0x80: return tag, off + 1
    if tag == 0xcc: return buf[off+1], off + 2
    if tag == 0xcd: return struct.unpack("!H", buf[off+1:off+3])[0], off + 3
    if tag == 0xce: return struct.unpack("!I", buf[off+1:off+5])[0], off + 5
    if (tag & 0xe0) == 0xa0:
        ln = tag & 0x1f; return buf[off+1:off+1+ln].decode(), off + 1 + ln
    if tag == 0xd9:
        ln = buf[off+1]; return buf[off+2:off+2+ln].decode(), off + 2 + ln
    if tag == 0xda:
        ln = struct.unpack("!H", buf[off+1:off+3])[0]; return buf[off+3:off+3+ln].decode(), off + 3 + ln
    raise ValueError(f"bad tag {tag:#x} at {off}")

def decode_data_frame(buf):
    frame_type = buf[0]
    arity = buf[1] & 0x0f
    off = 2
    elems = []
    for _ in range(arity):
        v, off = _dec_elem(buf, off)
        elems.append(v)
    json_start = off + 12  # data-section prefix
    payload = json.loads(buf[json_start:].decode()) if json_start < len(buf) else None
    return frame_type, elems, payload

# --- 4. основной сценарий ---
def resolve_chat_id(partner_or_chatid):
    """
    guid собеседника -> ChatId приватного чата; готовый id (с `_` или `/`) — как есть.

    Порядок guid в паре наблюдался в ОБОИХ вариантах, поэтому кандидат сверяется с
    registry-API (yamb_api.private_chat_id). Если API недоступен — падаем на пару,
    отсортированную по возрастанию: ей отвечают все известные живые чаты.
    """
    if "_" in partner_or_chatid or "/" in partner_or_chatid:
        return partner_or_chatid
    try:
        from yamb_api import private_chat_id  # ленивый импорт: yamb_api сам тянет этот модуль
        cid = private_chat_id(partner_or_chatid, my_guid())
        if cid:
            return cid
    except Exception as e:
        print(f"warn: резолв ChatId через registry не удался ({e}), беру пару по сортировке",
              file=sys.stderr)
    return "_".join(sorted((partner_or_chatid, my_guid())))

# --- треды: thread_id — чистая производная от родителя, сети тут нет ---
# Тред — это чат, и серверного «создания треда» не существует: кнопка «Обсудить» ничего
# не шлёт, id вычисляется строковой функцией из {ChatId родителя, Timestamp сообщения},
# а на сервере тред материализуется первым push в этот id.
_PRIVATE_CHAT_RE = re.compile(r"^[0-9a-f-]{36}_[0-9a-f-]{36}$", re.I)
_NUMERIC_CHAT_RE = re.compile(r"^(\d+)/(\d+)/(.+)$")
_THREAD_ID_RE = re.compile(r"^1(\d\d)/(\d+)/(.+)_(\d{16})$")

# для каких префиксов родителя деривация определена: 0 — группа, 1 — канал
_THREADABLE = {"0", "1"}

def build_thread_id(chat_id, timestamp):
    """
    thread_id из чата-родителя и метки родительского сообщения:
      приватный `<guid>_<guid>`  -> `110/0/<guid>_<guid>_<ts>`
      группа    `0/0/<uuid>`     -> `100/0/<uuid>_<ts>`
      канал     `1/0/<uuid>`     -> `101/0/<uuid>_<ts>`

    Radix 10, НЕ radix 2: в самом веб-клиенте написано `100+parseInt(prefix,2)`, что совпадает
    с десятичным лишь на префиксах 0/1, а на бизнес-чате `2/…` даёт NaN. Обратный парсер там
    же использует radix 10 — он и авторитетен. Префиксы вне {0,1} тредов не получают, поэтому
    отказ здесь явный, а не молчаливая кривая строка.
    """
    ts = str(int(timestamp))
    if len(ts) != 16:
        raise ValueError(f"метка родителя должна быть 16-значной (мкс), получено {ts!r}")
    if _PRIVATE_CHAT_RE.match(chat_id):
        return f"110/0/{chat_id}_{ts}"
    m = _NUMERIC_CHAT_RE.match(chat_id)
    if not m:
        raise ValueError(f"{chat_id!r} не распознан как чат — тред не выводится")
    prefix, ns, rest = m.groups()
    if prefix not in _THREADABLE:
        raise ValueError(
            f"тред для чата с префиксом {prefix!r} недоступен: деривация определена "
            "только для групп (0) и каналов (1)")
    return f"{100 + int(prefix)}/{ns}/{rest}_{ts}"

def parse_thread_id(thread_id):
    """Обратный разбор -> (chatId родителя, метка) либо None, если это не thread_id."""
    m = _THREAD_ID_RE.match(thread_id)
    if not m:
        return None
    code, ns, rest, ts = m.groups()
    # 110 (code=='10') — приватный тред: родитель это `rest` целиком
    parent = rest if code == "10" else f"{int(code)}/{ns}/{rest}"
    return parent, ts

def is_thread_id(value):
    return bool(_THREAD_ID_RE.match(value))

def connect_ws(cookie, uid=None, timeout=20):
    """
    Открывает xiva-сокет. Порядок параметров запроса — как у веб-клиента.
    uid обязателен: без него сервер рвёт соединение сразу после handshake.
    """
    session = base64.b16encode(os.urandom(8)).decode().lower()
    session = "-".join(session[i:i+4] for i in range(0, 16, 4))
    from urllib.parse import urlencode
    q = urlencode({
        "service": f"{SERVICE}:version5*common+version5*main",
        "session": session,
        "client": "web_main",
        "user": uid or my_uid(),
    })
    return WS(WS_HOST, WS_PORT, f"{WS_PATH}?{q}", cookie, timeout=timeout)

# Повторы чтения: сервер временами молчит (recv ждёт до таймаута сокета) или шлёт одни
# пинги без ответа. Чтение безопасно повторять - каждая попытка на новом сокете.
# Отправку (yamb_send) так не повторяем: push необратим.
# Здоровое чтение - около секунды, а зависшее соединение не оживает: лучше
# быстро бросить попытку и открыть новое (12.10: попытки по 25 с висели
# все четыре, а новый процесс сразу после прочитал за 1 с).
HISTORY_TRIES = 6             # попыток всего
HISTORY_ATTEMPT_SEC = 10      # срок одной попытки, включая подключение
HISTORY_BACKOFF_SEC = (1, 2, 4, 8)

def _history_once(cookie, params):
    """Одна попытка: свой сокет, запрос history, ждём наш DATA-ответ не дольше срока."""
    deadline = time.monotonic() + HISTORY_ATTEMPT_SEC
    ws = connect_ws(cookie, timeout=HISTORY_ATTEMPT_SEC)
    try:
        seq = 1
        ws.send(encode_data_frame(seq, "history", params), opcode=0x2)
        # читаем кадры, пока не придёт наш DATA-ответ (elems[1] == seq)
        while True:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError(f"нет ответа на history за {HISTORY_ATTEMPT_SEC} с")
            ws.s.settimeout(left)  # recv не дольше остатка срока
            opcode, payload = ws.recv_frame()
            if opcode == 0x8:  # close
                raise ConnectionError(f"server closed: {payload[:200]!r}")
            if opcode == 0x9:  # ping -> pong
                ws.send(payload, opcode=0xA); continue
            if opcode == 0x1:  # текстовый операционный кадр (ping/subscribed)
                continue
            if opcode == 0x2:  # binary DATA
                try:
                    ft, elems, pl = decode_data_frame(payload)
                except Exception:
                    continue
                if ft == 0x01 and len(elems) >= 2 and elems[1] == seq:
                    return pl
    finally:
        ws.close()

def read_history(partner_or_chatid, limit=10, with_chat_data=False, max_timestamp=None):
    """
    Страница истории. with_chat_data просит `ChatDataFilter:{}` — только с ним у треда
    приезжает ThreadParentMessage. max_timestamp — курсор вглубь (строго старше метки).
    Сбои связи (таймаут, обрыв, ошибка TLS) повторяются на новом сокете с паузами.
    """
    chat_id = resolve_chat_id(partner_or_chatid)

    cookie = load_cookies()
    if "Session_id" not in cookie:
        raise RuntimeError("нет Session_id в куках выбранного контейнера — сессия не залогинена")

    req_id = base64.b16encode(os.urandom(8)).decode().lower()
    params = {"RequestId": req_id, "Limit": limit, "ChatId": chat_id}
    if with_chat_data:
        params["ChatDataFilter"] = {}
    if max_timestamp is not None:
        params["MaxTimestamp"] = int(max_timestamp)

    for attempt in range(1, HISTORY_TRIES + 1):
        try:
            return chat_id, _history_once(cookie, params)
        except (OSError, ConnectionError, ssl.SSLError) as e:  # TimeoutError - подкласс OSError
            if attempt == HISTORY_TRIES:
                raise
            pause = HISTORY_BACKOFF_SEC[min(attempt, len(HISTORY_BACKOFF_SEC)) - 1]
            print(f"history: попытка {attempt} не удалась ({type(e).__name__}: {e}), "
                  f"повтор через {pause} с", file=sys.stderr)
            time.sleep(pause)

def read_thread(parent_or_thread_id, parent_ts=None, limit=20):
    """
    Открывает тред как обычный чат — отдельного метода чтения нет. Отдаёт
    (thread_id, parent_message, messages, empty).

    ENTITY_NOT_FOUND(4) здесь = тред ещё НЕ материализован (пуст), а не отказ доступа
    (это был бы ACCESS_DENIED(2)): тред появляется на сервере только с первым push в него.
    """
    if parent_ts is None:
        thread_id = parent_or_thread_id
        if not is_thread_id(thread_id):
            raise ValueError(f"{thread_id!r} не thread_id — нужна ещё метка родителя")
    else:
        thread_id = build_thread_id(resolve_chat_id(parent_or_thread_id), parent_ts)

    _, resp = read_history(thread_id, limit, with_chat_data=True)
    if not resp:
        raise RuntimeError("нет ответа на history треда")
    if resp.get("Status") == 4:
        return thread_id, None, [], True

    parent, msgs = None, []
    for ch in resp.get("Chats") or []:
        raw = ch.get("ThreadParentMessage")
        if raw:
            parent = raw.get("ServerMessage", raw)
        msgs.extend(ch.get("Messages") or [])
    return thread_id, parent, msgs, False

def fmt_ts(mcs):
    try:
        import datetime
        return datetime.datetime.fromtimestamp(int(mcs)/1_000_000).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return str(mcs)

def extract(msg):
    sm = msg.get("ServerMessage", {})
    info = sm.get("ServerMessageInfo", {})
    ts = info.get("Timestamp")
    frm = info.get("From")
    if isinstance(frm, dict):
        frm = frm.get("Guid") or frm.get("Uid")
    cm = sm.get("ClientMessage", {})
    text = None
    if isinstance(cm, dict):
        plain = cm.get("Plain")
        if isinstance(plain, dict):
            text = plain.get("MessageText") or plain.get("Text")
    # распаковка вложенного {'MessageText': ...} до строки
    for _ in range(3):
        if isinstance(text, dict):
            text = text.get("MessageText") or text.get("Text")
        else:
            break
    return ts, frm, text, sm

def attachments(sm):
    """
    Рефы вложений из тела Plain. На проводе у файла только {Id2, Name, Size, Source} —
    ни url, ни бакета; качать по Id2 умеет yamb_api.download_attachment.
    Content-поле в теле одно, но Gallery несёт пачку — отсюда список.
    """
    plain = (sm.get("ClientMessage") or {}).get("Plain") or {}
    refs = []

    def add(kind, holder):
        fi = (holder or {}).get("FileInfo") or {}
        if fi.get("Id2"):
            refs.append({"kind": kind, "file_id": fi["Id2"], "name": fi.get("Name"),
                         "size": fi.get("Size")})

    add("image", plain.get("Image"))
    add("file", plain.get("MiscFile"))
    add("voice", plain.get("Voice"))
    for item in (plain.get("Gallery") or {}).get("Items") or []:
        add("gallery_image", item.get("Image"))
    return refs

def print_message(m, indent="", show_ts=False):
    """Печать одного сообщения: текст/надгробие + вложения + цитаты ответов.
    show_ts - в начале строки метка в мкс (её ждёт yamb_send.py как reply_to_timestamp)."""
    ts, frm, text, sm = extract(m)
    who = "Я" if frm == my_guid() else (frm or "?")
    atts = attachments(sm)
    # удалённое остаётся в истории надгробием: контента нет, метка и From на месте
    if sm.get("ServerMessageInfo", {}).get("Deleted"):
        body = "<удалено>"
    elif text is None:
        body = "" if atts else "<нетекстовое сообщение>"  # стикер/опрос — не разбираем
    else:
        body = repr(text)
    # LastEditTimestamp есть и у удалённых (удаление — та же правка), поэтому не у них
    edited = sm.get("ServerMessageInfo", {}).get("LastEditTimestamp") and body != "<удалено>"
    mark = f"{ts} " if show_ts and ts else ""
    print(f"{indent}{mark}[{fmt_ts(ts)}] {who}: {body}{' (изменено)' if edited else ''}")
    for a in atts:
        kb = f", {a['size'] / 1024:.0f} КБ" if a.get("size") else ""
        print(f"{indent}    📎 {a['kind']}: {a.get('name') or '?'}{kb}  file_id={a['file_id']}")
    # единственный признак «у сообщения есть тред»: списка тредов сервер не отдаёт
    thread = sm.get("ServerMessageInfo", {}).get("ThreadState")
    if thread:
        n = thread.get("LastSeqNo")
        last = thread.get("LastTsMcs")
        parent_chat = ((sm.get("ClientMessage") or {}).get("Plain") or {}).get("ChatId")
        tail = f", последнее {fmt_ts(last)}" if last else ""
        print(f"{indent}    🧵 тред: {n} сообщ.{tail}")
        if parent_chat and ts:
            try:
                print(f"{indent}       {build_thread_id(parent_chat, ts)}")
            except ValueError:
                pass
    # ответ/пересылка: сервер разворачивает ForwardedMessageRefs в ForwardedMessages.
    # Если отвечали на выделенный кусок, сам кусок лежит в Plain.ForwardedMessageStyles[i].Quote
    # (тот же индекс, что у ForwardedMessages), а ForwardedMessages несёт сообщение целиком.
    styles = ((sm.get("ClientMessage") or {}).get("Plain") or {}).get("ForwardedMessageStyles") or []
    for i, fwd in enumerate(sm.get("ForwardedMessages") or []):
        info = fwd.get("ServerMessageInfo", {})
        src = (info.get("From") or {}).get("DisplayName") or "?"
        payload = fwd.get("Payload") or {}
        quoted = (payload.get("Text") or {}).get("MessageText")
        quote = (styles[i] if i < len(styles) else {}).get("Quote")
        fts = info.get("Timestamp")
        fmark = f"{fts} " if show_ts and fts else ""
        if quote and quote != quoted:
            print(f"{indent}    ↳ в ответ на цитату из {fmark}[{fmt_ts(fts)}] {src}: {quote!r}")
        else:
            print(f"{indent}    ↳ в ответ на {fmark}[{fmt_ts(fts)}] {src}: {quoted!r}")
        # у пересланного тело лежит прямо в Payload, а не под ClientMessage.Plain
        for a in attachments({"ClientMessage": {"Plain": payload}}):
            print(f"{indent}        📎 {a['kind']}: {a.get('name') or '?'}  file_id={a['file_id']}")


def chat_messages(target, limit):
    """Сообщения одной страницы истории, по возрастанию метки."""
    _, resp = read_history(target, limit)
    out = []
    for ch in (resp or {}).get("Chats") or []:
        out.extend(ch.get("Messages") or [])
    out.sort(key=lambda m: int(extract(m)[0] or 0))
    return out


def wait_new(state_path, targets, interval=60, hours=6.0):
    """Ждать нового ВХОДЯЩЕГО сообщения в любом из чатов (свои не считаются).

    В state_path (JSON) - последняя увиденная метка входящего по каждому чату; чата там нет -
    берётся текущая, старое новым не считается. Нашлось - печатает новые (с метками в мкс,
    готовыми для reply_to_timestamp), сохраняет состояние, возвращает 0. Таймаут - 3.
    Сбой связи - пишет в stderr и пробует на следующем круге."""
    state = json.load(open(state_path)) if os.path.exists(state_path) else {}
    me = my_guid()
    incoming = lambda msgs: [m for m in msgs if extract(m)[1] != me]
    for t in targets:
        if t in state:
            continue
        for _ in range(10):
            try:
                inc = incoming(chat_messages(t, 10))
                break
            except Exception as e:  # связь: повторить
                print(f"# {t}: {e!r}", file=sys.stderr)
                time.sleep(5)
        else:
            raise SystemExit(f"{t}: история не читается")
        state[t] = int(extract(inc[-1])[0]) if inc else 0
    json.dump(state, open(state_path, "w"))
    deadline = time.time() + hours * 3600
    while time.time() < deadline:
        found = False
        for t in targets:
            try:
                inc = incoming(chat_messages(t, 15))
            except Exception as e:
                print(f"# {t}: {e!r}", file=sys.stderr)
                continue
            new = [m for m in inc if int(extract(m)[0] or 0) > state[t]]
            if new:
                found = True
                print(f"=== {t}: новых {len(new)}")
                for m in new:
                    print_message(m, show_ts=True)
                state[t] = int(extract(new[-1])[0])
        if found:
            json.dump(state, open(state_path, "w"))
            return 0
        time.sleep(interval)
    print("# таймаут, новых нет")
    return 3


USAGE = """usage:
  yamb_read.py <partnerGuid|chatId> [limit] [--ts] [--before <метка>]
  yamb_read.py --thread <parentChatId|guid> <parent_timestamp> [limit] [--ts]
  yamb_read.py --thread <thread_id> [limit] [--ts]
  yamb_read.py --wait <state.json> <partnerGuid|chatId>... [-i секунд] [-t часов]
      --ts    - метка сообщения в мкс в начале строки (для yamb_send.py reply_to_timestamp)
      --before - страница истории строго старше метки в мкс (листать вглубь: метка самого старого
                 сообщения прошлой страницы)
      --wait  - ждать нового входящего в любом из чатов, напечатать и выйти (0); таймаут - код 3"""

if __name__ == "__main__":
    yamb_config.friendly_errors()
    show_ts = "--ts" in sys.argv
    sys.argv = [a for a in sys.argv if a != "--ts"]
    before = None
    if "--before" in sys.argv:
        i = sys.argv.index("--before")
        if i + 1 >= len(sys.argv) or not sys.argv[i + 1].isdigit():
            print(USAGE); sys.exit(2)
        before = int(sys.argv[i + 1])
        del sys.argv[i:i + 2]
    if len(sys.argv) > 1 and sys.argv[1] == "--wait":
        rest, interval, hours, targets = sys.argv[2:], 60, 6.0, []
        i = 0
        while i < len(rest):
            if rest[i] == "-i" and i + 1 < len(rest):
                interval = int(rest[i + 1]); i += 2
            elif rest[i] == "-t" and i + 1 < len(rest):
                hours = float(rest[i + 1]); i += 2
            else:
                targets.append(rest[i]); i += 1
        if len(targets) < 2:
            print(USAGE); sys.exit(2)
        sys.exit(wait_new(targets[0], targets[1:], interval, hours))
    if len(sys.argv) > 1 and sys.argv[1] == "--thread":
        rest = sys.argv[2:]
        if not rest:
            print(USAGE); sys.exit(2)
        if is_thread_id(rest[0]):
            tid, parent_ts = rest[0], None
            limit = int(rest[1]) if len(rest) > 1 else 20
        else:
            if len(rest) < 2:
                print(USAGE); sys.exit(2)
            tid, parent_ts = rest[0], rest[1]
            limit = int(rest[2]) if len(rest) > 2 else 20
        thread_id, parent, msgs, empty = read_thread(tid, parent_ts, limit)
        print(f"ThreadId: {thread_id}")
        parsed = parse_thread_id(thread_id)
        if parsed:
            print(f"родитель: чат {parsed[0]}, сообщение {parsed[1]}")
        if parent:
            print("\nродительское сообщение:")
            print_message({"ServerMessage": parent}, indent="  ")
        if empty:
            print("\nтред пуст (ENTITY_NOT_FOUND): либо в него ещё не писали, "
                  "либо все сообщения удалены")
            sys.exit(0)
        print(f"\nсообщений в треде: {len(msgs)}\n")
        for m in msgs[-limit:]:
            print_message(m, show_ts=show_ts)
        sys.exit(0)

    if len(sys.argv) < 2:
        print(USAGE); sys.exit(2)
    target = sys.argv[1]
    limit = int(sys.argv[2]) if len(sys.argv) > 2 else 10
    chat_id, resp = read_history(target, limit, max_timestamp=before)
    print(f"ChatId: {chat_id}")
    if not resp:
        print("нет ответа"); sys.exit(1)
    if resp.get("Status") not in (None, 0, 1):
        print("Status:", resp.get("Status"), "RAW:", json.dumps(resp)[:400]);
    chats = resp.get("Chats") or []
    msgs = []
    for ch in chats:
        for m in ch.get("Messages", []):
            msgs.append(m)
    print(f"сообщений в ответе: {len(msgs)}\n")
    if not msgs:
        print("RAW keys:", list(resp.keys()))
        print(json.dumps(resp)[:600])
    for m in msgs[-limit:]:
        print_message(m, show_ts=show_ts)
