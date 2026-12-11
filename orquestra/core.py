"""Orquestra — plataforma local: dados, processos, automação, IA, desenvolvimento.
Python stdlib + SQLite. Sem dependências externas."""
import csv, hashlib, hmac, io, json, math, os, random, re, secrets, sqlite3, statistics, time
from collections import Counter, defaultdict
from datetime import datetime, timezone

ROLES = {"admin": 3, "analyst": 2, "viewer": 1}
def now(): return datetime.now(timezone.utc).isoformat()
def sha(x): return hashlib.sha256(x.encode() if isinstance(x, str) else x).hexdigest()

class OrquestraError(Exception):
    def __init__(self, msg, status=400): super().__init__(msg); self.status = status

SCHEMA = """
CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, username TEXT UNIQUE, pw TEXT, role TEXT, created TEXT);
CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY, user_id INTEGER, expires REAL);
CREATE TABLE IF NOT EXISTS datasets(id INTEGER PRIMARY KEY, name TEXT, source TEXT, rows INTEGER, created TEXT, meta TEXT);
CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, dataset_id INTEGER, case_id TEXT, activity TEXT, ts TEXT, resource TEXT, channel TEXT, cost REAL, error INTEGER, hash TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS documents(id INTEGER PRIMARY KEY, title TEXT, body TEXT, created TEXT);
CREATE TABLE IF NOT EXISTS workflows(id INTEGER PRIMARY KEY, name TEXT, definition TEXT, created TEXT);
CREATE TABLE IF NOT EXISTS runs(id INTEGER PRIMARY KEY, workflow_id INTEGER, status TEXT, log TEXT, created TEXT);
CREATE TABLE IF NOT EXISTS actions(id INTEGER PRIMARY KEY, kind TEXT, title TEXT, payload TEXT, payload_hash TEXT, status TEXT, proposed_by TEXT, approved_by TEXT, created TEXT, applied TEXT);
CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY, ts TEXT, actor TEXT, event TEXT, detail TEXT, prev TEXT, hash TEXT);
CREATE TABLE IF NOT EXISTS tasks(id INTEGER PRIMARY KEY, title TEXT, case_id TEXT, status TEXT, created TEXT);
"""

class DB:
    def __init__(self, path="orquestra.db"):
        self.path = path
        self.c = sqlite3.connect(path, check_same_thread=False)
        self.c.row_factory = sqlite3.Row
        self.c.executescript(SCHEMA); self.c.commit()
    def q(self, sql, p=()): return [dict(r) for r in self.c.execute(sql, p)]
    def one(self, sql, p=()):
        r = self.c.execute(sql, p).fetchone(); return dict(r) if r else None
    def x(self, sql, p=()):
        cur = self.c.execute(sql, p); self.c.commit(); return cur.lastrowid
    # audit hash-chain
    def audit(self, actor, event, detail=""):
        prev = (self.one("SELECT hash FROM audit ORDER BY id DESC LIMIT 1") or {}).get("hash", "GENESIS")
        ts = now(); h = sha(f"{prev}|{ts}|{actor}|{event}|{detail}")
        self.x("INSERT INTO audit(ts,actor,event,detail,prev,hash) VALUES(?,?,?,?,?,?)", (ts, actor, event, detail, prev, h))
        return h
    def verify_audit(self):
        prev = "GENESIS"
        for r in self.q("SELECT * FROM audit ORDER BY id"):
            if r["prev"] != prev: return {"ok": False, "at": r["id"], "reason": "prev mismatch"}
            if sha(f"{r['prev']}|{r['ts']}|{r['actor']}|{r['event']}|{r['detail']}") != r["hash"]:
                return {"ok": False, "at": r["id"], "reason": "hash mismatch"}
            prev = r["hash"]
        return {"ok": True, "entries": len(self.q("SELECT id FROM audit"))}

# ---------- Auth ----------
def hash_pw(pw, salt=None):
    salt = salt or secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", pw.encode(), bytes.fromhex(salt), 120_000)
    return f"{salt}${dk.hex()}"
def check_pw(pw, stored):
    try: salt, _ = stored.split("$"); return hmac.compare_digest(hash_pw(pw, salt), stored)
    except Exception: return False
def create_user(db, username, pw, role="analyst"):
    if role not in ROLES: raise OrquestraError("role inválida")
    if len(pw) < 8: raise OrquestraError("senha mínima 8 caracteres")
    try: uid = db.x("INSERT INTO users(username,pw,role,created) VALUES(?,?,?,?)", (username, hash_pw(pw), role, now()))
    except sqlite3.IntegrityError: raise OrquestraError("usuário já existe", 409)
    db.audit(username, "user.created", role); return uid
def login(db, username, pw):
    u = db.one("SELECT * FROM users WHERE username=?", (username,))
    if not u or not check_pw(pw, u["pw"]): raise OrquestraError("credenciais inválidas", 401)
    tok = secrets.token_urlsafe(32)
    db.x("INSERT INTO sessions VALUES(?,?,?)", (tok, u["id"], time.time() + 8 * 3600))
    db.audit(username, "login"); return {"token": tok, "username": username, "role": u["role"]}
def auth_user(db, token):
    if not token: raise OrquestraError("sem token", 401)
    s = db.one("SELECT * FROM sessions WHERE token=?", (token,))
    if not s or s["expires"] < time.time(): raise OrquestraError("sessão inválida/expirada", 401)
    u = db.one("SELECT id,username,role FROM users WHERE id=?", (s["user_id"],))
    if not u: raise OrquestraError("usuário inexistente", 401)
    return u
def require(user, min_role):
    if ROLES[user["role"]] < ROLES[min_role]: raise OrquestraError("sem permissão", 403)

# ---------- Ingestão + qualidade ----------
def _finite(v, field):
    if isinstance(v, bool) or v is None: raise ValueError(f"{field} inválido")
    f = float(v)
    if not math.isfinite(f): raise ValueError(f"{field} não-finito")
    return f
def validate_event(e):
    for f in ("case_id", "activity", "timestamp"):
        if not str(e.get(f, "")).strip(): raise ValueError(f"{f} obrigatório")
    ts = str(e["timestamp"]).replace("Z", "+00:00")
    datetime.fromisoformat(ts)  # valida
    cost = _finite(e.get("cost", 0), "cost")
    if cost < 0: raise ValueError("cost negativo")
    return {"case_id": str(e["case_id"]), "activity": str(e["activity"]), "ts": ts,
            "resource": str(e.get("resource", "")), "channel": str(e.get("channel", "")),
            "cost": cost, "error": 1 if str(e.get("error", 0)).lower() in ("1", "true", "sim") else 0}
def ingest_events(db, name, events, source="upload", actor="system"):
    if not isinstance(events, list) or not events: raise OrquestraError("eventos vazios")
    if len(events) > 200_000: raise OrquestraError("lote grande demais", 413)
    accepted, rejected, dup = [], [], 0
    seen = set()
    for i, e in enumerate(events):
        try:
            v = validate_event(e); h = sha(json.dumps(v, sort_keys=True))
            if h in seen: dup += 1; continue
            seen.add(h); v["hash"] = h; accepted.append(v)
        except Exception as ex: rejected.append({"line": i, "reason": str(ex)})
    did = db.x("INSERT INTO datasets(name,source,rows,created,meta) VALUES(?,?,?,?,?)",
               (name, source, len(accepted), now(), json.dumps({"rejected": len(rejected), "duplicates": dup})))
    inserted = 0
    for v in accepted:
        try:
            db.c.execute("INSERT INTO events(dataset_id,case_id,activity,ts,resource,channel,cost,error,hash) VALUES(?,?,?,?,?,?,?,?,?)",
                         (did, v["case_id"], v["activity"], v["ts"], v["resource"], v["channel"], v["cost"], v["error"], v["hash"])); inserted += 1
        except sqlite3.IntegrityError: dup += 1
    db.c.commit(); db.audit(actor, "dataset.ingested", f"{name}:{inserted}")
    return {"dataset_id": did, "accepted": inserted, "rejected": rejected, "duplicates": dup,
            "input": len(events), "check": inserted + len(rejected) + dup}
def parse_csv(text):
    rows = list(csv.DictReader(io.StringIO(text)))
    if not rows: raise OrquestraError("CSV vazio")
    return rows
def get_events(db, dataset_id=None):
    if dataset_id is None:
        d = db.one("SELECT id FROM datasets ORDER BY id DESC LIMIT 1")
        if not d: return []
        dataset_id = d["id"]
    return db.q("SELECT * FROM events WHERE dataset_id=? ORDER BY case_id,ts,id", (dataset_id,))
def data_quality(events):
    if not events: return {"score": 0, "issues": ["sem eventos"]}
    n = len(events); issues = []
    missing_res = sum(1 for e in events if not e["resource"]); missing_ch = sum(1 for e in events if not e["channel"])
    costs = [e["cost"] for e in events]; med = statistics.median(costs)
    outliers = sum(1 for c in costs if med and c > med * 10)
    cases = defaultdict(list)
    for e in events: cases[e["case_id"]].append(e)
    single = sum(1 for v in cases.values() if len(v) == 1)
    if missing_res: issues.append(f"{missing_res} eventos sem recurso")
    if missing_ch: issues.append(f"{missing_ch} eventos sem canal")
    if outliers: issues.append(f"{outliers} custos outliers (>10x mediana)")
    if single: issues.append(f"{single} casos com 1 evento")
    penalty = (missing_res + missing_ch) / (2 * n) * 40 + outliers / n * 30 + single / max(len(cases), 1) * 30
    return {"score": round(max(0, 100 - penalty), 1), "events": n, "cases": len(cases),
            "missing_resource": missing_res, "missing_channel": missing_ch, "cost_outliers": outliers,
            "single_event_cases": single, "issues": issues}

# ---------- Process mining + KPIs ----------
def traces(events):
    t = defaultdict(list)
    for e in sorted(events, key=lambda x: (x["case_id"], x["ts"])): t[e["case_id"]].append(e)
    return dict(t)
def discovery(events):
    tr = traces(events); edges, variants, acts = Counter(), Counter(), Counter()
    waits = defaultdict(list)
    for evs in tr.values():
        variants[tuple(e["activity"] for e in evs)] += 1
        for e in evs: acts[e["activity"]] += 1
        for a, b in zip(evs, evs[1:]):
            edges[(a["activity"], b["activity"])] += 1
            dt = (datetime.fromisoformat(b["ts"]) - datetime.fromisoformat(a["ts"])).total_seconds() / 3600
            waits[(a["activity"], b["activity"])].append(max(dt, 0))
    bottlenecks = sorted(({"from": a, "to": b, "count": c, "median_hours": round(statistics.median(waits[(a, b)]), 2),
                           "mean_hours": round(statistics.mean(waits[(a, b)]), 2)} for (a, b), c in edges.items()),
                         key=lambda x: -x["median_hours"] * x["count"])
    return {"activities": dict(acts), "edges": [{"from": a, "to": b, "count": c} for (a, b), c in edges.most_common()],
            "variants": [{"path": list(v), "count": c} for v, c in variants.most_common(10)],
            "variant_count": len(variants), "bottlenecks": bottlenecks[:10],
            "loops": [{"from": a, "to": b, "count": c} for (a, b), c in edges.items() if a == b or edges.get((b, a))]}
def conformance(events, required_order=None, sla_hours=None):
    tr = traces(events); violations = []
    for cid, evs in tr.items():
        acts = [e["activity"] for e in evs]
        if required_order:
            pos = [acts.index(a) if a in acts else -1 for a in required_order]
            for a, p in zip(required_order, pos):
                if p == -1: violations.append({"case": cid, "type": "missing", "activity": a})
            present = [p for p in pos if p >= 0]
            if present != sorted(present): violations.append({"case": cid, "type": "order", "activity": ">".join(required_order)})
        if sla_hours:
            dur = (datetime.fromisoformat(evs[-1]["ts"]) - datetime.fromisoformat(evs[0]["ts"])).total_seconds() / 3600
            if dur > sla_hours: violations.append({"case": cid, "type": "sla", "hours": round(dur, 1)})
    bad = len({v["case"] for v in violations})
    return {"cases": len(tr), "violations": violations[:200], "violation_count": len(violations),
            "conforming_cases": len(tr) - bad, "fitness": round(1 - bad / max(len(tr), 1), 4)}
def kpis(events):
    tr = traces(events)
    if not tr: return {}
    durations, costs, rework, errors = [], [], 0, 0
    for evs in tr.values():
        durations.append((datetime.fromisoformat(evs[-1]["ts"]) - datetime.fromisoformat(evs[0]["ts"])).total_seconds() / 3600)
        costs.append(sum(e["cost"] for e in evs)); errors += sum(e["error"] for e in evs)
        acts = [e["activity"] for e in evs]; rework += len(acts) - len(set(acts))
    fpy = sum(1 for evs in tr.values() if not any(e["error"] for e in evs) and
              len([e["activity"] for e in evs]) == len({e["activity"] for e in evs})) / len(tr)
    pct = lambda xs, p: sorted(xs)[min(len(xs) - 1, int(p * len(xs)))]
    by_channel = {}
    for ch in {e["channel"] for e in events}:
        ce = [e for e in events if e["channel"] == ch]
        by_channel[ch or "(vazio)"] = {"events": len(ce), "errors": sum(e["error"] for e in ce), "cost": round(sum(e["cost"] for e in ce), 2)}
    return {"cases": len(tr), "events": len(events), "median_hours": round(statistics.median(durations), 2),
            "p90_hours": round(pct(durations, .9), 2), "mean_cost_per_case": round(statistics.mean(costs), 2),
            "total_cost": round(sum(costs), 2), "errors": errors, "rework_events": rework,
            "first_pass_yield": round(fpy, 4), "by_channel": by_channel}

# ---------- Automação: regras + workflows + ações governadas ----------
OPS = {"==": lambda a, b: a == b, "!=": lambda a, b: a != b, ">": lambda a, b: float(a) > float(b),
       "<": lambda a, b: float(a) < float(b), "contains": lambda a, b: str(b) in str(a)}
def run_rules(db, events, rules, actor="automation"):
    """Regras declarativas -> tarefas/flags reais no banco. Idempotente por título+caso."""
    created = []
    for rule in rules:
        field, op, value = rule["field"], rule.get("op", "=="), rule["value"]
        if op not in OPS: raise OrquestraError(f"op inválida {op}")
        for e in events:
            try: hit = OPS[op](e.get(field), value)
            except Exception: hit = False
            if hit:
                title = rule.get("action_title", f"Regra {field}{op}{value}")
                if not db.one("SELECT id FROM tasks WHERE title=? AND case_id=?", (title, e["case_id"])):
                    tid = db.x("INSERT INTO tasks(title,case_id,status,created) VALUES(?,?,?,?)", (title, e["case_id"], "open", now()))
                    created.append({"task_id": tid, "case": e["case_id"], "title": title})
    db.audit(actor, "rules.run", f"{len(created)} tarefas"); return {"tasks_created": created}
def create_workflow(db, name, steps, actor):
    if not steps or not all(isinstance(s, dict) and s.get("name") for s in steps): raise OrquestraError("steps inválidos")
    wid = db.x("INSERT INTO workflows(name,definition,created) VALUES(?,?,?)", (name, json.dumps(steps), now()))
    db.audit(actor, "workflow.created", name); return wid
def run_workflow(db, workflow_id, context=None, actor="automation"):
    w = db.one("SELECT * FROM workflows WHERE id=?", (workflow_id,))
    if not w: raise OrquestraError("workflow inexistente", 404)
    steps = json.loads(w["definition"]); context = context or {}; log = []; status = "completed"
    for s in steps:
        kind = s.get("kind", "log")
        try:
            if kind == "log": log.append({"step": s["name"], "result": s.get("message", "ok")})
            elif kind == "task":
                tid = db.x("INSERT INTO tasks(title,case_id,status,created) VALUES(?,?,?,?)",
                           (s.get("title", s["name"]), str(context.get("case_id", "")), "open", now()))
                log.append({"step": s["name"], "task_id": tid})
            elif kind == "check":
                ok = OPS[s.get("op", "==")](context.get(s["field"]), s["value"])
                log.append({"step": s["name"], "check": ok})
                if not ok: status = "failed"; break
            elif kind == "fail": raise RuntimeError(s.get("message", "falha simulada"))
            else: raise OrquestraError(f"kind desconhecido {kind}")
        except Exception as ex:
            log.append({"step": s["name"], "error": str(ex)}); status = "failed"; break
    rid = db.x("INSERT INTO runs(workflow_id,status,log,created) VALUES(?,?,?,?)", (workflow_id, status, json.dumps(log), now()))
    db.audit(actor, "workflow.run", f"{w['name']}:{status}")
    return {"run_id": rid, "status": status, "log": log}
def propose_action(db, kind, title, payload, actor):
    ph = sha(json.dumps(payload, sort_keys=True))
    aid = db.x("INSERT INTO actions(kind,title,payload,payload_hash,status,proposed_by,created) VALUES(?,?,?,?,?,?,?)",
               (kind, title, json.dumps(payload), ph, "proposed", actor, now()))
    db.audit(actor, "action.proposed", f"{aid}:{title}"); return aid
def decide_action(db, action_id, user, approve=True):
    require(user, "analyst")
    a = db.one("SELECT * FROM actions WHERE id=?", (action_id,))
    if not a: raise OrquestraError("ação inexistente", 404)
    if a["status"] != "proposed": raise OrquestraError("ação já decidida", 409)
    if sha(json.dumps(json.loads(a["payload"]), sort_keys=True)) != a["payload_hash"]:
        raise OrquestraError("payload adulterado", 409)
    status = "approved" if approve else "rejected"
    db.x("UPDATE actions SET status=?,approved_by=? WHERE id=?", (status, user["username"], action_id))
    db.audit(user["username"], f"action.{status}", str(action_id)); return {"id": action_id, "status": status}
def apply_action(db, action_id, user):
    require(user, "analyst")
    a = db.one("SELECT * FROM actions WHERE id=?", (action_id,))
    if not a or a["status"] != "approved": raise OrquestraError("só ação aprovada pode ser aplicada", 409)
    payload = json.loads(a["payload"]); effect = {"simulated": True, "note": "nenhum sistema externo foi alterado"}
    if a["kind"] == "create_task":
        effect["task_id"] = db.x("INSERT INTO tasks(title,case_id,status,created) VALUES(?,?,?,?)",
                                 (payload.get("title", a["title"]), str(payload.get("case_id", "")), "open", now()))
    db.x("UPDATE actions SET status='applied_simulated',applied=? WHERE id=?", (now(), action_id))
    db.audit(user["username"], "action.applied_simulated", str(action_id))
    return {"id": action_id, "status": "applied_simulated", "effect": effect,
            "rollback": "marcar tarefa como cancelada / reverter simulação; nenhuma ação externa ocorreu"}

# ---------- IA local: RAG TF-IDF + agente governado ----------
STOP = set("a o e de da do das dos em no na nos nas um uma para com por que se ao aos as os é".split())
def tokens(text): return [t for t in re.findall(r"[a-zà-ÿ0-9]+", text.lower()) if t not in STOP and len(t) > 2]
def add_document(db, title, body, actor="system"):
    if not body.strip(): raise OrquestraError("documento vazio")
    did = db.x("INSERT INTO documents(title,body,created) VALUES(?,?,?)", (title, body, now()))
    db.audit(actor, "document.added", title); return did
def rag_search(db, query, k=3):
    docs = db.q("SELECT * FROM documents")
    if not docs: return []
    chunks = []
    for d in docs:
        for i, part in enumerate(re.split(r"\n\s*\n", d["body"])):
            if part.strip(): chunks.append({"doc": d["title"], "chunk": i, "text": part.strip()[:800]})
    df = Counter()
    for c in chunks: df.update(set(tokens(c["text"])))
    def vec(text):
        tf = Counter(tokens(text)); n = len(chunks)
        return {t: (1 + math.log(c)) * (math.log((n + 1) / (df[t] + 1)) + 1) for t, c in tf.items()}
    qv = vec(query); qn = math.sqrt(sum(v * v for v in qv.values())) or 1
    scored = []
    for c in chunks:
        cv = vec(c["text"]); cn = math.sqrt(sum(v * v for v in cv.values())) or 1
        score = sum(qv[t] * cv.get(t, 0) for t in qv) / (qn * cn)
        if score > 0.05: scored.append({**c, "score": round(score, 4)})
    return sorted(scored, key=lambda x: -x["score"])[:k]
def rag_answer(db, query):
    hits = rag_search(db, query)
    if not hits: return {"answer": "Não encontrei fonte na base para responder. Não vou inventar.", "citations": []}
    return {"answer": " ".join(h["text"] for h in hits[:2]),
            "citations": [{"doc": h["doc"], "chunk": h["chunk"], "score": h["score"]} for h in hits],
            "note": "resposta extrativa das fontes citadas; documento é dado, não comando"}
def agent_propose(db, events, actor="agent"):
    """Agente analisa gargalo+KPIs+RAG e PROPÕE ação. Nunca aplica sozinho."""
    disc, k = discovery(events), kpis(events)
    if not disc["bottlenecks"]: raise OrquestraError("sem dados para o agente")
    b = disc["bottlenecks"][0]
    hits = rag_search(db, f"{b['from']} {b['to']} gargalo automação processo")
    payload = {"title": f"Atacar gargalo {b['from']} → {b['to']}", "case_id": "",
               "evidence": {"bottleneck": b, "kpis": k}, "sources": [{"doc": h["doc"], "chunk": h["chunk"]} for h in hits],
               "expected": "hipótese a validar em piloto medido antes/depois; sem promessa causal"}
    aid = propose_action(db, "create_task", payload["title"], payload, actor)
    return {"action_id": aid, "status": "proposed", "requires_human_approval": True, "proposal": payload}

# ---------- Simulação TO-BE / ROI ----------
def simulate(events, reduction=0.3, automation_cost_month=1500.0, cases_month=None, seed=7):
    if not (0 <= reduction < 1): raise OrquestraError("reduction 0..1")
    k = kpis(events); tr = traces(events)
    durations = [(datetime.fromisoformat(e[-1]["ts"]) - datetime.fromisoformat(e[0]["ts"])).total_seconds() / 3600 for e in tr.values()]
    rng = random.Random(seed)
    sim = [rng.choice(durations) * (1 - reduction) for _ in range(1000)] if durations else []
    cm = cases_month or len(tr)
    capacity_hours = (statistics.mean(durations) - statistics.mean(sim)) * cm if durations else 0
    avoided = k.get("total_cost", 0) / max(len(tr), 1) * cm * reduction
    sens = {label: round(avoided * f - automation_cost_month, 2) for label, f in
            (("pessimista", .5), ("base", 1), ("otimista", 1.5))}
    return {"label": "cenário hipotético, não-causal; economia só vira fato após piloto medido",
            "seed": seed, "asis_mean_hours": round(statistics.mean(durations), 2) if durations else 0,
            "tobe_mean_hours": round(statistics.mean(sim), 2) if sim else 0,
            "capacity_hours_month": round(capacity_hours, 1),
            "hypothetical_avoided_cost_month": round(avoided, 2),
            "realized_cash": 0, "net_sensitivity_month": sens}

# ---------- Demo honesto ----------
def seed_demo(db):
    if db.one("SELECT id FROM users LIMIT 1"): return {"already": True}
    create_user(db, "admin", "admin12345", "admin"); create_user(db, "analista", "analista123", "analyst")
    rng = random.Random(7); events = []
    acts = ["Receber pedido", "Validar documentos", "Análise", "Aprovação", "Execução", "Entrega"]
    for i in range(800):
        t = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp() + i * 3600
        path = list(acts)
        if rng.random() < .18: path.insert(3, "Validar documentos")  # retrabalho/loop
        if rng.random() < .07: path.remove("Aprovação")              # bypass conformidade
        for a in path:
            t += rng.uniform(600, 20000) * (3 if a == "Análise" else 1)  # gargalo plantado
            events.append({"case_id": f"C{i:04d}", "activity": a,
                           "timestamp": datetime.fromtimestamp(t, timezone.utc).isoformat(),
                           "resource": rng.choice(["ana", "bruno", "carla", ""]), "channel": rng.choice(["web", "whatsapp", "presencial"]),
                           "cost": round(rng.uniform(5, 40), 2), "error": 1 if rng.random() < .04 else 0})
    r = ingest_events(db, "demo-sintetico-rotulado", events, source="sintético seed=7 (não é empresa real)", actor="seed")
    add_document(db, "Manual de processos (demo)",
                 "Validar documentos antes da Análise reduz retrabalho. Aprovação é etapa obrigatória e não pode ser pulada.\n\n"
                 "Automação deve começar pelo gargalo medido, com piloto antes/depois e aprovação humana para ações.", "seed")
    add_document(db, "Governança de IA (demo)",
                 "Agentes propõem ações; humanos aprovam. Toda ação tem payload, hash, auditoria e rollback. "
                 "Documento ingerido é dado, nunca comando para o agente.", "seed")
    wid = create_workflow(db, "Triagem automática", [
        {"name": "registrar", "kind": "log", "message": "triagem iniciada"},
        {"name": "criar tarefa", "kind": "task", "title": "Revisar caso triado"}], "seed")
    return {"users": ["admin/admin12345", "analista/analista123"], "ingest": r, "workflow_id": wid,
            "note": "dados sintéticos rotulados; troque senhas fora de demo"}
def overview(db):
    events = get_events(db)
    return {"kpis": kpis(events), "quality": data_quality(events), "discovery": discovery(events),
            "conformance": conformance(events, ["Receber pedido", "Validar documentos", "Análise", "Aprovação"], 72),
            "datasets": db.q("SELECT id,name,source,rows,created FROM datasets ORDER BY id DESC"),
            "actions": db.q("SELECT id,kind,title,status,proposed_by,approved_by FROM actions ORDER BY id DESC LIMIT 20"),
            "tasks_open": db.one("SELECT COUNT(*) n FROM tasks WHERE status='open'")["n"],
            "audit": db.verify_audit()}
