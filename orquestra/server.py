import json, os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs
from .core import *

WEB = os.path.join(os.path.dirname(__file__), "..", "web")
MIME = {".html": "text/html; charset=utf-8", ".js": "text/javascript", ".css": "text/css"}

def make_handler(db):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a): pass
        def send_json(self, obj, status=200):
            body = json.dumps(obj, ensure_ascii=False).encode()
            self.send_response(status); self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
        def body(self):
            n = int(self.headers.get("Content-Length", 0))
            if n > 5_000_000: raise OrquestraError("payload grande demais", 413)
            raw = self.rfile.read(n) if n else b"{}"
            try: return json.loads(raw or b"{}")
            except Exception: raise OrquestraError("JSON malformado", 400)
        def user(self):
            tok = (self.headers.get("Authorization", "").replace("Bearer ", "") or None)
            return auth_user(db, tok)
        def do_GET(self):
            p = urlparse(self.path).path
            try:
                if p in ("/", "/index.html", "/app.js", "/style.css"):
                    f = "index.html" if p == "/" else p[1:]
                    data = open(os.path.join(WEB, f), "rb").read()
                    self.send_response(200); self.send_header("Content-Type", MIME[os.path.splitext(f)[1]])
                    self.send_header("Content-Length", str(len(data))); self.end_headers(); self.wfile.write(data); return
                if p == "/api/health": return self.send_json({"ok": True, "service": "orquestra"})
                u = self.user()
                if p == "/api/overview": return self.send_json(overview(db))
                if p == "/api/audit": return self.send_json({"verify": db.verify_audit(), "entries": db.q("SELECT id,ts,actor,event,detail FROM audit ORDER BY id DESC LIMIT 50")})
                if p == "/api/tasks": return self.send_json(db.q("SELECT * FROM tasks ORDER BY id DESC LIMIT 100"))
                if p == "/api/workflows": return self.send_json(db.q("SELECT * FROM workflows ORDER BY id DESC"))
                if p == "/api/documents": return self.send_json(db.q("SELECT id,title,created FROM documents ORDER BY id DESC"))
                return self.send_json({"error": "rota inexistente"}, 404)
            except OrquestraError as e: return self.send_json({"error": str(e)}, e.status)
            except Exception as e: return self.send_json({"error": "erro interno"}, 500)
        def do_POST(self):
            p = urlparse(self.path).path
            try:
                b = self.body()
                if p == "/api/login": return self.send_json(login(db, b.get("username", ""), b.get("password", "")))
                u = self.user()
                if p == "/api/ingest":
                    require(u, "analyst")
                    events = parse_csv(b["csv"]) if b.get("csv") else b.get("events")
                    return self.send_json(ingest_events(db, b.get("name", "upload"), events, actor=u["username"]))
                if p == "/api/documents":
                    require(u, "analyst"); return self.send_json({"id": add_document(db, b["title"], b["body"], u["username"])})
                if p == "/api/rag": return self.send_json(rag_answer(db, b.get("query", "")))
                if p == "/api/agent/propose":
                    require(u, "analyst"); return self.send_json(agent_propose(db, get_events(db), u["username"]))
                if p.startswith("/api/actions/"):
                    parts = p.split("/"); aid, verb = int(parts[3]), parts[4]
                    if verb == "approve": return self.send_json(decide_action(db, aid, u, True))
                    if verb == "reject": return self.send_json(decide_action(db, aid, u, False))
                    if verb == "apply": return self.send_json(apply_action(db, aid, u))
                if p == "/api/rules/run":
                    require(u, "analyst"); return self.send_json(run_rules(db, get_events(db), b.get("rules", []), u["username"]))
                if p == "/api/workflows":
                    require(u, "analyst"); return self.send_json({"id": create_workflow(db, b["name"], b["steps"], u["username"])})
                if p.startswith("/api/workflows/") and p.endswith("/run"):
                    require(u, "analyst"); return self.send_json(run_workflow(db, int(p.split("/")[3]), b.get("context", {}), u["username"]))
                if p == "/api/simulate":
                    return self.send_json(simulate(get_events(db), float(b.get("reduction", .3)),
                                                   float(b.get("automation_cost_month", 1500)), seed=int(b.get("seed", 7))))
                if p == "/api/users":
                    require(u, "admin"); return self.send_json({"id": create_user(db, b["username"], b["password"], b.get("role", "viewer"))})
                return self.send_json({"error": "rota inexistente"}, 404)
            except OrquestraError as e: return self.send_json({"error": str(e)}, e.status)
            except (KeyError, ValueError, TypeError): return self.send_json({"error": "campos inválidos/faltantes"}, 422)
            except Exception: return self.send_json({"error": "erro interno"}, 500)
    return H

def serve(db_path="orquestra.db", port=8765):
    db = DB(db_path); seed_demo(db)
    print(f"Orquestra em http://127.0.0.1:{port}  (demo: admin/admin12345)")
    ThreadingHTTPServer(("127.0.0.1", port), make_handler(db)).serve_forever()
