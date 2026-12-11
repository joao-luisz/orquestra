import json, os, sys, threading, unittest, urllib.request, urllib.error
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from http.server import ThreadingHTTPServer
from orquestra.core import DB, seed_demo
from orquestra.server import make_handler

class Api(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db = DB(":memory:"); seed_demo(cls.db)
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(cls.db))
        cls.port = cls.srv.server_address[1]
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()
    @classmethod
    def tearDownClass(cls): cls.srv.shutdown()
    def req(self, path, body=None, token=None):
        r = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}",
            data=json.dumps(body).encode() if body is not None else None,
            headers={"Content-Type": "application/json", **({"Authorization": "Bearer " + token} if token else {})},
            method="POST" if body is not None else "GET")
        try:
            with urllib.request.urlopen(r) as resp: return resp.status, json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as e: return e.code, json.loads(e.read() or b"{}")
    def test_fluxo_completo(self):
        self.assertEqual(self.req("/api/health")[0], 200)
        self.assertEqual(self.req("/api/overview")[0], 401)
        s, d = self.req("/api/login", {"username": "admin", "password": "admin12345"}); tok = d["token"]
        s, o = self.req("/api/overview", token=tok); self.assertEqual(o["kpis"]["cases"], 800)
        s, r = self.req("/api/rag", {"query": "governança agentes aprovação"}, tok); self.assertTrue(r["citations"])
        s, a = self.req("/api/agent/propose", {}, tok); aid = a["action_id"]
        self.assertEqual(self.req(f"/api/actions/{aid}/apply", {}, tok)[0], 409)
        self.assertEqual(self.req(f"/api/actions/{aid}/approve", {}, tok)[0], 200)
        self.assertEqual(self.req(f"/api/actions/{aid}/apply", {}, tok)[0], 200)
        s, sim = self.req("/api/simulate", {"reduction": .3}, tok); self.assertEqual(sim["realized_cash"], 0)
        self.assertEqual(self.req("/api/inexistente", token=tok)[0], 404)
    def test_frontend(self):
        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/") as r:
            self.assertIn("Orquestra", r.read().decode())
if __name__ == "__main__": unittest.main()
