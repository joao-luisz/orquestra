import json, os, sys, tempfile, unittest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from orquestra.core import *

def ev(cid, act, h, **kw):
    return {"case_id": cid, "activity": act, "timestamp": f"2026-01-01T{h:02d}:00:00+00:00",
            "resource": kw.get("resource", "ana"), "channel": kw.get("channel", "web"),
            "cost": kw.get("cost", 10), "error": kw.get("error", 0)}

class T(unittest.TestCase):
    def setUp(self):
        self.db = DB(":memory:"); seed_demo(self.db)
        self.admin = {"username": "admin", "role": "admin"}
        self.viewer = {"username": "v", "role": "viewer"}
    def test_auth_rbac(self):
        tok = login(self.db, "admin", "admin12345")["token"]
        self.assertEqual(auth_user(self.db, tok)["role"], "admin")
        with self.assertRaises(OrquestraError): login(self.db, "admin", "errada123")
        with self.assertRaises(OrquestraError): auth_user(self.db, "lixo")
        with self.assertRaises(OrquestraError): require(self.viewer, "analyst")
    def test_ingest_hostil_idempotente(self):
        rows = [ev("1", "A", 1), ev("1", "A", 1), ev("2", "B", 2, cost=float("inf")),
                ev("3", "C", 3, cost=float("nan")), {"case_id": "", "activity": "X", "timestamp": "2026-01-01T00:00:00+00:00"},
                ev("4", "D", 4)]
        r = ingest_events(self.db, "hostil", rows)
        self.assertEqual(r["input"], r["check"]); self.assertEqual(len(r["rejected"]), 3); self.assertGreaterEqual(r["duplicates"], 1)
        r2 = ingest_events(self.db, "hostil2", [ev("1", "A", 1)])  # mesmo hash global
        self.assertEqual(r2["accepted"], 0)
    def test_csv(self):
        rows = parse_csv("case_id,activity,timestamp,cost\n1,A,2026-01-01T01:00:00+00:00,5\n")
        self.assertEqual(ingest_events(self.db, "csv", rows)["accepted"], 1)
    def test_discovery_loop_e_gargalo(self):
        evs = []
        for i in range(20):
            for j, a in enumerate(["A", "B", "C", "B", "D"]): evs.append(validate_event(ev(str(i), a, j)))
        # validate_event devolve ts; discovery usa ts
        d = discovery([{**e, "error": 0} for e in evs])
        edges = {(e["from"], e["to"]) for e in d["edges"]}
        self.assertIn(("C", "B"), edges); self.assertTrue(d["loops"])
    def test_demo_kpis_conformidade(self):
        o = overview(self.db)
        self.assertEqual(o["kpis"]["cases"], 800); self.assertGreater(o["conformance"]["violation_count"], 0)
        self.assertLess(o["kpis"]["first_pass_yield"], 1); self.assertTrue(o["audit"]["ok"])
        b = o["discovery"]["bottlenecks"][0]; self.assertIn("Análise", (b["from"], b["to"]))
    def test_qualidade(self):
        q = data_quality(get_events(self.db)); self.assertGreater(q["missing_resource"], 0); self.assertLess(q["score"], 100)
    def test_regras_idempotentes(self):
        evs = get_events(self.db); rules = [{"field": "error", "op": "==", "value": 1, "action_title": "Revisar erro"}]
        a = run_rules(self.db, evs, rules); b = run_rules(self.db, evs, rules)
        self.assertGreater(len(a["tasks_created"]), 0); self.assertEqual(len(b["tasks_created"]), 0)
    def test_workflow_falha_e_sucesso(self):
        wid = create_workflow(self.db, "w", [{"name": "t", "kind": "task", "title": "x"}], "admin")
        self.assertEqual(run_workflow(self.db, wid)["status"], "completed")
        wid2 = create_workflow(self.db, "w2", [{"name": "f", "kind": "fail"}], "admin")
        self.assertEqual(run_workflow(self.db, wid2)["status"], "failed")
    def test_agente_governado(self):
        p = agent_propose(self.db, get_events(self.db))
        self.assertTrue(p["requires_human_approval"])
        with self.assertRaises(OrquestraError): apply_action(self.db, p["action_id"], self.admin)  # sem aprovação
        with self.assertRaises(OrquestraError): decide_action(self.db, p["action_id"], self.viewer, True)
        decide_action(self.db, p["action_id"], self.admin, True)
        r = apply_action(self.db, p["action_id"], self.admin)
        self.assertEqual(r["status"], "applied_simulated"); self.assertIn("task_id", r["effect"])
    def test_payload_adulterado(self):
        aid = propose_action(self.db, "create_task", "x", {"title": "x"}, "agent")
        self.db.x("UPDATE actions SET payload=? WHERE id=?", (json.dumps({"title": "OUTRO"}), aid))
        with self.assertRaises(OrquestraError): decide_action(self.db, aid, self.admin, True)
    def test_rag_cita_e_nao_inventa(self):
        r = rag_answer(self.db, "aprovação etapa obrigatória processo")
        self.assertTrue(r["citations"])
        r2 = rag_answer(self.db, "receita bolo chocolate forno")
        self.assertEqual(r2["citations"], []); self.assertIn("Não encontrei", r2["answer"])
    def test_simulacao_deterministica(self):
        a = simulate(get_events(self.db), seed=7); b = simulate(get_events(self.db), seed=7)
        self.assertEqual(a, b); self.assertEqual(a["realized_cash"], 0); self.assertIn("não-causal", a["label"])
    def test_auditoria_adulterada(self):
        self.assertTrue(self.db.verify_audit()["ok"])
        self.db.x("UPDATE audit SET detail='adulterado' WHERE id=2")
        self.assertFalse(self.db.verify_audit()["ok"])
    def test_persistencia(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "x.db"); db = DB(path); seed_demo(db); db.c.close()
            db2 = DB(path); self.assertEqual(kpis(get_events(db2))["cases"], 800)
if __name__ == "__main__": unittest.main()
