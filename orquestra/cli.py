import argparse, json
from .core import DB, seed_demo, overview, simulate, get_events, agent_propose
from .server import serve
def main():
    ap = argparse.ArgumentParser(prog="orquestra")
    ap.add_argument("cmd", choices=["serve", "seed", "report", "simulate", "agent"])
    ap.add_argument("--db", default="orquestra.db"); ap.add_argument("--port", type=int, default=8765)
    a = ap.parse_args()
    if a.cmd == "serve": return serve(a.db, a.port)
    db = DB(a.db)
    if a.cmd == "seed": print(json.dumps(seed_demo(db), ensure_ascii=False, indent=2))
    elif a.cmd == "report": seed_demo(db); print(json.dumps(overview(db), ensure_ascii=False, indent=2))
    elif a.cmd == "simulate": seed_demo(db); print(json.dumps(simulate(get_events(db)), ensure_ascii=False, indent=2))
    elif a.cmd == "agent": seed_demo(db); print(json.dumps(agent_propose(db, get_events(db)), ensure_ascii=False, indent=2))
if __name__ == "__main__": main()
