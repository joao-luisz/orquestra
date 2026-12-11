# Arquitetura
Fluxo único: ingestão validada → SQLite → qualidade → discovery/conformidade/KPIs → regras/workflows → agente (RAG+evidência) propõe → humano aprova (hash do payload) → aplicação simulada → auditoria hash-chain → simulação TO-BE/ROI.
Módulos: orquestra/core.py (domínio), server.py (API REST+frontend), cli.py, web/ (dashboard vanilla).
Decisões: zero dependências (roda em qualquer Python 3.10+), SQLite local, RAG TF-IDF extrativo (sem chave/LLM, sem alucinação), ação externa nunca automática.
