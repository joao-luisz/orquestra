# Orquestra — Inteligência Operacional

Plataforma local completa que interliga as cinco áreas numa só operação:

| Área | O que faz aqui |
|---|---|
| **Dados** | Ingestão CSV/JSON com validação hostil (NaN/inf/duplicados rejeitados com motivo), SQLite, qualidade de dados com score |
| **Processos** | Process mining: discovery (DFG, variantes, loops), gargalos por tempo mediano, conformidade (ordem obrigatória + SLA), KPIs (ciclo, custo/caso, retrabalho, first-pass yield) |
| **Automação** | Regras declarativas idempotentes que criam tarefas reais, workflows com etapas/checks/falha registrada |
| **IA** | RAG local TF-IDF extrativo com citações (sem fonte = "não sei"), agente que analisa gargalo+KPIs+fontes e **propõe** ação — humano aprova, payload com hash, aplicação simulada com rollback |
| **Desenvolvimento** | Full-stack Python stdlib (zero dependências), API REST, frontend dashboard, auth PBKDF2 + sessões + RBAC, auditoria hash-chain, testes, Docker, CI |

## Rodar
```bash
python3 -m orquestra.cli serve --port 8765   # http://127.0.0.1:8765  demo: admin/admin12345
python3 -m orquestra.cli report              # relatório JSON no terminal
python3 -m unittest discover -s tests -v     # suíte completa
docker compose up --build                    # alternativa
```
Demo: 800 casos **sintéticos rotulados** (seed 7) com gargalo, retrabalho e bypass de aprovação plantados — provam o motor, não são resultado de empresa real. Troque as senhas fora de demo.

## API (principais)
`POST /api/login` · `GET /api/overview` · `POST /api/ingest {name,events|csv}` · `POST /api/rag {query}` ·
`POST /api/agent/propose` · `POST /api/actions/{id}/approve|reject|apply` · `POST /api/rules/run` ·
`POST /api/workflows` + `/api/workflows/{id}/run` · `POST /api/simulate` · `GET /api/audit|tasks|documents`

## Princípios
- Agente nunca age sem aprovação humana vinculada ao payload exato (hash).
- Simulação TO-BE/ROI é cenário não-causal; caixa realizado = 0 até piloto medido antes/depois.
- Documento ingerido é dado, nunca comando. RAG só responde com fonte citada.
- Auditoria encadeada por hash detecta adulteração. Ingestão idempotente: entrada = aceitos + rejeitados + duplicados.

Docs: [arquitetura](docs/arquitetura.md) · [validação](docs/validacao.md) · [referências](docs/referencias.md)
