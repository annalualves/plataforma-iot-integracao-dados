# ADR 0009 — API da plataforma com FastAPI sobre os bancos existentes

- **Status:** aceita
- **Data:** 2026-12-16

## Contexto

A Entrega 3 pede integração com uma API. Os dados estão espalhados por cinco armazenamentos,
cada um escolhido para um padrão de acesso (ADR 0001): Redis (estado atual e alertas
recentes), Cassandra (séries e histórico de alertas), MongoDB (catálogo), Neo4j (topologia e
impacto) e RustFS (Gold). Quem consome não deveria precisar conhecer cada driver. E, como os
bancos sobem em perfis diferentes (ADR 0005), alguns deles podem estar fora do ar.

## Decisão

- **FastAPI** (`app/api/`), servido por `uvicorn` na porta 8000. Sobe com os perfis `ingestao`
  e `catalogo`, na mesma imagem `app` dos outros serviços Python (256 MB).
- **Um repositório por banco** (`api/repositorios.py`), com conexão preguiçosa e timeouts de
  2 s. Qualquer erro de conexão vira `ServicoIndisponivel`, que a API responde com **503**,
  dizendo o banco e o perfil a subir. Com isso, a API funciona parcialmente com um só perfil no
  ar.
- **Validação pelo catálogo local** (`comum/catalogo.py`): sensor, máquina, peça ou linha
  desconhecidos dão **404** sem consultar nenhum banco. Parâmetros fora da faixa dão **422**.
- **Endpoints por padrão de acesso:**

  | Endpoint | Banco |
  |---|---|
  | `GET /saude` | todos (ok / parcial) |
  | `GET /sensores/{id}/ultimo`, `GET /sensores/parados` | Redis |
  | `GET /sensores/{id}/leituras?dia=&limite=` | Cassandra |
  | `GET /alertas/recentes?minutos=` | Redis (escrito pelo streaming) |
  | `GET /alertas?linha=&dia=&limite=` | Cassandra (`alertas_por_linha`) |
  | `GET /maquinas/{id}` | MongoDB |
  | `GET /maquinas/{id}/impacto?niveis=`, `GET /pecas/{id}/impacto` | Neo4j |
  | `GET /gold/{tabela}?dia=&limite=` | RustFS (Gold, inclusive `avaliacao_alertas` e `qualidade_dados`) |

- **Documentação automática** em `/docs` (OpenAPI).
- **Testes sem bancos**: os repositórios são trocados por versões falsas com
  `app.dependency_overrides` (`tests/test_api.py`).
- A página "Alertas" do painel lê tudo pela API (`API_URL`), sem acessar os bancos direto.

## Consequências

- Um contrato HTTP único para o painel, o script de demonstração (`forcar_anomalia --esperar`)
  e o teste ponta a ponta.
- Os endpoints são síncronos (os drivers são síncronos). Para o volume do trabalho, poucas
  requisições por segundo, isso basta. O FastAPI roda as rotas síncronas num pool de threads.
- Sem autenticação: o ambiente é só local, como o Airflow (ADR 0007).
- Paginação simples por `limite`; não há cursor.

## Alternativas consideradas

- **Flask:** sem validação de tipos nem OpenAPI automáticos.
- **GraphQL:** flexível para juntar bancos, mas mais complexo para o tamanho do trabalho.
- **Painel acessando os bancos direto:** acopla a interface aos drivers e não cumpre a
  integração por API.
