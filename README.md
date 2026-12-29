# Frota 360

Plataforma de dados de uma locadora fictícia de empilhadeiras: quais máquinas vão parar, quanto isso custa e qual contrato dá prejuízo?

Todos os dados são sintéticos.

## Etapas

- [ ] 1. ERP em PostgreSQL e simulador
- [ ] 2. CDC com Debezium até o Databricks
- [ ] 3. Telemetria em streaming
- [ ] 4. Fontes batch, modelo estrela e testes
- [ ] 5. CI/CD, governança e monitoramento
- [ ] 6. Dashboard no Power BI

## Como rodar

1. Copie `.env.example` para `.env` e troque a senha.
2. `docker compose up -d`
3. `pip install -r requirements.txt` (em um ambiente virtual)
4. `python simulador/erp.py carga` (cria os cadastros e 12 meses de histórico)
5. `python simulador/erp.py operar`

Para recomeçar do zero (apaga o banco local): `docker compose down -v`

## Testes

`pip install -r requirements-dev.txt` e `pytest`. Os testes de pipeline precisam de Java 17; `pytest tests/test_historico.py` roda sem ele.
