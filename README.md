# Frota 360

Plataforma de dados de uma locadora fictícia de empilhadeiras: quais máquinas vão parar, quanto isso custa e qual contrato dá prejuízo?

Os dados são sintéticos, exceto o câmbio, que vem do Banco Central.

## Etapas

- [x] 1. ERP em PostgreSQL e simulador
- [x] 2. CDC com Debezium até o Databricks
- [x] 3. Telemetria em streaming
- [x] 4. Fontes batch, modelo estrela e testes
- [ ] 5. CI/CD, governança e monitoramento
- [ ] 6. Dashboard no Power BI

## Como rodar

1. Copie `.env.example` para `.env` e troque a senha.
2. `docker compose up -d`
3. `pip install -r requirements.txt` (em um ambiente virtual)
4. `python simulador/erp.py carga` (cria os cadastros e 12 meses de histórico)
5. `python cdc/registrar.py` (liga o Debezium)
6. `python simulador/erp.py operar` e `python simulador/telemetria.py --minutos 15`
7. `databricks bundle deploy -t dev`
8. `python cdc/exportar.py` e `python batch/enviar.py` (levam os dados ao Databricks)
9. `databricks bundle run atualizar -t dev`

Para recomeçar do zero (apaga o banco local): `docker compose down -v`

## Modelo estrela

| Fato | Uma linha por | Responde |
|---|---|---|
| `f_ordem_servico` | OS | Quanto custou, se cumpriu o SLA e quanto custaria no dólar do dia |
| `f_parada` | OS corretiva | Quais máquinas param e se o sensor avisou antes |
| `f_faturamento_contrato` | contrato e mês | Qual contrato dá prejuízo |
| `f_telemetria_hora` | máquina e hora | Como a máquina vinha se comportando |

Dimensões: `dim_data`, `dim_cliente` (com histórico), `dim_equipamento` e `dim_contrato`.

- O contrato 0 reúne as OS de máquinas sem contrato, para o custo delas não sumir.
- A margem é faturamento menos manutenção. Não inclui depreciação.
- O câmbio é real (PTAX, Banco Central). Todo o resto é fictício.

## Testes

`pip install -r requirements-dev.txt` e `pytest`. Os testes de pipeline precisam de Java 17; `pytest tests/test_historico.py` roda sem ele.
