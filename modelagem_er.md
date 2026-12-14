# Desafio Sicredi — Modelagem Fato × Dimensão (Camada Gold)

## Visão geral

Modelagem dimensional em estrela (star schema) sobre as transações de cartões, com duas dimensões (associado e agência), uma tabela fato (transações), uma tabela satélite de rejeitados e a tabela flat de indicadores do Desafio 2.

### Diagrama ER (Mermaid)

```mermaid
erDiagram
    DIM_ASSOCIADO ||--o{ F_TRANSACOES : "sk_associado"
    DIM_AGENCIA ||--o{ F_TRANSACOES : "sk_agencia"
    DIM_ASSOCIADO ||--o| ASSOCIADO_STATUS_FLAT : "sk_associado"
    F_TRANSACOES ||--o{ F_TRANSACOES_REJEITADAS : "subset flag=1"

    DIM_ASSOCIADO {
        int sk_associado PK "surrogate, ROW_NUMBER"
        string num_cpf_cnpj UK "natural"
        string des_nome_associado
        date dat_associacao
        int cod_faixa_renda
        string des_faixa_renda
    }
    DIM_AGENCIA {
        int sk_agencia PK "surrogate, ROW_NUMBER"
        string cod_cooperativa UK "4 dígitos (0331)"
        long cod_agencia UK "parte da chave natural"
        string des_nome_cooperativa
        string des_nome_agencia
        string cod_cooperativa_agencia UK "0331-11"
    }
    F_TRANSACOES {
        int sk_transacao PK "surrogate por hash_linha"
        int sk_associado FK
        int sk_agencia FK
        string num_cpf_cnpj
        string cod_cooperativa
        long cod_agencia
        string cod_cooperativa_agencia
        long cod_conta
        long num_plastico
        timestamp dat_transacao
        date dat_referencia
        decimal vlr_transacao
        string nom_modalidade "CRÉDITO / DÉBITO"
        string nom_cidade_estabelecimento
        string ano_mes
        string hash_linha UK "rastreabilidade à silver"
        int flag_inconsistencia
        string desc_inconsistencia
        date dt_carga
    }
    F_TRANSACOES_REJEITADAS {
        int sk_transacao PK "mesma PK da fato"
        int flag_inconsistencia "= 1"
        string desc_inconsistencia
    }
    ASSOCIADO_STATUS_FLAT {
        int sk_associado PK_FK
        string num_cpf_cnpj
        string des_nome_associado
        date dat_associacao
        string des_faixa_renda
        int associado_frequente "transacionou nos 3 meses"
        int associado_ativo_credito
        int associado_ativo_debito
        date dt_referencia "data de referência da janela"
    }
```

### Versão em texto (ASCII)

```text
                       ┌───────────────────┐
                       │   DIM_ASSOCIADO   │
                       │ sk_associado (PK) │
                       │ num_cpf_cnpj (NK) │
                       └─────────┬─────────┘
                                 │ 1
                                 │ N
┌─────────────────┐   1   ┌──────┴──────────────┐   N   ┌─────────────────────┐
│   DIM_AGENCIA   │───────│    F_TRANSACOES     │───────│ (tabela flat e demais │
│ sk_agencia (PK) │       │ sk_transacao (PK)   │       │  agregações derivadas) │
│ coop+agencia NK │       │ sk_associado (FK)   │       └─────────────────────┘
└─────────────────┘       │ sk_agencia (FK)     │
                          └─────────┬───────────┘
                                    │ subset flag_inconsistencia = 1
                                    ▼
                          ┌───────────────────────┐
                          │ F_TRANSACOES_REJEITADAS│
                          └───────────────────────┘
```

## Granularidade e chaves

| Tabela | Tipo | Granularidade | PK | FKs |
| --- | --- | --- | --- | --- |
| dim_associado | Dimensão | 1 linha por associado | sk_associado | — |
| dim_agencia | Dimensão | 1 linha por cooperativa+agência | sk_agencia | — |
| f_transacoes | Fato | 1 linha por transação | sk_transacao | sk_associado, sk_agencia |
| f_transacoes_rejeitadas | Satélite | 1 linha por transação rejeitada | sk_transacao | herda FKs da fato |
| associado_status_flat | Flat | 1 linha por associado | sk_associado | sk_associado → dim_associado |

## Cardinalidades

* `dim_associado 1 : N f_transacoes` — um associado realiza várias transações (a granularidade mínima da fato é a transação individual).
* `dim_agencia 1 : N f_transacoes` — uma agência processa transações de vários associados.
* `dim_associado 1 : 0..1 associado_status_flat` — um associado tem no máximo uma linha de indicadores por execução.
* `f_transacoes_rejeitadas ⊂ f_transacoes` — subconjunto com `flag_inconsistencia = 1` (não é relacionamento, é partição lógica).

## Decisões de modelagem

* **Chaves surrogate determinísticas**: os SKs são gerados com `ROW_NUMBER() OVER (ORDER BY chave_natural)`, garantindo os mesmos valores entre reprocessamentos.
* **Agência = cooperativa + agência**: uma agência só é identificada pelo par `cod_cooperativa` + `cod_agencia` (ex.: 0331-11). As duas colunas são mantidas na fato (desnormalização controlada) e consolidadas em `cod_cooperativa_agencia`.
* **Associado multi-cooperativa**: o associado é identificado por `num_cpf_cnpj` e pode possuir cartões em cooperativas diferentes; por isso a fato carrega as colunas da cooperativa/agência da transação, não só as do vínculo.
* **Tabela flat via SQL (Desafio 2)**: os indicadores usam janela dos últimos 3 meses relativa ao `MAX(dat_transacao)` dos dados; `LEFT JOIN` com a dimensão inclui associados sem transação no período com indicadores zerados.
* **Rastreabilidade**: `hash_linha` na fato permite voltar à linha da silver e à origem no bronze.

## Consultas de referência

* Associações por agência: soma de `vlr_transacao` e contagem por `sk_agencia` na fato.
* Indicadores de associação (Desafio 2): `SELECT * FROM workspace.gold.associado_status_flat`.
* Qualidade: `SELECT desc_inconsistencia, COUNT(*) FROM workspace.gold.f_transacoes_rejeitadas GROUP BY 1`.
