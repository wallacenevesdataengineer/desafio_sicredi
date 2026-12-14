# Desafio Sicredi — Diagrama ER (Camada Gold / Star Schema)

## Visão geral

Modelo dimensional (star schema) da camada Gold, construído a partir das tabelas da Silver
(`db_cartoes_transacoes`, `db_pessoa_associado`, `db_entidade_agencia`). A tabela
`associado_status_flat` (Desafio 2) é derivada da fato + dimensão associado e serve à
análise de indicadores.

```mermaid
erDiagram
    DIM_ASSOCIADO ||--o{ F_TRANSACOES : "sk_associado"
    DIM_AGENCIA ||--o{ F_TRANSACOES : "sk_agencia"
    F_TRANSACOES ||--o| F_TRANSACOES_REJEITADAS : "flag_inconsistencia = 1"
    DIM_ASSOCIADO ||--o| ASSOCIADO_STATUS_FLAT : "sk_associado"

    DIM_ASSOCIADO {
        int sk_associado PK
        string num_cpf_cnpj UK
        string des_nome_associado
        date dat_associacao
        bigint cod_faixa_renda
        string des_faixa_renda
    }
    DIM_AGENCIA {
        int sk_agencia PK
        string cod_cooperativa UK
        bigint cod_agencia UK
        string cod_cooperativa_agencia UK
        string des_nome_cooperativa
        string des_nome_agencia
    }
    F_TRANSACOES {
        int sk_transacao PK
        int sk_associado FK
        int sk_agencia FK
        string num_cpf_cnpj
        string cod_cooperativa
        bigint cod_agencia
        string cod_cooperativa_agencia
        bigint cod_conta
        bigint num_plastico
        timestamp dat_transacao
        date dat_referencia
        decimal vlr_transacao
        string nom_modalidade
        string nom_cidade_estabelecimento
        string ano_mes
        string hash_linha
        int flag_inconsistencia
        string desc_inconsistencia
        date dt_carga
    }
    F_TRANSACOES_REJEITADAS {
        int sk_transacao PK
        int sk_associado FK
        int sk_agencia FK
        int flag_inconsistencia
        string desc_inconsistencia
    }
    ASSOCIADO_STATUS_FLAT {
        int sk_associado PK_FK
        string num_cpf_cnpj
        string des_nome_associado
        date dat_associacao
        string des_faixa_renda
        int associado_frequente
        int associado_ativo_credito
        int associado_ativo_debito
        date dt_referencia
    }
```

## Granularidade, chaves e cardinalidade

| Tabela | Tipo | Granularidade (1 linha = ...) | PK | FKs |
| --- | --- | --- | --- | --- |
| `gold.dim_associado` | Dimensão | um associado (por `num_cpf_cnpj`) | `sk_associado` | — |
| `gold.dim_agencia` | Dimensão | uma agência de uma cooperativa (`cod_cooperativa` + `cod_agencia`) | `sk_agencia` | — |
| `gold.f_transacoes` | Fato | uma transação de cartão | `sk_transacao` (único; `hash_linha` rastreia a silver) | `sk_associado` → dim_associado, `sk_agencia` → dim_agencia |
| `gold.f_transacoes_rejeitadas` | Fato (rejeitados) | uma transação rejeitada (flag = 1) | `sk_transacao` | `sk_associado`, `sk_agencia` |
| `gold.associado_status_flat` | Flat analítica | um associado | `sk_associado` | `sk_associado` → dim_associado |

### Cardinalidades

* `dim_associado` 1 : N `f_transacoes` — um associado pode ter cartões e transações em cooperativas/agências diferentes.
* `dim_agencia` 1 : N `f_transacoes` — uma agência processa transações de muitos associados.
* `f_transacoes` 1 : 0..1 `f_transacoes_rejeitadas` — subset da fato com `flag_inconsistencia = 1` (a silver já garante RI via quarentena, então hoje está vazia).
* `dim_associado` 1 : 0..1 `associado_status_flat` — um associado tem no máximo um registro de indicadores.

## Decisões de modelagem

* **SKs surrogate determinísticos** via `ROW_NUMBER() OVER (ORDER BY chave de negócio)` — estáveis entre reprocessamentos (diferente do `monotonically_increasing_id()`, que muda a cada execução).
* **Chaves de negócio preservadas na fato** (`num_cpf_cnpj`, `cod_cooperativa_agencia`, `cod_conta`, `num_plastico`, `hash_linha`) para rastreabilidade bronze → silver → gold.
* **Particionamento** da fato por `ano_mes` (herdado da silver).
* **`cod_cooperativa_agencia`** (ex.: `0331-11`) identifica a agência única, já que cooperativa+agência juntos formam o identificador.
* **Flags de inconsistência na gold** (`flag_inconsistencia`/`desc_inconsistencia`) como defesa em camadas — associado/agência não encontrados ou valor inválido.

## Indicadores da tabela flat (Desafio 2)

* `associado_frequente` = 1 se transacionou em **cada um** dos últimos 3 meses (3 meses distintos no período).
* `associado_ativo_credito` = 1 se possui transação **CRÉDITO** nos últimos 3 meses.
* `associado_ativo_debito` = 1 se possui transação **DÉBITO** nos últimos 3 meses.
* Premissa: "últimos 3 meses" relativos ao `MAX(dat_transacao)` dos dados (31/12/2025), pois os dados são de 2025.

## Linhagem (medallion)

```mermaid
flowchart LR
    CSV[CSVs /Volumes/workspace/default/transacoes] --> BRONZE[bronze.db_* com metadados + hash_linha]
    BRONZE --> SILVER[silver.db_* normalizado + quarentenas]
    SILVER --> GOLD[gold: dims + f_transacoes + flat]
```

* **Bronze** (`workspace.bronze.db_*`): ingestão bruta com metadados, dedup por `hash_linha`.
* **Silver** (`workspace.silver.db_*`): tipagem, normalização de modalidade/nomes, `cod_cooperativa` 4 dígitos, RI com quarentenas.
* **Gold** (`workspace.gold.*`): star schema acima + tabela flat de indicadores.
