# Pipeline de Engenharia de Dados — Apache Airflow e PostgreSQL

## 1. Visão geral

Projeto de Engenharia de Dados desenvolvido em um ambiente de laboratório, utilizando Apache Airflow, PostgreSQL, Python e Apache Parquet.

O projeto implementa um pipeline ETL responsável pela extração, validação, transformação e exportação incremental de dados de vendas de uma rede de concessionárias de veículos.

A solução contempla conceitos e práticas de Engenharia de Dados, incluindo qualidade dos dados, controle de processamento incremental, deduplicação, particionamento e armazenamento em formato colunar.

## 2. Objetivos

- Orquestrar processos de dados utilizando Apache Airflow.
- Garantir critérios mínimos de qualidade dos dados.
- Extrair informações de um banco de dados relacional.
- Consolidar informações provenientes de múltiplas tabelas.
- Implementar processamento incremental utilizando Watermark.
- Transformar e organizar dados utilizando Pandas.
- Exportar informações no formato Apache Parquet.
- Particionar dados por estado, ano e mês.
- Reduzir o reprocessamento desnecessário de informações.

## 3. Arquitetura da solução

![Arquitetura do Pipeline de Engenharia de Dados](images/01-arquitetura.png)

```mermaid
flowchart TD
    A[(PostgreSQL 16)] --> B[Apache Airflow 3.1.0]
    B --> C[Validação de existência de dados]
    B --> D[Validação de colunas]
    B --> E[Validação de relacionamentos]
    C --> F[Extração incremental]
    D --> F
    E --> F
    G[(Watermark JSON)] --> F
    F --> H[Transformação com Pandas]
    H --> I[Deduplicação]
    I --> J[Particionamento por UF, ano e mês]
    J --> K[(Arquivos Parquet)]
    K --> L[Atualização do Watermark]
    L --> G
```

## 4. Tecnologias utilizadas

| Tecnologia | Finalidade |
|---|---|
| Apache Airflow 3.1.0 | Orquestração do pipeline |
| PostgreSQL 16 | Banco de dados de origem |
| Python | Desenvolvimento do pipeline |
| Pandas | Manipulação e transformação dos dados |
| Apache Parquet | Armazenamento colunar |
| PyArrow | Geração dos arquivos Parquet |
| Pendulum | Gerenciamento de datas e fusos horários |
| Docker | Containerização do ambiente |
| SQL | Extração e validação dos dados |
| JSON | Persistência do controle incremental |
| Git | Controle de versão |
| GitHub | Hospedagem do código e documentação |

## 5. Modelo de dados

O pipeline realiza a consolidação das informações provenientes das seguintes tabelas:

| Tabela | Finalidade |
|---|---|
| vendas | Informações das transações comerciais |
| veiculos | Informações dos veículos |
| vendedores | Cadastro dos vendedores |
| concessionarias | Cadastro das concessionárias |
| cidades | Informações geográficas municipais |
| estados | Informações das unidades federativas |

As informações são relacionadas por meio de operações JOIN e consolidadas utilizando uma Common Table Expression (CTE).

## 6. Orquestração com Apache Airflow

A DAG possui quatro tarefas principais:

```mermaid
flowchart TD
    A[chk_vendas_tem_dados] --> D[exportar_incremental_por_estado]
    B[chk_colunas_vendas] --> D
    C[chk_integridade_por_join] --> D
```

As três tarefas de validação podem ser executadas em paralelo.

A tarefa de exportação somente será executada após a conclusão bem-sucedida das três validações.

### Configuração da DAG

| Propriedade | Valor |
|---|---|
| DAG ID | pipeline |
| Agendamento | Manual |
| Schedule | None |
| Catchup | False |
| Fuso horário | America/Sao_Paulo |
| Quantidade de tarefas | 4 |

## 7. Qualidade dos dados — Data Quality

O pipeline utiliza operadores nativos do Apache Airflow para realizar verificações antes do processamento.

### 7.1. Validação de existência de dados

Operador: SQLTableCheckOperator

Verifica se a tabela de vendas possui pelo menos um registro.

### 7.2. Validação de colunas

Operador: SQLColumnCheckOperator

| Coluna | Regra |
|---|---|
| id_vendas | Não permite valores nulos |
| valor_pago | Não permite valores nulos |
| valor_pago | Valor mínimo maior ou igual a zero |
| data_venda | Não permite valores nulos |

### 7.3. Validação de relacionamentos

Operador: SQLTableCheckOperator

Verifica a existência de pelo menos uma venda que possua relacionamento completo com as tabelas de veículos, vendedores, concessionárias, cidades e estados.

Essa validação constitui uma verificação inicial de consistência, não garantindo a integridade referencial de todos os registros.

## 8. Processo ETL

### Extract — Extração

- Conexão com o PostgreSQL utilizando PostgresHook.
- Identificação das unidades federativas cadastradas.
- Consulta SQL parametrizada.
- Extração incremental por estado.
- Consolidação das informações de vendas.

### Transform — Transformação

- Conversão dos campos de data.
- Remoção de registros com datas inválidas.
- Ordenação cronológica.
- Remoção de registros duplicados por identificador da venda dentro do lote.
- Cálculo do valor do desconto.
- Cálculo do percentual de desconto.
- Agrupamento por ano e mês.

### Load — Carga

- Criação dinâmica dos diretórios.
- Particionamento por estado, ano e mês.
- Conversão dos DataFrames para Apache Parquet.
- Persistência dos arquivos no sistema de armazenamento.
- Atualização do controle incremental.

## 9. Processamento incremental

O processamento incremental permite extrair registros cuja data de venda seja posterior à última data processada para cada estado.

Na primeira execução, caso não exista Watermark para determinada unidade federativa, todos os registros disponíveis daquele estado são considerados para extração.

Nas execuções seguintes, o pipeline utiliza a condição:

```sql
WHERE est.sigla = %s
AND (%s IS NULL OR v.data_venda > %s)
```

Essa estratégia reduz a necessidade de reprocessar todo o conjunto de dados a cada execução.

## 10. Controle de Watermark

O Watermark é persistido em um arquivo JSON denominado:

```
_watermark_por_estado.json
```

Cada unidade federativa possui seu próprio controle de processamento.

Exemplo ilustrativo:

```json
{
    "RJ": "2026-12-05T15:30:00",
    "SP": "2026-12-05T16:45:00",
    "MG": "2026-12-05T14:20:00"
}
```

Ao finalizar o processamento de cada estado, a maior data de venda processada é registrada em memória.

O arquivo JSON é atualizado ao término da tarefa de exportação.

## 11. Particionamento dos dados

Os arquivos são organizados hierarquicamente por unidade federativa, ano e mês.

Exemplo ilustrativo:

```
data/
├── _watermark_por_estado.json
└── vendas/
    ├── rj/
    │   └── 2026/
    │       └── 12/
    │           └── lote_20261205215705.parquet
    ├── sp/
    │   └── 2026/
    │       └── 12/
    │           └── lote_20261205215705.parquet
    └── mg/
        └── 2026/
            └── 12/
                └── lote_20261205215705.parquet
```

O particionamento facilita a organização dos dados e permite que ferramentas analíticas consultem seletivamente os diretórios de interesse.

## 12. Apache Parquet

O Apache Parquet é um formato de armazenamento colunar amplamente utilizado em ambientes de Engenharia de Dados.

Entre suas principais características estão:

- Suporte à compressão de dados.
- Eficiência no armazenamento.
- Leitura seletiva de colunas.
- Integração com ferramentas analíticas.
- Adequação a arquiteturas de Data Lake.

Neste projeto, os arquivos são gerados utilizando Pandas e PyArrow.

## 13. Estrutura planejada do repositório

```
airflow-postgresql-data-pipeline/
├── dags/
│   └── Pipeline.py
├── sql/
├── docs/
├── images/
├── .gitignore
├── requirements.txt
└── README.md
```

## 14. Configuração e execução

### Pré-requisitos

- Ambiente Apache Airflow 3.1.0.
- PostgreSQL com o modelo de dados de concessionárias.
- Dependências Python compatíveis com o ambiente Airflow.
- Diretório de armazenamento com permissão de escrita.

### Clonagem do repositório

```bash
git clone https://github.com/CarlosFerreiraJr/airflow-postgresql-data-pipeline.git

cd airflow-postgresql-data-pipeline
```

### Dependências

As dependências utilizadas estão relacionadas no arquivo requirements.txt.

A instalação deve respeitar as restrições de versões do Apache Airflow e do ambiente Python utilizado.

### Configuração da conexão

Criar uma conexão PostgreSQL no Apache Airflow com o identificador:

```
pg_concessionaria
```

Configurar os parâmetros de conexão conforme o ambiente:

- Host
- Database
- Login
- Password
- Port

As credenciais não devem ser armazenadas no código-fonte.

### Execução

1. Disponibilizar o arquivo Pipeline.py no diretório de DAGs do Airflow.
2. Configurar a conexão PostgreSQL.
3. Garantir a disponibilidade das tabelas de origem.
4. Configurar o armazenamento em /opt/airflow/data.
5. Ativar a DAG pipeline.
6. Disparar a execução manualmente.
7. Acompanhar as tarefas pela interface do Airflow.
8. Verificar os arquivos Parquet e o Watermark gerado.

## 15. Resultados obtidos

### 15.1. Execução da DAG no Apache Airflow

![Execução da DAG](images/02-airflow-dag.png)

### 15.2. Desenvolvimento do pipeline em Python

![Código-fonte Python](images/03-codigo-python.png)

### 15.3. Particionamento dos dados por estado

![Particionamento dos dados](images/04-particionamento.png)

### 15.4. Geração dos arquivos Apache Parquet

![Arquivo Parquet gerado](images/05-arquivo-parquet.png)

Durante os testes realizados no ambiente de laboratório, foram validados:

- Execução bem-sucedida da DAG.
- Execução das verificações de qualidade dos dados.
- Extração e transformação das informações.
- Geração dos arquivos Parquet.
- Organização dos dados por estado, ano e mês.
- Funcionamento do processamento incremental.

## 16. Melhorias futuras

- Implementação de Watermark composto por data e identificador da venda.
- Tratamento de registros inseridos com atraso.
- Aprimoramento da validação de integridade referencial.
- Implementação de mecanismos de idempotência.
- Controle de concorrência entre execuções.
- Persistência transacional do controle incremental.
- Implementação de logs estruturados.
- Testes automatizados de qualidade dos dados.
- Integração com armazenamento em nuvem.
- Implementação de CI/CD.
- Monitoramento e observabilidade do pipeline.

## 17. Autor

**Carlos Alberto Ferreira Júnior**

Analista de Sistemas | Desenvolvimento de Software | Engenharia de Dados | Ciência de Dados

GitHub: https://github.com/CarlosFerreiraJr

## 18. Contexto acadêmico

Projeto desenvolvido para fins educacionais e aprimoramento profissional durante os estudos de Apache Airflow e Engenharia de Dados, incluindo exercícios práticos, adaptações e testes realizados em ambiente de laboratório.

## 19. Documentação técnica

A documentação completa do projeto apresenta a arquitetura da solução,
a análise detalhada do código-fonte e os conceitos de Engenharia de Dados
aplicados ao pipeline.

[Consultar documentação técnica em PDF](docs/documentacao_pipeline.pdf)