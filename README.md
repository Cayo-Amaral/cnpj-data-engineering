# CNPJ Data Engineering

Pipeline de Engenharia de Dados desenvolvido com **Apache Airflow, PySpark e Docker**, utilizando dados públicos do Cadastro Nacional da Pessoa Jurídica (CNPJ).

O projeto implementa um fluxo automatizado de ingestão, processamento, validação, transformação e disponibilização de dados, seguindo a arquitetura Medallion (Bronze, Silver e Gold).

A solução processa grandes volumes de dados cadastrais, constrói indicadores analíticos e disponibiliza os resultados em um banco MySQL, integrados a um dashboard desenvolvido no Tableau.

**Status:** Pipeline implementado e executável localmente, com dashboard analítico disponível.

## Arquitetura

O projeto utiliza a arquitetura Medallion para organizar os dados em três camadas:

- **Bronze:** armazenamento dos arquivos originais, preservando os dados brutos.
- **Silver:** leitura, limpeza, padronização, validação e tratamento dos dados utilizando PySpark.
- **Gold:** construção de agregações e indicadores analíticos destinados ao consumo.

### Fluxo de dados

```text
                  Apache Airflow
                        |
                        v
                 Bronze Ingestion
                        |
                        v
                     BRONZE
                        |
                        v
                     SILVER
                        |
                 PySpark + Quality
                        |
                        v
                      GOLD
                        |
                        v
                  MySQL Database
                        |
                        v
                 Tableau Dashboard
```

O Apache Airflow coordena as etapas do pipeline por meio de DAGs independentes e uma DAG principal de orquestração.

### Camadas de processamento

**Bronze**

- Download dos arquivos públicos do CNPJ.
- Extração dos arquivos compactados.
- Preservação dos dados originais.

**Silver**

- Leitura dos arquivos CSV com schemas explicitamente definidos.
- Preservação dos códigos cadastrais como strings.
- Padronização de campos e conversão de tipos.
- Remoção e separação de registros inválidos.
- Aplicação de regras de qualidade e deduplicação.
- Armazenamento dos dados tratados em Parquet.

**Gold**

- Construção de indicadores sobre empresas, estabelecimentos e sócios.
- Agregações por porte empresarial, natureza jurídica, situação cadastral, CNAE e localização.
- Integração de informações entre diferentes entidades.
- Disponibilização de 11 tabelas analíticas no MySQL.

## Tecnologias

| Tecnologia | Aplicação |
|---|---|
| Python | Desenvolvimento da lógica de ingestão e processamento |
| Apache Airflow | Orquestração dos pipelines |
| Apache Spark / PySpark | Processamento distribuído |
| Docker | Containerização e reprodução do ambiente |
| PostgreSQL | Banco de metadados do Airflow |
| MySQL | Armazenamento das tabelas analíticas |
| Parquet | Armazenamento dos dados processados |
| Tableau | Visualização e análise dos indicadores |
| Jupyter Lab | Exploração e validação dos dados |
| Git | Controle de versão |

## Fonte de dados

Os dados utilizados são provenientes da base pública do CNPJ, disponibilizada por meio da Casa dos Dados.

O projeto utiliza arquivos compactados contendo informações de:

- Empresas.
- Estabelecimentos.
- Sócios.

Os arquivos são baixados, extraídos e processados automaticamente pelo pipeline.

Os dados originais e intermediários não são versionados no GitHub devido ao seu volume.

## Banco de dados analítico

Os resultados da camada Gold são carregados no MySQL, disponibilizando 11 tabelas para consultas e visualizações.

Entre os indicadores produzidos estão:

- Empresas por porte.
- Empresas por natureza jurídica.
- Capital social por porte.
- Empresas por porte e natureza jurídica.
- Estabelecimentos por UF.
- Estabelecimentos por situação cadastral.
- Estabelecimentos por CNAE.
- Sócios por qualificação.
- Sócios por faixa etária.
- Estabelecimentos por porte empresarial.
- Sócios por porte empresarial.

## Dashboard

O projeto conta com um dashboard desenvolvido no Tableau, conectado ao banco MySQL.

O painel apresenta indicadores gerais e visualizações sobre o perfil empresarial brasileiro, incluindo distribuição por porte, natureza jurídica, atividade econômica e localização geográfica.

Os arquivos do dashboard estão disponíveis em `dashboards/tableau/`.

## Estrutura do projeto

```text
cnpj-data-engineering/
├── config/
├── dags/
├── dashboards/
│   └── tableau/
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── docker/
├── logs/
├── notebooks/
├── plugins/
├── sql/
├── src/
│   ├── config/
│   ├── database/
│   ├── ingestion/
│   ├── processing/
│   ├── quality/
│   ├── schemas/
│   └── transformations/
├── tests/
├── .env.example
├── .gitignore
├── docker-compose.yaml
└── README.md
```

Os diretórios `data/` e `logs/` são utilizados localmente, mas seus conteúdos são ignorados pelo Git para evitar o versionamento de grandes volumes de dados e arquivos temporários.

## Ambiente de desenvolvimento

O ambiente é executado localmente utilizando Docker Compose.

### Pré-requisitos

- Docker Desktop.
- Git.
- Tableau Desktop (para visualizar e explorar o dashboard).

### Configuração

Clone o repositório:

```bash
git clone <URL_DO_REPOSITORIO>
cd cnpj-data-engineering
```

Crie o arquivo de variáveis de ambiente:

**PowerShell:**

```powershell
Copy-Item .env.example .env
```

Edite o arquivo `.env`, configurando as credenciais e secrets do ambiente.

Construa as imagens:

```bash
docker compose build
```

Inicialize o ambiente e configure a autenticação do Airflow:

```bash
docker compose --profile init run --rm airflow-init
```

Durante a inicialização, será solicitada a criação da senha do usuário `avaliador`.

Após a conclusão:

```bash
docker compose up -d
```

Verifique os serviços:

```bash
docker compose ps
```

### Acesso aos serviços

| Serviço | Endereço |
|---|---|
| Airflow | http://localhost:8080 |
| Jupyter Lab | http://localhost:8888 |
| MySQL | localhost:3307 |

**Airflow — credenciais de avaliação:**

- Usuário: `avaliador`
- Senha: definida durante a inicialização.

O usuário de avaliação possui perfil somente leitura (*Viewer*), permitindo consultar a interface e acompanhar os pipelines sem modificar a configuração do ambiente.

### Banco de dados

O MySQL disponibiliza os resultados analíticos para consultas externas.

- Host: `127.0.0.1`
- Porta: `3307`
- Banco: configurado pela variável `MYSQL_DATABASE`.

As credenciais devem ser consultadas no arquivo `.env` local.

## Orquestração

O Apache Airflow é responsável por coordenar a execução das etapas do pipeline.

A DAG principal `companies_pipeline` integra as etapas de:

1. Ingestão dos arquivos.
2. Processamento Silver de empresas, estabelecimentos e sócios.
3. Construção das agregações Gold.
4. Integração dos indicadores.
5. Carga dos resultados no MySQL.

As etapas são organizadas em DAGs independentes, permitindo modularidade e acompanhamento individual das execuções.

## Decisões técnicas

- **Docker:** proporciona um ambiente reproduzível e reduz dependências de instalações locais.
- **PySpark:** permite processar grandes volumes de dados utilizando processamento distribuído.
- **Parquet:** oferece armazenamento colunar, favorecendo compressão e eficiência de consultas analíticas.
- **Arquitetura Medallion:** separa os dados brutos, tratados e agregados.
- **Airflow:** permite orquestrar e monitorar fluxos de processamento independentes.
- **MySQL:** disponibiliza os resultados analíticos para ferramentas externas.
- **Tableau:** permite explorar visualmente os indicadores construídos na camada Gold.
- **Variáveis de ambiente:** evitam manter credenciais e configurações sensíveis diretamente no código.
- **Separação de responsabilidades:** organiza ingestão, processamento, schemas, qualidade e transformações em módulos independentes.

**Projeto desenvolvido para aplicar conceitos de Engenharia de Dados em um cenário de processamento de dados públicos em larga escala.**