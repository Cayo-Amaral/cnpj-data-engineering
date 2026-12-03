# CNPJ Data Engineering

Pipeline de engenharia de dados desenvolvido com **Apache Airflow, PySpark e Docker**, utilizando dados públicos do Cadastro Nacional da Pessoa Jurídica (CNPJ).

O objetivo do projeto é construir um fluxo automatizado de ingestão, processamento e organização de dados, aplicando conceitos da arquitetura Medallion (Bronze, Silver e Gold), processamento distribuído e orquestração de pipelines.

> **Status:** Em desenvolvimento.

## Arquitetura

O projeto utiliza a arquitetura Medallion para organizar os dados em diferentes camadas:

- **Bronze:** armazenamento dos dados brutos, preservando os arquivos originais.
- **Silver:** limpeza, padronização e tratamento dos dados utilizando PySpark.
- **Gold:** camada analítica destinada à construção de indicadores, agregações e estruturas para consumo.

### Fluxo de dados

O Apache Airflow será responsável por orquestrar as etapas do pipeline, coordenando a execução das tarefas de ingestão e processamento.

```text
             Apache Airflow
                   |
                   v
           Fonte de dados CNPJ
                   |
                   v
               Ingestion
                   |
                   v
                Bronze
                   |
                   v
               PySpark
                   |
                   v
                Silver
                   |
                   v
             Transformações
                   |
                   v
                 Gold
                   |
                   v
                Consumo
```

## Tecnologias

| Tecnologia | Aplicação |
|---|---|
| Python | Desenvolvimento da lógica de ingestão e processamento |
| Apache Airflow | Orquestração dos pipelines |
| Apache Spark / PySpark | Processamento distribuído dos dados |
| Docker | Containerização e reprodução do ambiente |
| PostgreSQL | Banco de metadados do Airflow |
| MySQL | Banco de dados para consumo analítico |
| Parquet | Armazenamento dos dados processados |
| Git | Controle de versão |

## Fonte de dados

Os dados utilizados são provenientes da base pública do CNPJ, disponibilizada por meio do repositório de dados abertos da Casa dos Dados.

O projeto utiliza arquivos CSV compactados em ZIP, que são baixados, extraídos e processados.

Os arquivos originais não são versionados no GitHub devido ao seu tamanho. Eles são armazenados localmente na camada Bronze.

## Estrutura do projeto

```text
cnpj-data-engineering/
├── config/
├── dags/
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── docker/
├── logs/
├── notebooks/
├── plugins/
├── sql/
│   ├── gold/
│   └── silver/
├── src/
│   ├── config/
│   ├── ingestion/
│   ├── processing/
│   ├── schemas/
│   ├── quality/
│   └── transformations/
├── tests/
├── .env.example
├── .gitignore
├── docker-compose.yaml
└── README.md
```

**Observação:** os diretórios `data/` e `logs/` são utilizados localmente, mas seus conteúdos são ignorados pelo Git para evitar o versionamento de grandes volumes de dados e arquivos temporários.

## Ambiente de desenvolvimento

O ambiente é executado localmente utilizando Docker Compose, reduzindo a necessidade de instalações e configurações individuais das dependências.

### Pré-requisitos

- Docker Desktop
- Git
- Visual Studio Code (opcional)

### Configuração

Clone o repositório:

```bash
git clone <URL_DO_REPOSITORIO>
cd cnpj-data-engineering
```

Crie o arquivo de variáveis de ambiente a partir do exemplo:

**PowerShell:**

```powershell
Copy-Item .env.example .env
```

Inicialize a imagem e configure a autenticação do Airflow:

```bash
docker compose build
docker compose --profile init run --rm airflow-init
```

Durante a inicialização, será solicitada a criação da senha do usuário `avaliador`.

Após a conclusão da inicialização, inicie os serviços:

```bash
docker compose up -d
```

Para verificar o estado dos containers:

```bash
docker compose ps
```

### Acesso ao Airflow

Após a inicialização, a interface web estará disponível em:

[http://localhost:8080](http://localhost:8080)

**Credenciais:**

- Usuário: `avaliador`
- Senha: definida durante a inicialização do ambiente.

O usuário disponibilizado para avaliação possui perfil somente leitura (*Viewer*), permitindo consultar a interface e acompanhar os pipelines sem modificar a configuração do ambiente.

## Processamento de dados

O processamento utiliza PySpark para leitura, transformação e gravação dos arquivos em formato Parquet.

As transformações implementadas na camada Silver incluem:

- Definição explícita de schema para leitura dos arquivos CSV.
- Preservação dos códigos cadastrais como strings, evitando perda de zeros à esquerda.
- Remoção de registros identificados como inválidos.
- Padronização de campos textuais.
- Conversão do capital social para o tipo decimal.
- Gravação dos dados processados em formato Parquet.

## Decisões técnicas

- **Docker:** proporciona um ambiente reproduzível, reduzindo dependências de instalações locais.
- **PySpark:** permite trabalhar com grandes volumes de dados utilizando processamento distribuído.
- **Parquet:** oferece armazenamento colunar, favorecendo a compressão e a eficiência de consultas analíticas.
- **Arquitetura Medallion:** separa os dados brutos dos dados tratados e das estruturas analíticas.
- **Variáveis de ambiente:** evitam manter credenciais e configurações sensíveis diretamente no código.
- **Separação de responsabilidades:** organiza ingestão, processamento, schemas e transformações em módulos independentes.
- **Tratamento de erros e logging:** facilita o acompanhamento da execução e a identificação de falhas durante o processamento.

## Próximas etapas

- [ ] Implementar as DAGs de ingestão e processamento no Airflow.
- [ ] Desenvolver as transformações da camada Gold.
- [ ] Implementar verificações automatizadas de qualidade dos dados.
- [ ] Criar testes unitários com Pytest.
- [ ] Integrar os resultados analíticos ao MySQL.
- [ ] Documentar métricas e resultados do processamento.

---

**Projeto desenvolvido para aplicar conceitos de Engenharia de Dados em um cenário de processamento de dados públicos em larga escala.**