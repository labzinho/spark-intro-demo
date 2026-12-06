# Apache Spark: primeiro contato

Author: Prof. Barbosa<br>
Contact: infobarbosa@gmail.com<br>
Github: [labzinho](https://github.com/labzinho)

<img src="images/spark-logo.svg" alt="Logotipo do Apache Spark: a palavra Spark em preto com uma estrela laranja sobre o k" width="220">

[Apache Spark](https://spark.apache.org/) é um motor de processamento de dados **distribuído**: ele divide um volume grande de dados em pedaços, processa os pedaços em paralelo, em vários núcleos e em várias máquinas, e junta o resultado. Você escreve o que quer — em Python, SQL, Scala ou Java — e o Spark decide como executar. Este roteiro é o seu primeiro contato com ele, a partir de um caso: a **infobarshop**, uma loja online de eletrônicos e eletrodomésticos, cujos pedidos, clientes e pagamentos de dois anos você vai analisar.

Na Parte 1 você conhece o Spark: o que ele é, onde se aplica, o que cobra e como funciona por dentro, com driver, executores e partições. Na Parte 2 você trabalha com ele no shell `pyspark`: lê CSV e JSON, transforma, agrega e junta DataFrames, escreve a mesma consulta em Spark SQL e vê que as duas viram o mesmo plano. Na Parte 3 você abre o motor e o leva para fora do shell: acompanha jobs, stages, tasks e shuffles na Spark UI, grava Parquet particionado, sobe um cluster com dois workers e transforma o código do shell num programa submetido com `spark-submit`.

Os comandos são copy-paste no terminal do laboratório, na ordem em que aparecem.

---

## O que você vai saber fazer ao final

- Explicar o que é o Spark, quando ele faz sentido e quando uma ferramenta de uma máquina só (DuckDB, pandas) resolve melhor.
- Descrever o papel do **driver**, dos **executores** e do **cluster manager**, e o que são **partições**, **jobs**, **stages** e **tasks**.
- Abrir uma `SparkSession` no shell `pyspark` e navegar pela **Spark UI**.
- Ler **CSV** e **JSON** com o `DataFrameReader`, comparar o schema inferido com um schema explícito e lidar com colunas aninhadas e arrays.
- Transformar dados com a API de **DataFrame** e explicar a diferença entre **transformação** e **ação** (*lazy evaluation*).
- Agregar e juntar DataFrames, e escrever a mesma consulta em **Spark SQL**, mostrando com `explain()` que as duas geram o mesmo plano.
- Explicar o que é um **shuffle** e por que ele separa um job em stages.
- Gravar em **Parquet**, com e sem `partitionBy`, e medir a diferença para o CSV.
- Subir um **cluster standalone** com um master e dois workers e rodar o mesmo código nele.
- Transformar o código do shell num script e executá-lo com **`spark-submit`**, localmente e no cluster, e reencontrá-lo no **History Server**.

---

## Pré-requisitos

- Acesso ao **AWS Academy** (o ambiente é uma instância EC2 criada por um script, logo a seguir).
- Um navegador. Nada precisa ser instalado: o Spark, o Java, o Python e os dados já vêm no ambiente.
- Python básico (variáveis, funções, listas) e SQL básico (`SELECT`, `WHERE`, `GROUP BY`, `JOIN`).

Fora da aula, o mesmo ambiente roda em qualquer máquina com **Docker** e cerca de **8 GB de RAM** livres — veja o [Apêndice C](#c-execução-local).

---

## Índice

[O ambiente](#o-ambiente)

**Parte 1 — O Apache Spark**

1. [Apache Spark](#1-apache-spark)

**Parte 2 — DataFrames no shell `pyspark`**

2. [Primeiro contato](#2-primeiro-contato)
3. [Lendo dados](#3-lendo-dados)
4. [Transformações e ações](#4-transformações-e-ações)
5. [Agregações, joins e Spark SQL](#5-agregações-joins-e-spark-sql)

**Parte 3 — Por dentro e para fora do shell**

6. [Por dentro da execução](#6-por-dentro-da-execução)
7. [Gravando resultados](#7-gravando-resultados)
8. [Do local ao cluster](#8-do-local-ao-cluster)
9. [Do shell ao `spark-submit`](#9-do-shell-ao-spark-submit)

[10. Desafio](#10-desafio)

[Referências](#referências)

**Apêndices**

- [A. Encerrando o ambiente](#a-encerrando-o-ambiente)
- [B. Troubleshooting](#b-troubleshooting)
- [C. Execução local](#c-execução-local)

---

## O ambiente

O laboratório roda em uma instância **AWS EC2** (`t3.large`: 2 vCPUs e 8 GB de RAM) criada automaticamente a partir do **AWS CloudShell**. A instância executa um único container, `spark-lab`, com o **code-server** (Visual Studio Code no navegador), o **Apache Spark 4.3**, o Java e o Python, e os dados da infobarshop.

> **ATENÇÃO:**
> 1. **Região:** utilize sempre a região **Norte da Virgínia (`us-east-1`)** no Console AWS.
> 2. **Custos:** a instância EC2 e o volume EBS consomem créditos do seu laboratório AWS Academy. Ao encerrar a aula, garanta que a instância esteja parada (**Stopped**) ou aguarde o desligamento automático da sessão.
> 3. **Não recrie a máquina para continuar o trabalho:** cada execução do `launch-lab.sh` cria uma instância **nova e vazia**, com data e hora no nome. Se a sua instância já existir, siga as instruções de [Retomando o laboratório](#retomando-o-laboratório). Se precisar mesmo recriar, encerre a anterior (**Instance state** > **Terminate instance**) para não consumir créditos.

### Passo 1: Abrir o AWS CloudShell

1. Faça login no Console da AWS através do seu painel do AWS Academy.
2. Certifique-se de que a região selecionada no canto superior direito é **N. Virginia (`us-east-1`)**.
3. No topo do console, clique no ícone do **AWS CloudShell** (`>_`) ao lado da barra de pesquisa.
4. Aguarde o terminal do CloudShell carregar.

### Passo 2: Executar o script de provisionamento

No terminal do CloudShell, execute:

<!-- executor: pular -->
```sh
curl -sS https://raw.githubusercontent.com/labzinho/spark-intro-demo/main/launch-lab.sh | bash

```

O script realiza de forma automatizada:

- Descoberta da VPC padrão e de uma subnet pública.
- Criação do Security Group `lab-spark-sg`, liberando as portas `8080` (IDE) e `22` (SSH).
- Lançamento de uma nova instância EC2 `lab-spark-intro-AAAA-MM-DD_HH_MI_SS` (`t3.large`, sufixo com a data e hora da execução, Ubuntu 24.04, 30 GB gp3).
- Instalação do Docker e inicialização do container `spark-lab`.
- Exibição do IP público e dos links de acesso.

### Passo 3: Acessar a IDE

1. Abra no navegador o link exibido ao final do script: `http://<IP-PUBLICO>:8080`.
2. Caso a página não responda, **aguarde de 3 a 5 minutos** para que o Docker conclua o download da imagem e atualize o navegador.
3. O code-server abre diretamente na IDE, sem solicitar senha.
4. Abra um terminal: menu superior (três linhas horizontais) > **Terminal** > **New Terminal**.

> **Atenção!** Todos os comandos deste laboratório são executados no **terminal do code-server**, na pasta `/home/barbosa/project`, que é onde o terminal já abre. O CloudShell só serve para criar a instância.

### Retomando o laboratório

Se a sessão do AWS Academy expirar, a instância será parada. **Não execute o `launch-lab.sh` novamente:** ele criaria uma instância nova, sem o seu trabalho.

1. No Console AWS (`us-east-1`), acesse **EC2** > **Instances**.
2. Selecione a sua instância **`lab-spark-intro-<data e hora>`** (se houver mais de uma, a mais recente) e clique em **Instance state** > **Start instance**.
3. Aguarde o status **Running** e copie o novo **Public IPv4 address** (ele muda a cada reinício).
4. Acesse `http://<NOVO_IP_PUBLICO>:8080`. O container reinicia automaticamente, e os seus arquivos — os dados gerados, os Parquets e os scripts — são preservados.

> **Atenção!** O que estava só na memória **não** é preservado: as variáveis do shell `pyspark` (`pedidos`, `vendas`...) e o cluster da seção 8. Ao retomar, abra o `pyspark` de novo e execute os blocos que definem as variáveis que você vai usar — cada seção diz de quais ela depende.

### O que acontece no primeiro boot

O container sobe o **History Server** do Spark (seção 9.d) e, em segundo plano, copia os dados da infobarshop para a pasta `dados`. Isso leva menos de um segundo. Para conferir:

```sh
cat /var/log/lab/carga.log

```

```
```

A última linha é a que importa: `Dados prontos.` Se ela ainda não apareceu, espere alguns segundos e repita o `cat`.

> A preparação roda **só no primeiro boot**. Quando a instância é religada, nada é copiado de novo — o que você fez continua lá.

### Verificando o ambiente

```sh
curl -sS https://raw.githubusercontent.com/labzinho/spark-intro-demo/main/scripts/check.sh | bash

```

```
```

Os avisos (`!`) são esperados neste momento: indicam o que você mesmo vai criar ao longo do roteiro. Guarde este comando. Sempre que uma seção não se comportar como o texto descreve, rode-o: ele diz o que está faltando em vez de deixar você adivinhar.

### Convenções

- **Dois tipos de bloco.** Os blocos marcados como `sh` rodam no **terminal** (bash). Os marcados como `python` rodam **dentro do shell `pyspark`**, que você abre na seção 2.a e reconhece pelo prompt `>>>`. Deixe o `pyspark` aberto num terminal e use um **segundo terminal** para os blocos `sh`: no painel do terminal, o botão **+** abre outro, e o botão de dividir (**Split Terminal**) mostra os dois lado a lado.
- **Rótulos.** Cada bloco de comando começa com um rótulo como `# 3.c.2`: seção 3, subseção c, segundo bloco. O rótulo é um comentário; pode copiá-lo junto.
- **Colando no `pyspark`.** Cole o bloco inteiro e tecle **Enter**. Se o shell mostrar `...` em vez de executar, é porque o bloco termina dentro de um trecho indentado: tecle **Enter** mais uma vez.
- **Saída esperada.** O bloco logo abaixo de um comando, sem rótulo, é a saída que ele produziu numa execução real do laboratório, numa máquina do mesmo porte da sua. No `pyspark`, só o valor da **última linha** de um bloco é exibido automaticamente; o resto aparece porque foi impresso (`print`, `show`, `printSchema`).
- **Valores que mudam a cada execução:** identificadores de aplicação (`local-1796...`, `app-2026...`), datas e horas, tempos (`Wall time: 1.2 s`), os números entre colchetes das barras de progresso (`[Stage 3:==>  (1 + 2) / 5]`) e os sufixos numéricos das colunas nos planos de execução (`uf#17`, `uf#245`). Compare a **ordem de grandeza** dos tempos, não os dígitos. Os **resultados** — contagens, somas, número de partições — devem bater exatamente.
- **`NÃO EXECUTAR!`** Um bloco que começa assim é só para leitura.

**→ Parte 1.** O ambiente está no ar, e os dados estão na pasta. Antes de abri-los: o que é o Spark, para que ele serve e o que ele cobra.

---

# Parte 1 — O Apache Spark

## 1. Apache Spark

### 1.a. O que é: um motor de processamento distribuído

Imagine que a infobarshop cresceu e que os pedidos de um dia não cabem mais na memória de um servidor. Um programa comum, que lê o arquivo inteiro e faz as contas, deixa de funcionar. A saída é **dividir**: quebrar os dados em pedaços, mandar cada pedaço para um computador diferente, calcular em paralelo e juntar os resultados parciais. É simples de dizer e difícil de fazer bem: alguém precisa decidir quem processa o quê, levar os dados até lá, refazer o trabalho de uma máquina que caiu e juntar resultados que dependem de dados espalhados por todas elas.

O **Apache Spark** faz esse trabalho por você. Você descreve a transformação — "leia os pedidos, some o valor por estado" — numa API de alto nível, e o Spark planeja a execução, divide os dados em **partições**, distribui as tarefas entre os núcleos e as máquinas disponíveis, refaz o que falhar e entrega o resultado. O mesmo código roda no seu laptop, com 2 núcleos, ou num cluster com centenas de máquinas.

O Spark nasceu em 2009 no **AMPLab**, da Universidade da Califórnia em Berkeley, como resposta ao **MapReduce** do Hadoop. O MapReduce também distribuía o processamento, mas gravava em disco o resultado de cada etapa; uma análise com dez etapas lia e gravava o disco dez vezes. O Spark propôs manter os dados intermediários **em memória** e planejar a execução inteira antes de começar, e ficou de dez a cem vezes mais rápido nas tarefas iterativas. O projeto foi doado à Apache Software Foundation em 2013, e os criadores fundaram a Databricks. Desde então, o Spark se tornou o motor padrão de processamento de dados em larga escala.

Quatro marcos explicam o Spark que você vai usar:

| Versão | Ano | O que mudou |
|---|---|---|
| 1.0 | 2014 | API de **RDD** (*Resilient Distributed Dataset*): coleções distribuídas, manipuladas com funções |
| 2.0 | 2016 | **DataFrames** e **Spark SQL** como API principal, otimizados pelo **Catalyst**; a `SparkSession` como ponto de entrada único |
| 3.0 | 2020 | **Adaptive Query Execution** (AQE): o plano se ajusta durante a execução |
| 4.0 | 2025 | modo **ANSI** do SQL ligado por padrão; **Spark Connect** (cliente leve, separado do servidor); Python 3.9 ou mais recente e Java 17 ou mais recente |

Este laboratório usa a versão **4.3**, com Java 21 e Python 3.12.

Em volta do núcleo de execução, o Spark oferece bibliotecas para cada tipo de trabalho, todas sobre a mesma base:

![Diagrama em camadas do ecossistema Spark. Em cima, as linguagens: Python (PySpark), SQL, Scala, Java e R. No meio, as bibliotecas: Spark SQL e DataFrames, Structured Streaming, MLlib e Spark Connect, todas sobre o Spark Core, que planeja e executa as tarefas. Embaixo, à esquerda, onde roda: local, standalone, YARN e Kubernetes; à direita, onde lê e grava: arquivos locais, HDFS, S3, bancos JDBC e Kafka. O destaque está em Spark SQL e DataFrames, o assunto deste laboratório](diagramas/01a-ecossistema-spark.svg)

Este laboratório fica na camada de **Spark SQL e DataFrames**, em Python. As demais bibliotecas usam os mesmos conceitos que você vai ver aqui: partições, transformações, ações, jobs e stages.

### 1.b. Onde o Spark se aplica

O Spark se destaca quando **os dados não cabem confortavelmente numa máquina**, ou quando o tempo de processar numa máquina só não atende ao prazo, e quando o trabalho é **em lote ou em fluxo contínuo** sobre muitos registros, não a busca de um registro específico.

| Caso de uso | O que o Spark resolve |
|---|---|
| **ETL em larga escala** | ler bilhões de linhas de um data lake, limpar, juntar, agregar e gravar de volta, todo dia |
| **Processamento do data lake** | as camadas bronze, prata e ouro de um *lakehouse*, com Parquet, Iceberg ou Delta Lake |
| **Streaming** | consumir eventos do Kafka continuamente e manter agregações atualizadas (Structured Streaming) |
| **Machine learning em escala** | preparar *features* e treinar modelos sobre dados que não cabem numa máquina (MLlib) |
| **SQL sobre o lake** | responder perguntas analíticas sobre arquivos, sem carregá-los num banco |

O avesso importa tanto quanto. Distribuir tem um custo fixo: subir a JVM, planejar, criar tarefas e trocar dados entre elas pela rede. Para dados que **cabem numa máquina** — e hoje uma máquina comum processa dezenas de gigabytes sem esforço —, uma ferramenta de máquina única, como o DuckDB, o pandas ou o Polars, costuma responder mais rápido e com menos complexidade. O laboratório [duckdb-embedded-demo](https://github.com/labzinho/duckdb-embedded-demo) mostra esse outro lado. O Spark também não é banco de dados: não serve para o sistema transacional de uma aplicação, nem para buscar um registro em milissegundos.

> **Atenção!** Os dados da infobarshop têm cerca de 4 MB compactados: são pequenos de propósito, para que cada comando responda em segundos numa máquina de laboratório. Para esse volume, o Spark é exagero. Isso não atrapalha o objetivo, porque o Spark executa 4 MB e 4 TB do mesmo jeito, só que com mais partições. Na seção 6, você multiplica os pedidos por cem para ver a diferença aparecer.

### 1.c. O que o Spark oferece, e o que cobra

| Característica | O que significa |
|---|---|
| **Escala horizontal** | Para processar mais dados no mesmo tempo, acrescente máquinas. O código não muda. |
| **Uma API, várias linguagens** | DataFrames em Python, Scala, Java e R, e SQL, todos traduzidos para o mesmo plano. |
| **Otimizador** | O Catalyst reescreve a consulta antes de executar: lê só as colunas necessárias, aplica filtros cedo e escolhe a estratégia de join. |
| **Tolerância a falhas** | Se uma máquina cai no meio do trabalho, o Spark refaz só as tarefas perdidas, a partir da linhagem dos dados. |
| **Muitas fontes e formatos** | CSV, JSON, Parquet, ORC, Avro, bancos via JDBC, Kafka, S3, HDFS. |
| **Lote e fluxo** | A mesma API de DataFrame processa arquivos e eventos contínuos. |
| **Custo fixo alto** | Cada aplicação sobe uma JVM, e cada consulta é planejada e quebrada em tarefas: segundos de *overhead*, mesmo para dados pequenos. |
| **Shuffle** | Agregar ou juntar exige trocar dados entre máquinas pela rede: é a parte mais cara de quase todo job (seção 6). |
| **Operação** | Um cluster precisa ser dimensionado, monitorado e ajustado (memória, partições, executores). Serviços gerenciados escondem parte disso, não tudo. |

As três últimas linhas são o preço da escala. Um motor distribuído troca simplicidade por capacidade: ele é mais lento que uma ferramenta de uma máquina nos dados pequenos e é a única opção viável nos dados grandes.

### 1.d. Como ele se encaixa numa arquitetura

Numa arquitetura de dados moderna, o Spark costuma ser o **motor de processamento** entre as fontes e o consumo. Ele lê o que chegou ao data lake, transforma e grava de volta, camada a camada, em formatos colunares como o Parquet. Quem consulta o resultado pode ser outro motor (Athena, Trino, um data warehouse), uma ferramenta de BI ou um modelo de machine learning.

![Fluxo da esquerda para a direita: fontes (bancos transacionais, eventos do Kafka, arquivos e APIs) chegam a um data lake num bucket S3, organizado nas camadas bronze, prata e ouro. O Spark aparece entre as camadas, lendo de uma e gravando na seguinte. À direita, os consumidores: Athena e SQL, painéis de BI e machine learning. Embaixo, as formas de rodar o Spark na AWS: Amazon EMR, AWS Glue e Databricks](diagramas/01c-spark-na-arquitetura.svg)

Na AWS, quase ninguém instala o Spark à mão. As formas mais comuns de rodá-lo são:

| Serviço | Como o Spark roda |
|---|---|
| **Amazon EMR** | um cluster gerenciado (em EC2, EKS ou *serverless*), em que você escolhe a versão do Spark e o tamanho das máquinas |
| **AWS Glue** | jobs de ETL *serverless*: você entrega o script PySpark, e o Glue provisiona o Spark por baixo |
| **Databricks** | plataforma dos criadores do Spark, com clusters gerenciados, notebooks e o Delta Lake |

Os três executam o mesmo PySpark que você vai escrever aqui. O que muda é quem cuida das máquinas.

### 1.e. Como ele funciona: driver, executores e partições

Toda aplicação Spark tem um **driver** e um ou mais **executores**:

- O **driver** é o processo que roda o seu programa. Ele cria a `SparkSession`, transforma o seu código num plano, quebra o plano em tarefas e acompanha a execução. Quando você abre o shell `pyspark`, o shell é o driver.
- Os **executores** são processos que executam as tarefas e guardam os dados intermediários. Cada um tem um número de núcleos, e cada núcleo executa uma tarefa por vez.
- O **cluster manager** é quem entrega máquinas ao driver. Pode ser o gerenciador do próprio Spark (*standalone*), o YARN do Hadoop (o padrão do EMR) ou o Kubernetes.

![Diagrama da arquitetura de uma aplicação Spark. À esquerda, o driver, com o seu programa, a SparkSession e o planejador, que transforma o código em jobs, stages e tasks. Ao centro, o cluster manager, que reserva recursos. À direita, dois executores, cada um com dois núcleos executando tasks sobre partições dos dados, e um armazenamento comum (arquivos ou S3) de onde eles leem. Setas mostram o driver pedindo recursos ao cluster manager, enviando tasks aos executores e recebendo os resultados](diagramas/01b-driver-executores.svg)

Os dados são divididos em **partições**, e cada **task** processa uma partição. Por isso, o número de partições define o paralelismo máximo: com 8 partições e 4 núcleos, o Spark executa 4 tarefas de cada vez, em duas rodadas. Você vai ver isso acontecer na Spark UI.

No **modo local**, usado na maior parte deste laboratório, tudo isso roda num processo só: o driver e um executor dentro da mesma JVM, com uma thread por núcleo da máquina. É o mesmo Spark, com as mesmas partições e tarefas, sem rede no meio. Na seção 8, você sobe um cluster de verdade, com master e workers em processos separados, e roda o mesmo código nele.

### 1.f. O caso deste laboratório: infobarshop

A **infobarshop** é uma loja online fictícia que vende eletrônicos e eletrodomésticos — TVs, notebooks, geladeiras, celulares — para clientes de todo o Brasil. Você tem três conjuntos de dados, de janeiro de 2024 a janeiro de 2026:

| Conjunto | Formato | Arquivos | Registros | O que cada registro é |
|---|---|---|---|---|
| `dados/pedidos` | CSV (`;`), gzip | 25, um por mês | 60.096 | um pedido: produto, valor unitário, quantidade, data, UF e cliente |
| `dados/clientes` | JSON, gzip | 1 | 15.000 | um cliente: nome, nascimento, e-mail, interesses e carteira de investimentos |
| `dados/pagamentos` | JSON, gzip | 25, um por mês | 60.096 | o pagamento de um pedido: forma, valor, aprovação e avaliação de fraude |

![Modelo dos dados da infobarshop: três caixas. Pedidos, com id_pedido, produto, valor_unitario, quantidade, data_criacao, uf e id_cliente. Pagamentos, com id_pedido, forma_pagamento, valor_pagamento, status, data_processamento e o objeto avaliacao_fraude com fraude e score. Clientes, com id, nome, data_nasc, cpf, email, a lista interesses e o objeto carteira_investimentos. Uma linha liga pedidos a pagamentos por id_pedido, um para um; outra liga pedidos a clientes por id_cliente igual a id, muitos para um](diagramas/01d-modelo-infobarshop.svg)

A diretoria quer respostas para perguntas simples: quanto a loja vendeu, onde e quando; quem são os melhores clientes; quanto deixou de entrar por pagamentos recusados; e quanto disso foi fraude. Ao longo da Parte 2, você responde às três primeiras. A última fica para o [desafio](#10-desafio).

### 1.g. O que existe no ambiente

| Componente | Onde | Para quê |
|---|---|---|
| **Apache Spark 4.3** | `/opt/spark` (`pyspark`, `spark-submit`, `start-master.sh`... no `PATH`) | o motor |
| **Shell `pyspark`** | comando `pyspark` | o driver interativo, com o IPython como interpretador |
| **Java 21** | `java` | o Spark roda na JVM |
| **Dados** | `dados/pedidos`, `dados/clientes`, `dados/pagamentos` | o caso infobarshop |
| **Spark UI** | `http://<IP-PUBLICO>:8080/proxy/4040/jobs/` | acompanhar a aplicação aberta (seção 2.d) |
| **Master do cluster** | `http://<IP-PUBLICO>:8080/proxy/8081/` | o cluster standalone (seção 8) |
| **History Server** | `http://<IP-PUBLICO>:8080/proxy/18080/` | a Spark UI de aplicações que já terminaram (seção 9.d) |

As interfaces web do Spark não têm porta própria aberta na instância: o code-server as entrega pelo **proxy de portas**, no caminho `/proxy/<porta>/`. Por isso, todas passam pela mesma porta 8080 da IDE.

### 1.h. O que você deve conseguir explicar

1. Que problema o Spark resolve, e por que ele substituiu o MapReduce.
2. Dois casos em que o Spark é a escolha certa e dois em que ele é exagero.
3. O papel do driver, dos executores e do cluster manager.
4. O que é uma partição, e por que o número de partições limita o paralelismo.
5. O que o modo local tem em comum com um cluster, e o que muda.

**→ Parte 2.** Hora de abrir o shell e conversar com o Spark.

---

# Parte 2 — DataFrames no shell `pyspark`

## 2. Primeiro contato

### 2.a. Abrindo o shell `pyspark`

No terminal do code-server, abra o shell interativo do Spark:

```sh
# 2.a.1
pyspark

```

```
```

Em poucos segundos, o Spark sobe e mostra o prompt `>>>`. Antes dele, o shell avisa quatro coisas:

| Linha | O que significa |
|---|---|
| `version 4.3.0` | a versão do Spark |
| `Spark context Web UI available at http://localhost:4040` | a Spark UI desta aplicação, na porta 4040 (seção 2.d) |
| `master = local[*]` | o Spark roda no **modo local**, com uma thread por núcleo (`*` = todos) |
| `SparkSession available as 'spark'` | o objeto `spark`, ponto de entrada de tudo, já foi criado para você |

A primeira linha, `WARNING: Using incubator modules: jdk.incubator.vector`, é do Java e pode ser ignorada: o Spark usa um módulo experimental do Java 21 para acelerar operações vetoriais.

![Captura de tela do code-server com o terminal aberto no shell pyspark: o logotipo do Spark em texto, a versão 4.3.0, o endereço da Spark UI, o master local[*] e o prompt >>> esperando um comando](images/02a-code-server-pyspark.png)

> **Atenção!** A partir daqui, os blocos `python` são colados **neste** terminal, no prompt `>>>`. Para os blocos `sh`, abra um segundo terminal (veja [Convenções](#convenções)). Para sair do shell, use `exit()`, mas só quando o roteiro pedir: as variáveis que você criar vivem dentro dele.

### 2.b. A `SparkSession`

A `SparkSession`, no objeto `spark`, é a porta de entrada do Spark: é por ela que você lê dados, executa SQL e configura a aplicação. Ela embrulha o `SparkContext` (`sc`), a API mais antiga, que conversa com o cluster.

```python
# 2.b.1
spark.version

```

```
```

```python
# 2.b.2
print(sc.master)
print(sc.defaultParallelism)
print(sc.appName)

```

```
```

O `defaultParallelism` é **2** porque a sua máquina tem 2 núcleos, e o `local[*]` usa todos. É o número de tarefas que o Spark consegue executar ao mesmo tempo nesta aplicação. Guarde esse número: ele vai explicar muita coisa na seção 6.

### 2.c. O primeiro DataFrame

Um **DataFrame** é uma tabela distribuída: linhas e colunas com nome e tipo, divididas em partições. O jeito mais curto de criar um é com `spark.range`, que gera uma coluna `id` com uma sequência de números:

```python
# 2.c.1
numeros = spark.range(1_000_000)
numeros

```

```
```

Repare no que o shell mostrou: não os números, mas a **descrição** do DataFrame — uma coluna `id` do tipo `bigint`. Nada foi calculado ainda. Para ver as linhas, peça:

```python
# 2.c.2
numeros.show(5)

```

```
```

```python
# 2.c.3
numeros.count()

```

```
```

Agora uma transformação: ficar só com os números pares.

```python
# 2.c.4
pares = numeros.filter(numeros.id % 2 == 0)
pares.count()

```

```
```

`filter` devolve um **novo** DataFrame, `pares`, sem alterar `numeros`. `show` e `count` são **ações**: são elas que fazem o Spark trabalhar. Essa diferença entre o que descreve e o que executa é o assunto da seção 4.

### 2.d. A Spark UI

Cada aplicação Spark tem uma interface web, a **Spark UI**, que mostra tudo o que ela executou. Com o `pyspark` aberto, acesse no navegador:

`http://<IP-PUBLICO>:8080/proxy/4040/jobs/`

> **Atenção!** Use o endereço completo, terminado em `/jobs/`. Pelo proxy do code-server, o endereço sem `/jobs/` redireciona para uma página que não existe.

![Captura da aba Jobs da Spark UI, com o título PySparkShell application UI. A lista Completed Jobs mostra os jobs disparados pelos comandos show e count da seção 2.c, cada um com a descrição da linha de código que o originou, a duração, o número de stages e a barra de tasks concluídas](images/02d-spark-ui-jobs.png)

A aba **Jobs** lista um **job** para cada ação que você executou: os `show` e os `count` da seção 2.c. Cada job tem uma descrição, com a linha de código que o disparou, a duração, os **stages** em que foi dividido e as **tasks** executadas. Clique num deles para ver os detalhes. As outras abas serão usadas ao longo do roteiro:

| Aba | O que mostra | Seção |
|---|---|---|
| **Jobs** | uma linha por ação executada | 2, 6 |
| **Stages** | as etapas de cada job, com as tasks e o tempo de cada uma | 6 |
| **SQL / DataFrame** | o plano de cada consulta, desenhado como um grafo | 5 |
| **Executors** | os executores da aplicação, com núcleos, memória e tasks | 8 |
| **Environment** | todas as configurações em vigor | — |

Deixe a Spark UI aberta numa aba do navegador e volte a ela sempre que o roteiro pedir. Ela só existe enquanto o `pyspark` estiver aberto. Depois que ele fecha, as aplicações continuam visíveis no History Server (seção 9.d).

### 2.e. RDD: a base de tudo

Antes dos DataFrames, a API do Spark era o **RDD** (*Resilient Distributed Dataset*): uma coleção de objetos quaisquer, dividida em partições, manipulada com funções. Os DataFrames são construídos sobre ela, e ela ainda está lá, no `sc`:

```python
# 2.e.1
rdd = sc.parallelize(range(1, 11), 2)
rdd.glom().collect()

```

```
```

`parallelize` distribuiu os números de 1 a 10 em **2 partições**, e `glom` mostra o conteúdo de cada uma. Uma transformação com RDD aplica uma função a cada elemento:

```python
# 2.e.2
rdd.map(lambda x: x * x).filter(lambda x: x % 2 == 0).collect()

```

```
```

Todo DataFrame também tem um RDD por baixo, com as suas partições:

```python
# 2.e.3
numeros.rdd.getNumPartitions()

```

```
```

Por que, então, usar DataFrames? Porque num RDD o Spark só enxerga funções opacas: ele não sabe que `lambda x: x * x` lê um número e devolve outro. Num DataFrame, ele conhece as colunas, os tipos e a operação, e pode otimizar: ler só as colunas necessárias, filtrar antes de juntar, gerar código compilado. Em Python, há ainda um custo extra: cada `lambda` de um RDD roda num processo Python à parte, e os dados vão e voltam da JVM.

| | RDD | DataFrame |
|---|---|---|
| Conteúdo | objetos quaisquer | linhas com colunas de nome e tipo |
| Operações | funções (`map`, `filter`, `reduce`) | expressões sobre colunas e SQL |
| Otimização | nenhuma: executa o que foi escrito | Catalyst reescreve o plano |
| Em Python | os dados passam pelo Python | executa inteiro na JVM |
| Quando usar | raramente, para algo que não se expressa em colunas | quase sempre |

Neste laboratório, daqui em diante, tudo é DataFrame. Do RDD, guarde a ideia central, que vale para os dois: **dados divididos em partições, processados por tarefas**.

### 2.f. O que você deve conseguir explicar

1. O que são `spark` e `sc`, e quem os criou no shell.
2. O que significa `local[*]`, e por que o `defaultParallelism` é 2 nesta máquina.
3. Por que o shell não mostrou os números ao criar `numeros`.
4. Onde ver os jobs que uma aplicação executou.
5. A diferença entre um RDD e um DataFrame, e por que o DataFrame é mais rápido em Python.

---

## 3. Lendo dados

### 3.a. Os arquivos

Antes de ler com o Spark, olhe os arquivos no **segundo terminal** (bash):

```sh
# 3.a.1
du -sh dados/*
ls dados/pedidos | head -3

```

```
```

```sh
# 3.a.2
zcat dados/pedidos/pedidos-2024-01.csv.gz | head -4

```

```
```

Um CSV com cabeçalho, separado por ponto e vírgula e compactado com gzip, um arquivo por mês. O Spark lê os arquivos `.gz` diretamente: a extensão basta para ele saber que precisa descompactar.

### 3.b. A primeira leitura: CSV

De volta ao `pyspark`, leia a **pasta** inteira de pedidos — os 25 arquivos de uma vez —, sem nenhuma opção:

```python
# 3.b.1
bruto = spark.read.csv("dados/pedidos")
bruto.show(3, truncate=False)

```

```
```

Uma coluna só, `_c0`, com a linha inteira: o Spark esperava vírgulas e não encontrou nenhuma. O cabeçalho também virou um dado. O `spark.read` é o **DataFrameReader**, e cada formato tem opções. Informe o separador e diga que a primeira linha é o cabeçalho:

```python
# 3.b.2
pedidos = spark.read.csv("dados/pedidos", sep=";", header=True)
pedidos.printSchema()

```

```
```

Colunas com nome, mas todas do tipo `string`: sem instrução, o Spark não adivinha tipos. Peça que ele os infira:

```python
# 3.b.3
pedidos = spark.read.csv("dados/pedidos", sep=";", header=True, inferSchema=True)
pedidos.printSchema()

```

```
```

Agora `VALOR_UNITARIO` é `double`, `QUANTIDADE` é `integer`, e `DATA_CRIACAO` é `timestamp`. Mas a inferência tem um preço: para descobrir os tipos, o Spark **leu todos os arquivos** antes mesmo de você pedir qualquer resultado. Confira na aba **Jobs** da Spark UI: há jobs novos, criados só pela leitura. Com 60 mil linhas, isso é rápido; com um terabyte, seria uma leitura completa, só para descobrir tipos.

### 3.c. Um schema explícito

Em produção, quem sabe os tipos é você. Declare o **schema** e entregue-o ao reader. A forma mais curta é uma string DDL, como a de um `CREATE TABLE`:

```python
# 3.c.1
esquema_pedidos = """
    id_pedido STRING, produto STRING, valor_unitario DOUBLE, quantidade INT,
    data_criacao TIMESTAMP, uf STRING, id_cliente INT
"""
pedidos = spark.read.csv("dados/pedidos", sep=";", header=True, schema=esquema_pedidos)
pedidos.printSchema()

```

```
```

Três ganhos de uma vez: a leitura não dispara nenhum job (confira na Spark UI), os tipos são exatamente os que você quis e os nomes das colunas ficaram em minúsculas, como você declarou. Com `header=True` e um schema, o Spark usa o cabeçalho só para pular a primeira linha de cada arquivo; os nomes vêm do schema.

```python
# 3.c.2
pedidos.show(5)

```

```
```

```python
# 3.c.3
pedidos.count()

```

```
```

60.096 pedidos. Repare que `show` mostrou as linhas de um arquivo só — o Spark leu apenas o necessário para exibir 5 linhas —, enquanto `count` precisou ler todos.

> O laboratório [pyspark-poo](https://github.com/labzinho/pyspark-poo) volta a esse ponto, com schemas declarados como `StructType` e organizados num projeto.

### 3.d. JSON aninhado: clientes

Os clientes estão em JSON, um objeto por linha. JSON carrega a estrutura, e o Spark infere o schema dele sem precisar de opção:

```python
# 3.d.1
clientes = spark.read.json("dados/clientes")
clientes.printSchema()

```

```
```

Dois tipos que um CSV não tem:

- `interesses` é um **array** de strings: uma lista de interesses por cliente;
- `carteira_investimentos` é uma **struct**: um objeto com um campo por tipo de investimento, `null` quando o cliente não tem aquele investimento.

Os campos de uma struct são acessados com ponto, como numa tabela:

```python
# 3.d.2
clientes.select("id", "nome", "interesses", "carteira_investimentos.CDB").show(5, truncate=False)

```

```
```

> **Atenção!** A inferência de JSON também lê os arquivos inteiros, como o `inferSchema` do CSV. Aqui ela é conveniente; em produção, o schema explícito vale para JSON também.

### 3.e. Pagamentos

```python
# 3.e.1
pagamentos = spark.read.json("dados/pagamentos")
pagamentos.printSchema()

```

```
```

```python
# 3.e.2
pagamentos.show(3, truncate=False)

```

```
```

Cada pagamento aponta para um pedido (`id_pedido`), tem uma forma de pagamento, um valor, um `status` (`true` para aprovado) e uma avaliação de fraude, com a conclusão (`fraude`) e a pontuação do modelo antifraude (`score`). Note que `data_processamento` veio como `string`: no JSON não existe tipo de data, e o Spark não arrisca. Este roteiro não usa essa coluna.

### 3.f. Um raio-X da tabela

`describe` calcula contagem, média, desvio-padrão, mínimo e máximo de cada coluna:

```python
# 3.f.1
pedidos.describe("valor_unitario", "quantidade").show()

```

```
```

Os pedidos têm de 1 a 3 unidades, de produtos que custam de R$ 30 a R$ 2.500.

### 3.g. O que você deve conseguir explicar

1. Por que a primeira leitura do CSV devolveu uma coluna só.
2. O que o `inferSchema` custa, e onde isso aparece na Spark UI.
3. Três vantagens do schema explícito.
4. A diferença entre uma coluna `array` e uma coluna `struct`, e como acessar um campo de uma struct.
5. Por que `show(5)` foi mais rápido do que `count()`.

> Daqui em diante, o roteiro usa os DataFrames `pedidos` (com o schema explícito de 3.c), `clientes` (3.d) e `pagamentos` (3.e). Se você fechou o shell, execute de novo os blocos 3.c.1, 3.d.1 e 3.e.1.

---

## 4. Transformações e ações

### 4.a. Selecionando e criando colunas

As funções de coluna do Spark ficam no módulo `pyspark.sql.functions`, importado por convenção como `F`:

```python
# 4.a.1
from pyspark.sql import functions as F

```

`select` escolhe colunas:

```python
# 4.a.2
pedidos.select("produto", "valor_unitario", "quantidade").show(3)

```

```
```

`withColumn` cria uma coluna nova a partir de uma expressão. O valor total de cada pedido é o preço vezes a quantidade:

```python
# 4.a.3
com_total = pedidos.withColumn("valor_total", F.col("valor_unitario") * F.col("quantidade"))
com_total.select("id_pedido", "produto", "quantidade", "valor_total").show(3, truncate=False)

```

```
```

`F.col("valor_unitario")` é uma **expressão de coluna**: ela não contém valores, descreve um cálculo que o Spark vai fazer em cada linha.

### 4.b. Filtrando linhas

`filter` (ou o sinônimo `where`) mantém as linhas que satisfazem uma condição:

```python
# 4.b.1
com_total.filter(F.col("uf") == "SP").count()

```

```
```

Para combinar condições, use `&` (e), `|` (ou) e `~` (não), com cada condição entre parênteses:

```python
# 4.b.2
(
    com_total.filter((F.col("uf") == "SP") & (F.col("valor_total") >= 5000))
    .select("produto", "quantidade", "valor_total")
    .show(3)
)

```

```
```

> **Atenção!** Em Python, `and` e `or` não funcionam entre colunas do Spark; use `&` e `|`. E os parênteses em volta de cada comparação são obrigatórios, porque `&` tem precedência maior que `==`.

### 4.c. Nada acontece até a ação

O IPython tem um comando mágico, `%time`, que mede quanto tempo uma linha leva. Use-o para comparar uma transformação com uma ação:

```python
# 4.c.1
%time vendas_sp = com_total.filter(F.col("uf") == "SP").select("produto", "valor_total")

```

```
```

```python
# 4.c.2
%time vendas_sp.count()

```

```
```

A primeira linha levou **milissegundos**, e a segunda, centenas de milissegundos. A diferença não é coincidência: o `filter` e o `select` não leram nenhum dado. Eles só acrescentaram passos a um **plano**. O `count`, uma **ação**, é que disparou a execução do plano inteiro: ler os arquivos, criar a coluna, filtrar e contar. Na Spark UI, só o `count` aparece como job.

Esse comportamento se chama **avaliação preguiçosa** (*lazy evaluation*), e é o que permite ao Spark otimizar: como ele recebe o plano inteiro antes de executar, pode reordenar e eliminar passos.

![À esquerda, uma sequência de transformações — read, withColumn, filter e select — empilhando passos num plano, sem tocar nos dados, cada uma devolvendo um DataFrame novo. À direita, uma ação, count, que entrega o plano ao Spark: só então ele vira um job, que lê os arquivos e devolve um número ao driver](diagramas/04a-lazy-evaluation.svg)

| Transformações (devolvem um DataFrame, não executam) | Ações (executam e devolvem um resultado) |
|---|---|
| `select`, `withColumn`, `filter`/`where`, `drop` | `show`, `count` |
| `groupBy(...).agg(...)`, `orderBy`, `distinct` | `collect`, `take`, `first` |
| `join`, `union` | `write...` (gravar) |
| `repartition`, `coalesce` | `toPandas` |

### 4.d. Lendo o plano: `explain()`

Antes de executar, você pode pedir ao Spark que mostre o plano:

```python
# 4.d.1
vendas_sp.explain()

```

```
```

O plano físico é lido **de baixo para cima**:

1. `FileScan csv` lê os arquivos. Repare em duas linhas: `PushedFilters`, o filtro de UF entregue ao leitor, e `ReadSchema`, só com as **4 colunas** de que a consulta precisa, das 7 do arquivo.
2. `Filter` aplica a condição `uf = SP`.
3. `Project` calcula `valor_total` e fica só com as colunas pedidas.

Você escreveu primeiro `withColumn` e depois `filter`; o Spark decidiu filtrar logo na leitura. Quem fez essa reescrita foi o **Catalyst**, o otimizador, que você encontra de novo na seção 5.g.

### 4.e. DataFrames são imutáveis

Nenhuma transformação altera o DataFrame de origem. Ela devolve outro:

```python
# 4.e.1
print(pedidos.columns)
print(com_total.columns)

```

```
```

`pedidos` continua com 7 colunas; `com_total` é um DataFrame novo, com 8. Por isso o padrão é sempre **atribuir** o resultado a uma variável: `com_total = pedidos.withColumn(...)`. Escrever só `pedidos.withColumn(...)` cria um DataFrame e o joga fora.

### 4.f. Arrays viram linhas: `explode`

Cada cliente tem uma lista de interesses. Para contar quantos clientes têm cada interesse, é preciso uma linha por par cliente-interesse. É o que `explode` faz:

```python
# 4.f.1
interesses = clientes.select("nome", F.explode("interesses").alias("interesse"))
interesses.show(5)

```

```
```

```python
# 4.f.2
print(clientes.count(), interesses.count())

```

```
```

15 mil clientes viraram cerca de 30 mil linhas: em média, dois interesses por cliente.

### 4.g. O que você deve conseguir explicar

1. O que é uma expressão de coluna, como `F.col("uf") == "SP"`.
2. Por que a transformação de 4.c.1 levou milissegundos e a ação de 4.c.2 levou centenas.
3. Três transformações e três ações.
4. Como ler um plano físico, e o que significam `PushedFilters` e `ReadSchema`.
5. Por que `pedidos.withColumn(...)`, sozinho, não altera `pedidos`.

---

## 5. Agregações, joins e Spark SQL

> Esta seção usa `pedidos`, `clientes` e `pagamentos` (blocos 3.c.1, 3.d.1 e 3.e.1), `F` (4.a.1) e `com_total` (4.a.3).

### 5.a. Faturamento por estado

`groupBy` agrupa as linhas, e `agg` calcula uma ou mais agregações por grupo:

```python
# 5.a.1
por_uf = (
    com_total.groupBy("uf")
    .agg(
        F.count("*").alias("pedidos"),
        F.sum("valor_total").cast("decimal(14,2)").alias("faturamento"),
    )
    .orderBy(F.desc("faturamento"))
)
por_uf.show(5)

```

```
```

O `cast("decimal(14,2)")` só muda a apresentação: a soma de `double` sairia em notação científica (`2.054E7`). O Rio de Janeiro lidera, seguido de perto por São Paulo e Minas Gerais.

### 5.b. Faturamento por mês

`date_format` extrai o ano e o mês da data do pedido:

```python
# 5.b.1
por_mes = (
    com_total.withColumn("mes", F.date_format("data_criacao", "yyyy-MM"))
    .groupBy("mes")
    .agg(F.count("*").alias("pedidos"), F.sum("valor_total").cast("decimal(14,2)").alias("faturamento"))
    .orderBy("mes")
)
por_mes.show(25)

```

```
```

Dois picos saltam da tabela: **novembro** e dezembro, de 2024 e de 2025. É a Black Friday e o Natal. E o mesmo mês de 2025 vende cerca de 20% a mais que o de 2024: a loja está crescendo.

### 5.c. Juntando pedidos e pagamentos

Cada pedido tem um pagamento, ligado pelo `id_pedido`. Como a coluna tem o mesmo nome nos dois lados, basta informá-la em `on`:

```python
# 5.c.1
vendas = com_total.join(pagamentos, on="id_pedido", how="inner")
vendas.count()

```

```
```

Todos os 60.096 pedidos encontraram o seu pagamento. Compare o valor do pedido com o valor pago:

```python
# 5.c.2
vendas.select("id_pedido", "forma_pagamento", "valor_total", "valor_pagamento", "status").show(5, truncate=False)

```

```
```

Alguns pagamentos são menores que o pedido. Calcule a razão entre os dois, por forma de pagamento:

```python
# 5.c.3
(
    vendas.withColumn("razao", F.round(F.col("valor_pagamento") / F.col("valor_total"), 2))
    .groupBy("forma_pagamento", "razao")
    .count()
    .orderBy("forma_pagamento")
    .show()
)

```

```
```

Uma regra de negócio escondida nos dados: a infobarshop dá **5% de desconto** no PIX e no boleto. No cartão de crédito, o cliente paga o valor cheio.

### 5.d. Quanto não entrou

O `status` diz se o pagamento foi aprovado:

```python
# 5.d.1
(
    vendas.groupBy("status")
    .agg(F.count("*").alias("pagamentos"), F.sum("valor_pagamento").cast("decimal(14,2)").alias("valor"))
    .show()
)

```

```
```

Cerca de 14% dos pagamentos foram recusados: mais de R$ 11 milhões que não entraram no caixa. Quanto disso foi fraude é a pergunta do [desafio](#10-desafio).

### 5.e. Os melhores clientes

Os clientes que mais compraram, considerando só os pagamentos aprovados, com nome e e-mail vindos de `clientes`. Aqui as colunas de ligação têm nomes diferentes (`id_cliente` e `id`), e a condição do join é uma expressão:

```python
# 5.e.1
top_clientes = (
    vendas.filter(F.col("status"))
    .groupBy("id_cliente")
    .agg(F.count("*").alias("pedidos"), F.sum("valor_pagamento").alias("total_pago"))
    .join(clientes, F.col("id_cliente") == F.col("id"))
    .select("id_cliente", "nome", "email", "pedidos", F.col("total_pago").cast("decimal(12,2)").alias("total_pago"))
    .orderBy(F.desc("total_pago"))
)
top_clientes.show(5, truncate=False)

```

```
```

### 5.f. A mesma pergunta em SQL

Tudo o que você fez com a API de DataFrame também pode ser escrito em SQL. Para isso, registre os DataFrames como **views temporárias**, nomes que o SQL enxerga enquanto a sessão estiver aberta:

```python
# 5.f.1
pedidos.createOrReplaceTempView("pedidos")
pagamentos.createOrReplaceTempView("pagamentos")
clientes.createOrReplaceTempView("clientes")
spark.sql("SHOW VIEWS").show()

```

```
```

`spark.sql` executa uma consulta e devolve um **DataFrame**, como qualquer transformação. O faturamento por estado da seção 5.a fica assim:

```python
# 5.f.2
spark.sql("""
    SELECT uf,
           count(*)                                                AS pedidos,
           CAST(sum(valor_unitario * quantidade) AS DECIMAL(14,2)) AS faturamento
    FROM pedidos
    GROUP BY uf
    ORDER BY faturamento DESC
    LIMIT 5
""").show()

```

```
```

O mesmo resultado de 5.a. Como o resultado é um DataFrame, dá para misturar as duas formas: começar em SQL e continuar com a API, ou o contrário.

```python
# 5.f.3
recusados = spark.sql("SELECT * FROM pagamentos WHERE NOT status")
recusados.groupBy("forma_pagamento").count().orderBy("forma_pagamento").show()

```

```
```

### 5.g. Um plano, duas linguagens

A mesma agregação, uma vez pela API e outra em SQL:

```python
# 5.g.1
pela_api = com_total.groupBy("uf").agg(F.sum("valor_total").alias("faturamento"))
pelo_sql = spark.sql("SELECT uf, sum(valor_unitario * quantidade) AS faturamento FROM pedidos GROUP BY uf")
pela_api.explain()

```

```
```

```python
# 5.g.2
pelo_sql.explain()

```

```
```

Os dois planos físicos são **iguais**, linha a linha. Só mudam os sufixos numéricos das colunas (`uf#4` e `uf#58`, por exemplo). Não importa se você escreve em Python ou em SQL: as duas entradas passam pelo **Catalyst**, o otimizador do Spark SQL, que as transforma no mesmo plano. Para ver todas as etapas, peça o plano estendido:

```python
# 5.g.3
pelo_sql.explain(True)

```

```
```

![O caminho de uma consulta no Catalyst, da esquerda para a direita. Duas entradas, uma consulta SQL e um DataFrame da API, viram o mesmo plano lógico não resolvido. A análise, usando o catálogo, resolve nomes e tipos e produz o plano lógico analisado. A otimização aplica regras, como empurrar filtros e podar colunas, e produz o plano lógico otimizado. O planejamento físico escolhe as estratégias e produz o plano físico, que é executado sobre RDDs](diagramas/05a-catalyst-plano.svg)

| Etapa no `explain(True)` | O que acontece |
|---|---|
| `Parsed Logical Plan` | a consulta como foi escrita, com nomes ainda não conferidos (`'pedidos`) |
| `Analyzed Logical Plan` | nomes e tipos resolvidos contra o catálogo: `uf` é uma `string` da view `pedidos` |
| `Optimized Logical Plan` | reescrito pelas regras do Catalyst: só as colunas necessárias são lidas |
| `Physical Plan` | como executar: agregação parcial, troca de dados entre partições (`Exchange`) e agregação final |

A aba **SQL / DataFrame** da Spark UI mostra o mesmo plano físico desenhado como um grafo, com o número de linhas que passou por cada etapa. Abra a última consulta executada nela:

![Captura da aba SQL / DataFrame da Spark UI com o grafo de uma consulta de faturamento por estado: de cima para baixo, Scan csv com 60.096 linhas lidas, HashAggregate parcial, Exchange, que troca as linhas entre partições, e HashAggregate final, com 20 linhas de saída, uma por estado](images/05g-spark-ui-sql.png)

### 5.h. O que você deve conseguir explicar

1. Como `groupBy` e `agg` trabalham juntos.
2. Duas formas de escrever a condição de um join, e quando usar cada uma.
3. A regra de desconto que os dados revelaram, e como você a encontrou.
4. O que é uma view temporária, e quanto tempo ela dura.
5. Por que a consulta pela API e a consulta em SQL têm o mesmo plano físico.

**→ Parte 3.** Você já sabe pedir ao Spark o que quer. Agora, vai ver como ele executa.

---

# Parte 3 — Por dentro e para fora do shell

## 6. Por dentro da execução

> Esta seção usa `pedidos` (3.c.1), `esquema_pedidos` (3.c.1) e `F` (4.a.1).

### 6.a. Quantas partições?

Os pedidos estão em 25 arquivos. Em quantas partições o Spark os dividiu?

```python
# 6.a.1
pedidos.rdd.getNumPartitions()

```

```
```

**Duas**, e não 25. A função `spark_partition_id` mostra quantas linhas caíram em cada uma:

```python
# 6.a.2
pedidos.groupBy(F.spark_partition_id().alias("particao")).count().show()

```

```
```

Ao ler arquivos, o Spark não cria uma partição por arquivo: ele **empacota** arquivos pequenos em partições, mirando em uma partição por núcleo. Duas configurações governam esse cálculo:

```python
# 6.a.3
print(spark.conf.get("spark.sql.files.maxPartitionBytes"))
print(spark.conf.get("spark.sql.files.openCostInBytes"))

```

```
```

Cada partição recebe no máximo 128 MB, e cada arquivo "custa" 4 MB a mais, para desestimular partições com arquivos demais. Mas o Spark também divide o total pelo número de núcleos, para ocupar todos. Com 2 MB de pedidos e 2 núcleos, o resultado são 2 partições. Num cluster com 100 núcleos, os mesmos arquivos virariam mais partições.

> **Atenção!** Um arquivo **gzip** não pode ser dividido: ele é descompactado do começo ao fim, por uma tarefa só. Um CSV de 10 GB compactado com gzip vira uma partição de 10 GB. Por isso os data lakes preferem formatos divisíveis, como o Parquet (seção 7).

### 6.b. Fabricando volume

Com 2 partições e 60 mil linhas, cada job termina em um instante, e não há muito o que observar. Multiplique os pedidos por cem: cada pedido vira cem cópias, com um sufixo no identificador para que continuem distintas.

```python
# 6.b.1
copias = spark.range(100).withColumnRenamed("id", "copia")
x100 = (
    pedidos.crossJoin(copias)
    .withColumn("id_pedido", F.concat_ws("-", "id_pedido", F.col("copia").cast("string")))
    .drop("copia")
)
x100.count()

```

```
```

Seis milhões de pedidos. Grave-os como CSV **sem compressão**, para que o Spark possa dividir os arquivos ao lê-los de volta. Leva cerca de um minuto. Enquanto isso, acompanhe na aba **Jobs** da Spark UI: a barra de tasks avança.

```python
# 6.b.2
x100.write.mode("overwrite").csv("dados/pedidos_x100", sep=";", header=True)

```

```
```

A linha que aparece e some durante a gravação é a **barra de progresso** do Spark: `[Stage 25:> (0 + 2) / 2]` quer dizer stage 25, nenhuma task concluída, 2 em execução, 2 no total. No segundo terminal, veja o resultado:

```sh
# 6.b.3
du -sh dados/pedidos_x100
ls -lh dados/pedidos_x100

```

```
```

Um arquivo por partição de `x100`: cada task gravou o seu pedaço. O `_SUCCESS`, vazio, é a marca de que o job terminou sem erros. Leia de volta:

```python
# 6.b.4
pedidos_x100 = spark.read.csv("dados/pedidos_x100", sep=";", header=True, schema=esquema_pedidos)
pedidos_x100.rdd.getNumPartitions()

```

```
```

Agora são **mais partições do que arquivos**: sem compressão, o Spark dividiu cada arquivo grande em pedaços de até 128 MB.

### 6.c. Job, stage, task

Execute uma agregação sobre os seis milhões de pedidos:

```python
# 6.c.1
pedidos_x100.groupBy("uf").count().orderBy(F.desc("count")).show(5)

```

```
```

Na Spark UI, abra a aba **Jobs** e clique no job mais recente que tem dois stages, um deles com o número de tasks igual ao de partições de `pedidos_x100`. A página do job mostra o **DAG**, o grafo dos stages:

![Captura da página de detalhes de um job na Spark UI, com o DAG Visualization: dois stages lado a lado, ligados por uma seta. O primeiro lê o CSV e faz a agregação parcial; o segundo começa com a troca de dados entre partições e faz a agregação final. Abaixo, a tabela de stages completados, com o número de tasks de cada um](images/06c-spark-ui-job-dag.png)

Clique no stage que leu o CSV. A **Event Timeline** mostra cada task como uma barra horizontal, numa linha por núcleo:

![Captura da página de um stage na Spark UI, com a Event Timeline: as tasks aparecem como barras horizontais distribuídas em duas linhas, uma por núcleo do executor, as de cada linha uma depois da outra, porque só há dois núcleos para mais tasks do que isso. Abaixo, a tabela de métricas resumidas das tasks, com duração, linhas lidas e dados de shuffle gravados](images/06c-spark-ui-stage-tasks.png)

Com 2 núcleos e mais tasks do que isso, o Spark executa 2 tasks por vez, em rodadas: quando uma termina, a próxima começa no núcleo que ficou livre. É o paralelismo limitado pelos núcleos, da seção 1.e, acontecendo na sua frente.

A hierarquia completa:

![Diagrama da hierarquia de execução. Uma ação, como show, dispara um job. O job é dividido em stages nas fronteiras de shuffle: o stage 1 lê as partições do CSV e faz a agregação parcial, uma task por partição; o stage 2 lê os dados trocados no shuffle e faz a agregação final. Cada task processa uma partição num núcleo de um executor](diagramas/06a-job-stage-task.svg)

| Termo | O que é | Quantos |
|---|---|---|
| **Job** | o trabalho disparado por uma ação | um por ação (às vezes mais, veja abaixo) |
| **Stage** | um trecho do job que roda sem trocar dados entre partições | um a mais a cada shuffle |
| **Task** | o trabalho de um stage sobre **uma** partição | uma por partição do stage |

> **Atenção!** Uma única ação pode aparecer como **mais de um job** na Spark UI. Com a *Adaptive Query Execution* (AQE), ligada por padrão desde o Spark 3.2, o Spark executa o primeiro stage, observa o tamanho real dos dados e só então planeja o seguinte. Cada pedaço executado aparece como um job. O AQE fica para o laboratório *advanced*; aqui, basta saber que ele existe.

### 6.d. O shuffle

Por que o job foi dividido em dois stages? Para contar os pedidos por UF, todas as linhas de SP precisam chegar à mesma task, mas elas estão espalhadas por todas as partições. O Spark resolve em duas etapas:

1. Cada task do primeiro stage conta as UFs da **sua** partição (agregação parcial) e grava o resultado, separado por UF, em arquivos locais.
2. Cada task do segundo stage busca, de todas as tasks anteriores, as contagens das UFs que lhe cabem, e soma (agregação final).

Essa redistribuição dos dados por chave é o **shuffle**. Ele exige que o primeiro stage termine inteiro antes do segundo começar, e por isso marca a fronteira entre stages.

![Diagrama do shuffle. Em cima, três partições de entrada, cada uma com pedidos de várias UFs misturadas, que passam por uma agregação parcial. No meio, a troca: as contagens de cada UF são enviadas para a partição responsável por ela, com setas cruzando de todas as partições de entrada para todas as de saída. Embaixo, as partições de saída, cada uma com UFs distintas, que passam pela agregação final](diagramas/06b-shuffle.svg)

O plano mostra o shuffle como um `Exchange`:

```python
# 6.d.1
pedidos_x100.groupBy("uf").count().explain()

```

```
```

`Exchange hashpartitioning(uf, 200)`: as linhas são redistribuídas por UF em **200** partições. Esse número vem de uma configuração:

```python
# 6.d.2
spark.conf.get("spark.sql.shuffle.partitions")

```

```
```

São 200 partições para 20 UFs, quase todas vazias. Na prática, o AQE percebe isso e junta as partições pequenas antes de executar o segundo stage (o `AdaptiveSparkPlan` no topo do plano). Na Spark UI, confira quantas tasks o segundo stage teve de fato.

O shuffle é a operação mais cara de quase todo job: os dados são gravados em disco, transferidos pela rede e lidos de volta. `groupBy`, `join`, `orderBy` e `distinct` provocam shuffle; `select`, `filter` e `withColumn`, não.

### 6.e. Mudando o número de partições

Você também pode mudar o número de partições de um DataFrame:

```python
# 6.e.1
print(pedidos_x100.repartition(8).rdd.getNumPartitions())
print(pedidos_x100.coalesce(1).rdd.getNumPartitions())

```

```
```

| | `repartition(n)` | `coalesce(n)` |
|---|---|---|
| O que faz | redistribui todas as linhas em `n` partições equilibradas | junta partições existentes, sem redistribuir |
| Shuffle | sim | não |
| Aumenta partições | sim | não, só diminui |
| Uso típico | equilibrar dados antes de um processamento pesado | gravar menos arquivos no fim de um job |

### 6.f. O que você deve conseguir explicar

1. Por que 25 arquivos de pedidos viraram 2 partições, e 6 milhões de pedidos em poucos arquivos viraram mais.
2. Por que um arquivo gzip vira uma partição só.
3. A diferença entre job, stage e task, e onde ver cada um na Spark UI.
4. O que é um shuffle, quais operações o provocam e por que ele separa stages.
5. Quando usar `repartition` e quando usar `coalesce`.

---

## 7. Gravando resultados

> Esta seção usa `vendas` (5.c.1), `pedidos_x100` (6.b.4) e `F` (4.a.1).

### 7.a. Parquet

Até aqui, os resultados só existiram na tela. Para guardá-los, use o **DataFrameWriter**, `df.write`, o espelho do reader. O formato preferido dos data lakes é o **Parquet**: colunar, compactado, com o schema gravado dentro do arquivo.

```python
# 7.a.1
vendas.write.parquet("saida/vendas")

```

No segundo terminal:

```sh
# 7.a.2
ls -lh saida/vendas

```

```
```

Como no CSV da seção 6.b, o Spark gravou uma **pasta**, com um arquivo por partição e o marcador `_SUCCESS`. Para o Spark, a pasta é a tabela: para lê-la, você aponta para a pasta, não para os arquivos.

### 7.b. Modos de gravação

Grave de novo no mesmo lugar:

```python
# 7.b.1
vendas.write.parquet("saida/vendas")

```

```
```

Por padrão, o Spark se recusa a gravar sobre dados que já existem. O comportamento é escolhido com `mode`:

| Modo | Se o destino já existe |
|---|---|
| `errorifexists` (padrão) | falha, como acima |
| `overwrite` | apaga o conteúdo anterior e grava o novo |
| `append` | acrescenta arquivos novos aos que já estão lá |
| `ignore` | não faz nada, sem erro |

```python
# 7.b.2
vendas.write.mode("overwrite").parquet("saida/vendas")

```

> **Atenção!** O `append` não verifica duplicidade: executar duas vezes o mesmo job com `append` grava os dados duas vezes. Garantir que um job possa ser repetido sem duplicar dados é um dos temas do laboratório *advanced*.

### 7.c. Particionando no disco: `partitionBy`

A maioria das consultas sobre vendas filtra por período. `partitionBy` organiza os arquivos em **subpastas**, uma por valor das colunas escolhidas:

```python
# 7.c.1
(
    vendas.withColumn("ano", F.year("data_criacao"))
    .withColumn("mes", F.month("data_criacao"))
    .write.mode("overwrite")
    .partitionBy("ano", "mes")
    .parquet("saida/vendas_por_mes")
)

```

```sh
# 7.c.2
ls saida/vendas_por_mes
ls saida/vendas_por_mes/ano=2025

```

```
```

![À esquerda, um DataFrame de vendas com as colunas ano e mês. À direita, a árvore de pastas que o partitionBy grava: saida/vendas_por_mes, com uma pasta por ano (ano=2024, ano=2025, ano=2026) e, dentro de cada uma, uma pasta por mês (mes=1 a mes=12), cada uma com os seus arquivos Parquet. Uma consulta que filtra ano 2025 e mês 11 aparece lendo só a pasta mes=11 de ano=2025, com as demais esmaecidas e marcadas como puladas](diagramas/07a-parquet-particionado.svg)

> Não confunda: as **partições do DataFrame** (seção 6) são pedaços de dados na memória, processados por tasks; as **partições do `partitionBy`** são pastas no disco, criadas a partir dos valores de colunas. O nome é o mesmo, e as duas servem para dividir o trabalho, mas em lugares diferentes.

### 7.d. Lendo de volta, só o que interessa

Leia a pasta particionada. Repare que não é preciso informar nenhuma opção, nem o schema:

```python
# 7.d.1
vendas_pq = spark.read.parquet("saida/vendas_por_mes")
vendas_pq.printSchema()

```

```
```

Os tipos vieram do próprio arquivo — `timestamp`, `double`, a struct `avaliacao_fraude` —, e `ano` e `mes` foram reconstruídos a partir dos **nomes das pastas**. Agora filtre a Black Friday de 2025:

```python
# 7.d.2
black_friday = vendas_pq.filter((F.col("ano") == 2025) & (F.col("mes") == 11))
black_friday.count()

```

```
```

```python
# 7.d.3
black_friday.explain()

```

```
```

Procure `PartitionFilters` no `FileScan parquet`: o filtro foi aplicado **às pastas**, antes de abrir qualquer arquivo. Das 25 pastas de mês, o Spark leu uma. Isso se chama *partition pruning*, a poda de partições.

### 7.e. CSV × Parquet

Grave os 6 milhões de pedidos também em Parquet:

```python
# 7.e.1
pedidos_x100.write.mode("overwrite").parquet("saida/pedidos_x100_parquet")

```

```sh
# 7.e.2
du -sh dados/pedidos_x100 saida/pedidos_x100_parquet

```

```
```

Os mesmos dados ocupam uma fração do espaço, porque o Parquet guarda cada coluna junta e a comprime: uma coluna de UFs, com 20 valores possíveis, se comprime muito melhor que linhas de CSV. Agora compare o tempo de uma soma sobre uma coluna, primeiro no CSV:

```python
# 7.e.3
%time pedidos_x100.agg(F.sum("valor_unitario")).collect()

```

```
```

E no Parquet:

```python
# 7.e.4
x100_pq = spark.read.parquet("saida/pedidos_x100_parquet")
%time x100_pq.agg(F.sum("valor_unitario")).collect()

```

```
```

O mesmo resultado, em uma fração do tempo. No CSV, o Spark precisa ler e interpretar cada linha inteira, caractere por caractere, para extrair uma coluna. No Parquet, ele lê só a coluna `valor_unitario`, já no tipo certo.

| | CSV | Parquet |
|---|---|---|
| Organização | por linha, texto | por coluna, binário |
| Schema | não tem; inferido ou declarado na leitura | gravado no arquivo |
| Compressão | opcional, do arquivo inteiro (gzip não é divisível) | por coluna, sempre divisível |
| Ler uma coluna | lê todas | lê só ela |
| Bom para | troca de dados com pessoas e sistemas legados | análise e data lakes |

### 7.f. O que você deve conseguir explicar

1. Por que o Spark grava uma pasta, e não um arquivo.
2. O que acontece ao gravar de novo no mesmo destino, e os quatro modos de gravação.
3. A diferença entre as partições de um DataFrame e as partições de `partitionBy`.
4. O que é *partition pruning*, e onde vê-lo no plano.
5. Por que o Parquet ocupa menos espaço e responde mais rápido que o CSV.

---

## 8. Do local ao cluster

### 8.a. O cluster standalone

Até aqui, o driver e o executor viveram no mesmo processo, o `pyspark`. Num cluster, eles se separam. O Spark traz o próprio gerenciador de cluster, o **standalone**, com dois tipos de processo:

- o **master**, que conhece os recursos do cluster e os distribui entre as aplicações;
- os **workers**, um por máquina, que oferecem núcleos e memória ao master e, quando uma aplicação recebe recursos, iniciam os **executores** dela.

Neste laboratório, você sobe um master e **dois workers**, cada um com 1 núcleo e 1 GB, todos no mesmo container. Numa empresa, cada worker estaria numa máquina diferente; o Spark, o código e a Spark UI seriam os mesmos.

![Diagrama do cluster deste laboratório, dentro do container spark-lab. O shell pyspark é o driver e se conecta ao master, em spark://localhost:7077, com interface web na porta 8081. O master gerencia dois workers, worker 1 e worker 2, cada um com 1 núcleo e 1 GB. Cada worker inicia um executor da aplicação, que recebe tasks do driver. As interfaces do driver (4040) e do master (8081) chegam ao navegador pelo proxy do code-server, na porta 8080](diagramas/08a-cluster-standalone.svg)

### 8.b. Subindo o master e os workers

Feche o `pyspark`: a próxima sessão vai se conectar ao cluster.

```python
# 8.b.1
exit()

```

No terminal, inicie o master:

```sh
# 8.b.2
start-master.sh

```

```
```

Os scripts de `$SPARK_HOME/sbin` iniciam os processos em segundo plano e gravam o log de cada um em `/var/log/spark`. Agora, os workers, informando o endereço do master:

```sh
# 8.b.3
start-worker.sh spark://localhost:7077

```

```
```

Dois workers, porque a configuração do ambiente (`SPARK_WORKER_INSTANCES=2`, em `$SPARK_HOME/conf/spark-env.sh`) pede dois por máquina. Abra a interface do master:

`http://<IP-PUBLICO>:8080/proxy/8081/`

![Captura da interface web do master do Spark standalone, com o endereço spark://localhost:7077, o status ALIVE e a tabela Workers com duas linhas, cada uma com um worker no estado ALIVE, 1 núcleo e 1024 MiB de memória. As tabelas de aplicações em execução e concluídas ainda estão vazias](images/08b-spark-master.png)

### 8.c. O shell no cluster

Abra o `pyspark` de novo, agora apontando para o master:

```sh
# 8.c.1
pyspark --master spark://localhost:7077

```

```
```

O banner mostra `master = spark://localhost:7077`, e o identificador da aplicação agora começa com `app-`, atribuído pelo master. Na interface do master, `PySparkShell` aparece em **Running Applications**.

```python
# 8.c.2
print(sc.master)
print(sc.defaultParallelism)

```

```
```

Ainda 2 tarefas ao mesmo tempo, mas por outro motivo: agora são 2 executores com 1 núcleo cada, em processos separados do driver.

### 8.d. Os executores

A sessão é nova: as variáveis da anterior se perderam. Leia de novo os pedidos multiplicados e repita a agregação da seção 6.c:

```python
# 8.d.1
from pyspark.sql import functions as F
esquema_pedidos = """
    id_pedido STRING, produto STRING, valor_unitario DOUBLE, quantidade INT,
    data_criacao TIMESTAMP, uf STRING, id_cliente INT
"""
pedidos_x100 = spark.read.csv("dados/pedidos_x100", sep=";", header=True, schema=esquema_pedidos)
pedidos_x100.groupBy("uf").count().orderBy(F.desc("count")).show(5)

```

```
```

O mesmo resultado da seção 6.c, com o mesmo código. Abra a aba **Executors** da Spark UI (`http://<IP-PUBLICO>:8080/proxy/4040/executors/`):

![Captura da aba Executors da Spark UI com três linhas: o driver, sem núcleos para tasks, e os executores 0 e 1, cada um com 1 núcleo, no endereço 127.0.0.1, com o número de tasks concluídas por cada um. O total de tasks está dividido entre os dois executores](images/08d-spark-ui-executors.png)

O **driver** não executa tasks: ele planeja e distribui. As tasks foram divididas entre os executores `0` e `1`, um em cada worker. Na página do stage, a coluna **Executor ID** da tabela de tasks mostra onde cada task rodou.

| | Modo local (`local[*]`) | Cluster standalone |
|---|---|---|
| Processos | um: o driver, com o executor dentro | driver, master, workers e um executor por worker |
| Paralelismo | uma thread por núcleo da máquina | a soma dos núcleos dos executores |
| Identificador da aplicação | `local-...` | `app-...`, atribuído pelo master |
| Se um executor cai | a aplicação cai junto | o master pode substituí-lo, e as tasks perdidas são refeitas |
| Uso | desenvolvimento, testes, dados pequenos | produção, dados grandes |

### 8.e. O que você deve conseguir explicar

1. O papel do master e dos workers, e a diferença entre um worker e um executor.
2. O que mudou no banner do `pyspark` ao se conectar ao cluster.
3. Por que o driver não aparece executando tasks na aba Executors.
4. Por que o mesmo código funcionou no modo local e no cluster.

---

## 9. Do shell ao `spark-submit`

### 9.a. Um programa Spark

O shell é ótimo para explorar, mas um pipeline de dados roda sem ninguém olhando: agendado, num servidor, pelo Airflow ou pelo Glue. Para isso, o código vai para um **script**, executado com o `spark-submit`. Feche o `pyspark`:

```python
# 9.a.1
exit()

```

No terminal, crie o script do faturamento mensal da infobarshop, contando só os pagamentos aprovados:

```sh
# 9.a.2
mkdir -p jobs
cat > jobs/faturamento.py <<'EOF'
"""Faturamento mensal da infobarshop: pedidos com pagamento aprovado."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ESQUEMA_PEDIDOS = """
    id_pedido STRING, produto STRING, valor_unitario DOUBLE, quantidade INT,
    data_criacao TIMESTAMP, uf STRING, id_cliente INT
"""

spark = SparkSession.builder.appName("faturamento-infobarshop").getOrCreate()

pedidos = spark.read.csv("dados/pedidos", sep=";", header=True, schema=ESQUEMA_PEDIDOS)
pagamentos = spark.read.json("dados/pagamentos")

faturamento = (
    pedidos.join(pagamentos, on="id_pedido")
    .filter(F.col("status"))
    .groupBy(F.date_format("data_criacao", "yyyy-MM").alias("mes"))
    .agg(
        F.count("*").alias("pedidos"),
        F.sum("valor_pagamento").cast("decimal(14,2)").alias("faturamento"),
    )
    .orderBy("mes")
)

faturamento.write.mode("overwrite").parquet("saida/faturamento_mensal")

sc = spark.sparkContext
print(f"Aplicação {sc.applicationId} no master {sc.master}")
faturamento.show(3)

spark.stop()
EOF

```

Compare com o que você fez no shell. Duas diferenças:

- No shell, `spark` já existia. No script, **você** cria a sessão, com `SparkSession.builder`, e dá um nome à aplicação (`appName`), que aparece na Spark UI e no master.
- No fim, `spark.stop()` encerra a aplicação e libera os recursos.

### 9.b. Executando localmente

```sh
# 9.b.1
spark-submit jobs/faturamento.py

```

```
```

Sem `--master`, o `spark-submit` usou o modo local. O programa leu os dados, gravou o resultado em `saida/faturamento_mensal` e terminou.

### 9.c. Executando no cluster

O mesmo script, sem mudar uma linha, no cluster da seção 8:

```sh
# 9.c.1
spark-submit --master spark://localhost:7077 jobs/faturamento.py

```

```
```

Na interface do master (`/proxy/8081/`), `faturamento-infobarshop` aparece em **Completed Applications**. O master não é a única opção que o `spark-submit` aceita. Algumas das mais usadas:

| Opção | Para quê |
|---|---|
| `--master` | onde rodar: `local[*]`, `spark://host:7077`, `yarn`, `k8s://...` |
| `--name` | o nome da aplicação (sobrepõe o `appName` do código) |
| `--conf chave=valor` | qualquer configuração do Spark, como `spark.sql.shuffle.partitions=8` |
| `--executor-memory`, `--executor-cores` | o tamanho de cada executor |
| `--py-files` | módulos Python extras, enviados aos executores |

### 9.d. O History Server

Quando uma aplicação termina, a Spark UI dela desaparece junto. Para investigar um job que rodou de madrugada, o Spark grava os **eventos** de cada aplicação em disco, e o **History Server** os lê e remonta a interface. Neste ambiente, ele sobe com o container:

`http://<IP-PUBLICO>:8080/proxy/18080/`

![Captura da página inicial do Spark History Server com a lista de aplicações concluídas: as duas execuções de faturamento-infobarshop, uma local e outra no cluster, e as sessões PySparkShell dos shells abertos no laboratório, cada uma com o identificador, o nome, os horários de início e fim, a duração e o usuário barbosa](images/09d-history-server.png)

Todas as aplicações deste laboratório estão lá, inclusive os shells. Clique em uma delas: é a mesma Spark UI que você usou, com Jobs, Stages e SQL, só que de uma aplicação que já terminou. No terminal, os arquivos de eventos:

```sh
# 9.d.1
ls /var/lib/spark/eventos

```

```
```

### 9.e. Desligando o cluster

```sh
# 9.e.1
stop-worker.sh
stop-master.sh

```

```
```

### 9.f. Próximo passo

O `jobs/faturamento.py` é um script monolítico: leitura, regra de negócio e gravação, tudo num arquivo só, sem testes. Para um pipeline de produção, esse código precisa de estrutura — configuração separada, funções testáveis, tratamento de erros, empacotamento. É exatamente o ponto de partida do laboratório [pyspark-poo](https://github.com/labzinho/pyspark-poo).

### 9.g. O que você deve conseguir explicar

1. As duas diferenças entre o código no shell e o código num script.
2. Como o mesmo script rodou no modo local e no cluster.
3. Por que a Spark UI some quando a aplicação termina, e onde reencontrá-la.
4. Três opções do `spark-submit` e para que servem.

---

## 10. Desafio

A diretoria da infobarshop quer entender a **fraude**: em quais formas de pagamento e em quais estados ela se concentra, e quanto dinheiro ela representa.

### 10.a. O que entregar

Escreva um script, `jobs/fraude.py`, e execute-o com `spark-submit`. Ele deve juntar pedidos e pagamentos e gravar, em Parquet, duas tabelas:

1. **`saida/desafio/fraude_por_forma`**: uma linha por forma de pagamento, com as colunas
   - `forma_pagamento`;
   - `pagamentos`: o total de pagamentos;
   - `recusados`: os pagamentos com `status` falso;
   - `fraudes`: os pagamentos com `avaliacao_fraude.fraude` verdadeiro;
   - `pct_fraude`: `fraudes` sobre `pagamentos`, em porcentagem, com 2 casas decimais;
   - `valor_fraudes`: a soma de `valor_pagamento` das fraudes, como `decimal(14,2)`.
2. **`saida/desafio/fraude_por_uf`**: as mesmas colunas, por `uf` do pedido em vez de forma de pagamento.

Dicas: `F.when(condição, 1).otherwise(0)` transforma uma condição em número, que pode ser somado; o campo de uma struct é acessado com ponto, como em `"avaliacao_fraude.fraude"`. Use o `pyspark` para testar cada passo antes de levá-lo ao script.

### 10.b. Uma solução possível

Tente primeiro. Depois, compare com esta:

<details>
<summary>Ver a solução</summary>

```sh
# 10.b.1
cat > jobs/fraude.py <<'EOF'
"""Fraude nos pagamentos da infobarshop, por forma de pagamento e por UF."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ESQUEMA_PEDIDOS = """
    id_pedido STRING, produto STRING, valor_unitario DOUBLE, quantidade INT,
    data_criacao TIMESTAMP, uf STRING, id_cliente INT
"""

spark = SparkSession.builder.appName("fraude-infobarshop").getOrCreate()

pedidos = spark.read.csv("dados/pedidos", sep=";", header=True, schema=ESQUEMA_PEDIDOS)
pagamentos = spark.read.json("dados/pagamentos")
vendas = pedidos.join(pagamentos, on="id_pedido")

eh_fraude = F.col("avaliacao_fraude.fraude")
metricas = [
    F.count("*").alias("pagamentos"),
    F.sum(F.when(~F.col("status"), 1).otherwise(0)).alias("recusados"),
    F.sum(F.when(eh_fraude, 1).otherwise(0)).alias("fraudes"),
    F.sum(F.when(eh_fraude, F.col("valor_pagamento"))).cast("decimal(14,2)").alias("valor_fraudes"),
]


def resumo(chave):
    return (
        vendas.groupBy(chave)
        .agg(*metricas)
        .withColumn("pct_fraude", F.round(F.col("fraudes") / F.col("pagamentos") * 100, 2))
        .select(chave, "pagamentos", "recusados", "fraudes", "pct_fraude", "valor_fraudes")
    )


resumo("forma_pagamento").write.mode("overwrite").parquet("saida/desafio/fraude_por_forma")
resumo("uf").write.mode("overwrite").parquet("saida/desafio/fraude_por_uf")

spark.stop()
EOF
spark-submit jobs/fraude.py

```

</details>

### 10.c. Para conferir

Abra o `pyspark` e leia o que o seu script gravou:

```sh
# 10.c.1
pyspark

```

```python
# 10.c.2
spark.read.parquet("saida/desafio/fraude_por_forma").orderBy("forma_pagamento").show()

```

```
```

```python
# 10.c.3
spark.read.parquet("saida/desafio/fraude_por_uf").orderBy("pct_fraude", ascending=False).show(5)

```

```
```

Os números devem bater exatamente. Se não baterem, confira se o join não perdeu linhas (`pagamentos` deve somar 60.096) e se as fraudes foram contadas pela struct, e não pelo `status`.

Depois de conferir, feche o shell:

```python
# 10.c.4
exit()

```

Para ir além: grave também uma tabela por **produto**. Algum produto concentra mais fraude que os outros?

---

## Referências

### Documentação

| Fonte | Seções |
|---|---|
| [Spark SQL, DataFrames and Datasets Guide](https://spark.apache.org/docs/latest/sql-programming-guide.html) | 2 a 7 |
| [API do PySpark](https://spark.apache.org/docs/latest/api/python/reference/index.html) | 2 a 7 |
| [Data Sources: CSV, JSON, Parquet](https://spark.apache.org/docs/latest/sql-data-sources.html) | 3, 7 |
| [Built-in Functions](https://spark.apache.org/docs/latest/api/sql/index.html) | 4, 5 |
| [Monitoring and Instrumentation (Spark UI e History Server)](https://spark.apache.org/docs/latest/monitoring.html) | 2.d, 6, 9.d |
| [Performance Tuning: partições e AQE](https://spark.apache.org/docs/latest/sql-performance-tuning.html) | 6 |
| [Cluster Mode Overview](https://spark.apache.org/docs/latest/cluster-overview.html) | 1.e, 8 |
| [Spark Standalone Mode](https://spark.apache.org/docs/latest/spark-standalone.html) | 8 |
| [Submitting Applications](https://spark.apache.org/docs/latest/submitting-applications.html) | 9 |

### Artigos de base

| Fonte | Seções |
|---|---|
| M. Zaharia et al. [*Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing*](https://www.usenix.org/conference/nsdi12/technical-sessions/presentation/zaharia). NSDI 2012. | 1, 2.e |
| M. Armbrust et al. [*Spark SQL: Relational Data Processing in Spark*](https://dl.acm.org/doi/10.1145/2723372.2742797). SIGMOD 2015. | 4.d, 5.g |
| J. Dean e S. Ghemawat. [*MapReduce: Simplified Data Processing on Large Clusters*](https://research.google/pubs/mapreduce-simplified-data-processing-on-large-clusters/). OSDI 2004. | 1.a |

### Para ir além

| Fonte | Seções |
|---|---|
| [Amazon EMR](https://aws.amazon.com/emr/), [AWS Glue](https://aws.amazon.com/glue/) e [Databricks](https://www.databricks.com/): o Spark como serviço gerenciado. | 1.d |
| [pyspark-poo](https://github.com/labzinho/pyspark-poo): estruturando um projeto PySpark. | 9.f |
| [duckdb-embedded-demo](https://github.com/labzinho/duckdb-embedded-demo): análise de dados numa máquina só. | 1.b |

---

## A. Encerrando o ambiente

Ao fim de cada aula, pare a instância: no Console AWS (`us-east-1`), **EC2** > **Instances**, selecione a sua instância **`lab-spark-intro-<data e hora>`** e clique em **Instance state** > **Stop instance**. Os arquivos são preservados, e na próxima aula basta seguir [Retomando o laboratório](#retomando-o-laboratório).

Quando o laboratório tiver terminado de vez, use **Instance state** > **Terminate instance**. Isso apaga a instância e o disco; não há o que preservar.

## B. Troubleshooting

Antes de qualquer coisa, rode a verificação — ela costuma responder sozinha:

<!-- executor: pular -->
```sh
curl -sS https://raw.githubusercontent.com/labzinho/spark-intro-demo/main/scripts/check.sh | bash

```

### A página `http://<IP-PUBLICO>:8080` não abre

Logo após o `launch-lab.sh`, a instância ainda está instalando o Docker e baixando a imagem: aguarde de 3 a 5 minutos e atualize o navegador. Depois de religar a instância, confira se está usando o **novo** IP público — ele muda a cada reinício.

### A Spark UI não abre, ou abre uma página em branco

- Use o endereço completo, com `/jobs/` no fim: `http://<IP-PUBLICO>:8080/proxy/4040/jobs/`.
- A Spark UI só existe enquanto houver um `pyspark` ou um `spark-submit` em execução. Para ver uma aplicação que já terminou, use o History Server (`/proxy/18080/`).
- Se houver **dois** `pyspark` abertos (em dois terminais), o segundo não consegue a porta 4040 e usa a 4041, com links quebrados pelo proxy. O banner avisa: `Service 'SparkUI' could not bind on port 4040`. Feche os shells extras com `exit()`.

### Os links para os workers, na interface do master, não abrem

As interfaces web dos workers não são publicadas neste ambiente. Use a interface do master (`/proxy/8081/`) para ver os workers e a aba **Executors** da Spark UI para ver os executores. O mesmo vale para o link **Application Detail UI** do master: abra a Spark UI pelo endereço `/proxy/4040/jobs/`.

### `NameError: name 'pedidos' is not defined`

As variáveis vivem dentro do `pyspark`. Se você fechou o shell, ou ele foi reiniciado, elas se perderam. Cada seção diz, no início, de quais blocos ela depende: execute-os de novo.

### `[PATH_NOT_FOUND] Path does not exist`

Ou o shell foi aberto fora da pasta do projeto, ou o arquivo ainda não foi criado. Os caminhos do roteiro são relativos a `/home/barbosa/project`: feche o shell, volte para a pasta e abra de novo.

<!-- executor: pular -->
```sh
cd ~/project
pyspark

```

Se faltarem os dados originais, confira a preparação do primeiro boot:

<!-- executor: pular -->
```sh
cat /var/log/lab/carga.log
preparar-dados

```

### `[PATH_ALREADY_EXISTS]` ao gravar

O destino já existe, e o modo padrão de gravação se recusa a sobrescrever (seção 7.b). Use `.mode("overwrite")`.

### O shell mostra `...` e não executa

O bloco colado termina dentro de um trecho indentado ou de parênteses abertos. Tecle **Enter** mais uma vez. Se continuar em `...`, falta fechar um parêntese: tecle **Ctrl+C** para descartar e cole o bloco de novo, inteiro.

### `Initial job has not accepted any resources`

O `pyspark` ou o `spark-submit` foi conectado a um master sem workers. Confira a interface do master e suba os workers (bloco 8.b.3). Se o cluster foi desligado (9.e), rode sem `--master` para usar o modo local.

### Os resultados não batem com o texto

Contagens, somas e número de partições devem bater exatamente; tempos e identificadores, não (veja [Convenções](#convenções)). O número de partições depende do número de núcleos: a instância do laboratório tem 2. Na execução local (Apêndice C), o `compose.yaml` limita o container a 2 CPUs pelo mesmo motivo.

### Recomeçar do zero

Apaga tudo o que você criou (pedidos multiplicados, Parquets e scripts) e repõe os dados originais:

<!-- executor: pular -->
```sh
cd ~/project
rm -rf dados/pedidos_x100 saida jobs
preparar-dados

```

## C. Execução local

Fora do horário de aula, é possível executar o mesmo ambiente em qualquer máquina com Docker. A imagem é publicada para `linux/amd64` e `linux/arm64` (inclusive Macs com Apple Silicon), e precisa de cerca de **8 GB de RAM** livres e **3 GB de disco** para os arquivos que você vai gerar.

Baixe o `compose.yaml` numa pasta vazia e inicialize o container:

<!-- executor: pular -->
```sh
mkdir spark-lab && cd spark-lab
curl -sSO https://raw.githubusercontent.com/labzinho/spark-intro-demo/main/compose.yaml
docker compose up -d

```

Abra `http://localhost:8080`. A Spark UI fica em `http://localhost:8080/proxy/4040/jobs/`, o master em `http://localhost:8080/proxy/8081/` e o History Server em `http://localhost:8080/proxy/18080/`.

> **Atenção!** O `compose.yaml` limita o container a **2 CPUs** e 8 GB, como a EC2 do laboratório, para que o número de partições e os planos batam com o roteiro. Se quiser ver o Spark usar mais núcleos, remova a linha `cpus: 2` e compare o resultado do bloco 6.a.1.

Os arquivos ficam dentro do container: `docker compose stop` preserva o trabalho; `docker compose down` apaga.
