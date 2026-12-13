# Hipóteses de imagem para a seção 6.a (Quantas partições?)

Rascunhos para escolher **uma** imagem (ou combinar duas) que explique como o Spark decide o número de partições ao ler arquivos, e o papel de `spark.sql.files.maxPartitionBytes` e `spark.sql.files.openCostInBytes`. Depois da escolha, a imagem vencedora ganha nome definitivo em `diagramas/` e esta pasta sai do repositório.

Os números vêm do laboratório: tamanhos reais dos 25 `.csv.gz` de pedidos e partições contadas com `spark.read.csv(...).rdd.getNumPartitions()` no container `spark-lab` (`local[2]` e `local[100]`). O empacotamento calculado (13 arquivos com 37.080 linhas, 12 com 23.016) bate com a saída do bloco 6.a.2.

## H1. O cálculo em quatro passos

Somar com o custo de abertura, dividir pelos núcleos, aplicar piso e teto, empacotar.

![H1: fluxo em quatro passos. Entrada: 25 arquivos csv.gz, 2 MB, 2 núcleos. Passo 1: 2 MB mais 25 vezes 4 MB dá 102 MB, por causa do openCostInBytes de 4 MB por arquivo. Passo 2: 102 MB divididos por 2 núcleos dão 51 MB. Passo 3: max de 4 MB e 51 MB, depois min de 128 MB e 51 MB, resultam em 51 MB; o piso é o openCostInBytes e o teto o maxPartitionBytes. Passo 4: empacotando os maiores primeiro até cerca de 51 MB, a partição 0 recebe 13 arquivos com 37.080 linhas e a partição 1 recebe 12 arquivos com 23.016 linhas. Resultado: 2 partições](h1-particoes-calculo.svg)

## H2. As partições em escala

Duas barras de 0 a 128 MB: cada arquivo é um traço escuro (os dados) seguido de um bloco claro (o custo de abertura). Mostra que o custo pesa mais que os dados. O traço escuro está exagerado: em escala, 80 KB teriam menos de 1 px.

![H2: duas barras horizontais numa escala de 0 a 128 MB. A partição 0 tem 13 segmentos e a partição 1 tem 12; cada segmento é um traço escuro fino, os dados do arquivo, seguido de um bloco claro de 4 MB, o custo de abertura. Uma linha tracejada verde marca a meta de 51 MB, 102 MB divididos por 2 núcleos, e uma linha tracejada roxa marca o teto de 128 MB do maxPartitionBytes. A nota diz que o custo de abertura, 100 MB, pesa mais que os 2 MB de dados, por isso o Spark agrupa arquivos pequenos](h2-particoes-empacotamento.svg)

## H3. Mesma regra, cenários diferentes

A fórmula numa linha e cinco cenários, cada um mostrando qual parte da fórmula decide: a divisão por núcleos, o piso (`openCostInBytes`), o teto (`maxPartitionBytes`) ou o gzip.

![H3: tabela com a fórmula tamanho da partição igual a min de maxPartitionBytes e max de openCostInBytes e total dividido por núcleos. Cinco cenários: 25 csv.gz pequenos com 2 núcleos, 51 MB, 2 partições, decide a divisão por núcleos; os mesmos arquivos com 100 núcleos, piso de 4 MB, 25 partições, decide o openCostInBytes; um CSV de 1 GB com 2 núcleos, teto de 128 MB, 8 partições, decide o maxPartitionBytes; o mesmo CSV com 100 núcleos, cerca de 10 MB, 100 partições, decide a divisão por núcleos; o mesmo 1 GB em gzip, 1 partição, porque gzip não se divide](h3-particoes-cenarios.svg)

## Fontes

As cenas estão em `diagramas/gerador/scenes/h*.mjs`. Para regerar:

```bash
cd diagramas
docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -v "$PWD":/work -w /work/gerador \
  mcr.microsoft.com/playwright:v1.65.2-noble \
  node export-all.mjs /work/hipoteses h1-particoes-calculo h2-particoes-empacotamento h3-particoes-cenarios
```
