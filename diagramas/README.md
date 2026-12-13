# Diagramas

Cada imagem do tutorial existe em dois formatos, com o mesmo nome:

- **`.svg`**: a imagem que aparece no README.
- **`.excalidraw`**: a cena editável. Abra em [excalidraw.com](https://excalidraw.com) (menu **Abrir**, ou arraste o arquivo para a página) para editar ou desenhar por cima durante a aula.

Paleta:

| Cor | Traço / fundo | Usada para |
|---|---|---|
| laranja | `#e8590c` / `#ffe8cc` | o Spark (núcleo, plano físico, shuffle) |
| azul | `#1971c2` / `#d0ebff` | o driver e as linguagens |
| verde | `#2f9e44` / `#d3f9d8` | executores, workers e o caminho lido |
| roxo | `#6741d9` / `#e5dbff` | o cluster manager e o master |
| ciano | `#0c8599` / `#c5f6fa` | armazenamento (arquivos, S3) |
| cinza | `#868e96` / `#f1f3f5` | o que não é usado ou foi pulado |
| amarelo-claro | `#fff9db` | notas |

Os textos usam o tom escuro de cada cor (por exemplo, `#9c3a06` no lugar do `#e8590c`), para manter o contraste sobre fundo claro. A cor nunca é a única pista: o que está destacado também leva um ✓, e o que foi pulado, um ✗ ou um rótulo.

## Legibilidade

O GitHub mostra o README numa coluna de cerca de 880 px e reduz as imagens mais largas. Por isso, todo SVG tem no máximo 1200 px de largura e nenhum texto abaixo de 20 px (cerca de 15 px na tela). O `export-all.mjs` confere as duas regras e falha se alguma for violada. Ele também grava em `gerador/prev/` uma prévia de cada diagrama a 880 px, para conferir antes do commit.

```bash
grep -o 'font-size="[0-9.]*' *.svg | sort -t'"' -k2 -n | head -1   # menor fonte
grep -o '<svg[^>]*width="[0-9.]*' *.svg | grep -o 'width="[0-9.]*'  # larguras
```

| Arquivo | Seção | Conteúdo |
|---|---|---|
| `01a-ecossistema-spark` | 1.a | linguagens, bibliotecas, o Spark Core, onde o Spark roda e onde lê e grava |
| `01b-driver-executores` | 1.e | driver, cluster manager e executores; tasks sobre partições |
| `01c-spark-na-arquitetura` | 1.d | fontes → data lake (bronze, prata, ouro) → consumo; EMR, Glue e Databricks |
| `01d-modelo-infobarshop` | 1.f | pedidos, pagamentos e clientes, e as chaves que os ligam |
| `04a-lazy-evaluation` | 4.c | transformações montam o plano; a ação o executa |
| `05a-catalyst-plano` | 5.g | SQL e DataFrame → planos lógicos → plano físico → execução |
| `06a-particoes-empacotamento` | 6.a | as duas partições dos pedidos em escala: o custo de abertura de 4 MB por arquivo pesa mais que os dados |
| `06b-particoes-cenarios` | 6.a | a fórmula do tamanho da partição em cinco cenários: quando decidem os núcleos, o piso, o teto ou o gzip |
| `06c-job-stage-task` | 6.c | uma ação, um job, dois stages separados pelo shuffle, uma task por partição |
| `06d-shuffle` | 6.d | agregação parcial, troca por chave e agregação final de um `groupBy` |
| `07a-parquet-particionado` | 7.c | as pastas `ano=`/`mes=` e a consulta que lê uma em 25 |
| `08a-cluster-standalone` | 8.a | o container do laboratório: driver, master, dois workers e o proxy do code-server |

## Gerador

As cenas são geradas por código, em [`gerador/`](gerador/): uma cena por arquivo em `gerador/scenes/`, montada com a API de skeleton do Excalidraw e exportada pelo próprio Excalidraw num Chromium headless (Playwright). O Excalidraw vem do npm e é empacotado localmente com o esbuild, sem CDN.

```bash
cd diagramas/gerador && npm install
node export-all.mjs "$PWD/.."                          # todos
node export-all.mjs "$PWD/.." 06d-shuffle              # só um
```

Sem Node na máquina, o mesmo pela imagem oficial do Playwright:

```bash
cd diagramas
docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -v "$PWD":/work -w /work/gerador \
  mcr.microsoft.com/playwright:v1.65.2-noble \
  bash -c 'npm install --no-audit --no-fund && node export-all.mjs /work'
```

Se o Playwright não achar o navegador, aponte para um Chromium instalado: `CHROMIUM=/caminho/do/chromium node export-all.mjs "$PWD/.."`.
