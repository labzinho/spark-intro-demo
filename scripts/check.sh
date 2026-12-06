#!/usr/bin/env bash
#
# Verifica se o ambiente do laboratório está íntegro. Roda no terminal do
# code-server:
#
#   curl -sS https://raw.githubusercontent.com/labzinho/spark-intro-demo/main/scripts/check.sh | bash
#
# Use este script sempre que uma seção do laboratório não se comportar como o
# texto descreve: ele diz o que está faltando em vez de deixar você adivinhar.
#
set -uo pipefail

FALHAS=0
PROJETO=/home/barbosa/project

ok()    { printf '  \033[32m✓\033[0m %s\n' "$1"; }
falha() { printf '  \033[31m✗\033[0m %s\n' "$1"; FALHAS=$((FALHAS + 1)); }
aviso() { printf '  \033[33m!\033[0m %s\n' "$1"; }
titulo(){ printf '\n\033[1m%s\033[0m\n' "$1"; }

# Responde 0 se a porta TCP local estiver aceitando conexões
porta_aberta() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

titulo "Ferramentas"
if ! command -v spark-submit >/dev/null 2>&1; then
    falha "spark-submit não encontrado no PATH"
    echo; echo "Este script roda no terminal do code-server, não no CloudShell nem no seu computador."
    exit 1
fi
VERSAO_SPARK=$(spark-submit --version 2>&1 | grep -o 'version [0-9.]*' | head -1 | awk '{print $2}')
[ -n "$VERSAO_SPARK" ] && ok "Apache Spark $VERSAO_SPARK" || falha "spark-submit não informou a versão do Spark"
VERSAO_JAVA=$(java -version 2>&1 | head -1 | grep -o '"[0-9.]*"' | tr -d '"')
[ -n "$VERSAO_JAVA" ] && ok "Java $VERSAO_JAVA" || falha "Java ausente — o Spark roda na JVM"
VERSAO_PY=$(python3 -c 'import platform; print(platform.python_version())' 2>/dev/null)
[ -n "$VERSAO_PY" ] && ok "Python $VERSAO_PY" || falha "Python ausente"
VERSAO_IPY=$(ipython --version 2>/dev/null)
[ -n "$VERSAO_IPY" ] && ok "IPython $VERSAO_IPY (o interpretador do shell pyspark)" \
    || falha "IPython ausente — o shell pyspark depende dele"

titulo "Dados do curso"
if grep -q 'FALHOU' /var/log/lab/carga.log 2>/dev/null; then
    falha "a preparação dos dados falhou (veja /var/log/lab/carga.log)"
elif grep -q '^Dados prontos' /var/log/lab/carga.log 2>/dev/null || [ -f /var/lib/lab/.dados-preparados ]; then
    ok "preparação do primeiro boot concluída"
else
    aviso "preparação em andamento — acompanhe com: cat /var/log/lab/carga.log"
fi
confere_arquivos() {
    local pasta=$1 esperados=$2 n
    n=$(ls "$PROJETO/dados/$pasta"/*.gz 2>/dev/null | wc -l)
    if [ "$n" -eq "$esperados" ]; then
        ok "dados/$pasta: $n arquivo(s)"
    else
        falha "dados/$pasta: $n arquivo(s), esperados $esperados (rode: preparar-dados)"
    fi
}
confere_arquivos pedidos 25
confere_arquivos clientes 1
confere_arquivos pagamentos 25
LINHAS=$(zcat "$PROJETO"/dados/pedidos/*.gz 2>/dev/null | grep -vc '^ID_PEDIDO')
[ "$LINHAS" = "60096" ] && ok "pedidos: 60096 linhas" || falha "pedidos: ${LINHAS:-0} linhas, esperadas 60096 (rode: preparar-dados)"

titulo "Spark"
printf '  … rodando um job de teste (uns 15 segundos)\r'
JOB=$(mktemp --suffix=.py)
cat > "$JOB" <<'PY'
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("check").getOrCreate()
print("CONTAGEM", spark.read.csv("dados/pedidos", sep=";", header=True).count())
spark.stop()
PY
TESTE=$(cd "$PROJETO" && timeout 120 spark-submit --master 'local[2]' \
    --conf spark.ui.enabled=false --conf spark.eventLog.enabled=false "$JOB" 2>/dev/null)
rm -f "$JOB"
printf '\r\033[K'
if echo "$TESTE" | grep -q '^CONTAGEM 60096$'; then
    ok "job de teste: leu os 60096 pedidos"
else
    falha "o job de teste não terminou (rode à mão: pyspark — e veja a mensagem de erro)"
fi
if porta_aberta 18080; then
    ok "History Server respondendo (porta 18080)"
else
    falha "History Server fora do ar (suba com: start-history-server.sh)"
fi
if porta_aberta 4040; then
    ok "há uma aplicação Spark aberta: Spark UI em http://<IP>:8080/proxy/4040/jobs/"
else
    aviso "nenhuma aplicação Spark aberta (a Spark UI só existe com o pyspark ou um spark-submit rodando)"
fi

# Cluster standalone (seção 8): ausência é aviso, não falha.
titulo "Cluster standalone"
if porta_aberta 7077; then
    WORKERS=$(curl -s http://127.0.0.1:8081/json/ 2>/dev/null | grep -o '"state" : "ALIVE"' | wc -l)
    ok "master no ar (spark://localhost:7077)"
    if [ "$WORKERS" -eq 2 ]; then
        ok "2 workers registrados"
    else
        aviso "$WORKERS worker(s) registrado(s), esperados 2 (rode: start-worker.sh spark://localhost:7077)"
    fi
else
    aviso "master fora do ar — você o sobe na seção 8.b (start-master.sh)"
fi

# O que o aluno cria ao longo do roteiro: ausência é aviso, não falha.
titulo "O que você já criou"
confere_criado() {
    local caminho=$1 secao=$2
    if [ -e "$PROJETO/$caminho" ]; then
        ok "$caminho ($(du -sh "$PROJETO/$caminho" | cut -f1))"
    else
        aviso "$caminho: ainda não criado — seção $secao"
    fi
}
confere_criado dados/pedidos_x100 6.b
confere_criado saida/vendas 7.a
confere_criado saida/vendas_por_mes 7.c
confere_criado saida/pedidos_x100_parquet 7.e
confere_criado jobs/faturamento.py 9.a
confere_criado saida/faturamento_mensal 9.b
confere_criado saida/desafio/fraude_por_forma 10
confere_criado saida/desafio/fraude_por_uf 10

titulo "Resultado"
if [ "$FALHAS" -eq 0 ]; then
    printf '  \033[32mAmbiente pronto.\033[0m\n\n'
    exit 0
fi
printf '  \033[31m%d verificação(ões) falharam.\033[0m\n' "$FALHAS"
cat <<'FIM'

  Se a preparação ainda estiver em andamento, espere e rode de novo. Para
  repor os dados do curso (nada do que você criou é apagado):

    preparar-dados

FIM
exit 1
