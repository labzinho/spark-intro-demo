import { SPARK, DRV, EXE, STO, GRAY, NOTE, OK, WHITE, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "Transformações descrevem, ações executam", 34)];

els.push(...frame(20, 75, 560, 555, "transformações: montam o plano", GRAY));
const passos = ["spark.read.csv(...)", "withColumn(\"valor_total\", ...)", "filter(uf == \"SP\")", "select(\"produto\", ...)"];
passos.forEach((p, i) => {
  els.push(box(`t${i}`, 45, 130 + i * 115, 510, 70, p, WHITE));
  if (i) els.push(arr(300, 130 + i * 115 - 45, 300, 130 + i * 115, GRAY, { start: { id: `t${i - 1}` }, end: { id: `t${i}` } }));
});
els.push(text(45, 580, "cada uma devolve um DataFrame novo,\nsem ler nenhuma linha: milissegundos", 20, GRAY));

els.push(...frame(620, 75, 540, 555, "ação: executa o plano", SPARK));
els.push(box("acao", 645, 130, 490, 70, "✓ count()", SPARK, { strokeWidth: 4 }));
els.push(box("job", 645, 260, 490, 120, "job\nlê os arquivos, cria a coluna,\nfiltra e conta", EXE));
els.push(box("res", 645, 440, 490, 70, "6075, entregue ao driver", DRV));
els.push(arr(890, 200, 890, 260, SPARK, { start: { id: "acao" }, end: { id: "job" } }));
els.push(arr(890, 380, 890, 440, EXE, { start: { id: "job" }, end: { id: "res" } }));
els.push(text(645, 545, "só aqui o Spark trabalha:\ncentenas de milissegundos", 20, SPARK));

els.push(arr(555, 515, 645, 165, GRAY, { start: { id: "t3" }, end: { id: "acao" } }));

els.push(box(null, 20, 660, 1140, 75,
  "Como recebe o plano inteiro antes de executar, o Spark pode reordenar e eliminar passos:\n" +
  "o filtro de UF vai para a leitura, e só as colunas usadas são lidas.",
  NOTE, { strokeWidth: 1 }));
export default els;
