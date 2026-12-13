// Hipótese 3: a mesma fórmula em cinco cenários; mostra quando cada parâmetro manda
import { SPARK, EXE, CM, STO, NOTE, WHITE, GRAY, box, text } from "../lib.mjs";

const els = [text(20, 10, "Mesma regra, cenários diferentes", 34)];

els.push(box("f", 20, 70, 1140, 70,
  "tamanho da partição = min( maxPartitionBytes , max( openCostInBytes , total ÷ núcleos ) )", WHITE, { fontSize: 24 }));
els.push(text(40, 150, "total = soma dos arquivos + 4 MB por arquivo        teto = 128 MB        piso = 4 MB", 20, GRAY));

const W = [380, 210, 200, 130, 220];
const X = W.reduce((a, w, i) => (a.push(i ? a[i - 1] + W[i - 1] : 20), a), []);
const linha = (y, cels, cs, h = 70, extra = {}) => cels.forEach((t, i) =>
  els.push(box(null, X[i], y, W[i], h, t, cs[i] || cs[0], { roundness: null, ...extra })));

linha(200, ["cenário", "total ÷ núcleos", "tamanho", "partições", "quem decide"], [GRAY], 50);
const rows = [
  ["25 .csv.gz pequenos,\n2 núcleos (este lab)", "102 ÷ 2\n= 51 MB", "51 MB", "2", "a divisão\npor núcleos", EXE],
  ["os mesmos 25 arquivos,\n100 núcleos", "102 ÷ 100\n≈ 1 MB", "4 MB\n(piso)", "25", "o piso:\nopenCostInBytes", SPARK],
  ["1 CSV de 1 GB,\n2 núcleos", "1.028 ÷ 2\n= 514 MB", "128 MB\n(teto)", "8", "o teto:\nmaxPartitionBytes", CM],
  ["1 CSV de 1 GB,\n100 núcleos", "1.028 ÷ 100\n≈ 10 MB", "10 MB", "100", "a divisão\npor núcleos", EXE],
  ["o mesmo 1 GB\ncompactado em gzip", "—", "—", "1", "o gzip:\nnão se divide", STO],
];
rows.forEach(([a, b, c, d, e, cor], i) => {
  linha(250 + i * 80, [a, b, c, d, e], [WHITE, WHITE, WHITE, cor, cor], 80);
});
els.push(box(null, 20, 670, 1140, 75,
  "Partições contadas no Spark do laboratório: spark.read.csv(...).rdd.getNumPartitions()\n" +
  "com local[2] e local[100]. Um arquivo .gz nunca é dividido: vira uma partição inteira.",
  NOTE, { strokeWidth: 1 }));
export default els;
