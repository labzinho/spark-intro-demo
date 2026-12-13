// Hipótese 1: o cálculo em quatro passos, com os números reais do lab
import { SPARK, EXE, CM, STO, NOTE, WHITE, box, arr, text } from "../lib.mjs";

const els = [text(20, 10, "Quantas partições? O cálculo do Spark ao ler arquivos", 34)];

els.push(box("in", 20, 75, 1140, 60, "entrada: 25 arquivos .csv.gz de pedidos, 2 MB no total (~80 KB cada), 2 núcleos", STO));

const passos = [
  ["1. some os arquivos, cada um\ncom o custo de abertura", "2 MB + 25 × 4 MB = 102 MB", SPARK,
   "openCostInBytes = 4 MB\ncobrado por arquivo"],
  ["2. divida pelos núcleos,\npara ocupar todos", "102 MB ÷ 2 núcleos = 51 MB", EXE,
   "núcleos = paralelismo padrão\n(defaultParallelism)"],
  ["3. aplique o piso e o teto", "max(4 MB, 51 MB) = 51 MB\nmin(128 MB, 51 MB) = 51 MB", CM,
   "piso = openCostInBytes\nteto = maxPartitionBytes"],
  ["4. empacote os arquivos,\nmaiores primeiro, até ~51 MB", "partição 0: 13 arquivos, 37.080 linhas\npartição 1: 12 arquivos, 23.016 linhas", STO,
   null],
];
passos.forEach(([passo, conta, c, param], i) => {
  const y = 175 + i * 125;
  els.push(box(`p${i}`, 20, y, 300, 90, passo, c));
  els.push(box(`c${i}`, 350, y, 470, 90, conta, WHITE, { fontSize: 22 }));
  els.push(arr(320, y + 45, 350, y + 45, c));
  if (param) els.push(box(`k${i}`, 850, y, 310, 90, param, NOTE, { strokeWidth: 1, strokeStyle: "dashed" }));
  if (i) els.push(arr(170, y - 35, 170, y, c));
});
els.push(box("res", 850, 550, 310, 90, "resultado:\n2 partições", EXE, { fontSize: 28 }));
els.push(arr(820, 595, 850, 595, EXE));
export default els;
