// Hipótese 2: as partições como barras em escala, com o custo de abertura visível
import { SPARK, EXE, CM, STO, NOTE, WHITE, GRAY, box, arr, text } from "../lib.mjs";

const X0 = 180, K = 880 / 128;           // 0..128 MB em 880 px
const mb = (v) => X0 + v * K;
const els = [text(20, 10, "Como os 25 arquivos viram 2 partições", 34)];

// eixo
els.push(arr(X0, 470, mb(128) + 10, 470, WHITE, { endArrowhead: null }));
for (const v of [0, 32, 64, 96, 128]) {
  els.push(arr(mb(v), 462, mb(v), 478, WHITE, { endArrowhead: null }));
  els.push(text(mb(v) - 30, 485, `${v} MB`, 20));
}
// linhas de meta e teto
els.push(arr(mb(51), 120, mb(51), 470, EXE, { endArrowhead: null, strokeStyle: "dashed", strokeWidth: 3 }));
els.push(text(mb(51) - 150, 75, "meta: 102 MB ÷ 2 núcleos = 51 MB", 22, EXE));
els.push(arr(mb(128), 160, mb(128), 470, CM, { endArrowhead: null, strokeStyle: "dashed", strokeWidth: 3 }));
els.push(text(mb(128) - 330, 120, "teto: maxPartitionBytes = 128 MB", 22, CM));

// barras: cada arquivo = traço escuro (dados reais, ~80 KB) + bloco claro (custo de abertura, 4 MB)
const barras = [[200, "partição 0", 13, "13 arquivos\n37.080 linhas"], [320, "partição 1", 12, "12 arquivos\n23.016 linhas"]];
for (const [y, nome, n, rot] of barras) {
  els.push(text(20, y + 18, nome, 22));
  for (let i = 0; i < n; i++) {
    const x = X0 + i * 4.08 * K;
    els.push(box(null, x, y, 4.08 * K, 70, null, { s: SPARK.s, b: SPARK.b }, { roundness: null, roughness: 0, strokeWidth: 1 }));
    els.push(box(null, x, y, 4, 70, null, { s: STO.t, b: STO.t }, { roundness: null, roughness: 0, strokeWidth: 1 }));
  }
  els.push(text(mb(56), y + 5, rot, 20));
}

// legenda
els.push(box(null, 20, 540, 24, 50, null, { s: STO.t, b: STO.t }, { roundness: null, roughness: 0 }));
els.push(box(null, 44, 540, 50, 50, null, { s: SPARK.s, b: SPARK.b }, { roundness: null, roughness: 0, strokeWidth: 1 }));
els.push(text(110, 535, "cada arquivo = traço escuro (os dados, ~80 KB)\n+ bloco claro (custo de abertura: openCostInBytes = 4 MB)", 20));

els.push(box(null, 20, 620, 1140, 80,
  "O custo de abertura pesa mais que os dados: 100 MB de custo contra 2 MB de dados.\n" +
  "Por isso o Spark agrupa arquivos pequenos em vez de abrir uma partição por arquivo.",
  NOTE, { strokeWidth: 1 }));
export default els;
