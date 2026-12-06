import { SPARK, STO, EXE, GRAY, NOTE, OK, WHITE, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "partitionBy(\"ano\", \"mes\"): pastas no disco", 34)];

els.push(...frame(20, 75, 1140, 470, "saida/vendas_por_mes/", STO));
const anos = [["ano=2024", 40], ["ano=2025", 420], ["ano=2026", 800]];
anos.forEach(([a, x]) => els.push(box(null, x, 125, 340, 55, a, STO)));

// meses de 2024 e 2026: pulados
els.push(box(null, 40, 205, 340, 230, "mes=1 ... mes=12\n\n12 pastas\n✗ pulada", GRAY));
els.push(box(null, 800, 205, 340, 230, "mes=1\n\n1 pasta\n✗ pulada", GRAY));
// 2025
els.push(box(null, 420, 205, 340, 50, "mes=1 ... mes=10   ✗ pulada", GRAY));
els.push(box("bf", 420, 270, 340, 100, "✓ mes=11\n\npart-00000.parquet", OK, { strokeWidth: 4 }));
els.push(box(null, 420, 385, 340, 50, "mes=12   ✗ pulada", GRAY));
els.push(text(40, 452, "1 pasta lida, 24 puladas: o filtro é aplicado\naos nomes das pastas, antes de abrir arquivos\n(partition pruning)", 20, STO));

els.push(box("q", 20, 575, 1140, 70, "spark.read.parquet(\"saida/vendas_por_mes\").filter((ano == 2025) & (mes == 11))", SPARK));
els.push(arr(590, 575, 590, 370, SPARK, { end: { id: "bf" } }));

els.push(box(null, 20, 675, 1140, 75,
  "Partições do DataFrame (seção 6) são pedaços na memória, processados por tasks;\n" +
  "partições do partitionBy são pastas no disco, criadas a partir dos valores de colunas.",
  NOTE, { strokeWidth: 1 }));
export default els;
