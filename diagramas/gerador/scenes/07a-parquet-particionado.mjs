import { SPARK, STO, GRAY, NOTE, OK, box, arr, text, frame } from "../lib.mjs";

// ordem de leitura de cima para baixo: a consulta, as pastas que ela atinge, a nota final
const els = [text(20, 10, "partitionBy(\"ano\", \"mes\"): pastas no disco", 34)];

els.push(box("q", 20, 75, 1140, 70, "spark.read.parquet(\"saida/vendas_por_mes\").filter((ano == 2025) & (mes == 11))", SPARK));

els.push(...frame(20, 185, 1140, 470, "saida/vendas_por_mes/", STO));
// colunas de 320 px com 70 px de folga, para a seta descer entre ano=2024 e ano=2025
const anos = [["ano=2024", 40], ["ano=2025", 430], ["ano=2026", 820]];
anos.forEach(([a, x]) => els.push(box(null, x, 235, 320, 55, a, STO)));

// meses de 2024 e 2026: pulados
els.push(box(null, 40, 315, 320, 230, "mes=1 ... mes=12\n\n12 pastas\n✗ pulada", GRAY));
els.push(box(null, 820, 315, 320, 230, "mes=1\n\n1 pasta\n✗ pulada", GRAY));
// 2025
els.push(box(null, 430, 315, 320, 50, "mes=1 ... mes=10   ✗ pulada", GRAY));
els.push(box("bf", 430, 380, 320, 100, "✓ mes=11\n\npart-00000.parquet", OK, { strokeWidth: 4 }));
els.push(box(null, 430, 495, 320, 50, "mes=12   ✗ pulada", GRAY));
els.push(text(40, 562, "1 pasta lida, 24 puladas: o filtro é aplicado\naos nomes das pastas, antes de abrir arquivos\n(partition pruning)", 20, STO));

// a seta sai da consulta, desce no vão entre as colunas e entra pela esquerda em mes=11
els.push(arr(395, 145, 430, 430, SPARK, { via: [[395, 430]], end: { id: "bf" } }));

els.push(box(null, 20, 685, 1140, 75,
  "Partições do DataFrame (seção 6) são pedaços na memória, processados por tasks;\n" +
  "partições do partitionBy são pastas no disco, criadas a partir dos valores de colunas.",
  NOTE, { strokeWidth: 1 }));
export default els;
