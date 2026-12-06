import { SPARK, DRV, EXE, CM, STO, GRAY, NOTE, OK, WHITE, box, text, frame } from "../lib.mjs";

const els = [text(20, 10, "O ecossistema Spark", 34)];

// linguagens
els.push(text(20, 70, "você escreve em", 22, GRAY));
["Python\n(PySpark)", "SQL", "Scala", "Java", "R"].forEach((l, i) => {
  els.push(box(null, 20 + i * 230, 105, 210, 70, l, i < 2 ? DRV : WHITE));
});

// bibliotecas
els.push(text(20, 200, "bibliotecas", 22, GRAY));
els.push(box(null, 20, 235, 320, 110, "✓ Spark SQL e DataFrames\n(este laboratório)", SPARK, { strokeWidth: 4 }));
els.push(box(null, 360, 235, 250, 110, "Structured\nStreaming", WHITE));
els.push(box(null, 630, 235, 250, 110, "MLlib\n(machine learning)", WHITE));
els.push(box(null, 900, 235, 250, 110, "Spark Connect\n(cliente remoto)", WHITE));

// núcleo
els.push(box(null, 20, 365, 1130, 80, "Spark Core: planeja o trabalho e executa tasks sobre partições dos dados", SPARK));

// onde roda / onde lê
els.push(...frame(20, 475, 545, 190, "onde roda (cluster manager)", CM));
["local", "standalone", "YARN", "Kubernetes"].forEach((c, i) => {
  els.push(box(null, 40 + (i % 2) * 260, 525 + Math.floor(i / 2) * 65, 240, 52, c, CM));
});
els.push(...frame(605, 475, 545, 190, "onde lê e grava", STO));
["arquivos", "HDFS", "S3", "JDBC", "Kafka"].forEach((c, i) => {
  const col = i % 3, lin = Math.floor(i / 3);
  els.push(box(null, 625 + col * 172, 525 + lin * 65, 160, 52, c, STO));
});

els.push(box(null, 20, 695, 1130, 70,
  "Todas as bibliotecas usam o mesmo motor: partições, transformações, ações, jobs e stages.",
  NOTE, { strokeWidth: 1 }));
export default els;
