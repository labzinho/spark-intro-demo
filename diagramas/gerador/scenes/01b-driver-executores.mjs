import { SPARK, DRV, EXE, CM, STO, GRAY, NOTE, WHITE, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "Driver, cluster manager e executores", 34)];

// driver
els.push(...frame(20, 80, 360, 400, "driver", DRV));
els.push(box("prog", 45, 130, 310, 70, "o seu programa\n(ou o shell pyspark)", DRV));
els.push(box("sess", 45, 220, 310, 60, "SparkSession", DRV));
els.push(box("plan", 45, 300, 310, 155, "planejador\nação → job\njob → stages\nstage → tasks", DRV));

// cluster manager
els.push(box("cm", 430, 80, 300, 110, "cluster manager\n(standalone, YARN,\nKubernetes)", CM));

// executores
[0, 1].forEach((e) => {
  const y = 230 + e * 250;
  els.push(...frame(790, y, 370, 220, `executor ${e + 1}`, EXE));
  els.push(box(`e${e}a`, 810, y + 50, 160, 70, "núcleo 1\ntask", EXE));
  els.push(box(`e${e}b`, 985, y + 50, 160, 70, "núcleo 2\ntask", EXE));
  els.push(box(null, 810, y + 135, 335, 65, "dados de shuffle e cache", WHITE));
});

// armazenamento
els.push(...frame(20, 560, 700, 175, "dados (arquivos, S3, HDFS)", STO));
["p1", "p2", "p3", "p4", "p5", "p6"].forEach((p, i) => {
  els.push(box(null, 40 + i * 112, 615, 98, 60, `partição\n${i + 1}`, STO));
});
els.push(text(40, 690, "cada task processa uma partição", 20, STO));

els.push(arr(380, 120, 430, 120, CM, { start: { id: "prog" }, end: { id: "cm" } }));
els.push(text(395, 200, "1. pede\nrecursos", 20, CM));
els.push(arr(730, 160, 880, 230, CM, { via: [[880, 160]] }));
els.push(text(750, 110, "2. inicia os executores", 20, CM));
els.push(arr(380, 380, 790, 300, DRV));
els.push(text(470, 300, "3. envia tasks", 20, DRV));
els.push(arr(790, 560, 380, 440, EXE));
els.push(text(470, 450, "4. devolve resultados", 20, EXE));
els.push(arr(790, 640, 720, 640, STO));
els.push(text(735, 660, "lê", 20, STO));
export default els;
