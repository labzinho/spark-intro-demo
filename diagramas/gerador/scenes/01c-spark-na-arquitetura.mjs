import { SPARK, STO, GRAY, NOTE, WHITE, BRONZE, PRATA, OURO, DRV, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "O Spark numa arquitetura de dados", 34)];

els.push(text(20, 75, "fontes", 22, GRAY));
["bancos\ntransacionais", "eventos\n(Kafka)", "arquivos\ne APIs"].forEach((f, i) => {
  els.push(box(`f${i}`, 20, 110 + i * 110, 190, 90, f, WHITE));
});

els.push(...frame(250, 75, 690, 360, "data lake (bucket S3)", STO));
els.push(box("bz", 270, 200, 170, 110, "bronze\ndado bruto", BRONZE));
els.push(box("pt", 505, 200, 170, 110, "prata\nlimpo e\ntipado", PRATA));
els.push(box("ou", 740, 200, 170, 110, "ouro\npronto para\nconsumo", OURO));
els.push(box(null, 440, 135, 65, 50, "Spark", SPARK));
els.push(box(null, 675, 135, 65, 50, "Spark", SPARK));
els.push(arr(440, 255, 505, 255, SPARK));
els.push(arr(675, 255, 740, 255, SPARK));
els.push(text(270, 350, "Spark lê uma camada, transforma e grava a seguinte,\nem Parquet (ou Iceberg, Delta Lake)", 20, STO));
[0, 1, 2].forEach((i) => els.push(arr(210, 155 + i * 110, 270, 255, GRAY)));

els.push(text(980, 75, "consumo", 22, GRAY));
["Athena,\nSQL", "painéis\nde BI", "machine\nlearning"].forEach((c, i) => {
  els.push(box(`c${i}`, 980, 110 + i * 110, 180, 90, c, DRV));
  els.push(arr(910, 255, 980, 155 + i * 110, GRAY));
});

els.push(...frame(20, 470, 1140, 140, "o Spark como serviço na AWS", SPARK));
els.push(box(null, 40, 520, 350, 70, "Amazon EMR\ncluster gerenciado", SPARK));
els.push(box(null, 415, 520, 350, 70, "AWS Glue\njobs de ETL serverless", SPARK));
els.push(box(null, 790, 520, 350, 70, "Databricks\nplataforma gerenciada", SPARK));
export default els;
