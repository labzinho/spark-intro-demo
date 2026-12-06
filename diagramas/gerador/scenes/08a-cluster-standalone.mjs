import { SPARK, DRV, EXE, CM, STO, GRAY, NOTE, WHITE, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "O cluster standalone deste laboratório", 34)];

els.push(box("nav", 20, 80, 280, 80, "navegador\nhttp://<IP>:8080", WHITE));
els.push(...frame(340, 70, 820, 600, "container spark-lab", GRAY));
els.push(box("cs", 365, 120, 300, 80, "code-server :8080\nproxy /proxy/<porta>/", WHITE));
els.push(arr(300, 120, 365, 160, GRAY, { start: { id: "nav" }, end: { id: "cs" } }));

els.push(box("drv", 365, 270, 300, 120, "driver\npyspark --master\nspark://localhost:7077\nUI :4040", DRV));
els.push(box("mst", 820, 120, 315, 120, "master\nspark://localhost:7077\nUI :8081", CM));

[0, 1].forEach((i) => {
  const x = 365 + i * 395;
  els.push(...frame(x, 440, 375, 205, `worker ${i + 1}: 1 núcleo, 1 GB`, EXE));
  els.push(box(`ex${i}`, x + 25, 500, 325, 110, `executor ${i}\nexecuta as tasks\nda aplicação`, EXE));
});

els.push(arr(665, 300, 820, 200, CM, { start: { id: "drv" }, end: { id: "mst" } }));
els.push(text(700, 300, "1. pede\nexecutores", 20, CM));
els.push(arr(980, 240, 980, 440, CM));
els.push(text(995, 330, "2. os workers\niniciam os\nexecutores", 20, CM));
els.push(arr(515, 390, 515, 500, DRV, { end: { id: "ex0" } }));
els.push(arr(600, 390, 800, 505, DRV));
els.push(text(530, 410, "3. tasks", 20, DRV));
els.push(arr(515, 200, 515, 270, GRAY, { start: { id: "cs" }, end: { id: "drv" } }));
els.push(text(530, 215, "/proxy/4040/", 20, GRAY));
els.push(arr(665, 160, 820, 160, GRAY, { start: { id: "cs" }, end: { id: "mst" } }));
els.push(text(680, 170, "/proxy/8081/", 20, GRAY));

els.push(box(null, 20, 700, 1140, 75,
  "Numa empresa, cada worker estaria numa máquina diferente. O código, o master,\n" +
  "os executores e a Spark UI seriam os mesmos.",
  NOTE, { strokeWidth: 1 }));
export default els;
