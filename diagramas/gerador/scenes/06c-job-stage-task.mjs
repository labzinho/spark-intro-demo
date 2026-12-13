import { SPARK, DRV, EXE, STO, GRAY, NOTE, WHITE, CM, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "Ação, job, stages e tasks", 34)];

els.push(box("acao", 20, 80, 370, 70, "ação: show()", DRV));
els.push(box("job", 450, 80, 290, 70, "job", SPARK));
els.push(arr(390, 115, 450, 115, DRV, { start: { id: "acao" }, end: { id: "job" } }));

els.push(...frame(20, 200, 700, 320, "stage 1: ler o CSV e agregar por partição", EXE));
for (let i = 0; i < 5; i++) {
  els.push(box(`t${i}`, 40 + i * 135, 260, 125, 95, `task ${i}\npartição ${i}`, EXE));
}
els.push(text(40, 380, "uma task por partição de entrada;\ncom 2 núcleos, 2 tasks por vez", 20, EXE));
els.push(text(40, 450, "lê → filtra → conta (agregação parcial)\n→ grava os dados de shuffle", 20, GRAY));

els.push(...frame(820, 200, 340, 320, "stage 2: agregação final", CM));
els.push(box("s2", 845, 260, 290, 95, "task(s) do stage 2\nsomam as contagens", CM));
els.push(text(845, 380, "uma task por\npartição de shuffle", 20, CM));

els.push(arr(720, 360, 820, 360, SPARK, { strokeWidth: 4 }));
els.push(text(728, 300, "shuffle", 22, SPARK));
els.push(arr(595, 150, 370, 200, SPARK));
els.push(arr(595, 150, 990, 200, SPARK));

els.push(box("res", 845, 560, 290, 65, "resultado no driver", DRV));
els.push(arr(990, 520, 990, 560, CM));

els.push(box(null, 20, 560, 780, 100,
  "O shuffle é a fronteira entre stages: o stage 2 só começa\n" +
  "quando todas as tasks do stage 1 terminaram.",
  NOTE, { strokeWidth: 1 }));
export default els;
