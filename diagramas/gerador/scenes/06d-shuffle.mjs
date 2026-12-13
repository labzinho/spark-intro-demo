import { SPARK, DRV, EXE, CM, GRAY, NOTE, WHITE, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "O shuffle de um groupBy(\"uf\").count()", 34)];

els.push(text(20, 70, "stage 1: cada partição de entrada conta as UFs que tem", 22, EXE));
const ent = [["SP SP RJ MG SP", "SP: 3   RJ: 1   MG: 1"], ["RJ SP MG MG", "SP: 1   RJ: 1   MG: 2"], ["MG RJ RJ SP", "SP: 1   RJ: 2   MG: 1"]];
ent.forEach(([linhas, parcial], i) => {
  els.push(box(`e${i}`, 20 + i * 390, 110, 360, 60, `partição ${i}: ${linhas}`, WHITE));
  els.push(box(`p${i}`, 20 + i * 390, 195, 360, 60, parcial, EXE));
  els.push(arr(200 + i * 390, 170, 200 + i * 390, 195, EXE));
});

els.push(...frame(20, 285, 1140, 200, "shuffle: cada UF vai para a partição responsável por ela", SPARK));
const dst = [[180, "SP"], [580, "RJ"], [980, "MG"]];
ent.forEach((_, i) => {
  dst.forEach(([x], j) => {
    els.push(arr(200 + i * 390, 255, x, 510, j === 0 ? SPARK : j === 1 ? CM : DRV));
  });
});

els.push(text(20, 515, "stage 2: cada partição de saída soma as contagens de uma UF", 22, CM));
els.push(box("o0", 40, 555, 300, 80, "SP: 3 + 1 + 1 = 5", SPARK));
els.push(box("o1", 440, 555, 300, 80, "RJ: 1 + 1 + 2 = 4", CM));
els.push(box("o2", 840, 555, 300, 80, "MG: 1 + 2 + 1 = 4", DRV));

els.push(box(null, 20, 665, 1140, 75,
  "Os dados atravessam de todas as partições de entrada para todas as de saída:\n" +
  "são gravados em disco, transferidos e lidos de volta. É a operação mais cara do job.",
  NOTE, { strokeWidth: 1 }));
export default els;
