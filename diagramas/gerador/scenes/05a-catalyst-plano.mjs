import { SPARK, DRV, EXE, CM, GRAY, NOTE, WHITE, box, arr, text } from "../lib.mjs";

const els = [text(20, 10, "O caminho de uma consulta no Catalyst", 34)];

els.push(box("sql", 20, 85, 250, 70, "consulta SQL\nspark.sql(\"...\")", DRV));
els.push(box("api", 20, 185, 250, 70, "DataFrame\ngroupBy(...).agg(...)", DRV));
els.push(box("p1", 340, 120, 240, 100, "plano lógico\nnão resolvido", WHITE));
els.push(box("p2", 660, 120, 240, 100, "plano lógico\nanalisado", WHITE));
els.push(arr(270, 120, 340, 160, DRV, { start: { id: "sql" }, end: { id: "p1" } }));
els.push(arr(270, 220, 340, 180, DRV, { start: { id: "api" }, end: { id: "p1" } }));
els.push(arr(580, 170, 660, 170, CM, { start: { id: "p1" }, end: { id: "p2" } }));
els.push(text(590, 230, "análise\n(catálogo:\nnomes e tipos)", 20, CM));
els.push(box("cat", 945, 120, 215, 100, "catálogo\nviews, tabelas,\nfunções", CM));
els.push(arr(945, 170, 900, 170, CM, { start: { id: "cat" }, end: { id: "p2" } }));

els.push(box("p3", 340, 400, 240, 100, "plano lógico\notimizado", WHITE));
els.push(box("p4", 660, 400, 240, 100, "plano físico", SPARK, { strokeWidth: 4 }));
els.push(box("ex", 945, 400, 215, 100, "execução\njobs, stages\ne tasks", EXE));
els.push(arr(780, 220, 460, 400, CM, { via: [[780, 320], [460, 320]], start: { id: "p2" }, end: { id: "p3" } }));
els.push(text(470, 330, "otimização: regras (filtrar cedo, podar colunas...)", 20, CM));
els.push(arr(580, 450, 660, 450, CM, { start: { id: "p3" }, end: { id: "p4" } }));
els.push(text(570, 515, "planejamento\nfísico: escolhe\nas estratégias", 20, CM));
els.push(arr(900, 450, 945, 450, SPARK, { start: { id: "p4" }, end: { id: "ex" } }));

els.push(box(null, 20, 620, 1140, 75,
  "Pela API ou em SQL, a consulta entra no mesmo funil e sai no mesmo plano físico.\n" +
  "explain() mostra o plano físico; explain(True) mostra os quatro planos.",
  NOTE, { strokeWidth: 1 }));
export default els;
