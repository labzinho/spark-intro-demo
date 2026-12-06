import { SPARK, STO, DRV, NOTE, INK, box, arr, text } from "../lib.mjs";

const els = [text(20, 10, "Os dados da infobarshop", 34)];

const Y0 = 80, LIN = 34, TOPO = 75;
// tabela: cabeçalho + uma linha de texto por campo, alinhada à esquerda
const tab = (x, w, titulo, campos, c) => {
  els.push(box(null, x, Y0, w, 60, titulo, c, { fontSize: 24 }));
  els.push(box(null, x, Y0 + 60, w, campos.length * LIN + 30, null, { s: c.s, b: "#ffffff" }, { roundness: null }));
  campos.forEach((f, i) => els.push(text(x + 22, Y0 + TOPO + i * LIN, f, 22, INK)));
};
const yCampo = (i) => Y0 + TOPO + i * LIN + 14;

tab(20, 320, "pagamentos (JSON)",
  ["id_pedido", "forma_pagamento", "valor_pagamento", "status", "data_processamento", "avaliacao_fraude", "   .fraude", "   .score"], STO);
tab(460, 280, "pedidos (CSV)",
  ["id_pedido", "produto", "valor_unitario", "quantidade", "data_criacao", "uf", "id_cliente"], SPARK);
tab(860, 300, "clientes (JSON)",
  ["id", "nome", "data_nasc", "cpf", "email", "interesses [ ]", "carteira_investimentos", "   .CDB, .FIIs, ..."], DRV);

// id_pedido ↔ id_pedido (1:1)
els.push(arr(460, yCampo(0), 340, yCampo(0), STO, { startArrowhead: "bar", endArrowhead: "bar" }));
els.push(text(372, yCampo(0) + 8, "1 : 1", 22, STO));
// id_cliente → id (N:1)
els.push(arr(740, yCampo(6), 860, yCampo(0), DRV, { via: [[800, yCampo(6)], [800, yCampo(0)]], startArrowhead: "bar", endArrowhead: "bar" }));
els.push(text(806, yCampo(3), "N:1", 22, DRV));

els.push(box(null, 20, 480, 1140, 110,
  "pedidos.id_pedido = pagamentos.id_pedido: cada pedido tem um pagamento.\n" +
  "pedidos.id_cliente = clientes.id: um cliente faz muitos pedidos.\n" +
  "[ ] = array; .campo = campo de uma struct (objeto aninhado no JSON)",
  NOTE, { strokeWidth: 1 }));
els.push(text(20, 615, "60.096 pedidos e 60.096 pagamentos (25 arquivos mensais, jan/2024 a jan/2026); 15.000 clientes", 20, INK));
export default els;
