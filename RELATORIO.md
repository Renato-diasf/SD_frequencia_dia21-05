# Relatório curto — Estratégia e decisões

**Estratégia de coordenação**

- Algoritmo usado: Bully Algorithm (eleição baseada em IDs maiores). O líder é o nó com maior ID ativo.
- Comunicação: ZeroMQ (REQ/REP para RPC entre nós; PUB/SUB para heartbeats).
- Papel do líder: emitir heartbeats periódicos, coordenar checkpoints e servir como ponto único de coordenação.
- Justificativa: Bully é simples de implementar, converge rapidamente em pequenas topologias (4 nós) e facilita demonstração de reeleição.

**Como adaptamos o timeout**

- Não usamos timeouts fixos; medimos RTT entre um seguidor e o líder via mensagens RPC de `ping`.
- Estimativa usada: EWMA (média móvel exponencial) para suavizar amostras de RTT:

$RTT_{new} = \\alpha \\cdot sample + (1-\\alpha) \\cdot RTT_{old}$

- Timeout adaptativo calculado como: $\\mathrm{timeout} = \\max(0.5,\\; k \\cdot RTT)$, com $k=3$ por padrão (evita timeouts muito agressivos). Isso reduz falsos-positivos quando a rede tem jitter.

**Problemas encontrados**

- Ordem de inicialização e binding das portas: se múltiplos containers tentam bind na mesma porta PUB/SUB, há colisões — resolvido ligando PUB apenas no líder e fazendo nós seguirem o fluxo de connect/bind consistente.
- Condições de corrida em eleições concorrentes: vários nós iniciam eleição simultaneamente; controlado respeitando o fluxo do Bully (respostas de nós com ID maiores impedem nó menor de virar líder) e adicionando delays randômicos ao startup.
- Mensuração de RTT ruidosa: amostras isoladas podem variar muito; mitigado com EWMA e fórmula de timeout conservadora (k=3) para evitar reeleições desnecessárias.
- Falhas de comunicação temporárias (NOBLOCK/timeout): tratadas como ausência de resposta, não como confirmação imediata de falha — só suspeita após múltiplas verificações adaptativas.

**Como lidamos com relógios inconsistentes**

- Princípio: não confiar em timestamps de relógio físico para decisões de coordenação. As decisões de eleição e detecção de falha são baseadas em IDs, heartbeats e RTTs, não em carimbos de tempo absolutos.
- Logs locais continuam usando timestamps das máquinas para auditoria, mas a ordenação global não depende deles.
- Para ordenação de eventos (extensão opcional) sugerimos usar relógios lógicos de Lamport: atribuir e propagar contadores lógicos nos eventos (ex.: eleição, heartbeat, checkpoint). Isso permite ordenação causal sem sincronizar relógios físicos.
- Em testes, relógios artificiais (deriva) foram simulados ao adicionar offsets nas leituras locais; a solução resiste porque não usa relógio real para timeouts — usa RTT e heartbeats.

Se quiser, eu: 1) adiciono uma seção com comandos de teste automáticos, 2) implanto script para simular deriva de relógio por container, ou 3) implemento Lamport clocks como extensão. Qual prefere primeiro?
