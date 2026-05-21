**Coordenação Distribuída — Exemplo (Bully + ZeroMQ + Timeout adaptativo)**

Rápido: este repositório contém uma implementação mínima do exercício do PDF.

Requisitos
- Docker e docker-compose

Como executar
1. Build e subir os containers:

```bash
docker compose up --build
```

2. Em outro terminal, simule falha do líder (por exemplo, pare um container):

```bash
docker stop node4
```

O sistema deve reeleger um líder automaticamente.

Notas
- Implementação usa Bully Algorithm e ZeroMQ para comunicação.
- Timeout adaptativo baseado em EWMA de RTT.
- Logs são impressos no stdout de cada container.
