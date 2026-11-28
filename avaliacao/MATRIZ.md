# Matriz de rastreabilidade da Parte 2

| Requisito | Casos | Critério a conferir no resultado |
|---|---|---|
| RF1 e RF2 | F01–F02 | Interface CLI e dados corretos por SHA-256, tamanho, estado, datas e localização. |
| RF3 | F03-n1 a n4, F03-dominios, F03-disco | N réplicas válidas por bloco e rejeição sem domínios suficientes. |
| RF4 | F04-hash, F04-leitura, F04-scrub, F04-sem-fonte | Rejeição na gravação, detecção, descarte, reposição e ausência de saída corrompida. |
| RF5 | F05-queda, F05-n-menos-1, teste de prioridade, E7, E9 | Falha observada, déficits ordenados pela quantidade de réplicas vivas, réplicas restauradas, downloads íntegros e efeito sob carga. |
| RF6 | F06, E8 | Registro dinâmico, retorno com mesma identidade e remoção de bloco obsoleto. |
| RF7 | F07-espaco, F07-drain | Limite de uso aplicado e migração confirmada antes da retirada. |
| RF8 | F08-cas, F08-quorum, F08-lease, F13-stream | Publicação atômica, versão esperada, lease e quórum. |
| RF9 | F09, E6 | Arquivo cifrado no storage e saída íntegra apenas com a chave válida. |
| RF10 | F10, E4 | Dados e versão após reinício com o mesmo volume. |
| RF11 e RF12 | F11–F12 e logs de falha | Estado, capacidade, atividades de recuperação e eventos evidenciados. |
| Tolerância a falhas | F05, F10, F13-particao, F13-lento, F13-disco, F13-stream, E9 | Continuidade de escrita em E9, na janela até a primeira cópia: 0/53 com IDs fora do contrato e 17/17 no diagnóstico com UUIDs. |
| Desempenho e escala | E1–E9 | Resultados por configuração e repetição, dados brutos e incerteza. Em E1, o ganho de vazão até 12 nós ficou sem demonstração. |

Consulte as tabelas geradas em `relatorio/funcionais-e-falhas.csv` e `relatorio/cobertura.csv` para obter o status e o diretório de cada execução.
