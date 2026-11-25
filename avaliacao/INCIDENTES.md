# Problemas, correções e desvios

| ID | Tipo | Sintoma e causa | Resultado |
|---|---|---|---|
| I01 | Infraestrutura | O pool automático do Docker esgotou as sub-redes. | Sub-rede explícita por projeto. Cluster com cinco nós e N=2 validado com ida e volta. |
| I02 | Teste | F08 enviou enum de cifra ausente no RPC manual. | Requisição corrigida. Resultado original e reteste preservados. |
| I03 | Infraestrutura experimental | F10 consultou a porta dinâmica antiga após reiniciar o central. | O reteste registrou as duas portas, o arquivo confirmado e o SHA-256. |
| I04 | Produto | F07 não confirmou N réplicas fora do nó após o pedido de drain. Os blocos do nó em drenagem permaneciam saudáveis na seleção para recuperação e por isso não entravam na fila de cópia. | O central agora confirma o recibo novo antes de retirar a localização antiga em uma transação. O descarte físico ocorre após o registro da cópia. F07 passou em Docker com N=1 e N=3. [Falha inicial](evidencias/falhas-iniciais/F07-drain/resultado.json) · [Reteste N=3](evidencias/falhas-candidato/F07-drain/resultado.json) · [Reteste N=1](evidencias/falhas-candidato/F07-drain-unica/resultado.json) |
| I05 | Produto e instrumentação | O ponto de entrada real do central não oferece o endpoint HTTP de métricas documentado no Compose. | Recursos pelo Docker e estado pelo gRPC. A avaliação de recuperação usa logs dos storages e o inventário. |
| I06 | Método | Um único host executa os componentes e o gerador. | Atribuir os resultados ao ambiente observado. Os IDs de domínio são simulados. |
| I07 | Método | A campanha inicial de carga usa janelas de seis segundos e três rodadas. | Manter a duração nas configurações comparáveis. Interpretar percentis e medidas de recursos à luz do número de operações e dos ICs. |
| I08 | Método e desempenho | Em E7, o piloto de 1 GB registrou 163 cópias antes de encerrar a observação de 90 s com blocos abaixo de N. | Preservado o piloto. A campanha de E7 usa 180 s, amostragem de estado de 1,5 s e cadência de 0,6 s entre pares de carga para limitar pressão da monitoração e crescimento de dados. |
| I09 | Executor | Uma troca programada encerrou a primeira tentativa de E2 com um cliente enquanto o Compose concluía a limpeza. | O projeto específico foi limpo e a tentativa foi preservada em `evidencias/interrompidas/`. A rodada foi refeita. |
| I10 | Método | As configurações seguiram a ordem do executor dentro de cada bloco de rodadas. E8, E9 e os níveis iniciais de E2 e E6 começaram antes do restante. | A ordem fixa substituiu o embaralhamento proposto. A carga externa e a proximidade temporal das rodadas limitam comparações com diferenças pequenas. |
| I11 | Infraestrutura experimental | O executor do primeiro reteste da correção recebeu SIGTERM durante F04-leitura. | O projeto descartável específico foi limpo. A saída parcial e a repetição ficam em diretórios diferentes. |
| I12 | Capacidade observada | O posicionamento recusou a última gravação da massa de 5 GB com a cota padrão. O cálculo de admissão considera uso reportado e reservas. | Aos 4,875 GB lógicos, a alocação informou falta de N destinos elegíveis. Com cota de 15 GB por nó, a semeadura terminou. A recuperação de 5 GB atingiu o limite de observação de 180 s. |

Os registros originais dos testes que falharam ficam preservados. A classificação acima corrige a interpretação da primeira execução sem editar o bruto.
