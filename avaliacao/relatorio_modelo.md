# SD-Drive · relatório de testes e avaliação

**Universidade Federal de Sergipe · COMP0470 · Sistemas Distribuídos**

**Professor** Rafael Oliveira Vasconcelos · **Entrega** 30/11/2026

## 1. Ambiente e versão

A base de avaliação é a tag local `parte2-inicial`, no commit `5dd9485efc67a526e5a9291cf9515d8417266183`. O cluster de referência tem um central e cinco storages. Todos os contêineres e o gerador de carga compartilham o host. Cada storage tem volume próprio e identificadores distintos de máquina e disco simulados. O host tem Intel Core i5-10600KF com seis núcleos e doze CPUs lógicas, aproximadamente 15 GiB de RAM e NVMe com Btrfs. O preflight registrou o espaço e a memória disponíveis no momento da medição, o ID da imagem, as versões do Docker, Compose, Python e das dependências. [Inventário e pré-teste](../evidencias/pre-teste/ambiente.json)

O comando de referência de disco gravou 256 MiB com E/S direta e sincronização final. No host, três transferências TCP de 128 MiB entre processos locais e cinco pings registraram as referências de rede. Essa rede é local. O tráfego real entre os componentes em contêineres foi amostrado por `docker stats`. As taxas obtidas neste host dependem da carga do sistema e do filesystem compartilhado.

O central reúne o `MetadataService` e o `ControlService`. O cliente usa gRPC para obter destinos e transfere blocos diretamente aos storages. Os metadados são persistidos em SQLite WAL. A configuração padrão usa três réplicas, quórum de escrita igual a N, heartbeat de três segundos, suspeita após dez segundos e morte após trinta segundos. Os cenários de quórum, escala e scrub registram seus parâmetros próprios.

A campanha de desempenho mantém a base original em todas as comparações. A tag `parte2-avaliada`, commit `675c433ca4fa51ad608f8a0fd3012ed530cc4f86`, identifica a versão corrigida usada nos retestes de drain, queda e corrupção.

## 2. Testes funcionais

O teste usa a CLI para confirmar a interface pública e a API para conferir o resultado de forma estruturada. Os oráculos comparam SHA-256, versão, identificadores, estado e quantidade de réplicas válidas por bloco. Os casos negativos registram erro e conferem que o arquivo incompleto ou inválido ficou ausente. Os resultados incluem a primeira execução e os retestes.

A suíte final passou com **234 testes**. Ela inclui testes do produto, regressão do drain e verificações dos cálculos estatísticos e da ordenação de recuperação. [Saída da suíte](../evidencias/pytest-final.txt)

@FUNCIONAIS@

A matriz [RF1–RF12 e requisitos não funcionais](../MATRIZ.md) vincula cada caso ao critério do enunciado. O resultado completo guarda observações e respostas que sustentam o status.

## 3. Tolerância a falhas

Cada sequência começa com um manifesto de dados conhecidos e réplicas verificadas. Após a injeção, são observados o mínimo de réplicas disponíveis, a detecção do alvo, as cópias e o retorno a N. A conferência de restauração em falhas de nó exclui as réplicas do alvo enquanto ele está isolado. Ao fim, o cliente baixa os arquivos de referência e, nos casos com carga contínua, confere também as escritas confirmadas.

A bateria cobre queda de um nó, queda de dois nós com N=3, partição de rede, processo pausado, erro de E/S induzido por permissão, stream interrompido, reinício do central, corrupção descoberta durante leitura ou por scrub e corrupção de todas as réplicas de um bloco. A simulação de E/S representa falha de gravação na pasta temporária do storage. As permissões são alteradas apenas nos volumes descartáveis.

Antes de o controlador reportar `DEAD`, réplicas em nós `SUSPECT` já deixam de ser elegíveis para leitura e recuperação. Por isso, a restauração pode terminar antes de `DEAD`. A linha do tempo guarda separadamente os instantes da falha, cópia e restauração. Disponibilidade usa operações bem-sucedidas sobre tentativas e é calculada por tipo de operação. A integridade compara os arquivos efetivamente entregues com o SHA-256 de referência. Uma leitura recusada por corrupção afeta disponibilidade e não entrega conteúdo inválido.

Nos casos funcionais iniciais, a queda de um nó restaurou o arquivo de referência em **12,76 s** e a queda de dois nós com N=3 restaurou em **17,54 s**. A marca de `DEAD` ocorreu por volta de **28,9 s** nos dois casos. A corrupção detectada na leitura foi corrigida em **0,68 s**. Na execução de scrub com intervalo configurado em cinco segundos, a restauração foi confirmada em **3,09 s**. Esses tempos são observações individuais. Os dados das rodadas de desempenho trazem as repetições e os intervalos da campanha.

Em E9, entre a falha e a confirmação de `DEAD`, as três rodadas somaram **514 de 514 leituras bem-sucedidas** e **461 de 514 escritas bem-sucedidas**. O arquivo de referência voltou a N entre **9,72 s e 10,11 s**. A diferença entre os resultados de leitura e escrita é coerente com a possibilidade de ler de uma réplica sobrevivente e com a exigência de confirmar N réplicas na escrita.

[Linhas do tempo e eventos](linhas-do-tempo.csv) · [Séries de desempenho sob falha](series-temporais.csv) · [Registros de casos](funcionais-e-falhas.csv)

## 4. Escalabilidade e desempenho

Os clientes são persistentes e mantêm canais gRPC entre operações. A inicialização do ambiente e o aquecimento ficam fora das operações medidas. A campanha executa uma configuração por vez. O controle de admissão limita o crescimento de dados e os arquivos temporários são removidos ao fim da rodada. E1/E2 usam carga mista em janela curta. O denominador inclui o escoamento das operações admitidas na janela. E3/E5/E6 medem lotes de operações de leitura e escrita. E4 mede as consultas e o reinício após semeadura. E8/E9 mantêm a carga durante o evento.

A tabela mostra média e margem do intervalo de confiança de 95% pela distribuição t de Student quando há pelo menos três rodadas independentes completas. Latência e percentis são calculados sobre operações bem-sucedidas. As operações que falharam entram na taxa de disponibilidade. A análise mantém dados de rodadas parciais e pilotos em arquivos próprios. Eles podem ser inspecionados, mas ficam fora das médias da campanha.

A campanha registrou **110 rodadas completas em 30 configurações**. E1 e E2 têm cinco repetições por configuração. As demais configurações completas têm três. A verificação da cobertura separa quatro faixas com limite documentado.

@CAMPANHA@

[Comparação das fases de E9](fases-e9.csv)

### Cobertura e limites da campanha

@LIMITES@

@FIGURAS@

[Medidas por rodada e cliente](metricas-por-rodada.csv) · [Médias, percentis e IC de 95%](medias-e-ic95.csv) · [Cobertura e resultados parciais](cobertura.csv) · [Microbenchmark de SHA-256 e AES-GCM](../evidencias/microbench-hash.json)

## 5. Problemas, correções e limitações

- **Infraestrutura.** Os pools padrão de sub-redes do Docker estavam esgotados. Os projetos de avaliação passaram a usar uma sub-rede explícita, própria de cada rodada. O primeiro teste de reinício manteve a porta antiga publicada no host. O reteste redescobriu a porta e confirmou a mesma identidade do arquivo, a mesma versão e o SHA-256 após o retorno.
- **Executor.** A primeira montagem do RPC de quórum omitiu o valor explícito `ENCRYPTION_NONE`. O central rejeitou a requisição como esperado pelo contrato. O reteste inclui o campo e confirma a versão publicada com um recibo e estado sub-replicado.
- **Produto.** O drain inicial indicava conclusão sem repor o bloco fora do nó. A correção valida a cópia nova, troca a localização nos metadados e só depois libera o descarte físico. Os retestes em Docker passaram com N=1 e N=3, incluindo leitura íntegra depois de desligar o nó drenado.
- **Observabilidade.** A versão inicial não publica o endpoint de métricas do central no ponto de entrada usado pelo Compose. Para esse componente, a coleta usa recursos do contêiner, logs e gRPC de estado. O volume copiado vem dos logs de `storage.block_copied` e é confrontado com o inventário.
- **Limites de comparação.** Os domínios de falha são simulados e o mesmo host executa o gerador. As janelas curtas limitam a resolução dos resultados, especialmente em operações com baixa frequência. Amostras de rede e disco por contêiner são cumulativas. O limite de cópias simultâneas do SD-Drive controla concorrência. Sua variação em E7 mede esse fator.

[Registro de problemas, correções e desvios](../INCIDENTES.md)

## 6. Análise crítica

O central é dependência para alocação, confirmação e resolução de leitura. Sua queda causa indisponibilidade mesmo com os blocos nos storages. Com o mesmo volume, o reinício recupera o estado persistido, sujeito ao retorno dos registros dos storages. O sistema usa lease e versão esperada para coordenar escritores e publica o arquivo após obter o quórum por bloco. Em uma partição, a segurança da publicação exige recusar escritas que não consigam confirmar o quórum.

O posicionamento inicial usa a primeira combinação elegível de nós ordenados pelo ID. Esse critério pode concentrar gravações mesmo com mais storages. O ganho de capacidade lógica e a utilização imediata de um nó novo são medidas distintas. O SQLite serializa o estado completo e registra a transação inclusive em consultas. À medida que cresce o número de arquivos, esse caminho afeta a carga de metadados, o tempo de partida e a própria coleta de status. O gerador mantém blocos preparados e verifica SHA-256 do arquivo final. Arquivos grandes e vários clientes podem deslocar o gargalo para a memória do cliente.

Em E8, o sexto nó foi reconhecido em aproximadamente **1,18 s** na média das três rodadas. Nenhuma delas registrou uma primeira gravação nesse nó no período observado após o registro. A evidência sustenta descoberta sob carga. O resultado de posicionamento é compatível com a concentração nos primeiros nós elegíveis enquanto eles têm capacidade.

@INTERPRETACAO@

Para avaliar 10×, o primeiro passo seria distribuir os storages por discos e máquinas independentes, balancear a alocação e persistir metadados de forma incremental. Para 100×, seria necessário testar partição do namespace, controle de tráfego de recuperação e disponibilidade do serviço de metadados com redundância. Essas mudanças são hipóteses de arquitetura.

O HDFS também separa metadados de dados, mantém blocos replicados, recebe heartbeats e relatórios de blocos e recupera réplicas deficitárias. Seu posicionamento considera racks e sua gravação de blocos usa um pipeline entre DataNodes. O SD-Drive desta avaliação usa domínios de máquina e disco configurados e envia as réplicas diretamente do cliente. Esse contraste ajuda a identificar por que adicionar nós pode ter impactos diferentes na rede e no posicionamento. [Documentação de arquitetura do Apache HDFS](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)

## 7. Anexos

- [Guia de execução, comandos e formato dos dados](../../README.md)
- [Matriz de rastreabilidade](../MATRIZ.md) e [checklist do enunciado](../CHECKLIST.md)
- [Dados brutos e logs da campanha](../evidencias/)
- [Integridade dos anexos](SHA256SUMS)
- [Scripts de execução](../rodar.sh), [cenários](../experimentos.py) e [gerador dos resultados](../analise.py)
