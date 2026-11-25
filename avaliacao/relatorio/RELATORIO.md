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

| Caso | Resultado | Categoria | Evidência |
|---|---|---|---|
| F04-leitura | passou | — | [Resultado](../evidencias/falhas-candidato/F04-leitura/resultado.json) |
| F05-queda | passou | — | [Resultado](../evidencias/falhas-candidato/F05-queda/resultado.json) |
| F07-drain | passou | — | [Resultado](../evidencias/falhas-candidato/F07-drain/resultado.json) |
| F07-drain-unica | passou | — | [Resultado](../evidencias/falhas-candidato/F07-drain-unica/resultado.json) |
| F04-leitura | interrompido | infraestrutura experimental | [Resultado](../evidencias/falhas-candidato-interrompidas/F04-leitura/resultado.json) |
| F04-leitura | passou | — | [Resultado](../evidencias/falhas-iniciais/F04-leitura/resultado.json) |
| F04-scrub | passou | — | [Resultado](../evidencias/falhas-iniciais/F04-scrub/resultado.json) |
| F04-sem-fonte | passou | — | [Resultado](../evidencias/falhas-iniciais/F04-sem-fonte/resultado.json) |
| F05-n-menos-1 | passou | — | [Resultado](../evidencias/falhas-iniciais/F05-n-menos-1/resultado.json) |
| F05-queda | passou | — | [Resultado](../evidencias/falhas-iniciais/F05-queda/resultado.json) |
| F06 | passou | — | [Resultado](../evidencias/falhas-iniciais/F06/resultado.json) |
| F07-drain | falhou | produto | [Resultado](../evidencias/falhas-iniciais/F07-drain/resultado.json) |
| F10 | falhou | infraestrutura experimental | [Resultado](../evidencias/falhas-iniciais/F10/resultado.json) |
| F13-disco | passou | — | [Resultado](../evidencias/falhas-iniciais/F13-disco/resultado.json) |
| F13-lento | passou | — | [Resultado](../evidencias/falhas-iniciais/F13-lento/resultado.json) |
| F13-particao | passou | — | [Resultado](../evidencias/falhas-iniciais/F13-particao/resultado.json) |
| F13-stream | passou | — | [Resultado](../evidencias/falhas-iniciais/F13-stream/resultado.json) |
| F10 | passou | — | [Resultado](../evidencias/falhas-reteste-infra/F10/resultado.json) |
| F13-disco | passou | — | [Resultado](../evidencias/falhas-reteste-infra/F13-disco/resultado.json) |
| F01-F02 | passou | — | [Resultado](../evidencias/funcionais-complementares/F01-F02/resultado.json) |
| F03-disco | passou | — | [Resultado](../evidencias/funcionais-complementares/F03-disco/resultado.json) |
| F08-lease | passou | — | [Resultado](../evidencias/funcionais-complementares/F08-lease/resultado.json) |
| F09 | passou | — | [Resultado](../evidencias/funcionais-complementares/F09/resultado.json) |
| F01-F02 | passou | — | [Resultado](../evidencias/funcionais-inicial/F01-F02/resultado.json) |
| F03-dominios | passou | — | [Resultado](../evidencias/funcionais-inicial/F03-dominios/resultado.json) |
| F03-n1 | passou | — | [Resultado](../evidencias/funcionais-inicial/F03-n1/resultado.json) |
| F03-n2 | passou | — | [Resultado](../evidencias/funcionais-inicial/F03-n2/resultado.json) |
| F03-n3 | passou | — | [Resultado](../evidencias/funcionais-inicial/F03-n3/resultado.json) |
| F03-n4 | passou | — | [Resultado](../evidencias/funcionais-inicial/F03-n4/resultado.json) |
| F04-hash | passou | — | [Resultado](../evidencias/funcionais-inicial/F04-hash/resultado.json) |
| F07-espaco | passou | — | [Resultado](../evidencias/funcionais-inicial/F07-espaco/resultado.json) |
| F08-cas | passou | — | [Resultado](../evidencias/funcionais-inicial/F08-cas/resultado.json) |
| F08-quorum | falhou | instrumentação de teste | [Resultado](../evidencias/funcionais-inicial/F08-quorum/resultado.json) |
| F09 | passou | — | [Resultado](../evidencias/funcionais-inicial/F09/resultado.json) |
| F11-F12 | passou | — | [Resultado](../evidencias/funcionais-inicial/F11-F12/resultado.json) |
| F08-quorum | passou | — | [Resultado](../evidencias/funcionais-reteste/F08-quorum/resultado.json) |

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

| Experimento | Configuração | Completas/rodadas | Leitura (MB/s) | Escrita (MB/s) | Medida específica |
|---|---|---:|---:|---:|---|
| E1 | nos-12 | 5/5 | 95.15 ± 36.07 | 96.10 ± 36.82 | — |
| E1 | nos-3 | 5/5 | 93.10 ± 28.17 | 90.84 ± 29.54 | — |
| E1 | nos-5 | 5/5 | 84.73 ± 47.25 | 84.06 ± 49.21 | — |
| E1 | nos-8 | 5/5 | 85.32 ± 30.58 | 83.42 ± 32.23 | — |
| E2 | clientes-1 | 5/6 | 39.96 ± 13.77 | 40.95 ± 14.50 | — |
| E2 | clientes-16 | 5/5 | 72.69 ± 44.46 | 73.23 ± 38.09 | — |
| E2 | clientes-2 | 5/5 | 70.35 ± 24.91 | 69.36 ± 25.64 | — |
| E2 | clientes-32 | 5/5 | 86.26 ± 26.20 | 74.24 ± 32.97 | — |
| E2 | clientes-4 | 5/5 | 79.41 ± 21.16 | 79.40 ± 21.16 | — |
| E2 | clientes-8 | 5/5 | 90.59 ± 46.39 | 88.42 ± 49.27 | — |
| E3 | bytes-1000 | 3/3 | 0.29 ± 0.27 | 0.06 ± 0.03 | — |
| E3 | bytes-100000 | 3/3 | 25.31 ± 26.02 | 4.02 ± 4.64 | — |
| E3 | bytes-1000000 | 3/3 | 93.72 ± 74.49 | 29.36 ± 30.96 | — |
| E3 | bytes-10000000 | 3/3 | 119.14 ± 56.67 | 91.87 ± 43.70 | — |
| E3 | bytes-100000000 | 3/3 | 125.20 ± 75.30 | 93.72 ± 118.99 | — |
| E3 | bytes-1000000000 | 3/3 | 110.08 ± 63.72 | 85.10 ± 36.59 | — |
| E4 | arquivos-1000 | 3/3 | — | — | 85.06 ± 81.76 ms de listagem |
| E5 | replicas-1 | 3/3 | 121.52 ± 83.41 | 119.62 ± 121.46 | 1.00 ± 0.00 × de espaço |
| E5 | replicas-2 | 3/3 | 124.43 ± 79.83 | 96.80 ± 105.21 | 2.00 ± 0.00 × de espaço |
| E5 | replicas-3 | 3/3 | 127.76 ± 63.03 | 95.90 ± 46.58 | 3.00 ± 0.00 × de espaço |
| E5 | replicas-4 | 3/3 | 126.16 ± 68.17 | 60.21 ± 55.02 | 4.00 ± 0.00 × de espaço |
| E6 | cifrado | 3/3 | 119.85 ± 66.71 | 71.48 ± 57.20 | — |
| E6 | leitura-servidor-off | 3/3 | 165.42 ± 94.78 | 85.65 ± 43.00 | — |
| E6 | padrao | 3/3 | 145.45 ± 2.74 | 81.71 ± 85.94 | — |
| E7 | copias-1 | 3/3 | 1.12 ± 0.33 | 1.08 ± 0.28 | 140.58 ± 112.86 s até N |
| E7 | nos-8 | 3/3 | 1.04 ± 0.32 | 0.99 ± 0.26 | 120.35 ± 122.24 s até N |
| E7 | volume-1gb | 3/3 | 1.07 ± 0.36 | 1.02 ± 0.33 | 104.79 ± 75.32 s até N |
| E7 | volume-500mb | 3/3 | 1.19 ± 0.02 | 1.09 ± 0.04 | 51.39 ± 10.63 s até N |
| E8 | entrada | 3/3 | 10.23 ± 0.06 | 10.10 ± 0.22 | 1.18 ± 0.03 s até registro |
| E9 | queda | 3/3 | 5.91 ± 0.15 | 5.38 ± 0.10 | 9.98 ± 0.55 s até N |

[Comparação das fases de E9](fases-e9.csv)

### Cobertura e limites da campanha

- **E4 · arquivos-10000** (limitação documentada). O piloto admitiu 1.049 arquivos em 181,78 s e atingiu o orçamento de semeadura de 180 s. A campanha completa usou a maior faixa prescrita que coube nesse orçamento, de 1.000 arquivos. [Evidência](../evidencias/piloto/E4/arquivos-10000/rodada-1/resultado.json)
- **E4 · arquivos-100000** (limitação documentada). A faixa intermediária de 10.000 arquivos atingiu o orçamento da campanha a 1.049 arquivos. A faixa de 100.000 ficou fora desse orçamento e não foi iniciada. [Evidência](../evidencias/piloto/E4/arquivos-10000/rodada-1/resultado.json)
- **E7 · volume-5gb** (limitação documentada). A cota padrão recusou a última gravação aos 4,875 GB. Com cota lógica de 15 GB por nó, a semeadura de 5 GB terminou e a falha foi injetada. A restauração completa excedeu o limite de observação de 180 s. O mínimo permaneceu em duas réplicas e os logs registraram 537.748.736 bytes copiados no cluster. [Evidência](../evidencias/piloto-cota/E7/volume-5gb/rodada-1/resultado.json)
- **E7 · volume-10gb** (limitação documentada). A faixa intermediária de 5 GB, com cota ampliada e semeadura concluída, não restaurou N no horizonte da campanha. A faixa de 10 GB ficou fora desse orçamento e não foi iniciada. A maior faixa concluída em três rodadas foi 1 GB. [Evidência](../evidencias/piloto-cota/E7/volume-5gb/rodada-1/resultado.json)

![E1](E1.png)

![E2](E2.png)

![E3](E3.png)

![E4](E4.png)

![E5](E5.png)

![E6](E6.png)

![E7](E7.png)

![E8-linha-1](E8-linha-1.png)

![E8](E8.png)

![E9-linha-1](E9-linha-1.png)

![E9](E9.png)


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

**E1.** A base de três nós registrou 183.94 MB/s. A expansão produziu 5 nós com 0.92× e eficiência de 55.1%, 8 nós com 0.92× e eficiência de 34.4%, 12 nós com 1.04× e eficiência de 26.0%. A eficiência usa a razão de escala em relação aos três nós.
**E2.** A primeira transição que atende ao critério de saturação observado foi de 8 para 16 clientes, com variação de -18.5% na vazão e +143.4% no p95. O critério usa ganho inferior a 10% e aumento de p95 de pelo menos 25%.
**E6.** Variação observada na vazão em relação à configuração padrão, com cifra na escrita -12.5%, cifra na leitura -17.6%, leitura sem a verificação adicional no storage +13.7%. Consulte a CPU e os ICs por componente antes de atribuir efeito causal.
**E7.** O perfil de 1 GB, cinco nós e duas cópias simultâneas restaurou N em 104.8 s em média. As séries comparáveis registraram 51.4 s com 500 MB, 120.3 s com oito nós, 140.6 s com uma cópia por vez. A variação entre rodadas aparece nos intervalos da tabela.

Para avaliar 10×, o primeiro passo seria distribuir os storages por discos e máquinas independentes, balancear a alocação e persistir metadados de forma incremental. Para 100×, seria necessário testar partição do namespace, controle de tráfego de recuperação e disponibilidade do serviço de metadados com redundância. Essas mudanças são hipóteses de arquitetura.

O HDFS também separa metadados de dados, mantém blocos replicados, recebe heartbeats e relatórios de blocos e recupera réplicas deficitárias. Seu posicionamento considera racks e sua gravação de blocos usa um pipeline entre DataNodes. O SD-Drive desta avaliação usa domínios de máquina e disco configurados e envia as réplicas diretamente do cliente. Esse contraste ajuda a identificar por que adicionar nós pode ter impactos diferentes na rede e no posicionamento. [Documentação de arquitetura do Apache HDFS](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)

## 7. Anexos

- [Guia de execução, comandos e formato dos dados](../../README.md)
- [Matriz de rastreabilidade](../MATRIZ.md) e [checklist do enunciado](../CHECKLIST.md)
- [Dados brutos e logs da campanha](../evidencias/)
- [Integridade dos anexos](SHA256SUMS)
- [Scripts de execução](../rodar.sh), [cenários](../experimentos.py) e [gerador dos resultados](../analise.py)
