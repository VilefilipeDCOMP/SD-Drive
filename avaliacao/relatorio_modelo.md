# SD-Drive · relatório de testes e avaliação

**Universidade Federal de Sergipe · COMP0470 · Sistemas Distribuídos**

**Professor** Rafael Oliveira Vasconcelos · **Entrega** 30/11/2026

## Introdução

O SD-Drive divide arquivos em blocos e mantém réplicas em diferentes nós. O central coordena a alocação e a consulta das réplicas, enquanto os clientes transferem os blocos diretamente aos nós de armazenamento. Esta avaliação verifica a integridade dos dados, a disponibilidade sob falha e a variação de desempenho com a escala. Os experimentos E1 a E9 seguem o enunciado da disciplina.

## 1. Ambiente e versão

A base de avaliação é a tag local `parte2-inicial`, no commit `5dd9485efc67a526e5a9291cf9515d8417266183`. O cluster de referência tem um central e cinco storages. Todos os contêineres e o gerador de carga compartilham o host. Cada storage tem volume próprio e identificadores distintos de máquina e disco simulados. O host tem Intel Core i5-10600KF com seis núcleos e doze CPUs lógicas, aproximadamente 15 GiB de RAM e NVMe com Btrfs. O preflight registrou o espaço e a memória disponíveis no momento da medição, o ID da imagem, as versões do Docker, Compose, Python e das dependências. [Inventário e pré-teste](../evidencias/pre-teste/ambiente.json)

| Item | Ambiente medido |
|---|---|
| CPU e memória | Intel Core i5-10600KF, 6 núcleos, 12 CPUs lógicas, cerca de 15 GiB de RAM e 7,81 GiB disponíveis no pré-teste |
| Armazenamento | NVMe com Btrfs, 86,2 GiB livres no pré-teste. Escrita direta de 256 MiB com sincronização final: 1,8 GB/s em uma execução |
| Rede de referência | TCP no loopback do host: média de 9.245 MB/s em três transferências de 128 MiB, IC de 95% de 6.986 a 11.505 MB/s. RTT médio de 0,017 ms em cinco pings |
| Topologia | Um central e cinco storages no cenário base. E1 usa até 12 storages. Todos os componentes e o gerador compartilham o host físico |
| Software | Linux 7.3.5, Docker 29.10.0, Compose 5.8.0, Python 3.13.7 no gerador, Python 3.12.16 no servidor, gRPC 1.85.3 e Protobuf 7.36.2 |

As referências de rede medem comunicação entre processos do mesmo host. O tráfego da aplicação foi amostrado por `docker stats`. A referência de disco tem uma execução e o ping registra cinco sondagens de uma só sessão, com RTT de 0,014 a 0,022 ms. Essas medidas caracterizam o ambiente e não representam o desempenho de máquinas físicas distintas.

O central reúne o `MetadataService` e o `ControlService`. O cliente usa gRPC para obter destinos e transfere blocos diretamente aos storages. Os metadados são persistidos em SQLite WAL. A configuração padrão usa três réplicas, quórum de escrita igual a N, heartbeat de três segundos, suspeita após dez segundos e morte após trinta segundos. Os cenários de quórum, escala e scrub registram seus parâmetros próprios.

A campanha de desempenho mantém a base original em todas as comparações. A tag `parte2-avaliada`, commit `675c433ca4fa51ad608f8a0fd3012ed530cc4f86`, identifica a versão corrigida usada nos retestes de drain, queda e corrupção.

## 2. Testes funcionais

O teste usa a CLI para confirmar a interface pública e a API para conferir o resultado de forma estruturada. Os oráculos comparam SHA-256, versão, identificadores, estado e quantidade de réplicas válidas por bloco. Os casos negativos registram erro e conferem que o arquivo incompleto ou inválido ficou ausente. Os resultados incluem a primeira execução e os retestes.

A suíte final passou com **234 testes**. Ela inclui testes do produto, regressão do drain e verificações dos cálculos estatísticos e da ordenação de recuperação. [Saída da suíte](../evidencias/pytest-final.txt)

@FUNCIONAIS@

O F04-leitura interrompido recebeu `SIGTERM` no executor e foi refeito com sucesso. No F10 inicial, o teste continuou consultando a porta anterior do central após sua recriação. Em F08-quorum, o RPC omitiu o enum de criptografia e o servidor recusou a alocação. Os dois testes passaram após os ajustes no executor. Em F07-drain, o produto deixou o bloco no nó em drenagem e o teste expirou sem confirmar N réplicas em outros nós. A causa e a correção constam na seção 5.

### Fichas dos casos

As observações abaixo usam a execução concluída ou o reteste. O histórico de tentativas e as evidências individuais estão na tabela anterior. A [matriz de rastreabilidade](../MATRIZ.md) vincula os casos aos requisitos RF1 a RF12.

| Caso | Objetivo e procedimento | Esperado | Obtido |
|---|---|---|---|
| F01-F02 | Operar diretórios e arquivos pela CLI. Gravar, baixar, consultar, listar, mover, apagar e conferir paginação pela API. | Operações persistidas, conteúdo íntegro e metadados válidos. | SHA-256 e tamanho conferidos. Mudança de caminho, remoção e paginação confirmadas. |
| F03-n1 | Gravar com N=1 e inspecionar o inventário de blocos. | Uma réplica válida por bloco. | Uma réplica válida por bloco. |
| F03-n2 | Gravar com N=2 e inspecionar o inventário. | Duas réplicas em domínios distintos. | Duas réplicas em domínios distintos. |
| F03-n3 | Gravar com N=3 e inspecionar o inventário. | Três réplicas em domínios distintos. | Três réplicas em domínios distintos. |
| F03-n4 | Gravar com N=4 e inspecionar o inventário. | Quatro réplicas em domínios distintos. | Quatro réplicas em domínios distintos. |
| F03-dominios | Reduzir os domínios de máquina e tentar gravar com N=3. | Recusa por falta de destinos e arquivo ausente. | Destinos insuficientes. A consulta confirmou a ausência. |
| F03-disco | Repetir a tentativa com domínios de disco insuficientes. | Recusa por falta de destinos e arquivo ausente. | Destinos insuficientes. A consulta confirmou a ausência. |
| F04-hash | Enviar um bloco com SHA-256 incorreto e tentar consultá-lo. | Escrita recusada e bloco ausente. | A escrita foi rejeitada e a leitura respondeu `NOT_FOUND`. |
| F04-leitura | Corromper uma réplica, ler o bloco diretamente e baixar o arquivo. | Erro na réplica ruim, leitura válida e retorno a N. | `DATA_LOSS` na réplica, SHA-256 correto no download e N restabelecido. |
| F04-scrub | Corromper uma réplica e aguardar o escrutínio periódico antes de baixar. | Detecção sem depender de leitura e arquivo íntegro após reposição. | Scrub detectou, réplicas válidas foram confirmadas e o hash conferiu. |
| F04-sem-fonte | Corromper as três réplicas de um bloco e baixar. | Download recusado e destino ausente. | O cliente recusou o bloco e não produziu arquivo de saída. |
| F05-queda | Derrubar um nó com réplica durante carga. | Recuperar N e preservar o hash das operações confirmadas. | Recuperação em aproximadamente 12,76 s e hashes conferidos. |
| F05-n-menos-1 | Derrubar dois nós com réplicas, com N=3. | Recuperação com uma réplica sobrevivente. | N foi restaurado em aproximadamente 17,54 s e os hashes conferiram. |
| F06 | Adicionar um sexto nó e reiniciar um storage com bloco obsoleto. | Registro automático e remoção do bloco obsoleto. | O novo nó foi registrado, o bloco obsoleto foi removido e o válido foi mantido. |
| F07-drain | Pedir drenagem, verificar cópia e remoção local, desligar o nó e baixar. | Três réplicas fora do nó e arquivo íntegro. | O teste inicial expirou. No reteste, verificou as três réplicas e o hash. |
| F07-drain-unica | Drenar o nó com a única réplica do arquivo. | Confirmar a nova cópia antes do descarte. | O reteste confirmou reposição e SHA-256 após desligar o nó. |
| F07-espaco | Gravar 82.000 bytes e tentar gravar 91.000 bytes sob o limite configurado. | Primeira gravação aceita, segunda recusada. | A primeira gravação foi confirmada e o segundo arquivo ficou ausente. |
| F08-cas | Disputar a versão 1 com dois escritores e ler durante a disputa. | Um escritor publica a versão 2. Leituras sempre íntegras. | Um escritor confirmou a versão 2 e seis leituras passaram no oráculo. |
| F08-lease | Disputar alocação, esperar o lease expirar e tentar confirmar o upload antigo. | Novo lease permitido e confirmação antiga recusada. | Novo upload alocado, commit antigo `ABORTED` e arquivo ausente. |
| F08-quorum | Configurar W=1 e confirmar o upload com um recibo. | Versão confirmada e marcada como sub-replicada. | A tentativa com enum ausente falhou. O reteste confirmou a versão sub-replicada. |
| F09 | Gravar com AES-256-GCM e ler com chave correta, incorreta e ausente. | O bloco armazenado difere dos dados em claro e só a chave correta produz saída válida. | Hash cifrado distinto, hash original na leitura válida e ambas as tentativas inválidas recusadas. |
| F10 | Derrubar o central e reiniciá-lo com o mesmo volume. | Identidade, versão e conteúdo preservados. | `UNAVAILABLE` durante a queda. No reteste, a identidade, a versão e o hash foram preservados. |
| F11-F12 | Gravar um arquivo, consultar o estado e coletar métricas do storage. | Estado, capacidade e contador disponíveis. | Cinco nós ativos, um arquivo saudável e contador de armazenamento registrado. |
| F13-particao | Isolar um storage da rede sob carga. | Retorno a N e integridade dos arquivos confirmados. | Reposição em 12,70 s, com 27 hashes conferidos. |
| F13-lento | Pausar um processo de storage sob carga. | Retorno a N sem perda de arquivos confirmados. | Reposição em 12,55 s, com 25 hashes conferidos. |
| F13-disco | Retirar a permissão de escrita temporária e tentar gravar um bloco. | Escrita recusada, arquivo incompleto ausente e arquivo anterior íntegro. | Erro `INTERNAL`, arquivo incompleto ausente e SHA-256 anterior preservado. |
| F13-stream | Enviar parte do bloco e derrubar o storage antes do fim do stream. | Escrita recusada, arquivo incompleto ausente e anterior íntegro. | `UNAVAILABLE` na escrita, `NOT_FOUND` na consulta e hash anterior conferido. |

## 3. Tolerância a falhas

Cada sequência começa com um manifesto de dados conhecidos e réplicas verificadas. Após a injeção, são observados o mínimo de réplicas disponíveis, a detecção do alvo, as cópias e o retorno a N. A conferência de restauração em falhas de nó exclui as réplicas do alvo enquanto ele está isolado. Ao fim, o cliente baixa os arquivos de referência e, nos casos com carga contínua, confere também as escritas confirmadas.

A bateria cobre queda de um nó, queda de dois nós com N=3, partição de rede, processo pausado, erro de E/S induzido por permissão, stream interrompido, reinício do central, corrupção descoberta durante leitura ou por scrub e corrupção de todas as réplicas de um bloco. A simulação de E/S representa falha de gravação na pasta temporária do storage. As permissões são alteradas apenas nos volumes descartáveis.

Antes de o controlador reportar `DEAD`, réplicas em nós `SUSPECT` já deixam de ser elegíveis para leitura e recuperação. Por isso, a restauração pode terminar antes de `DEAD`. A linha do tempo guarda separadamente os instantes da falha, cópia e restauração. Disponibilidade usa operações bem-sucedidas sobre tentativas e é calculada por tipo de operação. A integridade compara os arquivos efetivamente entregues com o SHA-256 de referência. Uma leitura recusada por corrupção afeta disponibilidade e não entrega conteúdo inválido.

### Linhas do tempo por cenário

Os tempos são relativos à injeção da falha ou à solicitação de entrada ou drenagem. Cada linha descreve uma execução identificada pelo caso. A janela observada vai da primeira amostra abaixo de N até a confirmação de N. A cadência de amostragem limita sua precisão.

| Cenário | Sequência observada | Janela e resultado |
|---|---|---|
| F05-queda | Queda → N em 12,76 s → `DEAD` em 28,90 s. | Mínimo 2. Janela observada de 12,50 s. Hashes conferidos. |
| F05-n-menos-1 | Duas quedas → N em 17,54 s → primeira marca `DEAD` em 28,86 s. | Mínimo 1. Janela de 17,02 s. Hashes conferidos. |
| F13-particao | Isolamento → N em 12,70 s → `DEAD` em 28,89 s. | Mínimo 2. Janela de 12,50 s. 27/27 hashes corretos. |
| F13-lento | Pausa → N em 12,55 s → `DEAD` em 28,95 s. | Mínimo 2. Janela de 12,49 s. 25/25 hashes corretos. |
| F04-leitura | Corrupção → detecção em 0,26 s → N em 0,68 s. | Mínimo 2. Janela de 0,41 s. Leitura verificada. |
| F04-scrub | Corrupção → detecção em 2,94 s → N confirmado em 3,09 s. | A amostragem após a detecção já encontrou N. O hash conferiu. |
| F04-sem-fonte | Três cópias corrompidas → tentativa de leitura → recusa. | Sem fonte válida para restaurar. Nenhum arquivo foi entregue. |
| F06 | Entrada solicitada → registro em 1,17 s → reinício de outro storage → reconciliação. | Bloco obsoleto removido. Bloco válido e hash preservados. |
| F07-drain | Solicitação → limpeza na origem em 59,06 s no reteste com N=3 → desligamento → leitura. | N réplicas confirmadas em outros nós antes da retirada. SHA-256 correto. |
| F07-drain-unica | Solicitação → confirmação da cópia e remoção local no reteste com N=1 → desligamento. | Arquivo recuperado da nova réplica, com SHA-256 correto. |
| F10 | Queda → `UNAVAILABLE` → metadados voltam a responder em 1,63 s no reteste → registro dos nós e leitura. | Mesma identidade, versão e conteúdo. 1,63 s mede a retomada da consulta. |
| F13-disco | Pasta temporária sem escrita → `INTERNAL` → aborto → retorno da permissão. | Arquivo incompleto ausente. Arquivo anterior íntegro. |
| F13-stream | Envio parcial → queda → `UNAVAILABLE` → aborto → consulta `NOT_FOUND`. | Arquivo incompleto ausente. Arquivo anterior íntegro. |

Nas três rodadas originais de E9, o executor registrou os nós com identificadores como `no-01`, fora do formato UUID previsto no contrato. **Nenhuma das 53 escritas iniciadas entre a queda e a primeira cópia foi confirmada** nessa configuração. Houve 17, 18 e 18 falhas. Quatro dos cinco nós continuaram disponíveis, com N=3 e quórum W=3. Entre a primeira cópia e o retorno a N do arquivo de referência, a coleta registrou uma leitura e nenhuma tentativa de escrita.

O nó caído foi marcado como `SUSPECT` entre 9,60 e 9,83 s. O arquivo de referência voltou a N entre 9,72 e 10,11 s, após cair para duas réplicas. As primeiras escritas confirmadas após a falha começaram entre 10,19 e 10,58 s. Na janela mais longa, da queda até o executor confirmar `DEAD`, as três rodadas somaram **514/514 leituras íntegras (100%)** e **461/514 escritas confirmadas (89,69%)**. O executor confirmou `DEAD` entre 29,57 e 30,15 s, com parte da carga dessa janela já operando após a reposição do arquivo de referência.

@INTEGRIDADE@

[Operações de E9, rodada 1](../evidencias/campanha/E9/queda/rodada-1/operacoes.jsonl) · [Eventos de E9, rodada 1](../evidencias/campanha/E9/queda/rodada-1/eventos.jsonl) · [Log do central, rodada 1](../evidencias/campanha/E9/queda/rodada-1/central.log.gz)

[Linhas do tempo e eventos](linhas-do-tempo.csv) · [Séries de desempenho sob falha](series-temporais.csv) · [Registros de casos](funcionais-e-falhas.csv)

### Diagnóstico de E9 com UUIDs fixos

A rodada adicional usou o código congelado em `parte2-inicial` e a mesma imagem Docker da campanha. Foram mantidos cinco nós, N=3, W=3, dois clientes, arquivos de 1 MB e o parâmetro de janela de 6 s. O executor atribuiu UUIDs fixos que preservam a ordem de seleção dos nós. O alvo permaneceu o `storage-1`. Esta rodada diagnóstica fica fora dos agregados da campanha.

Com UUIDs, **17/17 escritas iniciadas entre a queda e a primeira cópia foram confirmadas**. Dessas, 16 terminaram antes de o nó ser marcado como `SUSPECT`, aos 9,90 s. A primeira escrita após a queda terminou em 1,20 s. O início da primeira cópia ocorreu aos 9,95 s e o arquivo de referência voltou a N aos 10,16 s. Na fase de medição, as 190 leituras e as 190 escritas concluíram com sucesso.

A continuidade de escrita foi observada nessa rodada, com aumento de latência. O p95 de escrita passou de 30,67 ms antes da queda para 1.253,41 ms entre a queda e a primeira cópia, considerando a fase de início da operação. Nenhuma operação dessa rodada registrou a rejeição de UUID observada na campanha original. [Manifesto, configuração, operações, eventos, logs e resumo do diagnóstico](evidencias-e9-uuid.zip)

## 4. Escalabilidade e desempenho

Os clientes são persistentes e mantêm canais gRPC entre operações. A inicialização do ambiente e o aquecimento ficam fora das operações medidas. A campanha executa uma configuração por vez. O controle de admissão limita o crescimento de dados e os arquivos temporários são removidos ao fim da rodada. E1/E2 usam carga mista em janela curta. O denominador inclui o escoamento das operações admitidas na janela. E3/E5/E6 medem lotes de operações de leitura e escrita. E4 mede as consultas e o reinício após semeadura. E8/E9 mantêm a carga durante o evento.

A tabela mostra média e margem do intervalo de confiança (IC) de 95% pela distribuição t de Student quando há pelo menos três rodadas completas com a medida. O p95 de cada rodada usa as operações bem-sucedidas. A disponibilidade inclui as tentativas que falharam. Rodadas parciais e pilotos ficam fora das médias da campanha. Alguns limites inferiores do IC simétrico ficam abaixo de zero, como o da vazão de escrita de 100 MB em E3. Para essas medidas fisicamente não negativas, o limite indica baixa precisão com a amostra disponível. Por isso, os intervalos permanecem como calculados.

A campanha registrou **110 rodadas completas em 30 configurações**. E1 e E2 têm cinco repetições válidas por configuração. A sexta tentativa de E2 com um cliente foi interrompida quando a campanha foi reiniciada para revisar o limite de observação de E7, ficou registrada e foi refeita. As demais configurações completas têm três repetições. Quatro faixas de escala ficaram limitadas.

@CAMPANHA@

### Latência, recursos e recuperação

A tabela detalha medidas que complementam a vazão. Ela indica o número de rodadas com cada medida.

@COMPLEMENTARES@

@RECURSOS@

Para CPU, apresenta-se a média das amostras por rodada. 100% corresponde a uma CPU lógica ocupada. Memória usa o pico observado por rodada. Disco e rede são variações dos contadores acumulados dos contêineres, em MB decimais. A tabela E1 inclui o central, um storage de referência e a CPU do gerador. As medições por cliente e por nó ficam no CSV. O momento da amostragem e a execução compartilhada limitam o diagnóstico de gargalos.

Em E1, os contadores de dados da aplicação registram volume recebido, enviado em leitura e enviado em cópia. Cada célula apresenta os três valores nessa ordem, em MB decimais acumulados nas rodadas do nível. Os nós adicionais aparecem somados. O zero representa ausência de tráfego de dados nesses contadores, que excluem os heartbeats. O traço indica que o nível tinha apenas três nós.

@TRAFEGO_E1@

Em E3, a amostra de 1 KB obteve mais operações por segundo, com baixa vazão em MB/s. Uma operação de 100 MB levou mais tempo e transferiu mais dados. Em E4, o tempo de reinício vai do acionamento do central até a primeira consulta válida. Em E5, o espaço subiu proporcionalmente a N. As médias de leitura ficaram próximas, com intervalos amplos. Em E6, a coleta do gerador produziu uma rodada válida de CPU na configuração padrão, duas na cifrada e nenhuma na configuração leitura-servidor-off. A CPU do storage-1 e do central tem três rodadas por configuração.

### Desempenho dos clientes por fase

@FASES@

As operações foram atribuídas à fase em que começaram. O p95 usa apenas operações bem-sucedidas. Um traço indica ausência de amostra. Em E7, no cenário de 1 GB, a vazão média dos clientes caiu de 2,00 para 1,06 MB/s em leitura e de 2,00 para 1,01 MB/s em escrita entre a fase normal e a janela da falha até N. A linha de base é curta e os ICs de latência são amplos.

Em E8, o p95 médio de leitura foi de 16,47 ms antes da entrada, 18,91 ms até o registro e 16,02 ms depois. Para escrita, os valores foram 33,43 ms, 43,96 ms e 41,61 ms. A comparação descreve as janelas observadas nas três rodadas. Nenhuma delas registrou uma primeira gravação no sexto nó.

Em E9, o p95 médio de escrita passou de **30,95 ms** em operação normal para **241,46 ms** após o retorno a N do arquivo de referência. Na leitura, passou de **13,68 para 124,09 ms**. O central registrou 37 outras cópias concluídas por rodada após esse marco. A carga terminou antes da última conclusão registrada em cada rodada, de modo que a fase medida ainda inclui cópias concorrentes e não fornece uma amostra após todas elas. A janela entre o início da primeira cópia e o retorno a N durou de 0,07 a 0,25 s, com amostras insuficientes para estimar a latência nessa janela.

Em E9, o arquivo de referência tinha 1 MB. A vazão de re-replicação usa o volume copiado no cluster **da falha até a confirmação de N para esse arquivo**. Cada rodada registrou 2 MB nessa janela e 39 MB no log após a falha, até o fim da coleta. As cópias posteriores não entram na taxa da janela curta. Em E7, o mesmo critério usa a confirmação de N do conjunto semeado e os volumes do cluster naquela janela.

[Fases de E7](fases-e7.csv) · [Fases de E8](fases-e8.csv) · [Fases de E9](fases-e9.csv)

### Cobertura e limites da campanha

@LIMITES@

O valor de 537.748.736 bytes em E7 inclui as cópias registradas após 180 s. A comparação dos pilotos na seção 5 aplica o mesmo corte às duas execuções.

### Gráficos da campanha

@FIGURAS@

[Medidas por rodada e cliente](metricas-por-rodada.csv) · [Médias, percentis e IC de 95%](medias-e-ic95.csv) · [Cobertura e resultados parciais](cobertura.csv) · [Microbenchmark de SHA-256 e AES-GCM](../evidencias/microbench-hash.json)

## 5. Problemas, correções e limitações

- **Infraestrutura.** Os pools padrão de sub-redes do Docker estavam esgotados. Os projetos de avaliação passaram a usar uma sub-rede explícita, própria de cada rodada. O primeiro teste de reinício manteve a porta antiga publicada no host. O reteste redescobriu a porta e confirmou a mesma identidade do arquivo, a mesma versão e o SHA-256 após o retorno.
- **Executor.** A primeira montagem do RPC de quórum omitiu o valor explícito `ENCRYPTION_NONE`. O central rejeitou a requisição como esperado pelo contrato. O reteste inclui o campo e confirma a versão publicada com um recibo e estado sub-replicado.
- **Produto.** O drain inicial indicava conclusão sem repor o bloco fora do nó. As réplicas do nó drenado continuavam elegíveis, então seus blocos não entravam na fila de cópia. A correção valida a cópia nova, troca a localização nos metadados e só depois libera o descarte físico. Os retestes em Docker passaram com N=1 e N=3, incluindo leitura íntegra depois de desligar o nó drenado.
- **Configuração experimental e validação.** O executor original de E9 forneceu identificadores fora do formato UUID previsto no contrato. O registro de nós aceitou esses valores e a realocação os rejeitou em `excluded_node_ids`. A rodada com UUIDs evitou a rejeição. A inconsistência entre registro e realocação permanece na versão avaliada.
- **Observabilidade.** A versão inicial não publica o endpoint de métricas do central no ponto de entrada usado pelo Compose. Para esse componente, a coleta usa recursos do contêiner, logs e gRPC de estado. O volume copiado vem dos logs de `storage.block_copied` e é confrontado com o inventário.
- **Análise.** A taxa de re-replicação dividia bytes copiados até o fim do log pelo tempo até N. O cálculo agora soma as cópias até a confirmação de N e guarda o total do log em outra coluna. A correção foi aplicada sobre os registros existentes.
- **Limites de comparação.** Os domínios de falha são simulados e o gerador compartilha o host. A duração das janelas e a ordem fixa influenciam comparações de efeitos pequenos. E7 variou a concorrência de cópias. O efeito de mudar o limite de banda ficou sem medição.

[Registro de problemas, correções e desvios](../INCIDENTES.md)

### Retestes exploratórios de E4 e E7

Os pilotos foram repetidos uma vez em condição de menor carga concorrente, com a tag `parte2-inicial` e o mesmo horizonte de 180 s. O E7 manteve cinco nós, três réplicas e 15 GB de cota lógica por nó.

| Medida | Piloto anterior | Reteste |
|---|---:|---:|
| E4, arquivos inseridos na tentativa de 10 mil | 1.049 | 1.437 |
| E4, primeiros mil arquivos | 163,93 s | 87,14 s |
| E7, semeadura de 5 GB | 73,5 s | 42,4 s |
| E7, bytes copiados até 180 s | 471.468.992 | 758.388.608 |
| E7, bytes no log após a falha, até fim da coleta | 537.748.736 | 808.720.256 |
| E7, mínimo de réplicas | 2 | 2 |

E4 inseriu 37% mais arquivos e continuou abaixo de 10 mil. Em E7, o volume copiado nos primeiros 180 s aumentou 61%. O retorno a N permaneceu fora da janela. A diferença é compatível com menor concorrência por recursos no host. Uma observação em cada condição limita a atribuição de causa. Os pilotos ficam fora das 110 rodadas completas. [Dados brutos e monitoramento do reteste](evidencias-reteste-host.zip)
## 6. Análise crítica

O central é dependência para alocação, confirmação e resolução de leitura. Sua queda causa indisponibilidade mesmo com os blocos nos storages. Com o mesmo volume, o reinício recupera o estado persistido, sujeito ao retorno dos registros dos storages. O sistema usa lease e versão esperada para coordenar escritores e publica o arquivo após obter o quórum por bloco. Em uma partição, a segurança da publicação exige recusar escritas que não consigam confirmar o quórum.

**E9.** As 53 escritas que falharam nas rodadas originais registraram o erro de alocação `Identificadores devem ser UUIDs textuais válidos`. Enquanto o nó caído consta como `ALIVE`, o central pode selecioná-lo. Após uma falha no envio, o cliente tenta realocar o upload com o ID desse nó em `excluded_node_ids`. A rejeição do ID impede essa nova tentativa na configuração original. As 16 escritas que terminaram antes de `SUSPECT` na rodada com UUIDs mostram que, nesse cenário, a escrita continuou antes da atualização de elegibilidade. Esse resultado sustenta a relação entre a rejeição e o formato dos IDs. A latência maior durante a falha e o número de rodadas limitam a generalização.

Em E1, os contadores mostram que os nós 1 a 3 receberam todas as escritas observadas e o nó 1 serviu todas as leituras. Os nós 4 a 12, quando presentes, registraram zero bytes de dados. O padrão acompanha a política de escolher a primeira combinação elegível por ID, que concentra as operações nos mesmos destinos. O teste acrescentou capacidade ao cluster, mas a carga não a utilizou e o ganho de vazão ficou sem demonstração. Os efeitos de CPU do central, do volume compartilhado e da rede não foram isolados.

O SQLite serializa o estado completo e registra a transação inclusive em consultas. À medida que cresce o número de arquivos, esse caminho afeta a carga de metadados, o tempo de partida e a própria coleta de status. O gerador mantém blocos preparados e verifica SHA-256 do arquivo final. Arquivos grandes e vários clientes podem deslocar o gargalo para a memória do cliente.

Em E8, o sexto nó foi reconhecido em aproximadamente **1,18 s** na média das três rodadas. Nenhuma delas registrou uma primeira gravação nesse nó no período observado após o registro. A evidência sustenta descoberta sob carga. O resultado de posicionamento é compatível com a concentração nos primeiros nós elegíveis enquanto eles têm capacidade.

@INTERPRETACAO@

Uma comparação exploratória das rodadas pelo método de Welch estimou os ICs de 95% abaixo. As comparações foram escolhidas após observar os dados, sem ajuste por multiplicidade. Todos os intervalos incluem zero. A amostra limita a precisão tanto sobre a magnitude quanto sobre a direção da diferença.

| Diferença entre configurações | IC de 95% |
|---|---|
| E1, 12 menos 3 nós, vazão total | -70,5 a +85,1 MB/s |
| E2, 16 menos 8 clientes, vazão total | -138,2 a +72,0 MB/s |
| E2, 16 menos 8 clientes, p95 | -56 a +2.737 ms |
| E6, leitura sem verificação adicional menos padrão, vazão | -74,7 a +114,6 MB/s |
| E7, 1 GB menos 500 MB, tempo até N | -19,9 a +126,7 s |
| E7, 8 menos 5 nós, tempo até N | -85,0 a +116,1 s |
Para avaliar 10×, o primeiro passo seria distribuir os storages por discos e máquinas independentes, balancear a alocação e persistir metadados de forma incremental. Para 100×, seria necessário testar partição do namespace, controle de tráfego de recuperação e disponibilidade do serviço de metadados com redundância. Essas mudanças são hipóteses de arquitetura.

O HDFS também separa metadados de dados, mantém blocos replicados, recebe heartbeats e relatórios de blocos e recupera réplicas deficitárias. Seu posicionamento considera racks e sua gravação de blocos usa um pipeline entre DataNodes. O SD-Drive desta avaliação usa domínios de máquina e disco configurados e envia as réplicas diretamente do cliente. Esse contraste ajuda a identificar por que adicionar nós pode ter impactos diferentes na rede e no posicionamento. [Documentação de arquitetura do Apache HDFS](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)

## Conclusões

Em E9, as rodadas com IDs fora do formato previsto confirmaram **0/53 escritas** entre a queda e a primeira cópia. Com UUIDs fixos, a rodada diagnóstica confirmou **17/17 escritas** iniciadas nessa fase, com 16 delas concluídas antes de `SUSPECT`. O resultado mostra continuidade de escrita no diagnóstico com os IDs previstos e preserva a evidência de inconsistência na validação da configuração original. A fase de falha elevou a latência de escrita mesmo na rodada com UUIDs. Uma rodada oferece evidência diagnóstica, com repetição insuficiente para uma conclusão geral sobre disponibilidade.

Em E1, os nós adicionais ficaram sem tráfego de dados e a expansão até doze nós ficou sem ganho de vazão demonstrado. Os testes confirmaram a correção do drain, concluíram a faixa de mil arquivos em E4 e recuperaram 1 GB em E7. Os pilotos posteriores reduziram o tempo de semeadura e aumentaram o volume copiado dentro da janela, com recuperação e inserção ainda incompletas nas faixas de 5 GB e 10 mil arquivos, respectivamente.

## 7. Anexos

O pacote de entrega reúne este PDF e as pastas de evidências. Extraia o pacote preservando a estrutura para que os caminhos relativos apontem para os anexos.

- [Guia de execução, comandos e formato dos dados](../../README.md)
- [Matriz de rastreabilidade](../MATRIZ.md) e [checklist do enunciado](../CHECKLIST.md)
- [Dados brutos e logs da campanha](../evidencias/)
- [Dados brutos do reteste exploratório](evidencias-reteste-host.zip)
- [Dados brutos de E9 com UUIDs fixos](evidencias-e9-uuid.zip)
- [Integridade dos anexos](SHA256SUMS)
- [Scripts de execução](../rodar.sh), [cenários](../experimentos.py) e [gerador dos resultados](../analise.py)
