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

Na fase de medição da campanha, **4.987/4.987 operações de leitura** concluíram com sucesso e verificação de SHA-256. A contagem é por operação, com leituras repetidas do mesmo arquivo, e usa apenas rodadas completas. Aquecimentos, pilotos e testes funcionais ficam fora desse total.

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

| Experimento | Configuração | Completas/rodadas | Leitura (MB/s) | Escrita (MB/s) | Medida específica |
|---|---|---:|---:|---:|---|
| E1 | nos-12 | 5/5 | 95,15 ± 36,07 | 96,10 ± 36,82 | — |
| E1 | nos-3 | 5/5 | 93,10 ± 28,17 | 90,84 ± 29,54 | — |
| E1 | nos-5 | 5/5 | 84,73 ± 47,25 | 84,06 ± 49,21 | — |
| E1 | nos-8 | 5/5 | 85,32 ± 30,58 | 83,42 ± 32,23 | — |
| E2 | clientes-1 | 5/6 | 39,96 ± 13,77 | 40,95 ± 14,50 | — |
| E2 | clientes-16 | 5/5 | 72,69 ± 44,46 | 73,23 ± 38,09 | — |
| E2 | clientes-2 | 5/5 | 70,35 ± 24,91 | 69,36 ± 25,64 | — |
| E2 | clientes-32 | 5/5 | 86,26 ± 26,20 | 74,24 ± 32,97 | — |
| E2 | clientes-4 | 5/5 | 79,41 ± 21,16 | 79,40 ± 21,16 | — |
| E2 | clientes-8 | 5/5 | 90,59 ± 46,39 | 88,42 ± 49,27 | — |
| E3 | bytes-1000 | 3/3 | 0,29 ± 0,27 | 0,06 ± 0,03 | — |
| E3 | bytes-100000 | 3/3 | 25,31 ± 26,02 | 4,02 ± 4,64 | — |
| E3 | bytes-1000000 | 3/3 | 93,72 ± 74,49 | 29,36 ± 30,96 | — |
| E3 | bytes-10000000 | 3/3 | 119,14 ± 56,67 | 91,87 ± 43,70 | — |
| E3 | bytes-100000000 | 3/3 | 125,20 ± 75,30 | 93,72 ± 118,99 | — |
| E3 | bytes-1000000000 | 3/3 | 110,08 ± 63,72 | 85,10 ± 36,59 | — |
| E4 | arquivos-1000 | 3/3 | - | - | 85,06 ± 81,76 ms de listagem |
| E5 | replicas-1 | 3/3 | 121,52 ± 83,41 | 119,62 ± 121,46 | 1,00 ± 0,00 × de espaço |
| E5 | replicas-2 | 3/3 | 124,43 ± 79,83 | 96,80 ± 105,21 | 2,00 ± 0,00 × de espaço |
| E5 | replicas-3 | 3/3 | 127,76 ± 63,03 | 95,90 ± 46,58 | 3,00 ± 0,00 × de espaço |
| E5 | replicas-4 | 3/3 | 126,16 ± 68,17 | 60,21 ± 55,02 | 4,00 ± 0,00 × de espaço |
| E6 | cifrado | 3/3 | 119,85 ± 66,71 | 71,48 ± 57,20 | — |
| E6 | leitura-servidor-off | 3/3 | 165,42 ± 94,78 | 85,65 ± 43,00 | — |
| E6 | padrao | 3/3 | 145,45 ± 2,74 | 81,71 ± 85,94 | — |
| E7 | copias-1 | 3/3 | 1,12 ± 0,33 | 1,08 ± 0,28 | 140,58 ± 112,86 s até N |
| E7 | nos-8 | 3/3 | 1,04 ± 0,32 | 0,99 ± 0,26 | 120,35 ± 122,24 s até N |
| E7 | volume-1gb | 3/3 | 1,07 ± 0,36 | 1,02 ± 0,33 | 104,79 ± 75,32 s até N |
| E7 | volume-500mb | 3/3 | 1,19 ± 0,02 | 1,09 ± 0,04 | 51,39 ± 10,63 s até N |
| E8 | entrada | 3/3 | 10,23 ± 0,06 | 10,10 ± 0,22 | 1,18 ± 0,03 s até registro |
| E9 | queda | 3/3 | 5,91 ± 0,15 | 5,38 ± 0,10 | 9,98 ± 0,55 s até N |

### Latência, recursos e recuperação

A tabela detalha medidas que complementam a vazão. Ela indica o número de rodadas com cada medida.

| Cenário | Medida | Média e margem do IC de 95% | Rodadas |
|---|---|---:|---:|
| E2 / clientes-8 | Latência média (ms) | 492,41 ± 288,81 | 5 |
| E2 / clientes-8 | Latência p95 (ms) | 934,42 ± 734,36 | 5 |
| E2 / clientes-16 | Latência média (ms) | 1095,99 ± 607,25 | 5 |
| E2 / clientes-16 | Latência p95 (ms) | 2274,76 ± 1406,27 | 5 |
| E3 / bytes-1000 | Leituras (operações/s) | 291,59 ± 272,27 | 3 |
| E3 / bytes-1000 | Latência de leitura (ms) | 3,72 ± 2,88 | 3 |
| E3 / bytes-1000 | Escritas (operações/s) | 57,95 ± 28,57 | 3 |
| E3 / bytes-1000 | Latência de escrita (ms) | 17,69 ± 8,24 | 3 |
| E3 / bytes-100000000 | Latência de leitura (ms) | 836,30 ± 579,41 | 3 |
| E3 / bytes-100000000 | Latência de escrita (ms) | 1413,39 ± 2530,09 | 3 |
| E4 / arquivos-1000 | Consulta de metadados (ms) | 81,51 ± 84,80 | 3 |
| E4 / arquivos-1000 | Reinício até consulta válida (ms) | 3040,63 ± 1726,34 | 3 |
| E4 / arquivos-1000 | Pico amostrado de memória do central (MiB) | 57,57 ± 5,81 | 3 |
| E5 / replicas-1 | Tempo por escrita (ms) | 97,87 ± 130,04 | 3 |
| E5 / replicas-2 | Tempo por escrita (ms) | 124,12 ± 177,83 | 3 |
| E5 / replicas-3 | Tempo por escrita (ms) | 107,36 ± 58,68 | 3 |
| E5 / replicas-4 | Tempo por escrita (ms) | 183,36 ± 178,85 | 3 |
| E6 / padrao | CPU do central (%) | 1,76 ± 2,22 | 3 |
| E6 / padrao | CPU do storage-1 (%) | 19,84 ± 18,65 | 3 |
| E6 / padrao | CPU do gerador (%) | 15,14 (n=1, sem IC) | 1 |
| E6 / cifrado | CPU do central (%) | 1,76 ± 2,10 | 3 |
| E6 / cifrado | CPU do storage-1 (%) | 18,69 ± 23,86 | 3 |
| E6 / cifrado | CPU do gerador (%) | 17,69 (n=2, sem IC) | 2 |
| E6 / leitura-servidor-off | CPU do central (%) | 2,86 ± 2,09 | 3 |
| E6 / leitura-servidor-off | CPU do storage-1 (%) | 21,55 ± 13,65 | 3 |
| E7 / volume-500mb | Vazão de re-replicação (MB/s) | 9,91 ± 2,15 | 3 |
| E7 / volume-1gb | Vazão de re-replicação (MB/s) | 10,14 ± 6,89 | 3 |
| E7 / nos-8 | Vazão de re-replicação (MB/s) | 9,59 ± 11,39 | 3 |
| E7 / copias-1 | Vazão de re-replicação (MB/s) | 7,83 ± 7,67 | 3 |
| E7 / volume-1gb | Janela observada abaixo de N (s) | 104,34 ± 75,11 | 3 |
| E9 / queda | Janela observada abaixo de N (s) | 9,70 ± 0,56 | 3 |
| E9 / queda | Vazão de re-replicação até N (MB/s) | 0,20 ± 0,01 | 3 |

| E1 | Componente | CPU (%) | Memória (MiB) | Disco (MB) | Rede (MB) |
|---|---|---:|---:|---:|---:|
| nos-3 | Central | 31,45 ± 13,08 (n=5) | 33,12 ± 3,05 (n=5) | 64,96 ± 27,46 (n=5) | 0,21 ± 0,07 (n=5) |
| nos-3 | Storage-1 | 86,84 ± 22,27 (n=5) | 91,04 ± 4,70 (n=5) | 575,46 ± 163,39 (n=5) | 1088,20 ± 317,90 (n=5) |
| nos-3 | Gerador | 161,48 ± 38,43 (n=5) | - | - | - |
| nos-12 | Central | 31,65 ± 17,50 (n=5) | 33,04 ± 2,01 (n=5) | 66,76 ± 51,01 (n=5) | 0,23 ± 0,07 (n=5) |
| nos-12 | Storage-1 | 82,32 ± 26,00 (n=5) | 94,31 ± 7,20 (n=5) | 612,39 ± 229,10 (n=5) | 1122,72 ± 405,60 (n=5) |
| nos-12 | Gerador | 160,59 ± 45,89 (n=5) | - | - | - |

Para CPU, apresenta-se a média das amostras por rodada. 100% corresponde a uma CPU lógica ocupada. Memória usa o pico observado por rodada. Disco e rede são variações dos contadores acumulados dos contêineres, em MB decimais. A tabela E1 inclui o central, um storage de referência e a CPU do gerador. As medições por cliente e por nó ficam no CSV. O momento da amostragem e a execução compartilhada limitam o diagnóstico de gargalos.

Em E1, os contadores de dados da aplicação registram volume recebido, enviado em leitura e enviado em cópia. Cada célula apresenta os três valores nessa ordem, em MB decimais acumulados nas rodadas do nível. Os nós adicionais aparecem somados. O zero representa ausência de tráfego de dados nesses contadores, que excluem os heartbeats. O traço indica que o nível tinha apenas três nós.

| Nós em E1 | Rodadas | Storage 1 | Storage 2 | Storage 3 | Nós adicionais |
|---|---:|---:|---:|---:|---:|
| 3 | 5 | 3820 / 3800 / 0 | 3820 / 0 / 0 | 3820 / 0 / 0 | - |
| 5 | 5 | 3500 / 3390 / 0 | 3500 / 0 / 0 | 3500 / 0 / 0 | 0 / 0 / 0 |
| 8 | 5 | 3610 / 3550 / 0 | 3610 / 0 / 0 | 3610 / 0 / 0 | 0 / 0 / 0 |
| 12 | 5 | 3970 / 3860 / 0 | 3970 / 0 / 0 | 3970 / 0 / 0 | 0 / 0 / 0 |

Em E3, a amostra de 1 KB obteve mais operações por segundo, com baixa vazão em MB/s. Uma operação de 100 MB levou mais tempo e transferiu mais dados. Em E4, o tempo de reinício vai do acionamento do central até a primeira consulta válida. Em E5, o espaço subiu proporcionalmente a N. As médias de leitura ficaram próximas, com intervalos amplos. Em E6, a coleta do gerador produziu uma rodada válida de CPU na configuração padrão, duas na cifrada e nenhuma na configuração leitura-servidor-off. A CPU do storage-1 e do central tem três rodadas por configuração.

### Desempenho dos clientes por fase

| Experimento | Fase | Operação | Rodadas com tentativas | Vazão (MB/s) | p95 (ms) | Sucesso (%) |
|---|---|---|---:|---:|---:|---:|
| E7 | Antes da falha | Leitura | 3 | 2,00 ± 0,21 | 21,79 ± 22,35 | 100,00 ± 0,00 |
| E7 | Antes da falha | Escrita | 3 | 2,00 ± 0,21 | 60,52 ± 89,74 | 100,00 ± 0,00 |
| E7 | Falha até N | Leitura | 3 | 1,06 ± 0,36 | 214,25 ± 310,93 | 100,00 ± 0,00 |
| E7 | Falha até N | Escrita | 3 | 1,01 ± 0,33 | 451,75 ± 585,34 | 94,99 ± 2,23 |
| E8 | Antes da entrada | Leitura | 3 | 10,53 ± 0,06 | 16,47 ± 0,26 | 100,00 ± 0,00 |
| E8 | Antes da entrada | Escrita | 3 | 10,20 ± 0,66 | 33,43 ± 19,39 | 100,00 ± 0,00 |
| E8 | Entrada até registro | Leitura | 3 | 10,16 ± 0,24 | 18,91 ± 3,20 | 100,00 ± 0,00 |
| E8 | Entrada até registro | Escrita | 3 | 10,16 ± 0,24 | 43,96 ± 8,38 | 100,00 ± 0,00 |
| E8 | Após registro | Leitura | 3 | 10,27 ± 0,37 | 16,02 ± 5,06 | 100,00 ± 0,00 |
| E8 | Após registro | Escrita | 3 | 10,27 ± 0,37 | 41,61 ± 9,19 | 100,00 ± 0,00 |
| E9 | Normal | Leitura | 3 | 10,67 ± 0,67 | 13,68 ± 1,44 | 100,00 ± 0,00 |
| E9 | Normal | Escrita | 3 | 10,34 ± 0,65 | 30,95 ± 2,99 | 100,00 ± 0,00 |
| E9 | Falha até início de cópia | Leitura | 3 | 1,70 ± 0,18 | 15,40 ± 2,96 | 100,00 ± 0,00 |
| E9 | Falha até início de cópia | Escrita | 3 | 0,00 ± 0,00 | - | 0,00 ± 0,00 |
| E9 | Cópia até N do arquivo | Leitura | 1 | 4,08 (n=1, sem IC) | 11,08 (n=1, sem IC) | 100,00 (n=1, sem IC) |
| E9 | Cópia até N do arquivo | Escrita | 0 | - | - | - |
| E9 | Após N do arquivo | Leitura | 3 | 7,38 ± 0,26 | 124,09 ± 5,33 | 100,00 ± 0,00 |
| E9 | Após N do arquivo | Escrita | 3 | 7,36 ± 0,20 | 241,46 ± 7,76 | 100,00 ± 0,00 |

As operações foram atribuídas à fase em que começaram. O p95 usa apenas operações bem-sucedidas. Um traço indica ausência de amostra. Em E7, no cenário de 1 GB, a vazão média dos clientes caiu de 2,00 para 1,06 MB/s em leitura e de 2,00 para 1,01 MB/s em escrita entre a fase normal e a janela da falha até N. A linha de base é curta e os ICs de latência são amplos.

Em E8, o p95 médio de leitura foi de 16,47 ms antes da entrada, 18,91 ms até o registro e 16,02 ms depois. Para escrita, os valores foram 33,43 ms, 43,96 ms e 41,61 ms. A comparação descreve as janelas observadas nas três rodadas. Nenhuma delas registrou uma primeira gravação no sexto nó.

Em E9, o p95 médio de escrita passou de **30,95 ms** em operação normal para **241,46 ms** após o retorno a N do arquivo de referência. Na leitura, passou de **13,68 para 124,09 ms**. O central registrou 37 outras cópias concluídas por rodada após esse marco. A carga terminou antes da última conclusão registrada em cada rodada, de modo que a fase medida ainda inclui cópias concorrentes e não fornece uma amostra após todas elas. A janela entre o início da primeira cópia e o retorno a N durou de 0,07 a 0,25 s, com amostras insuficientes para estimar a latência nessa janela.

Em E9, o arquivo de referência tinha 1 MB. A vazão de re-replicação usa o volume copiado no cluster **da falha até a confirmação de N para esse arquivo**. Cada rodada registrou 2 MB nessa janela e 39 MB no log após a falha, até o fim da coleta. As cópias posteriores não entram na taxa da janela curta. Em E7, o mesmo critério usa a confirmação de N do conjunto semeado e os volumes do cluster naquela janela.

[Fases de E7](fases-e7.csv) · [Fases de E8](fases-e8.csv) · [Fases de E9](fases-e9.csv)

### Cobertura e limites da campanha

- **E4 · arquivos-10000** (limitação documentada). O piloto admitiu 1.049 arquivos em 181,78 s e atingiu o orçamento de semeadura de 180 s. A campanha completa usou a maior faixa prescrita que coube nesse orçamento, de 1.000 arquivos. [Evidência](../evidencias/piloto/E4/arquivos-10000/rodada-1/resultado.json)
- **E4 · arquivos-100000** (limitação documentada). A faixa intermediária de 10.000 arquivos atingiu o orçamento da campanha a 1.049 arquivos. A faixa de 100.000 ficou fora desse orçamento e não foi iniciada. [Evidência](../evidencias/piloto/E4/arquivos-10000/rodada-1/resultado.json)
- **E7 · volume-5gb** (limitação documentada). A cota padrão recusou a última gravação aos 4,875 GB. Com cota lógica de 15 GB por nó, a semeadura de 5 GB terminou e a falha foi injetada. A restauração completa excedeu o limite de observação de 180 s. O mínimo permaneceu em duas réplicas e os logs registraram 537.748.736 bytes copiados no cluster. [Evidência](../evidencias/piloto-cota/E7/volume-5gb/rodada-1/resultado.json)
- **E7 · volume-10gb** (limitação documentada). A faixa intermediária de 5 GB, com cota ampliada e semeadura concluída, não restaurou N no horizonte da campanha. A faixa de 10 GB ficou fora desse orçamento e não foi iniciada. A maior faixa concluída em três rodadas foi 1 GB. [Evidência](../evidencias/piloto-cota/E7/volume-5gb/rodada-1/resultado.json)

O valor de 537.748.736 bytes em E7 inclui as cópias registradas após 180 s. A comparação dos pilotos na seção 5 aplica o mesmo corte às duas execuções.

### Gráficos da campanha

![E1](latex/imgs/E1.png)

![E2](latex/imgs/E2.png)

![E3](latex/imgs/E3.png)

![E4](latex/imgs/E4.png)

![E5](latex/imgs/E5.png)

![E6](latex/imgs/E6.png)

![E7](latex/imgs/E7.png)

![E8-linha-1](latex/imgs/E8-linha-1.png)

![E8](latex/imgs/E8.png)

![E9-linha-1](latex/imgs/E9-linha-1.png)

![E9](latex/imgs/E9.png)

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

**E1.** A base de três nós registrou 183,94 MB/s. As razões observadas foram 5 nós com 0,92× e eficiência de 55,1%, 8 nós com 0,92× e eficiência de 34,4%, 12 nós com 1,04× e eficiência de 26,0%. A eficiência usa a razão de escala em relação aos três nós. O crescimento ficou distante do linear neste host. As rodadas não demonstram aumento de vazão entre 3 e 12 nós nem localizam um ponto de saturação. A concentração de dados observada limita o uso dos nós adicionais.

**E2.** A primeira transição que atende ao critério de saturação observado foi de 8 para 16 clientes, com variação de -18,5% na vazão e +143,4% no p95. O critério usa ganho inferior a 10% e aumento de p95 de pelo menos 25%. A transição é candidata a ponto de saturação, com incerteza na vazão e no p95.

**E6.** Variação observada na vazão em relação à configuração padrão, com cifra na escrita -12,5%, cifra na leitura -17,6%, leitura sem a verificação adicional no storage +13,7%. A dispersão das rodadas e a cobertura limitada de CPU do gerador impedem quantificar com confiança o efeito isolado de cada recurso.

**E7.** O perfil de 1 GB, cinco nós e duas cópias simultâneas restaurou N em 104,8 s em média. As séries comparáveis registraram 51,4 s com 500 MB, 120,3 s com oito nós, 140,6 s com uma cópia por vez. A média aumentou de 500 MB para 1 GB, com incerteza na magnitude da diferença. A média com oito nós não diminuiu, e a dispersão impede concluir o efeito da adição de nós ou de variar a concorrência.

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
