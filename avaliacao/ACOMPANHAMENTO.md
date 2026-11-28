# Acompanhamento da Parte 2

| Tarefa | Estado | Evidência ou próxima ação |
|---|---|---|
| T00 | Concluída | `parte2-inicial` aponta para `5dd9485efc67a526e5a9291cf9515d8417266183`. Branch local `parte2-testes`. Suíte da auditoria na mesma revisão: 230 testes passaram. |
| T01 | Concluída | O teste do ambiente subiu cinco nós, usou N=2 e confirmou ida e volta com SHA-256. A sub-rede explícita resolveu o esgotamento dos pools padrão do daemon. Inventário em `evidencias/pre-teste/ambiente.json`. |
| T02 | Concluída | Casos funcionais iniciais, complementares e retestes preservados. A suíte final registrou 234 aprovações. |
| T03 | Concluída | Linhas do tempo dos casos iniciais e retestes registrados. A primeira tentativa de reinício usava a porta anterior do Docker. O reteste passou com a porta atual. |
| T04 | Concluída | Correção no commit `675c433`, tag `parte2-avaliada`. Os retestes F07 com N=1 e N=3 passaram após confirmação do descarte físico. Queda e corrupção na leitura também passaram no candidato. |
| T05 | Concluída | Todas as famílias têm piloto. As sondagens de E4 e E7 identificaram limites de semeadura e recuperação para as faixas altas. |
| T06 | Concluída | 110 rodadas completas em 30 configurações. E1 e E2 têm cinco repetições por nível. Os demais níveis viáveis têm três. Quatro faixas têm justificativa e evidência em `evidencias/limites.json`. |
| T07 | Concluída | Relatório com as sete seções, fichas de testes, tabelas, gráficos e linhas do tempo. Cobertura e 2.374 arquivos de evidência conferidos pelo validador. Código revisado com a skill `estilo-codigo`. |

O envio ao GitHub fica a cargo do usuário. A branch local é `parte2-testes`. As tags locais são `parte2-inicial` e `parte2-avaliada`.

## Retomada

A análise lê `resultado.json` como marcador de conclusão. Para retomar a campanha com o mesmo perfil e o código original, extraia `src`, `proto` e `config.example.yaml` da tag `parte2-inicial` para uma pasta temporária e aponte `SD_PARTE2_FONTE` para ela. Execute apenas um benchmark por vez. Consulte o diretório de cada rodada antes de repetir um caso incompleto.

O teste F07 do candidato confirmou N réplicas fora do nó, o descarte físico no nó drenado e a leitura íntegra após a retirada. Para recalcular os resultados, siga os comandos de análise do README.

A auditoria final conferiu 4.251 agregados estatísticos e confirmou as contagens de E9 nos dados brutos. A ordem das categorias de E6 e E7 foi fixada. Duas regenerações com sementes de hash distintas produziram tabelas, figuras e relatório Markdown idênticos entre si. As tabelas e as evidências originais permaneceram iguais. As páginas alteradas do PDF foram renderizadas e conferidas novamente.

Na revisão seguinte, a vazão de re-replicação passou a usar os bytes copiados até a confirmação de N. O volume do log inteiro continua disponível em outra métrica. Foram acrescentadas as comparações por fase em E7 e E8 e as fichas dos casos. Os pilotos E4/E7 usam o mesmo corte de 180 s. O PDF foi atualizado com os dados existentes, sem novas rodadas. A medição de limite de banda em E7 e a cobertura de latência durante a cópia em E9 continuam parciais.

A revisão dos logs de E9 identificou 53 escritas rejeitadas antes do início da cópia. As três rodadas registraram incompatibilidade entre os IDs dos nós e a validação da nova tentativa. A revisão de E1 confirmou ausência de tráfego de dados nos nós adicionais. O relatório atual registra esses resultados e delimita a latência após a recuperação do arquivo de referência. A análise reutiliza as evidências já coletadas.

Uma rodada diagnóstica de E9 com UUIDs fixos confirmou as 17 escritas iniciadas entre a queda e a primeira cópia. Dezesseis terminaram antes de `SUSPECT`. O código da tag congelada, a imagem e a ordem dos nós foram preservados. A rodada ficou separada dos agregados, com evidências em `relatorio/evidencias-e9-uuid.zip`.
