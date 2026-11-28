# Checklist do enunciado

- [x] Versão original identificada por tag local (`parte2-inicial`) e correção de drain identificada por tag local (`parte2-avaliada`).
- [x] Cluster de pelo menos um central e cinco storages (`docker-compose.yml` e ambiente de avaliação).
- [x] Matriz de testes com esperado, observado e evidência ([MATRIZ.md](MATRIZ.md) e fichas no relatório).
- [x] Cenários de queda, corrupção e recuperação com verificação de hashes.
- [x] Evidência de falha inicial (`F07-drain`, `F08-quorum`, `F10`) e respectivos retestes preservada.
- [x] E1 a E9 com três repetições válidas por configuração viável (110 rodadas completas). E1 e E2 têm cinco repetições. As quatro faixas restantes têm justificativa individual com evidência em `evidencias/limites.json`.
- [x] Tabelas, figuras e linhas do tempo reproduzidas a partir das evidências finais.
- [x] Relatório final com as sete seções, links do PDF corrigidos e documento recompilado e validado.
- [x] Suíte automatizada com 234 testes aprovados, `analise.py validar` aprovado e manifesto `SHA256SUMS` atualizado para cobrir dados brutos, CSVs, gráficos e arquivos ZIP.
- [x] Gravação replicada, leitura, queda, recuperação e corrupção reproduzíveis pelos casos do executor (`avaliacao/rodar.sh`).
- [x] `README.md` e `avaliacao/requirements.txt` atualizados para reprodução em clone limpo.
- [ ] Continuidade de escrita sob queda com nós suficientes na campanha principal: E9 confirmou 0/53 com IDs fora do contrato (`no-01..05`) e 17/17 em uma rodada diagnóstica com UUIDs fixos (`evidencias-e9-uuid.zip`). A condição com UUIDs tem uma rodada.
- [ ] Consolidar as alterações locais da entrega em commit e publicar branch e tags (`parte2-inicial`, `parte2-avaliada`) no repositório remoto `origin`.
- [ ] Confirmar entrega do relatório técnico da Parte 1 (caso exigido junto ao repositório final) e da demonstração prática (vídeo ou apresentação).
