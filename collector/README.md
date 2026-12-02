# Coletor automático

Bundle do coletor do Rift Callouts (`src/collector/ghRun.ts`), rodado pelo workflow `coletar.yml`
a cada 6 horas. Usa a chave da Riot guardada no segredo `RIOT_API_KEY` do repositório
(Settings → Secrets and variables → Actions). Resultado: release `stats`
(`stats.json` = estatísticas somadas do patch, `status.json` = última execução).
