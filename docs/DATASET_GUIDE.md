# Guia dos dados de microestrutura

Este documento descreve os dados gerados pelo **Market Microstructure Toolkit**, a
organização da pasta `ticks_dataset`, as principais variáveis e algumas aplicações
possíveis. Os arquivos de dados não são versionados no GitHub: eles são produzidos
localmente a partir dos WALs coletados no MetaTrader 5.

## 1. Visão geral

O pipeline transforma ticks e snapshots do livro de ofertas em quatro camadas:

1. **WAL**: registros binários originais, validados por CRC32.
2. **Raw**: ticks, níveis do livro e metadados de sessão decodificados.
3. **Derived**: barras de 1 segundo, features do livro, deltas de liquidez e OFI.
4. **Statistics**: correlações, quantis, regressões e estabilidade temporal.

Os Parquets são particionados, quando aplicável, no formato:

```text
symbol=ATIVO/date=AAAA-MM-DD/hour=HH/
```

Essa organização permite ler apenas os ativos e intervalos necessários, sem carregar
todo o conjunto na memória.

## 2. Retrato da amostra local

Os números abaixo correspondem ao processamento concluído em 20 de agosto de 2026.
Eles são um retrato da amostra local e mudarão quando novos WALs forem processados.

| Item | Valor |
|---|---:|
| Ativos | 7 |
| Símbolos | B3SA3, BOVA11, ITUB4, PETR4, PRIO3, VALE3 e WINV26 |
| Dias observados | 5 |
| Sessões no Stage 2 | 66 |
| Ticks | 6.908.778 |
| Níveis de livro | 16.868.060 |
| Snapshots/features de livro | 1.240.031 |
| Eventos genuínos de book | 1.226.974 |
| Deltas de liquidez | 6.834.580 |
| Eventos usados no Stage 3 | 1.212.663 |
| Features estatísticas | 48 |

Na continuidade entre arquivos, foram encontradas 303 transições contíguas, cinco
gaps e nenhum overlap. Um gap indica ausência observada entre arquivos e não deve ser
preenchido artificialmente sem uma hipótese explícita.

## 3. Estrutura da pasta

```text
ticks_dataset/
├── raw/
│   ├── ticks/
│   ├── book_levels/
│   └── sessions/
├── derived/
│   ├── tick_1s/
│   ├── book_features/
│   ├── book_features_stage2/
│   ├── book_deltas/
│   └── ofi/
├── statistics/
│   ├── correlations/
│   ├── quantiles/
│   ├── regressions/
│   └── stability/
└── reports/
    ├── summary.json
    ├── stage2_summary.json
    ├── stage3_summary.json
    ├── cross_file_continuity.csv
    └── stage3_feature_catalog.csv
```

## 4. Datasets brutos

### `raw/ticks`

Granularidade: **um registro por tick recebido**.

Principais grupos de campos:

- Identificação: `symbol`, `session_id`, `sequence`, `wal_version`.
- Tempo: `exchange_time_msc`, `ingest_wall_time_s`, `ingest_monotonic_us`.
- Cotação: `bid`, `ask`, `last`, `mid`, `spread`, `spread_bps`.
- Negócio: `is_trade`, `trade_volume`, `aggressor_side`, `signed_volume`.
- Qualidade: `quote_valid`, `is_locked_quote`, `is_crossed_quote`, `crc32`.
- Fluxo acumulado: `cvd_flag_based`.

O agressor é inferido a partir das flags fornecidas pelo feed. Registros ambíguos são
marcados por `ambiguous_trade` e não devem ser forçados para compra ou venda.

### `raw/book_levels`

Granularidade: **um nível de preço por snapshot do livro**.

As colunas `snapshot_sequence`, `side`, `price`, `quantity` e `level_rank`
identificam a posição e a quantidade observadas. Um snapshot completo contém várias
linhas, normalmente divididas entre `BID` e `ASK`.

Além das ofertas limitadas, o feed pode expor tipos como `BUY_MARKET` e
`SELL_MARKET`. O campo `book_state_hash` auxilia na identificação de estados iguais.

### `raw/sessions`

Granularidade: **um registro de proveniência por sessão gravada no WAL**.

Contém versão do terminal e do coletor, parâmetros de captura, identificação não
reversível da conta, servidor, corretora, offsets de horário e flags de configuração.
É a principal fonte para auditoria e reprodutibilidade da coleta.

## 5. Datasets derivados

### `derived/tick_1s`

Agrega os ticks em barras de um segundo. Inclui:

- número de eventos e negócios;
- contagens de compras, vendas e negócios ambíguos;
- volume comprador, vendedor e assinado;
- último bid, ask, negócio e mid;
- spread médio e mediano;
- CVD e retorno do mid.

É útil quando a análise evento a evento é desnecessariamente granular.

### `derived/book_features`

Granularidade: **um registro por snapshot do livro**.

Inclui melhor bid/ask, spread, mid, microprice, profundidade e desequilíbrio nos
níveis 1, 3, 5, 10 e 20. As flags `book_valid`, `is_locked_book` e
`is_crossed_book` permitem aplicar filtros de qualidade.

O desequilíbrio de profundidade é, conceitualmente:

```text
imbalance_k = (bid_depth_k - ask_depth_k) /
              (bid_depth_k + ask_depth_k)
```

Valores próximos de `+1` representam maior profundidade compradora; valores próximos
de `-1`, maior profundidade vendedora.

### `derived/book_features_stage2`

Amplia `book_features` com:

- preços futuros observados;
- retornos do mid em 100, 250, 500, 1.000, 2.000 e 5.000 ms;
- horizonte efetivamente realizado;
- OFI do melhor nível e OFI acumulado.

O preço futuro é o primeiro estado observado **em ou após** o horizonte solicitado.
Por isso, `realized_horizon_*_ms` deve ser usado para controlar observações esparsas.

### `derived/book_deltas`

Granularidade: **uma alteração de lado/preço entre dois snapshots consecutivos**.

`event_type` pode assumir:

- `NEW_LEVEL`: um novo preço apareceu;
- `ADD`: a quantidade aumentou no mesmo lado e preço;
- `REMOVE`: a quantidade diminuiu;
- `DELETE_LEVEL`: o nível desapareceu.

`delta_quantity` é positivo para aumento e negativo para redução. `REMOVE` significa
remoção de liquidez observada; não prova que houve cancelamento individual, pois o
feed não fornece necessariamente identificadores de ordens.

### `derived/ofi`

Contém o **Order Flow Imbalance** do melhor nível e proxies multinível para 1, 3 e
5 níveis, além de adições e remoções separadas por lado.

Os campos `ofi_l2_k*` são proxies baseados nas mudanças de liquidez observadas. Eles
não devem ser apresentados automaticamente como equivalentes a uma implementação
canônica de MLOFI sem validação adicional da definição e do feed.

### Script Stage 2 versão 2

`ticks_stage2_microstructure_v2.py` é uma variante independente do script original
`ticks_stage2_microstructure.py`. Ela usa as mesmas entradas, partições, métricas e
arquivos de saída, para que as duas versões possam ser comparadas no mesmo dataset.

Antes de reconstruir os deltas, a versão 2 filtra `raw/book_levels` para manter apenas
os níveis cujo `(symbol, session_id, snapshot_sequence)` corresponde a um evento de
book em `derived/book_features` (`sequence`). O filtro é vetorizado e evita percorrer
níveis órfãos na reconstrução. Os snapshots válidos continuam sendo processados pela
junção vetorizada por sessão.

A escrita também valida as chaves de partição `symbol`, `date` e `hour`. Se alguma
linha não tiver essas chaves, a execução falha com uma mensagem explícita em vez de
descartar silenciosamente linhas durante o agrupamento.

Para executar a variante 2:

```powershell
python ticks_stage2_microstructure_v2.py --dataset ticks_dataset
```

Para separar os resultados da pasta de entrada, informe `--output`:

```powershell
python ticks_stage2_microstructure_v2.py `
    --dataset ticks_dataset `
    --output ticks_dataset_stage2_v2
```

O ensaio de validação com seis arquivos de entrada produziu 12.870 linhas de features,
36.910 deltas e 12.831 linhas de OFI. As saídas particionadas e os relatórios ficaram
idênticos aos da versão original nesse conjunto. Um teste com um snapshot sem evento
correspondente confirmou que o nível órfão é ignorado sem alterar os deltas.

## 6. Resultados estatísticos

### `statistics/correlations`

Correlações de Pearson e Spearman por ativo-dia, feature e horizonte. Inclui tamanho
da amostra e o horizonte efetivamente realizado.

### `statistics/quantiles`

Divide cada feature em dez grupos e mede a distribuição dos retornos futuros. O campo
`top_minus_bottom_return_bps` resume a diferença entre os quantis extremos, enquanto
`quantile_monotonicity_spearman` mede a monotonicidade da resposta.

### `statistics/regressions`

Resultados de regressões OLS com covariância HAC/Newey-West. Inclui coeficientes,
erros-padrão robustos, intervalos de confiança, R² e valores-p ajustados pelo método
Benjamini-Hochberg (`p_value_fdr_bh`).

### `statistics/stability`

Resume a estabilidade das correlações entre dias e horas. Inclui consistência de
sinal e intervalo de confiança bootstrap por dia.

Na execução atual foram produzidas:

| Resultado | Linhas |
|---|---:|
| Correlações | 8.172 |
| Quantis | 81.720 |
| Regressões | 17.142 |
| Estabilidade | 19.904 |

## 7. Chaves e junções recomendadas

| Origem | Chave ou relação |
|---|---|
| Features ↔ OFI | `symbol`, `session_id`, `sequence` |
| Features ↔ níveis | `symbol`, `session_id`, `sequence = snapshot_sequence` |
| Deltas ↔ snapshot atual | `symbol`, `session_id`, `sequence` |
| Deltas ↔ snapshot anterior | `symbol`, `session_id`, `previous_sequence` |
| Ticks ↔ barras de 1 segundo | símbolo e segundo do timestamp de exchange |

Não se deve relacionar ticks e snapshots de book diretamente por `sequence`: as
sequências pertencem a fluxos diferentes. Para cruzar os dois fluxos, use o símbolo e
uma regra temporal explícita, por exemplo `merge_asof`, respeitando sessão, relógio e
tolerância máxima.

## 8. Semântica de tempo

- `exchange_time_msc`: horário fornecido pelo feed para o tick.
- `capture_local_time_s` e `capture_utc_time_s`: relógios observados na captura.
- `capture_monotonic_us`: relógio monotônico para ordenar eventos dentro da sessão.
- `write_monotonic_us`: momento de montagem do registro, não momento de chegada.

Não chame a diferença entre o relógio do computador e o relógio do feed de
“latência” sem sincronização externa. Para ordenação intrassessão do book, prefira o
relógio monotônico; para alinhamento econômico com negócios, explicite qual relógio e
qual tolerância foram usados.

As fontes de snapshot são `INITIAL`, `BOOK_EVENT`, `WATCHDOG`, `ROTATION` e `FINAL`.
Métricas de intensidade de eventos devem usar `BOOK_EVENT`; o watchdog representa
uma verificação periódica e é excluído dessas métricas no Stage 2.

## 9. Possíveis aplicações

### Pesquisa de descoberta de preço

- medir a relação entre imbalance, microprice, OFI e retornos futuros;
- comparar a informação contida no primeiro nível com a profundidade multinível;
- estudar em quais horizontes a pressão do livro perde poder explicativo.

### Modelagem preditiva

- classificação da direção do próximo movimento do mid;
- regressão de retorno ou variação de spread em horizontes curtos;
- modelos de probabilidade de movimento condicionados ao estado do livro;
- criação de features para árvores, boosting ou redes temporais.

O particionamento de treino, validação e teste deve ser temporal. Divisão aleatória de
eventos próximos causa vazamento porque observações vizinhas compartilham o mesmo
estado de mercado.

### Execução algorítmica e custos

- selecionar momentos de maior ou menor pressão adversa para execução;
- estimar risco de seleção adversa após uma ordem passiva;
- avaliar spread, profundidade disponível e velocidade de reposição;
- construir modelos preliminares de slippage e impacto.

Esses dados não contêm a posição real da própria ordem na fila. Simulações de fill
passivo exigem hipóteses sobre prioridade, latência, execução parcial e liquidez não
visível.

### Provisão de liquidez

- identificar livros assimétricos, locked ou crossed;
- estudar reposição e remoção de liquidez por lado;
- adaptar distância e tamanho de cotações ao spread e à pressão do fluxo;
- monitorar risco de inventário em diferentes regimes intradiários.

### Monitoramento de qualidade e infraestrutura

- detectar gaps, overlaps, sessões interrompidas e caudas WAL corrompidas;
- acompanhar taxa de eventos e períodos de feed inativo;
- comparar configurações do coletor por meio da proveniência de sessão;
- verificar mudanças de comportamento após atualizações do terminal ou do feed.

### Estudos de mercado

- comparar ações, ETF e futuro de índice;
- analisar padrões intradiários de spread, profundidade e fluxo;
- estudar episódios de estresse, abertura, fechamento e anúncios;
- investigar sincronização e lead-lag entre instrumentos.

Para lead-lag, os relógios precisam ser comparáveis e a amostra deve incluir períodos
simultâneos suficientes nos instrumentos estudados.

## 10. Leitura em Python

Leitura de todas as partições de um dataset:

```python
from pathlib import Path
import pandas as pd

root = Path("ticks_dataset")
files = list((root / "derived" / "ofi").rglob("*.parquet"))
ofi = pd.concat(
    (pd.read_parquet(path) for path in files),
    ignore_index=True,
)
```

Leitura seletiva de uma única partição é preferível em análises exploratórias:

```python
partition = (
    Path("ticks_dataset")
    / "derived"
    / "book_features_stage2"
    / "symbol=PETR4"
    / "date=2026-08-19"
)

features = pd.concat(
    (pd.read_parquet(path) for path in partition.rglob("*.parquet")),
    ignore_index=True,
)
```

## 11. Limitações e cuidados

- Correlação não implica causalidade nem rentabilidade econômica.
- HAC reduz problemas de autocorrelação e heterocedasticidade, mas não substitui um
  desenho experimental.
- Custos, taxas, slippage, latência e restrições de execução não estão incorporados
  automaticamente aos resultados.
- O conjunto atual cobre poucos dias; estabilidade em outros períodos e regimes ainda
  precisa ser demonstrada.
- O feed observado pode diferir do livro consolidado e pode aplicar agregações ou
  filtros próprios da corretora/provedora.
- Ausência de nível não prova cancelamento, assim como volume removido não identifica
  uma ordem individual.
- Resultados do WINV26 baseados em apenas três períodos devem ser tratados com cautela,
  mesmo quando a consistência de sinal for alta.
- A redistribuição dos dados pode estar sujeita aos termos da bolsa, corretora e
  fornecedor do feed.

## 12. Reprocessamento

Os produtos do Stage 3 têm nomes fixos e são substituídos atomicamente; o
reprocessamento não anexa linhas aos arquivos estatísticos existentes. O Stage 3
também valida chaves nulas e duplicadas em features e OFI.

Nos datasets particionados, cada partição usa um nome de arquivo determinístico. Ao
alterar o universo ou remover períodos da entrada, elimine ou arquive previamente as
partições antigas que não pertencem mais ao novo escopo, para evitar arquivos
obsoletos fora das partições reprocessadas.

## 13. Documentos relacionados

- `README.md`: instalação e execução do pipeline.
- `WAL_V22_FORMAT.md`: formato binário, timestamps, CRC e recuperação.
- `CAPTURE_SYSTEM.md`: captura de Replay, memória, dumps, rede e validação dos arquivos `.trd`.
- `reports/summary.json`: auditoria da conversão WAL → Parquet.
- `reports/stage2_summary.json`: métricas e continuidade do Stage 2.
- `reports/stage3_summary.json`: desenho estatístico, filtros e resultados do Stage 3.
- `reports/stage3_feature_catalog.csv`: catálogo das features analisadas.

## Aviso

O toolkit e os resultados são destinados a pesquisa e educação. Eles não constituem
recomendação de investimento nem evidência suficiente de estratégia negociável.
