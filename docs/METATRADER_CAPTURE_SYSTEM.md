# Sistema de coleta MetaTrader 5

## 1. Objetivo e escopo

O sistema coleta dados de microestrutura diretamente do MetaTrader 5 e os transforma em datasets Parquet adequados para pesquisa. O fluxo foi desenhado para:

- registrar ticks e o livro de ofertas do símbolo associado ao gráfico;
- sobreviver a encerramentos inesperados sem aceitar uma cauda WAL corrompida;
- preservar proveniência de sessão, terminal e corretora;
- permitir reprocessamento determinístico;
- calcular spread, profundidade, imbalance, deltas de liquidez, OFI e estatísticas.

O coletor não envia, altera ou cancela ordens. Ele apenas lê dados entregues pelo terminal e grava arquivos locais.

## 2. Componentes

| Componente | Função |
|---|---|
| `TicksWALCollector_v2_2.mq5` | Expert Advisor que coleta ticks e snapshots do DOM no MT5. |
| `wal_to_parquet.py` | Valida WAL 2.1/2.2 e produz as camadas raw e derivados básicos. |
| `ticks_stage2_microstructure.py` | Reconstrói alterações do livro, OFI e retornos futuros. |
| `ticks_stage3_statistics.py` | Calcula correlações, quantis, regressões HAC e estabilidade. |
| `docs/WAL_V22_FORMAT.md` | Especificação binária detalhada do WAL 2.2. |
| `docs/DATASET_GUIDE.md` | Dicionário dos datasets e aplicações analíticas. |

## 3. Arquitetura

```text
Feed da corretora / bolsa
          │
          ▼
MetaTrader 5 — gráfico do ativo
          │
          ├── OnTick / CopyTicksRange
          └── OnBookEvent / MarketBookGet
          │
          ▼
TicksWALCollector_v2_2.mq5
          │
          ├── ticks_ATIVO_AAAAMMDD_HH_v22.wal
          └── book_ATIVO_AAAAMMDD_HH_v22.wal
          │
          ▼
wal_to_parquet.py
          │
          ├── raw/ticks
          ├── raw/book_levels
          ├── raw/sessions
          ├── derived/tick_1s
          └── derived/book_features
          │
          ▼
ticks_stage2_microstructure.py
          │
          ├── derived/book_features_stage2
          ├── derived/book_deltas
          └── derived/ofi
          │
          ▼
ticks_stage3_statistics.py
          └── statistics/
```

## 4. Instalação do coletor no MetaTrader

### 4.1 Compilar

1. Abra o MetaTrader 5.
2. Pressione `F4` para abrir o MetaEditor.
3. Copie `TicksWALCollector_v2_2.mq5` para a pasta `MQL5/Experts` do terminal.
4. Abra o arquivo no MetaEditor.
5. Compile com `F7`.
6. Confirme que não há erros no painel de compilação.

O arquivo compilado `.ex5` aparecerá na mesma árvore de Experts. Se o Navegador do MT5 já estiver aberto, atualize a lista ou reinicie o terminal.

### 4.2 Associar ao ativo

1. Abra um gráfico do símbolo exato que será coletado, por exemplo `WINV26`, `WDOX26` ou `PETR4`.
2. Arraste o EA `TicksWALCollector_v2_2` para o gráfico.
3. Habilite negociação algorítmica para permitir a execução do EA. O coletor não possui rotinas de negociação.
4. Confirme no gráfico e na aba **Experts** a mensagem de inicialização.
5. Para coleta de livro, confirme que a corretora disponibiliza profundidade para esse símbolo.

Cada gráfico executa uma instância independente. Para coletar vários ativos simultaneamente, use um gráfico e uma instância do EA para cada símbolo.

## 5. Parâmetros do EA

| Parâmetro | Padrão | Descrição |
|---|---:|---|
| `InpCollectTicks` | `true` | Habilita ticks. |
| `InpCollectBook` | `true` | Habilita snapshots do livro. |
| `InpUseCommonFolder` | `true` | Usa a pasta comum compartilhada pelos terminais MT5. |
| `InpFolder` | `ProjetoTicks_WAL` | Subpasta de armazenamento. |
| `InpTimerMs` | `100` | Intervalo do timer interno. |
| `InpFlushMs` | `1000` | Intervalo desejado entre sincronizações dos WALs. |
| `InpInactivitySeconds` | `30` | Fecha handles após inatividade, sem criar arquivo vazio da hora seguinte. |
| `InpBookWatchdogMs` | `1000` | Frequência de conferência do DOM. |
| `InpBookEventStaleMs` | `3000` | Limite para considerar `OnBookEvent` inativo. |
| `InpWatchdogWriteBook` | `false` | Permite ao watchdog gravar mudanças não entregues por evento. |
| `InpShowStatus` | `true` | Exibe status no gráfico. |
| `InpStatusSeconds` | `5` | Atualização do status visual. |
| `InpVerboseBookDebug` | `false` | Habilita diagnóstico detalhado do livro na aba Experts. |

Para produção, mantenha `InpVerboseBookDebug=false`. Ative-o temporariamente apenas ao diagnosticar ausência de book.

## 6. Localização dos WALs

Com os parâmetros padrão, os arquivos ficam em:

```text
C:\Users\USUARIO\AppData\Roaming\MetaQuotes\Terminal\Common\Files\ProjetoTicks_WAL
```

No computador desta instalação:

```text
C:\Users\romul\AppData\Roaming\MetaQuotes\Terminal\Common\Files\ProjetoTicks_WAL
```

Também é possível abrir a pasta pelo MT5 em **Arquivo → Abrir Pasta de Dados**. A pasta `Common/Files`, entretanto, é compartilhada e fica no diretório comum do MetaQuotes, não necessariamente dentro da pasta específica daquela instância do terminal.

## 7. Arquivos produzidos

```text
ticks_<simbolo>_AAAAMMDD_HH_v22.wal
book_<simbolo>_AAAAMMDD_HH_v22.wal
```

Exemplos:

```text
ticks_WINV26_20260820_10_v22.wal
book_WINV26_20260820_10_v22.wal
```

### 7.1 Partição temporal

- Tick: o nome horário usa `MqlTick.time_msc`, isto é, o relógio fornecido pelo feed.
- Book: como `MqlBookInfo` não fornece timestamp de exchange, usa o horário local de captura.
- O arquivo de uma nova hora só é criado quando existir um registro para gravar.

Essa diferença precisa ser considerada ao relacionar ticks e snapshots perto da mudança de hora.

### 7.2 Conteúdo lógico

O WAL de ticks preserva, entre outros campos:

- timestamp do feed;
- bid, ask, last e volume;
- flags do tick;
- sequência local;
- instante local, UTC e monotônico da captura;
- lote de captura e posição dentro do lote;
- sessão responsável pela gravação.

O WAL de book preserva:

- sequência do snapshot;
- origem do snapshot (`OnBookEvent`, watchdog ou fechamento);
- horários local, UTC e monotônico;
- referência ao tick disponível no instante da captura;
- todos os níveis devolvidos por `MarketBookGet`;
- tipo do nível, preço e volume;
- hash do estado para detectar mudanças.

## 8. Integridade e recuperação

O WAL 2.2 usa estruturas `pack(1)`, little-endian e CRC32.

- O cabeçalho, cada sessão e cada tick possuem CRC.
- Um snapshot de book possui header, níveis e trailer; o trailer protege o conjunto completo.
- Ao reabrir um WAL existente, o EA valida registro por registro.
- Se encontrar uma cauda parcial ou inválida, preserva apenas o prefixo válido e substitui o arquivo original antes de anexar novos dados.
- `FileFlush` reduz a quantidade de dados exposta em caso de queda do terminal ou do computador.

Uma recuperação bem-sucedida aparece na aba Experts como `WAL 2.2 recuperado`, acompanhada da quantidade de bytes removidos.

## 9. Proveniência e sessões

Um mesmo WAL horário pode receber dados de várias execuções do EA. Por isso ele pode conter diversos registros `SESS`.

Cada sessão registra:

- identificador da sessão e `ChartID`;
- símbolo;
- hash não reversível da conta e do servidor;
- servidor e empresa/corretora;
- build do terminal e do coletor;
- parâmetros operacionais;
- offsets UTC observados;
- horário de início.

Ticks e snapshots referenciam o `session_id`. O conversor materializa essas informações em `raw/sessions` e em `reports/summary.json`.

## 10. Preparação do ambiente Python

Na raiz do projeto:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Dependências principais:

- NumPy;
- pandas;
- PyArrow;
- statsmodels.

## 11. Conversão WAL para Parquet

```powershell
python .\wal_to_parquet.py `
  --input "C:\Users\romul\AppData\Roaming\MetaQuotes\Terminal\Common\Files\ProjetoTicks_WAL" `
  --output ".\ticks_dataset"
```

O conversor:

1. descobre WALs 2.1 e 2.2;
2. valida nome, versão, símbolo, estrutura e CRC;
3. decodifica ticks, níveis, snapshots e sessões;
4. gera Parquets comprimidos com Zstandard;
5. escreve `reports/summary.json` e `reports/summary.csv`;
6. continua processando outros arquivos quando um WAL falha;
7. termina com código diferente de zero se houve qualquer erro.

### 11.1 Reprocessamento e duplicação

O nome de cada Parquet é determinístico e deriva do nome do WAL. Ao executar novamente com o mesmo diretório de saída, o Parquet correspondente é sobrescrito com a decodificação atual do WAL; não é criado um segundo arquivo com outro identificador.

Assim:

- reprocessar o mesmo conjunto no mesmo destino não duplica arquivos;
- se um WAL recebeu novos registros, seu Parquet é regenerado integralmente;
- os relatórios de resumo também são substituídos;
- copiar ou renomear artificialmente o mesmo WAL pode gerar duas origens lógicas e deve ser evitado;
- não se deve concatenar manualmente Parquets de execuções diferentes sem deduplicação por proveniência e sequência.

Para uma reconstrução totalmente limpa, use um novo diretório de saída e compare os relatórios antes de substituir o dataset anterior.

## 12. Estrutura do dataset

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
└── reports/
```

As tabelas são particionadas, quando aplicável, por:

```text
symbol=ATIVO/date=AAAA-MM-DD/hour=HH/
```

## 13. Stage 2 — microestrutura

```powershell
python .\ticks_stage2_microstructure.py --dataset ".\ticks_dataset"
```

Opcionalmente, use uma saída separada:

```powershell
python .\ticks_stage2_microstructure.py `
  --dataset ".\ticks_dataset" `
  --output ".\ticks_dataset_stage2"
```

Essa etapa produz:

- melhor bid e ask;
- spread, mid-price e microprice;
- profundidade por lado;
- imbalance;
- eventos de adição, remoção e alteração de liquidez;
- OFI baseado em alterações das ofertas;
- retornos e horizontes realizados;
- relatório de continuidade entre arquivos.

O relatório `reports/cross_file_continuity.csv` classifica transições como contíguas, gap ou overlap/duplicação.

## 14. Stage 3 — estatística

```powershell
python .\ticks_stage3_statistics.py --dataset ".\ticks_dataset"
```

Opções úteis:

```powershell
python .\ticks_stage3_statistics.py `
  --dataset ".\ticks_dataset" `
  --continuous-only `
  --quantiles 10 `
  --min-group-n 200 `
  --bootstrap-reps 1000
```

Essa etapa produz correlações, tabelas por quantil, regressões HAC/Newey-West e medidas de estabilidade temporal. Consulte `docs/DATASET_GUIDE.md` antes de interpretar causalidade ou comparar ativos.

## 15. Operação recomendada

### Antes da sessão

1. Confirme símbolo e vencimento corretos.
2. Confirme conexão do terminal e presença de ticks.
3. Abra o DOM e verifique se a corretora oferece profundidade.
4. Confira espaço livre em disco.
5. Associe uma única instância do EA a cada gráfico.
6. Verifique a mensagem de inicialização na aba Experts.

### Durante a sessão

1. Observe o contador de ticks e snapshots no gráfico.
2. Verifique periodicamente se os WALs estão crescendo.
3. Não mova nem edite um WAL aberto.
4. Evite alterar o símbolo do gráfico com o EA ativo; remova o EA e crie uma nova instância.
5. Não use `InpVerboseBookDebug` continuamente em sessões longas.

### Após a sessão

1. Remova o EA ou encerre o terminal normalmente.
2. Confirme a mensagem de encerramento na aba Experts.
3. Preserve os WALs originais como camada imutável de auditoria.
4. Execute a conversão.
5. Examine `reports/summary.json` antes das etapas analíticas.
6. Só então execute Stage 2 e Stage 3.

## 16. Diagnóstico

### Há ticks, mas nenhum arquivo de book

- Confirme `InpCollectBook=true`.
- Confirme que o símbolo oferece Market Depth na corretora.
- Abra o DOM manualmente e verifique se existem níveis.
- Ative temporariamente `InpVerboseBookDebug=true`.
- Procure erros de `MarketBookAdd` e `MarketBookGet` na aba Experts.

### Nenhum WAL foi criado

- O EA cria o arquivo apenas ao receber o primeiro dado da hora.
- Confirme que o mercado ou replay está efetivamente avançando.
- Confira `InpUseCommonFolder` e `InpFolder`.
- Verifique as abas Experts e Journal.

### O terminal foi encerrado abruptamente

- Não edite o WAL manualmente.
- Reinicie o EA no mesmo símbolo.
- O coletor validará a cauda e removerá somente o trecho incompleto.
- Preserve uma cópia antes da recuperação se for necessária perícia do arquivo danificado.

### O conversor retorna `ModuleNotFoundError`

Ative o ambiente virtual e instale as dependências:

```powershell
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

### O conversor termina com código 1

Leia as linhas `ERRO em ...` e consulte `ticks_dataset/reports/summary.json`. Os arquivos válidos podem ter sido processados mesmo quando outro WAL falhou.

### O relatório mostra gap ou overlap

- Gap: existe um intervalo não observado entre arquivos ou sessões.
- Overlap: dados ou sequências se repetem entre arquivos.
- Não preencha gaps nem elimine overlaps automaticamente sem preservar a proveniência.

## 17. Limitações

- A qualidade depende do feed, da corretora e da disponibilidade do livro no símbolo.
- O timestamp do DOM é de captura, não de exchange.
- Diferença entre relógio do PC e relógio do feed não é latência sem sincronização externa.
- Mudanças que ocorram entre duas observações do DOM podem ser consolidadas pelo terminal.
- Posição individual na fila não é fornecida diretamente pelo `MqlBookInfo`.
- Cancelamento e execução são inferidos por deltas do livro e ticks; nem toda remoção pode ser classificada sem ambiguidade.
- Os WALs podem conter dados de mercado sujeitos aos termos da corretora, bolsa e fornecedor. Não publique os arquivos brutos sem autorização.

## 18. Backup e retenção

Recomenda-se manter:

1. WAL original, somente leitura;
2. hash e relatório de conversão;
3. Parquets raw;
4. derivados reproduzíveis;
5. versão do código e `requirements.txt` usados no processamento.

Os WALs e datasets não devem ser enviados ao GitHub. O `.gitignore` do projeto exclui as principais saídas locais.

## 19. Referências internas

- [Especificação WAL 2.2](WAL_V22_FORMAT.md)
- [Guia do dataset](DATASET_GUIDE.md)
- [Visão geral do projeto](../README.md)
