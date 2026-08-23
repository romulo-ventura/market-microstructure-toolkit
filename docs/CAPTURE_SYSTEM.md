# Sistema de captura de dados

Este documento descreve a versão atual do sistema de captura do Market Microstructure Toolkit. Ele cobre a coleta WAL no MetaTrader 5, a captura de negócios de Replay diretamente da memória do Profit, a inspeção de dumps e a captura diagnóstica da comunicação TCP na porta 843.

## 1. Escopo e princípios

O sistema é destinado a pesquisa e diagnóstico. Ele não envia ordens e não altera o processo do Profit: a leitura de memória usa apenas `OpenProcess`, `VirtualQueryEx` e `ReadProcessMemory`.

Os dados brutos de mercado, dumps e capturas de rede não são versionados. Eles podem ser grandes, conter informações proprietárias ou incluir identificadores de sessão.

Princípios operacionais:

- informar explicitamente a data do Replay;
- reiniciar completamente o Profit antes de recapturar o mesmo dia;
- iniciar o monitor antes dos primeiros negócios;
- manter Times & Trades aberto para ativar o fluxo de negócios;
- executar o Replay preferencialmente em 1x;
- encerrar o monitor com `Ctrl+C`, permitindo normalização e geração do hash final;
- validar todo arquivo antes de utilizá-lo em análise.

## 2. Estrutura de diretórios

```text
capture/
├── network/
│   ├── capture_profit843_admin.ps1
│   └── executar_captura_843_admin.cmd
└── replay/
    ├── capturar_replay_win.ps1
    ├── capture_profit_replay_memory.ps1
    ├── capture_profit_replay_trades_live.py
    ├── extract_profit_replay_memory.py
    ├── monitor_profit_replay_trades.py
    ├── monitorar_replay_win.ps1
    ├── scan_profit_replay_memory_live.py
    └── verify_replay_capture.py

docs/
├── CAPTURE_SYSTEM.md
├── DATASET_GUIDE.md
└── WAL_V22_FORMAT.md

memory_captures/     # ignorado pelo Git
network_captures/    # ignorado pelo Git
ticks_dataset/       # ignorado pelo Git
```

## 3. Fluxo recomendado para Replay

### 3.1 Preparação limpa

1. Encerre monitores antigos com `Ctrl+C`.
2. Feche completamente o Profit e confirme que `profitchart.exe` terminou.
3. Abra o Profit novamente.
4. Configure a data e o instrumento no Replay.
5. Posicione o relógio antes do primeiro negócio e mantenha o Replay pausado.
6. Abra Times & Trades do mesmo instrumento.

A reinicialização do processo é importante quando o mesmo dia será reprocessado. O Profit pode manter buffers antigos na memória, e esses registros são indistinguíveis dos dados do novo Replay apenas pela data e sequência.

### 3.2 Captura contínua

No diretório raiz do projeto:

```powershell
.\capture\replay\monitorar_replay_win.ps1 `
    -Data "2026-08-04" `
    -Instrumento "WINV26" `
    -IntervaloSegundos 0.25 `
    -DuracaoSegundos 0
```

O parâmetro `-Data` é obrigatório. Isso evita iniciar uma captura usando silenciosamente uma data antiga.

Quando o monitor informar que está aguardando o buffer, libere o Replay. A ausência de buffer antes do primeiro negócio é normal. Ao terminar, pressione `Ctrl+C` uma vez e aguarde a exibição dos caminhos do arquivo e do estado.

### 3.3 Saídas

Uma execução produz:

```text
memory_captures/
├── WINV26_replay_20260804_20260823_022354_continuous.trd
└── WINV26_replay_20260804_20260823_022354_continuous.monitor.json
```

O nome registra instrumento, data do mercado e instante de início da captura.

## 4. Formato `.trd` de Replay

Cada registro ocupa exatamente 45 bytes, em little-endian:

| Offset | Tipo | Campo | Interpretação |
|---:|---|---|---|
| 0 | `float64` | timestamp | Data OLE, época 1899-12-30 |
| 8 | `uint32` | sequence | Sequência interna do fluxo |
| 12 | `float64` | price | Preço do negócio |
| 20 | `uint32` | quantity | Quantidade |
| 24 | `uint32` | reserved | Deve ser zero nos registros aceitos |
| 28 | `float64` | financial | `price × quantity × 0,2` para WIN |
| 36 | `uint32` | buyer | Código da corretora compradora |
| 40 | `uint32` | seller | Código da corretora vendedora |
| 44 | `uint8` | flag | Classificação proprietária observada |

O decodificador aceita atualmente as flags `1`, `2`, `3`, `4`, `13` e `32`. A semântica exata das flags é proprietária; elas não devem ser renomeadas como compra ou venda agressora sem validação externa.

Regras adicionais de validação:

- data exatamente igual à solicitada;
- preço entre 100.000 e 300.000 e múltiplo de 5;
- quantidade positiva;
- campo reservado igual a zero;
- consistência do valor financeiro.

O arquivo não contém o símbolo. O instrumento informado no comando é registrado no nome e no JSON de estado, portanto o operador deve garantir que o Times & Trades aberto corresponde ao instrumento solicitado.

## 5. Monitor contínuo

### `monitorar_replay_win.ps1`

É o iniciador recomendado. Suas responsabilidades são:

- exigir a data;
- localizar uma única instância de `profitchart.exe`;
- localizar um Python 64 bits compatível;
- criar `memory_captures/` na raiz;
- gerar nome de saída sem caracteres inseguros;
- iniciar `monitor_profit_replay_trades.py` com os argumentos corretos.

Parâmetros principais:

- `-Data`: data de mercado do Replay, obrigatória;
- `-Instrumento`: rótulo do ativo, padrão `WINV26`;
- `-IntervaloSegundos`: intervalo entre leituras, padrão 0,5 s;
- `-DuracaoSegundos`: zero executa até `Ctrl+C`;
- `-OutputDirectory`: permite escolher outro destino.

### `monitor_profit_replay_trades.py`

É o núcleo da captura contínua.

#### Descoberta de memória

O monitor enumera regiões privadas, confirmadas e legíveis do processo. Os buffers observados possuem 3 MiB e proteção de leitura/escrita. A versão atual examina todas as regiões candidatas; ela não pressupõe que endereços maiores sejam mais recentes.

A cada redescoberta:

1. cada região candidata é validada para a data solicitada;
2. regiões com registros próximos do timestamp mais recente são marcadas como ativas;
3. uma falha temporária não elimina um buffer conhecido que ainda esteja alocado;
4. uma região é descartada somente quando deixa de existir entre as candidatas;
5. sem buffer, o estado muda para `waiting_for_buffer` e uma nova busca ocorre em até cinco segundos.

#### Leitura e retropreenchimento

Os registros encontrados são identificados pela sequência. O conjunto de sequências já gravadas impede duplicidades. Se uma sequência menor que a maior já gravada aparecer posteriormente, ela é anexada como retropreenchimento e contabilizada em `backfilled_records`.

Durante a execução, retropreenchimentos podem deixar o arquivo temporariamente fora de ordem. No encerramento normal, o arquivo é reescrito atomicamente, ordenado por sequência e deduplicado. O estado final registra `file_order: sequence_ascending`.

#### Lacunas

As lacunas são recalculadas sobre o conjunto presente; uma lacuna desaparece do estado caso seja retropreenchida. Saltos de sequência não provam, isoladamente, perda de negócio: a sequência pode incluir eventos que não satisfazem o formato validado. A confirmação exige comparação com outra fonte.

#### Estado `.monitor.json`

Campos relevantes:

- `pid`, `target_date`, `instrument` e `output`;
- `records`, `first_sequence` e `last_sequence`;
- `first_timestamp`, `last_timestamp` e `last_price`;
- `gaps`: lacunas ainda não resolvidas;
- `backfilled_records`: registros incorporados tardiamente;
- `discovery_misses`: buscas que não localizaram um novo buffer;
- `active_regions` e `polled_regions`: endereços acompanhados;
- `status`: `starting`, `waiting_for_buffer`, `running`, `stopped_by_user` ou `completed`;
- `normalization_conflicts`: sequências duplicadas com bytes divergentes;
- `sha256`: hash do `.trd` final.

Se o processo for encerrado à força, a etapa de normalização pode não ocorrer. Nesse caso, preserve o arquivo e valide antes de qualquer transformação.

## 6. Validação de capturas

### `verify_replay_capture.py`

Valida tamanho, registros, data, sequência, timestamps, duplicidades, lacunas e hash do estado:

```powershell
python .\capture\replay\verify_replay_capture.py `
    .\memory_captures\WINV26_replay_20260804_20260823_022354_continuous.trd `
    --date 2026-08-04 `
    --report .\memory_captures\verificacao_20260804.json
```

O retorno zero significa integridade estrutural. A existência de lacunas é relatada, mas não torna o arquivo estruturalmente inválido.

## 7. Ferramentas auxiliares de Replay

### `scan_profit_replay_memory_live.py`

Scanner diagnóstico de memória viva. Procura um negócio conhecido usando timestamp, sequência, preço, quantidade e corretoras. É útil para descobrir o layout e confirmar que o dado está na memória. Não é o capturador contínuo.

Exemplo:

```powershell
python .\capture\replay\scan_profit_replay_memory_live.py `
    --pid 1234 --date 2026-08-04 `
    --known-time 09:00:56.796 --sequence 10 `
    --price 182450 --quantity 1 --buyer 39 --seller 85
```

### `capture_profit_replay_trades_live.py`

Extrator pontual. Procura blocos contíguos na memória viva e monta um `.trd` enquanto o Replay está pausado. É adequado para diagnóstico ou recuperação de um snapshot, não para acompanhar o dia inteiro.

O iniciador correspondente é `capturar_replay_win.ps1`:

```powershell
.\capture\replay\capturar_replay_win.ps1 `
    -Data "2026-08-04" -Instrumento "WINV26"
```

### `capture_profit_replay_memory.ps1`

Gera um dump completo do processo por meio de `comsvcs.dll`. Requer PowerShell administrador e pode produzir arquivos muito grandes. Mantenha o Replay pausado. Dumps usam extensão `.dmp`, são ignorados pelo Git e não devem ser publicados.

### `extract_profit_replay_memory.py`

Pesquisa uma assinatura conhecida dentro de um dump e testa registros contíguos com strides de 45, 48, 56 e 64 bytes. Produz um relatório `.replay_scan.json`. Ele não substitui o monitor contínuo.

## 8. Captura de rede na porta 843

### `capture_profit843_admin.ps1`

Usa `PktMon` para capturar a conexão TCP estabelecida do Profit com a porta remota 843. O script:

- solicita elevação UAC quando necessário;
- autodetecta o PID quando existe uma única instância de `profitchart.exe`;
- consulta o endpoint remoto da conexão;
- configura filtro por IP, TCP e porta;
- cria ETL circular;
- converte ETL para PCAPNG;
- gera JSON com processo, conexão, duração, tamanhos e SHA-256.

O `PktMon` não filtra por PID. O PID é usado apenas para descobrir o endpoint; outros processos usando a mesma combinação de IP e porta podem aparecer na captura.

Execução:

```powershell
.\capture\network\capture_profit843_admin.ps1 `
    -Port 843 -DurationSeconds 120
```

Ou use `capture\network\executar_captura_843_admin.cmd`.

O script pede a confirmação literal `CAPTURAR`, pois precisa interromper uma sessão PktMon existente e remover filtros globais. O PCAPNG pode estar cifrado e não necessariamente expõe negócios em texto claro.

## 9. Captura WAL do MetaTrader 5

`TicksWALCollector_v2_2.mq5` é a fonte primária do pipeline MT5. Ele grava ticks e eventos/snapshots de livro em WAL resiliente. A especificação está em [WAL_V22_FORMAT.md](WAL_V22_FORMAT.md).

Conversão:

```powershell
python .\wal_to_parquet.py `
    --input "CAMINHO_DO_PROJETO_TICKS_WAL" `
    --output .\ticks_dataset
```

O Replay do Profit e o WAL do MT5 são fontes independentes. Não presuma equivalência de timestamp, sequência, corretoras ou classificação de agressão sem uma etapa explícita de alinhamento.

## 10. Solução de problemas

### “Nenhum buffer ativo localizado”

É normal antes do primeiro negócio. Confirme data, instrumento e Times & Trades. Se o Replay já contém negócios, verifique se a data do comando coincide exatamente com a interface.

### O monitor está aberto, mas o JSON não muda

Confira `status`, `updated_at` e `discovery_misses`. Um processo antigo carrega a versão do código existente no instante em que foi iniciado; após atualizar o programa, encerre-o e inicie outro.

### O arquivo contém dados futuros ou de outro trecho

Há buffers residuais do mesmo dia. Encerre o monitor, feche completamente o Profit, reabra o aplicativo e reinicie o Replay desde o começo.

### Existem lacunas

Use `verify_replay_capture.py`. O retropreenchimento corrige sequências que reaparecem enquanto o buffer existe. Lacunas restantes devem ser comparadas com outra captura, arquivo da plataforma ou fonte oficial.

### A captura administrativa abre e fecha

Execute o `.cmd` ou abra um PowerShell administrador e chame o `.ps1`. O script mantém a janela aberta em erros e grava `capture_profit843_bootstrap.log` junto ao script.

## 11. Segurança, privacidade e reprodutibilidade

- não publique `.trd`, `.dmp`, `.etl` ou `.pcapng` sem autorização;
- registre instrumento, data, versão do Profit e velocidade do Replay;
- preserve o JSON e o SHA-256 junto ao arquivo bruto;
- mantenha relógio e fuso documentados;
- trate flags e códigos de corretora como campos observados, não como semântica confirmada;
- resultados de pesquisa não constituem recomendação de investimento.
