# Market Microstructure Toolkit

Pipeline de pesquisa para coleta, conversão e análise de dados de microestrutura de mercado obtidos no MetaTrader 5.

O projeto reúne um coletor MQL5 para ticks e livro de ofertas, um decoder do formato WAL 2.1/2.2, duas etapas analíticas em Python e ferramentas experimentais para captura e validação de negócios de Replay do Profit. Os coletores não enviam nem executam ordens.

## Componentes

- `TicksWALCollector_v2_2.mq5`: coleta ticks e snapshots/eventos de book no MT5 e grava arquivos WAL resilientes.
- `wal_to_parquet.py`: valida e converte os WALs para datasets Parquet particionados.
- `ticks_stage2_microstructure.py`: reconstrói deltas do livro, calcula OFI e retornos em horizontes fixos.
- `ticks_stage3_statistics.py`: produz correlações, quantis, regressões HAC/Newey-West e métricas de estabilidade temporal.
- `capture/replay/`: monitor contínuo, scanners, extratores e validador de capturas do Replay.
- `capture/network/`: captura diagnóstica da porta TCP 843 com PktMon.
- `docs/WAL_V22_FORMAT.md`: especificação binária do WAL 2.2.
- `docs/DATASET_GUIDE.md`: descrição dos datasets, campos, junções, limitações e aplicações possíveis.
- `docs/CAPTURE_SYSTEM.md`: arquitetura, formato, operação e solução de problemas do sistema de captura.

## Requisitos

- MetaTrader 5 com suporte a MQL5, para executar o coletor.
- Python 3.11 ou mais recente.
- Dependências listadas em `requirements.txt`.

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

## Fluxo de processamento

### 1. Coleta

Compile `TicksWALCollector_v2_2.mq5` no MetaEditor e associe o Expert Advisor a um gráfico do símbolo desejado. Por padrão, os WALs são armazenados na pasta comum do terminal em `ProjetoTicks_WAL`.

### 2. Conversão para Parquet

```powershell
python wal_to_parquet.py --input CAMINHO_DO_PROJETO_TICKS_WAL --output ticks_dataset
```

### 3. Métricas de microestrutura

```powershell
python ticks_stage2_microstructure.py --dataset ticks_dataset
```

### 4. Análise estatística

```powershell
python ticks_stage3_statistics.py --dataset ticks_dataset
```

Use `python NOME_DO_SCRIPT.py --help` para consultar todas as opções disponíveis.

## Captura de Replay do Profit

O monitor de Replay lê regiões de memória do Profit sem injeção de código. A data é obrigatória e deve coincidir com a interface do Replay.

```powershell
.\capture\replay\monitorar_replay_win.ps1 `
    -Data "2026-08-04" `
    -Instrumento "WINV26" `
    -IntervaloSegundos 0.25
```

Para validar uma captura final:

```powershell
python .\capture\replay\verify_replay_capture.py `
    .\memory_captures\ARQUIVO.trd `
    --date 2026-08-04
```

Consulte [docs/CAPTURE_SYSTEM.md](docs/CAPTURE_SYSTEM.md) antes de iniciar uma coleta. Em especial, reinicie completamente o Profit antes de recapturar o mesmo dia para eliminar buffers residuais.

## Estrutura do repositório

```text
capture/          ferramentas de captura do Profit
docs/             especificações e guias
memory_captures/  saídas locais ignoradas pelo Git
network_captures/ saídas locais ignoradas pelo Git
ticks_dataset/    Parquet e relatórios locais ignorados pelo Git
```

## Organização dos dados

O decoder cria dados brutos em `raw/`, produtos derivados em `derived/` e resumos em `reports/`. A etapa estatística acrescenta resultados em `statistics/`. Essas saídas não são versionadas porque podem ser grandes e conter dados proprietários de mercado.

## Aviso

Este software é destinado a pesquisa e educação. Os resultados não constituem recomendação de investimento. Verifique as regras da sua corretora, da bolsa e do fornecedor de dados antes de coletar, armazenar ou redistribuir dados de mercado. Arquivos `.trd`, `.dmp`, `.etl` e `.pcapng` podem conter dados proprietários ou identificadores de sessão e não devem ser publicados sem autorização.
