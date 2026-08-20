# Market Microstructure Toolkit

Pipeline de pesquisa para coleta, conversão e análise de dados de microestrutura de mercado obtidos no MetaTrader 5.

O projeto reúne um coletor MQL5 para ticks e livro de ofertas, um decoder do formato WAL 2.1/2.2 e duas etapas analíticas em Python. O coletor não envia nem executa ordens.

## Componentes

- `TicksWALCollector_v2_2.mq5`: coleta ticks e snapshots/eventos de book no MT5 e grava arquivos WAL resilientes.
- `wal_to_parquet.py`: valida e converte os WALs para datasets Parquet particionados.
- `ticks_stage2_microstructure.py`: reconstrói deltas do livro, calcula OFI e retornos em horizontes fixos.
- `ticks_stage3_statistics.py`: produz correlações, quantis, regressões HAC/Newey-West e métricas de estabilidade temporal.
- `WAL_V22_FORMAT.md`: especificação binária do WAL 2.2.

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

## Organização dos dados

O decoder cria dados brutos em `raw/`, produtos derivados em `derived/` e resumos em `reports/`. A etapa estatística acrescenta resultados em `statistics/`. Essas saídas não são versionadas porque podem ser grandes e conter dados proprietários de mercado.

## Aviso

Este software é destinado a pesquisa e educação. Os resultados não constituem recomendação de investimento. Verifique as regras da sua corretora, da bolsa e do fornecedor de dados antes de coletar, armazenar ou redistribuir dados de mercado.
