# Projeto Ticks — WAL 2.2

O WAL 2.2 é little-endian, usa estruturas MQL5 `pack(1)` e CRC32 padrão
(`zlib.crc32`) em todos os registros relevantes.

## Arquivos e partição

- `ticks_<symbol>_YYYYMMDD_HH_v22.wal`: `YYYYMMDD_HH` vem de
  `MqlTick.time_msc` (relógio do servidor/exchange).
- `book_<symbol>_YYYYMMDD_HH_v22.wal`: o DOM não possui timestamp de
  exchange; a partição usa o horário local de captura.
- O EA cria o arquivo somente quando há um tick novo ou snapshot de book para
  gravar. A rotação não antecipa a criação do arquivo seguinte.
- Após `InpInactivitySeconds`, os handles abertos são sincronizados e fechados.
  Um watchdog só grava quando o estado do DOM realmente mudou.

## Registros

| Estrutura | Magic | Bytes | CRC |
|---|---:|---:|---|
| `WalFileHeaderV22` | `TWAL` | 148 | Todos os bytes menos o `uint` final |
| `WalSessionRecordV22` | `SESS` | 320 | Todos os bytes menos o `uint` final |
| `TickWalRecordV22` | `TICK` | 124 | Todos os bytes menos o `uint` final |
| `BookSnapshotHeaderV22` | `BOOK` | 100 | Protegido junto com os níveis |
| `BookLevelRecordV22` | — | 28 | Protegido pelo trailer do snapshot |
| `BookSnapshotTrailerV22` | `BEND` | 24 | Contém o CRC de header + níveis |

`SESS` pode aparecer mais de uma vez no mesmo arquivo. Isso acontece quando o
mesmo WAL horário recebe dados de uma nova execução do EA. Os registros de
mercado referenciam `session_id`.

## Semântica temporal dos ticks

- `exchange_time_msc`: timestamp fornecido pelo feed.
- `capture_local_time_s` / `capture_utc_time_s`: relógios observados uma vez,
  logo após `CopyTicksRange` retornar.
- `capture_monotonic_us`: instante monotônico comum a todo o lote.
- `capture_batch_id`, `capture_batch_index`, `capture_batch_size`: identificam
  o lote e a posição do tick.
- `write_monotonic_us`: instante em que o registro específico foi montado.

Logo, `write_monotonic_us` não representa a chegada do tick. A diferença
`write_monotonic_us - capture_monotonic_us` mede apenas o processamento do
lote. Também não se deve chamar a diferença entre o relógio do PC e o relógio
do feed de “latência” sem sincronização externa dos relógios.

## Proveniência

O header registra símbolo, hash do símbolo, base da partição, ponto, dígitos,
horários de criação e offsets UTC local/servidor.

Cada `SESS` registra:

- `session_id`, `ChartID` e hash não reversível de conta + servidor;
- build do terminal e do coletor;
- inputs de timer, flush, watchdog, stale e inatividade;
- flags de coleta e debug;
- símbolo, servidor, empresa/corretora e nome do coletor.

O conversor grava esses dados em `raw/sessions` e em
`reports/summary.json` (`session_provenance`).

## Recuperação após interrupção

Ao reabrir um arquivo existente, o EA percorre registros completos e valida
magic, tamanhos, trailer e CRC. Se a cauda for parcial ou inválida, somente o
prefixo válido é copiado para `<arquivo>.repair.tmp`; após flush e close, o
temporário substitui o WAL original por `FileMove(..., FILE_REWRITE)`. Novos
registros só são anexados depois dessa recuperação.

## Conversão

```powershell
C:\Users\romul\.conda\envs\ticks\python.exe wal_to_parquet.py `
  --input "C:\caminho\ProjetoTicks_WAL" `
  --output "D:\drive\vault\Projeto Ticks\analise_microestrutura"
```

O conversor atualizado continua aceitando WAL 2.1. Se algum arquivo falhar, os
relatórios ainda são escritos, mas o processo termina com código diferente de
zero.
