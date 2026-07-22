# Ingestao dos arquivos do CNPJ

## Organizacao da entrada

Crie uma pasta por competencia no formato `YYYY-MM` e mantenha os nomes oficiais dos ZIPs:

```text
data/inbox/
├── 2022-01/
│   ├── Cnaes.zip
│   ├── Empresas0.zip
│   ├── Estabelecimentos0.zip
│   ├── Motivos.zip
│   ├── Municipios.zip
│   ├── Naturezas.zip
│   ├── Paises.zip
│   ├── Qualificacoes.zip
│   ├── Simples.zip
│   └── Socios0.zip
├── 2024-01/
│   └── ...
└── 2026-01/
    └── ...
```

Nao extraia os ZIPs. O importador le o CSV interno em streaming, com separador `;`, encoding
Latin-1 e sem cabecalho. Arquivos podem ser carregados parcialmente durante os testes; nao e
necessario baixar todos os fragmentos `0` a `9` de uma vez.

Bytes NUL residuais encontrados em alguns campos dos snapshots oficiais sao removidos durante a
leitura, pois o tipo `text` do PostgreSQL nao aceita esse caractere de controle.

O nome da pasta e obrigatorio porque define a competencia observada. Os arquivos reconhecidos
sao `Empresas*.zip`, `Estabelecimentos*.zip`, `Socios*.zip`, `Simples.zip`, `Cnaes.zip`,
`Paises.zip`, `Municipios.zip`, `Qualificacoes.zip`, `Naturezas.zip` e `Motivos.zip`.

## Primeiro teste recomendado

Comece pelos seis ZIPs pequenos de dominio:

```text
Cnaes.zip
Motivos.zip
Municipios.zip
Naturezas.zip
Paises.zip
Qualificacoes.zip
```

Depois acrescente apenas um fragmento de `Empresas`, preferencialmente um dos arquivos menores.
Na etapa seguinte, teste um fragmento de `Estabelecimentos`, um de `Socios` e `Simples.zip`.
Os arquivos completos podem ocupar centenas de megabytes compactados e varios gigabytes em
staging; confirme espaco em disco antes de carregar todos.

## Execucao e verificacao

```bash
make up
make ingest-cnpj
make status-cnpj
```

O comando de ingestao e explicito por seguranca: apenas copiar um ZIP para `data/inbox` nao inicia
uma carga automaticamente. Um arquivo ja concluido com o mesmo SHA-256 e ignorado em nova
execucao. Competencias novas devem ser carregadas em ordem crescente; uma competencia antiga so
pode ser repetida quando todos os arquivos apresentados tiverem hashes identicos.

Para limitar o pico de disco, cada dataset e mesclado e removido de `staging` assim que todos os
seus fragmentos presentes terminam. Uma falha posterior pode deixar datasets anteriores da mesma
competencia concluidos; a reexecucao os ignora por SHA-256 e continua do ponto pendente.

No Metabase, consulte primeiro:

```sql
select * from analytics.empresas_atuais limit 100;
select * from analytics.estabelecimentos_atuais limit 100;
select * from ops.data_releases order by competencia;
select * from ops.source_files order by loaded_at desc;
```

## Limite atual intencional

A ingestao parcial insere registros novos, atualiza observacoes repetidas e arquiva estados que
mudaram. Ela ainda nao interpreta ausencia como encerramento, pois isso so e seguro depois de
confirmar que todos os fragmentos de um snapshot completo foram recebidos. Esse fechamento sera
habilitado junto de um manifesto de completude, evitando excluir dados por causa de uma amostra.
