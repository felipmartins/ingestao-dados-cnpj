# Modelo de dados do CNPJ

O modelo segue o layout de seis paginas fornecido pela Receita Federal e considera cada pasta
`YYYY-MM` como uma competencia independente. Embora possam ser consumidas apenas publicacoes
anuais, a origem publica snapshots mensais e o banco aceita ambos os ritmos.

## Organizacao dos schemas

```mermaid
flowchart LR
    A["ops: competencias, arquivos e erros"] --> B["staging: COPY temporario por carga"]
    B --> C["ref: CNAEs e demais dominios"]
    B --> D["cnpj: estado atual e historico"]
    C --> E["analytics: views amigaveis"]
    D --> E
    E --> F["Metabase"]
```

- `ops`: rastreia competencias, arquivos, hashes, contagens e rejeicoes.
- `staging`: tabelas `UNLOGGED` de texto para carga rapida com PostgreSQL `COPY`.
- `ref`: paises, municipios, qualificacoes, naturezas juridicas, CNAEs e motivos.
- `cnpj`: empresas, estabelecimentos, Simples, socios e CNAEs secundarios.
- `analytics`: views com descricoes dos codigos prontas para o Metabase.

## Chaves e granularidade

| Tabela | Grao / chave |
| --- | --- |
| `cnpj.empresas` | uma empresa por raiz `cnpj_basico` de 8 caracteres |
| `cnpj.estabelecimentos` | um estabelecimento por CNPJ completo de 14 caracteres |
| `cnpj.simples` | uma situacao tributaria por `cnpj_basico` |
| `cnpj.socios` | uma participacao societaria por hash canonico de todos os campos publicados |
| `cnpj.estabelecimentos_cnaes_secundarios` | um par CNPJ/CNAE |

CPF/CNPJ de socio e representante sao textos porque a fonte mascara CPFs. CNPJ basico e ordem
aceitam letras desde o inicio: a Receita passou a emitir CNPJ alfanumerico em 2026, mantendo
14 posicoes e os dois digitos verificadores numericos.

## Competencias esparsas

As competencias carregadas nao precisam ser consecutivas. Por exemplo, e valido carregar apenas
`2022-01`, `2024-01` e `2026-01`. Por isso, o modelo registra **observacoes**, nao intervalos de
validade:

- `primeira_observacao`: primeiro snapshot carregado em que aquele estado apareceu;
- `ultima_observacao`: ultimo snapshot carregado em que o mesmo estado apareceu;
- `encerrado_na_observacao`: primeiro snapshot posterior em que foi observado outro estado ou a
  ausencia do registro; existe apenas nas tabelas historicas.

Se o estado A foi visto em 2022 e o estado B em 2024, a unica conclusao segura e que a mudanca
ocorreu em algum momento depois da observacao de 2022 e ate a observacao de 2024. O banco nao
inventa uma data intermediaria. Da mesma forma, se A foi visto nas duas competencias, isso nao
prova que permaneceu igual durante todo o intervalo: ele pode ter mudado e retornado entre dois
snapshots nao carregados.

## Estrategia contra duplicacao

Cada estado de empresa, estabelecimento e Simples recebe um SHA-256 canonico (`row_hash`). Para
uma nova competencia:

1. o arquivo e registrado em `ops.source_files` e recebe SHA-256 do binario;
2. arquivo identico pode reutilizar a carga anterior por `reused_from_file_id`;
3. registros entram em `staging` por `load_id`, sem WAL, usando `COPY`;
4. se a chave e o `row_hash` nao mudaram, atualiza-se apenas `ultima_observacao`;
5. se o hash mudou, o estado anterior vai para `*_historico` e o atual e substituido;
6. socios/CNAEs que desaparecerem vao para historico somente depois de todos os fragmentos da
   entidade terem sido carregados com sucesso;
7. uma falha mantem a competencia incompleta e nunca encerra registros correntes.

Isso armazena uma unica copia dos dados inalterados e permite responder como uma entidade estava
em cada competencia efetivamente carregada. Nao se deve inferir o estado de uma competencia que
nao foi ingerida. A operacao de fechamento deve ser feita por conjunto completo, nunca ao final
de apenas `Empresas0.zip` ou outro fragmento.

## Views para o Metabase

- `analytics.empresas_atuais`
- `analytics.estabelecimentos_atuais`
- `analytics.socios_atuais`
- `analytics.simples_atual`
- `analytics.cnaes_secundarios_atuais`

Dashboards devem partir dessas views. Consultas de auditoria e evolucao temporal podem usar as
tabelas `*_historico` junto das tabelas atuais. Views materializadas agregadas devem ser criadas
somente quando as perguntas de negocio e a frequencia de atualizacao estiverem definidas.

## Decisoes de desempenho

- Nomes possuem indices trigram para busca textual.
- Localidade, situacao cadastral e CNAE principal possuem indices B-tree.
- Chaves do CNPJ usam `varchar`, nunca tipos numericos, preservando zeros e letras.
- Chaves estrangeiras de grandes fatos para dominios sao relacionamentos logicos, sem bloqueio
  fisico da carga; inconsistencias devem ser registradas como regra de qualidade.
- Os ZIPs originais devem ficar em armazenamento de objetos/arquivo, nao duplicados no banco.
