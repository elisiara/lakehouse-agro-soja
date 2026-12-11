# lakehouse-agro-soja

Pipeline Lakehouse no Databricks (**Landing → Bronze → Silver → Gold**) implementado com **Databricks Asset Bundles (DAB)**, **Auto Loader** e **Delta Lake** para cruzar produção de soja (**IBGE SIDRA / PAM**), séries macroeconômicas (**Banco Central do Brasil / SGS**) e preços diários de comercialização (**CEPEA/ESALQ**).

O Auto Loader recebe schemas explícitos por fonte para iniciar mesmo quando a landing está vazia. Como essa configuração usa `cloudFiles.schemaEvolutionMode=none`, novas colunas da origem são ignoradas até que o schema no notebook Bronze seja atualizado e o Bundle implantado novamente.

---

## Dashboard Executivo de Relatório (GitHub Pages)

Os resultados da camada Gold têm um **dashboard executivo** em página estática no arquivo [`index.html`](index.html) do repositório, publicado via **GitHub Pages**:

> **https://elisiara.github.io/lakehouse-agro-soja/**

A página exibe os KPIs consolidados e os gráficos recalculados a partir das tabelas `agro-soja.gold` (imagens em [`images/`](images/)), com o resumo das respostas às três perguntas de negócio. Para publicá-la, no repositório GitHub abra **Settings → Pages** e selecione **Deploy from a branch → `main` → `/ (root)**; a página fica disponível em `https://<usuario>.github.io/lakehouse-agro-soja/`.

### Resumo das conclusões sobre a venda da soja (safras 2016–2025)

- **Retenção × juros (P1):** das **392 janelas** UF × safra × mês pós-pico avaliadas, apenas **172 (43,9%)** tiveram ganho cambial estimado (PTAX) superior ao custo acumulado de Selic e CDI simultaneamente. A retenção só foi amplamente favorável nos ciclos **2018–2020** (97%, 84% e 82% das janelas); em **2016** e **2025** nunca valeu a pena (3% e 0%). Melhor UF: AP (50%); piores: RJ (20%) e ES (25%).
- **Sazonalidade macro regional (P2):** **março** foi o mês de menor score de favorabilidade em **todas as regiões** (câmbio abaixo da média anual e maior custo financeiro). **Abril** foi o melhor mês no Centro-Oeste e Sudeste e empatou com **junho** no Nordeste e no Sul; no **Norte**, **setembro** liderou (score 0,833).
- **Janelas de comercialização CEPEA (P3):** o quadrante **P3 (nov–dez)** teve o maior preço médio (**R$ 126,35/saca**) e o maior payoff médio (**+2,95%** vs. a média da safra); **P2 (jul–out)** teve payoff positivo em **80% das safras**. **P1 (mar–jun)** e **P4 (jan–fev)** concentraram os meses mais baratos (payoffs médios **−2,92%** e **−0,36%**; fevereiro foi o mês mais barato em **40%** das safras). Os dados históricos indicam maior exposição a preços baixos no primeiro e no último quadrante da safra e resultados médios mais favoráveis no segundo semestre, sem garantir safras futuras.

Esses indicadores são proxies macroeconômicas sobre dados históricos, não recomendação comercial; os detalhes metodológicos estão nas seções das perguntas abaixo.

---

## Passo a Passo: Clonar e Executar do Zero

Este guia prepara o ambiente local e o workspace Databricks para executar o pipeline completo, da ingestão até as tabelas Gold. Os comandos abaixo são executados no terminal local, exceto quando indicado.

### 1. Pré-requisitos

- Uma conta e um workspace Databricks com **Unity Catalog** habilitado. O [Databricks Free Edition](https://www.databricks.com/product/free-edition) pode ser usado se oferecer ao seu workspace as permissões e recursos necessários.
- Permissão para criar ou usar catálogo, schemas, volumes e executar Jobs/notebooks no workspace. A pessoa que autenticar o CLI também precisa ter permissão de escrita no volume de entrada CEPEA.
- Acesso à internet pelo workspace Databricks para consultar as APIs públicas do IBGE SIDRA e do Banco Central (BCB SGS).
- [Git](https://git-scm.com/) para clonar o repositório.
- [Databricks CLI versão 1.0.0 ou superior](https://docs.databricks.com/dev-tools/cli/install.html), para autenticar, validar, implantar e executar o Asset Bundle.

Instalação do CLI:

```powershell
# Windows (PowerShell)
winget install Databricks.DatabricksCLI
```

```bash
# macOS
brew tap databricks/tap && brew install databricks
```

No Linux, siga as instruções de instalação da [documentação oficial do Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html). Confirme a instalação com:

```bash
databricks --version
```

Não é necessário instalar Python, Spark ou dependências do projeto na máquina local: o pipeline executa no Databricks, e `xlrd==2.0.1` é declarada no ambiente serverless da task CEPEA.

### 2. Clonar o repositório

```bash
git clone https://github.com/elisiara/lakehouse-agro-soja.git
cd lakehouse-agro-soja
```

Execute os próximos comandos a partir da pasta clonada, onde está o arquivo `databricks.yml`.

### 3. Autenticar no workspace Databricks

Copie o endereço do workspace da barra do navegador e use-o no comando abaixo. O login abre o fluxo de autenticação no navegador e salva o perfil localmente em `~/.databrickscfg`; não coloque URL ou token no repositório.

```bash
databricks auth login --host https://<URL-do-seu-workspace> --profile agro-soja
databricks current-user me -p agro-soja
```

Se a autenticação falhar, confirme se o endereço é o do workspace (e não o da página inicial da conta) e se o perfil aparece na saída de `databricks auth profiles`.

### 4. Validar e implantar o Databricks Asset Bundle

Ainda na raiz do repositório, valide a configuração e os caminhos do Bundle:

```bash
databricks bundle validate -t dev -p agro-soja
```

Implante os notebooks e crie/atualize o Job no workspace:

```bash
databricks bundle deploy -t dev -p agro-soja
```

O target `dev` está configurado em `databricks.yml`. A implantação cria/atualiza os Jobs, mas não os executa.
Sempre que alterar um notebook ou a configuração do Bundle, execute novamente `databricks bundle deploy` antes de `databricks bundle run`: `run` executa a versão já implantada no workspace e não publica as alterações locais.

### 5. Arquivo CEPEA, setup inicial e carga do arquivo

Baixe a planilha XLS oficial do [Indicador de Soja CEPEA/ESALQ — Paranaguá (ID 92)](https://www.cepea.org.br/br/indicador/series/soja.aspx?id=92) para sua máquina. Salve-a com `CEPEA` no nome, por exemplo `CEPEA_soja_paranagua.xls`. A planilha não é versionada neste repositório; cada pessoa deve baixá-la diretamente da fonte e carregá-la no próprio workspace.

Após implantar o Bundle na etapa anterior, execute o Job de setup inicial. Ele roda `00_setup.py` para criar o catálogo `agro-soja`, o schema `bronze` e o volume único `landing` no Unity Catalog:

```bash
databricks bundle run setup_cepea -t dev -p agro-soja
```

O Job também cria as pastas `bcb`, `cepea` (`entrada`, `paranagua/xls` e `paranagua/json`) e `ibge` dentro do volume `landing` e pode ser repetido com segurança. Envie a planilha para `/Volumes/agro-soja/bronze/landing/cepea/entrada/` por uma das opções abaixo.

**Pelo terminal com Databricks CLI:**

```bash
databricks fs cp "/caminho/local/CEPEA_soja_paranagua.xls" dbfs:/Volumes/agro-soja/bronze/landing/cepea/entrada/CEPEA_soja_paranagua.xls --overwrite -p agro-soja
databricks fs ls dbfs:/Volumes/agro-soja/bronze/landing/cepea/entrada -p agro-soja
```

**Pelo Catalog Explorer no Databricks:**

1. Abra o **Catalog Explorer**.
2. Acesse `agro-soja` → `bronze` → `landing` → `cepea` → `entrada`.
3. Clique em **Upload files**.
4. Selecione a planilha baixada do CEPEA.
5. Confirme o upload.

Antes de executar o pipeline, confira que `entrada/` contém **exatamente um arquivo `.xls`** e que seu nome contém `CEPEA`. O notebook valida o formato, as colunas e a cobertura dos 120 meses (março/2016 a fevereiro/2026); arquiva o original e gera os arquivos JSON para a ingestão. O Job não baixa a planilha nem chama o CEPEA.

### 6. Executar o pipeline completo

```bash
databricks bundle run lakehouse_agro_soja -t dev -p agro-soja
```

O Job `lakehouse-agro-soja-pipeline` executa sete tasks: Bronze IBGE, BCB e CEPEA; Silver para cada fonte; e Gold após a conclusão das três tasks Silver. Acompanhe o estado e os logs em **Workflows / Jobs** no workspace Databricks. Ao concluir, as tabelas estarão nos schemas `bronze`, `silver` e `gold` do catálogo `agro-soja`.

Se uma etapa falhar, abra os logs da task no Job. Verifique especialmente permissões no Unity Catalog, autenticação/perfil do CLI, acesso do workspace às APIs IBGE/BCB e a presença de exatamente um `.xls` CEPEA no volume de entrada. O pipeline pode ser executado novamente com os mesmos dados; Bronze/Silver foram implementadas para evitar duplicações em reprocessamentos idênticos.

### Incrementalidade, reconciliação e reprocessamento

O estado fica no Unity Catalog, independente por fonte/período, em
`agro-soja.bronze.ingestion_checkpoints`; `ingestion_run_history` mantém o
resultado, volume, requisições, duração e falhas das consultas. Os checkpoints
são confirmados depois de gravar e validar a landing. A execução normal não
significa imutabilidade: as fontes têm reconciliações próprias e podem ser
forçadas pelo parâmetro
`reconciliar_historico=sim`.
O notebook `01_bronze_ingestao` exibe, por arquivo, o tamanho em bytes e a
contagem de registros na origem e na landing; divergências interrompem a
execução. Quando a API não informa um total separado, a contagem da origem é
feita sobre os registros recebidos. Com `extrair=nao`, o relatório mostra os
arquivos existentes e suas contagens, sem alegar uma conferência com a API.

- **IBGE SIDRA/PAM:** consulta somente anos ainda sem sucesso ou cuja
  reconciliação venceu (365 dias no Job). O parâmetro
  `reprocessar_periodo=AAAA` reconsulta um ano dentro do intervalo configurado.
  Quando a PAM publicar um novo ano, inclua-o em `ano_fim` da task IBGE no
  Bundle; o período consultado continua explícito e não assume publicação
  antecipada da safra corrente.
  Uma revisão gera um novo snapshot identificado pelo hash e permanece no
  histórico Bronze.
- **BCB SGS:** mantém checkpoints por série e mês; o Job reconsulta os dois
  meses-calendário mais recentes (`lookback_meses=2`) e reconcilia meses
  anteriores a cada 90 dias. O lookback é configurável e não substitui a
  reconciliação histórica. Use `reprocessar_periodo=AAAA-MM` para todas as
  séries ou `ID_DA_SERIE:AAAA-MM` para uma série.
- **CEPEA XLS:** compara SHA-256 do conteúdo, não nome/caminho. Conteúdo
  idêntico já registrado é ignorado; XLS revisado é arquivado em caminho
  imutável, e somente snapshots JSON dos meses com dados diferentes são novos.
  Informe `reprocessar_periodo=arquivo` para ler o XLS novamente.
- **Volumes/Auto Loader:** snapshots de landing são imutáveis e o checkpoint
  persistente do Auto Loader evita reler arquivos já observados. Arquivos XLS
  originais também são preservados sob nome derivado do SHA-256.

Na primeira execução, a Silver processa o histórico Bronze existente; depois,
usa Delta Change Data Feed e `silver.processed_bronze_versions` para ler somente
novos commits. O MERGE da Silver seleciona a versão pela captura mais recente,
e falha explicitamente se duas versões conflitantes não tiverem uma ordem
temporal confiável. Reexecuções repetem os mesmos MERGEs e só confirmam a versão
Bronze depois da transformação. A retenção do Change Data Feed é configurada
para 90 dias; uma indisponibilidade superior a esse período pode exigir uma
reconstrução da Silver a partir da Bronze preservada (`rebuild_silver=sim`).

Gold evita reconstrução quando as versões Delta das três tabelas Silver não
mudaram. Como várias agregações históricas dependem de séries macro completas,
uma mudança na Silver ainda provoca a reconstrução das tabelas Gold; a
atualização seletiva por dependências/chaves permanece uma limitação a validar
antes de alterar esses contratos. `rebuild_gold=sim` força a reconstrução mesmo
quando as versões Silver não mudaram.

Os parâmetros de consulta e reprocessamento podem ser informados na execução
manual das tasks no Databricks Workflows. A reconciliação consulta novamente a
fonte; ela não inventa um mecanismo de atualização que as APIs não oferecem.

---

## 1. Perguntas de Negócio, Resultados e APIs

### Perguntas e tabelas Gold que as respondem

O notebook Gold materializa as respostas às três perguntas de negócio abaixo. As tabelas analíticas são criadas com `CREATE OR REPLACE TABLE` e documentadas com `COMMENT`.

| Pergunta | Tabelas Gold que respondem |
| :--- | :--- |
| **P1 — Retenção:** em quais safras e UFs o ganho financeiro ou cambial estimado de postergar a venda supera o custo de oportunidade da Selic/CDI? | `kpi_custo_oportunidade_retencao` calcula as janelas pós-pico; `kpi_receita_por_hectare_safra` fornece o contexto de produção e câmbio. |
| **P2 — Sazonalidade macro regional:** considerando o calendário de colheita de cada UF, quais meses têm condições historicamente mais favoráveis de câmbio e custo financeiro? | `kpi_bcb_mensal` resume as séries do BCB; `kpi_janela_colheita_uf_ano_mes` calcula os indicadores por UF/safra/mês; `kpi_sazonalidade_regional` compara os meses por região. |
| **P3 — Comercialização CEPEA:** em quais meses e quadrantes da safra os preços apareceram repetidamente entre os mais altos ou mais baixos, e qual payoff médio foi observado? | `kpi_comercializacao_soja_mensal`, `kpi_janela_comercializacao_soja`, `kpi_payoff_comercializacao_por_safra` e `kpi_payoff_comercializacao_quadrante` respondem por mês, safra e quadrante. |

As conferências de soma e contagem Gold/Silver são opcionais e ficam no notebook Silver: depois de atualizar Gold, execute `02_silver.py` com `validar_gold=sim`.

### Pergunta de negócio 1 — custo de oportunidade da retenção
> **Em quais safras e estados brasileiros o ganho financeiro ou cambial de postergar a venda da soja supera o custo de oportunidade dos juros (Selic/CDI), considerando o calendário regional de colheita?**

Para responder a essa pergunta, o pipeline combina produtividade e valor bruto da produção agrícola por Unidade da Federação (UF) e ano-safra com a taxa de câmbio (PTAX) e o custo do dinheiro (Selic e CDI) durante o mês de pico e a janela regular de colheita de cada região.

O indicador de retenção usa a PTAX como **proxy cambial**, mantendo constante o preço de referência em USD/t derivado do valor anual da PAM. Ele compara a variação cambial do mês de avaliação contra o mês de pico com a composição das taxas diárias Selic e CDI desde o fim do mês de pico. Não representa uma cotação mensal observada da soja nem inclui armazenagem, seguro, quebra, frete ou basis.

**Resposta calculada para 2016–2025:** foram avaliadas **392 janelas UF/safra/mês** após o pico de colheita com dados comparáveis. Em **172 (43,9%)**, o saldo estimado foi positivo contra Selic e CDI simultaneamente. A postergação não superou os juros na maioria das janelas e o resultado deve ser interpretado como proxy macroeconômica, não como recomendação comercial.

| Faixa de janelas positivas contra Selic e CDI | UFs | Janelas positivas / comparáveis | Percentual |
| :--- | :--- | :---: | :---: |
| Maior proporção | AP | 10 / 20 | 50,0% |
| Grupo intermediário | AC, BA, DF, GO, MA, MG, MS, MT, PA, PI, PR, RO, RR, RS, SC, SP, TO | 9 / 20 cada | 45,0% |
| Abaixo da média | AM | 5 / 14 | 35,7% |
| Menor proporção | ES | 2 / 8 | 25,0% |
| Menor proporção | RJ | 2 / 10 | 20,0% |

![Receita bruta por hectare por UF na safra 2025](images/pergunta1-receita-bruta-hectare-uf-safra-2025.png)

*Figura — P1: receita bruta por hectare por UF na safra 2025 (tabela `gold.kpi_receita_por_hectare_safra`), contexto de produção para a análise de retenção.*

![Retenção da soja: evolução dos retornos, custos e janelas favoráveis](images/pergunta1-retencao-janelas-selic-cdi.png)

*Figura — P1: evolução anual do ganho cambial médio (PTAX), do maior custo acumulado entre Selic e CDI e da proporção de janelas favoráveis; frequência acumulada por UF e mapa de calor UF × safra (`gold.kpi_custo_oportunidade_retencao` e `gold.kpi_janela_colheita_uf_ano_mes`). Cinza no mapa indica ausência de janelas comparáveis.*

`kpi_janela_colheita_uf_ano_mes` compara a PTAX média mensal com a média anual do mesmo ano-safra, reduzindo o viés da tendência nominal do câmbio. As séries SGS 11 (Selic) e 12 (CDI) já são observações diárias expressas em porcentagem; seus fatores mensais são compostos diretamente como `EXP(SUM(LN(1 + taxa/100))) - 1`. `kpi_sazonalidade_regional` resume essas observações por região e mês, considerando somente meses abrangidos pelos calendários das UFs. O score combina igualmente o percentil histórico de câmbio (maior é melhor) e a média dos percentis inversos de Selic/CDI (menores custos são melhores). É uma comparação macroeconômica, não um preço realizado da soja, e não distribui a produção anual da PAM entre meses.

### Pergunta de negócio 2 — sazonalidade macro e janelas por região
> **Considerando o calendário de colheita de cada UF, quais meses apresentam historicamente condições mais favoráveis (câmbio mais alto e menor pressão de custo financeiro) e quais apresentam maior desvantagem para vender?**

**Resposta calculada para 2016–2025:** março foi a janela de menor score em todas as regiões que o incluem. Abril ficou entre os melhores em quatro regiões; no Norte, setembro foi o melhor mês, seguido de outubro. Nordeste e Sul tiveram empate entre abril e junho. A classificação é **relativa aos meses cobertos pela janela de colheita da própria região**; “mais favorável” não significa necessariamente PTAX acima da média anual.

| Região | Meses da janela coberta | Melhor mês (score; PTAX vs. média anual; Selic/CDI efetivas mensais) | Maior desvantagem (score; PTAX vs. média anual; Selic/CDI efetivas mensais) |
| :--- | :--- | :--- | :--- |
| Centro-Oeste | jan–mai | Abril (0,750; −0,984%; 0,7068% / 0,7064%) | Março (0,250; −1,342%; 0,7652% / 0,7648%) |
| Nordeste | fev–jun | Abril e junho (empate; 0,625). Abr.: −0,984%; 0,7068% / 0,7064%. Jun.: −0,933%; 0,7451% / 0,7448%. | Março (0,250; −1,342%; 0,7652% / 0,7648%) |
| Norte | jan–out | Setembro (0,833; +1,035%; 0,7379% / 0,7376%). Outubro também ficou bem posicionado (0,778). | Março (0,222; −1,342%; 0,7652% / 0,7648%) |
| Sudeste | fev–mai | Abril (0,667; −0,984%; 0,7068% / 0,7064%) | Março (0,333; −1,342%; 0,7652% / 0,7648%) |
| Sul | fev–jun | Abril e junho (empate; 0,625). Abr.: −0,984%; 0,7068% / 0,7064%. Jun.: −0,933%; 0,7451% / 0,7448%. | Março (0,250; −1,342%; 0,7652% / 0,7648%) |

O score varia de 0 a 1 e combina igualmente o percentil da PTAX relativa (maior é melhor) e a média dos percentis inversos das taxas efetivas Selic/CDI (menores custos são melhores). As 10 safras tiveram dados macro completos para os meses listados. Os números acima foram recalculados a partir das APIs públicas do IBGE/BCB aplicando o calendário e as regras do projeto; a conclusão das tasks no workspace não substitui a consulta às tabelas no catálogo nem a conferência opcional Gold/Silver (ver seções 6 e 7).

O notebook `03_gold.py` também gera gráficos Matplotlib do calendário de colheita, receita por hectare na safra mais recente, score sazonal por região e indicadores macro mensais da safra mais recente. Para retenção, um painel combina: (1) a evolução anual do ganho cambial médio, a média do maior custo acumulado entre Selic e CDI em cada janela e a porcentagem de janelas que superaram ambas; (2) a frequência acumulada por UF, com percentual e contagem positiva/avaliada; e (3) um mapa de calor UF × safra, com os percentuais escritos nas células. No mapa, cinza significa que não há janela comparável.

No score sazonal, verde destaca o mês de maior score da região, vermelho o menor e azul os meses intermediários. O score (0–1) é um ranking relativo entre os meses abrangidos pelo calendário de colheita da região — não é percentual, probabilidade ou retorno garantido. O gráfico macro mensal apresenta apenas a safra mais recente: barras verdes representam PTAX acima da média anual e vermelhas abaixo; a linha representa o maior custo mensal entre Selic e CDI. Os valores aparecem nos gráficos para facilitar a leitura, e as taxas Selic/CDI individuais continuam disponíveis nas tabelas Gold. Esses gráficos são indicadores macroeconômicos/proxies, não medidas de lucro real. Cada gráfico coleta no driver somente resultados pequenos já agregados na Gold.

![Favorabilidade histórica por mês da janela de colheita](images/pergunta2-favorabilidade-mes-colheita.png)

*Figura — P2: score de favorabilidade (0–1) por mês da janela de colheita em cada região (`gold.kpi_sazonalidade_regional`). Verde destaca o mês de maior score, vermelho o de menor e azul os intermediários.*

![Componentes históricos da sazonalidade por região: câmbio vs. custo financeiro](images/pergunta2-componentes-sazonalidade-regiao.png)

*Figura — P2: decomposição do score por região — PTAX média mensal versus média anual e maior custo efetivo mensal entre Selic e CDI (`gold.kpi_janela_colheita_uf_ano_mes`).*

![Perfil macro mensal da safra mais recente](images/pergunta2-perfil-macro-mensal-safra-2025.png)

*Figura — P2: perfil macro da safra mais recente (2025) — PTAX versus média anual por mês e limite mensal do maior custo entre Selic e CDI. Não representa o ranking histórico.*

### Pergunta de negócio 3 — janelas de comercialização da soja
> **Em quais meses e quadrantes da safra (março–fevereiro) o preço CEPEA da saca de 60 kg apareceu repetidamente entre os mais altos ou mais baixos, e qual payoff médio foi observado em cada janela nas safras 2016–2025?**

#### Como a análise responde

O Job usa o indicador CEPEA/ESALQ **Paranaguá (ID 92)**. A Silver guarda uma cotação diária em R$/saca de 60 kg. Na Gold, cada mês é representado pela média de suas cotações diárias; para classificar meses extremos e calcular os payoffs, entram somente safras com os 12 meses cotados.

O ano da safra é o ano em que março começa: a safra 2016 vai de março/2016 a fevereiro/2017 e a safra 2025 vai de março/2025 a fevereiro/2026. Os quadrantes seguem as imagens: **P1 março–junho, P2 julho–outubro, P3 novembro–dezembro e P4 janeiro–fevereiro**. O payoff de cada quadrante compara seu preço médio com a média dos 12 preços médios mensais daquela safra:

`payoff (%) = (preço médio do quadrante / preço médio dos 12 meses da safra − 1) × 100`

#### Resposta calculada para 2016–2025

A planilha fornecida contém **2.494 cotações diárias**, cobre os **120 meses** das dez safras e registra preços de **R$ 64,25 a R$ 207,14** por saca. O menor e o maior preço médio mensal foram **R$ 65,82** e **R$ 199,60**. Não foram observados preços diários iguais a zero ou negativos no período.

O preço médio mensal mais alto ocorreu em março, novembro e fevereiro em **2 das 10 safras (20%)** cada. Fevereiro foi o mês mais barato em **4 safras (40%)**. A tabela mostra a frequência histórica de cada mês ter sido o mais caro ou o mais barato da respectiva safra:

| Mês da safra | Safras em que foi o mais caro | Safras em que foi o mais barato |
| :--- | ---: | ---: |
| Março | 2 (20%) | 2 (20%) |
| Abril | 0 (0%) | 2 (20%) |
| Maio | 0 (0%) | 0 (0%) |
| Junho | 1 (10%) | 1 (10%) |
| Julho | 0 (0%) | 0 (0%) |
| Agosto | 0 (0%) | 0 (0%) |
| Setembro | 1 (10%) | 0 (0%) |
| Outubro | 0 (0%) | 0 (0%) |
| Novembro | 2 (20%) | 0 (0%) |
| Dezembro | 1 (10%) | 0 (0%) |
| Janeiro | 1 (10%) | 1 (10%) |
| Fevereiro | 2 (20%) | 4 (40%) |

| Quadrante | Preço médio (R$/saca) | Payoff médio vs. safra | Safras com payoff positivo | Safras com mês mais caro | Safras com mês mais barato |
| :--- | ---: | ---: | ---: | ---: | ---: |
| P1 (mar–jun) | 119,48 | −2,92% | 30% | 30% | 50% |
| P2 (jul–out) | 124,57 | +1,63% | 80% | 10% | 0% |
| P3 (nov–dez) | 126,35 | +2,95% | 60% | 30% | 0% |
| P4 (jan–fev) | 122,64 | −0,36% | 40% | 30% | 50% |

**Leitura do resultado:** P3 teve o maior preço médio e o maior payoff médio (+2,95%). P2 teve a maior frequência de payoff positivo (8 em 10 safras). P1 e P4 concentraram os meses mais baratos (5 em 10 safras cada); P2 e P3 não contiveram o mês mais barato em nenhuma das safras avaliadas. Assim, os dados históricos indicam maior exposição a preços baixos em P1/P4 e resultados médios mais favoráveis em P2/P3, sem garantir o comportamento de safras futuras.

![Payoff histórico e frequência de acerto/erro por quadrante](images/pergunta3-payoff-quadrantes.png)

*Figura — P3: payoff médio versus preço médio da safra por quadrante (P1–P4), com preço médio, percentual de acerto e de erro por quadrante (`gold.kpi_payoff_comercializacao_quadrante`).*

![Frequência histórica de cada mês entre os maiores e menores preços da safra](images/pergunta3-frequencia-mes-maior-menor-preco.png)

*Figura — P3: frequência histórica (safras 2016–2025) de cada mês figurar entre os maiores e entre os menores preços da safra (`gold.kpi_janela_comercializacao_soja`).*

![Preço médio mensal CEPEA por ano-safra com destaque de mínimos e máximos](images/pergunta3-preco-mensal-cepea-min-max.png)

*Figura — P3: preço médio mensal CEPEA (R$/saca de 60 kg) por ano-safra, com destaque dos mínimos e máximos mensais e o resumo anual por safra (`gold.kpi_comercializacao_soja_mensal`).*

As frequências são contagens históricas das dez safras, não probabilidades futuras nem recomendação de venda. Se houver empate entre meses extremos, cada mês empatado é contado, portanto as frequências mensais podem somar mais de 100%. Os valores acima foram calculados localmente a partir do XLS fornecido; a conclusão das tasks no workspace não confirma individualmente a presença e a reconciliação de cada tabela Gold no catálogo (ver seções 6 e 7).

#### Fonte e licença

A série é uma referência de Paranaguá, não uma cotação local do Rio Grande do Sul. O CEPEA informa que o conteúdo do seu site — incluindo dados — é disponibilizado sob **Creative Commons Atribuição-NãoComercial 4.0 Internacional (CC BY-NC 4.0)**. Consulte a [página de licença do CEPEA](https://www.cepea.org.br/br/licenca-de-uso-de-dados.aspx) e o [resumo oficial da CC BY-NC 4.0](https://creativecommons.org/licenses/by-nc/4.0/deed.pt-br). Em termos gerais, a licença permite compartilhar e adaptar o material, desde que sejam cumpridas estas condições:

- **Atribuição:** creditar CEPEA/ESALQ e o indicador, incluir links para a fonte e para a licença, e indicar as alterações feitas (por exemplo, conversão para JSON, médias mensais e classificação por safra).
- **Não comercial:** não usar o material com finalidade principalmente dirigida a vantagem comercial ou compensação monetária. O CEPEA informa que usos comerciais dependem de autorização expressa.
- **Sem endosso ou restrições adicionais:** não sugerir que CEPEA/ESALQ apoia o projeto e não aplicar termos ou medidas técnicas que impeçam terceiros de exercer direitos concedidos pela licença.

Um repositório GitHub público **não é automaticamente um uso comercial**, mas publicar o XLS nele é redistribuir uma cópia dos dados e continua sujeito à licença. Para evitar distribuição inadvertida, este projeto não versiona a planilha: cada pessoa a baixa e envia ao próprio Volume Databricks. Se o projeto for usado por uma empresa, integrado a produto/serviço comercial ou distribuído para obter vantagem comercial, confirme o enquadramento com o CEPEA e obtenha autorização quando necessário. Esta documentação não é aconselhamento jurídico; a licença completa prevalece.

**Atribuição sugerida:** `Fonte: CEPEA/ESALQ, Indicador de Soja Paranaguá (ID 92), [série histórica](https://www.cepea.org.br/br/indicador/series/soja.aspx?id=92), acesso em AAAA-MM-DD. Dados tratados para médias mensais e safras 2016–2025. Licença CC BY-NC 4.0.`

**Download e ingestão:** a planilha XLS oficial do [Indicador de Soja CEPEA/ESALQ — Paranaguá (ID 92)](https://www.cepea.org.br/br/indicador/series/soja.aspx?id=92) é fornecida e enviada manualmente por cada pessoa ao próprio volume Databricks; o Job não faz chamada HTTP ao CEPEA. O projeto não redistribui a planilha, que está sujeita à licença indicada acima. As instruções de preparo e upload estão no [passo a passo para clonar e executar](#passo-a-passo-clonar-e-executar-do-zero).

### APIs escolhidas

| Fonte | API / Endpoint | Escopo e parâmetros | Granularidade na origem |
| :--- | :--- | :--- | :--- |
| **IBGE SIDRA (PAM)** | `https://apisidra.ibge.gov.br/values/t/1612/n3/all/v/214,215,216,112/p/{ano}/c81/2713` | Tabela **1612** (Lavouras Temporárias), `n3/all` (todas as UFs), `c81/2713` (Soja em grão), anos `2016` a `2025` (10 anos, intervalo inclusivo), variáveis:<br>• `214`: Quantidade produzida (t)<br>• `215`: Valor da produção (mil R$)<br>• `216`: Área colhida (ha)<br>• `112`: Rendimento médio (kg/ha) | 1 registro JSON por `(UF, variável, ano)` + 1 registro inicial de cabeçalho |
| **BCB SGS** | `https://api.bcb.gov.br/dados/serie/bcdata.sgs.{series_id}/dados` | Séries diárias em fatias mensais (anos `2016` a `2025`, 10 anos, intervalo inclusivo; meses `1` a `12`, `formato=json`):<br>• `11`: Taxa **Selic**<br>• `12`: Taxa **CDI**<br>• `10813`: **PTAX venda** | 1 registro JSON por `(series_id, data)` |
| **CEPEA/ESALQ** | [Série histórica da soja — `id=92`](https://www.cepea.org.br/br/indicador/series/soja.aspx?id=92) | XLS oficial do indicador **Paranaguá**, enviado manualmente ao volume de entrada. O filtro inclui cotações de março/2016 a fevereiro/2026, formando as safras 2016–2025. O original é arquivado na landing e convertido em JSON diário para o Auto Loader. | 1 cotação diária em R$/saca de 60 kg (com coluna auxiliar em US$) |

> **Nota:** a série CEPEA é fornecida em planilha XLS, não em API JSON. O notebook instala `xlrd==2.0.1` quando ausente; no Job, essa dependência é instalada pelo ambiente serverless da task CEPEA. A página do indicador informa que os valores são por saca de 60 kg e aponta a licença CC BY-NC 4.0.

---

## 2. Arquitetura e Desenho das Camadas

### Fluxo de dados e infraestrutura (Unity Catalog)

- **Catálogo**: `` `agro-soja` ``
- **Schemas**: `bronze`, `silver`, `gold`
- **Volumes (Bronze)**: `landing` (pastas `ibge/`, `bcb/` e `cepea/`), `checkpoints`

```text
Fontes públicas (IBGE SIDRA, BCB SGS & CEPEA/ESALQ)
  │
  ▼  [01_bronze_ingestao.py] Extração HTTP com retry/backoff + caminho determinístico
Volume Landing (XLS fornecido + JSON bruto)
  ├── /Volumes/agro-soja/bronze/landing/ibge/ano={ano}/mes=01.json
  ├── /Volumes/agro-soja/bronze/landing/bcb/series_id={id}/ano={ano}/mes={mm}.json
  ├── /Volumes/agro-soja/bronze/landing/cepea/entrada/{arquivo}.xls
  ├── /Volumes/agro-soja/bronze/landing/cepea/paranagua/xls/cepea_soja_paranagua_{sha256}.xls
  └── /Volumes/agro-soja/bronze/landing/cepea/paranagua/json/ano={ano}/mes={mm}/cepea_soja_{sha256}.json
  │
  ▼  Auto Loader (cloudFiles, availableNow=True, checkpoint separado por fonte)
Camada Bronze (Delta, append-only com metadados de rastreabilidade)
  ├── `agro-soja`.bronze.ibge_pam_soja_raw
  ├── `agro-soja`.bronze.bcb_sgs_raw
  └── `agro-soja`.bronze.cepea_soja_paranagua_raw
  │
  ▼  [02_silver.py] Escopo, tipagem, Data Quality, deduplicação e MERGE por chave + versão
Camada Silver (Delta, contrato explícito e histórico versionado)
  ├── `agro-soja`.silver.ibge_pam_soja
  ├── `agro-soja`.silver.bcb_sgs
  └── `agro-soja`.silver.cepea_soja_paranagua
  │
  ▼  [03_gold.py] Dimensão auxiliar de colheita + agregações e KPIs analíticos
Camada Gold (Delta, pronta para consumo analítico / BI)
  ├── `agro-soja`.gold.dim_calendario_colheita_soja
  ├── `agro-soja`.gold.kpi_bcb_mensal
  ├── `agro-soja`.gold.kpi_receita_por_hectare_safra
  ├── `agro-soja`.gold.kpi_custo_oportunidade_retencao
  ├── `agro-soja`.gold.kpi_janela_colheita_uf_ano_mes
  ├── `agro-soja`.gold.kpi_sazonalidade_regional
  ├── `agro-soja`.gold.kpi_comercializacao_soja_mensal
  ├── `agro-soja`.gold.kpi_janela_comercializacao_soja
  ├── `agro-soja`.gold.kpi_payoff_comercializacao_por_safra
  └── `agro-soja`.gold.kpi_payoff_comercializacao_quadrante
```

### Orquestração no Databricks (`databricks.yml`)

O bundle define o Job **`lakehouse-agro-soja-pipeline`** com 7 tasks e `max_concurrent_runs=1`. O DAG declarado é:

```mermaid
flowchart LR
  BI["bronze_ibge"]
  BB["bronze_bcb"]
  BC["bronze_cepea"]
  SI["silver_ibge"]
  SB["silver_bcb"]
  SC["silver_cepea"]
  G["gold"]

  BI -->|ALL_DONE| BB
  BB -->|ALL_DONE| BC
  BI -->|ALL_SUCCESS padrão| SI
  BB -->|ALL_DONE| SB
  SI -->|ALL_DONE| SB
  BC -->|ALL_DONE| SC
  SB -->|ALL_DONE| SC
  BI -->|ALL_SUCCESS padrão| G
  BB -->|ALL_SUCCESS padrão| G
  BC -->|ALL_SUCCESS padrão| G
  SI -->|ALL_SUCCESS padrão| G
  SB -->|ALL_SUCCESS padrão| G
  SC -->|ALL_SUCCESS padrão| G
```

`ALL_DONE` significa que a task pode iniciar quando suas dependências terminarem, mesmo se alguma falhar. Tasks sem `run_if` explícito usam `ALL_SUCCESS`. A task Gold depende explicitamente das seis tasks Bronze/Silver.

| Task | Notebook | Dependências e condição | Parâmetros principais |
| :--- | :--- | :--- | :--- |
| `bronze_ibge` | `notebooks/01_bronze_ingestao.py` | — | `fonte=ibge`, `ano_inicio=2016`, `ano_fim=2025`, `extrair=sim` |
| `bronze_bcb` | `notebooks/01_bronze_ingestao.py` | `bronze_ibge` (`ALL_DONE`) | `fonte=bcb`, `ano_inicio=2016`, `mes_inicio=1`, `lookback_meses=2`, `extrair=sim` |
| `bronze_cepea` | `notebooks/01_bronze_ingestao.py` | `bronze_bcb` (`ALL_DONE`) | `fonte=cepea`, safras `2016`–`2025`; XLS previamente enviado; ambiente serverless com `xlrd==2.0.1` |
| `silver_ibge` | `notebooks/02_silver.py` | `bronze_ibge` (`ALL_SUCCESS`, padrão) | `fonte=ibge` |
| `silver_bcb` | `notebooks/02_silver.py` | `bronze_bcb` e `silver_ibge` (`ALL_DONE`) | `fonte=bcb` |
| `silver_cepea` | `notebooks/02_silver.py` | `bronze_cepea` e `silver_bcb` (`ALL_DONE`) | `fonte=cepea` |
| `gold` | `notebooks/03_gold.py` | As seis tasks anteriores (`ALL_SUCCESS`, padrão) | — |

O Job separado **`lakehouse-agro-soja-setup-cepea`** executa `notebooks/00_setup.py` para criar o catálogo e os recursos necessários ao upload da planilha CEPEA. Execute-o antes do upload com `databricks bundle run setup_cepea -t dev -p agro-soja`.

---

## 3. Decisões de Modelagem: Grão, Chave, Versão e Escopo

| Camada / Tabela | Grão | Chave Lógica | Versão / Rastreabilidade | Decisões de Escopo e Limpeza |
| :--- | :--- | :--- | :--- | :--- |
| **Bronze IBGE**<br>`ibge_pam_soja_raw` | 1 linha por item do array JSON da API SIDRA | N/A (append bruto) | `_ingested_at`, `_source_file` (`_metadata.file_path`) | Preserva fielmente a resposta da API, **incluindo** a linha inicial de rótulos de colunas enviada pelo SIDRA. |
| **Bronze BCB**<br>`bcb_sgs_raw` | 1 linha por registro diário JSON do SGS | N/A (append bruto) | `_ingested_at`, `_source_file` (`_metadata.file_path`) | Preserva todos os campos brutos particionados por `series_id,ano,mes`. |
| **Bronze CEPEA**<br>`cepea_soja_paranagua_raw` | 1 linha por cotação diária convertida do XLS histórico | N/A (append bruto) | `_ingested_at`, `_source_file`; arquivos versionados por hash do conteúdo | Lê um único XLS enviado a `landing/cepea/entrada`, preserva o original em `landing/cepea/paranagua/xls` e registra JSONs de cotações em BRL/USD particionados por ano/mês. Confere a contagem da planilha contra a landing e permite reprocessar revisões. |
| **Silver IBGE**<br>`ibge_pam_soja` | **1 linha por UF e ano-safra** (métricas pivotadas em colunas) | `(codigo_uf, ano_safra)` | `_source_version`: `SHA-256` de `codigo_uf \| ano_safra \| quantidade_ton \| valor_producao_mil_reais \| area_colhida_ha \| rendimento_kg_ha` | • **Filtro de escopo**: exige `D1C` (`^\d+$`), `D2C` (`^\d+$`), `D3C` (`^\d{4}$`) e `D3C == ano` da partição, descartando o cabeçalho do SIDRA e anos divergentes.<br>• **Marcadores da PAM**: `-` e `--` viram `0`; demais strings passam por `try_cast` com vírgula substituída por ponto (marcadores como `..` viram `NULL`, são contabilizados e removidos se afetarem métricas obrigatórias).<br>• **Enriquecimento**: mapeia `codigo_uf` → `uf_sigla` (27 UFs). |
| **Silver BCB**<br>`bcb_sgs` | **1 linha por série SGS e data** | `(series_id, data_referencia)` | `_source_version`: `SHA-256` de `series_id \| data_referencia \| valor` | Converte `data` (`dd/MM/yyyy` → `DATE`) e `valor` (`DECIMAL(18,6)`), adicionando `serie_nome` (`selic`, `cdi`, `ptax_venda`). |
| **Silver CEPEA**<br>`cepea_soja_paranagua` | **1 linha por indicador e data** | `(indicador, data_referencia)` | `_source_version`: `SHA-256` de data, indicador e preços | Schema explícito e comentários por coluna. Converte data, preços e timestamp; conta chaves/preços/timestamps inválidos e datas futuras. Em datas repetidas mantém a captura mais recente. Valores negativos são preservados (não são tratados como inválidos por sinal). |
| **Gold Dimensão**<br>`dim_calendario_colheita_soja` | **1 linha por UF produtora** | `uf` | Tabela auxiliar estática (`INSERT OVERWRITE`) | Cobre **21 UFs** com janela regional de colheita (`mes_inicio_colheita`, `mes_pico_colheita`, `mes_fim_janela_regular`). UFs sem produção regular mapeada não entram no inner join da Gold. |
| **Gold KPI Safra**<br>`kpi_receita_por_hectare_safra` | **1 linha por UF e ano-safra** (dentro das 21 UFs do calendário) | `(codigo_uf, ano_safra)` | Derivada da Silver + Dimensão | Calcula `receita_bruta_r_hA` e `receita_bruta_usd_hA` cruzando o valor da produção por hectare com a média mensal de **PTAX, Selic e CDI no mês de pico da colheita** da respectiva UF. |
| **Gold Retenção**<br>`kpi_custo_oportunidade_retencao` | **1 linha por UF, ano-safra e mês após o pico**, até o fim da janela regular | `(codigo_uf, ano_safra, mes_avaliacao)` | Derivada da Silver + Dimensão + séries diárias do BCB | Compara a valorização cambial da PTAX média mensal (assumindo preço USD/t constante, derivado da PAM anual) com o custo de oportunidade acumulado por composição das taxas diárias Selic e CDI, já expressas em porcentagem ao dia. Expõe ganhos, custos, saldos por tonelada e flags `supera_selic`, `supera_cdi` e `supera_selic_e_cdi`. Taxas ausentes não são tratadas como resultado positivo ou negativo. |
| **Gold Janela de colheita**<br>`kpi_janela_colheita_uf_ano_mes` | **1 linha por UF, ano-safra e mês** na janela regular de colheita | `(codigo_uf, ano_safra, mes)` | Derivada da Silver + Dimensão + séries diárias do BCB | Expõe a PTAX mensal relativa à média anual do ano-safra e as taxas efetivas mensais Selic/CDI, além da cobertura em observações diárias. Selic/CDI são compostas diretamente a partir dos percentuais diários observados no SGS. |
| **Gold Sazonalidade**<br>`kpi_sazonalidade_regional` | **1 linha por região e mês** que pertença ao calendário de colheita | `(regiao, mes)` | Agregação histórica de `kpi_janela_colheita_uf_ano_mes` | Resume a variação relativa da PTAX e os custos efetivos mensais nas safras disponíveis. `score_favorabilidade` combina igualmente o percentil de câmbio (maior é melhor) e a média dos percentis inversos de Selic/CDI (menores custos são melhores); `classificacao_janela` identifica os meses de maior e menor score. A produção anual não é replicada nem atribuída artificialmente aos meses. |
| **Gold Comercialização mensal**<br>`kpi_comercializacao_soja_mensal` | **1 linha por safra e mês** no ciclo março–fevereiro | `(ano_safra, mes)` | Agregação diária mensal de `silver.cepea_soja_paranagua` | Mantém média mensal, mínima/máxima diária, cobertura de 12 meses e payoff relativo. Só marca maiores/menores preços quando a safra está completa; empates são preservados. |
| **Gold Janelas comerciais**<br>`kpi_janela_comercializacao_soja` | **1 linha por mês do ano agrícola** | `mes` | Frequência em safras com 12 meses cotados | Reporta preço médio histórico e frequência com que o mês ficou entre os mais caros/mais baratos. |
| **Gold Payoff por safra**<br>`kpi_payoff_comercializacao_por_safra` | **1 linha por safra e quadrante P1–P4** | `(ano_safra, quadrante)` | Agregação de meses completos | Calcula média do quadrante contra média de todos os meses da safra e registra se ele contém o mês de maior/menor preço. |
| **Gold Payoff agregado**<br>`kpi_payoff_comercializacao_quadrante` | **1 linha por quadrante P1–P4** | `quadrante` | Agregação das safras completas | Resume payoff médio, frequência de payoff positivo e frequência histórica de conter o mês de maior (acerto) ou menor preço (erro). |

### Convenção de particionamento na Landing
- **IBGE**: o dado da PAM é anual; para manter o layout padronizado por ano/mês na landing, utiliza-se `mes=01.json` como fatia anual determinística (`ano={ano}/mes=01.json`).
- **BCB**: extraído em fatias mensais (`series_id={series_id}/ano={ano}/mes={mes:02d}.json`) para evitar timeouts e permitir reprocessamento granular.
- **CEPEA Paranaguá**: o XLS completo é preservado em `landing/cepea/paranagua/xls`; JSONs mensais com hash do conteúdo vão para `landing/cepea/paranagua/json/ano={ano}/mes={mes}`. O hash evita duplicação de snapshots idênticos e permite reingestão quando o CEPEA revisa valores.
- **Entrada CEPEA**: envie exatamente um arquivo `.xls` para `landing/cepea/entrada/` antes de iniciar `bronze_cepea`; o Job não acessa o site CEPEA.

---

## 4. Regras de Data Quality (Silver)

O notebook [02_silver.py](notebooks/02_silver.py) avalia regras de escopo e qualidade antes do `MERGE`, imprime a contagem de linhas que violam cada regra e aplica o tratamento definido abaixo. As linhas inválidas são excluídas da Silver; não são marcadas nem fazem o Job falhar. Chaves repetidas são contadas como **todas as linhas pertencentes a grupos com mais de uma versão** (não apenas as linhas excedentes) e resolvidas por `latest_version`, que mantém a captura mais recente.

As contagens abaixo vêm de uma leitura integral, somente leitura, das tabelas Bronze em **2026-12-11**. No Job incremental, os números do log referem-se ao lote de mudanças; `rebuild_silver=sim` faz a avaliação sobre a Bronze completa e também executa o `MERGE`. Os limites numéricos são faixas de sanidade com margem sobre a distribuição observada: IBGE (`quantidade_ton` 0–50.175.032, `area_colhida_ha` 0–12.788.611, `rendimento_kg_ha` 0–4.208), BCB Selic/CDI (0,007469–0,055131) e PTAX (3,050400–6,208000). O notebook imprime essas distribuições no lote avaliado. No CEPEA, a faixa observada foi R$ 64,25–R$ 207,14; não há regra de positividade.

### IBGE (`silver_ibge`)
*Pré-filtro: linhas de cabeçalho SIDRA, códigos não numéricos e ano divergente da partição são descartados e reportados em `Escopo IBGE`. A Bronze tinha 2.943 linhas; 2.160 entraram no escopo e formaram 540 linhas após o pivot. As contagens de DQ abaixo usam essas 540 linhas; 270 chaves estavam repetidas em duas versões cada e a Silver resultante tem 270 linhas sem chave duplicada.*

| Regra | Condição verificada no notebook | Decisão aplicada | Linhas violadas (snapshot integral) |
| :--- | :--- | :--- | :--- |
| **Chave nula** | `codigo_uf IS NULL OR ano_safra IS NULL` | **Excluída** antes do `MERGE`; Job continua | **0 / 540** |
| **Chave repetida** | Mais de 1 linha com mesmo `(codigo_uf, ano_safra)` | Mantém a versão mais recente via `latest_version` | **540 / 540** (270 chaves repetidas) |
| **Valores fora do intervalo plausível** | `quantidade_ton` nulo ou fora de `[0, 100.000.000]`; `area_colhida_ha` nulo ou fora de `[0, 30.000.000]`; `rendimento_kg_ha` nulo ou fora de `[0, 6.000]` | **Excluída** antes do `MERGE`; Job continua | **0 / 540** |
| **Ano futuro** | `ano_safra > year(current_date())` | **Excluída** antes do `MERGE`; Job continua | **0 / 540** |

### BCB (`silver_bcb`)

*A Bronze tinha 15.861 linhas, todas das séries configuradas. Depois da deduplicação, a Silver tem 8.236 chaves sem repetição.*

| Regra | Condição verificada no notebook | Decisão aplicada | Linhas violadas (snapshot integral) |
| :--- | :--- | :--- | :--- |
| **Chave nula** | `series_id IS NULL OR data_referencia IS NULL` | **Excluída** antes do `MERGE`; Job continua | **0 / 15.861** |
| **Chave repetida** | Mais de 1 linha com mesmo `(series_id, data_referencia)` | Mantém a versão mais recente via `latest_version` | **15.235 / 15.861** (7.610 chaves repetidas; até 3 versões por chave) |
| **Valor fora do intervalo plausível** | `valor IS NULL`; PTAX (`10813`) fora de `[0.01, 20]`; Selic/CDI (`11`, `12`) fora de `[-1, 1]` | **Excluída** antes do `MERGE`; Job continua | **0 / 15.861** |
| **Data futura** | `data_referencia > current_date()` | **Excluída** antes do `MERGE`; Job continua | **0 / 15.861** |

### CEPEA/ESALQ Paranaguá (`silver_cepea_paranagua`)

*As 4.988 linhas da Bronze estavam dentro do escopo; eram dois snapshots para cada uma das 2.494 datas. A Silver resultante tem 2.494 linhas e nenhuma chave duplicada.*

| Regra | Condição verificada no notebook | Decisão aplicada | Linhas violadas (snapshot integral) |
| :--- | :--- | :--- | :--- |
| **Fora do escopo** | Data anterior a `2016-03-01`, posterior a `2026-02-28` ou não convertível para DATE | **Excluída** da Silver; Job continua | **0 / 4.988** |
| **Chave nula** | `data_referencia IS NULL OR indicador IS NULL` | **Excluída** antes do `MERGE`; Job continua | **0 / 4.988** |
| **Chave repetida** | Mais de 1 snapshot para `(indicador, data_referencia)` | Mantém o `capturado_em` mais recente via `latest_version` | **4.988 / 4.988** (2.494 chaves repetidas) |
| **Preço BRL não convertível** | `try_cast(valor_brl_saca60kg AS DECIMAL(18,2)) IS NULL` | **Excluída** antes do `MERGE`; Job continua. Zero e negativos são preservados | **0 / 4.988** |
| **Captura inválida** | `try_cast(capturado_em AS TIMESTAMP) IS NULL` | **Excluída** antes do `MERGE`; Job continua | **0 / 4.988** |
| **Data futura** | `data_referencia > current_date()` | **Excluída** antes do `MERGE`; Job continua | **0 / 4.988** |

Nos três casos, os números de chaves repetidas contabilizam todas as linhas dos grupos duplicados; `latest_version` escolhe uma versão para a Silver. No XLS CEPEA, o recorte contém 2.494 datas cotadas (março/2016–fevereiro/2026), preços de R$ 64,25 a R$ 207,14 e nenhum zero ou negativo. A regra verifica conversibilidade, não sinal, para não descartar valores numéricos negativos válidos.

> **Falhas estruturais**: erros de requisição não recuperáveis após 5 tentativas ou falhas de schema/contrato interrompem a task e falham o Job.

---

## 5. Idempotência (Bronze e Silver)

### Como a idempotência é garantida
1. **Landing determinística/versionada**: IBGE e BCB gravam suas fatias nos caminhos determinísticos; CEPEA salva o XLS e snapshots JSON com SHA-256 do conteúdo mensal, sem criar um novo arquivo para snapshots idênticos.
2. **Auto Loader com checkpoints dedicados**:
   - IBGE: `/Volumes/agro-soja/bronze/checkpoints/ibge_pam_landing`
   - BCB: `/Volumes/agro-soja/bronze/checkpoints/bcb_sgs_landing`
   - CEPEA Paranaguá: `/Volumes/agro-soja/bronze/checkpoints/cepea_soja_paranagua_landing`
   - Em uma segunda execução sem arquivos novos/alterados, `carregar_bronze()` registra `idempotencia: linhas_novas=0`.
3. **Silver com `MERGE INTO` condicional por `_source_version`**:
   - O `MERGE` casa pela chave lógica (`codigo_uf + ano_safra`, `series_id + data_referencia` ou `indicador + data_referencia` CEPEA) e só executa `UPDATE SET *` quando `_source_version` muda e a captura de origem é mais nova (ou o timestamp-alvo é nulo).
   - As métricas do `MERGE` exibem linhas inseridas, atualizadas, removidas e afetadas. Para executar um `MERGE` real de verificação após a carga inicial, rode novamente `02_silver.py` com a mesma `fonte` e `rebuild_silver=sim`; sem revisões novas, o resultado esperado é `linhas_afetadas=0`.

### Como verificar a segunda execução (Idempotência)
Na execução incremental normal, a Silver pula o `MERGE` quando não há mudanças na Bronze. Para testar a condição de versão e observar a métrica de um `MERGE` sem alterações:

1. Execute a Silver da fonte após a Bronze estar carregada.
2. No notebook `02_silver.py`, mantenha a mesma `fonte` e escolha `rebuild_silver=sim`.
3. Execute novamente e confira a tabela exibida e o log `MERGE`.

O notebook relê a Bronze completa, mas não apaga nem sobrescreve a Silver. Sem revisões ou chaves ausentes, `linhas_afetadas`, `linhas_inseridas`, `linhas_atualizadas` e `linhas_removidas` devem ser `0`. Se algum dado mudou ou estava ausente, o `MERGE` informa as linhas realmente inseridas/atualizadas em vez de afirmar sucesso com zero.

---

## 6. Conferências entre Camadas

As conferências Landing/fonte e Silver/Bronze fazem parte do processamento das respectivas camadas. A conferência Gold/Silver é opcional e deve ser executada manualmente no notebook Silver depois de atualizar Gold, usando `validar_gold=sim`.

| Conferência | O que é comparado no código | Resultado observado |
| :--- | :--- | :--- |
| **Landing vs fonte** (`01_bronze_ingestao.py`) | Contagem retornada pelas APIs IBGE/BCB ou quantidade de observações lidas do XLS CEPEA vs soma dos registros JSON da fatia atual na landing (`conferir_landing()`, descontando o cabeçalho SIDRA). Divergência falha a task. | • IBGE: API = `[X]` \| Landing = `[X]`<br>• BCB: API = `[Y]` \| Landing = `[Y]`<br>• CEPEA: XLS = `[Z]` \| JSONs Landing = `[Z]` |
| **Silver vs Bronze** (`02_silver.py`) | Quantidade de chaves distintas válidas após filtro de escopo (`bronze_chaves`) vs contagem de linhas na tabela Silver (`silver_linhas`), considerando as exclusões de DQ. | • IBGE: `bronze_chaves=[X]`, `silver_linhas=[X]`<br>• BCB: `bronze_chaves=[Y]`, `silver_linhas=[Y]`<br>• CEPEA: `bronze_chaves=[Z]`, `silver_linhas=[Z]` |
| **Gold vs Silver** (`02_silver.py`, `validar_gold=sim`) | **IBGE:** soma do valor da produção e contagem, comparando Silver restrita às UFs da dimensão de calendário com `kpi_receita_por_hectare_safra`.<br>**BCB:** soma dos valores e contagem de observações por série (11/Selic, 12/CDI e 10813/PTAX), comparando `silver.bcb_sgs` com `gold.kpi_bcb_mensal`.<br>**CEPEA:** soma das cotações diárias e contagem na Silver contra a soma diária preservada e a contagem agregada em `gold.kpi_comercializacao_soja_mensal`. Divergências geram erro explícito. | A execução imprime os valores Silver e Gold de cada fonte/série e falha se houver divergência. A conferência precisa ser executada manualmente após atualizar Gold; o status verde da task Gold não significa que ela foi executada. |

---

## 7. Execução do Job (Todas as Tasks Verdes)

Segue imagen do run do Job no Databricks com todas as sete tasks concluidas com sucesso(verdes) : `lakehouse-agro-soja-pipeline` em Serverless: `bronze_ibge`, `bronze_bcb`, `bronze_cepea`, `silver_ibge`, `silver_bcb`, `silver_cepea` e `gold`.

![Run do Job lakehouse-agro-soja-pipeline com todas as tasks verdes](images/lakehouse-agro-soja-pipeline-run-all-jobs-verde.png)

*Figura — Visão do DAG no run concluído: `bronze_ibge`, `bronze_bcb`, `bronze_cepea`, `silver_ibge`, `silver_bcb`, `silver_cepea` e `gold` com status de sucesso em Serverless.*

---

## 8. Onde Travou e Como Foi Resolvido (Troubleshooting)

Durante a construção e validação do pipeline no Databricks, seis problemas reais bloquearam execuções intermediárias e foram corrigidos no código (rastreáveis no histórico Git):

1. **Respostas inválidas da API BCB SGS quebravam o parse JSON (`7bfd48c`)**
   - **Onde travou**: task `bronze_bcb` (`01_bronze_ingestao.py`).
   - **Causa**: a função `chamar()` só aplicava *retry* para códigos HTTP `429` e `>= 500`, mas a API do BCB eventualmente retornava resposta HTTP 200 sem JSON válido, falhando em `resposta.json()`.
   - **Solução**: validação de `resposta.json()` dentro do loop de tentativas com *backoff* exponencial (`tentativas=5`, espera `2 ** tentativa`) também para `ValueError`.

2. **Condição `_source_version` dentro do `ON` do `MERGE` na Silver (`7bfd48c`)**
   - **Onde travou**: tasks `silver_ibge` e `silver_bcb` (`02_silver.py`).
   - **Causa**: colocar `AND t._source_version <> s._source_version` na cláusula `ON` fazia linhas idênticas falharem no match e caírem no `WHEN NOT MATCHED THEN INSERT *`, quebrando a idempotência e duplicando registros. Além disso, `coalesce(..., 0)` na DQ mascarava métricas `NULL` como zero.
   - **Solução**: a comparação de versão foi movida para `WHEN MATCHED AND t._source_version <> s._source_version THEN UPDATE SET *`, e a regra `fora_intervalo` passou a rejeitar explicitamente valores `NULL`, com contagem dedicada de chaves duplicadas via `contar_chaves_duplicadas()`.

3. **Linha de cabeçalho da API SIDRA quebrando o cast na Silver (`cf0b5f4`)**
   - **Onde travou**: task `silver_ibge` (`02_silver.py`).
   - **Causa**: o endpoint JSON do SIDRA devolve o primeiro elemento como linha de rótulos textuais de colunas (ex.: nome da variável/ano em vez de códigos numéricos), causando erro de conversão de tipos na Silver.
   - **Solução**: manter a resposta bruta na Bronze e aplicar filtro prévio na Silver exigindo `D1C`, `D2C` e `D3C` numéricos (`^\d+$` / `^\d{4}$`), registrando o total de linhas fora do escopo.

4. **Marcadores não numéricos da PAM (`-`, `--`, `..`) falhando no cast decimal (`b10c3b0`, `3b0b208`)**
   - **Onde travou**: task `silver_ibge` (`02_silver.py`).
   - **Causa**: a tabela 1612 do IBGE/PAM utiliza marcadores convencionais como `"-"` e `"--"` (zero) e `".."` (não se aplica / dado ausente para UFs sem produção de soja), que não são aceitos por `cast("decimal(18,3)")`.
   - **Solução**: conversão explícita de `"-"` e `"--"` para `0` e uso de `try_cast(regexp_replace(valor_original, ',', '.') AS DECIMAL(18,3))` para o restante, contabilizando os `NULL` resultantes e excluindo na DQ as UFs-safra com métricas obrigatórias ausentes.

5. **Filtro de ano/produto ignorado pelo SIDRA via query string (`b37f490`)**
   - **Onde travou**: extração e validação `bronze_ibge` / `silver_ibge`.
   - **Causa**: a API SIDRA espera parâmetros de período e produto na **estrutura do caminho da URL** (`/p/{ano}/c81/2713`), e não como *query params* (`?p=...&c81=...`). Com isso, o servidor ignorava o filtro de ano.
   - **Solução**: parâmetros movidos para o path da URL, adicionada asserção `anos_retornados != {str(ano)}` na extração, filtro `D3C == ano` na Silver e criação de novo checkpoint (`ibge_pam_sidra_pathfix`) para reprocessar os arquivos corrigidos sem apagar a Bronze anterior.
