# 2026-12-05 — De onde vieram os pontos de rua em homônimos de outras cidades, e a medição do join

## Prompt original

Arquivo `ddsoft-online/_ignore/2026-12-05-prompt-investigar-join-osm-dne.md` ("faça isto").
Itens 1 (diagnóstico) e 2 (medir sem tocar em produção); os itens 3 e 4 aguardam confirmação.

## Resultado do diagnóstico

**Produção tem uma carga do join5 interrompida em MG.** Cruzei os 858.647 pontos originais de
produção (`dne_idx_logradouro` com ponto + `dne_ponto_descartado_20261205` +
`dne_ponto_longe_da_sede_20261205`, lidos por SELECT) com todos os joins em G:, por `log_nu` e
coordenada exata:

| UFs | de onde vem o ponto de produção |
|---|---|
| AC, AL, AM, AP, BA, CE, DF | join5, 100%: o número de linhas com ponto é exatamente o de `ok` do join5 (carga com `--zerar-nao-ok`) |
| ES, GO, MA, MG | todos os `ok` do join5 e, a mais, 2.597 / 5.461 / 1.456 / 8.445 linhas que no join5 são `ambiguo` ou `sem_nome_osm` e ficaram com o ponto de uma carga anterior (sem zeragem) |
| MS, MT, PA, PB, PE, PI, PR, RN, RO, RR, RS, SC, SE, TO | `G:\dne-geo-br` (join de 02/08), 100% |
| RJ | `G:\dne-geo-rj-join3` (21/08), 100% |
| SP | `G:\dne-geo-br-join4` (27/08), 98% |

Só 1.055 pontos não batem com join nenhum, então o enricher legado por nome é desprezível. A carga
seguiu a ordem alfabética das UFs e parou depois de MG. Os exemplos de SP vieram de uma carga mais
antiga que a do join4 e coincidem com `G:\dne-geo-br`. No join5 os dez `log_nu` estão `ambiguo`:

| log_nu | rua | produção / 02/08 | join5 |
|---|---|---|---|
| 986930 | A, 04877265 | -19,9275 / -44,0916 (BH), `ok` com 35 candidatos | `ambiguo` (24 candidatos) |
| 624819, 734654 | Airton Sena | -19,9326 / -44,0991 (BH), `ok` com 1 candidato | `ambiguo` |
| 619563…619567 | Barão de Jaceguai | -23,5217 / -46,1926 (Mogi) | `ambiguo` |
| 575778 | Abigail | -21,5910 / -46,8938 | `ambiguo` |

O critério de setor de produção, refeito pelo `scripts/medir-join.js` sobre o join de 02/08, dá os
mesmos números da limpeza: PA 6.726 (produção 6.727), PE 4.588 (4.581), TO 2.040 (2.032), RS 3.946
(3.940), MT 3.720 (3.718), e SC, PB, MS, RO, SE e RR exatamente iguais.

### Causa de cada tipo de erro

1. **Outra UF** (Rua A de SP em BH). O extract antigo por região (`G:\osm-geo-br-{norte,nordeste,
   sudeste,sul}`) rotulava a UF pelo **retângulo**, e no empate ficava o menor. A caixa de SP vai até
   −19,75 / −44,05: BH fica dentro dela, e a caixa de SP (51°²) é menor que a de MG (99°²). O
   `OSM_LOGRADOURO_SP` antigo trazia BH. Contagem das ways com centróide em outra UF (polígono):

   | arquivo | ways | de outra UF |
   |---|---|---|
   | `osm-geo-br-nordeste/OSM_LOGRADOURO_PE` | 40.637 | 13.428 (CE 6.968, BA 5.384, PI 1.074) |
   | `osm-geo-br-norte/OSM_LOGRADOURO_TO` | 51.144 | 25.648 (PA 11.507, MA 9.239, GO 2.345…) |
   | `osm-geo-br-uf/OSM_LOGRADOURO_{PE,TO,PA,RS}` | 102.834 / 25.496 / 61.192 / 189.017 | **0** |

   No join5 nenhuma linha `ok` cai em outra UF, em nenhuma das 27. No join de 02/08 havia milhares
   (SP→MG 4.187, PE→BA/CE 2.180, TO→PA/MA/GO 1.561).

2. **Outra cidade, mesma UF, longe** (Recife, Jaboatão, Belém, Caxias do Sul). É o outro lado do
   mesmo retângulo: a cidade **saiu** do arquivo da própria UF. Recife e Jaboatão caem na caixa da PB
   (9°², menor que a de PE), Belém na do MA e Caxias do Sul na de SC. Sem as ways da cidade, os nomes
   do DNE dela casaram com homônimos do interior. As **âncoras** (nome com 1 `loc_nu` no DNE e 1
   cluster no OSM) também vieram do interior, então a pegada do município foi montada no lugar errado.
   Rodando o join **atual** (com 5g e poda de âncora) sobre o extract antigo do PE, as 777 linhas `ok`
   de Recife saem **todas** fora do polígono, a ~630 km. O critério de setor marca só 36 delas e a 5g
   revoga 443 no PE inteiro. A suspeita do prompt se confirma: as vizinhas do mesmo CEP-5 estavam tão
   erradas quanto a rua, e a 5g mede contra elas. Só uma referência independente do OSM (o polígono)
   enxerga esse erro. No join5 (extract por polígono), Recife não aparece entre os piores do PE.

3. **Mesmo ponto em vários CEPs.** Há dois casos diferentes:
   - Barão de Jaceguai 04606000…04606004 são faixas de numeração da **mesma** rua: um cluster, um
     ponto, como deve ser. O erro é o lugar (Mogi), porque a pegada da capital tinha células de lá. O
     join de 02/08 é anterior à poda de âncora (`93ab0f6`, 18/08).
   - Airton Sena 02364015 (Zona Norte) e 08342000 (Zona Leste) são **duas** ruas. O único cluster com
     esse nome no arquivo de SP era o de BH: `nCand=1`, `pickDesempate` → `unico`, e as duas o herdaram.
     É o mesmo mecanismo do caso Pinheiros.
   No join5 o ponto repetido sozinho não separa erro de acerto. Em SP, 45.639 linhas `ok` dividem o
   ponto com outra do mesmo nome e de outro bairro, quase sempre uma avenida longa com várias faixas de
   CEP. Por isso **não** proponho transformar repetição em `ambiguo`: o polígono e a 5g já pegam o
   errado pelo lugar.

4. **Homônimo na mesma cidade** (Taipas/Pinheiros). No join de 02/08, 12 das 15 "dos Pinheiros" da
   capital caíam no ponto da rua famosa (e duas numa cidade de MG). No join5 (5g ativa: SP revogou
   3.253), Parque Taipas e Jardim Nélia saem `ambiguo` e Cerejeiras, Jaraguá, Joana D'Arc, Iolanda e
   Felicidade ficam cada uma com o próprio cluster.

### Perguntas do prompt

- **O join trava no município?** Não. O candidato vem do nome em toda a UF (`cascadeCandidates`), e o
  único filtro geográfico é a pegada de âncoras (`footprintOverlap ≥ 0,5`). Ele aceita way de outro
  município: (a) quando a pegada contém células de outra cidade (âncora errada; a poda de 60 km de
  18/08 não remove uma cidade vizinha a 45 km, como Mogi); (b) quando o `loc_nu` não tem pegada e há
  um candidato só (`!fp && cand.length === 1`, linha ~773); (c) nas recuperações 5c, 5e e 5f, que medem
  contra a mancha e as vizinhas, não contra a divisa. O polígono (`validarPoligonoMunicipal`) só
  mede. Outra UF só entra se estiver no arquivo da UF, e o extract por polígono resolveu isso.
- **A 5g está ativa no join5?** Sim, em todas as UFs. Revogadas: SP 3.253, RJ 2.421, MG 1.056, BA 902,
  PE 898, RS 640, GO 522, CE 503, ES 333, PA 291, SC 228, DF 221, PB 182, RN 180, PR 178, AL 127,
  PI 111, AM 106, SE 93, MS 90, MA 82, MT 70, AC 42, RO 41, TO 22, AP 7, RR 3. Em Recife e Belém ela
  não teria funcionado com o extract antigo pelo motivo do item 2. Com o extract novo, o problema
  deixou de existir.
- **`relabel-uf.js` deixa way de uma UF no arquivo de outra?** Não: 0 nas UFs contadas e 0 linhas `ok`
  em outra UF no join5. O extract por região deixava, e muito (tabela acima).
- **Enricher legado (ddsoft-online)**: `$dneByName` (`UF|nome`) só aplica se o nome for único no
  DNE da UF, mas a way vem de `$byKey`, a de maior pontuação com esse nome em **qualquer** cidade da
  UF. Os exemplos de SP não vêm dele: Airton Sena e Barão de Jaceguai têm vários `log_nu`, e o legado
  os recusaria. Ele só roda com `--legacy-match` ou quando a pasta não tem `DNE_GEO_LOGRADOURO_{UF}`.

## Medição (item 2) — `scripts/medir-join.js`

```
node scripts/medir-join.js --dir=G:\dne-geo-br-join5 --dne=D:\dev\ddsoft\ddsoft-online\_ignore\Delimitado `
  --out=medir.json --lista=marcadas.tsv
```

Lê os `DNE_GEO_LOGRADOURO_{UF}.TXT` e conta, entre as linhas `ok`:
- fora do polígono do município, e a mais de 2 e de 5 km da divisa;
- os dois critérios da limpeza de produção: a mais de 15 km do centro do setor de CEP (célula de
  0,1° mais cheia, com pelo menos 2 ruas) e a mais de 60 km da sede, só na localidade que é o próprio
  município;
- pontos repetidos.

`--lista` grava as linhas marcadas, para cruzar com as tabelas de descarte. A sede vem de
`mun-centro.json`: a base kelvins (coordenadas do IBGE), idêntica, município a município, a
`ibge_municipio_sede_20261205` de produção.

| join | ok | fora | fora >2 km | fora >5 km | longe da sede | longe do setor | qualquer um |
|---|---|---|---|---|---|---|---|
| 19/09 `dne-geo-br-join5` | 872.516 | 21.853 | 11.457 | 8.636 | 198 | 12.143 | 16.999 |

Os outros joins, medidos na 1ª versão do script (setor em célula de ~5 km, sede = centróide do
polígono), tinham fora >2 km = 112.760 (02/08) e 21.105 (27/08, join4).

Por UF no join5 (fora >2 km / longe do setor): GO 2.663/1.073, RJ 1.198/2.287, SP 1.462/1.622,
DF 0/1.338, MG 997/1.089, PE 805/524, RS 788/713, BA 562/702, ES 545/495, PA 451/469, CE 436/309,
SE 282/206, MA 281/225, AL 261/222, PI 13/199, RN 163/114, SC 85/149, MT 128/55, TO 83/97…

Uma primeira versão deste script usava como sede o centróide do polígono do IBGE. Em Campo Grande,
Porto Velho ou Altamira esse ponto fica a 60–400 km da cidade, e o script marcava milhares de ruas
certas. A limpeza de produção usou a sede de fato e não tem esse problema (MS teve 7 descartes).

### Os descartes de produção contra o join5

Dos 68.650 pontos descartados (63.140 por setor + 5.510 longe da sede):

| no join5 | linhas | |
|---|---|---|
| sem `ok` | 32.553 | não voltam |
| `ok` com **outro** ponto | 26.014 | ponto novo (Recife e Belém de volta); 1.026 deles fora do polígono por mais de 2 km |
| `ok` com o **mesmo** ponto | 10.083 | 5.087 fora do polígono por mais de 2 km e 4.996 dentro dele (DF 1.339, RJ 997, SP 645, GO 433, MG 339, BA 314…) |

O polígono sozinho não basta: os 4.996 de dentro são homônimos na mesma cidade, que só o critério de
setor pega. Aplicando os três filtros à saída do join5 (fora >2 km, setor >15 km, sede >60 km),
9.415 dos 10.083 ficam de fora. Os 668 restantes (TO 173, GO 170, PI 73, RJ 70, PR 56, SP 54…) estão,
no join5, dentro do município e perto do centro do próprio setor. Em produção, o centro desses setores
foi calculado com os pontos contaminados, então são provavelmente pontos **certos** que a limpeza tirou.

## Como foi testado

- `node --test test/medir-join.test.js test/mun-poly.test.js`: verdes.
- Cruzamento com produção: SELECT nas duas tabelas de descarte, em `dne_idx_logradouro` e em
  `ibge_municipio_sede_20261205` (somente leitura, autorizado pelo Rafael).
- Medição rodada em quatro joins (02/08, 07/08 só SP, 27/08, 19/09) e no join atual sobre o extract
  antigo do PE (pasta temporária, nada gravado em G:).

## Testes criados/alterados

- `test/medir-join.test.js` (novo): a sede (não o centróide do polígono) de Vitória e Campo Grande;
  Rua A de SP em BH marcada nos três critérios; longe da sede só conta na localidade-município;
  centro do setor pela célula de 0,1° mais cheia, ignorando o intruso de Petrolina.

## Arquivos

- `scripts/medir-join.js` (novo), `mun-centro.json` (novo, 190 KB), `mun-poly.js`
  (`centroDoMunicipio`), `package.json` (`join:medir`, `test:join`).
