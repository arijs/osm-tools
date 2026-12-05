# 2026-12-05 — De onde vieram os pontos de rua em homônimos de outras cidades, e a medição do join

## Prompt original

Arquivo `ddsoft-online/_ignore/2026-12-05-prompt-investigar-join-osm-dne.md` ("faça isto").
Itens 1 (diagnóstico) e 2 (medir sem tocar em produção); os itens 3 e 4 aguardam confirmação.

## Resultado do diagnóstico

**O que está em produção não veio do join5.** Os pontos dos exemplos de SP batem, até a 7ª casa,
com `G:\dne-geo-br` (join de 02/08) e com `G:\dne-geo-conectores-fuzzy` (07/08). No join5 os dez
`log_nu` estão `ambiguo`:

| log_nu | rua | produção / 02/08 | join5 |
|---|---|---|---|
| 986930 | A, 04877265 | -19,9275 / -44,0916 (BH), `ok` com 35 candidatos | `ambiguo` (24 candidatos) |
| 624819, 734654 | Airton Sena | -19,9326 / -44,0991 (BH), `ok` com 1 candidato | `ambiguo` |
| 619563…619567 | Barão de Jaceguai | -23,5217 / -46,1926 (Mogi) | `ambiguo` |
| 575778 | Abigail | -21,5910 / -46,8938 | `ambiguo` |

O perfil por UF também é o do join de 02/08. Medido com `scripts/medir-join.js`, a coluna `longe_setor`
dá PA 6.766 (produção 6.727), TO 2.042 (2.032), RS 3.965 (3.940) e MT 3.770 (3.718). As porcentagens
do prompt também batem: PA 6.727/10.872 `ok` = 62%, TO 2.032/3.850 = 53%, PE 4.581/9.743 = 47%. SP,
RJ, MG e GO ficam abaixo do join de 02/08 em produção, o que indica outra carga mais recente nessas UFs
(sudeste, mg-join, rj-join3). Isso só se confirma com o CSV das tabelas de descarte. O changelog
`2026-09-19-osm-dne-recarregar.md` do ddsoft-online diz que a carga do join5 "ainda não foi rodada".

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
node scripts/medir-join.js --dir=G:\dne-geo-br-join5 --out=medir.json --lista=marcadas.tsv
```

Lê os `DNE_GEO_LOGRADOURO_{UF}.TXT` e conta, entre as linhas `ok`: fora do polígono (e a mais de 2 e
5 km da divisa); a mais de 60 km do centróide do IBGE; a mais de 15 km do aglomerado principal do
setor de CEP (a célula de ~5 km mais cheia, recentrada); e pontos repetidos. `--lista` grava as
linhas marcadas, para cruzar com as tabelas de descarte. O centróide vem de `mun-centro.json` (os
5.570 municípios, API de malhas do IBGE), o mesmo ponto da sede em `locais`.

| join | ok | fora | fora >2 km | fora >5 km | longe da sede | longe da sede **e** fora | longe do setor |
|---|---|---|---|---|---|---|---|
| 02/08 `dne-geo-br` | 777.574 | 123.890 | 112.760 | 106.976 | 107.541 | 87.797 | 104.774 |
| 27/08 `dne-geo-br-join4` | 887.063 | 32.274 | 21.105 | 16.524 | 24.488 | 743 | 20.815 |
| 19/09 `dne-geo-br-join5` | 872.516 | 21.853 | 11.457 | 8.636 | 23.981 | 339 | 11.114 |

Por UF no join5 (fora >2 km / longe do setor): GO 2.663/1.038, SP 1.462/1.526, RJ 1.198/2.057,
MG 997/1.004, PE 805/508, RS 788/712, BA 562/610, ES 545/474, PA 451/379, CE 436/306, SE 282/193,
MA 281/190, AL 261/232, RN 163/108, MT 128/46, TO 83/91, PB 58/47, PR 55/36…

**Cuidado com "longe da sede".** O centróide do IBGE de município grande fica longe da cidade. Campo
Grande tem 5.096 linhas `ok` a mais de 60 km dele e nenhuma fora do polígono; o mesmo vale para Porto
Velho, Rio Branco, Manaus, Macapá, Altamira (408 km em média), Santarém, Marabá, Barreiras, Três
Lagoas e Vilhena. Por isso a coluna "longe da sede" do join5 (23.981) é quase toda rua certa, e
"longe da sede **e** fora" dá 339. Simulando a 2ª limpeza de produção (longe da sede e não do setor)
sobre o join de 02/08: PE 1.870, RS 415, TO 309 e PR 204, perto dos 2.153 / 493 / 341 / 215 de
produção; MS 5.761, RO 4.279, AC 2.090 e AM 2.686 seriam ruas **dentro** do polígono. Vale conferir
se `dne_ponto_longe_da_sede_20261205` tem linhas dessas cidades: se tiver, são pontos certos que
saíram.

## Como foi testado

- `node --test test/medir-join.test.js test/mun-poly.test.js`: 15/15.
- Medição rodada em quatro joins (02/08, 07/08 só SP, 27/08, 19/09) e no join atual sobre o extract
  antigo do PE (pasta temporária, nada gravado em G:).

## Testes criados/alterados

- `test/medir-join.test.js` (novo): centróide do IBGE sem a ilha de Vitória; Rua A de SP em BH
  marcada nos três critérios; Campo Grande longe do centróide mas dentro do polígono; aglomerado
  principal ignora o intruso de Petrolina.

## Arquivos

- `scripts/medir-join.js` (novo), `mun-centro.json` (novo, 190 KB), `mun-poly.js`
  (`centroDoMunicipio`), `package.json` (`join:medir`, `test:join`).
