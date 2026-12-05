# 2026-12-05 — O join só aceita rua dentro do município (polígono, setor e sede), e o join6

## Prompt original

Arquivo `ddsoft-online/_ignore/2026-12-05-prompt-investigar-join-osm-dne.md` ("faça isto"), itens 3
e 4. O diagnóstico e a medição (itens 1 e 2) estão em
[2026-12-05-diagnostico-pontos-em-homonimos.md](2026-12-05-diagnostico-pontos-em-homonimos.md).
Plano confirmado pelo Rafael: "pode seguir com o item 3 assim".

## O que mudou

`dne-geo-join.js`:

- **O polígono filtra, não só mede.** Um cluster OSM só é candidato de uma rua do DNE se estiver dentro
  do município da localidade (`mun-poly.json`), com folga de 2 km da borda (`--poligono-folga-km=`).
  Município sem código IBGE ou sem malha passa. Distrito usa o polígono do município, que é o da sede.
  Vale na cascata de nomes, no fuzzy e nas **âncoras**: uma âncora fora do município não entra na
  pegada, que era o que espalhava o erro no Recife do extract antigo. Rua sem candidato por causa do
  filtro sai `ambiguo` com motivo `fora_do_municipio`.
- **5h, setor.** Depois da 5g, a rua `ok` a mais de 15 km do centro do setor de CEP (célula de 0,1° mais
  cheia, com pelo menos 2 ruas; o mesmo critério da limpeza de produção) é revogada com
  `longe_do_setor`. Pega o homônimo dentro da própria cidade, que o polígono não enxerga.
- **5i, sede.** Rua `ok` a mais de 60 km da sede do município (`mun-centro.json`, base kelvins) é
  revogada com `longe_da_sede`, só na localidade que é o próprio município. No join6 não revogou
  nenhuma: o polígono já tinha recusado.
- Relatório: `revogados_longe_setor`, `revogados_longe_sede`, `filtro_poligono.{folga_km,
  pares_recusados, ancoras_fora}`. CLI: `--sem-filtro-poligono`, `--poligono-folga-km=`,
  `--setor-km=`, `--sede-km=`.

Outros:

- `geo-cluster.js`: `centroDoSetor(pts)`, usado pela 5h e pelo `medir-join`.
- `mun-poly.js`: `centroDoMunicipio(ibge)`, a sede de `mun-centro.json`.
- `scripts/sql-pontos-join.js` (novo): gera um `.sql.gz` com os pontos `ok` (e os centróides de bairro)
  em tabelas de apoio, para a carga em produção por SQL, no cliente mariadb ligado ao banco. O `osm:dne:enrich-geo` faz um UPDATE
  por linha (~160 ms no Homehost), e a carga do join5 parou em MG por isso.
- **Mesmo ponto em vários CEPs:** não virou regra. No join5 há 336 mil linhas `ok` com ponto repetido,
  quase todas faixas de numeração da mesma rua. Os dois exemplos errados do prompt (Airton Sena,
  Barão de Jaceguai) caem pelo polígono e pelas âncoras.

## Antes e depois — join5 (19/09) × join6 (05/12)

`node scripts/medir-join.js --dir=G:\dne-geo-br-join{5,6} --dne=…\Delimitado`:

| | join5 | join6 |
|---|---|---|
| ruas `ok` | 872.516 | **909.004** (+36.488) |
| fora do polígono | 21.853 | 12.290 (todas a menos de 2 km da divisa) |
| fora a mais de 2 km | 11.457 | **0** |
| longe do setor (>15 km) | 12.143 | **0** |
| longe da sede (>60 km) | 198 | **0** |

O join6 recusou 8.080.401 pares rua × cluster pelo polígono, tirou 8.905 âncoras e revogou 6.538 ruas
pelo setor. Por UF (`ok`): SP 263.481 → 274.571, MG 94.902 → 99.849, RJ 68.646 → 71.493,
RS 45.986 → 48.564, GO 44.111 → 48.269, PE 30.256 → 31.290, PA 16.615 → 18.235, TO 3.285 → 3.533.
Só duas UFs perdem: DF −1.338 (homônimos no setor, que a 5h agora revoga) e AL −76.

Contra os 68.650 pontos que a limpeza de produção tirou:
- 40.569 ganham um ponto **novo** e diferente;
- 27.100 continuam sem ponto;
- 981 voltariam com o **mesmo** ponto, todos da limpeza por setor e nenhum da limpeza por sede. Na
  amostra, estão dentro do município e perto da sede: o centro do setor em produção tinha sido
  calculado com pontos contaminados (Araguaína, "a 217 km do setor"). A recarga os tira mesmo assim,
  porque a regra é não devolver o que a limpeza tirou.

## Como rodar

```
node join-brasil.js --out=G:/dne-geo-br-join6 --only=pe,pa,to,rs,pr,rj,sp   # as mais afetadas
node join-brasil.js --out=G:/dne-geo-br-join6                               # as outras 20 (retoma)
node scripts/medir-join.js --dir=G:\dne-geo-br-join6 --dne=…\Delimitado --out=medir.json
node scripts/sql-pontos-join.js --dir=G:\dne-geo-br-join6 --out=pontos-join6.sql.gz
```

A carga em produção é no ddsoft-online: `docs/locais-tenant-e-dne/recarga-join6-producao.md`.

O traçado de via (`via-brasil`) não foi refeito sobre o join6. A recarga apaga, em produção, o traçado
que contradiz o ponto novo; regerar o traçado fica para outra sessão.

## Como foi testado

- `npm test`: 202 testes, 200 aprovados, 2 pulados (fixtures grandes), 0 falhas.
- Join das 27 UFs rodado em `G:\dne-geo-br-join6` e medido com `medir-join`.
- `sql-pontos-join` importado num MariaDB local (`ddsoft_ensaio_join6`, cópia das tabelas de produção);
  roteiro de recarga ensaiado ali.

## Testes criados/alterados

- `test/dne-geo-join.test.js`:
  - Rua A de SP com cluster em BH: as duas âncoras são recusadas e as ruas saem `fora_do_municipio`.
  - Airton Sena: o único cluster de mesmo nome fica em outra cidade e não é herdado.
  - Recife sem ways próprias × sertão: antes 4 `ok`, agora 0, com 4 âncoras fora.
  - Sede: a rua do Recife a centenas de km é revogada, e a do distrito continua `ok`.
  - Divisa: `ok` com a folga de 2 km, `ambiguo` com folga 0.
  - Setor: a rua a 30 km do centro do setor é revogada.
  - Os fixtures Neuchatel, Pinheiros e Taipas passam a usar códigos IBGE fictícios; os três testes de
    validação do polígono rodam com `semFiltroPoligono`.
- `test/medir-join.test.js`: `centroDoSetor`.
- `test/sql-pontos-join.test.js` (novo): só as linhas `ok`, bairros, lotes, sufixo validado.
